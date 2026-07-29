"""
This subscribes to both `stock-movements` and `warehouse-transfers` since
both affect stock levels at a warehouse.

State is kept in a simple JSON file for demonstration.
"""

import sys
import os
import json
import logging

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Consumer, KafkaError, KafkaException

from config import (
    BOOTSTRAP_SERVERS,
    TOPIC_STOCK_MOVEMENTS,
    TOPIC_WAREHOUSE_TRANSFERS,
    CONSUMER_GROUP_INVENTORY_TRACKER,
    STOCK_STATE_FILE,
    SEEN_MOVEMENTS_FILE,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


class InventoryTrackerConsumer:
    def __init__(self):
        self.consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": CONSUMER_GROUP_INVENTORY_TRACKER,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,  # manual commits
            }
        )
        self.consumer.subscribe([TOPIC_STOCK_MOVEMENTS, TOPIC_WAREHOUSE_TRANSFERS])

        self.stock_levels = self._load_json(STOCK_STATE_FILE, default={})
        # basic idempotency guard
        self.seen_ids = set(self._load_json(SEEN_MOVEMENTS_FILE, default=[]))

    @staticmethod
    def _load_json(path, default):
        if os.path.exists(path):
            with open(path) as f:
                return json.load(f)
        return default

    def _persist_state(self):
        os.makedirs(os.path.dirname(STOCK_STATE_FILE), exist_ok=True)
        with open(STOCK_STATE_FILE, "w") as f:
            json.dump(self.stock_levels, f, indent=2)
        with open(SEEN_MOVEMENTS_FILE, "w") as f:
            json.dump(list(self.seen_ids), f)

    def _stock_key(self, sku, warehouse_id):
        return f"{sku}::{warehouse_id}"

    def _apply_stock_movement(self, event):
        movement_id = event["movement_id"]
        if movement_id in self.seen_ids:
            logger.warning(f"Movement {movement_id} already processed, skipping (idempotency check)")
            return

        key = self._stock_key(event["sku"], event["warehouse_id"])
        current = self.stock_levels.get(key, 0)

        if event["movement_type"] == "RECEIVE":
            current += event["quantity"]
        elif event["movement_type"] == "PICK":
            current -= event["quantity"]
        elif event["movement_type"] == "ADJUSTMENT":
            current += event["quantity"]  # quantity can be negative for downward adjustments
        else:
            logger.error(f"Unknown movement_type: {event['movement_type']}")
            return

        self.stock_levels[key] = current
        self.seen_ids.add(movement_id)
        logger.info(f"[stock-movements] {key} -> {current} (after {event['movement_type']})")

    def _apply_transfer(self, event):
        transfer_id = event["transfer_id"]
        if transfer_id in self.seen_ids:
            logger.warning(f"Transfer {transfer_id} already processed, skipping (idempotency check)")
            return

        from_key = self._stock_key(event["sku"], event["from_warehouse"])
        to_key = self._stock_key(event["sku"], event["to_warehouse"])

        self.stock_levels[from_key] = self.stock_levels.get(from_key, 0) - event["quantity"]
        self.stock_levels[to_key] = self.stock_levels.get(to_key, 0) + event["quantity"]

        self.seen_ids.add(transfer_id)
        logger.info(
            f"[warehouse-transfers] {event['sku']}: {event['from_warehouse']} -> "
            f"{event['to_warehouse']} ({event['quantity']} units)"
        )

    def run(self):
        logger.info("Inventory tracker consumer started. Waiting for messages...")
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # Not a real error - just means we've read to the end
                        # of this partition for now.
                        continue
                    else:
                        raise KafkaException(msg.error())

                try:
                    event = json.loads(msg.value().decode("utf-8"))

                    if msg.topic() == TOPIC_STOCK_MOVEMENTS:
                        self._apply_stock_movement(event)
                    elif msg.topic() == TOPIC_WAREHOUSE_TRANSFERS:
                        self._apply_transfer(event)

                    self._persist_state()

                    # Commit only after successful processing
                    self.consumer.commit(message=msg)

                except (json.JSONDecodeError, KeyError) as e:
                    # Basic error handling for malformed events
                    logger.error(f"Skipping malformed message on {msg.topic()}: {e}")
                    self.consumer.commit(message=msg)

        except KeyboardInterrupt:
            logger.info("Shutting down inventory tracker consumer...")
        finally:
            self.consumer.close()

    def print_current_stock(self):
        print("\nCurrent stock levels:")
        for key, qty in sorted(self.stock_levels.items()):
            sku, warehouse = key.split("::")
            print(f"  {sku} @ {warehouse}: {qty}")


if __name__ == "__main__":
    tracker = InventoryTrackerConsumer()
    tracker.run()
