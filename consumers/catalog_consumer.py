"""
An independent consumer group subscribed to `product-catalog`.
Demonstrates that multiple consumer groups can read the same topic
independently, each tracking its own offsets.

Maintains a simple local product directory (sku -> product info, including
reorder_point so the inventory side could later flag low stock).
"""

import sys
import os
import json
import logging

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Consumer, KafkaError, KafkaException

from config import BOOTSTRAP_SERVERS, TOPIC_PRODUCT_CATALOG, CONSUMER_GROUP_CATALOG

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

CATALOG_STATE_FILE = "data/product_catalog.json"


class CatalogConsumer:
    def __init__(self):
        self.consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": CONSUMER_GROUP_CATALOG,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe([TOPIC_PRODUCT_CATALOG])
        self.catalog = self._load_catalog()

    @staticmethod
    def _load_catalog():
        if os.path.exists(CATALOG_STATE_FILE):
            with open(CATALOG_STATE_FILE) as f:
                return json.load(f)
        return {}

    def _persist_catalog(self):
        os.makedirs(os.path.dirname(CATALOG_STATE_FILE), exist_ok=True)
        with open(CATALOG_STATE_FILE, "w") as f:
            json.dump(self.catalog, f, indent=2)

    def run(self):
        logger.info("Catalog consumer started. Waiting for messages...")
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(msg.error())

                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    sku = event["sku"]

                    if event["event_type"] == "DISCONTINUED":
                        self.catalog.pop(sku, None)
                        logger.info(f"[product-catalog] {sku} discontinued, removed from catalog")
                    else:
                        self.catalog[sku] = event
                        logger.info(f"[product-catalog] {sku} -> {event['event_type']}")

                    self._persist_catalog()
                    self.consumer.commit(message=msg)

                except (json.JSONDecodeError, KeyError) as e:
                    logger.error(f"Skipping malformed message on {msg.topic()}: {e}")
                    self.consumer.commit(message=msg)

        except KeyboardInterrupt:
            logger.info("Shutting down catalog consumer...")
        finally:
            self.consumer.close()


if __name__ == "__main__":
    consumer = CatalogConsumer()
    consumer.run()
