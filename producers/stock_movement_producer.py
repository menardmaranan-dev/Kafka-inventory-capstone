"""
Publishes stock movement events: RECEIVE (stock in), PICK (stock out),
and ADJUSTMENT (manual correction, e.g. after a cycle count).

Keyed by `sku` so all movements for a given product stay ordered on the
same partition.
"""

import sys
import os
import time
import uuid

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producers.base_producer import BaseProducer
from config import TOPIC_STOCK_MOVEMENTS


class StockMovementProducer(BaseProducer):
    def send_movement(self, sku: str, warehouse_id: str, movement_type: str, quantity: int):
        """
        movement_type: one of "RECEIVE", "PICK", "ADJUSTMENT"
        quantity: positive int; sign/direction is implied by movement_type
        """
        event = {
            "movement_id": str(uuid.uuid4()),
            "sku": sku,
            "warehouse_id": warehouse_id,
            "movement_type": movement_type,
            "quantity": quantity,
            "timestamp": int(time.time()),
        }
        self.send(TOPIC_STOCK_MOVEMENTS, key=sku, value=event)
        return event


if __name__ == "__main__":
    # Quick manual smoke test
    producer = StockMovementProducer()
    producer.send_movement(sku="SKU-1001", warehouse_id="WH-01", movement_type="RECEIVE", quantity=50)
    producer.send_movement(sku="SKU-1001", warehouse_id="WH-01", movement_type="PICK", quantity=5)
    producer.flush()
