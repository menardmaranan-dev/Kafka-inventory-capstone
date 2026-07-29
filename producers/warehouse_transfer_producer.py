"""
Publishes warehouse-to-warehouse stock transfer events.

Keyed by `transfer_id` since a transfer is its own unit of work (not tied
to ordering by a single SKU the way stock-movements is).
"""

import sys
import os
import time
import uuid

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producers.base_producer import BaseProducer
from config import TOPIC_WAREHOUSE_TRANSFERS


class WarehouseTransferProducer(BaseProducer):
    def send_transfer(self, sku: str, from_warehouse: str, to_warehouse: str, quantity: int):
        transfer_id = str(uuid.uuid4())
        event = {
            "transfer_id": transfer_id,
            "sku": sku,
            "from_warehouse": from_warehouse,
            "to_warehouse": to_warehouse,
            "quantity": quantity,
            "timestamp": int(time.time()),
        }
        self.send(TOPIC_WAREHOUSE_TRANSFERS, key=transfer_id, value=event)
        return event


if __name__ == "__main__":
    producer = WarehouseTransferProducer()
    producer.send_transfer(sku="SKU-1001", from_warehouse="WH-01", to_warehouse="WH-02", quantity=10)
    producer.flush()
