"""
Publishes product catalog lifecycle events: CREATED, UPDATED, DISCONTINUED.

Keyed by `sku`.
"""

import sys
import os
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producers.base_producer import BaseProducer
from config import TOPIC_PRODUCT_CATALOG


class ProductCatalogProducer(BaseProducer):
    def send_product_event(self, sku: str, name: str, category: str, event_type: str, reorder_point: int = 10):
        """
        event_type: one of "CREATED", "UPDATED", "DISCONTINUED"
        """
        event = {
            "sku": sku,
            "name": name,
            "category": category,
            "event_type": event_type,
            "reorder_point": reorder_point,
            "timestamp": int(time.time()),
        }
        self.send(TOPIC_PRODUCT_CATALOG, key=sku, value=event)
        return event


if __name__ == "__main__":
    producer = ProductCatalogProducer()
    producer.send_product_event(sku="SKU-1001", name="Wireless Mouse", category="Electronics", event_type="CREATED")
    producer.flush()
