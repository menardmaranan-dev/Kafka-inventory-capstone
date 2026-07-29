"""
Simulates realistic warehouse activity by publishing a mix of product
catalog, stock movement, and warehouse transfer events. This replaces the
Faust-based `run_demo` from the original guide since stream processing is
out of scope here - this script just drives the producers directly.

Usage:
    python -m demo.run_demo --events 100
"""

import sys
import os
import argparse
import random
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from faker import Faker

from producers.stock_movement_producer import StockMovementProducer
from producers.product_catalog_producer import ProductCatalogProducer
from producers.warehouse_transfer_producer import WarehouseTransferProducer

fake = Faker()

WAREHOUSES = ["WH-01", "WH-02", "WH-03"]
CATEGORIES = ["Electronics", "Office Supplies", "Apparel", "Home Goods", "Tools"]

# A small, stable pool of SKUs so movements accumulate into visible stock
# levels instead of being spread over thousands of one-off products.
SKUS = [f"SKU-{1000 + i}" for i in range(20)]


def seed_catalog(catalog_producer):
    """Publish a CREATED event for every SKU so the catalog consumer has
    something to track before movements start flowing."""
    for sku in SKUS:
        catalog_producer.send_product_event(
            sku=sku,
            name=fake.word().capitalize() + " " + random.choice(["Widget", "Kit", "Unit", "Pack"]),
            category=random.choice(CATEGORIES),
            event_type="CREATED",
            reorder_point=random.randint(5, 20),
        )
    catalog_producer.flush()
    print(f"Seeded catalog with {len(SKUS)} products.\n")


def run(num_events: int, delay: float):
    stock_producer = StockMovementProducer()
    catalog_producer = ProductCatalogProducer()
    transfer_producer = WarehouseTransferProducer()

    seed_catalog(catalog_producer)

    movement_weights = {"RECEIVE": 0.3, "PICK": 0.55, "ADJUSTMENT": 0.1, "TRANSFER": 0.05}

    for i in range(num_events):
        sku = random.choice(SKUS)
        warehouse = random.choice(WAREHOUSES)
        roll = random.random()

        if roll < movement_weights["RECEIVE"]:
            event = stock_producer.send_movement(
                sku=sku, warehouse_id=warehouse, movement_type="RECEIVE", quantity=random.randint(10, 100)
            )
            print(f"[{i+1}/{num_events}] RECEIVE  {event['sku']} +{event['quantity']} @ {warehouse}")

        elif roll < movement_weights["RECEIVE"] + movement_weights["PICK"]:
            event = stock_producer.send_movement(
                sku=sku, warehouse_id=warehouse, movement_type="PICK", quantity=random.randint(1, 15)
            )
            print(f"[{i+1}/{num_events}] PICK     {event['sku']} -{event['quantity']} @ {warehouse}")

        elif roll < movement_weights["RECEIVE"] + movement_weights["PICK"] + movement_weights["ADJUSTMENT"]:
            delta = random.choice([-1, 1]) * random.randint(1, 5)
            event = stock_producer.send_movement(
                sku=sku, warehouse_id=warehouse, movement_type="ADJUSTMENT", quantity=delta
            )
            print(f"[{i+1}/{num_events}] ADJUST   {event['sku']} {delta:+d} @ {warehouse}")

        else:
            other_warehouse = random.choice([w for w in WAREHOUSES if w != warehouse])
            event = transfer_producer.send_transfer(
                sku=sku, from_warehouse=warehouse, to_warehouse=other_warehouse, quantity=random.randint(1, 20)
            )
            print(f"[{i+1}/{num_events}] TRANSFER {event['sku']} {warehouse} -> {other_warehouse}")

        time.sleep(delay)

    stock_producer.flush()
    transfer_producer.flush()
    print("\nDone generating events. Start the consumers to see them processed:")
    print("  python -m consumers.inventory_tracker_consumer")
    print("  python -m consumers.catalog_consumer")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate demo warehouse events")
    parser.add_argument("--events", type=int, default=100, help="Number of movement/transfer events to generate")
    parser.add_argument("--delay", type=float, default=0.1, help="Delay in seconds between events")
    args = parser.parse_args()

    run(args.events, args.delay)
