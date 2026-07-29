"""
Shared configuration for the inventory Kafka capstone project.

Scope note: this project intentionally covers Days 1-4 of the training
(foundations, data flow, producers, consumers) only.
"""

BOOTSTRAP_SERVERS = "localhost:9092"

# --- Topic names -----------------------------------------------------------
TOPIC_STOCK_MOVEMENTS = "stock-movements"
TOPIC_PRODUCT_CATALOG = "product-catalog"
TOPIC_WAREHOUSE_TRANSFERS = "warehouse-transfers"

# --- Topic design ----------------
# Partition counts are chosen based on expected relative event volume:
# stock-movements is the highest-volume topic (every pick/receive/adjustment
# generates one event), so it gets the most partitions. Keying by `sku`
# ensures all events for a given product land on the same partition,
# preserving per-product ordering.
TOPIC_CONFIG = {
    TOPIC_STOCK_MOVEMENTS: {
        "partitions": 3,
        "replication_factor": 1,
        "retention_ms": 7 * 24 * 60 * 60 * 1000 # 7 days
    },
    TOPIC_PRODUCT_CATALOG: {
        "partitions": 2,
        "replication_factor": 1,
        "retention_ms": 30 * 24 * 60 * 60 * 1000 # 30 days
    },
    TOPIC_WAREHOUSE_TRANSFERS: {
        "partitions": 2,
        "replication_factor": 1,
        "retention_ms": 7 * 24 * 60 * 60 * 1000 # days
    },
}

# --- Consumer groups ---------------------------------------------------------
CONSUMER_GROUP_INVENTORY_TRACKER = "inventory-tracker"
CONSUMER_GROUP_CATALOG = "catalog-consumer"

# Where the inventory tracker persists running stock levels (simple file-based
# state store
STOCK_STATE_FILE = "data/stock_levels.json"
SEEN_MOVEMENTS_FILE = "data/seen_movement_ids.json"
