# Real-Time Inventory & Warehouse Tracking (Kafka Capstone)

## Scope note

This project is based on the Data Engineer Python Kafka training capstone structure,
adapted from the original e-commerce dataset to a **warehouse/inventory
management** scenario, and intentionally scoped down to **Days 1-4** of the
curriculum:

- Day 1 - Kafka Foundations (topic design, AdminClient)
- Day 2 - Data Flow
- Day 3 - Producers
- Day 4 - Consumers

**Not implemented (out of scope for this track):** Schema Registry/Avro
(Day 5), Faust stream processing (Day 6), Kafka Connect (Day 7), and
security/monitoring (Day 8). Events are plain JSON rather than Avro, and
there is no DLQ topic, Postgres sink, or Prometheus/Grafana stack - just
Kafka + Kafka UI.

## Business problem

A warehouse operation needs real-time visibility into stock levels across
multiple warehouses, instead of waiting on a nightly batch report to find
out about a stockout or a botched transfer.

## Topic design

| Topic                 | Partitions | Key           | Purpose                                    |
| --------------------- | :--------: | ------------- | ------------------------------------------ |
| `stock-movements`     |     3      | `sku`         | Stock in (RECEIVE), out (PICK), ADJUSTMENT |
| `product-catalog`     |     2      | `sku`         | Product CREATED / UPDATED / DISCONTINUED   |
| `warehouse-transfers` |     2      | `transfer_id` | Stock moving between warehouses            |

`stock-movements` gets the most partitions since it's the highest-volume
topic (every pick, receive, and adjustment generates one event). Keying by
`sku` keeps all events for a given product ordered on the same partition.

## Project structure

```
kafka-inventory-capstone/
  docker-compose.yml        # Kafka (KRaft) + Kafka UI
  requirements.txt
  config.py                 # shared config, topic names, partition counts
  admin/
    create_topics.py        # Day 1: topic creation via AdminClient
  producers/
    base_producer.py        # shared producer config + delivery callbacks
    stock_movement_producer.py
    product_catalog_producer.py
    warehouse_transfer_producer.py
  consumers/
    inventory_tracker_consumer.py  # main Day 4 showcase (see below)
    catalog_consumer.py            # second, independent consumer group
  demo/
    run_demo.py              # generates realistic warehouse activity
  data/                       # local JSON state files (git-ignored contents)
```

## What the consumers demonstrate (Day 4)

`inventory_tracker_consumer.py` is the centerpiece:

- Its own consumer group (`inventory-tracker`), subscribed to both
  `stock-movements` and `warehouse-transfers`
- **Manual offset commits** (`enable.auto.commit=False`) - offsets are only
  committed after a message is successfully applied to the running stock
  total
- A basic **idempotency check**: each event carries a `movement_id` or
  `transfer_id`, and already-seen ids are skipped, guarding against
  duplicate delivery under at-least-once semantics
- Graceful handling of `PARTITION_EOF`
- Running stock levels persisted to `data/stock_levels.json`

`catalog_consumer.py` shows a second, independent consumer group reading a
different topic, to demonstrate that consumer groups track offsets
independently of one another.

## Running it

1. Start Kafka:

   ```
   docker-compose up -d
   ```

2. Install Python dependencies:

   ```
   pip install -r requirements.txt
   ```

3. Create topics:

   ```
   python -m admin.create_topics
   ```

4. In one terminal, start the inventory tracker consumer:

   ```
   python -m consumers.inventory_tracker_consumer
   ```

5. In another terminal, start the catalog consumer:

   ```
   python -m consumers.catalog_consumer
   ```

6. In a third terminal, generate demo activity:

   ```
   python -m demo.run_demo --events 100
   ```

7. Watch the consumer terminals process events in real time, and check
   `data/stock_levels.json` / `data/product_catalog.json` for the resulting
   state. Kafka UI is available at http://localhost:8080 to inspect topics,
   partitions, and consumer group offsets directly.
