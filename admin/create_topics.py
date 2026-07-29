"""
Topic management via the AdminClient.
Creates all topics needed for the inventory capstone with the partition
counts.
"""

import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka.admin import AdminClient, NewTopic
from config import BOOTSTRAP_SERVERS, TOPIC_CONFIG


def create_topics():
    admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    existing_topics = admin_client.list_topics(timeout=10).topics.keys()

    new_topics = []
    for topic_name, cfg in TOPIC_CONFIG.items():
        if topic_name in existing_topics:
            print(f"Topic '{topic_name}' already exists, skipping.")
            continue
        new_topics.append(
            NewTopic(
                topic_name,
                num_partitions=cfg["partitions"],
                replication_factor=cfg["replication_factor"],
                config={"retention.ms": str(cfg["retention_ms"])}
            )
        )

    if not new_topics:
        print("All topics already exist. Nothing to do.")
        return

    futures = admin_client.create_topics(new_topics)

    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"Created topic '{topic_name}'")
        except Exception as e:
            print(f"Failed to create topic '{topic_name}': {e}")


def list_topics():
    admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    metadata = admin_client.list_topics(timeout=10)
    print("\nCurrent topics on the cluster:")
    for topic in sorted(metadata.topics.keys()):
        if topic.startswith("_"):
            continue
        partitions = metadata.topics[topic].partitions
        print(f"  - {topic} ({len(partitions)} partitions)")


if __name__ == "__main__":
    create_topics()
    list_topics()
