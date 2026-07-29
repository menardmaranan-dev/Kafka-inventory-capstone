"""
Base Producer Class that implement lower-level producer operations.
Other producers can just inherit from this class and implement their own
event producing using their own schema.
"""

import json
import logging

from confluent_kafka import Producer

from config import BOOTSTRAP_SERVERS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


class BaseProducer:
    def __init__(self):
        self.producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "acks": "all",  # wait for full ISR ack (durability)
                "retries": 3,  # retry transient send failures
                "linger.ms": 10,  # small batching window
                "compression.type": "snappy",
                "enable.idempotence": True,  # avoid duplicate sends on retry
            }
        )

    def _delivery_callback(self, err, msg):
        if err is not None:
            logger.error(f"Delivery failed for key={msg.key()}: {err}")
        else:
            logger.info(
                f"Delivered to {msg.topic()} [partition {msg.partition()}] "
                f"@ offset {msg.offset()} (key={msg.key()})"
            )

    def send(self, topic: str, key: str, value: dict):
        """Serialize `value` as JSON and publish, keyed by `key`."""
        try:
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(value).encode("utf-8"),
                on_delivery=self._delivery_callback,
            )
            # poll() triggers delivery callbacks for previously sent messages
            self.producer.poll(0)
        except BufferError:
            logger.warning("Local producer queue is full, flushing and retrying...")
            self.producer.flush()
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(value).encode("utf-8"),
                on_delivery=self._delivery_callback,
            )
        except Exception as e:
            logger.error(f"Unexpected error producing to {topic}: {e}")
            raise

    def flush(self, timeout=10):
        self.producer.flush(timeout=timeout)
