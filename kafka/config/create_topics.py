"""
Topic initialisation
Creates all required topics with correct partition counts and retention.
"""

from confluent_kafka.admin import AdminClient, NewTopic
import logging, os, sys

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TOPICS = [
    # name,              partitions, replication, retention_ms
    ("orders",           6,          1,           604800000),   # 7 days
    ("payments",         6,          1,           604800000),
    ("user-events",      12,         1,           259200000),   # 3 days
    ("orders-enriched",  6,          1,           604800000),
    ("payment-alerts",   3,          1,           604800000),
    ("dlt-orders",       3,          1,           2592000000),  # 30 days (dead letter)
]

def create_topics(bootstrap_servers: str):
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())

    new_topics = []
    for name, partitions, replication, retention_ms in TOPICS:
        if name in existing:
            logger.info(f"Topic already exists: {name}")
            continue
        new_topics.append(NewTopic(
            topic=name,
            num_partitions=partitions,
            replication_factor=replication,
            config={"retention.ms": str(retention_ms),
                    "compression.type": "snappy",
                    "min.insync.replicas": "1"},
        ))

    if not new_topics:
        logger.info("All topics already exist.")
        return

    result = admin.create_topics(new_topics, request_timeout=30)
    for topic, future in result.items():
        try:
            future.result()
            logger.info(f"Created topic: {topic}")
        except Exception as e:
            logger.error(f"Failed to create {topic}: {e}")
            sys.exit(1)

if __name__ == "__main__":
    bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    logger.info(f"Connecting to {bs}")
    create_topics(bs)
