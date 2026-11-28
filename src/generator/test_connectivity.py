"""Verify Kafka SASL_PLAINTEXT / SCRAM-SHA-512 connectivity and required topics."""

import sys
from pathlib import Path
from confluent_kafka.admin import AdminClient

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.kafka_config import REQUIRED_TOPICS, get_base_kafka_conf, topic_name


def main() -> int:
    conf = get_base_kafka_conf()
    print(f"Connecting to Kafka broker(s): {conf['bootstrap.servers']} as {conf['sasl.username']}...")
    admin = AdminClient(conf)
    metadata = admin.list_topics(timeout=10)

    print(f"Connected! Cluster brokers online: {len(metadata.brokers)}")
    existing = set(metadata.topics.keys())

    missing = []
    for suffix in REQUIRED_TOPICS:
        full_name = topic_name(suffix)
        status = "OK" if full_name in existing else "MISSING"
        print(f"  [{status}] {full_name}")
        if status == "MISSING":
            missing.append(full_name)

    if missing:
        print(f"\nMissing {len(missing)} topic(s). Create them in the Kafka portal first.")
        return 1

    print(f"\nAll {len(REQUIRED_TOPICS)} zuban-kesari_* topics verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
