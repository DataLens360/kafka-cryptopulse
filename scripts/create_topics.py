"""Create the five CryptoPulse topics. Safe to run repeatedly."""
import sys

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from topic_spec import BOOTSTRAP_SERVERS, TOPIC_CONFIG, TOPICS


def main() -> int:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    try:
        metadata = admin.list_topics(timeout=10)
    except KafkaException as exc:
        print(f"ERROR: cannot reach Kafka at {BOOTSTRAP_SERVERS}: {exc}")
        return 1

    broker_count = len(metadata.brokers)
    needed = max(t.replication_factor for t in TOPICS)
    print(f"Connected to Kafka. Brokers available: {broker_count}")
    if broker_count < needed:
        print(f"ERROR: replication factor {needed} needs at least {needed} brokers.")
        return 1

    existing = set(metadata.topics)
    skipped = [t.name for t in TOPICS if t.name in existing]
    to_create = [
        NewTopic(
            t.name,
            num_partitions=t.partitions,
            replication_factor=t.replication_factor,
            config=TOPIC_CONFIG,
        )
        for t in TOPICS
        if t.name not in existing
    ]

    created, failed = [], []
    if to_create:
        futures = admin.create_topics(to_create, request_timeout=30)
        for name, future in futures.items():
            try:
                future.result()
                created.append(name)
            except KafkaException as exc:
                if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                    skipped.append(name)
                else:
                    failed.append((name, str(exc)))

    print(f"Created: {created or 'none'}")
    print(f"Skipped (already exist): {skipped or 'none'}")
    for name, error in failed:
        print(f"FAILED: {name}: {error}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())