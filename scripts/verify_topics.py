"""Verify the CryptoPulse topics against the target spec."""
import sys

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource

from topic_spec import BOOTSTRAP_SERVERS, TOPIC_CONFIG, TOPICS

results = []  # (topic, check, ok, detail)


def record(topic: str, check: str, ok: bool, detail: str) -> None:
    results.append((topic, check, ok, detail))


def main() -> int:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    try:
        metadata = admin.list_topics(timeout=10)
    except KafkaException as exc:
        print(f"ERROR: cannot reach Kafka at {BOOTSTRAP_SERVERS}: {exc}")
        return 1

    min_isr = int(TOPIC_CONFIG["min.insync.replicas"])
    total_partitions = 0
    total_replicas = 0

    for spec in TOPICS:
        topic = metadata.topics.get(spec.name)
        if topic is None:
            record(spec.name, "exists", False, "topic not found")
            continue
        record(spec.name, "exists", True, "found")

        partitions = topic.partitions
        record(spec.name, "partition count", len(partitions) == spec.partitions,
               f"expected {spec.partitions}, actual {len(partitions)}")

        for pid, p in sorted(partitions.items()):
            total_partitions += 1
            total_replicas += len(p.replicas)
            label = f"partition {pid}"
            record(spec.name, f"{label} replication", len(p.replicas) == spec.replication_factor,
                   f"expected {spec.replication_factor}, replicas {list(p.replicas)}")
            record(spec.name, f"{label} leader", p.leader != -1, f"leader broker {p.leader}")
            record(spec.name, f"{label} ISR >= min ISR", len(p.isrs) >= min_isr,
                   f"ISR {list(p.isrs)}, min {min_isr}")
            record(spec.name, f"{label} ISR full", len(p.isrs) == spec.replication_factor,
                   f"ISR {list(p.isrs)} of replicas {list(p.replicas)}")

    # Topic configs
    resources = [ConfigResource(ConfigResource.Type.TOPIC, t.name)
                 for t in TOPICS if t.name in metadata.topics]
    if resources:
        for resource, future in admin.describe_configs(resources).items():
            try:
                actual = future.result()
            except KafkaException as exc:
                record(resource.name, "configs", False, str(exc))
                continue
            for key, expected in TOPIC_CONFIG.items():
                value = actual[key].value if key in actual else None
                record(resource.name, key, value == expected,
                       f"expected {expected}, actual {value}")

    # No unexpected crypto.* topics (duplicates / typos)
    expected_names = {t.name for t in TOPICS}
    extras = sorted(n for n in metadata.topics if n.startswith("crypto.") and n not in expected_names)
    record("(cluster)", "no unexpected crypto.* topics", not extras, f"extras: {extras or 'none'}")

    # Report
    failures = 0
    for topic, check, ok, detail in results:
        status = "PASS" if ok else "FAIL"
        failures += 0 if ok else 1
        print(f"[{status}] {topic:<20} {check:<28} {detail}")

    print()
    print(f"Topics found:       {sum(1 for t in TOPICS if t.name in metadata.topics)} / {len(TOPICS)}")
    print(f"Partitions checked: {total_partitions} (expected 13)")
    print(f"Replicas checked:   {total_replicas} (expected 39)")
    print(f"Checks failed:      {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())