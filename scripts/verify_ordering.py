"""Prove Kafka's per-partition ordering on the real recorded trades (CRYPTO-24).

Reads crypto.raw.trades from the first to the last message of every partition (read-only,
no group offsets are committed) and checks the guarantees in cryptopulse.ordering.
"""
import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, KafkaError, TopicPartition  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from cryptopulse.ordering import OrderingChecker  # noqa: E402
from cryptopulse.routing import SYMBOL_PARTITIONS  # noqa: E402


def build_consumer() -> Consumer:
    load_dotenv()
    return Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS",
                                       "localhost:9092,localhost:9094,localhost:9096"),
        "group.id": f"verify-ordering-{uuid.uuid4().hex[:6]}",
        "enable.auto.commit": False,
        "log.connection.close": False,
    })


def collect(consumer, topic: str, checker: OrderingChecker, idle_timeout: float = 20.0) -> dict:
    """Read every partition from its first offset to its last. Returns {partition: (low, high)}."""
    meta = consumer.list_topics(topic, timeout=10).topics[topic]
    bounds = {}
    for p in sorted(meta.partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        bounds[p] = (low, high)
    consumer.assign([TopicPartition(topic, p, low) for p, (low, _) in bounds.items()])
    pending = {p for p, (low, high) in bounds.items() if high > low}
    last_progress = time.monotonic()
    while pending and time.monotonic() - last_progress < idle_timeout:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[error] {msg.error()}", file=sys.stderr)
            continue
        last_progress = time.monotonic()
        p, offset = msg.partition(), msg.offset()
        data = json.loads(msg.value())
        checker.feed(p, offset, msg.key().decode(), int(data["trade_id"]), int(data["trade_time_ms"]))
        if offset >= bounds[p][1] - 1:
            pending.discard(p)
    if pending:
        print(f"WARNING: timed out waiting for partitions {sorted(pending)}")
    consumer.close()
    return bounds


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="crypto.raw.trades")
    args = ap.parse_args()

    checker = OrderingChecker(SYMBOL_PARTITIONS)
    bounds = collect(build_consumer(), args.topic, checker)

    print(f"Topic {args.topic}\n")
    print("1) Each partition has its OWN offset sequence (all start from their own first offset):")
    print(f"   {'partition':<10}{'first':>8}{'last':>10}{'messages':>10}{'offset gaps':>13}")
    for p in sorted(bounds):
        print(f"   {p:<10}{checker.part_first.get(p, '-'):>8}{checker.part_last.get(p, '-'):>10}"
              f"{checker.part_count.get(p, 0):>10}{checker.offset_gaps.get(p, 0):>13}")

    print("\n2) Each symbol lives on exactly one partition and its trade_id only goes up:")
    print(f"   {'symbol':<9}{'partition':>10}{'messages':>10}{'id went back':>14}"
          f"{'duplicates':>12}{'skipped ids*':>14}{'time went back':>16}")
    for s in sorted(checker.sym_count):
        print(f"   {s:<9}{str(sorted(checker.sym_parts[s])):>10}{checker.sym_count[s]:>10}"
              f"{checker.id_regressions[s]:>14}{checker.duplicates[s]:>12}"
              f"{checker.missing_ids[s]:>14}{checker.ts_regressions[s]:>16}")
    print("   * skipped ids are trades that happened while the producer was not running.")

    print("\n3) Arrival order across partitions is NOT meaningful (first 12 messages received):")
    for p, off, sym in checker.arrival_sample:
        print(f"   partition {p} offset {off:<6} {sym}")

    problems = checker.failures()
    for prob in problems:
        print(f"\nFAILED: {prob}")
    print("\nRESULT:", "PASS" if not problems and sum(checker.part_count.values()) else "FAIL")
    return 1 if problems or not sum(checker.part_count.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
