"""Move a consumer group's committed offsets so it re-reads (replays) data (CRYPTO-27).

The group must be STOPPED first (Kafka refuses to change a group that has live members).
Default is a dry run that only shows what would change.

  python scripts/replay_offsets.py --group cryptopulse-sink-trades --topic crypto.raw.trades --to earliest
  python scripts/replay_offsets.py --group cryptopulse-metrics --topic crypto.raw.trades --to timestamp --at 2026-12-19T10:00:00+00:00 --apply
  python scripts/replay_offsets.py --group g --topic t --to offset --at 100 --apply

Replaying is safe for this project because every sink is idempotent (primary keys / alert_key).
"""
import argparse
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, ConsumerGroupTopicPartitions  # noqa: E402

from cryptopulse.settings import bootstrap_servers  # noqa: E402


def target_offsets(consumer, topic, mode, at):
    md = consumer.list_topics(topic, timeout=5)
    parts = sorted(md.topics[topic].partitions)
    out = []
    for p in parts:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
        if mode == "earliest":
            off = low
        elif mode == "latest":
            off = high
        elif mode == "offset":
            off = min(max(int(at), low), high)
        else:                                     # timestamp
            ms = int(datetime.fromisoformat(at).timestamp() * 1000)
            res = consumer.offsets_for_times([TopicPartition(topic, p, ms)], timeout=5)[0]
            off = res.offset if res.offset >= 0 else high      # nothing newer -> end of partition
        out.append(TopicPartition(topic, p, off))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--to", required=True, choices=["earliest", "latest", "timestamp", "offset"])
    ap.add_argument("--at", help="ISO timestamp (with --to timestamp) or offset number (with --to offset)")
    ap.add_argument("--apply", action="store_true", help="really change the offsets (default: dry run)")
    args = ap.parse_args()
    if args.to in ("timestamp", "offset") and not args.at:
        ap.error("--at is required with --to timestamp/offset")

    probe = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": args.group,
                      "enable.auto.commit": False, "log.connection.close": False})
    try:
        current = {tp.partition: tp.offset for tp in probe.committed(
            [TopicPartition(args.topic, p) for p in probe.list_topics(args.topic, timeout=5)
             .topics[args.topic].partitions], timeout=5)}
        targets = target_offsets(probe, args.topic, args.to, args.at)
    finally:
        probe.close()

    print(f"group {args.group}, topic {args.topic}, move to {args.to}" + (f" {args.at}" if args.at else ""))
    print(f"{'partition':>9}{'current':>10}{'new':>10}")
    for t in targets:
        cur = current.get(t.partition, -1)
        print(f"{t.partition:>9}{('-' if cur < 0 else cur):>10}{t.offset:>10}")
    if not args.apply:
        print("\nDRY RUN: nothing changed. Add --apply (with the group stopped) to do it.")
        return 0

    admin = AdminClient({"bootstrap.servers": bootstrap_servers()})
    fut = admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions(args.group, targets)])[args.group]
    try:
        fut.result(timeout=15)
    except Exception as exc:
        print(f"\nFAILED: {exc}\nIs the group still running? Stop it and try again.")
        return 1
    print("\nDone. Start the consumer again; it will re-read from the new offsets.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
