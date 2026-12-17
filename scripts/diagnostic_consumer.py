"""Diagnostic Kafka consumer: look at what is really inside a topic (CRYPTO-23).

Read-only by design: it NEVER commits offsets, so it cannot disturb real consumers.
Examples:
  python scripts/diagnostic_consumer.py --topic crypto.raw.trades --max 10
  python scripts/diagnostic_consumer.py --topic crypto.raw.tickers --from-beginning --max 5
  python scripts/diagnostic_consumer.py --topic crypto.raw.trades --symbol BTCUSDT --partition 0
Press Ctrl+C to stop; a summary is printed.
"""
import argparse
import os
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, KafkaError  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from cryptopulse.diagnostics import format_record  # noqa: E402


def build_consumer(group_id: str, from_beginning: bool) -> Consumer:
    load_dotenv()
    return Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS",
                                       "localhost:9092,localhost:9094,localhost:9096"),
        "group.id": group_id,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": False,      # read-only: never move any group's offsets
        "log.connection.close": False,
    })


def run(consumer, args) -> Counter:
    """Poll until --max messages, --seconds idle/total limit, or Ctrl+C. Returns per-partition counts."""
    per_partition = Counter()
    seen = 0
    started = time.monotonic()

    def on_assign(c, partitions):
        print(f"[assigned] {[(p.topic, p.partition) for p in partitions]}", flush=True)

    def on_revoke(c, partitions):
        print(f"[revoked ] {[(p.topic, p.partition) for p in partitions]}", flush=True)

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    print(f"Listening on {args.topic} as group '{args.group}' "
          f"({'from beginning' if args.from_beginning else 'new messages only'}). Ctrl+C to stop.\n")
    try:
        while True:
            if args.seconds and time.monotonic() - started >= args.seconds:
                print(f"\n(time limit of {args.seconds}s reached)")
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[error] {msg.error()}", file=sys.stderr)
                continue
            if args.partition is not None and msg.partition() != args.partition:
                continue
            key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
            if args.symbol and key != args.symbol:
                continue
            print(format_record(msg.topic(), msg.partition(), msg.offset(), msg.key(),
                                msg.timestamp(), msg.headers(), msg.value()), flush=True)
            per_partition[msg.partition()] += 1
            seen += 1
            if args.max and seen >= args.max:
                break
    except KeyboardInterrupt:
        print("\nStopped by Ctrl+C.")
    finally:
        consumer.close()          # leaves the group cleanly so partitions are released at once
    return per_partition


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--topic", default="crypto.raw.trades")
    ap.add_argument("--group", default=f"diagnostic-{uuid.uuid4().hex[:6]}",
                    help="consumer group id (default: a fresh random one each run)")
    ap.add_argument("--from-beginning", action="store_true")
    ap.add_argument("--max", type=int, default=0, help="stop after N printed messages (0 = no limit)")
    ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = no limit)")
    ap.add_argument("--symbol", help="only show this key, e.g. BTCUSDT")
    ap.add_argument("--partition", type=int, help="only show this partition")
    args = ap.parse_args()

    counts = run(build_consumer(args.group, args.from_beginning), args)
    print("\n=== Summary ===")
    print(f"Messages shown: {sum(counts.values())}")
    for p in sorted(counts):
        print(f"  partition {p}: {counts[p]}")
    return 0 if counts else 1


if __name__ == "__main__":
    sys.exit(main())
