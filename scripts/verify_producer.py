"""Verify producer durability: delivery callbacks, acks=all, failures surfaced."""
import argparse
import json
import sys
import time
from collections import defaultdict
from itertools import cycle

from confluent_kafka import Producer

from producer_config import durable_producer_config, weak_producer_config

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="lab.durability")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--weak", action="store_true", help="use unsafe acks=1 settings")
    args = parser.parse_args()

    config = weak_producer_config() if args.weak else durable_producer_config()
    print("Producer settings:")
    for key in ("acks", "enable.idempotence", "max.in.flight.requests.per.connection", "message.timeout.ms"):
        print(f"  {key} = {config[key]}")

    delivered = []   # (symbol, partition, offset)
    failed = []      # (symbol, error text)

    def on_delivery(err, msg):
        symbol = msg.key().decode() if msg.key() else "?"
        if err is not None:
            failed.append((symbol, str(err)))
        else:
            delivered.append((symbol, msg.partition(), msg.offset()))

    producer = Producer(config)
    symbols = cycle(SYMBOLS)

    for seq in range(args.count):
        symbol = next(symbols)
        value = json.dumps({"symbol": symbol, "seq": seq, "ts": time.time()})
        while True:
            try:
                producer.produce(args.topic, key=symbol, value=value, on_delivery=on_delivery)
                break
            except BufferError:          # local queue full: serve callbacks, then retry
                producer.poll(1)
        producer.poll(0)

    unflushed = producer.flush(30)       # returns messages still waiting after 30 s

    print(f"\nSent: {args.count}  Delivered: {len(delivered)}  Failed: {len(failed)}  Unflushed: {unflushed}")
    for symbol, partition, offset in delivered:
        print(f"  OK     {symbol:<8} partition {partition} offset {offset}")
    for symbol, error in failed:
        print(f"  FAILED {symbol:<8} {error}")

    # Same key must always land in the same partition.
    partitions = defaultdict(set)
    for symbol, partition, _ in delivered:
        partitions[symbol].add(partition)
    consistent = all(len(p) == 1 for p in partitions.values())
    print(f"Key -> partition consistent: {consistent}")

    ok = len(delivered) == args.count and not failed and unflushed == 0
    print("RESULT:", "PASS" if ok else "FAIL (failures were surfaced, nothing lost silently)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())