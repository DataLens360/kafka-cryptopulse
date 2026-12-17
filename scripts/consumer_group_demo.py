"""Watch Kafka assign partitions to 1, 2, 3 and 4 consumers in one group (CRYPTO-25).

Starts consumers one at a time (same group.id), waits for each rebalance to settle, and prints
who owns which partition and how many messages each consumer received during that stage.
Then closes consumer-1 to show a rebalance when a member leaves.

Keep the producer running in another terminal so there is data to count:
  python scripts/run_producer.py --seconds 150
"""
import argparse
import os
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from cryptopulse.group_check import evaluate  # noqa: E402

PARTITIONS = {0, 1, 2}
lock = threading.Lock()
assignments = {}        # name -> sorted list of partitions it owns right now
stage_msgs = Counter()  # name -> messages received in the current stage
events = []             # (seconds, name, event, partitions)
T0 = time.monotonic()


def log_event(name, event, parts):
    with lock:
        events.append((time.monotonic() - T0, name, event, sorted(parts)))


class Worker(threading.Thread):
    def __init__(self, name, topic, group):
        super().__init__(daemon=True)
        self.name, self.topic, self.group = name, topic, group
        self.stop_flag = threading.Event()

    def run(self):
        load_dotenv()
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS",
                                           "localhost:9092,localhost:9094,localhost:9096"),
            "group.id": self.group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
            "log.connection.close": False,
        })

        def on_assign(c, parts):
            ps = [p.partition for p in parts]
            with lock:
                assignments[self.name] = sorted(ps)
            log_event(self.name, "assigned", ps)

        def on_revoke(c, parts):
            with lock:
                assignments[self.name] = []
            log_event(self.name, "revoked", [p.partition for p in parts])

        consumer.subscribe([self.topic], on_assign=on_assign, on_revoke=on_revoke)
        try:
            while not self.stop_flag.is_set():
                msg = consumer.poll(0.5)
                if msg is not None and not msg.error():
                    with lock:
                        stage_msgs[self.name] += 1
        finally:
            consumer.close()          # leaves the group at once => triggers a rebalance
            with lock:
                assignments.pop(self.name, None)


def snapshot(title, workers, settle):
    with lock:
        stage_msgs.clear()
    time.sleep(settle)
    with lock:
        snap = {w.name: list(assignments.get(w.name, [])) for w in workers}
        counts = {w.name: stage_msgs[w.name] for w in workers}
    print(f"\n--- {title} ---")
    for name, parts in snap.items():
        state = f"partitions {parts}" if parts else "IDLE (no partitions)"
        print(f"  {name:<12} {state:<28} messages this stage: {counts[name]}")
    problems = evaluate(snap, PARTITIONS)
    for p in problems:
        print(f"  PROBLEM: {p}")
    return not problems


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="crypto.raw.trades")
    ap.add_argument("--group", default=f"demo-group-{uuid.uuid4().hex[:6]}")
    ap.add_argument("--settle", type=int, default=15, help="seconds to wait after each change")
    args = ap.parse_args()
    print(f"Topic {args.topic}, group '{args.group}', 3 partitions. Settle time {args.settle}s per stage.")

    workers, ok = [], True
    try:
        for n in range(1, 5):
            w = Worker(f"consumer-{n}", args.topic, args.group)
            w.start()
            workers.append(w)
            ok &= snapshot(f"{n} consumer{'s' if n > 1 else ''} in the group", workers, args.settle)
        first = workers.pop(0)
        first.stop_flag.set()
        first.join(timeout=15)
        ok &= snapshot("consumer-1 left the group (3 remain)", workers, args.settle)
    except KeyboardInterrupt:
        print("\nInterrupted.")
        ok = False
    finally:
        for w in workers:
            w.stop_flag.set()
        for w in workers:
            w.join(timeout=15)

    print("\n=== Rebalance event log (seconds since start) ===")
    for t, name, event, parts in events:
        print(f"  {t:6.1f}s  {name:<11} {event:<9} {parts}")
    print("\nRESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
