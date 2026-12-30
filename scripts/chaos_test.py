"""Failure drills (CRYPTO-54, 55). They PROVE the guarantees instead of assuming them.

  python scripts/chaos_test.py broker      # stop 1 broker mid-stream -> writes continue; restart -> recovers
  python scripts/chaos_test.py consumer    # SIGKILL the trades sink repeatedly -> Postgres still has every trade once
  python scripts/chaos_test.py replay      # replay the whole trades topic into Postgres -> row count unchanged

Needs the stack running (docker compose up -d), topics created, and some data in crypto.raw.trades.
Each drill prints PASS/FAIL. The broker drill stops and restarts the kafka-3 container ONLY.
"""
import argparse
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from confluent_kafka import Consumer, TopicPartition  # noqa: E402

from cryptopulse.db import connect  # noqa: E402
from cryptopulse.settings import TRADES_TOPIC, bootstrap_servers  # noqa: E402

PY = sys.executable


def run(*cmd, timeout=300) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=ROOT, capture_output=True, text=True, timeout=timeout)


def producer_run(seconds: int) -> tuple:
    r = run(PY, "scripts/run_producer.py", "--seconds", str(seconds), timeout=seconds + 90)
    return ("RESULT: PASS" in r.stdout), r.stdout


def kafka_trade_keys() -> set:
    """Every (symbol, trade_id) currently stored in crypto.raw.trades."""
    c = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": f"chaos-read-{uuid.uuid4().hex[:6]}",
                  "enable.auto.commit": False, "log.connection.close": False})
    keys = set()
    try:
        parts = sorted(c.list_topics(TRADES_TOPIC, timeout=10).topics[TRADES_TOPIC].partitions)
        ends = {p: c.get_watermark_offsets(TopicPartition(TRADES_TOPIC, p), timeout=10) for p in parts}
        c.assign([TopicPartition(TRADES_TOPIC, p, lo) for p, (lo, hi) in ends.items()])
        todo = {p for p, (lo, hi) in ends.items() if hi > lo}
        while todo:
            m = c.poll(3.0)
            if m is None:
                break
            if m.error():
                continue
            d = json.loads(m.value())
            keys.add((d["symbol"], d["trade_id"]))
            if m.offset() + 1 >= ends[m.partition()][1]:
                todo.discard(m.partition())
    finally:
        c.close()
    return keys


def db_trade_keys(conn) -> set:
    return set(conn.execute("SELECT symbol, trade_id FROM trades").fetchall())


def drill_broker() -> bool:
    print("1/4 baseline: producing 15 s with all 3 brokers up")
    ok, _ = producer_run(15)
    print("    ->", "PASS" if ok else "FAIL")
    if not ok:
        return False
    print("2/4 stopping kafka-3 (1 of 3 brokers; min.insync.replicas=2 still satisfiable)")
    run("docker", "compose", "stop", "kafka-3")
    try:
        time.sleep(8)
        ok_down, out = producer_run(20)
        print("    producing with 1 broker down ->", "PASS" if ok_down else "FAIL")
        if not ok_down:
            print(out[-800:])
    finally:
        print("3/4 starting kafka-3 again")
        run("docker", "compose", "start", "kafka-3")
    time.sleep(25)
    print("4/4 after recovery: producing 15 s")
    ok_after, _ = producer_run(15)
    print("    ->", "PASS" if ok_after else "FAIL")
    return ok_down and ok_after


def wait_for_sync(conn, timeout=180) -> tuple:
    """Wait until Postgres holds every trade that is in Kafka (or timeout)."""
    kafka = kafka_trade_keys()
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        have = db_trade_keys(conn)
        if kafka <= have:
            return kafka, have
        time.sleep(3)
    return kafka, db_trade_keys(conn)


def drill_consumer() -> bool:
    conn = connect(autocommit=True)
    group = f"chaos-sink-{uuid.uuid4().hex[:6]}"
    print(f"using a brand-new consumer group '{group}' (reads the topic from the start)")
    conn.execute("TRUNCATE trades")
    for i in range(1, 4):
        p = subprocess.Popen([PY, "scripts/run_sink.py", "trades", "--group", group], cwd=ROOT,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(7)
        p.kill()                                   # SIGKILL: no clean shutdown, no final commit
        p.wait()
        n = conn.execute("SELECT count(*) FROM trades").fetchone()[0]
        print(f"  crash {i}: killed the sink mid-run; Postgres has {n:,} trades so far")
    print("  final run: letting the sink catch up")
    p = subprocess.Popen([PY, "scripts/run_sink.py", "trades", "--group", group], cwd=ROOT,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        kafka, have = wait_for_sync(conn)
    finally:
        p.terminate()
        p.wait(timeout=30)
    dup = conn.execute("SELECT count(*) FROM (SELECT symbol, trade_id FROM trades GROUP BY 1,2 HAVING count(*)>1) x").fetchone()[0]
    missing = len(kafka - have)
    print(f"  trades in Kafka: {len(kafka):,}   in Postgres: {len(have):,}   missing: {missing}   duplicated: {dup}")
    return missing == 0 and dup == 0


def drill_replay() -> bool:
    conn = connect(autocommit=True)
    before = conn.execute("SELECT count(*) FROM trades").fetchone()[0]
    group = f"chaos-replay-{uuid.uuid4().hex[:6]}"
    print(f"replaying the whole topic with new group '{group}' (Postgres currently has {before:,} trades)")
    p = subprocess.Popen([PY, "scripts/run_sink.py", "trades", "--group", group], cwd=ROOT,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        kafka, have = wait_for_sync(conn)
        time.sleep(5)
    finally:
        p.terminate()
        p.wait(timeout=30)
    after = conn.execute("SELECT count(*) FROM trades").fetchone()[0]
    print(f"  Postgres after replay: {after:,} trades (was {before:,}); every Kafka trade present: {kafka <= db_trade_keys(conn)}")
    return kafka <= db_trade_keys(conn) and after >= before


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("drill", choices=["broker", "consumer", "replay"])
    args = ap.parse_args()
    ok = {"broker": drill_broker, "consumer": drill_consumer, "replay": drill_replay}[args.drill]()
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
