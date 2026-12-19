"""Summarise the dead-letter queue (CRYPTO-56): what failed, where, why, and the newest examples.

    python scripts/dlq_report.py             # summary + last 5 records
    python scripts/dlq_report.py --last 20
Read-only: never commits offsets.
"""
import argparse
import json
import sys
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, TopicPartition  # noqa: E402

from cryptopulse.settings import DLQ_TOPIC, bootstrap_servers  # noqa: E402


def summarise(records: list) -> dict:
    return {"total": len(records),
            "by_stage": Counter(r.get("stage", "?") for r in records),
            "by_error": Counter(r.get("error_type", "?") for r in records),
            "top_reasons": Counter(r.get("error", "?")[:90] for r in records).most_common(5)}


def read_all() -> list:
    c = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": f"dlq-report-{uuid.uuid4().hex[:6]}",
                  "enable.auto.commit": False, "log.connection.close": False})
    out = []
    try:
        md = c.list_topics(DLQ_TOPIC, timeout=5)
        parts = sorted(md.topics[DLQ_TOPIC].partitions)
        ends = {}
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(DLQ_TOPIC, p), timeout=5)
            ends[p] = hi
        c.assign([TopicPartition(DLQ_TOPIC, p, 0) for p in parts])
        remaining = {p for p, hi in ends.items() if hi > 0}
        while remaining:
            m = c.poll(2.0)
            if m is None:
                break
            if m.error():
                continue
            try:
                out.append(json.loads(m.value()))
            except ValueError:
                out.append({"stage": "unreadable", "error_type": "NotJson", "error": "DLQ record is not JSON"})
            if m.offset() + 1 >= ends[m.partition()]:
                remaining.discard(m.partition())
    finally:
        c.close()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--last", type=int, default=5)
    args = ap.parse_args()
    records = read_all()
    s = summarise(records)
    print(f"DLQ records: {s['total']}")
    if not records:
        print("The dead-letter queue is empty. Nothing has failed.")
        return 0
    print("by stage     :", dict(s["by_stage"]))
    print("by error type:", dict(s["by_error"]))
    print("most common reasons:")
    for reason, n in s["top_reasons"]:
        print(f"  {n:>5}  {reason}")
    print(f"\nnewest {min(args.last, len(records))}:")
    for r in records[-args.last:]:
        print(f"  {r.get('failed_at', '?')}  [{r.get('stage')}] {r.get('error_type')}: {r.get('error', '')[:100]}")
        print(f"      payload: {r.get('original_payload', '')[:100]!r}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
