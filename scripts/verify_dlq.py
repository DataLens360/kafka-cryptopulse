"""Read crypto.dlq from the beginning and check every record has a useful envelope (CRYPTO-22)."""
import json
import os
import sys
import time
import uuid

from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv()
REQUIRED = ["failed_at", "stage", "error_type", "error", "source",
            "payload_size_bytes", "payload_truncated", "original_payload"]


def main() -> int:
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS",
                                       "localhost:9092,localhost:9094,localhost:9096"),
        "group.id": f"verify-dlq-{uuid.uuid4().hex[:8]}",   # fresh group => always reads from start
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "log.connection.close": False,
    })
    consumer.subscribe(["crypto.dlq"])
    records, idle_deadline = [], time.monotonic() + 15
    while time.monotonic() < idle_deadline:
        msg = consumer.poll(1.0)
        if msg is None:
            if records:      # got data, then went quiet: we have read everything
                break
            continue
        if msg.error():
            print(f"consumer error: {msg.error()}")
            continue
        records.append((msg.partition(), msg.offset(), msg.value()))
        idle_deadline = time.monotonic() + 3
    consumer.close()

    print(f"DLQ records read: {len(records)}\n")
    bad = 0
    for partition, offset, value in records:
        try:
            env = json.loads(value)
        except ValueError:
            bad += 1
            print(f"p{partition}@{offset}: NOT JSON")
            continue
        missing = [k for k in REQUIRED if k not in env]
        bad += bool(missing)
        print(f"p{partition}@{offset} stage={env.get('stage')} type={env.get('error_type')}")
        print(f"    error  : {env.get('error')}")
        print(f"    payload: {str(env.get('original_payload'))[:80]!r}")
        if missing:
            print(f"    MISSING FIELDS: {missing}")
    print("\nRESULT:", "PASS" if records and not bad else "FAIL")
    return 0 if records and not bad else 1


if __name__ == "__main__":
    sys.exit(main())
