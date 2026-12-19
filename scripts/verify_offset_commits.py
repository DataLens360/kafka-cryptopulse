"""Prove commit-after-processing with three crash scenarios (CRYPTO-26).

Each scenario uses its own throw-away topic (1 partition, replication 3) holding messages
seq 0..19, and a consumer that "crashes" at seq 12 (K). Then a new consumer in the same group
restarts, and we look at what was committed and what got processed.

  A  commit AFTER processing, crash DURING processing of K   -> nothing lost, nothing repeated
  B  commit AFTER processing, crash AFTER K was processed
     but BEFORE its commit                                  -> K is processed twice (at-least-once)
  C  commit BEFORE processing (the anti-pattern), crash
     during processing of K                                 -> K is lost forever
The throw-away topics are deleted at the end.
"""
import json
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from cryptopulse.commit_loop import process_then_commit  # noqa: E402
from cryptopulse.publisher import producer_config  # noqa: E402

N, K = 20, 12


def bootstrap() -> str:
    load_dotenv()
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096")


def new_consumer(group: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap(),
        "group.id": group,
        "auto.offset.reset": "earliest",   # only used when the group has no committed offset
        "enable.auto.commit": False,       # WE decide when to commit
        "log.connection.close": False,
    })


def create_topic(admin, topic):
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=3,
                                            config={"min.insync.replicas": "2"})])
    futures[topic].result(timeout=30)


def delete_topics(admin, topics):
    for topic, fut in admin.delete_topics(topics, operation_timeout=30).items():
        try:
            fut.result(timeout=30)
        except Exception as exc:
            print(f"  (could not delete {topic}: {exc})")


def produce_sequence(topic):
    producer = Producer(producer_config())
    for i in range(N):
        producer.produce(topic, key=b"k", value=json.dumps({"seq": i}).encode())
    if producer.flush(30) != 0:
        raise RuntimeError("could not deliver the test messages")


def committed_offset(group, topic):
    consumer = new_consumer(group)
    offset = consumer.committed([TopicPartition(topic, 0)], timeout=15)[0].offset
    consumer.close()
    return offset if offset >= 0 else None


def seq_of(msg) -> int:
    return json.loads(msg.value())["seq"]


def read_one(consumer, timeout=45.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            return msg
    raise TimeoutError("no message received")


def restart_and_finish(group, topic, count, processed):
    """New consumer in the same group: handle `count` messages, committing after each."""
    first = []

    def handler(msg):
        s = seq_of(msg)
        if not first:
            first.append(s)
        processed.append(s)

    consumer = new_consumer(group)
    consumer.subscribe([topic])
    try:
        process_then_commit(consumer, handler, stop_after=count)
    finally:
        consumer.close()
    return first[0] if first else None


def scenario_a(topic, group):
    processed = []

    def handler(msg):
        s = seq_of(msg)
        if s == K:
            raise RuntimeError("simulated crash while processing")
        processed.append(s)

    consumer = new_consumer(group)
    consumer.subscribe([topic])
    try:
        process_then_commit(consumer, handler)
    except RuntimeError:
        pass
    finally:
        consumer.close()
    committed = committed_offset(group, topic)
    first = restart_and_finish(group, topic, N - K, processed)
    return committed, first, processed


def scenario_b(topic, group):
    processed = []
    consumer = new_consumer(group)
    consumer.subscribe([topic])
    try:
        while True:
            msg = read_one(consumer)
            s = seq_of(msg)
            processed.append(s)                      # work done...
            if s == K:
                break                                # ...crash before the commit
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
    committed = committed_offset(group, topic)
    first = restart_and_finish(group, topic, N - K, processed)
    return committed, first, processed


def scenario_c(topic, group):
    processed = []
    consumer = new_consumer(group)
    consumer.subscribe([topic])
    try:
        while True:
            msg = read_one(consumer)
            s = seq_of(msg)
            consumer.commit(message=msg, asynchronous=False)    # commit FIRST (the mistake)
            if s == K:
                break                                # crash while processing: work never done
            processed.append(s)
    finally:
        consumer.close()
    committed = committed_offset(group, topic)
    first = restart_and_finish(group, topic, N - K - 1, processed)
    return committed, first, processed


def main() -> int:
    run = uuid.uuid4().hex[:6]
    admin = AdminClient({"bootstrap.servers": bootstrap(), "log.connection.close": False})
    scenarios = [
        ("A  commit after processing, crash during K", scenario_a, K, K, [], []),
        ("B  crash after K processed, before commit", scenario_b, K, K, [], [K]),
        ("C  commit before processing (anti-pattern)", scenario_c, K + 1, K + 1, [K], []),
    ]
    topics, all_ok = [], True
    try:
        print(f"{N} messages per scenario (seq 0..{N - 1}); the consumer crashes at seq {K}.\n")
        for name, fn, want_committed, want_first, want_missing, want_dups in scenarios:
            topic = f"lab.commit.{name[0].lower()}.{run}"
            topics.append(topic)
            create_topic(admin, topic)
            produce_sequence(topic)
            committed, first, processed = fn(topic, f"group-{topic}")
            missing = sorted(set(range(N)) - set(processed))
            dups = sorted(s for s in set(processed) if processed.count(s) > 1)
            ok = (committed == want_committed and first == want_first
                  and missing == want_missing and dups == want_dups)
            all_ok &= ok
            print(f"{name}")
            print(f"   committed offset after crash : {committed}   (expected {want_committed})")
            print(f"   first seq after restart      : {first}   (expected {want_first})")
            print(f"   lost messages                : {missing}   (expected {want_missing})")
            print(f"   processed twice              : {dups}   (expected {want_dups})")
            print(f"   -> {'as expected' if ok else 'UNEXPECTED'}\n")
    finally:
        delete_topics(admin, topics)
    print("RESULT:", "PASS" if all_ok else "FAIL")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
