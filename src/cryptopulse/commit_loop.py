"""Process-then-commit consumer loop (CRYPTO-26).

The rule: an offset is committed ONLY after the handler has finished that message.
- handler raises  -> nothing is committed for that message; the error propagates.
- crash anywhere  -> on restart the group resumes at the last committed offset, so the
                     unfinished message is delivered again (at-least-once, never lost).
"""
import logging
import time

from confluent_kafka import KafkaError, KafkaException

log = logging.getLogger("cryptopulse.commit_loop")


def process_then_commit(consumer, handler, stop_after=None, idle_timeout: float = 30.0) -> int:
    """Poll messages, call handler(msg), then commit that message synchronously.

    consumer must be created with enable.auto.commit=False.
    stop_after:   stop once this many messages were handled and committed (None = no limit).
    idle_timeout: stop after this many seconds without any message.
    Returns the number of messages committed.
    """
    committed = 0
    last_message = time.monotonic()
    while stop_after is None or committed < stop_after:
        msg = consumer.poll(1.0)
        if msg is None:
            if time.monotonic() - last_message > idle_timeout:
                log.info("idle for %.0fs, stopping", idle_timeout)
                break
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())
        last_message = time.monotonic()
        handler(msg)                                   # if this raises, we never reach commit
        consumer.commit(message=msg, asynchronous=False)   # commits msg.offset() + 1
        committed += 1
    return committed


def run_batch_loop(consumer, on_batch, *, max_records: int = 500, max_wait: float = 1.0,
                   stop=None, idle_timeout=None, commit_offsets=None) -> int:
    """Batch version of process-then-commit (CRYPTO-42).

    on_batch(messages) does the real work (DB write + DB commit, or Kafka publish + flush).
    ONLY after it returns do we commit to Kafka. If it raises, nothing is committed and the
    exception propagates, so the batch is delivered again after a restart (at-least-once).

    on_batch may return a dict {(topic, partition): offset} of "safe" offsets to commit instead
    of the default (last message offset + 1 per partition). The metrics processor uses this so
    open windows are replayed after a crash.
    stop: object with is_set() (threading.Event) for graceful shutdown.
    Returns the number of messages handled.
    """
    from confluent_kafka import TopicPartition

    handled = 0
    last_message = time.monotonic()
    while stop is None or not stop.is_set():
        msgs = consumer.consume(max_records, max_wait)
        good = []
        for m in msgs:
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(m.error())
            good.append(m)
        if not good:
            if idle_timeout is not None and time.monotonic() - last_message > idle_timeout:
                break
            on_idle = getattr(on_batch, "on_idle", None)
            if on_idle:
                on_idle()
            continue
        last_message = time.monotonic()
        safe = on_batch(good)                      # raises -> no commit below
        if safe is None:
            safe = {}
            for m in good:
                safe[(m.topic(), m.partition())] = max(safe.get((m.topic(), m.partition()), 0),
                                                       m.offset() + 1)
        tps = [TopicPartition(t, p, o) for (t, p), o in safe.items()]
        if commit_offsets is not None:
            commit_offsets(tps)
        else:
            consumer.commit(offsets=tps, asynchronous=False)
        handled += len(good)
    return handled
