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
