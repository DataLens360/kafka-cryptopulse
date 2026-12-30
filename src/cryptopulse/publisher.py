"""Publish validated events to Kafka with durable settings (CRYPTO-18)."""
import logging
import os
from collections import Counter

from confluent_kafka import Producer
from dotenv import load_dotenv

from cryptopulse.dlq import DLQ_TOPIC, make_envelope
from cryptopulse.parsers import Event, to_json
from cryptopulse.routing import route

log = logging.getLogger("cryptopulse.publisher")


def producer_config() -> dict:
    load_dotenv()
    return {
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096"
        ),
        "acks": "all",
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 5,
        "message.timeout.ms": 10000,
        "linger.ms": 5,
        "log.connection.close": False,
    }


class Publisher:
    def __init__(self, producer=None):
        self.producer = producer or Producer(producer_config())
        self.queued = Counter()      # (topic, symbol) -> messages handed to Kafka
        self.delivered = Counter()   # (topic, symbol) -> broker confirmed
        self.failed = 0
        self.dlq_sent = 0            # DLQ records handed to Kafka
        self.dlq_failed = 0          # DLQ records that Kafka could not store
        self.partitions = {}         # (topic, symbol) -> set of partitions seen

    def _on_delivery(self, err, msg):
        symbol = msg.key().decode() if msg.key() else "?"
        if err is not None:
            self.failed += 1
            log.error("delivery failed topic=%s key=%s: %s", msg.topic(), symbol, err)
            self.send_to_dlq(make_envelope("delivery", "KafkaDeliveryError", str(err), msg.value(),
                                           source=f"producer:{msg.topic()}"))
            return
        self.delivered[(msg.topic(), symbol)] += 1
        self.partitions.setdefault((msg.topic(), symbol), set()).add(msg.partition())

    def _on_dlq_delivery(self, err, msg):
        # Deliberately NOT sending failures back to the DLQ: that would be an infinite loop.
        if err is not None:
            self.dlq_failed += 1
            log.error("DLQ record could not be stored (dropped, not retried): %s", err)

    def send_to_dlq(self, envelope: bytes) -> None:
        """Best effort: one attempt, never raises, never loops."""
        try:
            self.producer.produce(DLQ_TOPIC, value=envelope, on_delivery=self._on_dlq_delivery)
            self.dlq_sent += 1
        except Exception as exc:  # BufferError, KafkaException, ...
            self.dlq_failed += 1
            log.error("could not enqueue DLQ record (dropped): %s", exc)

    def publish(self, event: Event) -> None:
        topic, key, partition, ts = route(event)
        while True:
            try:
                self.producer.produce(
                    topic, value=to_json(event).encode(), key=key,
                    partition=partition, timestamp=ts, on_delivery=self._on_delivery,
                )
                break
            except BufferError:          # local queue full: let it drain, then retry
                self.producer.poll(0.5)
        self.queued[(topic, event.symbol)] += 1
        self.producer.poll(0)            # serve delivery callbacks

    def publish_record(self, topic: str, key: bytes, value: bytes, partition=None, timestamp=0) -> None:
        """Publish an already-serialised record (metrics, alerts). Same durability as publish()."""
        kwargs = {"value": value, "key": key, "on_delivery": self._on_delivery}
        if partition is not None:
            kwargs["partition"] = partition
        if timestamp:
            kwargs["timestamp"] = timestamp
        while True:
            try:
                self.producer.produce(topic, **kwargs)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.queued[(topic, key.decode() if key else "?")] += 1
        self.producer.poll(0)

    def flush(self, timeout: float = 15.0) -> int:
        """Wait for outstanding messages. Returns how many were NOT delivered."""
        return self.producer.flush(timeout)
