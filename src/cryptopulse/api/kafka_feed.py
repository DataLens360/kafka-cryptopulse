"""Background Kafka reader that feeds the WebSocket hub, plus Kafka status for /api/pipeline.

The feed uses a throw-away consumer group and starts at the NEWEST data: the dashboard shows what
is happening now. It never commits offsets, so it cannot disturb the real processing groups.
"""
import json
import logging
import threading
import time
import uuid

from confluent_kafka import Consumer, KafkaException, TopicPartition

from cryptopulse.settings import ALERTS_TOPIC, METRICS_TOPIC, TRADES_TOPIC, bootstrap_servers

log = logging.getLogger("cryptopulse.feed")
TOPIC_CHANNEL = {TRADES_TOPIC: "trades", METRICS_TOPIC: "metrics", ALERTS_TOPIC: "alerts"}
TRADE_MIN_INTERVAL = 0.25          # at most 4 trades/second/symbol reach the browser


class KafkaFeed(threading.Thread):
    def __init__(self, hub):
        super().__init__(daemon=True, name="kafka-feed")
        self.hub = hub
        self.stop_event = threading.Event()
        self.last_error = None
        self.messages = 0
        self._last_trade_sent = {}

    def run(self):
        while not self.stop_event.is_set():
            try:
                self._consume()
            except Exception as exc:               # broker down etc.: keep trying, never crash the API
                self.last_error = f"{type(exc).__name__}: {exc}"
                log.warning("kafka feed error (retrying in 5s): %s", self.last_error)
                self.stop_event.wait(5)

    def _consume(self):
        c = Consumer({"bootstrap.servers": bootstrap_servers(),
                      "group.id": f"cryptopulse-api-{uuid.uuid4().hex[:8]}",
                      "auto.offset.reset": "latest", "enable.auto.commit": False,
                      "log.connection.close": False})
        c.subscribe(list(TOPIC_CHANNEL))
        try:
            while not self.stop_event.is_set():
                m = c.poll(0.5)
                if m is None:
                    continue
                if m.error():
                    raise KafkaException(m.error())
                self.last_error = None
                self.handle(m.topic(), m.value())
        finally:
            c.close()

    def handle(self, topic: str, value: bytes) -> None:
        channel = TOPIC_CHANNEL.get(topic)
        if channel is None:
            return
        try:
            data = json.loads(value)
        except ValueError:
            return
        if channel == "trades":
            now = time.monotonic()
            if now - self._last_trade_sent.get(data.get("symbol"), 0) < TRADE_MIN_INTERVAL:
                return
            self._last_trade_sent[data.get("symbol")] = now
        self.messages += 1
        self.hub.publish(channel, {"type": channel[:-1], "data": data})

    def stop(self):
        self.stop_event.set()


def kafka_status(groups=("cryptopulse-metrics", "cryptopulse-alerts", "cryptopulse-sink-trades",
                         "cryptopulse-sink-metrics", "cryptopulse-sink-alerts")) -> dict:
    """High watermarks per topic and committed-offset lag per consumer group. Never raises."""
    topics = [TRADES_TOPIC, METRICS_TOPIC, ALERTS_TOPIC, "crypto.dlq"]
    expected = {TRADES_TOPIC: ["cryptopulse-metrics", "cryptopulse-alerts", "cryptopulse-sink-trades"],
                METRICS_TOPIC: ["cryptopulse-alerts", "cryptopulse-sink-metrics"],
                ALERTS_TOPIC: ["cryptopulse-sink-alerts"]}
    try:
        probe = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": "cryptopulse-api-probe",
                          "enable.auto.commit": False, "log.connection.close": False})
        try:
            md = probe.list_topics(timeout=2)
            out = {"topics": {}, "groups": {}}
            for t in topics:
                if t not in md.topics:
                    continue
                parts = list(md.topics[t].partitions)
                total = 0
                for p in parts:
                    lo, hi = probe.get_watermark_offsets(TopicPartition(t, p), timeout=3)
                    total += hi - lo
                out["topics"][t] = {"partitions": len(parts), "messages": total}
            for g in groups:
                lag, seen = 0, False
                g_consumer = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": g,
                                       "enable.auto.commit": False, "log.connection.close": False})
                try:
                    for t, readers in expected.items():
                        if g not in readers or t not in md.topics:
                            continue
                        tps = [TopicPartition(t, p) for p in md.topics[t].partitions]
                        for tp in g_consumer.committed(tps, timeout=3):
                            lo, hi = probe.get_watermark_offsets(TopicPartition(t, tp.partition), timeout=3)
                            pos = tp.offset if tp.offset >= 0 else lo
                            seen = seen or tp.offset >= 0
                            lag += max(0, hi - pos)
                finally:
                    g_consumer.close()
                out["groups"][g] = {"lag": lag, "has_committed": seen}
            return out
        finally:
            probe.close()
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
