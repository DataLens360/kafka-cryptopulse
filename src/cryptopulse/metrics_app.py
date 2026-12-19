"""Kafka glue for the metrics processor (CRYPTO-32): crypto.raw.trades -> crypto.metrics."""
import json
import logging
from decimal import Decimal

from cryptopulse.routing import SYMBOL_PARTITIONS
from cryptopulse.settings import METRICS_TOPIC, TRADES_TOPIC
from cryptopulse.windows import MetricsEngine, TradeTick

log = logging.getLogger("cryptopulse.metrics")


def tick_from_message(msg) -> TradeTick:
    d = json.loads(msg.value())
    return TradeTick(symbol=d["symbol"], trade_id=d["trade_id"], price=Decimal(d["price"]),
                     quantity=Decimal(d["quantity"]), trade_time_ms=d["trade_time_ms"],
                     partition=msg.partition(), offset=msg.offset())


def publish_metric(publisher, metric) -> None:
    publisher.publish_record(
        METRICS_TOPIC, key=metric.symbol.encode(),
        value=json.dumps(metric.to_dict()).encode(),
        partition=SYMBOL_PARTITIONS[metric.symbol], timestamp=metric.window_end_ms)


class MetricsBatchHandler:
    """on_batch for run_batch_loop: aggregate, publish closed windows, flush, return safe offsets."""

    def __init__(self, engine: MetricsEngine, publisher):
        self.engine, self.pub = engine, publisher
        self.emitted = 0
        self.bad = 0

    def __call__(self, msgs):
        for m in msgs:
            try:
                tick = tick_from_message(m)
            except (ValueError, KeyError, ArithmeticError) as exc:
                self.bad += 1
                log.warning("skipping unreadable trade at %s[%s]@%s: %s",
                            m.topic(), m.partition(), m.offset(), exc)
                self.engine.next_offset[m.partition()] = max(
                    self.engine.next_offset.get(m.partition(), 0), m.offset() + 1)
                continue
            for metric in self.engine.add(tick):
                publish_metric(self.pub, metric)
                self.emitted += 1
        for metric in self.engine.advance_all():
            publish_metric(self.pub, metric)
            self.emitted += 1
        if self.pub.flush(15):
            raise RuntimeError("metrics were not all delivered to Kafka; not committing offsets")
        return {(TRADES_TOPIC, p): off for p, off in self.engine.safe_offsets().items()}
