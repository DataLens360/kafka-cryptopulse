"""Kafka glue for the alert detector: trades + metrics -> crypto.alerts (CRYPTO-38)."""
import json
import logging
from decimal import Decimal

from cryptopulse.routing import SYMBOL_PARTITIONS
from cryptopulse.settings import ALERTS_TOPIC, METRICS_TOPIC, TRADES_TOPIC

log = logging.getLogger("cryptopulse.alerts")


class AlertBatchHandler:
    def __init__(self, engine, publisher, metric_window_seconds: int = 10):
        self.engine, self.pub = engine, publisher
        self.metric_window = metric_window_seconds
        self.emitted = 0
        self.bad = 0

    def _publish(self, alert):
        self.pub.publish_record(ALERTS_TOPIC, key=alert.symbol.encode(),
                                value=json.dumps(alert.to_dict()).encode(),
                                partition=SYMBOL_PARTITIONS.get(alert.symbol),
                                timestamp=alert.triggered_at_ms)
        self.emitted += 1
        log.info("ALERT %s %s: %s", alert.severity.upper(), alert.rule, alert.message)

    def __call__(self, msgs):
        for m in msgs:
            try:
                d = json.loads(m.value())
                if m.topic() == TRADES_TOPIC:
                    alerts = self.engine.on_trade(d["symbol"], d["trade_id"], Decimal(d["price"]),
                                                  Decimal(d["quantity"]), d["trade_time_ms"])
                elif m.topic() == METRICS_TOPIC:
                    alerts = self.engine.on_metric(d) if d["window_seconds"] == self.metric_window else []
                else:
                    alerts = []
            except (ValueError, KeyError, ArithmeticError) as exc:
                self.bad += 1
                log.warning("skipping unreadable record %s[%s]@%s: %s", m.topic(), m.partition(),
                            m.offset(), exc)
                continue
            for a in alerts:
                self._publish(a)
        if self.pub.flush(15):
            raise RuntimeError("alerts were not all delivered to Kafka; not committing offsets")
        return None            # default: commit last offset + 1 per partition
