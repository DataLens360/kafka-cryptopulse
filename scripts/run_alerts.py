"""Alert detector: crypto.raw.trades + crypto.metrics -> crypto.alerts (CRYPTO-34..38)."""
import argparse
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse import settings  # noqa: E402
from cryptopulse.alerts import AlertEngine  # noqa: E402
from cryptopulse.alerts_app import AlertBatchHandler  # noqa: E402
from cryptopulse.commit_loop import run_batch_loop  # noqa: E402
from cryptopulse.kafka_clients import install_stop_handlers, make_consumer  # noqa: E402
from cryptopulse.logging_setup import setup_logging  # noqa: E402
from cryptopulse.publisher import Publisher  # noqa: E402

log = logging.getLogger("run_alerts")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="cryptopulse-alerts")
    ap.add_argument("--seconds", type=int, default=0)
    ap.add_argument("--from-latest", action="store_true")
    args = ap.parse_args()
    setup_logging()

    engine = AlertEngine(settings.large_trade_thresholds(), settings.velocity_pct(),
                         settings.velocity_seconds(), settings.spike_multiple(),
                         settings.volatility_multiple(), settings.alert_cooldown_seconds())
    pub = Publisher()
    handler = AlertBatchHandler(engine, pub, settings.alert_metric_window())
    stop = install_stop_handlers()
    deadline = time.monotonic() + args.seconds if args.seconds else None

    class _Stop:
        def is_set(self):
            return stop.is_set() or (deadline is not None and time.monotonic() > deadline)

    consumer = make_consumer(args.group, [settings.TRADES_TOPIC, settings.METRICS_TOPIC],
                             "latest" if args.from_latest else "earliest")
    log.info("alert detector started: group=%s", args.group)
    try:
        n = run_batch_loop(consumer, handler, stop=_Stop())
    finally:
        consumer.close()
    log.info("stopped: records=%d alerts=%d suppressed_by_cooldown=%d unreadable=%d",
             n, handler.emitted, engine.suppressed, handler.bad)
    return 0


if __name__ == "__main__":
    sys.exit(main())
