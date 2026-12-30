"""Metrics processor: crypto.raw.trades -> windows -> crypto.metrics (CRYPTO-29..32).

Run:  python scripts/run_metrics.py            (runs until Ctrl+C)
      python scripts/run_metrics.py --seconds 60
Offsets are committed only after the produced metrics are flushed to Kafka, and only up to the
oldest trade still needed by an open window (see windows.MetricsEngine).
"""
import argparse
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.commit_loop import run_batch_loop  # noqa: E402
from cryptopulse.kafka_clients import install_stop_handlers, make_consumer  # noqa: E402
from cryptopulse.logging_setup import setup_logging  # noqa: E402
from cryptopulse.metrics_app import MetricsBatchHandler  # noqa: E402
from cryptopulse.publisher import Publisher  # noqa: E402
from cryptopulse.settings import TRADES_TOPIC, metric_windows, window_lateness_seconds  # noqa: E402
from cryptopulse.windows import MetricsEngine  # noqa: E402

log = logging.getLogger("run_metrics")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="cryptopulse-metrics")
    ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = run forever)")
    ap.add_argument("--from-latest", action="store_true", help="new group starts at the newest trades")
    args = ap.parse_args()
    setup_logging()

    stop = install_stop_handlers()
    engine = MetricsEngine(metric_windows(), window_lateness_seconds())
    pub = Publisher()
    handler = MetricsBatchHandler(engine, pub)
    consumer = make_consumer(args.group, [TRADES_TOPIC], "latest" if args.from_latest else "earliest")
    if args.seconds:
        deadline = time.monotonic() + args.seconds

        class _Timed:
            def is_set(self_inner):
                return stop.is_set() or time.monotonic() > deadline
        stop_obj = _Timed()
    else:
        stop_obj = stop
    log.info("metrics processor started: windows=%s group=%s", metric_windows(), args.group)
    try:
        n = run_batch_loop(consumer, handler, stop=stop_obj)
    finally:
        consumer.close()
    log.info("stopped: trades=%d metrics_emitted=%d late_dropped=%d unreadable=%d",
             n, handler.emitted, engine.late_dropped, handler.bad)
    return 0


if __name__ == "__main__":
    sys.exit(main())
