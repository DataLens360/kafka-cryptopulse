"""Postgres sink consumer: python scripts/run_sink.py trades|metrics|alerts  (CRYPTO-40..43).

Also refreshes one-minute candles every 15 s when run as the 'trades' sink.
"""
import argparse
import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.commit_loop import run_batch_loop  # noqa: E402
from cryptopulse.db import connect, migrate  # noqa: E402
from cryptopulse.kafka_clients import install_stop_handlers, make_consumer  # noqa: E402
from cryptopulse.logging_setup import setup_logging  # noqa: E402
from cryptopulse.sinks import SINKS, PostgresSink, refresh_ohlcv  # noqa: E402

log = logging.getLogger("run_sink")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("kind", choices=sorted(SINKS))
    ap.add_argument("--group", default=None)
    ap.add_argument("--seconds", type=int, default=0)
    ap.add_argument("--from-latest", action="store_true")
    args = ap.parse_args()
    setup_logging()

    conn = connect(autocommit=True)   # transaction() then does a real BEGIN...COMMIT
    migrate(conn)
    conn.commit()
    sink = PostgresSink(args.kind, conn)
    next_candle = [0.0]
    if args.kind == "trades":
        inner = sink

        def with_candles(msgs):
            out = inner(msgs)
            if time.monotonic() >= next_candle[0]:
                next_candle[0] = time.monotonic() + 15
                since = datetime.now(timezone.utc) - timedelta(minutes=10)
                try:
                    refresh_ohlcv(conn, since)
                except Exception:
                    log.exception("candle refresh failed (will retry)")
            return out
        handler = with_candles
    else:
        handler = sink

    stop = install_stop_handlers()
    deadline = time.monotonic() + args.seconds if args.seconds else None

    class _Stop:
        def is_set(self):
            return stop.is_set() or (deadline is not None and time.monotonic() > deadline)

    consumer = make_consumer(args.group or f"cryptopulse-sink-{args.kind}", [sink.topic],
                             "latest" if args.from_latest else "earliest")
    log.info("%s sink started", args.kind)
    try:
        n = run_batch_loop(consumer, handler, stop=_Stop())
    finally:
        consumer.close()
        if args.kind == "trades":
            try:
                refresh_ohlcv(conn, datetime.now(timezone.utc) - timedelta(minutes=10))
            except Exception:
                log.exception("final candle refresh failed")
        conn.close()
    log.info("stopped: records=%d rows_attempted=%d unreadable=%d", n, sink.inserted_attempts, sink.bad)
    return 0


if __name__ == "__main__":
    sys.exit(main())
