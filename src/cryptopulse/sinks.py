"""Kafka -> PostgreSQL sinks (CRYPTO-40, 41, 42) and 1-minute candles (CRYPTO-43).

Order of operations for every batch (this IS the guarantee):
    1. write rows  (INSERT ... ON CONFLICT ...)
    2. COMMIT the database transaction
    3. only then the caller commits Kafka offsets
Crash between 2 and 3  -> batch is read again -> inserts hit the primary key and are ignored.
Crash before 2         -> transaction rolled back -> nothing half-written, batch read again.
So every record ends up in Postgres exactly once, even though Kafka delivers at-least-once.
"""
import json
import logging
from datetime import datetime, timezone

from psycopg.types.json import Jsonb

from cryptopulse.settings import ALERTS_TOPIC, METRICS_TOPIC, TRADES_TOPIC

log = logging.getLogger("cryptopulse.sinks")


def ts(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def trade_row(msg) -> tuple:
    d = json.loads(msg.value())
    return (d["symbol"], d["trade_id"], d["price"], d["quantity"], d["buyer_is_maker"],
            ts(d["event_time_ms"]), ts(d["trade_time_ms"]), msg.partition(), msg.offset())


def metric_row(msg) -> tuple:
    d = json.loads(msg.value())
    return (d["symbol"], d["window_seconds"], ts(d["window_end_ms"]), d["trade_count"], d["volume"],
            d["vwap"], d["return_pct"], d["volatility"])


def alert_row(msg) -> tuple:
    d = json.loads(msg.value())
    return (d["alert_key"], d["symbol"], d["rule"], d["severity"], d["message"],
            Jsonb(d.get("details") or {}), ts(d["triggered_at_ms"]))


SINKS = {
    "trades": (TRADES_TOPIC, trade_row,
               "INSERT INTO trades (symbol, trade_id, price, quantity, is_buyer_maker, event_time, "
               "trade_time, kafka_partition, kafka_offset) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
               "ON CONFLICT (symbol, trade_id) DO NOTHING"),
    "metrics": (METRICS_TOPIC, metric_row,
                "INSERT INTO metrics (symbol, window_seconds, window_end, trade_count, volume, vwap, "
                "return_pct, volatility) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (symbol, window_seconds, window_end) DO UPDATE SET "
                "trade_count = EXCLUDED.trade_count, volume = EXCLUDED.volume, vwap = EXCLUDED.vwap, "
                "return_pct = EXCLUDED.return_pct, volatility = EXCLUDED.volatility"),
    "alerts": (ALERTS_TOPIC, alert_row,
               "INSERT INTO alerts (alert_key, symbol, rule, severity, message, details, triggered_at) "
               "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (alert_key) DO NOTHING"),
}


class PostgresSink:
    """on_batch for run_batch_loop. Returns None so offsets commit AFTER the DB commit."""

    def __init__(self, kind: str, conn):
        self.topic, self._row, self._sql = SINKS[kind]
        self.kind, self.conn = kind, conn
        self.inserted_attempts = 0
        self.bad = 0

    def __call__(self, msgs):
        rows = []
        for m in msgs:
            try:
                rows.append(self._row(m))
            except (ValueError, KeyError, TypeError) as exc:
                self.bad += 1
                log.warning("skipping unreadable %s record at %s[%s]@%s: %s",
                            self.kind, m.topic(), m.partition(), m.offset(), exc)
        if rows:
            try:
                with self.conn.transaction():
                    with self.conn.cursor() as cur:
                        cur.executemany(self._sql, rows)
            except Exception:
                log.exception("database write failed, batch NOT committed to Kafka")
                raise
        self.inserted_attempts += len(rows)
        return None


OHLCV_SQL = """
INSERT INTO ohlcv_1m (symbol, bucket_start, open, high, low, close, volume, trade_count)
SELECT symbol,
       date_trunc('minute', trade_time) AS bucket,
       (array_agg(price ORDER BY trade_time, trade_id))[1],
       max(price), min(price),
       (array_agg(price ORDER BY trade_time DESC, trade_id DESC))[1],
       sum(quantity), count(*)
FROM trades
WHERE trade_time >= %(since)s
GROUP BY symbol, date_trunc('minute', trade_time)
ON CONFLICT (symbol, bucket_start) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, trade_count = EXCLUDED.trade_count
"""


def refresh_ohlcv(conn, since: datetime) -> int:
    """Rebuild one-minute candles for every minute at/after `since` (aligned down to the minute).
    Idempotent: rebuilding the same minutes gives the same rows. Returns rows written."""
    since = since.replace(second=0, microsecond=0)
    with conn.transaction():
        cur = conn.execute(OHLCV_SQL, {"since": since})
        return cur.rowcount
