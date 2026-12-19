"""Runs against a REAL PostgreSQL (the one from docker compose). Skipped if it is not reachable."""
import json
from datetime import datetime, timedelta, timezone

import pytest

from cryptopulse.db import connect, migrate
from cryptopulse.sinks import PostgresSink, refresh_ohlcv

try:
    _c = connect()
    _c.close()
    HAVE_DB = True
except Exception:
    HAVE_DB = False

pytestmark = pytest.mark.skipif(not HAVE_DB, reason="PostgreSQL not reachable")


class Msg:
    def __init__(self, topic, value, partition=0, offset=0):
        self._t, self._v, self._p, self._o = topic, json.dumps(value).encode(), partition, offset

    def topic(self): return self._t
    def value(self): return self._v
    def partition(self): return self._p
    def offset(self): return self._o


@pytest.fixture
def conn():
    c = connect(autocommit=True)
    migrate(c)
    c.execute("TRUNCATE trades, metrics, alerts, ohlcv_1m RESTART IDENTITY")
    yield c
    c.close()


def trade(tid, price="100.5", qty="2", t=1_700_000_000_000, sym="BTCUSDT"):
    return {"event_type": "trade", "event_time_ms": t, "symbol": sym, "trade_id": tid,
            "price": price, "quantity": qty, "trade_time_ms": t, "buyer_is_maker": False}


def test_migrate_is_idempotent():
    c = connect()
    migrate(c)
    assert migrate(c) == []
    c.close()


def test_trades_insert_and_replay_is_ignored(conn):
    sink = PostgresSink("trades", conn)
    batch = [Msg("crypto.raw.trades", trade(i), 0, i) for i in range(5)]
    sink(batch)
    sink(batch)                                         # replay after a "crash before offset commit"
    assert conn.execute("SELECT count(*) FROM trades").fetchone()[0] == 5
    assert conn.execute("SELECT price FROM trades WHERE trade_id=0").fetchone()[0].to_eng_string() == "100.50000000"


def test_unreadable_record_is_skipped_not_fatal(conn):
    sink = PostgresSink("trades", conn)
    sink([Msg("crypto.raw.trades", {"nonsense": 1}), Msg("crypto.raw.trades", trade(1))])
    assert sink.bad == 1
    assert conn.execute("SELECT count(*) FROM trades").fetchone()[0] == 1


def test_failed_write_rolls_back_whole_batch_and_raises(conn):
    sink = PostgresSink("trades", conn)
    bad = trade(2); bad["price"] = "not-a-number"
    with pytest.raises(Exception):
        sink([Msg("crypto.raw.trades", trade(1)), Msg("crypto.raw.trades", bad)])
    conn.rollback()
    assert conn.execute("SELECT count(*) FROM trades").fetchone()[0] == 0     # nothing half-written


def test_metrics_upsert_replaces_same_window(conn):
    m = {"symbol": "BTCUSDT", "window_seconds": 10, "window_end_ms": 1_700_000_010_000, "trade_count": 3,
         "volume": "1.5", "vwap": "100", "return_pct": "0.1", "volatility": None}
    sink = PostgresSink("metrics", conn)
    sink([Msg("crypto.metrics", m)])
    sink([Msg("crypto.metrics", {**m, "trade_count": 9})])
    rows = conn.execute("SELECT trade_count FROM metrics").fetchall()
    assert rows == [(9,)]


def test_alerts_idempotent_by_key(conn):
    a = {"alert_key": "k1", "symbol": "BTCUSDT", "rule": "large_trade", "severity": "high",
         "message": "m", "triggered_at_ms": 1_700_000_000_000, "details": {"x": 1}}
    sink = PostgresSink("alerts", conn)
    sink([Msg("crypto.alerts", a)]); sink([Msg("crypto.alerts", a)])
    assert conn.execute("SELECT count(*), max(details->>'x') FROM alerts").fetchone() == (1, "1")


def test_invalid_severity_rejected_by_database(conn):
    a = {"alert_key": "k2", "symbol": "X", "rule": "r", "severity": "catastrophic",
         "message": "m", "triggered_at_ms": 1_700_000_000_000}
    with pytest.raises(Exception):
        PostgresSink("alerts", conn)([Msg("crypto.alerts", a)])


def test_ohlcv_candles_correct_and_idempotent(conn):
    base = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    ms = int(base.timestamp() * 1000)
    prices = [("10", 1000), ("12", 2000), ("9", 3000), ("11", 4000)]       # minute 12:00
    msgs = [Msg("crypto.raw.trades", trade(i, p, "1", ms + off), 0, i) for i, (p, off) in enumerate(prices)]
    msgs.append(Msg("crypto.raw.trades", trade(9, "20", "5", ms + 60_000), 0, 9))   # minute 12:01
    PostgresSink("trades", conn)(msgs)
    refresh_ohlcv(conn, base - timedelta(minutes=1))
    refresh_ohlcv(conn, base - timedelta(minutes=1))                                # idempotent
    rows = conn.execute("SELECT open, high, low, close, volume, trade_count FROM ohlcv_1m "
                        "ORDER BY bucket_start").fetchall()
    assert [tuple(float(x) for x in r) for r in rows] == [(10, 12, 9, 11, 4, 4), (20, 20, 20, 20, 5, 1)]


def test_committed_rows_are_visible_to_another_connection(conn):
    """The sink's DB commit must really have happened before Kafka offsets are committed."""
    PostgresSink("trades", conn)([Msg("crypto.raw.trades", trade(1))])
    other = connect()
    try:
        assert other.execute("SELECT count(*) FROM trades").fetchone()[0] == 1
    finally:
        other.close()
