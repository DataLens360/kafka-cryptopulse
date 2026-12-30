"""Whole pipeline logic with an in-memory Kafka: trades -> metrics -> alerts -> Postgres sinks.
Only the broker is faked; windows, alert rules, handlers, the batch loop and the SQL are the real code."""
import json
from decimal import Decimal as D

import pytest

from cryptopulse.alerts import AlertEngine
from cryptopulse.alerts_app import AlertBatchHandler
from cryptopulse.commit_loop import run_batch_loop
from cryptopulse.metrics_app import MetricsBatchHandler
from cryptopulse.routing import SYMBOL_PARTITIONS
from cryptopulse.settings import ALERTS_TOPIC, METRICS_TOPIC, TRADES_TOPIC
from cryptopulse.windows import MetricsEngine


class Msg:
    def __init__(self, topic, partition, offset, value):
        self._t, self._p, self._o, self._v = topic, partition, offset, json.dumps(value).encode()

    def topic(self): return self._t
    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v
    def error(self): return None


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs, self.commits = list(msgs), []

    def consume(self, n, timeout):
        out, self.msgs = self.msgs[:n], self.msgs[n:]
        return out

    def commit(self, offsets, asynchronous):
        assert asynchronous is False
        self.commits.append({(tp.topic, tp.partition): tp.offset for tp in offsets})


class FakePublisher:
    def __init__(self, fail_flush=False):
        self.records, self.fail_flush = [], fail_flush

    def publish_record(self, topic, key, value, partition=None, timestamp=0):
        self.records.append((topic, key, json.loads(value), partition, timestamp))

    def flush(self, timeout=15):
        return 1 if self.fail_flush else 0


def trade_msgs(n=60, sym="BTCUSDT", start_ms=1_700_000_000_000, price0=100, topic=TRADES_TOPIC):
    p = SYMBOL_PARTITIONS[sym]
    return [Msg(topic, p, i, {"symbol": sym, "trade_id": i, "price": str(price0 + i % 4),
                              "quantity": "1", "trade_time_ms": start_ms + i * 700,
                              "event_time_ms": start_ms + i * 700, "buyer_is_maker": False})
            for i in range(n)]


def test_metrics_handler_publishes_to_metrics_topic_with_symbol_key_and_partition():
    pub = FakePublisher()
    h = MetricsBatchHandler(MetricsEngine([10], 0), pub)
    h(trade_msgs())
    assert pub.records, "no windows closed"
    topic, key, value, partition, ts = pub.records[0]
    assert (topic, key, partition) == (METRICS_TOPIC, b"BTCUSDT", SYMBOL_PARTITIONS["BTCUSDT"])
    assert value["trade_count"] > 0 and value["window_end_ms"] == ts and "vwap" in value


def test_batch_loop_commits_only_after_handler_and_uses_safe_offsets():
    msgs = trade_msgs()
    c, pub = FakeConsumer(msgs), FakePublisher()
    engine = MetricsEngine([10], 0)
    handled = run_batch_loop(c, MetricsBatchHandler(engine, pub), max_records=20, idle_timeout=0.01)
    assert handled == 60 and len(c.commits) == 3
    last = c.commits[-1][(TRADES_TOPIC, 0)]
    assert last < 60                      # held back: open windows must be replayed after a crash
    assert last == engine.safe_offsets()[0]


def test_failed_publish_flush_means_no_offset_commit():
    c = FakeConsumer(trade_msgs())
    with pytest.raises(RuntimeError, match="not committing"):
        run_batch_loop(c, MetricsBatchHandler(MetricsEngine([10], 0), FakePublisher(fail_flush=True)),
                       max_records=20, idle_timeout=0.01)
    assert c.commits == []


def test_crash_and_restart_gives_same_metrics_as_clean_run():
    msgs = trade_msgs(120)

    def metrics_of(pub):
        return {(r[2]["symbol"], r[2]["window_end_ms"]): r[2] for r in pub.records}

    clean_pub = FakePublisher()
    run_batch_loop(FakeConsumer(msgs), MetricsBatchHandler(MetricsEngine([10], 0), clean_pub),
                   max_records=25, idle_timeout=0.01)

    pub1, c1 = FakePublisher(), FakeConsumer(msgs[:70])                 # first life: dies after 70 msgs
    run_batch_loop(c1, MetricsBatchHandler(MetricsEngine([10], 0), pub1), max_records=25, idle_timeout=0.01)
    resume = c1.commits[-1][(TRADES_TOPIC, 0)]
    pub2 = FakePublisher()                                              # restart from committed offset
    run_batch_loop(FakeConsumer(msgs[resume:]), MetricsBatchHandler(MetricsEngine([10], 0), pub2),
                   max_records=25, idle_timeout=0.01)
    assert {**metrics_of(pub1), **metrics_of(pub2)} == metrics_of(clean_pub)


def test_unreadable_trade_is_skipped_but_offset_still_advances():
    bad = Msg(TRADES_TOPIC, 0, 0, {"oops": 1})
    c, pub = FakeConsumer([bad]), FakePublisher()
    h = MetricsBatchHandler(MetricsEngine([10], 0), pub)
    run_batch_loop(c, h, idle_timeout=0.01)
    assert h.bad == 1 and c.commits[-1][(TRADES_TOPIC, 0)] == 1


def test_alert_handler_reads_trades_and_metrics_and_publishes_alerts():
    eng = AlertEngine({"BTCUSDT": D(150)}, cooldown_seconds=60)
    pub = FakePublisher()
    h = AlertBatchHandler(eng, pub, metric_window_seconds=10)
    big = Msg(TRADES_TOPIC, 0, 0, {"symbol": "BTCUSDT", "trade_id": 1, "price": "200", "quantity": "1",
                                   "trade_time_ms": 1_700_000_000_000})
    other_window = Msg(METRICS_TOPIC, 0, 0, {"symbol": "BTCUSDT", "window_seconds": 60,
                                             "window_end_ms": 1, "volume": "1", "volatility": None})
    h([big, other_window])
    assert [(r[0], r[2]["rule"]) for r in pub.records] == [(ALERTS_TOPIC, "large_trade")]
    assert pub.records[0][1] == b"BTCUSDT"


try:
    from cryptopulse.db import connect
    connect().close()
    HAVE_DB = True
except Exception:
    HAVE_DB = False


@pytest.mark.skipif(not HAVE_DB, reason="PostgreSQL not reachable")
def test_end_to_end_into_postgres():
    from cryptopulse.db import migrate
    from cryptopulse.sinks import PostgresSink, refresh_ohlcv
    from datetime import datetime, timedelta, timezone

    conn = connect(autocommit=True)
    migrate(conn)
    conn.execute("TRUNCATE trades, metrics, alerts, ohlcv_1m RESTART IDENTITY")
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    trades = trade_msgs(80, start_ms=now_ms - 80 * 700 - 20_000, price0=100)
    spike = Msg(TRADES_TOPIC, 0, 80, {"symbol": "BTCUSDT", "trade_id": 80, "price": "500", "quantity": "10",
                                      "trade_time_ms": now_ms, "event_time_ms": now_ms, "buyer_is_maker": True})
    all_trades = trades + [spike]

    # 1) trades -> Postgres
    PostgresSink("trades", conn)(all_trades)
    # 2) trades -> metrics topic (fake) -> Postgres
    pub = FakePublisher()
    MetricsBatchHandler(MetricsEngine([10], 0), pub)(all_trades)
    metric_msgs = [Msg(METRICS_TOPIC, 0, i, r[2]) for i, r in enumerate(pub.records)]
    PostgresSink("metrics", conn)(metric_msgs)
    # 3) trades + metrics -> alerts topic (fake) -> Postgres
    apub = FakePublisher()
    AlertBatchHandler(AlertEngine({"BTCUSDT": D(1000)}, cooldown_seconds=5), apub, 10)(all_trades + metric_msgs)
    PostgresSink("alerts", conn)([Msg(ALERTS_TOPIC, 0, i, r[2]) for i, r in enumerate(apub.records)])
    refresh_ohlcv(conn, datetime.now(timezone.utc) - timedelta(minutes=5))

    assert conn.execute("SELECT count(*) FROM trades").fetchone()[0] == 81
    assert conn.execute("SELECT count(*) FROM metrics").fetchone()[0] == len(pub.records) > 0
    rules = {r[0] for r in conn.execute("SELECT rule FROM alerts")}
    assert "large_trade" in rules and "price_velocity" in rules
    assert conn.execute("SELECT sum(trade_count) FROM ohlcv_1m").fetchone()[0] == 81
    # exactly-once on replay: feeding everything again changes nothing
    PostgresSink("trades", conn)(all_trades)
    PostgresSink("metrics", conn)(metric_msgs)
    assert conn.execute("SELECT count(*) FROM trades").fetchone()[0] == 81
    assert conn.execute("SELECT count(*) FROM metrics").fetchone()[0] == len(pub.records)
