import json
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from cryptopulse.api.app import create_app
from cryptopulse.api.hub import Hub
from cryptopulse.db import connect, migrate
from cryptopulse.sinks import PostgresSink, refresh_ohlcv

try:
    connect().close()
    HAVE_DB = True
except Exception:
    HAVE_DB = False
pytestmark = pytest.mark.skipif(not HAVE_DB, reason="PostgreSQL not reachable")


class Msg:
    def __init__(self, topic, value, offset=0):
        self._t, self._v, self._o = topic, json.dumps(value).encode(), offset
    def topic(self): return self._t
    def value(self): return self._v
    def partition(self): return 0
    def offset(self): return self._o


def ms(dt): return int(dt.timestamp() * 1000)


@pytest.fixture
def client():
    c = connect(autocommit=True)
    migrate(c)
    c.execute("TRUNCATE trades, metrics, alerts, ohlcv_1m RESTART IDENTITY")
    now = datetime.now(timezone.utc)
    trades = [Msg("t", {"symbol": s, "trade_id": i, "price": str(p), "quantity": "0.5",
                        "buyer_is_maker": False, "event_time_ms": ms(now) - 1000 * (10 - i),
                        "trade_time_ms": ms(now) - 1000 * (10 - i)}, i)
              for s, p in (("BTCUSDT", 60000), ("ETHUSDT", 3000)) for i in range(1, 6)]
    PostgresSink("trades", c)(trades)
    refresh_ohlcv(c, now - timedelta(minutes=5))
    PostgresSink("metrics", c)([Msg("m", {"symbol": "BTCUSDT", "window_seconds": 10,
        "window_end_ms": ms(now) - 10_000 * k, "trade_count": 5, "volume": "2.5", "vwap": "60000",
        "return_pct": "0.01", "volatility": "0.002"}) for k in range(3)])
    PostgresSink("alerts", c)([Msg("a", {"alert_key": f"k{i}", "symbol": "BTCUSDT", "rule": "large_trade",
        "severity": ["low", "medium", "high"][i % 3], "message": "big", "details": {"i": i},
        "triggered_at_ms": ms(now) - 1000 * i}) for i in range(6)])
    hub = Hub()
    app = create_app(hub=hub, start_kafka_feed=False,
                     kafka_status_fn=lambda: {"topics": {"crypto.raw.trades": {"partitions": 3, "messages": 10}},
                                              "groups": {}})
    with TestClient(app) as tc:
        tc.hub = hub
        yield tc
    c.close()


def test_health(client):
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/health/ready").json() == {"status": "ready", "database": "ok"}


def test_symbols_lists_all_five_with_latest_price(client):
    rows = client.get("/api/symbols").json()
    assert [r["symbol"] for r in rows] == ["BNBUSDT", "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"]
    btc = next(r for r in rows if r["symbol"] == "BTCUSDT")
    assert float(btc["price"]) == 60000 and btc["trades_last_minute"] == 5
    assert next(r for r in rows if r["symbol"] == "XRPUSDT")["price"] is None      # no trades yet


def test_trades_newest_first_limit_and_filter(client):
    rows = client.get("/api/trades?symbol=btcusdt&limit=3").json()
    assert [r["trade_id"] for r in rows] == [5, 4, 3] and {r["symbol"] for r in rows} == {"BTCUSDT"}
    assert len(client.get("/api/trades").json()) == 10


def test_validation_errors(client):
    assert client.get("/api/trades?symbol=DOGE").status_code == 404
    assert client.get("/api/trades?limit=0").status_code == 422
    assert client.get("/api/trades?limit=9999").status_code == 422
    assert client.get("/api/metrics?symbol=BTCUSDT&window=7").status_code == 422
    assert client.get("/api/metrics").status_code == 422
    assert client.get("/api/alerts?severity=scary").status_code == 422
    assert client.get("/api/ohlcv").status_code == 422


def test_metrics_endpoints(client):
    latest = client.get("/api/metrics/latest?window=10").json()
    assert len(latest) == 1 and latest[0]["symbol"] == "BTCUSDT"
    rows = client.get("/api/metrics?symbol=BTCUSDT&window=10&limit=2").json()
    assert len(rows) == 2 and rows[0]["window_end"] > rows[1]["window_end"]


def test_alerts_filters(client):
    assert len(client.get("/api/alerts").json()) == 6
    highs = client.get("/api/alerts?severity=high").json()
    assert len(highs) == 2 and all(a["severity"] == "high" for a in highs)
    assert client.get("/api/alerts?symbol=ETHUSDT").json() == []
    assert client.get("/api/alerts?limit=1").json()[0]["details"] == {"i": 0}


def test_ohlcv(client):
    rows = client.get("/api/ohlcv?symbol=BTCUSDT").json()
    assert rows and rows[0]["trade_count"] >= 1 and float(rows[0]["high"]) == 60000


def test_pipeline_report(client):
    p = client.get("/api/pipeline").json()
    assert p["tables"]["trades"]["rows"] == 10 and p["tables"]["trades"]["age_seconds"] < 30
    assert p["kafka"]["topics"]["crypto.raw.trades"]["messages"] == 10
    assert p["api"]["requests"] >= 0 and "websocket" in p
    assert "X-Response-Time-ms" in client.get("/health").headers


def test_websocket_receives_events_published_from_another_thread(client):
    with client.websocket_connect("/ws/alerts") as ws:
        threading.Timer(0.2, lambda: client.hub.publish(
            "alerts", {"type": "alert", "data": {"symbol": "BTCUSDT", "rule": "x"}})).start()
        assert ws.receive_json()["data"]["rule"] == "x"


def test_websocket_symbol_filter(client):
    with client.websocket_connect("/ws/metrics?symbol=ETHUSDT") as ws:
        def send():
            time.sleep(0.2)
            client.hub.publish("metrics", {"type": "metric", "data": {"symbol": "BTCUSDT"}})
            client.hub.publish("metrics", {"type": "metric", "data": {"symbol": "ETHUSDT"}})
        threading.Thread(target=send).start()
        assert ws.receive_json()["data"]["symbol"] == "ETHUSDT"


def test_websocket_unknown_symbol_rejected(client):
    with pytest.raises(Exception):
        with client.websocket_connect("/ws/trades?symbol=DOGE") as ws:
            ws.receive_json()


def test_slow_client_drops_oldest_instead_of_blocking():
    import asyncio
    hub = Hub(queue_size=3)
    async def go():
        hub.attach_loop(asyncio.get_running_loop())
        q = hub.subscribe("alerts")
        for i in range(10):
            hub._fanout("alerts", {"i": i})
        return [q.get_nowait()["i"] for _ in range(3)], hub.dropped
    assert asyncio.run(go()) == ([7, 8, 9], 7)


def test_dashboard_served(client):
    r = client.get("/")
    assert r.status_code == 200 and "CryptoPulse" in r.text
