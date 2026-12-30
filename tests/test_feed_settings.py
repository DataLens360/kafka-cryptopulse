import json
from decimal import Decimal

from cryptopulse import settings
from cryptopulse.api.hub import Hub
from cryptopulse.api.kafka_feed import KafkaFeed


def test_feed_throttles_trades_but_not_alerts_or_metrics():
    hub = Hub()
    feed = KafkaFeed(hub)
    t = json.dumps({"symbol": "BTCUSDT"}).encode()
    for _ in range(50):
        feed.handle("crypto.raw.trades", t)
    assert hub.published["trades"] == 1                      # 50 trades in a burst -> 1 forwarded
    for _ in range(3):
        feed.handle("crypto.alerts", json.dumps({"symbol": "BTCUSDT"}).encode())
        feed.handle("crypto.metrics", json.dumps({"symbol": "BTCUSDT"}).encode())
    assert hub.published["alerts"] == 3 and hub.published["metrics"] == 3


def test_feed_ignores_garbage_and_unknown_topics():
    hub = Hub()
    feed = KafkaFeed(hub)
    feed.handle("crypto.alerts", b"not json")
    feed.handle("some.other.topic", b"{}")
    assert sum(hub.published.values()) == 0


def test_settings_defaults_and_env_override(monkeypatch):
    assert settings.metric_windows() == [10, 60, 300]
    assert settings.large_trade_thresholds()["BTCUSDT"] == Decimal(100000)
    monkeypatch.setenv("METRIC_WINDOWS", "5, 30")
    monkeypatch.setenv("LARGE_TRADE_BTCUSDT", "250000")
    assert settings.metric_windows() == [5, 30]
    assert settings.large_trade_thresholds()["BTCUSDT"] == Decimal(250000)
