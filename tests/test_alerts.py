from decimal import Decimal as D

from cryptopulse.alerts import AlertEngine, severity_for


def eng(**kw):
    base = dict(large_trade_thresholds={"BTCUSDT": D(100_000)}, velocity_pct=D("0.3"),
                velocity_seconds=30, cooldown_seconds=60)
    base.update(kw)
    return AlertEngine(**base)


def test_large_trade_fires_with_severity_and_key():
    a = eng().on_trade("BTCUSDT", 7, D(100_000), D(1), 1000)
    assert [x.rule for x in a] == ["large_trade"]
    assert a[0].severity == "low" and a[0].alert_key == "large_trade:BTCUSDT:7"
    assert a[0].details["value_usdt"] == "100000.00"


def test_small_trade_and_unknown_symbol_do_not_fire():
    e = eng()
    assert e.on_trade("BTCUSDT", 1, D(100), D(1), 1000) == []
    assert e.on_trade("DOGEUSDT", 1, D(10**9), D(1), 1000) == []


def test_severity_bands():
    assert [severity_for(D(x)) for x in ("1", "2", "3.5")] == ["low", "medium", "high"]
    assert eng().on_trade("BTCUSDT", 1, D(300_000), D(1), 1)[0].severity == "high"


def test_cooldown_suppresses_burst_then_allows_later():
    e = eng()
    fired = [e.on_trade("BTCUSDT", i, D(200_000), D(1), 1000 + i * 1000) for i in range(5)]
    assert sum(len(f) for f in fired) == 1 and e.suppressed == 4
    assert len(e.on_trade("BTCUSDT", 99, D(200_000), D(1), 1000 + 61_000)) == 1


def test_cooldown_is_per_symbol_and_rule():
    e = eng(large_trade_thresholds={"BTCUSDT": D(1), "ETHUSDT": D(1)})
    assert len(e.on_trade("BTCUSDT", 1, D(10), D(1), 1000)) == 1
    assert len(e.on_trade("ETHUSDT", 1, D(10), D(1), 1000)) == 1


def test_price_velocity_up_and_down():
    e = eng(large_trade_thresholds={})
    assert e.on_trade("BTCUSDT", 1, D(100), D(1), 0) == []
    a = e.on_trade("BTCUSDT", 2, D("100.5"), D(1), 10_000)
    assert a and a[0].rule == "price_velocity" and a[0].details["direction"] == "up"
    e2 = eng(large_trade_thresholds={})
    e2.on_trade("BTCUSDT", 1, D(100), D(1), 0)
    assert e2.on_trade("BTCUSDT", 2, D("99.5"), D(1), 10_000)[0].details["direction"] == "down"


def test_slow_drift_outside_window_does_not_fire():
    e = eng(large_trade_thresholds={})
    e.on_trade("BTCUSDT", 1, D(100), D(1), 0)
    assert e.on_trade("BTCUSDT", 2, D(101), D(1), 40_000) == []     # 1% but 40s apart


def metric(sym, end, volume, vol=None, w=10):
    return {"symbol": sym, "window_end_ms": end, "volume": str(volume), "window_seconds": w,
            "volatility": None if vol is None else str(vol)}


def test_volume_spike_needs_history_then_fires():
    e = eng()
    for i in range(3):
        assert e.on_metric(metric("BTCUSDT", i * 10_000, 1)) == []
    a = e.on_metric(metric("BTCUSDT", 40_000, 5))
    assert a and a[0].rule == "volume_spike" and a[0].severity == "low"
    assert a[0].alert_key == "volume_spike:BTCUSDT:40000"


def test_no_spike_for_normal_volume():
    e = eng()
    for i in range(6):
        assert e.on_metric(metric("BTCUSDT", i * 100_000, 1)) == []


def test_volatility_breakout():
    e = eng()
    for i in range(3):
        e.on_metric(metric("BTCUSDT", i * 100_000, 1, vol="0.01"))
    a = e.on_metric(metric("BTCUSDT", 400_000, 1, vol="0.10"))
    assert [x.rule for x in a] == ["volatility_breakout"] and a[0].severity == "high"


def test_replay_gives_identical_keys():
    def run():
        e = eng()
        keys = []
        for i, p in enumerate([100_000, 150_000, 300_000]):
            keys += [x.alert_key for x in e.on_trade("BTCUSDT", i, D(p), D(1), i * 70_000)]
        return keys
    assert run() == run() and len(run()) == 3
