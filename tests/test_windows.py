from decimal import Decimal as D

from cryptopulse.windows import MetricsEngine, TradeTick, WindowAggregator


def T(sym, tid, price, qty, ms, off=0, part=0):
    return TradeTick(sym, tid, D(str(price)), D(str(qty)), ms, part, off)


def run(agg, ticks):
    out = []
    for t in ticks:
        out += agg.add(t)
    return out


def test_vwap_volume_count_return():
    a = WindowAggregator(10, lateness_seconds=0)
    out = run(a, [T("BTCUSDT", 1, 100, 1, 1000), T("BTCUSDT", 2, 110, 3, 2000),
                  T("BTCUSDT", 3, 105, 1, 10_500)])          # third trade closes window 0
    assert len(out) == 1
    m = out[0]
    assert (m.trade_count, m.volume) == (2, D(4))
    assert m.vwap == D("107.5")                       # (100*1 + 110*3) / 4
    assert m.return_pct == D("10.000000")             # 100 -> 110
    assert (m.open, m.close, m.high, m.low) == (100, 110, 110, 100)
    assert (m.window_start_ms, m.window_end_ms) == (0, 10_000)


def test_volatility_is_stdev_of_trade_returns():
    a = WindowAggregator(10, 0)
    run(a, [T("X", i, p, 1, 1000 + i) for i, p in enumerate([100, 101, 100, 101], 1)])
    m = a.flush_all()[0]
    assert m.volatility is not None and m.volatility > 0
    flat = WindowAggregator(10, 0)
    run(flat, [T("X", i, 100, 1, 1000 + i) for i in range(1, 5)])
    assert flat.flush_all()[0].volatility == 0


def test_too_few_trades_have_no_volatility():
    a = WindowAggregator(10, 0)
    run(a, [T("X", 1, 100, 1, 1000), T("X", 2, 101, 1, 1001)])
    assert a.flush_all()[0].volatility is None


def test_same_millisecond_trades_ordered_by_trade_id():
    a = WindowAggregator(10, 0)
    run(a, [T("X", 2, 105, 1, 1000), T("X", 1, 100, 1, 1000)])   # arrives out of id order
    m = a.flush_all()[0]
    assert (m.open, m.close) == (100, 105)


def test_window_waits_for_lateness_then_late_trade_is_dropped_after_close():
    a = WindowAggregator(10, lateness_seconds=2)
    assert run(a, [T("X", 1, 100, 1, 5000), T("X", 2, 101, 1, 11_000)]) == []   # still within lateness
    assert run(a, [T("X", 3, 99, 1, 9000)]) == []                               # late but accepted
    out = run(a, [T("X", 4, 102, 1, 12_000)])                                   # watermark 12s closes [0,10s)
    assert out[0].trade_count == 2 and out[0].low == 99
    assert run(a, [T("X", 5, 50, 1, 8000)]) == [] and a.late_dropped == 1


def test_symbols_are_independent():
    a = WindowAggregator(10, 0)
    out = run(a, [T("A", 1, 1, 1, 1000), T("B", 1, 2, 1, 1000), T("A", 2, 1, 1, 20_000)])
    assert sorted(m.symbol for m in out) == ["A", "B"]


def test_window_alignment_is_by_event_time():
    a = WindowAggregator(60, lateness_seconds=60)
    run(a, [T("X", 1, 1, 1, 59_999), T("X", 2, 1, 1, 60_000)])
    assert sorted(k[1] for k in a.open) == [0, 60_000]


def test_to_dict_serialises_decimals_as_strings():
    a = WindowAggregator(10, 0)
    run(a, [T("X", 1, "0.1", 1, 1000)])
    d = a.flush_all()[0].to_dict()
    assert d["open"] == "0.1" and isinstance(d["trade_count"], int)


def test_safe_offset_holds_back_for_open_windows():
    e = MetricsEngine([10], 0)
    e.add(T("X", 1, 1, 1, 1000, off=5))
    e.add(T("X", 2, 1, 1, 2000, off=6))
    assert e.safe_offsets() == {0: 5}          # window still open: replay from its first trade
    e.add(T("X", 3, 1, 1, 11_000, off=7))       # closes window 0, opens window 10s
    assert e.safe_offsets() == {0: 7}


def test_safe_offset_equals_next_when_nothing_open():
    e = MetricsEngine([10], 0)
    e.add(T("X", 1, 1, 1, 1000, off=0))
    e.flush_all()                                   # nothing left open
    assert e.safe_offsets() == {0: 1}


def test_recovery_replay_reproduces_identical_metrics():
    """Crash after committing the safe offset, replay from there: same metrics, none missing."""
    ticks = [T("X", i, 100 + (i % 5), 1 + i % 3, 1000 + i * 700, off=i) for i in range(60)]
    clean = MetricsEngine([10], 0)
    full = {}
    for t in ticks:
        for m in clean.add(t):
            full[(m.symbol, m.window_end_ms)] = m
    # crash at trade 37: the safe offset is where the engine says
    crashed = MetricsEngine([10], 0)
    first = {}
    for t in ticks[:37]:
        for m in crashed.add(t):
            first[(m.symbol, m.window_end_ms)] = m
    resume = crashed.safe_offsets()[0]
    restarted = MetricsEngine([10], 0)
    second = {}
    for t in ticks[resume:]:
        for m in restarted.add(t):
            second[(m.symbol, m.window_end_ms)] = m
    merged = {**first, **second}                       # sink upserts on the primary key
    assert merged == full
