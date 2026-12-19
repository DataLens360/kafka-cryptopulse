"""Event-time tumbling windows and the metrics inside them (CRYPTO-29, 30, 31).

Event time = the trade's own Binance timestamp, NOT when we happened to process it.
A window [start, start+size) is emitted once the watermark (newest event time seen, minus
allowed lateness) passes its end. Trades arriving for an already-emitted window are counted
as late and dropped, never silently merged.

Metrics per symbol/window:
  volume       = sum(quantity)
  vwap         = sum(price x quantity) / sum(quantity)
  return_pct   = (last price - first price) / first price x 100
  volatility   = sample standard deviation of trade-to-trade returns (in percent)
First/last are by (trade_time, trade_id), so same-millisecond trades order deterministically.
"""
import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Optional


@dataclass(frozen=True)
class TradeTick:
    symbol: str
    trade_id: int
    price: Decimal
    quantity: Decimal
    trade_time_ms: int
    partition: int = 0
    offset: int = 0


@dataclass(frozen=True)
class MetricEvent:
    symbol: str
    window_seconds: int
    window_start_ms: int
    window_end_ms: int
    trade_count: int
    volume: Decimal
    vwap: Optional[Decimal]
    return_pct: Optional[Decimal]
    volatility: Optional[Decimal]
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal

    def to_dict(self) -> dict:
        d = {k: (str(v) if isinstance(v, Decimal) else v) for k, v in self.__dict__.items()}
        return d


class _Acc:
    __slots__ = ("count", "volume", "notional", "first", "last", "high", "low",
                 "prev_price", "n_ret", "mean", "m2", "partition", "first_offset")

    def __init__(self, t: TradeTick):
        self.count = 0
        self.volume = Decimal(0)
        self.notional = Decimal(0)
        self.first = self.last = None          # (sort_key, price)
        self.high = self.low = t.price
        self.prev_price = None
        self.n_ret, self.mean, self.m2 = 0, 0.0, 0.0   # Welford over per-trade returns
        self.partition = t.partition
        self.first_offset = t.offset

    def add(self, t: TradeTick):
        key = (t.trade_time_ms, t.trade_id)
        self.count += 1
        self.volume += t.quantity
        self.notional += t.price * t.quantity
        if self.first is None or key < self.first[0]:
            self.first = (key, t.price)
        if self.last is None or key > self.last[0]:
            self.last = (key, t.price)
        self.high = max(self.high, t.price)
        self.low = min(self.low, t.price)
        if self.prev_price is not None:
            r = float((t.price - self.prev_price) / self.prev_price * 100)
            self.n_ret += 1
            d = r - self.mean
            self.mean += d / self.n_ret
            self.m2 += d * (r - self.mean)
        self.prev_price = t.price
        self.first_offset = min(self.first_offset, t.offset)

    def finish(self, symbol, size, start_ms) -> MetricEvent:
        first, last = self.first[1], self.last[1]
        vol = None
        if self.n_ret >= 2:
            vol = Decimal(str(round(math.sqrt(self.m2 / (self.n_ret - 1)), 6)))
        return MetricEvent(
            symbol=symbol, window_seconds=size, window_start_ms=start_ms,
            window_end_ms=start_ms + size * 1000, trade_count=self.count,
            volume=self.volume, vwap=(self.notional / self.volume) if self.volume else None,
            return_pct=((last - first) / first * 100).quantize(Decimal("0.000001")),
            volatility=vol, open=first, high=self.high, low=self.low, close=last)


class WindowAggregator:
    """Tumbling event-time windows for ONE window size, across all symbols."""

    def __init__(self, window_seconds: int, lateness_seconds: int = 5):
        self.size_ms = window_seconds * 1000
        self.window_seconds = window_seconds
        self.lateness_ms = lateness_seconds * 1000
        self.open = {}               # (symbol, start_ms) -> _Acc
        self.closed_until = {}       # symbol -> end of the newest emitted window
        self.watermark_ms = 0
        self.late_dropped = 0

    def add(self, t: TradeTick) -> list:
        start = t.trade_time_ms - t.trade_time_ms % self.size_ms
        if start < self.closed_until.get(t.symbol, 0):
            self.late_dropped += 1
            return []
        acc = self.open.get((t.symbol, start))
        if acc is None:
            acc = self.open[(t.symbol, start)] = _Acc(t)
        acc.add(t)
        self.watermark_ms = max(self.watermark_ms, t.trade_time_ms)
        return self.close_ready()

    def close_ready(self, watermark_ms: Optional[int] = None) -> list:
        """Emit every window that ended before (watermark - lateness). Sorted for determinism."""
        wm = self.watermark_ms if watermark_ms is None else max(self.watermark_ms, watermark_ms)
        self.watermark_ms = wm
        ready = sorted(k for k in self.open if k[1] + self.size_ms + self.lateness_ms <= wm)
        out = []
        for symbol, start in ready:
            out.append(self.open.pop((symbol, start)).finish(symbol, self.window_seconds, start))
            self.closed_until[symbol] = max(self.closed_until.get(symbol, 0), start + self.size_ms)
        return out

    def flush_all(self) -> list:
        """Emit everything still open (shutdown / end of a replay)."""
        out = [self.open.pop(k).finish(k[0], self.window_seconds, k[1]) for k in sorted(self.open)]
        return out

    def oldest_open_offsets(self) -> dict:
        """partition -> smallest first-offset among still-open windows."""
        res = {}
        for acc in self.open.values():
            res[acc.partition] = min(res.get(acc.partition, acc.first_offset), acc.first_offset)
        return res


class MetricsEngine:
    """Several window sizes at once + the offsets that are safe to commit.

    Safe offset for a partition = the smallest offset still needed by an OPEN window, or the
    next unread offset if nothing is open. Committing that (not 'last+1') means a crash replays
    the trades of unfinished windows, so no window is ever emitted half-empty after a restart.
    Replays can re-emit a metric; the metrics sink is idempotent (PK symbol/window/end).
    """

    def __init__(self, window_sizes, lateness_seconds: int = 5):
        self.aggs = [WindowAggregator(w, lateness_seconds) for w in window_sizes]
        self.next_offset = {}        # partition -> last seen offset + 1

    def add(self, t: TradeTick) -> list:
        self.next_offset[t.partition] = max(self.next_offset.get(t.partition, 0), t.offset + 1)
        out = []
        # one global watermark: every aggregator sees the newest time seen by any of them
        for a in self.aggs:
            out.extend(a.add(t))
        return out

    def advance_all(self) -> list:
        wm = max(a.watermark_ms for a in self.aggs)
        out = []
        for a in self.aggs:
            out.extend(a.close_ready(wm))
        return out

    def flush_all(self) -> list:
        return [m for a in self.aggs for m in a.flush_all()]

    def safe_offsets(self) -> dict:
        safe = dict(self.next_offset)
        for a in self.aggs:
            for p, off in a.oldest_open_offsets().items():
                safe[p] = min(safe[p], off)
        return safe

    @property
    def late_dropped(self) -> int:
        return sum(a.late_dropped for a in self.aggs)
