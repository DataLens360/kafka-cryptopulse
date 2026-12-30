"""Anomaly rules, severity and cooldown (CRYPTO-34, 35, 36, 37, 38).

Rules
  large_trade         one trade worth >= a per-symbol USDT threshold
  price_velocity      price moved >= X% within N seconds
  volume_spike        a metric window's volume >= K x the average of the previous windows
  volatility_breakout a metric window's volatility >= K x the average of the previous windows
Severity from how far past the threshold: >=3x high, >=2x medium, otherwise low.
Cooldown: after an alert for (symbol, rule), the same pair is silent for N seconds of EVENT time,
so a burst of big trades is one alert, not fifty.
alert_key is deterministic (rule + symbol + the trade id / window end), so replaying Kafka after a
crash produces the same keys and the database ignores the duplicates.
"""
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Optional


@dataclass(frozen=True)
class Alert:
    alert_key: str
    symbol: str
    rule: str
    severity: str
    message: str
    triggered_at_ms: int
    details: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {"alert_key": self.alert_key, "symbol": self.symbol, "rule": self.rule,
                "severity": self.severity, "message": self.message,
                "triggered_at_ms": self.triggered_at_ms, "details": self.details}


def severity_for(ratio: Decimal) -> str:
    if ratio >= 3:
        return "high"
    if ratio >= 2:
        return "medium"
    return "low"


class AlertEngine:
    def __init__(self, large_trade_thresholds: dict, velocity_pct: Decimal = Decimal("0.3"),
                 velocity_seconds: int = 30, spike_multiple: Decimal = Decimal(4),
                 volatility_multiple: Decimal = Decimal(3), cooldown_seconds: int = 60,
                 history: int = 6, min_history: int = 3):
        self.thresholds = large_trade_thresholds
        self.velocity_pct = velocity_pct
        self.velocity_ms = velocity_seconds * 1000
        self.spike_multiple = spike_multiple
        self.vol_multiple = volatility_multiple
        self.cooldown_ms = cooldown_seconds * 1000
        self.min_history = min_history
        self.prices = {}        # symbol -> deque[(time_ms, price)]
        self.volumes = {}       # symbol -> deque[volume]
        self.vols = {}          # symbol -> deque[volatility]
        self.history = history
        self.last_fired = {}    # (symbol, rule) -> event time of last alert
        self.suppressed = 0

    def _cooled_down(self, symbol, rule, now_ms) -> bool:
        last = self.last_fired.get((symbol, rule))
        if last is not None and now_ms - last < self.cooldown_ms:
            self.suppressed += 1
            return False
        self.last_fired[(symbol, rule)] = now_ms
        return True

    # ---- rules on raw trades ------------------------------------------------------------
    def on_trade(self, symbol, trade_id, price: Decimal, qty: Decimal, time_ms: int) -> list:
        out = []
        value = price * qty
        limit = self.thresholds.get(symbol)
        if limit and value >= limit and self._cooled_down(symbol, "large_trade", time_ms):
            ratio = value / limit
            out.append(Alert(f"large_trade:{symbol}:{trade_id}", symbol, "large_trade",
                             severity_for(ratio),
                             f"{symbol} trade worth {value:,.0f} USDT ({ratio:.1f}x the {limit:,} threshold)",
                             time_ms, {"trade_id": trade_id, "price": str(price), "quantity": str(qty),
                                       "value_usdt": str(value.quantize(Decimal('0.01'))),
                                       "threshold_usdt": str(limit)}))
        out += self._velocity(symbol, trade_id, price, time_ms)
        return out

    def _velocity(self, symbol, trade_id, price, time_ms) -> list:
        window = self.prices.setdefault(symbol, deque())
        window.append((time_ms, price))
        while window and window[0][0] < time_ms - self.velocity_ms:
            window.popleft()
        lo = min(p for _, p in window)
        hi = max(p for _, p in window)
        if lo <= 0 or len(window) < 2:
            return []
        move = (hi - lo) / lo * 100
        if move < self.velocity_pct:
            return []
        if not self._cooled_down(symbol, "price_velocity", time_ms):
            return []
        direction = "up" if window[-1][1] >= window[0][1] else "down"
        return [Alert(f"price_velocity:{symbol}:{trade_id}", symbol, "price_velocity",
                      severity_for(move / self.velocity_pct),
                      f"{symbol} moved {move:.2f}% {direction} within {self.velocity_ms // 1000}s",
                      time_ms, {"move_pct": str(move.quantize(Decimal('0.0001'))),
                                "low": str(lo), "high": str(hi), "direction": direction})]

    # ---- rules on metric windows -------------------------------------------------------
    def on_metric(self, m: dict) -> list:
        symbol, end = m["symbol"], m["window_end_ms"]
        out = []
        volume = Decimal(m["volume"])
        hist = self.volumes.setdefault(symbol, deque(maxlen=self.history))
        base = self._baseline(hist)
        if base and base > 0 and volume >= base * self.spike_multiple \
                and self._cooled_down(symbol, "volume_spike", end):
            ratio = volume / base / self.spike_multiple
            out.append(Alert(f"volume_spike:{symbol}:{end}", symbol, "volume_spike", severity_for(ratio),
                             f"{symbol} volume {volume:,.4f} is {volume / base:.1f}x its recent average",
                             end, {"volume": str(volume), "baseline": str(base.quantize(Decimal('0.00000001'))),
                                   "window_seconds": m["window_seconds"]}))
        hist.append(volume)
        if m.get("volatility") is not None:
            vol = Decimal(m["volatility"])
            vh = self.vols.setdefault(symbol, deque(maxlen=self.history))
            vbase = self._baseline(vh)
            if vbase and vbase > 0 and vol >= vbase * self.vol_multiple \
                    and self._cooled_down(symbol, "volatility_breakout", end):
                ratio = vol / vbase / self.vol_multiple
                out.append(Alert(f"volatility_breakout:{symbol}:{end}", symbol, "volatility_breakout",
                                 severity_for(ratio),
                                 f"{symbol} volatility {vol:.4f}% is {vol / vbase:.1f}x its recent average",
                                 end, {"volatility": str(vol), "baseline": str(vbase.quantize(Decimal('0.000001'))),
                                       "window_seconds": m["window_seconds"]}))
            vh.append(vol)
        return out

    def _baseline(self, hist) -> Optional[Decimal]:
        if len(hist) < self.min_history:
            return None
        return sum(hist) / len(hist)
