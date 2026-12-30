"""Fill PostgreSQL with realistic fake data so the API and dashboard can be tested WITHOUT Kafka.

    python scripts/seed_demo_data.py            # ~90 minutes of history for all 5 symbols
    python scripts/seed_demo_data.py --clear    # wipe the tables first

Data is clearly synthetic (trade_id >= 9,000,000,000 so it can never collide with Binance IDs).
It runs the SAME window/alert code as the real pipeline, so metrics and alerts are genuine outputs.
"""
import argparse
import random
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse import settings  # noqa: E402
from cryptopulse.alerts import AlertEngine  # noqa: E402
from cryptopulse.db import connect, migrate  # noqa: E402
from cryptopulse.sinks import ts, refresh_ohlcv  # noqa: E402
from cryptopulse.windows import MetricsEngine, TradeTick  # noqa: E402
from psycopg.types.json import Jsonb  # noqa: E402

START = {"BTCUSDT": 95000, "ETHUSDT": 3400, "SOLUSDT": 190, "BNBUSDT": 680, "XRPUSDT": 2.3}
RATE = {"BTCUSDT": 6, "ETHUSDT": 2.5, "SOLUSDT": 1, "BNBUSDT": 0.5, "XRPUSDT": 1}   # trades / second


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=90)
    ap.add_argument("--clear", action="store_true")
    args = ap.parse_args()
    rnd = random.Random(42)
    conn = connect(autocommit=True)
    migrate(conn)
    if args.clear:
        conn.execute("TRUNCATE trades, metrics, alerts, ohlcv_1m RESTART IDENTITY")
    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=args.minutes)
    t_ms, end_ms = int(start.timestamp() * 1000), int(end.timestamp() * 1000)

    price = dict(START)
    events, tid = [], 9_000_000_000
    while t_ms < end_ms:
        t_ms += 250
        for sym, rate in RATE.items():
            if rnd.random() < rate * 0.25:
                price[sym] *= 1 + rnd.gauss(0, 0.00025)
                if rnd.random() < 0.002:
                    price[sym] *= 1 + rnd.choice([-1, 1]) * 0.004      # occasional jump
                qty = Decimal(str(round(rnd.expovariate(1.5) * (0.05 if sym == "BTCUSDT" else 2), 5) or 0.001))
                tid += 1
                p = Decimal(str(round(price[sym], 8 if price[sym] < 10 else 2)))
                events.append((sym, tid, p, qty, rnd.random() < 0.5, t_ms))

    trades = [(s, i, p, q, m, ts(t), ts(t), 0, i) for s, i, p, q, m, t in events]
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO trades (symbol, trade_id, price, quantity, is_buyer_maker, event_time, "
                        "trade_time, kafka_partition, kafka_offset) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                        "ON CONFLICT DO NOTHING", trades)

    engine = MetricsEngine(settings.metric_windows(), 0)
    alerts = AlertEngine(settings.large_trade_thresholds(), settings.velocity_pct(), settings.velocity_seconds(),
                         settings.spike_multiple(), settings.volatility_multiple(), settings.alert_cooldown_seconds())
    metrics_rows, alert_rows = [], []

    def take_alerts(found):
        for a in found:
            alert_rows.append((a.alert_key, a.symbol, a.rule, a.severity, a.message, Jsonb(a.details),
                               ts(a.triggered_at_ms)))

    for sym, i, p, q, _, t in events:
        take_alerts(alerts.on_trade(sym, i, p, q, t))
        for m in engine.add(TradeTick(sym, i, p, q, t)):
            metrics_rows.append((m.symbol, m.window_seconds, ts(m.window_end_ms), m.trade_count, m.volume,
                                 m.vwap, m.return_pct, m.volatility))
            if m.window_seconds == settings.alert_metric_window():
                take_alerts(alerts.on_metric(m.to_dict() | {"window_end_ms": m.window_end_ms}))
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO metrics (symbol, window_seconds, window_end, trade_count, volume, vwap, "
                        "return_pct, volatility) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        metrics_rows)
        cur.executemany("INSERT INTO alerts (alert_key, symbol, rule, severity, message, details, triggered_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", alert_rows)
    candles = refresh_ohlcv(conn, start)
    print(f"Seeded {len(trades):,} trades, {len(metrics_rows):,} metric windows, "
          f"{len(alert_rows)} alerts, {candles} candles ({args.minutes} min of history).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
