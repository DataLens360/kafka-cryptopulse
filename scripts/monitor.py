"""Live terminal monitor (CRYPTO-58): throughput, consumer lag and database speed every N seconds.

    python scripts/monitor.py            # refresh every 5 s, Ctrl+C to stop
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.db import connect  # noqa: E402
from cryptopulse.lag import GROUP_TOPICS, partition_lag  # noqa: E402

TIMED_QUERIES = {
    "latest trade per symbol": "SELECT DISTINCT ON (symbol) symbol, price FROM trades ORDER BY symbol, trade_time DESC",
    "last 50 trades (BTC)": "SELECT * FROM trades WHERE symbol='BTCUSDT' ORDER BY trade_time DESC LIMIT 50",
    "latest metrics view": "SELECT * FROM v_latest_metrics",
    "recent alerts": "SELECT * FROM alerts ORDER BY triggered_at DESC LIMIT 50",
}


def timed(conn, sql) -> float:
    t0 = time.perf_counter()
    conn.execute(sql).fetchall()
    return (time.perf_counter() - t0) * 1000


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--every", type=float, default=5)
    args = ap.parse_args()
    conn = connect(autocommit=True)
    prev = {"t": time.monotonic(), "trades": None, "metrics": None, "alerts": None}
    try:
        while True:
            now = time.monotonic()
            counts = {t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                      for t in ("trades", "metrics", "alerts")}
            dt = now - prev["t"]
            print(f"\n=== {time.strftime('%H:%M:%S')} ===")
            for t, n in counts.items():
                rate = "" if prev[t] is None else f"  (+{(n - prev[t]) / dt:,.1f}/s)"
                print(f"  {t:<8}{n:>12,} rows{rate}")
            prev.update(counts, t=now)
            try:
                lag = {g: sum(r["lag"] for r in partition_lag(g, tp, timeout=3)) for g, tp in GROUP_TOPICS.items()}
                print("  lag     :", "  ".join(f"{g.replace('cryptopulse-', '')}={v}" for g, v in lag.items()))
            except Exception as exc:
                print(f"  lag     : unavailable ({type(exc).__name__})")
            print("  query ms:", "  ".join(f"{k}={timed(conn, q):.1f}" for k, q in TIMED_QUERIES.items()))
            time.sleep(args.every)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
