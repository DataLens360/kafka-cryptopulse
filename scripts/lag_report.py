"""Show consumer lag per group/partition (CRYPTO-28).

    python scripts/lag_report.py                 # once
    python scripts/lag_report.py --watch 5       # refresh every 5 s, Ctrl+C to stop
    python scripts/lag_report.py --group cryptopulse-sink-trades
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.lag import GROUP_TOPICS, partition_lag  # noqa: E402


def show(groups) -> None:
    print(f"{'group':<26}{'topic':<20}{'part':>5}{'committed':>11}{'high':>9}{'lag':>8}")
    total = 0
    for g in groups:
        for r in partition_lag(g, GROUP_TOPICS.get(g, ["crypto.raw.trades"])):
            c = "-" if r["committed"] is None else r["committed"]
            print(f"{r['group']:<26}{r['topic']:<20}{r['partition']:>5}{c:>11}{r['high']:>9}{r['lag']:>8}")
            total += r["lag"]
    print(f"total lag: {total}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", action="append", help="repeatable; default = all pipeline groups")
    ap.add_argument("--watch", type=float, default=0, help="refresh every N seconds")
    args = ap.parse_args()
    groups = args.group or list(GROUP_TOPICS)
    try:
        while True:
            show(groups)
            if not args.watch:
                return 0
            print()
            time.sleep(args.watch)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
