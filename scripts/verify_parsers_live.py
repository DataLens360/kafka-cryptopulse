"""Run the CRYPTO-19 parser on live Binance frames and report valid/invalid counts."""
import argparse
import asyncio
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import websockets  # noqa: E402

from cryptopulse.parsers import ParseError, Ticker, Trade, parse_message, to_json  # noqa: E402

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
BASE_URL = "wss://stream.binance.com:9443/stream"


def build_url() -> str:
    streams = [f"{s}@trade" for s in SYMBOLS] + [f"{s}@miniTicker" for s in SYMBOLS]
    return f"{BASE_URL}?streams={'/'.join(streams)}"


async def run(url: str, seconds: int):
    ok, bad, errors, samples = Counter(), 0, [], {}
    deadline = time.monotonic() + seconds
    async with websockets.connect(url) as ws:
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            try:
                event = parse_message(raw)
            except ParseError as exc:
                bad += 1
                if len(errors) < 3:
                    errors.append(exc.reason)
                continue
            ok[(type(event).__name__, event.symbol)] += 1
            samples.setdefault(type(event).__name__, event)
    return ok, bad, errors, samples


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=20)
    ap.add_argument("--url", default=None)
    args = ap.parse_args()
    try:
        ok, bad, errors, samples = asyncio.run(run(args.url or build_url(), args.seconds))
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}")
        return 1

    print(f"Valid events : {sum(ok.values())}")
    print(f"Rejected     : {bad}")
    for kind in ("Trade", "Ticker"):
        print(f"\n{kind}s per symbol:")
        for sym in (s.upper() for s in SYMBOLS):
            print(f"  {sym:<9} {ok.get((kind, sym), 0)}")
    for kind, ev in samples.items():
        print(f"\nKafka JSON for a {kind}:\n  {to_json(ev)}")
    for e in errors:
        print(f"\nREJECTED EXAMPLE: {e}")
    covered = all(ok.get((k, s.upper()), 0) > 0 for k in ("Trade", "Ticker") for s in SYMBOLS)
    passed = covered and bad == 0
    print("\nRESULT:", "PASS" if passed else "FAIL")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())