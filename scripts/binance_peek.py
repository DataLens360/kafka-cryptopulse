"""Listen to Binance live streams and show what the raw events look like (CRYPTO-18, step 1).

No Kafka yet. This only proves we can reach Binance and shows the real message shapes.
"""
import argparse
import asyncio
import json
import sys
import time
from collections import Counter

import websockets

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
BASE_URL = "wss://stream.binance.com:9443/stream"


def build_url(base: str, symbols: list) -> str:
    streams = [f"{s}@trade" for s in symbols] + [f"{s}@miniTicker" for s in symbols]
    return f"{base}?streams={'/'.join(streams)}"


async def listen(url: str, seconds: int):
    counts = Counter()
    samples = {}
    deadline = time.monotonic() + seconds
    async with websockets.connect(url) as ws:
        print(f"Connected. Listening for {seconds} seconds...")
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            message = json.loads(raw)
            stream = message.get("stream", "?")
            counts[stream] += 1
            samples.setdefault(stream, message.get("data"))
    return counts, samples


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--url", default=None, help="override the full WebSocket URL")
    args = parser.parse_args()

    url = args.url or build_url(BASE_URL, SYMBOLS)
    print(f"URL: {url}\n")
    try:
        counts, samples = asyncio.run(listen(url, args.seconds))
    except Exception as exc:  # connection refused, HTTP 451/403, DNS, ...
        print(f"ERROR: could not read from Binance: {type(exc).__name__}: {exc}")
        print("If this mentions 451 or 403, Binance is blocking your region or network.")
        return 1

    print("\nMessages received per stream:")
    expected = [f"{s}@trade" for s in SYMBOLS] + [f"{s}@miniTicker" for s in SYMBOLS]
    for stream in expected:
        print(f"  {stream:<22} {counts.get(stream, 0)}")

    for stream in (f"{SYMBOLS[0]}@trade", f"{SYMBOLS[0]}@miniTicker"):
        if stream in samples:
            print(f"\nSample {stream} event:")
            print(json.dumps(samples[stream], indent=2))

    silent = [s for s in expected if counts.get(s, 0) == 0]
    print("\nRESULT:", "PASS" if not silent else f"FAIL (no messages for {silent}; try a longer --seconds)")
    return 1 if silent else 0


if __name__ == "__main__":
    sys.exit(main())