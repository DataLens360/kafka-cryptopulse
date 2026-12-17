"""Binance -> Kafka live producer (CRYPTO-18 / CRYPTO-20).

Reads the combined Binance stream, validates each frame, and publishes it to
crypto.raw.trades / crypto.raw.tickers keyed by symbol on an explicit partition.
No reconnect logic yet (that is a later ticket): if the connection drops, we stop and report.
"""
import argparse
import asyncio
import logging
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import websockets  # noqa: E402

from cryptopulse.parsers import ParseError, parse_message  # noqa: E402
from cryptopulse.publisher import Publisher  # noqa: E402
from cryptopulse.routing import SYMBOL_PARTITIONS, UnknownSymbol  # noqa: E402

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
BASE_URL = "wss://stream.binance.com:9443/stream"
log = logging.getLogger("run_producer")


def build_url() -> str:
    streams = [f"{s}@trade" for s in SYMBOLS] + [f"{s}@miniTicker" for s in SYMBOLS]
    return f"{BASE_URL}?streams={'/'.join(streams)}"


async def stream_to_kafka(url: str, seconds: int, pub: Publisher, rejected: Counter):
    deadline = time.monotonic() + seconds
    next_report = time.monotonic() + 10
    async with websockets.connect(url) as ws:
        log.info("connected, producing for %ss", seconds)
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            try:
                pub.publish(parse_message(raw))
            except (ParseError, UnknownSymbol) as exc:
                rejected[type(exc).__name__] += 1
                log.warning("rejected message: %s", getattr(exc, "reason", exc))
            if time.monotonic() >= next_report:
                next_report += 10
                log.info("queued=%s delivered=%s failed=%s rejected=%s",
                         sum(pub.queued.values()), sum(pub.delivered.values()),
                         pub.failed, sum(rejected.values()))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=45)
    ap.add_argument("--url", default=None)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    pub, rejected = Publisher(), Counter()
    try:
        asyncio.run(stream_to_kafka(args.url or build_url(), args.seconds, pub, rejected))
    except Exception as exc:
        log.error("stream stopped: %s: %s", type(exc).__name__, exc)
    unflushed = pub.flush(15)

    print("\n=== Summary ===")
    print(f"{'topic':<20}{'symbol':<10}{'queued':>8}{'delivered':>11}  partitions")
    for (topic, sym), n in sorted(pub.queued.items()):
        parts = sorted(pub.partitions.get((topic, sym), set()))
        print(f"{topic:<20}{sym:<10}{n:>8}{pub.delivered[(topic, sym)]:>11}  {parts}")
    print(f"\nTotal queued   : {sum(pub.queued.values())}")
    print(f"Total delivered: {sum(pub.delivered.values())}")
    print(f"Failed         : {pub.failed}")
    print(f"Unflushed      : {unflushed}")
    print(f"Rejected       : {sum(rejected.values())} {dict(rejected)}")

    routing_ok = all(parts == {SYMBOL_PARTITIONS[sym]}
                     for (_, sym), parts in pub.partitions.items())
    topics_seen = {t for t, _ in pub.queued}
    all_symbols = {s for _, s in pub.queued} == {s.upper() for s in SYMBOLS}
    print(f"Partition routing matches map: {routing_ok}")
    ok = (routing_ok and all_symbols and len(topics_seen) == 2 and pub.failed == 0
          and unflushed == 0 and sum(pub.delivered.values()) == sum(pub.queued.values()))
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())