"""Binance -> Kafka live producer (CRYPTO-18 / CRYPTO-20).

Reads the combined Binance stream, validates each frame, and publishes it to
crypto.raw.trades / crypto.raw.tickers keyed by symbol on an explicit partition.
If the connection drops it reconnects with exponential backoff (CRYPTO-21). --seconds 0 runs until
Ctrl+C, which stops cleanly: queued messages are flushed before exit.
"""
import argparse
import asyncio
import logging
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.binance_ws import StreamStats, build_url as _build_url, frames  # noqa: E402
from cryptopulse.dlq import make_envelope  # noqa: E402
from cryptopulse.parsers import ParseError, parse_message  # noqa: E402
from cryptopulse.publisher import Publisher  # noqa: E402
from cryptopulse.routing import SYMBOL_PARTITIONS, UnknownSymbol  # noqa: E402

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
BASE_URL = "wss://stream.binance.com:9443/stream"
log = logging.getLogger("run_producer")


BAD_FRAMES = [
    "this is not json",                                                         # parse: invalid JSON
    '{"stream":"btcusdt@trade","data":{"e":"trade","E":1,"s":"BTCUSDT","t":1,'
    '"p":"-5","q":"1","T":1,"m":true}}',                                        # parse: negative price
    '{"stream":"dogeusdt@trade","data":{"e":"trade","E":1,"s":"DOGEUSDT","t":1,'
    '"p":"1","q":"1","T":1,"m":true}}',                                         # route: unknown symbol
]


def handle_frame(raw, pub: Publisher, rejected: Counter) -> None:
    """Parse + publish one frame. Anything we cannot handle goes to the DLQ (one attempt)."""
    try:
        pub.publish(parse_message(raw))
    except ParseError as exc:
        stage, reason = "parse", exc.reason
    except UnknownSymbol as exc:
        stage, reason = "route", str(exc)
    else:
        return
    rejected[stage] += 1
    log.warning("rejected (%s): %s", stage, reason)
    pub.send_to_dlq(make_envelope(stage, "ParseError" if stage == "parse" else "UnknownSymbol",
                                  reason, raw))


def build_url() -> str:
    return _build_url([x.upper() for x in SYMBOLS])


async def stream_to_kafka(url: str, seconds: int, pub: Publisher, rejected: Counter, inject_bad: bool,
                          stats: StreamStats):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    try:
        import signal
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
    except (NotImplementedError, AttributeError, RuntimeError):
        pass                                    # Windows: KeyboardInterrupt is handled in main()
    if seconds:
        loop.call_later(seconds, stop.set)
    next_report = time.monotonic() + 10
    if inject_bad:
        log.info("injecting %d deliberately bad frames", len(BAD_FRAMES))
        for frame in BAD_FRAMES:
            handle_frame(frame, pub, rejected)
    async for raw in frames(url, stop, stats):
        handle_frame(raw, pub, rejected)
        if time.monotonic() >= next_report:
            next_report += 10
            log.info("queued=%s delivered=%s failed=%s rejected=%s reconnects=%d",
                     sum(pub.queued.values()), sum(pub.delivered.values()),
                     pub.failed, sum(rejected.values()), max(0, stats.connects - 1))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=45, help="0 = run until Ctrl+C")
    ap.add_argument("--url", default=None)
    ap.add_argument("--inject-bad", action="store_true",
                    help="send 3 deliberately malformed frames to test the DLQ")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    pub, rejected, stats = Publisher(), Counter(), StreamStats()
    try:
        asyncio.run(stream_to_kafka(args.url or build_url(), args.seconds, pub, rejected,
                                    args.inject_bad, stats))
    except KeyboardInterrupt:
        log.info("Ctrl+C: stopping")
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
    print(f"DLQ records    : {pub.dlq_sent} sent, {pub.dlq_failed} failed")
    print(f"Connections    : {stats.connects} (reconnects: {max(0, stats.connects - 1)})")

    routing_ok = all(parts == {SYMBOL_PARTITIONS[sym]}
                     for (_, sym), parts in pub.partitions.items())
    topics_seen = {t for t, _ in pub.queued}
    all_symbols = {s for _, s in pub.queued} == {s.upper() for s in SYMBOLS}
    print(f"Partition routing matches map: {routing_ok}")
    ok = (routing_ok and all_symbols and len(topics_seen) == 2 and pub.failed == 0
          and unflushed == 0 and sum(pub.delivered.values()) == sum(pub.queued.values())
          and pub.dlq_failed == 0 and pub.dlq_sent == sum(rejected.values()))
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
