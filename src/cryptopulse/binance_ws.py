"""Binance WebSocket reader that survives disconnects (CRYPTO-21).

frames() yields raw text frames forever. When the connection drops or fails to open it waits
(exponential backoff 1s, 2s, 4s ... capped at 60s, reset after a healthy connection) and
reconnects. It stops promptly when `stop` is set, so Ctrl+C is a clean shutdown.
Binance closes every connection after 24 hours, so reconnecting is normal operation, not an error.
"""
import asyncio
import logging
import time

import websockets

from cryptopulse.settings import SYMBOLS

log = logging.getLogger("cryptopulse.binance_ws")
BASE_URL = "wss://stream.binance.com:9443/stream"


def build_url(symbols=None) -> str:
    syms = [s.lower() for s in (symbols or SYMBOLS)]
    streams = [f"{s}@trade" for s in syms] + [f"{s}@miniTicker" for s in syms]
    return f"{BASE_URL}?streams={'/'.join(streams)}"


def backoff_delays(base: float = 1.0, cap: float = 60.0):
    delay = base
    while True:
        yield delay
        delay = min(cap, delay * 2)


class StreamStats:
    def __init__(self):
        self.connects = 0
        self.disconnects = 0
        self.frames = 0


async def frames(url: str, stop: asyncio.Event, stats: StreamStats = None,
                 base_delay: float = 1.0, max_delay: float = 60.0, healthy_after: float = 10.0,
                 recv_timeout: float = 30.0):
    stats = stats or StreamStats()
    delays = backoff_delays(base_delay, max_delay)
    while not stop.is_set():
        started = None
        try:
            async with websockets.connect(url, open_timeout=10) as ws:
                stats.connects += 1
                started = time.monotonic()
                log.info("connected (connection #%d)", stats.connects)
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=recv_timeout)
                    except asyncio.TimeoutError:
                        if stop.is_set():
                            return
                        log.warning("no frame for %.0fs, reconnecting", recv_timeout)
                        break
                    stats.frames += 1
                    yield raw
                else:
                    return
        except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as exc:
            log.warning("connection problem: %s: %s", type(exc).__name__, exc)
        if stop.is_set():
            return
        stats.disconnects += 1
        if started is not None and time.monotonic() - started >= healthy_after:
            delays = backoff_delays(base_delay, max_delay)       # was healthy: start backoff over
        wait = next(delays)
        log.info("reconnecting in %.1fs", wait)
        try:
            await asyncio.wait_for(stop.wait(), timeout=wait)    # sleep, but wake early on stop
        except asyncio.TimeoutError:
            pass
