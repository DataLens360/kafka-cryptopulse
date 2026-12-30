"""Fan-out of live events to WebSocket clients (CRYPTO-48).

A Kafka thread calls hub.publish(channel, payload). Every connected client has its own small
queue; if a client is too slow its OLDEST messages are dropped, so one stuck browser tab can
never slow down the pipeline or other viewers.
"""
import asyncio
import logging

log = logging.getLogger("cryptopulse.hub")
CHANNELS = ("trades", "metrics", "alerts")


class Hub:
    def __init__(self, queue_size: int = 200):
        self.queue_size = queue_size
        self.subs = {c: set() for c in CHANNELS}
        self.loop = None
        self.dropped = 0
        self.published = {c: 0 for c in CHANNELS}

    def attach_loop(self, loop):
        self.loop = loop

    def subscribe(self, channel: str) -> asyncio.Queue:
        q = asyncio.Queue(maxsize=self.queue_size)
        self.subs[channel].add(q)
        return q

    def unsubscribe(self, channel: str, q) -> None:
        self.subs[channel].discard(q)

    def client_count(self) -> dict:
        return {c: len(s) for c, s in self.subs.items()}

    def publish(self, channel: str, payload: dict) -> None:
        """Thread-safe: may be called from the Kafka thread."""
        self.published[channel] += 1
        if self.loop is None:
            return
        self.loop.call_soon_threadsafe(self._fanout, channel, payload)

    def _fanout(self, channel, payload):
        for q in list(self.subs[channel]):
            if q.full():
                try:
                    q.get_nowait()
                    self.dropped += 1
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait(payload)
