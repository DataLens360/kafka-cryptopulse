import asyncio

import websockets

from cryptopulse.binance_ws import StreamStats, backoff_delays, build_url, frames


def test_backoff_doubles_then_caps():
    g = backoff_delays(1, 60)
    assert [next(g) for _ in range(9)] == [1, 2, 4, 8, 16, 32, 60, 60, 60]


def test_build_url_has_all_streams():
    u = build_url(["BTCUSDT"])
    assert u.endswith("streams=btcusdt@trade/btcusdt@miniTicker")


def run(coro):
    return asyncio.run(coro)


def test_reconnects_after_server_drops_connection():
    async def scenario():
        conns = []

        async def handler(ws):
            conns.append(1)
            await ws.send(f"frame-{len(conns)}-a")
            await ws.send(f"frame-{len(conns)}-b")
            await ws.close()                       # server drops us every time

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            stop, stats, got = asyncio.Event(), StreamStats(), []
            async for raw in frames(f"ws://127.0.0.1:{port}", stop, stats, base_delay=0.05, max_delay=0.1):
                got.append(raw)
                if len(got) == 6:
                    stop.set()
            return got, stats
    got, stats = run(asyncio.wait_for(scenario(), 15))
    assert got == ["frame-1-a", "frame-1-b", "frame-2-a", "frame-2-b", "frame-3-a", "frame-3-b"]
    assert stats.connects >= 3 and stats.disconnects >= 2


def test_keeps_retrying_while_server_is_down_then_recovers():
    async def scenario():
        # grab a free port, leave nothing listening on it
        probe = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        port = probe.sockets[0].getsockname()[1]
        probe.close(); await probe.wait_closed()

        async def handler(ws):
            await ws.send("hello")
            await asyncio.sleep(5)

        stop, stats, got = asyncio.Event(), StreamStats(), []

        async def start_late():
            await asyncio.sleep(0.6)
            return await websockets.serve(handler, "127.0.0.1", port)

        late = asyncio.create_task(start_late())
        async for raw in frames(f"ws://127.0.0.1:{port}", stop, stats, base_delay=0.1, max_delay=0.2):
            got.append(raw)
            stop.set()
        server = await late
        server.close()
        return got, stats
    got, stats = run(asyncio.wait_for(scenario(), 15))
    assert got == ["hello"] and stats.disconnects >= 1      # failed at least once before the server came up


def test_stop_during_backoff_returns_promptly():
    async def scenario():
        stop = asyncio.Event()
        async def stopper():
            await asyncio.sleep(0.3); stop.set()
        asyncio.create_task(stopper())
        t0 = asyncio.get_event_loop().time()
        async for _ in frames("ws://127.0.0.1:9", stop, base_delay=30, max_delay=60):
            pass
        return asyncio.get_event_loop().time() - t0
    assert run(asyncio.wait_for(scenario(), 10)) < 3
