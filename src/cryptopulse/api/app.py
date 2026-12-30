"""FastAPI service: REST + WebSockets + the dashboard (CRYPTO-44, 45, 46, 47, 48, 58)."""
import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from cryptopulse.api import queries
from cryptopulse.api.db import Database
from cryptopulse.api.hub import CHANNELS, Hub
from cryptopulse.settings import SYMBOLS, metric_windows

log = logging.getLogger("cryptopulse.api")
DASHBOARD_DIR = Path(__file__).resolve().parents[3] / "dashboard"


def create_app(db: Optional[Database] = None, hub: Optional[Hub] = None,
               start_kafka_feed: Optional[bool] = None, kafka_status_fn=None) -> FastAPI:
    db = db or Database()
    hub = hub or Hub()
    if start_kafka_feed is None:
        start_kafka_feed = os.getenv("KAFKA_FEED", "1") == "1"
    if kafka_status_fn is None:
        from cryptopulse.api.kafka_feed import kafka_status as kafka_status_fn
    started = time.time()
    kafka_cache = {"at": 0.0, "value": None}

    def cached_kafka(ttl: float = 5.0) -> dict:
        """Kafka probing costs a few round trips (seconds if the broker is down): reuse for 5 s."""
        if kafka_cache["value"] is None or time.monotonic() - kafka_cache["at"] > ttl:
            kafka_cache["value"] = kafka_status_fn()
            kafka_cache["at"] = time.monotonic()
        return kafka_cache["value"]
    stats = {"requests": 0, "total_ms": 0.0, "slowest_ms": 0.0}

    @asynccontextmanager
    async def lifespan(app):
        db.open()
        hub.attach_loop(asyncio.get_running_loop())
        feed = None
        if start_kafka_feed:
            from cryptopulse.api.kafka_feed import KafkaFeed
            feed = KafkaFeed(hub)
            feed.start()
            app.state.feed = feed
        yield
        if feed:
            feed.stop()
        db.close()

    app = FastAPI(title="CryptoPulse Stream API", version="1.0", lifespan=lifespan)
    app.state.hub, app.state.db = hub, db

    @app.middleware("http")
    async def timing(request, call_next):
        t0 = time.perf_counter()
        response = await call_next(request)
        ms = (time.perf_counter() - t0) * 1000
        if request.url.path.startswith("/api"):
            stats["requests"] += 1
            stats["total_ms"] += ms
            stats["slowest_ms"] = max(stats["slowest_ms"], ms)
        response.headers["X-Response-Time-ms"] = f"{ms:.1f}"
        return response

    def check_symbol(symbol: Optional[str], required=False) -> Optional[str]:
        if symbol is None:
            if required:
                raise HTTPException(422, "symbol is required")
            return None
        s = symbol.upper()
        if s not in SYMBOLS:
            raise HTTPException(404, f"unknown symbol '{symbol}'. Known: {', '.join(SYMBOLS)}")
        return s

    def check_window(window: int) -> int:
        if window not in metric_windows():
            raise HTTPException(422, f"window must be one of {metric_windows()}")
        return window

    # ---- health (CRYPTO-44) ---------------------------------------------------------------
    @app.get("/health")
    def health():
        return {"status": "ok", "uptime_seconds": round(time.time() - started, 1)}

    @app.get("/health/ready")
    def ready():
        ok = db.ping()
        if not ok:
            raise HTTPException(503, "database not reachable")
        return {"status": "ready", "database": "ok"}

    # ---- symbols and trades (CRYPTO-45) -----------------------------------------------------
    @app.get("/api/symbols")
    def symbols():
        return db.rows(queries.SYMBOLS_SQL, {"symbols": SYMBOLS})

    @app.get("/api/trades")
    def trades(symbol: Optional[str] = None, limit: int = Query(50, ge=1, le=500)):
        return db.rows(queries.TRADES_SQL, {"symbol": check_symbol(symbol), "limit": limit})

    # ---- metrics and alerts (CRYPTO-46) ----------------------------------------------------
    @app.get("/api/metrics/latest")
    def metrics_latest(window: int = 10):
        return db.rows(queries.METRICS_LATEST_SQL, {"window": check_window(window)})

    @app.get("/api/metrics")
    def metrics(symbol: str, window: int = 10, limit: int = Query(60, ge=1, le=1000)):
        return db.rows(queries.METRICS_SQL, {"symbol": check_symbol(symbol, True),
                                             "window": check_window(window), "limit": limit})

    @app.get("/api/alerts")
    def alerts(symbol: Optional[str] = None, severity: Optional[str] = None,
               limit: int = Query(50, ge=1, le=500)):
        if severity is not None and severity not in ("low", "medium", "high"):
            raise HTTPException(422, "severity must be low, medium or high")
        return db.rows(queries.ALERTS_SQL, {"symbol": check_symbol(symbol), "severity": severity,
                                            "limit": limit})

    # ---- candles (CRYPTO-47) ---------------------------------------------------------------
    @app.get("/api/ohlcv")
    def ohlcv(symbol: str, limit: int = Query(120, ge=1, le=1440)):
        return db.rows(queries.OHLCV_SQL, {"symbol": check_symbol(symbol, True), "limit": limit})

    # ---- pipeline health + API performance (CRYPTO-58) -------------------------------------
    @app.get("/api/pipeline")
    def pipeline():
        now = datetime.now(timezone.utc)
        tables = {}
        for r in db.rows(queries.PIPELINE_SQL):
            newest = r["newest"]
            tables[r["tbl"]] = {"rows": r["rows"], "newest": newest,
                                "age_seconds": round((now - newest).total_seconds(), 1) if newest else None}
        return {
            "database": "ok", "tables": tables,
            "kafka": cached_kafka(),
            "websocket": {"clients": hub.client_count(), "published": hub.published, "dropped": hub.dropped},
            "api": {"requests": stats["requests"],
                    "avg_ms": round(stats["total_ms"] / stats["requests"], 2) if stats["requests"] else 0,
                    "slowest_ms": round(stats["slowest_ms"], 2)},
        }

    # ---- WebSockets (CRYPTO-48) ------------------------------------------------------------
    async def stream(ws: WebSocket, channel: str, symbol: Optional[str]):
        await ws.accept()
        q = hub.subscribe(channel)
        try:
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=15)
                except asyncio.TimeoutError:
                    await ws.send_json({"type": "ping"})          # keeps proxies from closing idle sockets
                    continue
                if symbol and msg["data"].get("symbol") != symbol:
                    continue
                await ws.send_json(msg)
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            hub.unsubscribe(channel, q)

    for _ch in CHANNELS:
        def _make(ch):
            async def endpoint(ws: WebSocket, symbol: Optional[str] = None):
                s = symbol.upper() if symbol else None
                if s is not None and s not in SYMBOLS:
                    await ws.close(code=1008)
                    return
                await stream(ws, ch, s)
            return endpoint
        app.websocket(f"/ws/{_ch}")(_make(_ch))

    # ---- dashboard -------------------------------------------------------------------------
    if DASHBOARD_DIR.exists():
        app.mount("/static", StaticFiles(directory=DASHBOARD_DIR), name="static")

        @app.get("/favicon.ico", include_in_schema=False)
        def favicon():
            return Response(status_code=204)

        @app.get("/", include_in_schema=False)
        def index():
            return FileResponse(DASHBOARD_DIR / "index.html")

    return app
