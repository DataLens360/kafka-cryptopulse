"""Central, environment-driven settings. Every tunable lives here (CRYPTO-56/57)."""
import os
from decimal import Decimal

from dotenv import load_dotenv

load_dotenv()

TRADES_TOPIC = "crypto.raw.trades"
TICKERS_TOPIC = "crypto.raw.tickers"
METRICS_TOPIC = "crypto.metrics"
ALERTS_TOPIC = "crypto.alerts"
DLQ_TOPIC = "crypto.dlq"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]


def _env(name, default):
    return os.getenv(name, default)


def bootstrap_servers() -> str:
    return _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096")


def metric_windows() -> list:
    """Window sizes in seconds, e.g. METRIC_WINDOWS=10,60,300."""
    return [int(x) for x in _env("METRIC_WINDOWS", "10,60,300").split(",") if x.strip()]


def window_lateness_seconds() -> int:
    return int(_env("WINDOW_LATENESS_SECONDS", "5"))


def large_trade_thresholds() -> dict:
    """Minimum trade value (price x quantity, in USDT) that raises a large_trade alert."""
    defaults = {"BTCUSDT": "100000", "ETHUSDT": "50000", "SOLUSDT": "20000",
                "BNBUSDT": "20000", "XRPUSDT": "10000"}
    return {s: Decimal(_env(f"LARGE_TRADE_{s}", v)) for s, v in defaults.items()}


def velocity_pct() -> Decimal:
    """Alert when price moves at least this many percent within velocity_seconds."""
    return Decimal(_env("VELOCITY_PCT", "0.30"))


def velocity_seconds() -> int:
    return int(_env("VELOCITY_SECONDS", "30"))


def spike_multiple() -> Decimal:
    return Decimal(_env("VOLUME_SPIKE_MULTIPLE", "4"))


def volatility_multiple() -> Decimal:
    return Decimal(_env("VOLATILITY_BREAKOUT_MULTIPLE", "3"))


def alert_cooldown_seconds() -> int:
    return int(_env("ALERT_COOLDOWN_SECONDS", "60"))


def alert_metric_window() -> int:
    return int(_env("ALERT_METRIC_WINDOW", "10"))


def api_host() -> str:
    return _env("API_HOST", "127.0.0.1")


def api_port() -> int:
    return int(_env("API_PORT", "8000"))
