"""Durable producer settings shared by CryptoPulse producers (CRYPTO-17)."""
from topic_spec import BOOTSTRAP_SERVERS


def durable_producer_config() -> dict: 
    """Settings that favour safety over speed. Reused by the Binance producer later."""
    return {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",                                   # wait for all in-sync replicas
        "enable.idempotence": True,                      # no duplicates on retry
        "max.in.flight.requests.per.connection": 5,      # max allowed with idempotence
        "message.timeout.ms": 10000,                     # give up (and report) after 10 s
        "linger.ms": 5,                                  # small batching delay
        "log.connection.close": False,                   # hide routine disconnect noise
    }


def weak_producer_config() -> dict:
    """Deliberately unsafe settings, used only to demonstrate the contrast."""
    cfg = durable_producer_config()
    cfg.update({"acks": "1", "enable.idempotence": False})
    return cfg