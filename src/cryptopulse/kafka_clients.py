"""Consumer factory and graceful shutdown shared by every long-running service."""
import logging
import signal
import threading

from confluent_kafka import Consumer

from cryptopulse.settings import bootstrap_servers

log = logging.getLogger("cryptopulse.kafka")


def consumer_config(group_id: str, offset_reset: str = "earliest") -> dict:
    return {
        "bootstrap.servers": bootstrap_servers(),
        "group.id": group_id,
        "enable.auto.commit": False,          # we commit ourselves, after the work is done
        "auto.offset.reset": offset_reset,    # only used when the group has no committed offset
        "session.timeout.ms": 15000,
        "log.connection.close": False,
        "reconnect.backoff.ms": 500,          # when a broker is down, retry every 0.5-5 s, not 20x/second
        "reconnect.backoff.max.ms": 5000,
    }


def make_consumer(group_id: str, topics, offset_reset: str = "earliest") -> Consumer:
    c = Consumer(consumer_config(group_id, offset_reset))
    c.subscribe(list(topics),
                on_assign=lambda _c, ps: log.info("assigned %s", [(p.topic, p.partition) for p in ps]),
                on_revoke=lambda _c, ps: log.info("revoked %s", [(p.topic, p.partition) for p in ps]))
    return c


def install_stop_handlers() -> threading.Event:
    """Ctrl+C / SIGTERM set the event; loops finish the current batch, commit, and exit."""
    stop = threading.Event()

    def _handler(signum, _frame):
        log.info("signal %s received, finishing current batch then stopping", signum)
        stop.set()

    signal.signal(signal.SIGINT, _handler)
    try:
        signal.signal(signal.SIGTERM, _handler)
    except (AttributeError, ValueError):     # SIGTERM unsupported on some Windows setups
        pass
    return stop
