import json
from collections import namedtuple

import pytest

from cryptopulse.parsers import parse_message
from cryptopulse.publisher import Publisher
from cryptopulse.routing import SYMBOL_PARTITIONS, TICKERS_TOPIC, TRADES_TOPIC, UnknownSymbol, route

TRADE = {"e": "trade", "E": 10, "s": "BTCUSDT", "t": 1, "p": "1.5", "q": "2", "T": 9, "m": False}
TICKER = {"e": "24hrMiniTicker", "E": 20, "s": "XRPUSDT", "c": "1", "o": "1", "h": "1", "l": "1", "v": "1", "q": "1"}


def ev(stream, data):
    return parse_message(json.dumps({"stream": stream, "data": data}))


def test_every_partition_in_range_and_all_symbols_mapped():
    assert set(SYMBOL_PARTITIONS) == {"BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"}
    assert all(0 <= p <= 2 for p in SYMBOL_PARTITIONS.values())


def test_trade_route_uses_trade_time_and_symbol_key():
    topic, key, partition, ts = route(ev("btcusdt@trade", TRADE))
    assert (topic, key, partition, ts) == (TRADES_TOPIC, b"BTCUSDT", 0, 9)


def test_ticker_route_uses_event_time():
    topic, key, partition, ts = route(ev("xrpusdt@miniTicker", TICKER))
    assert (topic, key, partition, ts) == (TICKERS_TOPIC, b"XRPUSDT", 2, 20)


def test_unknown_symbol_rejected():
    e = ev("dogeusdt@trade", {**TRADE, "s": "DOGEUSDT"})
    with pytest.raises(UnknownSymbol):
        route(e)


Msg = namedtuple("Msg", "t k p")


class FakeProducer:
    def __init__(self, fail=False, full_once=False):
        self.calls, self.fail, self.full_once = [], fail, full_once

    def produce(self, topic, value, on_delivery, key=None, partition=None, timestamp=0):
        if self.full_once:
            self.full_once = False
            raise BufferError
        self.calls.append((topic, key, partition, timestamp, value))
        m = type("M", (), {"topic": lambda s: topic, "key": lambda s: key, "value": lambda s: value,
                           "partition": lambda s: partition})()
        on_delivery("boom" if self.fail else None, m)

    def poll(self, t):
        return 0

    def flush(self, t):
        return 0


def test_publish_sets_key_partition_timestamp():
    fp = FakeProducer()
    pub = Publisher(fp)
    pub.publish(ev("btcusdt@trade", TRADE))
    topic, key, partition, ts, value = fp.calls[0]
    assert (topic, key, partition, ts) == (TRADES_TOPIC, b"BTCUSDT", 0, 9)
    assert json.loads(value)["price"] == "1.5"
    assert pub.delivered[(TRADES_TOPIC, "BTCUSDT")] == 1 and pub.failed == 0


def test_failures_are_counted():
    pub = Publisher(FakeProducer(fail=True))
    pub.publish(ev("btcusdt@trade", TRADE))
    assert pub.failed == 1


def test_buffer_full_is_retried():
    pub = Publisher(FakeProducer(full_once=True))
    pub.publish(ev("btcusdt@trade", TRADE))
    assert pub.queued[(TRADES_TOPIC, "BTCUSDT")] == 1


def test_delivery_failure_goes_to_dlq_once_without_looping():
    fp = FakeProducer(fail=True)   # every delivery fails, including the DLQ record itself
    pub = Publisher(fp)
    pub.publish(ev("btcusdt@trade", TRADE))
    dlq_calls = [c for c in fp.calls if c[0] == "crypto.dlq"]
    assert len(dlq_calls) == 1                 # exactly one attempt, no recursion
    assert pub.dlq_sent == 1 and pub.dlq_failed == 1 and pub.failed == 1
    env = json.loads(dlq_calls[0][4])
    assert env["stage"] == "delivery" and "BTCUSDT" in env["original_payload"]
