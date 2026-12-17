import json
from decimal import Decimal

import pytest

from cryptopulse.parsers import ParseError, Ticker, Trade, parse_message, to_json

TRADE = {"e": "trade", "E": 1797488783325, "s": "BTCUSDT", "t": 7043277208,
         "p": "45071.06000000", "q": "0.00021000", "T": 1797488783324, "m": True, "M": True}
TICKER = {"e": "24hrMiniTicker", "E": 1797488784017, "s": "BTCUSDT",
          "c": "45071.06000000", "o": "44537.68000000", "h": "45363.00000000",
          "l": "42507.00000000", "v": "35049.86705000", "q": "1533803214.40132660"}


def frame(stream, data):
    return json.dumps({"stream": stream, "data": data})


def test_valid_trade():
    ev = parse_message(frame("btcusdt@trade", TRADE))
    assert isinstance(ev, Trade)
    assert ev.symbol == "BTCUSDT" and ev.trade_id == 7043277208
    assert ev.price == Decimal("45071.06") and ev.buyer_is_maker is True


def test_valid_ticker():
    ev = parse_message(frame("btcusdt@miniTicker", TICKER))
    assert isinstance(ev, Ticker)
    assert ev.close == Decimal("45071.06") and ev.high > ev.low


def test_bytes_input_ok():
    assert isinstance(parse_message(frame("btcusdt@trade", TRADE).encode()), Trade)


def test_json_roundtrip_keeps_precision():
    out = json.loads(to_json(parse_message(frame("btcusdt@trade", TRADE))))
    assert out["price"] == "45071.06000000" and out["trade_id"] == 7043277208


@pytest.mark.parametrize("raw,fragment", [
    ("not json at all", "not valid JSON"),
    ("[1,2,3]", "not a JSON object"),
    (json.dumps({"data": TRADE}), "'stream'"),
    (json.dumps({"stream": "btcusdt@trade"}), "'data'"),
    (frame("btcusdt@depth", TRADE), "unsupported stream type"),
    (frame("ethusdt@trade", TRADE), "symbol mismatch"),
])
def test_bad_envelope(raw, fragment):
    with pytest.raises(ParseError, match=fragment):
        parse_message(raw)


@pytest.mark.parametrize("field,value,fragment", [
    ("p", "abc", "price"),
    ("p", "-1", "price"),
    ("q", "0", "quantity"),
    ("t", "x", "trade_id"),
    ("e", "aggTrade", "event_type"),
])
def test_bad_trade_fields(field, value, fragment):
    bad = {**TRADE, field: value}
    with pytest.raises(ParseError, match=fragment):
        parse_message(frame("btcusdt@trade", bad))


def test_missing_field_is_named():
    bad = {k: v for k, v in TRADE.items() if k != "p"}
    with pytest.raises(ParseError, match="price"):
        parse_message(frame("btcusdt@trade", bad))