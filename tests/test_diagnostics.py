import json

from cryptopulse.diagnostics import decode_value, format_record, format_timestamp


def test_timestamp_formats_utc():
    out = format_timestamp(1, 1797488783324)
    assert "1797488783324" in out and "CreateTime" in out and out.count("Z") == 1


def test_timestamp_not_available():
    assert format_timestamp(0, -1) == "n/a"


def test_decode_json_and_garbage():
    text, ok = decode_value(b'{"a": 1}')
    assert ok and json.loads(text) == {"a": 1}
    text, ok = decode_value(b"\xff\xfenot json")
    assert not ok and "not json" in text
    assert decode_value(None) == ("<null>", True)


def test_format_record_has_every_field():
    out = format_record("crypto.raw.trades", 0, 42, b"BTCUSDT", (1, 1797488783324),
                        [("source", b"binance")], b'{"price": "1.5"}')
    for part in ["topic=crypto.raw.trades", "partition=0", "offset=42", "BTCUSDT",
                 "source=binance", '"price": "1.5"', "CreateTime"]:
        assert part in out


def test_format_record_null_key_no_headers():
    out = format_record("t", 1, 2, None, (1, 1000), None, b"x")
    assert "<null>" in out and "<none>" in out and "(not JSON)" in out
