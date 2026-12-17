import json

from cryptopulse.dlq import MAX_PAYLOAD_CHARS, make_envelope


def load(b):
    return json.loads(b)


def test_envelope_fields():
    env = load(make_envelope("parse", "ParseError", "bad price", '{"x":1}'))
    assert env["stage"] == "parse" and env["error_type"] == "ParseError"
    assert env["error"] == "bad price" and env["source"] == "binance-ws"
    assert env["original_payload"] == '{"x":1}' and env["payload_truncated"] is False
    assert env["failed_at"].endswith("+00:00")


def test_large_payload_is_truncated():
    env = load(make_envelope("parse", "ParseError", "x", "a" * 5000))
    assert len(env["original_payload"]) == MAX_PAYLOAD_CHARS
    assert env["payload_truncated"] is True and env["payload_size_bytes"] == 5000


def test_binary_garbage_does_not_break_envelope():
    env = load(make_envelope("parse", "ParseError", "x", b"\xff\xfe\x00bad"))
    assert "bad" in env["original_payload"]


def test_none_payload():
    assert load(make_envelope("parse", "E", "x", None))["original_payload"] == ""
