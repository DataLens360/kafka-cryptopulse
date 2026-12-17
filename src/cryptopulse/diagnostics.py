"""Helpers for the diagnostic consumer (CRYPTO-23)."""
import json
from datetime import datetime, timezone

TS_TYPES = {0: "NOT_AVAILABLE", 1: "CreateTime", 2: "LogAppendTime"}


def format_timestamp(ts_type: int, ts_ms: int) -> str:
    if ts_type == 0 or ts_ms is None or ts_ms < 0:
        return "n/a"
    iso = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return f"{ts_ms} ({iso}Z, {TS_TYPES.get(ts_type, ts_type)})"


def decode_value(value):
    """Return (pretty_text, ok). Never raises: a diagnostic tool must survive garbage."""
    if value is None:
        return "<null>", True
    try:
        return json.dumps(json.loads(value), indent=2), True
    except (ValueError, TypeError):
        return value.decode("utf-8", errors="replace"), False


def format_record(topic, partition, offset, key, timestamp, headers, value) -> str:
    ts_type, ts_ms = timestamp
    key_text = key.decode("utf-8", errors="replace") if key is not None else "<null>"
    header_text = (", ".join(f"{k}={v.decode('utf-8', errors='replace') if v else ''}"
                             for k, v in headers) if headers else "<none>")
    payload, is_json = decode_value(value)
    return (
        f"topic={topic} partition={partition} offset={offset}\n"
        f"  key      : {key_text}\n"
        f"  timestamp: {format_timestamp(ts_type, ts_ms)}\n"
        f"  headers  : {header_text}\n"
        f"  payload  : {'(not JSON) ' if not is_json else ''}{payload}"
    )
