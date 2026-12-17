"""Dead-letter envelopes for messages we could not process (CRYPTO-22).

A DLQ record answers: what went wrong, where did it come from, when, and what was the
original payload (truncated and decoded safely so it can never break the DLQ itself).
"""
import json
from datetime import datetime, timezone

DLQ_TOPIC = "crypto.dlq"
MAX_PAYLOAD_CHARS = 2000


def make_envelope(stage: str, error_type: str, reason: str, raw, source: str = "binance-ws") -> bytes:
    """Build the JSON bytes to publish to crypto.dlq.

    stage: where it failed ("parse", "route" or "delivery").
    raw  : the original payload (str, bytes or None).
    """
    if raw is None:
        text, size = "", 0
    elif isinstance(raw, (bytes, bytearray)):
        text, size = bytes(raw).decode("utf-8", errors="replace"), len(raw)
    else:
        text, size = str(raw), len(str(raw).encode("utf-8", errors="replace"))
    envelope = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "stage": stage,
        "error_type": error_type,
        "error": str(reason),
        "source": source,
        "payload_size_bytes": size,
        "payload_truncated": len(text) > MAX_PAYLOAD_CHARS,
        "original_payload": text[:MAX_PAYLOAD_CHARS],
    }
    return json.dumps(envelope).encode("utf-8")
