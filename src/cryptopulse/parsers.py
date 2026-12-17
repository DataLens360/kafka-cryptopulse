"""Parse and validate raw Binance WebSocket messages (CRYPTO-19).

Input : one raw text frame from the combined stream, e.g.
        {"stream": "btcusdt@trade", "data": {...}}
Output: a validated Trade or Ticker object.
Bad input raises ParseError with a message that says what is wrong and where.
"""
import json
from decimal import Decimal
from typing import Union

from pydantic import BaseModel, ConfigDict, Field, ValidationError


class ParseError(Exception):
    """Raised when a raw message cannot be turned into a valid event."""

    def __init__(self, reason: str, raw=None):
        super().__init__(reason)
        self.reason = reason
        self.raw = raw if raw is None or len(str(raw)) <= 300 else str(raw)[:300] + "..."


class Trade(BaseModel):
    model_config = ConfigDict(frozen=True, populate_by_name=True)

    event_type: str = Field(validation_alias="e", pattern="^trade$")
    event_time_ms: int = Field(validation_alias="E", gt=0)
    symbol: str = Field(validation_alias="s", min_length=3)
    trade_id: int = Field(validation_alias="t", ge=0)
    price: Decimal = Field(validation_alias="p", gt=0)
    quantity: Decimal = Field(validation_alias="q", gt=0)
    trade_time_ms: int = Field(validation_alias="T", gt=0)
    buyer_is_maker: bool = Field(validation_alias="m")


class Ticker(BaseModel):
    model_config = ConfigDict(frozen=True, populate_by_name=True)

    event_type: str = Field(validation_alias="e", pattern="^24hrMiniTicker$")
    event_time_ms: int = Field(validation_alias="E", gt=0)
    symbol: str = Field(validation_alias="s", min_length=3)
    close: Decimal = Field(validation_alias="c", gt=0)
    open: Decimal = Field(validation_alias="o", gt=0)
    high: Decimal = Field(validation_alias="h", gt=0)
    low: Decimal = Field(validation_alias="l", gt=0)
    base_volume: Decimal = Field(validation_alias="v", ge=0)
    quote_volume: Decimal = Field(validation_alias="q", ge=0)


Event = Union[Trade, Ticker]

_MODELS = {"trade": Trade, "miniTicker": Ticker}


def parse_message(raw: Union[str, bytes]) -> Event:
    """Turn one raw WebSocket frame into a validated event, or raise ParseError."""
    try:
        message = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise ParseError(f"not valid JSON: {exc}", raw) from exc

    if not isinstance(message, dict):
        raise ParseError("message is not a JSON object", raw)

    stream, data = message.get("stream"), message.get("data")
    if not isinstance(stream, str) or "@" not in stream:
        raise ParseError("missing or malformed 'stream' field (expected 'btcusdt@trade')", raw)
    if not isinstance(data, dict):
        raise ParseError("missing 'data' object", raw)

    stream_symbol, _, stream_kind = stream.partition("@")
    model = _MODELS.get(stream_kind)
    if model is None:
        raise ParseError(f"unsupported stream type '{stream_kind}'", raw)

    try:
        event = model.model_validate(data)
    except ValidationError as exc:
        names = {f.validation_alias: name for name, f in model.model_fields.items()}
        problems = "; ".join(
            f"{names.get(err['loc'][0], err['loc'][0])} (Binance field '{err['loc'][0]}'): {err['msg']}"
            for err in exc.errors()
        )
        raise ParseError(f"{model.__name__} failed validation: {problems}", raw) from exc

    if event.symbol.lower() != stream_symbol.lower():
        raise ParseError(
            f"symbol mismatch: stream says '{stream_symbol}' but data says '{event.symbol}'", raw
        )
    return event


def to_json(event: Event) -> str:
    """Stable JSON for Kafka. Decimals are written as strings, so no precision is lost."""
    return event.model_dump_json()