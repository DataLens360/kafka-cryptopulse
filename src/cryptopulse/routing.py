"""Where each event goes: topic, key and partition (CRYPTO-20).

Why an explicit map instead of hashing the key?
- 5 symbols on 3 partitions hash unevenly, and different client libraries hash differently.
- Live volume is very skewed (BTC ~600 trades/20s vs XRP ~22), so we put BTC alone
  on one partition and share the quiet symbols on another.
The Kafka KEY is still the symbol. The partition is chosen explicitly from the map.
"""
from cryptopulse.parsers import Event, Ticker, Trade

TRADES_TOPIC = "crypto.raw.trades"
TICKERS_TOPIC = "crypto.raw.tickers"

SYMBOL_PARTITIONS = {
    "BTCUSDT": 0,  # busiest symbol, gets its own partition
    "ETHUSDT": 1,
    "SOLUSDT": 2,
    "BNBUSDT": 2,
    "XRPUSDT": 2,
}


class UnknownSymbol(Exception):
    pass


def route(event: Event) -> tuple:
    """Return (topic, key_bytes, partition, timestamp_ms) for a validated event."""
    partition = SYMBOL_PARTITIONS.get(event.symbol)
    if partition is None:
        raise UnknownSymbol(f"no partition mapped for symbol '{event.symbol}'")
    topic = TRADES_TOPIC if isinstance(event, Trade) else TICKERS_TOPIC
    # Preserve Binance time: trade time for trades, event time for tickers.
    timestamp_ms = event.trade_time_ms if isinstance(event, Trade) else event.event_time_ms
    return topic, event.symbol.encode(), partition, timestamp_ms