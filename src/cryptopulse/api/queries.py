"""All SQL the API runs, in one place."""

SYMBOLS_SQL = """
SELECT s.symbol,
       t.price, t.trade_time,
       COALESCE(m.trades_1m, 0) AS trades_last_minute,
       COALESCE(m.volume_1m, 0) AS volume_last_minute,
       o.open_price,
       CASE WHEN o.open_price > 0 THEN round((t.price - o.open_price) / o.open_price * 100, 4) END AS change_pct_1h
FROM (SELECT unnest(%(symbols)s::text[]) AS symbol) s
LEFT JOIN LATERAL (SELECT price, trade_time FROM trades WHERE symbol = s.symbol
                   ORDER BY trade_time DESC, trade_id DESC LIMIT 1) t ON true
LEFT JOIN LATERAL (SELECT count(*) AS trades_1m, sum(quantity) AS volume_1m FROM trades
                   WHERE symbol = s.symbol AND trade_time > now() - interval '1 minute') m ON true
LEFT JOIN LATERAL (SELECT price AS open_price FROM trades WHERE symbol = s.symbol
                   AND trade_time >= now() - interval '1 hour' ORDER BY trade_time, trade_id LIMIT 1) o ON true
ORDER BY s.symbol
"""

TRADES_SQL = """
SELECT symbol, trade_id, price, quantity, is_buyer_maker, trade_time
FROM trades WHERE (%(symbol)s::text IS NULL OR symbol = %(symbol)s)
ORDER BY trade_time DESC, trade_id DESC LIMIT %(limit)s
"""

METRICS_LATEST_SQL = """
SELECT symbol, window_seconds, window_end, trade_count, volume, vwap, return_pct, volatility
FROM v_latest_metrics WHERE window_seconds = %(window)s ORDER BY symbol
"""

METRICS_SQL = """
SELECT symbol, window_seconds, window_end, trade_count, volume, vwap, return_pct, volatility
FROM metrics WHERE symbol = %(symbol)s AND window_seconds = %(window)s
ORDER BY window_end DESC LIMIT %(limit)s
"""

ALERTS_SQL = """
SELECT id, alert_key, symbol, rule, severity, message, details, triggered_at
FROM alerts
WHERE (%(symbol)s::text IS NULL OR symbol = %(symbol)s)
  AND (%(severity)s::text IS NULL OR severity = %(severity)s)
ORDER BY triggered_at DESC, id DESC LIMIT %(limit)s
"""

OHLCV_SQL = """
SELECT bucket_start, open, high, low, close, volume, trade_count
FROM (SELECT * FROM ohlcv_1m WHERE symbol = %(symbol)s ORDER BY bucket_start DESC LIMIT %(limit)s) x
ORDER BY bucket_start
"""

PIPELINE_SQL = """
SELECT 'trades' AS tbl, count(*) AS rows, max(trade_time) AS newest, max(ingested_at) AS ingested FROM trades
UNION ALL SELECT 'metrics', count(*), max(window_end), max(ingested_at) FROM metrics
UNION ALL SELECT 'alerts', count(*), max(triggered_at), max(ingested_at) FROM alerts
UNION ALL SELECT 'ohlcv_1m', count(*), max(bucket_start), NULL FROM ohlcv_1m
"""
