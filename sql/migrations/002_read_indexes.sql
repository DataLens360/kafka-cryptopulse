-- 002: speed up the API's most common reads.
CREATE INDEX IF NOT EXISTS idx_metrics_symbol_window ON metrics (symbol, window_seconds, window_end DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts (triggered_at DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_symbol_time ON ohlcv_1m (symbol, bucket_start DESC);
