-- CryptoPulse Stream schema (CRYPTO-15). Safe to run repeatedly.

-- Raw trades from Binance. (symbol, trade_id) is unique, so replays can be ignored.
CREATE TABLE IF NOT EXISTS trades (
    symbol          TEXT           NOT NULL,
    trade_id        BIGINT         NOT NULL,
    price           NUMERIC(20, 8) NOT NULL,
    quantity        NUMERIC(20, 8) NOT NULL,
    is_buyer_maker  BOOLEAN        NOT NULL,
    event_time      TIMESTAMPTZ    NOT NULL,
    trade_time      TIMESTAMPTZ    NOT NULL,
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_id)
);
CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, trade_time DESC);

-- Rolling-window metrics published to crypto.metrics.
CREATE TABLE IF NOT EXISTS metrics (
    symbol          TEXT           NOT NULL,
    window_seconds  INTEGER        NOT NULL,
    window_end      TIMESTAMPTZ    NOT NULL,
    trade_count     INTEGER        NOT NULL,
    volume          NUMERIC(24, 8) NOT NULL,
    vwap            NUMERIC(20, 8),
    return_pct      NUMERIC(12, 6),
    volatility      NUMERIC(12, 6),
    ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, window_seconds, window_end)
);

-- Anomaly alerts published to crypto.alerts. alert_key makes inserts idempotent.
CREATE TABLE IF NOT EXISTS alerts (
    id              BIGSERIAL      PRIMARY KEY,
    alert_key       TEXT           NOT NULL UNIQUE,
    symbol          TEXT           NOT NULL,
    rule            TEXT           NOT NULL,
    severity        TEXT           NOT NULL CHECK (severity IN ('low', 'medium', 'high')),
    message         TEXT           NOT NULL,
    details         JSONB,
    triggered_at    TIMESTAMPTZ    NOT NULL,
    ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_alerts_symbol_time ON alerts (symbol, triggered_at DESC);

-- One-minute candles.
CREATE TABLE IF NOT EXISTS ohlcv_1m (
    symbol          TEXT           NOT NULL,
    bucket_start    TIMESTAMPTZ    NOT NULL,
    open            NUMERIC(20, 8) NOT NULL,
    high            NUMERIC(20, 8) NOT NULL,
    low             NUMERIC(20, 8) NOT NULL,
    close           NUMERIC(20, 8) NOT NULL,
    volume          NUMERIC(24, 8) NOT NULL,
    trade_count     INTEGER        NOT NULL,
    PRIMARY KEY (symbol, bucket_start)
);

-- Newest metrics row per symbol and window size.
CREATE OR REPLACE VIEW v_latest_metrics AS
SELECT DISTINCT ON (symbol, window_seconds) *
FROM metrics
ORDER BY symbol, window_seconds, window_end DESC;