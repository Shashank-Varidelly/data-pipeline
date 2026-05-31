-- Raw events straight from Kafka consumer
CREATE TABLE IF NOT EXISTS raw_prices (
    id          SERIAL PRIMARY KEY,
    coin_id     VARCHAR(50)     NOT NULL,
    symbol      VARCHAR(20)     NOT NULL,
    price_usd   NUMERIC(20, 8)  NOT NULL,
    market_cap  NUMERIC(30, 2),
    volume_24h  NUMERIC(30, 2),
    change_1h   NUMERIC(10, 4),
    change_24h  NUMERIC(10, 4),
    fetched_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- dbt-style mart: 5-minute OHLCV aggregates per coin
CREATE TABLE IF NOT EXISTS price_ohlcv (
    id          SERIAL PRIMARY KEY,
    coin_id     VARCHAR(50)     NOT NULL,
    window_start TIMESTAMPTZ    NOT NULL,
    open_price  NUMERIC(20, 8),
    high_price  NUMERIC(20, 8),
    low_price   NUMERIC(20, 8),
    close_price NUMERIC(20, 8),
    avg_price   NUMERIC(20, 8),
    tick_count  INT,
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE(coin_id, window_start)
);

-- Anomaly detection results from River online ML
CREATE TABLE IF NOT EXISTS anomalies (
    id              SERIAL PRIMARY KEY,
    coin_id         VARCHAR(50)     NOT NULL,
    price_usd       NUMERIC(20, 8)  NOT NULL,
    anomaly_score   NUMERIC(10, 6)  NOT NULL,
    is_anomaly      BOOLEAN         NOT NULL DEFAULT FALSE,
    change_1h       NUMERIC(10, 4),
    volume_24h      NUMERIC(30, 2),
    detected_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Pipeline throughput stats
CREATE TABLE IF NOT EXISTS pipeline_stats (
    id              SERIAL PRIMARY KEY,
    events_processed INT            NOT NULL DEFAULT 0,
    anomalies_found  INT            NOT NULL DEFAULT 0,
    last_updated     TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

INSERT INTO pipeline_stats (events_processed, anomalies_found) VALUES (0, 0);

-- Indexes for dashboard queries
CREATE INDEX idx_raw_prices_coin_time    ON raw_prices (coin_id, fetched_at DESC);
CREATE INDEX idx_anomalies_coin_time     ON anomalies  (coin_id, detected_at DESC);
CREATE INDEX idx_ohlcv_coin_window       ON price_ohlcv (coin_id, window_start DESC);
