-- Real-Time Trading Pipeline - Postgres OLAP schema
--
-- This file initializes the warehouse on first container start.
-- All streaming tables live in the `streaming` schema.

CREATE SCHEMA IF NOT EXISTS streaming;

-- ---------------------------------------------------------------------------
-- streaming.trades_raw
--   Full audit trail of every trade processed by the streaming job.
--   Partitioned by event_ts::date for efficient retention management.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.trades_raw (
    trade_id          VARCHAR(36)  PRIMARY KEY,
    event_ts          TIMESTAMPTZ  NOT NULL,
    ticker            VARCHAR(10)  NOT NULL,
    side              VARCHAR(4)   NOT NULL,
    quantity          INT          NOT NULL,
    price             DOUBLE PRECISION NOT NULL,
    notional          DOUBLE PRECISION NOT NULL,
    size_band         VARCHAR(20)  NOT NULL,
    counterparty_id   VARCHAR(20)  NOT NULL,
    venue             VARCHAR(10)  NOT NULL,
    processed_ts      TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_trades_raw_ticker_ts
    ON streaming.trades_raw (ticker, event_ts DESC);
CREATE INDEX IF NOT EXISTS idx_trades_raw_event_ts
    ON streaming.trades_raw (event_ts DESC);

-- ---------------------------------------------------------------------------
-- streaming.aggregates_1m / aggregates_5m
--   Tumbling-window aggregates per ticker. Watermark-bounded; once a window
--   closes it is written exactly once.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.aggregates_1m (
    window_start      TIMESTAMPTZ  NOT NULL,
    window_end        TIMESTAMPTZ  NOT NULL,
    window_duration   VARCHAR(20)  NOT NULL,
    ticker            VARCHAR(10)  NOT NULL,
    trade_count       BIGINT       NOT NULL,
    total_volume      BIGINT       NOT NULL,
    total_notional    DOUBLE PRECISION NOT NULL,
    vwap              DOUBLE PRECISION,
    PRIMARY KEY (ticker, window_start)
);
CREATE INDEX IF NOT EXISTS idx_agg_1m_ws ON streaming.aggregates_1m (window_start DESC);

CREATE TABLE IF NOT EXISTS streaming.aggregates_5m (
    window_start      TIMESTAMPTZ  NOT NULL,
    window_end        TIMESTAMPTZ  NOT NULL,
    window_duration   VARCHAR(20)  NOT NULL,
    ticker            VARCHAR(10)  NOT NULL,
    trade_count       BIGINT       NOT NULL,
    total_volume      BIGINT       NOT NULL,
    total_notional    DOUBLE PRECISION NOT NULL,
    vwap              DOUBLE PRECISION,
    PRIMARY KEY (ticker, window_start)
);
CREATE INDEX IF NOT EXISTS idx_agg_5m_ws ON streaming.aggregates_5m (window_start DESC);

-- ---------------------------------------------------------------------------
-- streaming.alerts
--   Anomaly detection output (z-score + Isolation Forest).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.alerts (
    alert_id          VARCHAR(36)  PRIMARY KEY,
    detected_at       TIMESTAMPTZ  NOT NULL,
    source            VARCHAR(20)  NOT NULL,
    severity          VARCHAR(10)  NOT NULL,
    ticker            VARCHAR(10)  NOT NULL,
    subject_id        VARCHAR(36)  NOT NULL,
    metric            VARCHAR(50)  NOT NULL,
    observed_value    DOUBLE PRECISION,
    score             DOUBLE PRECISION,
    expected_low      DOUBLE PRECISION,
    expected_high     DOUBLE PRECISION,
    context_json      JSONB
);

CREATE INDEX IF NOT EXISTS idx_alerts_ticker_ts
    ON streaming.alerts (ticker, detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_severity
    ON streaming.alerts (severity, detected_at DESC);

-- ---------------------------------------------------------------------------
-- streaming.dq_violations
--   Streaming DQ check failures.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.dq_violations (
    violation_id      VARCHAR(36)  PRIMARY KEY,
    detected_at       TIMESTAMPTZ  NOT NULL,
    check_name        VARCHAR(100) NOT NULL,
    topic             VARCHAR(50)  NOT NULL,
    partition         INT          NOT NULL,
    severity          VARCHAR(10)  NOT NULL,
    observed          TEXT         NOT NULL,
    expected          TEXT         NOT NULL,
    sample_payload    TEXT
);

CREATE INDEX IF NOT EXISTS idx_dq_topic_ts
    ON streaming.dq_violations (topic, detected_at DESC);

-- ---------------------------------------------------------------------------
-- streaming.loans_with_market_context
--   Output of the borrow-rate stream-stream join.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.loans_with_market_context (
    loan_id              VARCHAR(36) PRIMARY KEY,
    event_ts             TIMESTAMPTZ NOT NULL,
    ticker               VARCHAR(10) NOT NULL,
    quantity             INT NOT NULL,
    executed_rate_bps    DOUBLE PRECISION NOT NULL,
    mid_rate_bps         DOUBLE PRECISION,
    bid_bps              DOUBLE PRECISION,
    ask_bps              DOUBLE PRECISION,
    rate_deviation_bps   DOUBLE PRECISION,
    deviation_pct        DOUBLE PRECISION,
    lender_id            VARCHAR(20),
    borrower_id          VARCHAR(20),
    tenor_days           INT
);

CREATE INDEX IF NOT EXISTS idx_loans_ticker_ts
    ON streaming.loans_with_market_context (ticker, event_ts DESC);

-- ---------------------------------------------------------------------------
-- streaming.borrow_rates_latest
--   Last-known market borrow rate per ticker; used by the API for point lookups.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS streaming.borrow_rates_latest (
    ticker            VARCHAR(10)  PRIMARY KEY,
    event_ts          TIMESTAMPTZ  NOT NULL,
    mid_rate_bps      DOUBLE PRECISION NOT NULL,
    bid_bps           DOUBLE PRECISION NOT NULL,
    ask_bps           DOUBLE PRECISION NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
