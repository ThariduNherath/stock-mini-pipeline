-- Analytical Storage Layer: stock_metrics
-- Composite primary key (symbol, event_timestamp) is what makes the
-- ON CONFLICT ... DO UPDATE upsert in load.py idempotent: re-running the
-- same micro-batch (or backfilling) updates the existing row instead of
-- duplicating it.
CREATE TABLE IF NOT EXISTS stock_metrics (
    symbol           VARCHAR(10)     NOT NULL,
    event_timestamp  TIMESTAMP       NOT NULL,
    open_price       NUMERIC(12, 4),
    high_price       NUMERIC(12, 4),
    low_price        NUMERIC(12, 4),
    close_price      NUMERIC(12, 4),
    volume           BIGINT,
    moving_avg_5     NUMERIC(12, 4),
    pct_change       NUMERIC(8, 4),
    volatility_pct   NUMERIC(8, 4),
    inserted_at      TIMESTAMP       DEFAULT NOW(),
    PRIMARY KEY (symbol, event_timestamp)
);

CREATE INDEX IF NOT EXISTS idx_stock_metrics_symbol_ts
    ON stock_metrics (symbol, event_timestamp DESC);

-- Audit trail of volatility alerts raised by the notify_task
CREATE TABLE IF NOT EXISTS pipeline_alerts (
    id               SERIAL PRIMARY KEY,
    symbol           VARCHAR(10) NOT NULL,
    event_timestamp  TIMESTAMP   NOT NULL,
    pct_change       NUMERIC(8, 4),
    message          TEXT,
    created_at       TIMESTAMP   DEFAULT NOW()
);
