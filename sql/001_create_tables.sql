-- This SQL file creates the raw trades table used by Spark writes.
-- In Kafka terms, each row is one consumed "match" event from the topic,
-- with trade_id as the stable business key used for deduplication.

-- Main raw sink table for Coinbase BTC-USD matches.
CREATE TABLE IF NOT EXISTS raw_trades (
    -- Unique trade identifier from Coinbase; used as primary key for idempotency.
    trade_id BIGINT PRIMARY KEY,
    -- Trading pair (for this project: BTC-USD).
    product_id TEXT NOT NULL,
    -- Trade side from Coinbase message (buy/sell semantics depend on taker side).
    side TEXT NOT NULL,
    -- Trade price as fixed-precision numeric for analytics safety.
    price NUMERIC(18,8) NOT NULL,
    -- Trade size as fixed-precision numeric.
    size NUMERIC(18,8) NOT NULL,
    -- Event time assigned by Coinbase exchange.
    trade_time TIMESTAMPTZ NOT NULL,
    -- Ingestion time assigned by the producer at receive time.
    ingest_time TIMESTAMPTZ NOT NULL,
    -- Order IDs are useful for lineage/trade matching if needed later.
    maker_order_id TEXT,
    taker_order_id TEXT,
    -- Coinbase sequence number for ordering/debugging.
    sequence BIGINT
);

-- Index for time-based filters/aggregations.
CREATE INDEX IF NOT EXISTS idx_raw_trades_trade_time ON raw_trades (trade_time);
-- Index for product-level slicing (useful if you add more pairs later).
CREATE INDEX IF NOT EXISTS idx_raw_trades_product_id ON raw_trades (product_id);
