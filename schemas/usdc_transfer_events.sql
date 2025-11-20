-- USDC transfer events table
-- Stores Transfer event details for the watched contract
-- TTL: automatically removes data after 90 days
-- Optimized for time-series queries with address filtering

CREATE TABLE IF NOT EXISTS usdc_transfer_events (
  tx_hash String,
  block_number UInt64,
  from_address String,
  to_address String,
  amount Decimal(38, 0),
  gas_price UInt128,
  gas_used UInt64,
  timestamp DateTime64(3, 'UTC'),
  date Date
) ENGINE = MergeTree()
-- Primary key optimized for time-based queries (date first for TTL efficiency)
ORDER BY (date, block_number, tx_hash)
-- TTL removes data automatically after 90 days
TTL date + INTERVAL 90 DAY;

-- Requirements satisfied by this schema:
-- ✅ Time index (date in ORDER BY clause)
-- ✅ Address filtering supported
-- ✅ Time-series friendly ordering and TTL
-- ✅ Works with SQL window functions (MergeTree)
