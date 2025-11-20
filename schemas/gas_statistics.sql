-- Gas statistics table
-- Stores daily gas price metrics and consumption totals
-- TTL: automatically removes rows older than 90 days
-- Uses ReplacingMergeTree to avoid duplicates on re-runs

CREATE TABLE IF NOT EXISTS gas_statistics (
  date Date,
  avg_gas_price String,
  median_gas_price String,
  min_gas_price String,
  max_gas_price String,
  total_gas_used String,
  cumulative_gas String,
  moving_avg_7d String
) ENGINE = ReplacingMergeTree()
ORDER BY date
TTL date + INTERVAL 90 DAY;

-- ReplacingMergeTree automatically deduplicates rows sharing the same ORDER BY key (date)
-- Prevents duplicate statistics when the pipeline is re-run
