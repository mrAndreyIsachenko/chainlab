-- Progress tracking table for incremental event ingestion
-- Stores the last processed block per address to avoid refetching

CREATE TABLE IF NOT EXISTS progress (
  addr FixedString(42),
  last_processed_block UInt64,
  earliest_processed_block UInt64 DEFAULT 0,
  updated_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY addr;
