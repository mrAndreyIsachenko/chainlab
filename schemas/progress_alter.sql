-- Ensure the progress table has the earliest_processed_block column
ALTER TABLE progress
  ADD COLUMN IF NOT EXISTS earliest_processed_block UInt64 DEFAULT 0;
