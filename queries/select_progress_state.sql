SELECT
  last_processed_block,
  earliest_processed_block
FROM progress
WHERE addr={addr:String}
ORDER BY updated_at DESC
LIMIT 1
