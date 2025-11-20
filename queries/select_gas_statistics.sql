SELECT
  date,
  total_gas_used,
  cumulative_gas,
  moving_avg_7d
FROM gas_statistics
ORDER BY date ASC
