WITH ranked_txs AS (
  -- Deduplicate by assigning a row number per tx_hash ordered by timestamp
  SELECT
    tx_hash,
    date,
    gas_price,
    gas_used,
    ROW_NUMBER() OVER (PARTITION BY tx_hash ORDER BY timestamp) AS rn
  FROM usdc_transfer_events
),
unique_txs AS (
  -- Keep first occurrence per transaction and cast to Decimal
  SELECT
    tx_hash,
    date,
    toDecimal128(gas_price, 0) AS gas_price_dec,
    toDecimal128(gas_used, 0) AS gas_used_dec
  FROM ranked_txs
  WHERE rn = 1
),
daily_aggregated AS (
  -- Daily aggregation
  SELECT
    date,
    SUM(gas_price_dec * gas_used_dec) AS total_gas_used,
    AVG(gas_price_dec) AS avg_gas_price,
    quantile(0.5)(gas_price_dec) AS median_gas_price,
    MIN(gas_price_dec) AS min_gas_price,
    MAX(gas_price_dec) AS max_gas_price
  FROM unique_txs
  GROUP BY date
)
SELECT
  date,
  toString(avg_gas_price) AS avg_gas_price,
  toString(median_gas_price) AS median_gas_price,
  toString(min_gas_price) AS min_gas_price,
  toString(max_gas_price) AS max_gas_price,
  toString(total_gas_used) AS total_gas_used,
  toString(cumulative_gas) AS cumulative_gas,
  toString(moving_avg_7d) AS moving_avg_7d
FROM (
  SELECT
    date,
    total_gas_used,
    avg_gas_price,
    median_gas_price,
    min_gas_price,
    max_gas_price,
    SUM(total_gas_used) OVER (ORDER BY date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_gas,
    AVG(avg_gas_price) OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS moving_avg_7d
  FROM daily_aggregated
)
ORDER BY date
