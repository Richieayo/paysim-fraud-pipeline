SELECT
  APPROX_QUANTILES(risky_tx_count_24h, 100)[OFFSET(50)] AS p50,
  APPROX_QUANTILES(risky_tx_count_24h, 100)[OFFSET(90)] AS p90,
  APPROX_QUANTILES(risky_tx_count_24h, 100)[OFFSET(95)] AS p95,
  APPROX_QUANTILES(risky_tx_count_24h, 100)[OFFSET(99)] AS p99,
  MAX(risky_tx_count_24h)                               AS max_value
FROM paysim_intermediate.int_paysim__dest_account_features
WHERE dest_account_type = 'customer'
  AND hour_start >= '2026-01-02'