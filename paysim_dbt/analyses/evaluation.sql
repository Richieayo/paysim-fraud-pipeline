SELECT
  COUNTIF(is_fraud)                                       AS actual_frauds,
  COUNTIF(is_suspicious)                                  AS flagged,
  COUNTIF(is_suspicious AND is_fraud)                     AS caught,
  COUNTIF(is_flagged_fraud AND is_fraud)                  AS caught_by_paysim_rule,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(is_suspicious AND is_fraud), COUNTIF(is_fraud)), 1)      AS recall_pct,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(is_suspicious AND is_fraud), COUNTIF(is_suspicious)), 1) AS precision_pct
FROM paysim_intermediate.int_paysim__transactions_flagged