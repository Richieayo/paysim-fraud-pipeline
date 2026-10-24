WITH f AS (
  SELECT * FROM paysim_intermediate.int_paysim__transactions_flagged WHERE is_risky_type
)
SELECT 'high value'        AS rule, COUNTIF(is_high_value)         AS flagged, COUNTIF(is_high_value AND is_fraud)         AS caught FROM f
UNION ALL
SELECT 'origin drained',            COUNTIF(is_origin_drained),               COUNTIF(is_origin_drained AND is_fraud)               FROM f
UNION ALL
SELECT 'high velocity',             COUNTIF(is_high_velocity_dest),           COUNTIF(is_high_velocity_dest AND is_fraud)           FROM f
UNION ALL
SELECT '2+ signals',                COUNTIF(signal_count >= 2),               COUNTIF(signal_count >= 2 AND is_fraud)               FROM f
UNION ALL
SELECT 'all 3 signals',             COUNTIF(signal_count = 3),                COUNTIF(signal_count = 3 AND is_fraud)                FROM f
ORDER BY rule