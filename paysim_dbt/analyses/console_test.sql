--SELECT dest_account_id, hour_start, risky_tx_count, risky_tx_count_24h, active_hours_24h
--FROM paysim_intermediate.int_paysim__dest_account_features
--ORDER BY risky_tx_count_24h DESC
--LIMIT 10

--SELECT account_type, COUNT(*) AS accounts, SUM(tx_received_count) AS received
--FROM paysim_marts.dim_accounts
--GROUP BY account_type

SELECT 'int_paysim__dest_hourly_inflow' AS model, COUNT(*) AS row_count,
       SUM(tx_count) AS total_tx, SUM(total_amount) AS total_amount,
       BIT_XOR(FARM_FINGERPRINT(account_hour_id)) AS key_fingerprint
FROM paysim_intermediate.int_paysim__dest_hourly_inflow
UNION ALL
SELECT 'fct_transactions', COUNT(*), COUNTIF(is_suspicious), SUM(amount),
       BIT_XOR(FARM_FINGERPRINT(message_id))
FROM paysim_marts.fct_transactions
UNION ALL
SELECT 'dim_accounts', COUNT(*), SUM(tx_received_count), SUM(amount_received),
       BIT_XOR(FARM_FINGERPRINT(account_id))
FROM paysim_marts.dim_accounts