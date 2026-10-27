--SELECT dest_account_id, hour_start, risky_tx_count, risky_tx_count_24h, active_hours_24h
--FROM paysim_intermediate.int_paysim__dest_account_features
--ORDER BY risky_tx_count_24h DESC
--LIMIT 10

SELECT account_type, COUNT(*) AS accounts, SUM(tx_received_count) AS received
FROM paysim_marts.dim_accounts
GROUP BY account_type