--Select transaction_type, dest_account_type, count(*) AS n 
--from paysim_staging.stg_paysim__transactions
--group by 1,2
--order by 1 DESC



SELECT
  (SELECT SUM(tx_count) FROM paysim_intermediate.int_paysim__dest_hourly_inflow) AS dbt_tx,
  (SELECT SUM(tx_count) FROM paysim_raw.dest_velocity_hourly)                    AS stream_tx