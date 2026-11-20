# Backfill runbook: PaySim fraud pipeline

Run all commands from `paysim_dbt/` with `.env` loaded (`set -a; source ../.env; set +a`).
After any backfill, finish with the verification steps at the bottom.

## 1. Late data within the 6-hour lookback
Nothing to do. The next normal run reprocesses the last 6 event-time hours and merges them.

## 2. Late data beyond the lookback (already in paysim_raw.transactions)
Reprocess the affected event-time range, using whole hours, then rebuild downstream:

    uv run dbt run --select int_paysim__dest_hourly_inflow \
      --vars '{backfill_start: "2026-01-02 00:00:00", backfill_end: "2026-01-03 00:00:00"}'
    uv run dbt build --select int_paysim__dest_hourly_inflow+

Safe to repeat: the merge on account_hour_id replaces hours, never duplicates them.

## 3. Data missing from the raw table (Spark was down too long, or rows were lost)
1. Replay the missing range from Kafka (retention permitting), e.g. by restarting the
   Spark job from an earlier checkpoint or a fresh one.
2. A replay re-reads messages already loaded, creating duplicate (kafka_partition, kafka_offset)
   rows. The `unique` test on stg_paysim__transactions.message_id fails at `error` severity
   and stops the build, so duplicates cannot reach the marts unnoticed.
3. Remove the duplicates, keeping the first copy of each message:

       CREATE OR REPLACE TABLE paysim_raw.transactions
       PARTITION BY DATE(event_time) CLUSTER BY nameDest AS
       SELECT * FROM paysim_raw.transactions
       QUALIFY ROW_NUMBER() OVER (PARTITION BY kafka_partition, kafka_offset ORDER BY ingested_at) = 1;

4. Backfill the affected range as in section 2.

## 4. Model logic changed (new thresholds, new columns, bug fix)
Never rebuild live tables in place. Use the blue-green path:

    uv run dbt build --target audit --full-refresh
    uv run dbt test --select tag:blue_green --vars '{blue_green: true}'

Differences are expected after a logic change: inspect the failing rows and confirm they are
exactly the intended ones. Then publish:

    uv run dbt run-operation promote_from_shadow \
      --args '{models: [dim_accounts, fct_transactions, fct_fraud_alerts, rule_performance]}'

## Verification after any backfill
- `uv run dbt build` passes (the origin-balance WARN is expected).
- Total amount agrees across int_paysim__dest_hourly_inflow, fct_transactions and dim_accounts.
- SUM(tx_count) in the hourly model equals COUNT(*) in paysim_raw.transactions.
- `uv run dbt source freshness` reflects the latest ingestion.

## Running a backfill through Airflow
Trigger `paysim_fraud_pipeline` and fill in `backfill_start` / `backfill_end` (whole hours,
end exclusive). The shadow build reprocesses that range, all tests run, and the marts are
promoted only if they pass. Check the exact command in the task's Rendered Templates tab.
