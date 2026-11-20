# README notes (assembled into README.md on Day 14)

## Infrastructure (Days 1-3)
- Bootstrap boundary: state bucket and APIs created once with gcloud; everything else is Terraform.
- Shared GCP project with Project 1: APIs kept outside Terraform so `destroy` can't disable them;
  IAM granted additively (`_member`), BigQuery access at dataset level only.
- Keyless Terraform via Application Default Credentials. A team setup would use a dedicated
  Terraform service account with impersonation.
- LF line endings enforced with `.gitattributes` (Windows CRLF broke `.env` parsing).
- Kafka: single-node KRaft, two listeners (INTERNAL for containers, EXTERNAL for laptop clients).
- Broker readiness via Docker healthcheck, not a shell loop: Windows runs `local-exec` through
  cmd.exe, which broke nested quoting. Fix is cross-platform.
- M1: full destroy/rebuild proven; destroy plan touched only the 16 Project 3 resources.

## Data profiling findings (Day 4)
- 6,362,620 rows, 743 hourly steps (~31 simulated days); 2 to 51,352 rows per step (median 529).
- 99.7% of sender accounts appear once, so sender-side velocity carries no signal in PaySim.
  Velocity is measured on receivers (mule detection) and Kafka messages are keyed by `nameDest`.
  Real systems compute velocity on sender, receiver, device and card.
- Built-in `isFlaggedFraud` fired 16 times against 8,213 frauds: it catches ~0.2% of fraud.
- Origin balances don't reconcile for 80% of rows, and merchant (M...) balances are always 0:
  known simulation artefacts, tested at `warn` severity, not `error`.

## Why only TRANSFER and CASH_OUT get their own counts
- All 8,213 frauds are TRANSFER (4,097; 0.77% of transfers) or CASH_OUT (4,116; 0.18%).
  PAYMENT, CASH_IN and DEBIT contain zero fraud.
- PaySim's fraud pattern: take over an account, TRANSFER the balance to a mule, then CASH_OUT
  as physical money. CASH_IN adds money to the victim, PAYMENT goes to real merchants,
  DEBIT goes to a named bank account; none moves money away from a victim untraceably.
- `tx_count` still counts every type; `transfer_count` and `cash_out_count` isolate the
  fraud-relevant flow so busy merchants (many legitimate payments) don't drown out mule
  accounts receiving a few transfers.
- Other types are one `countif` each if a later question needs them.

## Streaming (Days 5-6)
- Spark runs in Docker (avoids Windows winutils/Hadoop setup), reading Kafka via INTERNAL listener.
- Event time = 2026-01-01 + (step - 1) hours. Hour granularity only; no invented minutes.
- Spark computes hourly windows only; rolling 24h views are built in dbt from that atomic grain.
- 2-hour watermark. Finalised windows reconciled to the producer's per-step counts exactly:
  everything through step 69 emitted, steps 70-72 held open by the watermark.
- Amounts as NUMERIC (DECIMAL 18,2), never DOUBLE.
- Raw table keeps every event plus `kafka_partition`/`kafka_offset` for deduplication.
- Late-event injection demo scoped out; watermark behaviour shown by the held-open hours.

## dbt (Days 7-8)
- Project files written by hand: profile lives in the repo and reads `.env` via `env_var()`.
- `generate_schema_name` overridden so models land in the Terraform-managed datasets.
- Freshness uses `ingested_at` (pipeline clock), never the simulated `event_time`.
- Hourly inflow rebuilt in dbt from raw transactions, so late events Spark dropped are included.
- Incremental lookback = 6 hours: 3x the stream's 2-hour watermark. Later events need --full-refresh.
- `distinct_senders` is non-additive: never sum it across hours.- Flag thresholds, set without looking at the fraud label:
  - high value > 200,000: PaySim's own isFlaggedFraud rule, so the comparison is like-for-like.
  - high-velocity receiver >= 13 risky transactions in 24h: the 99th percentile of customer
    account-hours (2-3 Jan, excluding the incomplete first day). An initial guess of 5 sat near
    the 75th percentile and would have flagged ordinary accounts.

## Rule evaluation (Day 8, first 72 simulated hours: 1,030,563 transactions, 890 frauds)
- is_suspicious = risky type (TRANSFER/CASH_OUT) AND any of: high value, origin drained,
  high-velocity receiver. Rule designed before evaluation and kept unchanged afterwards.
- Result: 300,127 alerts, 881 frauds caught. Recall 99%, precision 0.3% (~340 alerts per real
  fraud). Base fraud rate 0.086%, so ~3.5x better than random but not operationally usable.
- PaySim's own isFlaggedFraud caught 0 frauds in this window (its 16 flags fall later in the month).
- Per signal (among risky types): origin drained 97% recall / 0.45% precision; high value
  61% / 0.27%; high velocity 1.6% / 0.05% (worse than random); 2+ signals 59% / 0.45%.
- Finding: receiver velocity does not indicate fraud in PaySim. Fraud proceeds land in accounts
  that rarely receive transfers, so the mule hypothesis is not supported by this dataset.
- Better precision would need a trained model; out of scope for an analytics engineering build.
- Known PaySim artefact (fraud transfers often don't update the receiver's balance) deliberately
  not used: it reflects how the simulation was built, not real criminal behaviour.
- dim_accounts: 345,272 merchants received 345,303 payments, so nearly every merchant ID appears once; like senders, PaySim mostly generates fresh IDs. Only customer receivers repeat meaningfully.
- Test severity by column role: keys, relationships and allowed categories are `error` (a
  failure skips everything downstream); known PaySim artefacts like origin balances not
  reconciling are `warn` (reported with a count on every run, never blocking).
- Failing-test demo: removing "debit" from accepted transaction types made staging fail and
  every intermediate model and mart SKIP, so bad data stops at staging.
- Idempotency: two consecutive `dbt run`s left row counts, totals and a BIT_XOR(FARM_FINGERPRINT(key))
  fingerprint identical for the hourly model, fct_transactions and dim_accounts.
- Cross-model reconciliation: total amount is 163,817,592,495.44 in the hourly model, the fact and
  the account dimension, three different grains agreeing to the cent.
- Backfill path tested: re-running 2026-01-02 through the backfill vars, then rebuilding downstream, left counts, totals and key fingerprints identical across all three check tables.
- Airflow runs dbt as the paysim-pipeline service account (key mounted read-only), never as a person: the least-privilege IAM from Day 2 is exercised on every run. Laptop development uses personal OAuth (dev/audit targets).
- Backfill is parameterised in Airflow (backfill_start/backfill_end params passed to dbt as vars). A backfill of 2026-01-02 through the DAG reproduced identical counts, totals and fingerprints.
