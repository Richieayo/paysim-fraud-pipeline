{{
    config(
        materialized='incremental',
        unique_key='account_hour_id',
        incremental_strategy='merge',
        partition_by={'field': 'hour_start', 'data_type': 'timestamp', 'granularity': 'day'},
        cluster_by=['dest_account_id'],
        on_schema_change='fail'
    )
}}

with transactions as (

    select
        *,
        timestamp_trunc(event_time, hour) as hour_start
    from {{ ref('stg_paysim__transactions') }}

    {% if is_incremental() %}
        {% if var('backfill_start', none) is not none %}
    -- Backfill: reprocess exactly the requested event-time range (start inclusive, end exclusive)
    where event_time >= timestamp('{{ var("backfill_start") }}')
      and event_time <  timestamp('{{ var("backfill_end") }}')
        {% else %}
    -- Normal run: reprocess the most recent hours, far enough back to catch late events
    where event_time >= (
        select timestamp_sub(max(hour_start), interval {{ var('lookback_hours') }} hour)
        from {{ this }}
    )
        {% endif %}
    {% endif %}

),

hourly as (

    select
        concat(dest_account_id, '|', format_timestamp('%Y-%m-%dT%H', hour_start)) as account_hour_id,
        dest_account_id,
        any_value(dest_account_type) as dest_account_type,
        hour_start,
        count(*) as tx_count,
        sum(amount) as total_amount,
        max(amount) as max_amount,
        countif(transaction_type = 'transfer') as transfer_count,
        countif(transaction_type = 'cash_out') as cash_out_count,
        count(distinct origin_account_id) as distinct_senders,
        countif(is_fraud) as fraud_count,
        max(ingested_at) as last_ingested_at

    from transactions
    group by dest_account_id, hour_start

)

select * from hourly
