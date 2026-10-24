{{ config(materialized='table') }}

with transactions as (

    select * from {{ ref('stg_paysim__transactions') }}

),

features as (

    select
        dest_account_id,
        hour_start,
        risky_tx_count_24h,
        active_hours_24h
    from {{ ref('int_paysim__dest_account_features') }}

),

joined as (

    select
        t.message_id,
        t.event_time,
        timestamp_trunc(t.event_time, hour) as hour_start,
        t.transaction_type,
        t.amount,
        t.origin_account_id,
        t.origin_balance_before,
        t.origin_balance_after,
        t.dest_account_id,
        t.dest_account_type,
        f.risky_tx_count_24h,
        f.active_hours_24h,
        t.is_fraud,
        t.is_flagged_fraud

    from transactions as t
    left join features as f
        on  t.dest_account_id = f.dest_account_id
        and timestamp_trunc(t.event_time, hour) = f.hour_start

),

flagged as (

    select
        *,
        transaction_type in ('transfer', 'cash_out') as is_risky_type,
        amount > {{ var('high_value_amount') }} as is_high_value,
        origin_balance_before > 0 and origin_balance_after = 0 as is_origin_drained,
        risky_tx_count_24h >= {{ var('high_velocity_risky_tx_24h') }} as is_high_velocity_dest

    from joined

),

final as (

    select
        *,
        cast(is_high_value as int64)
            + cast(is_origin_drained as int64)
            + cast(is_high_velocity_dest as int64) as signal_count,
        is_risky_type
            and (is_high_value or is_origin_drained or is_high_velocity_dest) as is_suspicious

    from flagged

)

select * from final