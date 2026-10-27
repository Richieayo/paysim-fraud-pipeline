{{
    config(
        partition_by={'field': 'event_time', 'data_type': 'timestamp', 'granularity': 'day'},
        cluster_by=['dest_account_id']
    )
}}

with flagged as (

    select * from {{ ref('int_paysim__transactions_flagged') }}

),

staging as (

    select message_id, dest_balance_before, dest_balance_after
    from {{ ref('stg_paysim__transactions') }}

),

final as (

    select
        -- keys
        f.message_id,
        f.origin_account_id,
        f.dest_account_id,

        -- when and what
        f.event_time,
        f.hour_start,
        f.transaction_type,
        f.dest_account_type,
        f.amount,

        -- balances (known PaySim artefacts; see warn-level tests)
        f.origin_balance_before,
        f.origin_balance_after,
        s.dest_balance_before,
        s.dest_balance_after,

        -- fraud signals and verdict
        f.risky_tx_count_24h,
        f.is_risky_type,
        f.is_high_value,
        f.is_origin_drained,
        f.is_high_velocity_dest,
        f.signal_count,
        f.is_suspicious,

        -- ground truth and PaySim's own rule, for evaluation
        f.is_fraud,
        f.is_flagged_fraud

    from flagged as f
    inner join staging as s using (message_id)

)

select * from final
