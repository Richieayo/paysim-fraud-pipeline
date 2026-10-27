with transactions as (

    select * from {{ ref('fct_transactions') }}

),

totals as (

    select
        count(*) as total_transactions,
        countif(is_fraud) as total_frauds,
        max(event_time) as evaluated_through
    from transactions

),

rules as (

    select 'is_suspicious (combined rule)' as rule_name,
           countif(is_suspicious) as flagged,
           countif(is_suspicious and is_fraud) as caught
    from transactions
    union all
    select 'origin_drained', countif(is_risky_type and is_origin_drained),
           countif(is_risky_type and is_origin_drained and is_fraud) from transactions
    union all
    select 'high_value', countif(is_risky_type and is_high_value),
           countif(is_risky_type and is_high_value and is_fraud) from transactions
    union all
    select 'high_velocity_dest', countif(is_risky_type and is_high_velocity_dest),
           countif(is_risky_type and is_high_velocity_dest and is_fraud) from transactions
    union all
    select '2+ signals', countif(is_risky_type and signal_count >= 2),
           countif(is_risky_type and signal_count >= 2 and is_fraud) from transactions
    union all
    select 'paysim isFlaggedFraud (baseline)', countif(is_flagged_fraud),
           countif(is_flagged_fraud and is_fraud) from transactions

),

final as (

    select
        r.rule_name,
        r.flagged,
        r.caught,
        t.total_frauds,
        safe_divide(r.caught, t.total_frauds) as recall,
        safe_divide(r.caught, r.flagged) as precision,
        safe_divide(t.total_frauds, t.total_transactions) as base_fraud_rate,
        t.evaluated_through

    from rules as r
    cross join totals as t

)

select * from final
