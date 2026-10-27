with transactions as (

    select * from {{ ref('fct_transactions') }}
    where is_suspicious

),

alerts as (

    select
        message_id,
        event_time,
        transaction_type,
        amount,
        origin_account_id,
        dest_account_id,
        signal_count,
        -- which signals fired, readable by a person
        rtrim(concat(
            if(is_high_value, 'high_value, ', ''),
            if(is_origin_drained, 'origin_drained, ', ''),
            if(is_high_velocity_dest, 'high_velocity_dest, ', '')
        ), ', ') as signals_fired,
        -- in reality the outcome arrives days later (chargeback, investigation); PaySim gives it upfront
        case when is_fraud then 'confirmed_fraud' else 'false_positive' end as alert_outcome

    from transactions

)

select * from alerts
