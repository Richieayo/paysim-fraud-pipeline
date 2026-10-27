
with transactions as (

    select * from {{ ref('stg_paysim__transactions') }}

),

-- every account appears either as a sender or a receiver; stack both roles into one list
account_activity as (

    select origin_account_id as account_id, event_time, 'sent' as direction, amount
    from transactions

    union all

    select dest_account_id as account_id, event_time, 'received' as direction, amount
    from transactions

),

accounts as (

    select
        account_id,
        case when starts_with(account_id, 'M') then 'merchant' else 'customer' end as account_type,
        min(event_time) as first_seen_at,
        max(event_time) as last_seen_at,
        countif(direction = 'sent') as tx_sent_count,
        countif(direction = 'received') as tx_received_count,
        sum(if(direction = 'sent', amount, 0)) as amount_sent,
        sum(if(direction = 'received', amount, 0)) as amount_received

    from account_activity
    group by account_id

)

select * from accounts
