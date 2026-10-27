{{ config(severity='warn') }}


select
    message_id,
    origin_balance_before,
    amount,
    origin_balance_after
from {{ ref('fct_transactions') }}
where round(origin_balance_before - amount, 2) != round(origin_balance_after, 2)
