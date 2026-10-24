{{ config(materialized='table') }}

with hourly as (

    select * from {{ ref('int_paysim__dest_hourly_inflow') }}

),

features as (

    select
        account_hour_id,
        dest_account_id,
        dest_account_type,
        hour_start,

        -- this hour
        transfer_count + cash_out_count as risky_tx_count,
       
        sum(tx_count) over last_24h as tx_count_24h,
        sum(transfer_count + cash_out_count) over last_24h as risky_tx_count_24h,
        sum(total_amount) over last_24h as total_amount_24h,
        max(max_amount) over last_24h as max_amount_24h,
        count(*) over last_24h as active_hours_24h

    from hourly
    window last_24h as (
        partition by dest_account_id
        order by unix_seconds(hour_start)
        range between 82800 preceding and current row   -- 23 hours back + this hour = 24 hours
    )

)

select * from features