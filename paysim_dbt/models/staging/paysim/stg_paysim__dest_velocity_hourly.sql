with source as (

    select * from {{ source('paysim', 'dest_velocity_hourly') }}

),

renamed as (

    select
        -- one row per receiving account per event-time hour
        concat(nameDest, '|', format_timestamp('%Y-%m-%dT%H', window_start)) as account_hour_id,
        window_start,
        window_end,
        nameDest as dest_account_id,
        case when starts_with(nameDest, 'M') then 'merchant' else 'customer' end as dest_account_type,
        tx_count,
        total_amount,
        max_amount,
        transfer_count,
        cash_out_count,
        fraud_count,
        ingested_at

    from source

)

select * from renamed