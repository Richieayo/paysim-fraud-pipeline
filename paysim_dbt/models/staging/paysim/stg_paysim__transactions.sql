with source as (
    select * from {{ source('paysim', 'transactions') }}
),

renamed as (
    select
        concat(cast(kafka_partition as string), '-', cast(kafka_offset as string)) as message_id,
        kafka_partition,
        kafka_offset,
        step,
        event_time,
        lower(type) as transaction_type,
        amount,

        nameOrig as origin_account_id,
        oldbalanceOrg as origin_balance_before,
        newbalanceOrig as origin_balance_after,

        nameDest as dest_account_id,
        case when starts_with(nameDest, 'M') then 'merchant' else 'customer' end as dest_account_type,
        oldbalanceDest as dest_balance_before,
        newbalanceDest as dest_balance_after,
        isFraud = 1 as is_fraud,
        isFlaggedFraud = 1 as is_flagged_fraud,
        produced_at,
        ingested_at
        from source

)

select * from renamed