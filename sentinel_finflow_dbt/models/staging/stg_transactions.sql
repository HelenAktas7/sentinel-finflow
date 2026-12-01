{{ config(materialized='view') }}

with source as (
    select
        transaction_id,
        card_id,
        safe_cast(amount as numeric) as amount,
        currency,
        merchant_name,
        merchant_category,
        location_city,
        location_country,
        status,
        safe_cast(`timestamp` as timestamp) as transaction_time,
        fraud_tag
    from `sentinel-finflow.sentinel_finflow.transactions_lake_raw`
)

select
    *,
    date(transaction_time) as transaction_date,
    case
        when amount >= 50000 then 'HIGH_AMOUNT_SPIKE'
        when location_country != 'TR' then 'FOREIGN_COUNTRY'
        else null
    end as direct_rule_reason,
    starts_with(coalesce(fraud_tag, ''), 'SUSPICIOUS_')
        as producer_marked_suspicious
from source