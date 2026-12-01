{{ config(materialized='view') }}

with transaction_alerts as (
    select
        transaction_id,
        fraud_reason
    from {{ ref('stg_fraud_alerts') }}
    where transaction_id is not null

    union distinct

    select
        t.transaction_id,
        a.fraud_reason
    from {{ ref('stg_transactions') }} as t
    inner join {{ ref('stg_fraud_alerts') }} as a
        on t.card_id = a.card_id
       and t.transaction_time between a.window_start and a.window_end
    where a.transaction_id is null
      and a.window_start is not null
      and a.window_end is not null
),

alerts_by_transaction as (
    select
        transaction_id,
        array_agg(
            distinct fraud_reason ignore nulls
            order by fraud_reason
        ) as spark_alert_reasons
    from transaction_alerts
    group by transaction_id
)

select
    t.*,
    a.spark_alert_reasons,
    case
        when t.direct_rule_reason is not null
            then t.direct_rule_reason
        when t.producer_marked_suspicious
            then coalesce(t.fraud_tag, 'PRODUCER_MARKED_SUSPICIOUS')
        when a.transaction_id is not null
            then array_to_string(a.spark_alert_reasons, ', ')
    end as classification_reason
from {{ ref('stg_transactions') }} as t
left join alerts_by_transaction as a
    on t.transaction_id = a.transaction_id
where t.direct_rule_reason is not null
   or t.producer_marked_suspicious
   or a.transaction_id is not null