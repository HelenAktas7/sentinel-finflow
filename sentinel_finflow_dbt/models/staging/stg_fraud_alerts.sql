{{ config(materialized='view') }}

select distinct
    concat(
        kafka_topic,
        ':',
        cast(kafka_partition as string),
        ':',
        cast(kafka_offset as string)
    ) as alert_id,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    kafka_timestamp as broker_timestamp,
    coalesce(
        json_value(alert_json, '$.card_id'),
        kafka_key
    ) as card_id,
    json_value(alert_json, '$.transaction_id') as transaction_id,
    json_value(alert_json, '$.fraud_reason') as fraud_reason,
    safe_cast(json_value(alert_json, '$.amount') as numeric) as amount,
    safe_cast(json_value(alert_json, '$.transaction_time') as timestamp)
        as transaction_time,
    safe_cast(json_value(alert_json, '$.window_start') as timestamp)
        as window_start,
    safe_cast(json_value(alert_json, '$.window_end') as timestamp)
        as window_end,
    safe_cast(json_value(alert_json, '$.detected_at') as timestamp)
        as detected_at,
    json_value_array(alert_json, '$.cities') as cities,
    json_value_array(alert_json, '$.countries') as countries,
    alert_json
from `sentinel-finflow.sentinel_finflow.fraud_alerts_raw`
