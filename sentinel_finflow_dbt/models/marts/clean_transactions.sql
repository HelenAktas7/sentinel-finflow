{{ config(materialized='view') }}

select
    t.*
from {{ ref('stg_transactions') }} as t
left join {{ ref('suspicious_transactions') }} as s
    on t.transaction_id = s.transaction_id
where s.transaction_id is null