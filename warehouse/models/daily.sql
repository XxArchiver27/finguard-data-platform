{% set day = "date '" ~ var('rebuild_date', '1900-01-01') ~ "'" %}
{{ config(materialized=('incremental' if var('rebuild_date', none) else 'table'), incremental_strategy='append',
          pre_hook="{% if is_incremental() %}delete from {{ this }} where dt = " ~ day ~ "{% endif %}") }}

-- Replace the entire day so categories removed by a correction also disappear.
select event_at::date as dt, category, count(*) as operations,
       sum(amount_kop)::bigint as volume_kop,
       sum(is_fraud)::bigint as fraud_count,
       sum(amount_kop*is_fraud)::bigint as fraud_kop
from {{ source('bank', 'transactions') }}
{% if is_incremental() %}
where event_at::date = {{ day }}
{% endif %}
group by 1,2
