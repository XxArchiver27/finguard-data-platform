-- Retrospective figures after labels mature.
select event_at::date as dt, category, count(*) as operations,
       sum(amount_kop)::bigint as volume_kop,
       sum(is_fraud)::bigint as fraud_count,
       sum(amount_kop*is_fraud)::bigint as fraud_kop
from {{ source('bank', 'transactions') }}
group by 1,2
