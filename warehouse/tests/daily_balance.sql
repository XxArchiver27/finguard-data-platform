with expected as (
    select event_at::date dt, category, count(*) n, sum(amount_kop) total,
           sum(is_fraud) fraud_n, sum(is_fraud * amount_kop) fraud_total
    from {{ source('bank','transactions') }}
    group by 1,2
)
select dt, category
from expected full join {{ ref('daily') }} using (dt,category)
where n is distinct from operations or total is distinct from volume_kop
   or fraud_n is distinct from fraud_count or fraud_total is distinct from fraud_kop
