with activity as (
 select customer_id, date_trunc('month',event_at) as month_start,
        count(*) as operations, sum(amount_kop)::bigint as volume_kop
 from {{ ref('features') }} group by 1,2
)
select *, lag(month_start) over(partition by customer_id order by month_start) as previous_month
from activity
