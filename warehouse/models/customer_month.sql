{% set changed = 'customer_id in (select customer_id from affected_customers)' %}
{{ config(materialized=('incremental' if var('rebuild_date', none) else 'table'), incremental_strategy='append',
          pre_hook="{% if is_incremental() %}delete from {{ this }} where " ~ changed ~ "{% endif %}") }}

-- A deleted payment can remove a customer's last active month.
-- Recompute the entire timeline of both old and new owners of the batch.
with activity as (
 select customer_id, date_trunc('month',event_at) as month_start,
        count(*) as operations, sum(amount_kop)::bigint as volume_kop
 from {{ ref('features') }}
 {% if is_incremental() %}
 where {{ changed }}
 {% endif %}
 group by 1,2
)
select *, lag(month_start) over(partition by customer_id order by month_start) as previous_month
from activity
