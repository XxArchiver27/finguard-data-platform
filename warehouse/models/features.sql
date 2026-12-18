-- Exclude all events at the current timestamp, including peers.
select tx_id, customer_id, event_at, category, amount_kop, new_device, foreign_tx,
       hour(event_at) as hour_utc, dayofweek(event_at) as weekday,
       count(*) over history as prev_count,
       coalesce(avg(amount_kop) over history,0) as prev_avg_kop
from {{ source('bank', 'transactions') }}
window history as (partition by customer_id order by event_at
    range between interval 7 days preceding and interval 1 microsecond preceding)
