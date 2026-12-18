{% set day = "date '" ~ var('rebuild_date', '1900-01-01') ~ "'" %}
{% set affected = 'event_at >= ' ~ day ~ ' and event_at < ' ~ day ~ ' + interval 8 days' %}
{{ config(materialized=('incremental' if var('rebuild_date', none) else 'table'), incremental_strategy='append',
          pre_hook="{% if is_incremental() %}delete from {{ this }} where " ~ affected ~ "{% endif %}") }}

-- History must be present before the window runs. Trim it only afterwards.
with enriched as (
    select tx_id, customer_id, event_at, category, amount_kop, new_device, foreign_tx,
           hour(event_at) as hour_utc, dayofweek(event_at) as weekday,
           count(*) over history as prev_count,
           coalesce(avg(amount_kop) over history,0) as prev_avg_kop
    from {{ source('bank', 'transactions') }}
    {% if is_incremental() %}
    where event_at >= {{ day }} - interval 7 days
      and event_at < {{ day }} + interval 8 days
    {% endif %}
    window history as (partition by customer_id order by event_at
        range between interval 7 days preceding and interval 1 microsecond preceding)
)
select * from enriched
{% if is_incremental() %}
where {{ affected }}
{% endif %}
