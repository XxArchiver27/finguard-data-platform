select tx_id from {{ source('bank','transactions') }}
where label_at < event_at + interval 48 hours
