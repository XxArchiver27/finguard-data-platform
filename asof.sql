-- One row per new arrival, no access to outcomes. Both clocks are necessary.
-- The range reduction limits joins to the relevant slice of the ledger.
WITH history AS (
    SELECT tx_id, customer_id, event_at, received_at, device_id, amount_kop
    FROM ledger
    WHERE event_at >= (SELECT min(event_at) FROM fresh) - INTERVAL 7 DAY
      AND event_at < (SELECT max(event_at) FROM fresh)
),
personal AS (
    SELECT e.tx_id, count(h.tx_id) AS prev_count,
           coalesce(avg(h.amount_kop), 0) AS prev_avg_kop
    FROM fresh e LEFT JOIN history h
      ON e.customer_id = h.customer_id
     AND h.event_at >= e.event_at - INTERVAL 7 DAY
     AND h.event_at < e.event_at AND h.received_at <= e.received_at
    GROUP BY e.tx_id
),
links AS (
    SELECT e.tx_id, count(DISTINCT h.customer_id) AS peers
    FROM fresh e LEFT JOIN history h
      ON e.device_id = h.device_id AND e.customer_id <> h.customer_id
     AND h.event_at >= e.event_at - INTERVAL 6 HOUR
     AND h.event_at < e.event_at AND h.received_at <= e.received_at
    GROUP BY e.tx_id
)
SELECT e.*, hour(e.event_at) AS hour_utc, dayofweek(e.event_at) AS weekday,
       p.prev_count, p.prev_avg_kop, l.peers,
       time_bucket(INTERVAL 30 MINUTE, e.received_at) + INTERVAL 30 MINUTE AS decision_at
FROM fresh e JOIN personal p USING (tx_id) JOIN links l USING (tx_id)
ORDER BY e.received_at, e.tx_id
