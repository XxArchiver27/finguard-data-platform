-- Run on the selected lab.duckdb. All amounts in the source are kopecks.
-- Audit the four-place queue, including any SLA violation.
WITH slots AS (
  SELECT decision_at, count(*) FILTER (WHERE network<=4) AS selected,
         count(*) FILTER (WHERE network<=4 AND NOT eligible) AS breach,
         count(*) FILTER (WHERE eligible) AS available
  FROM candidates LEFT JOIN ranks USING(tx_id)
  GROUP BY decision_at
)
SELECT * FROM slots WHERE breach>0 OR selected<>least(4,available);

-- Which cases did the device policy add or displace? Never sum across strategies.
WITH swaps AS (
  SELECT c.tx_id, c.amount_kop, o.is_fraud, c.peers, c.decision_at,
         CASE WHEN r.network<=4 THEN 'added' ELSE 'displaced' END AS movement
  FROM candidates c JOIN ranks r USING(tx_id) JOIN outcomes o USING(tx_id)
  WHERE (r.network<=4)<>(r.exposure<=4)
)
SELECT movement, count(*) AS cases, sum(is_fraud) AS confirmed,
       sum(amount_kop*is_fraud)/100 AS fraud_rub,
       count(*) FILTER (WHERE is_fraud=0 AND peers>=3) AS benign_shared
FROM swaps GROUP BY movement ORDER BY movement;

-- A snapshot as of April 22. Null means that no labels have matured yet.
-- Avoid replacing delayed labels with zero.
WITH params AS (SELECT TIMESTAMP '2025-04-22 00:00:00' AS cutoff)
SELECT c.event_at::date AS event_day, count(*) AS observed,
       count(*) FILTER (WHERE label_at<=cutoff) AS mature,
       round(avg(is_fraud) FILTER (WHERE label_at<=cutoff),5) AS rate_known
FROM candidates c JOIN outcomes USING(tx_id) CROSS JOIN params
WHERE c.received_at<cutoff GROUP BY event_day ORDER BY event_day DESC;
