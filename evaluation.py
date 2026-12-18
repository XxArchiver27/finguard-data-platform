"""Mature-cohort evaluation. Never join truth until ranks have been fixed."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from engine import POLICIES
from scenarios import FIRST, PERIOD

LIMITS = (1, 2, 4, 8)
PHASES = [(0, 14), (14, 21), (21, 28)]
# Count entire slots on their delivery day. Events arriving past the
# study cutoff count as missed on the final day and consume no capacity.
MART = """
SELECT c.tx_id, least(c.received_at::date, DATE '2025-04-28') AS day,
       c.event_at, c.received_at, c.decision_at, c.amount_kop, c.probability, c.peers,
       NOT c.eligible AS expired, o.is_fraud, c.amount_kop*o.is_fraud AS fraud_kop,
       r.amount,r.risk,r.exposure,r.network
FROM candidates c JOIN outcomes o USING(tx_id) LEFT JOIN ranks r USING(tx_id)
ORDER BY c.event_at,c.tx_id
"""
EXAMPLES = """
WITH sample AS (
 SELECT e.*,r.network,r.exposure AS baseline
 FROM candidates e JOIN ranks r USING(tx_id)
 WHERE r.network<=4 AND e.peers>=3
 QUALIFY row_number() OVER (
   PARTITION BY e.event_at::date ORDER BY e.peers DESC,e.exposure DESC,e.tx_id
 )<=4
)
SELECT e.tx_id,e.customer_id,e.device_id,e.amount_kop,e.event_at,e.received_at,
       e.decision_at,e.peers,e.network,e.baseline,e.probability,o.is_fraud,o.label_at,
       list(struct_pack(id:=h.customer_id,ts:=strftime(h.event_at,'%H:%M:%S'),
              amount:=h.amount_kop) ORDER BY h.event_at,h.tx_id) AS history
FROM sample e JOIN outcomes o USING(tx_id)
JOIN ledger h ON h.device_id=e.device_id AND h.customer_id<>e.customer_id
 AND h.event_at>=e.event_at-INTERVAL 6 HOUR AND h.event_at<e.event_at
 AND h.received_at<=e.received_at
GROUP BY ALL ORDER BY e.event_at,e.tx_id
"""


def psi(reference, observed):
    """PSI using fixed score bins, with 0.5 pseudo-observations per bin."""
    edges = [0, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 1.01]

    def dist(x):
        n = np.histogram(x, bins=edges)[0] + 0.5
        return n / n.sum()

    p, q = dist(reference), dist(observed)
    return float(((q - p) * np.log(q / p)).sum())


def daily_metrics(data):
    baseline = data[data.day < FIRST + pd.Timedelta(days=14)].probability
    rows = []
    for day, g in data.groupby("day"):
        rows.append(
            dict(
                date=day.strftime("%Y-%m-%d"),
                n=len(g),
                expired=int(g.expired.sum()),
                fraud=int(g.is_fraud.sum()),
                gross=int(g.fraud_kop.sum()),
                linked=int((g.peers >= 3).sum()),
                psi=round(psi(baseline, g.probability), 5),
                ap=round(float(average_precision_score(g.is_fraud, g.probability)), 6)
                if g.is_fraud.sum()
                else None,
                **{p: [counts(g, g[p].le(k)) for k in LIMITS] for p in POLICIES},
            )
        )
    return rows


def counts(g, mask):
    selected = g[mask]
    return [
        len(selected),
        int(selected.is_fraud.sum()),
        int(selected.fraud_kop.sum()),
        int(((selected.peers >= 3) & (selected.is_fraud == 0)).sum()),
    ]


def comparison(rows, k=4, recovery=0.70, price=50):
    """Paired day bootstrap, per-day means in RUB. Positive favors network."""
    idx = LIMITS.index(k)
    delta = []
    for row in rows:
        a, b = row["exposure"][idx], row["network"][idx]
        delta.append((b[2] - a[2]) * recovery / 100 - (b[0] - a[0]) * price)
    samples = (
        np.random.default_rng(42).choice(delta, size=(5000, len(delta))).mean(axis=1)
    )
    return {
        "days": len(rows),
        "mean_rub": round(float(np.mean(delta)), 2),
        "interval95": np.round(np.quantile(samples, [0.025, 0.975]), 2).tolist(),
    }


def publish(c, folder, key, identity):
    data = c.sql(MART).df()
    if len(data) != PERIOD * identity["size"] or data.day.nunique() != PERIOD:
        raise ValueError("Unexpected cohort size")
    rows = daily_metrics(data)
    comparisons = [comparison(rows[a:b]) for a, b in [(0, PERIOD), *PHASES]]
    cases = json.loads(
        c.sql(EXAMPLES).df().to_json(orient="records", date_format="iso")
    )
    audit = c.sql("select * from offsets order by batch").df()
    audit.to_csv(folder / "partitions.csv", index=False)
    totals = {
        col: int(audit[col].sum())
        for col in ["received", "duplicates", "accepted", "rejected"]
    }
    # A portable, flat analytical mart for ad-hoc SQL and BI.
    c.sql(MART).write_parquet(str(folder / "evaluation.parquet"), compression="zstd")
    stats = []
    for row in rows:
        for p in POLICIES:
            for k, (n, tp, value, fp_links) in zip(LIMITS, row[p]):
                stats.append(
                    {
                        "day": row["date"],
                        "strategy": p,
                        "capacity": k,
                        "operations": row["n"],
                        "expired": row["expired"],
                        "fraud": row["fraud"],
                        "fraud_kop": row["gross"],
                        "reviews": n,
                        "tp": tp,
                        "fp": n - tp,
                        "selected_fraud_kop": value,
                        "fp_linked": fp_links,
                        "psi": row["psi"],
                        "ap": row["ap"],
                    }
                )
    summary = pd.DataFrame(stats)
    summary.to_csv(folder / "policy_daily.csv", index=False)
    print(
        summary.query("capacity==4")
        .groupby("strategy")[["reviews", "tp", "fp", "selected_fraud_kop", "fp_linked"]]
        .sum()
    )
    print("Paired comparison:", comparisons)
    payload = {
        "key": key,
        "seed": identity["seed"],
        "size": identity["size"],
        "days": rows,
        "examples": cases,
        "intervals": comparisons,
        "audit": totals,
        "limits": LIMITS,
    }
    payload_json = json.dumps(
        payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    (folder / "metrics.json").write_text(payload_json, encoding="utf8")
    template = Path(__file__).with_name("control.html").read_text(encoding="utf8")
    return template.replace("__DATA__", payload_json.replace("</", "<\\/"))
