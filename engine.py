"""Replay by delivery partition. One writer. Exactly-once effects inside DuckDB."""

import hashlib
from pathlib import Path

import numpy as np
import pandas as pd

from report import FEATURES
from scenarios import FIRST, WARM

ASOF = Path(__file__).with_name("asof.sql").read_text(encoding="utf-8")
POLICIES = ("amount", "risk", "exposure", "network")
SCHEMA = """
CREATE TABLE IF NOT EXISTS offsets (
    batch INTEGER PRIMARY KEY, digest VARCHAR, received INTEGER,
    accepted INTEGER, duplicates INTEGER, rejected INTEGER, total_kop BIGINT,
    CHECK (received=accepted+duplicates+rejected)
);
CREATE TABLE IF NOT EXISTS ledger (
    tx_id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, event_at TIMESTAMP NOT NULL,
    amount_kop BIGINT CHECK(amount_kop>0), category VARCHAR, new_device INTEGER,
    foreign_tx INTEGER, device_id BIGINT, received_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine (
    batch INTEGER, tx_id BIGINT, reason VARCHAR, payload JSON
);
CREATE TABLE IF NOT EXISTS signals (
    tx_id BIGINT PRIMARY KEY, prev_count INTEGER, prev_avg_kop DOUBLE, peers INTEGER,
    decision_at TIMESTAMP, probability DOUBLE CHECK(probability BETWEEN 0 AND 1)
);
CREATE TABLE IF NOT EXISTS outcomes (
    tx_id BIGINT PRIMARY KEY, label_at TIMESTAMP NOT NULL, is_fraud INTEGER NOT NULL
    CHECK (is_fraud IN (0,1))
);
"""
RANKS = """
CREATE OR REPLACE VIEW candidates AS
SELECT l.*, s.* EXCLUDE(tx_id),
       s.decision_at <= l.event_at + INTERVAL 60 MINUTE
       AND s.decision_at <= TIMESTAMP '2025-04-29' AS eligible,
       s.probability*l.amount_kop AS exposure,
       CASE WHEN s.peers >= 3 THEN 6 ELSE 1 END AS multiplier
FROM ledger l JOIN signals s USING(tx_id)
WHERE l.event_at >= TIMESTAMP '2025-04-01';
CREATE OR REPLACE TABLE ranks AS
SELECT tx_id,
    row_number() OVER (PARTITION BY decision_at ORDER BY amount_kop DESC, tx_id) AS amount,
    row_number() OVER (PARTITION BY decision_at ORDER BY probability DESC, tx_id) AS risk,
    row_number() OVER (PARTITION BY decision_at ORDER BY exposure DESC, tx_id) AS exposure,
    row_number() OVER (PARTITION BY decision_at ORDER BY exposure*multiplier DESC, tx_id) AS network
FROM candidates WHERE eligible;
"""
COLUMNS = [
    "tx_id",
    "customer_id",
    "event_at",
    "amount_kop",
    "category",
    "new_device",
    "foreign_tx",
    "device_id",
    "received_at",
]


def fingerprint(*frames):
    digest = hashlib.sha256()
    for frame in frames:
        digest.update(str(list(frame.dtypes.items())).encode())
        digest.update(pd.util.hash_pandas_object(frame, index=False).values.tobytes())
    return digest.hexdigest()


def apply_batch(c, batch, raw, labels, model, *, fail_before_commit=False):
    """Reject a changed delivery rather than silently recompute historical decisions."""
    if set(raw) != set(COLUMNS) or set(labels) != {"tx_id", "label_at", "is_fraud"}:
        raise ValueError("Unexpected schema")
    digest = fingerprint(raw, labels)
    row = c.execute("select digest from offsets where batch=?", [batch]).fetchone()
    if row:
        if row[0] != digest:
            raise ValueError("Changed payload at committed offset")
        return False
    expected = c.sql("select max(batch) from offsets").fetchone()[0]
    if batch != (-WARM if expected is None else expected + 1):
        raise ValueError("Gap in delivery sequence")
    if not raw.received_at.dt.normalize().eq(FIRST + pd.Timedelta(days=batch)).all():
        raise ValueError("Delivery outside partition")
    c.register("incoming", raw[COLUMNS])
    c.register("truth", labels)
    c.execute("begin")
    try:
        c.execute("""CREATE OR REPLACE TEMP TABLE classified AS
            SELECT *, CASE
                WHEN tx_id IS NULL OR customer_id IS NULL OR device_id IS NULL THEN 'missing_id'
                WHEN amount_kop IS NULL OR amount_kop<=0 THEN 'nonpositive_amount'
                WHEN event_at IS NULL OR received_at<event_at THEN 'invalid_time'
                WHEN category IS NULL OR category NOT IN ('Digital','Food','Retail','Travel')
                  OR coalesce(new_device,-1) NOT IN (0,1) OR coalesce(foreign_tx,-1) NOT IN (0,1)
                THEN 'invalid_domain' END AS reason
            FROM incoming""")
        c.execute(
            """INSERT INTO quarantine
            SELECT ?,tx_id,reason,to_json(t) FROM classified t WHERE reason IS NOT NULL""",
            [batch],
        )
        c.execute("""CREATE OR REPLACE TEMP TABLE fresh AS
            SELECT DISTINCT * EXCLUDE(reason) FROM classified WHERE reason IS NULL""")
        # A differing payload for one ID violates the PK. Roll back the entire batch.
        c.execute("INSERT INTO ledger BY NAME SELECT * FROM fresh")
        frame = c.sql(ASOF).df()
        if len(frame):
            predictions = model.predict_proba(frame[FEATURES], thread_count=2)[:, 1]
            if not np.isfinite(predictions).all():
                raise ValueError("Invalid probabilities")
            scored = frame[
                ["tx_id", "prev_count", "prev_avg_kop", "peers", "decision_at"]
            ].assign(probability=predictions)
            c.register("scored", scored)
            c.execute("INSERT INTO signals BY NAME SELECT * FROM scored")
        if c.sql("""SELECT count(*) FROM truth FULL JOIN fresh USING(tx_id)
            WHERE truth.tx_id IS NULL OR fresh.tx_id IS NULL
               OR label_at < event_at+INTERVAL 48 HOUR""").fetchone()[0]:
            raise ValueError("Unmatched or premature outcome")
        c.execute("INSERT INTO outcomes BY NAME SELECT * FROM truth")
        rejected = c.sql(
            "select count(*) from classified where reason is not null"
        ).fetchone()[0]
        c.execute(
            """INSERT INTO offsets SELECT ?,?,?,count(*),?-count(*)-?,?,coalesce(sum(amount_kop),0)
                     FROM fresh""",
            [batch, digest, len(raw), len(raw), rejected, rejected],
        )
        if fail_before_commit:
            raise RuntimeError("Simulated worker failure before COMMIT")
        c.execute("commit")
    except Exception:
        c.execute("rollback")
        raise
    return True


def reconcile(c, expected):
    """Block publication if effects, keys, SLA or label timing disagree."""
    row = c.sql("""SELECT (SELECT count(*) FROM ledger),
        (SELECT count(*) FROM outcomes), (SELECT count(*) FROM signals),
        (SELECT sum(accepted) FROM offsets),
        (SELECT sum(total_kop) FROM offsets)=(SELECT sum(amount_kop) FROM ledger),
        (SELECT sum(rejected) FROM offsets)=(SELECT count(*) FROM quarantine),
        (SELECT count(*) FROM ledger JOIN outcomes USING(tx_id) JOIN signals USING(tx_id)
         WHERE decision_at > received_at AND decision_at <= received_at+INTERVAL 30 MINUTE
           AND decision_at < label_at AND probability IS NOT NULL)""").fetchone()
    if row != (expected, expected, expected, expected, True, True, expected):
        raise ValueError(f"Ledger reconciliation failed: {row}")
    c.execute(RANKS)
    if c.sql("""SELECT count(*) FROM candidates FULL JOIN ranks USING(tx_id)
            WHERE eligible IS DISTINCT FROM (ranks.tx_id IS NOT NULL)""").fetchone()[0]:
        raise ValueError("Invalid SLA membership")
