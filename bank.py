"""Synthetic source and replay-safe daily ingestion. Amounts in kopecks, time UTC."""

import hashlib
from pathlib import Path

import numpy as np
import pandas as pd

START = pd.Timestamp("2025-01-01")
DAYS = 90
SIZE = 1000


def source(day, size=SIZE):
    rng = np.random.default_rng(41400 + day)
    customer = rng.integers(1, 1801, size)
    segment = rng.choice(
        ["Retail", "Travel", "Digital", "Food"], size, p=[0.34, 0.1, 0.21, 0.35]
    )
    amount = np.round(
        np.exp(rng.normal(11.4, 1.06, size)) * np.where(segment == "Travel", 3, 1)
    ).astype("int64")
    hour = rng.choice(24, size, p=np.array([1] * 7 + [5] * 15 + [3] * 2) / 88)
    ts = (
        START
        + pd.to_timedelta(day, "D")
        + pd.to_timedelta(hour * 3600 + rng.integers(0, 3600, size), "s")
    )
    new = rng.binomial(1, 0.11, size)
    foreign = rng.binomial(1, 0.07, size)
    # Latent signal and noise are for simulation only. Labels arrive 48 h later.
    logit = (
        -6.5
        + 2.1 * new
        + 1.6 * foreign
        + 1.45 * (hour < 6)
        + 0.85 * np.log(amount / 100000)
        + 0.75 * (segment == "Digital")
        + rng.normal(0, 0.65, size)
    )
    fraud = rng.binomial(1, 1 / (1 + np.exp(-logit)))
    frame = pd.DataFrame(
        dict(
            tx_id=day * 1000000 + np.arange(size),
            customer_id=customer,
            event_at=ts,
            amount_kop=amount,
            category=segment,
            new_device=new,
            foreign_tx=foreign,
            is_fraud=fraud,
            label_at=ts + pd.Timedelta(days=2),
        )
    )
    bad = frame.iloc[:2].copy()
    bad["amount_kop"] = -1
    bad["tx_id"] += 900000
    return pd.concat([frame, frame.iloc[:5], bad], ignore_index=True)


def ingest(con, root, day, frame=None):
    """Replace one partition atomically in SQL. Raw parquet is immutable by hash."""
    if not 0 <= day < DAYS:
        raise ValueError("day outside simulation")
    frame = source(day) if frame is None else frame
    if (
        frame.empty
        or not frame.event_at.dt.normalize().eq(START + pd.Timedelta(days=day)).all()
    ):
        raise ValueError("empty or mixed partition")
    if not (frame.tx_id // 1000000 == day).all():
        raise ValueError("incorrect key partition")
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(frame.to_csv(index=False).encode()).hexdigest()
    path = root / f"d{day:02}-{digest}.parquet"
    con.register("incoming", frame)
    if not path.exists():
        tmp = path.with_suffix(".tmp")
        con.table("incoming").write_parquet(str(tmp), compression="zstd")
        tmp.replace(path)
    con.read_parquet(str(path)).create_view("batch", replace=True)
    con.execute("begin")
    try:
        con.execute("""create or replace temp table eligible as select * from batch
            where amount_kop>0 and is_fraud in (0,1) and label_at>=event_at
            and customer_id is not null and category is not null
            and new_device in (0,1) and foreign_tx in (0,1)""")
        con.execute(
            "create or replace temp table valid as select distinct * from eligible"
        )
        con.execute("""create table if not exists transactions as
                       select 0 as batch_day, * from valid limit 0""")
        con.execute("create unique index if not exists by_id on transactions(tx_id)")
        if con.sql("select count(*)<>count(distinct tx_id) from valid").fetchone()[0]:
            raise ValueError("conflicting payloads for one transaction")
        con.execute(
            "delete from transactions where batch_day=? and tx_id not in (select tx_id from valid)",
            [day],
        )
        con.execute("insert or replace into transactions select ?, * from valid", [day])
        con.execute("""create table if not exists audit(batch_day int primary key, digest varchar,
            received int, accepted int, rejected int, duplicate_count int)""")
        accepted = con.sql("select count(*) from valid").fetchone()[0]
        rejected = con.sql(
            "select (select count(*) from batch)-(select count(*) from eligible)"
        ).fetchone()[0]
        if not accepted:
            raise ValueError("no valid records")
        con.execute(
            "insert or replace into audit values (?,?,?,?,?,?)",
            [
                day,
                digest,
                len(frame),
                accepted,
                rejected,
                len(frame) - accepted - rejected,
            ],
        )
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
