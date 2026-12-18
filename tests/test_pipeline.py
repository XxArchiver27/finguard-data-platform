import duckdb
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api import app
from bank import ingest, source
from report import FEATURES, measure, split
from run import DB


@pytest.fixture
def con():
    with duckdb.connect() as c:
        yield c


def test_replay(con, tmp_path):
    for i in (1, 0, 1):
        ingest(con, tmp_path, i)
    assert len(list(tmp_path.glob("*.parquet"))) == 2
    assert con.sql(
        "select count(*), count(distinct tx_id) from transactions"
    ).fetchone() == (2000, 2000)
    assert con.sql(
        "select sum(duplicate_count),sum(rejected) from audit"
    ).fetchone() == (10, 4)


def test_rollback(con, tmp_path):
    ingest(con, tmp_path, 0)
    before = con.sql("select sum(amount_kop) from transactions").fetchone()
    batch = source(0)
    batch.iloc[0, 3] += 11  # contradicts a duplicate
    with pytest.raises(ValueError, match="conflicting"):
        ingest(con, tmp_path, 0, batch)
    assert con.sql("select sum(amount_kop) from transactions").fetchone() == before


def test_wrong_day(con, tmp_path):
    with pytest.raises(ValueError):
        ingest(con, tmp_path, 0, source(1))


def test_cost():
    df = pd.DataFrame({"is_fraud": [1, 1, 0], "amount_kop": [500, 7500, 20]})
    assert measure(df, np.array([True, False, True])) == dict(
        tp=1, fp=1, fn=1, missed=75, cost=175
    )


def test_no_leakage():
    assert not set(FEATURES) & {"label_at", "is_fraud", "tx_id", "customer_id"}
    with duckdb.connect(str(DB), read_only=True) as c:
        a, b, z = split(c.sql("select event_at,label_at from transactions").df())
        assert (
            a.label_at.max() < b.event_at.min() and b.label_at.max() < z.event_at.min()
        )
        assert [len(x) for x in [a, b, z]] == [48000, 18000, 20000]
        assert (
            c.sql("""select count(*) from features where prev_count<>0
          and event_at=(select min(t.event_at) from transactions t
          where t.customer_id=features.customer_id)""").fetchone()[0]
            == 0
        )


def test_api():
    client = TestClient(app)
    payload = dict(
        category="Food",
        amount_kop=150000,
        new_device=0,
        foreign_tx=0,
        hour_utc=11,
        weekday=1,
        prev_count=3,
        prev_avg_kop=120000,
    )
    r = client.post("/score", json=payload)
    assert r.status_code == 200 and 0 <= r.json()["score"] <= 1
    assert client.post("/score", json=dict(payload, is_fraud=1)).status_code == 422
    assert client.post("/score", json=dict(payload, amount_kop=-1)).status_code == 422


def test_fixed_budget():
    from report import top_daily

    events = pd.DataFrame(
        {
            "event_at": pd.to_datetime(["2025-01-01", "2025-01-01", "2025-01-02"]),
            "is_fraud": [1, 0, 1],
            "amount_kop": [100, 200, 300],
            "tx_id": [1, 2, 3],
        }
    )
    assert top_daily(events, [0.7, 0.7, 0.1], budget=1)["tp"] == 2
    assert top_daily(events, [0.1, 0.8, 0.9], budget=1)["fp"] == 1


def test_reopen(tmp_path):
    db = str(tmp_path / "again.db")
    for i in range(2):
        with duckdb.connect(db) as c:
            for d in range(4):
                ingest(c, tmp_path, d)
            assert c.sql("select count(*) from transactions").fetchone()[0] == 4000
