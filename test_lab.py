"""Invariant, replay and API tests for the second, out-of-time cohort."""

import json
from uuid import uuid4

import duckdb
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

import desk
from api import app
from engine import ASOF, POLICIES, SCHEMA, apply_batch, reconcile
from evaluation import LIMITS, MART, comparison, daily_metrics, publish
from scenarios import PERIOD, WARM, deliveries


class Constant:
    def predict_proba(self, df, **kwargs):
        assert not {"label_at", "is_fraud", "device_id", "tx_id", "customer_id"} & set(
            df
        )
        return np.tile([0.99, 0.01], (len(df), 1))


def test_two_clocks_and_distinct_peers():
    # tx 6 sees only two earlier customers despite 5 neighboring rows.
    with duckdb.connect() as c:
        c.execute(SCHEMA)
        c.execute("""INSERT INTO ledger
            SELECT id, cust, '2025-04-06'::timestamp + t*interval 1 minute,
                100,'Retail',0,0,88,'2025-04-06'::timestamp + r*interval 1 minute
            FROM (values (1,7,0,1),(2,7,1,2),(3,8,2,3),(4,9,3,22),
                         (5,10,4,4),(6,11,4,5),(7,11,-500,-490),
                         (8,11,2,60),(9,12,-357,-350)) v(id,cust,t,r)""")
        c.execute("create temp table fresh as select * from ledger where tx_id=6")
        row = c.sql(ASOF).df().iloc[0]
        assert (row.peers, row.prev_count, row.prev_avg_kop) == (2, 1, 100)


def test_crash_and_exact_replay(tmp_path):
    part = next(deliveries(500, 17))
    path = str(tmp_path / "db")
    with duckdb.connect(path) as c:
        c.execute(SCHEMA)
        with pytest.raises(RuntimeError, match="Simulated"):
            apply_batch(c, *part, Constant(), fail_before_commit=True)
    with duckdb.connect(path) as c:
        for name in ("quarantine", "ledger", "offsets", "signals", "outcomes"):
            assert not c.sql(f"from {name} limit 1").fetchone()
        assert apply_batch(c, *part, Constant())
        assert not apply_batch(c, *part, Constant())
        changed = part[1].copy()
        changed.loc[3, "amount_kop"] += 1
        with pytest.raises(ValueError, match="Changed payload"):
            apply_batch(c, part[0], changed, part[2], Constant())
        with pytest.raises(ValueError, match="Gap"):
            apply_batch(c, part[0] + 2, part[1], part[2], Constant())
        assert c.sql("select count(*) from quarantine").fetchone() == (1,)


def test_label_contract():
    d, p, t = next(deliveries(500, 17))
    with duckdb.connect() as c:
        c.execute(SCHEMA)
        t = t.copy()
        t.loc[0, "label_at"] = p.loc[0, "event_at"]
        with pytest.raises(ValueError, match="premature"):
            apply_batch(c, d, p, t, Constant())
        with pytest.raises(ValueError, match="schema"):
            apply_batch(c, d, p.assign(is_fraud=1), t, Constant())


@pytest.fixture(scope="module")
def cohort():
    with duckdb.connect() as c:
        c.execute(SCHEMA)
        for part in deliveries(500, 17):
            apply_batch(c, *part, Constant())
        reconcile(c, 500 * (WARM + PERIOD))
        yield c


def test_ranks_and_budget(cohort):
    c = cohort
    for p in POLICIES:
        assert (
            c.sql(f"""SELECT count(*) FROM (
             SELECT decision_at FROM ranks JOIN candidates USING(tx_id)
             GROUP BY decision_at HAVING min(ranks.{p})<>1
               OR max(ranks.{p})<>count(*) OR count(distinct ranks.{p})<>count(*))""").fetchone()
            == (0,)
        )
    assert (
        c.sql("""select count(*) from candidates join ranks using(tx_id)
        where decision_at > event_at + interval 60 minute or decision_at > '2025-04-29'""").fetchone()
        == (0,)
    )
    frame = c.sql(MART).df()
    assert len(frame) == 500 * PERIOD
    for row in daily_metrics(frame):
        for i, cap in enumerate(LIMITS):
            assert len({row[p][i][0] for p in POLICIES}) == 1
            assert row["amount"][i][0] <= 48 * cap
    assert comparison(daily_metrics(frame), recovery=0)["mean_rub"] == 0


def test_outcomes_do_not_change_ranking(cohort):
    c = cohort
    ranks = c.sql("from ranks order by tx_id").df()
    c.execute("begin")
    try:
        c.execute("update outcomes set is_fraud=1-is_fraud")
        reconcile(c, 500 * (WARM + PERIOD))
        pd.testing.assert_frame_equal(ranks, c.sql("from ranks order by tx_id").df())
    finally:
        c.execute("rollback")


def test_tied_scores(cohort):
    assert cohort.sql("""select count(*) from (
        select tx_id,lag(tx_id) over(partition by decision_at order by risk) as prev
        from ranks join candidates using(tx_id)) where prev>tx_id""").fetchone() == (0,)


def test_publishing(cohort, tmp_path):
    html = publish(cohort, tmp_path, "smoke", {"size": 500, "seed": 17})
    assert "__DATA__" not in html and "Расследования" in html
    assert len(pd.read_csv(tmp_path / "policy_daily.csv")) == 448
    assert duckdb.read_parquet(str(tmp_path / "evaluation.parquet")).count(
        "*"
    ).fetchone() == (14000,)


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(desk, "OUT", tmp_path)
    desk.snapshot.cache_clear()
    (tmp_path / "current.txt").write_text("test")
    folder = tmp_path / "labs" / "test"
    folder.mkdir(parents=True)
    case = {"tx_id": 11, "is_fraud": 1, "label_at": "2025-05-01"}
    (folder / "metrics.json").write_text(json.dumps({"examples": [case]}))
    yield TestClient(app)
    desk.snapshot.cache_clear()


def test_case_access_and_audit(client):
    url = "/runs/test/cases/11"
    assert "is_fraud" not in client.get(url).json()
    assert '"is_fraud": 1' not in client.get("/desk").text
    action = {
        "request_id": str(uuid4()),
        "version": 0,
        "status": "review",
        "note": "Сверить устройство",
    }
    r = client.post(url, json=action)
    assert r.status_code == 200 and "is_fraud" not in r.json()
    assert client.post(url, json=action).json() == r.json()
    assert client.post(url, json=dict(action, note="Другая причина")).status_code == 409
    assert (
        client.post(url, json=dict(action, request_id=str(uuid4()))).status_code == 409
    )
    action.update(request_id=str(uuid4()), status="escalate", version=1)
    result = client.post(url, json=action).json()
    assert result["is_fraud"] == 1 and len(result["history"]) == 2
    assert client.get(url).json() == result


def test_stale_run_and_bad_input(client):
    assert client.get("/runs/older/cases/11").status_code == 409
    assert client.get("/runs/test/cases/13").status_code == 404
    action = {
        "request_id": str(uuid4()),
        "version": 0,
        "status": "clear",
        "note": "Другой клиент",
    }
    assert client.post("/runs/test/cases/11", json=action).status_code == 409
    assert (
        client.post("/runs/test/cases/11", json=dict(action, note=" ")).status_code
        == 422
    )


def test_resume_matches_clean_replay(tmp_path):
    """Persist a crash halfway through a replay and compare with a fresh run."""
    from catboost import CatBoostClassifier

    from lab import OUT, replay

    model = CatBoostClassifier().load_model(str(OUT / "fraud.cbm"))
    reference = tmp_path / "clean"
    reference.mkdir()
    with pytest.raises(RuntimeError, match="Simulated"):
        replay(tmp_path, 500, 31, model, fail_day=12)
    with duckdb.connect(str(tmp_path / "lab.duckdb")) as c:
        assert c.sql("select max(batch) from offsets").fetchone() == (11,)
    assert replay(tmp_path, 500, 31, model) > 0
    assert replay(tmp_path, 500, 31, model) == 0
    replay(reference, 500, 31, model)
    with (
        duckdb.connect(str(tmp_path / "lab.duckdb")) as a,
        duckdb.connect(str(reference / "lab.duckdb")) as b,
    ):
        for name in ("offsets", "ledger", "signals", "outcomes", "ranks", "quarantine"):
            sql = f"select * from {name} order by 1,2"
            pd.testing.assert_frame_equal(
                a.sql(sql).df(), b.sql(sql).df(), check_exact=True
            )
