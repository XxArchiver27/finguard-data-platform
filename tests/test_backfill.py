"""Regression tests for incremental corrections on a copy of the synthetic quarter."""
import shutil

import duckdb
import pandas as pd
import pytest

import run
from bank import source


def test_backfill_matches_full_refresh(tmp_path):
    db = tmp_path / "test.duckdb"
    shutil.copyfile(run.DB, db)
    day = 30  # Jan 31: seven-day history crosses into February.
    patch = source(day)
    patch = patch[patch.category != "Travel"].copy()
    patch.loc[patch.index[10], "customer_id"] = 88888
    patch.loc[patch.index[11], "amount_kop"] += 100000
    run.build([day], dest=db, correction=patch)
    with duckdb.connect(str(db)) as c:
        assert c.sql("""select count(*) from daily where dt='2025-01-31'
                        and category='Travel'""").fetchone() == (0,)
        assert c.sql("select count(*) from customer_month where customer_id=88888").fetchone() == (1,)
        for name in ('features', 'daily', 'customer_month'):
            c.execute(f"create table actual_{name} as select * from {name}")
    # Keep the same corrected source, rebuild the three models from scratch.
    run.transform(db)
    with duckdb.connect(str(db)) as c:
        for name in ('features', 'daily', 'customer_month'):
            for a,b in ((name, 'actual_'+name), ('actual_'+name, name)):
                assert not c.sql(f"select * from {a} except all select * from {b}").fetchone(), name


def test_invalid_label_preserves_snapshot(tmp_path):
    db = tmp_path / "test.duckdb"
    shutil.copyfile(run.DB, db)
    old = db.read_bytes()
    patch = source(0)
    patch.loc[33, "label_at"] -= pd.Timedelta(hours=1)
    with pytest.raises(run.subprocess.CalledProcessError):
        run.build([0], dest=db, correction=patch)
    assert db.read_bytes() == old


def test_schema():
    batch = source(89)
    assert run.checked(batch[batch.columns[::-1]]).equals(batch)
    with pytest.raises(ValueError):
        run.checked(batch.drop(columns=['tx_id']))
    with pytest.raises(ValueError):
        run.checked(batch.assign(category="unexpected"))
