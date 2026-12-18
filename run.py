"""FinGuard entry point. Publish only warehouse snapshots that passed dbt."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
from datetime import timedelta
from pathlib import Path

import duckdb

from bank import DAYS, START, ingest, source
from pandas.api.types import is_integer_dtype, is_datetime64_ns_dtype, is_datetime64_dtype

HOME = Path(__file__).resolve().parent
OUT = HOME / "out"
DB = OUT / "bank.duckdb"


def checked(frame):
    expected = source(0, 10).columns
    if not frame.columns.is_unique or set(frame.columns) != set(expected):
        raise ValueError("Batch columns must match the synthetic source")
    for name in ("event_at", "label_at"):
        if not (is_datetime64_ns_dtype(frame[name]) or is_datetime64_dtype(frame[name])):
            raise ValueError("Expected a timezone-naive UTC timestamp")
    for name in ("amount_kop", "tx_id", "customer_id", "is_fraud", "new_device", "foreign_tx"):
        if not is_integer_dtype(frame[name]):
            raise ValueError(f"Expected integer column {name}")
    if not frame.category.isin(["Food", "Retail", "Travel", "Digital"]).all():
        raise ValueError("Unknown category in synthetic batch")
    return frame.loc[:, expected]


def transform(db, day=None):
    cmd = ["dbt", "build", "--profiles-dir", "."]
    if day is None:
        cmd.append("--full-refresh")
    else:
        dt = (START + timedelta(days=day)).date().isoformat()
        cmd += ["--vars", json.dumps({"rebuild_date": dt})]
    env = dict(os.environ, FINGUARD_DB=str(db.resolve()), DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    subprocess.run(cmd, cwd=HOME / "warehouse", env=env, check=True)


def build(days, *, dest=DB, correction=None):
    days = list(days)
    single = len(days) == 1
    if not single and days != list(range(DAYS)):
        raise ValueError("Expected one day or the complete quarter")
    if correction is not None and not single:
        raise ValueError("Pass one corrected batch at a time")
    if correction is not None:
        correction = checked(correction)
    if single and not dest.is_file():
        raise ValueError("Run python run.py before using --day")
    dest.parent.mkdir(exist_ok=True, parents=True)
    # Same filesystem for atomic replacement. The lab has a single writer.
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        stage = Path(temp) / dest.name
        if single:
            if Path(str(dest) + ".wal").exists():
                raise RuntimeError("Close DuckDB and recover its WAL before rebuilding")
            shutil.copyfile(dest, stage)
        with duckdb.connect(str(stage)) as con:
            if single:
                con.execute("""create or replace table affected_customers as
                    select distinct customer_id from transactions where batch_day=?""", days)
            for day in days:
                ingest(con, dest.parent / "raw", day, correction)
            if single:
                con.execute("""insert into affected_customers
                    select distinct customer_id from transactions where batch_day=?
                    except select customer_id from affected_customers""", days)
            if con.sql("select count(*) from audit").fetchone()[0] != DAYS:
                raise ValueError("Incomplete quarter")
            print(con.sql("select sum(received),sum(accepted),sum(rejected),sum(duplicate_count) from audit"))
        transform(stage, days[0] if single else None)
        with duckdb.connect(str(stage)) as con:
            con.execute("drop table if exists affected_customers")
            con.execute("checkpoint")
        os.replace(stage, dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--day", type=int, choices=range(DAYS), metavar="0..89")
    group.add_argument("--report-only", action="store_true")
    parser.add_argument("--batch", type=Path, help="Complete replacement Parquet for --day")
    args = parser.parse_args()
    if args.batch and args.day is None:
        parser.error("--batch requires --day")
    if not args.report_only:
        frame = None
        if args.batch:
            with duckdb.connect() as c:
                frame = c.read_parquet(str(args.batch)).df()
        build(range(DAYS) if args.day is None else [args.day], correction=frame)
    from report import report
    report(DB, OUT)
