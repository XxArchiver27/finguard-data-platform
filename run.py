import argparse
import os
import subprocess
from pathlib import Path

import duckdb

from bank import DAYS, ingest

HOME = Path(__file__).resolve().parent
OUT = HOME / "out"
DB = OUT / "bank.duckdb"


def build(days):
    OUT.mkdir(exist_ok=True)
    with duckdb.connect(str(DB)) as con:
        for day in days:
            ingest(con, OUT / "raw", day)
        if con.sql("select count(*) from audit").fetchone()[0] != DAYS:
            raise ValueError("Run python run.py before using --day")
        print(
            con.sql(
                "select sum(received),sum(accepted),sum(rejected),sum(duplicate_count) from audit"
            )
        )
    env = dict(os.environ, FINGUARD_DB=str(DB), DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    subprocess.run(
        ["dbt", "build", "--profiles-dir", "."],
        cwd=HOME / "warehouse",
        env=env,
        check=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--day",
        type=int,
        choices=range(DAYS),
        help="Rebuild one source partition (0-89)",
    )
    parser.add_argument("--report-only", action="store_true")
    args = parser.parse_args()
    if not args.report_only:
        build(range(DAYS) if args.day is None else [args.day])
    from report import report

    report(DB, OUT)
