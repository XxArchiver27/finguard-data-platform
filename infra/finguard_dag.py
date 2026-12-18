"""Airflow 2.10 DAG. Use a separate venv on a single Linux worker."""

from datetime import datetime, timezone, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="finguard_replay",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    def task(name, command):
        return BashOperator(
            task_id=name,
            bash_command=(
                'set -eu; cd "${FINGUARD_HOME:?set FINGUARD_HOME}"; source .venv/bin/activate; '
                + command
            ),
        )

    build = task(
        "ingest_and_dbt", """python -c 'import run; run.build(range(run.DAYS))' """
    )
    model = task("train_and_report", "python run.py --report-only")
    checks = task("check", "python -m pytest -q")
    build >> model >> checks
