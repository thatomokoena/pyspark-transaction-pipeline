"""CRITERIA: 2.1 — scheduled sweep (05:00 Africa/Johannesburg safety net).

Equivalent to `make run` / `python -m pipelines.transactions.main --trigger sweep`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pipeline_docker import pipeline_docker_op

from airflow import DAG

with DAG(
    dag_id="transaction_sweep",
    description="Sweep data/raw for unprocessed transaction files (Part 2 trigger: sweep)",
    schedule="0 5 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["transactions", "sweep", "2.1"],
) as dag:
    pipeline_docker_op(
        task_id="run_sweep",
        command="python -m pipelines.transactions.main --trigger sweep",
    )
