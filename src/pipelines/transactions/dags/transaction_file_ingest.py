"""CRITERIA: 2.1 / 2.2 — file-landing trigger (local stand-in for S3 ObjectCreated).

Waits until at least one CSV exists under data/raw, then runs the same sweep path as
`make run` so manifest + MERGE keep event and schedule mixes safe.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from pipeline_docker import pipeline_docker_op

from airflow import DAG
from airflow.sensors.python import PythonSensor

RAW_DIR = Path("/opt/airflow/data/raw")


def raw_has_csv() -> bool:
    return RAW_DIR.is_dir() and any(RAW_DIR.glob("*.csv"))


with DAG(
    dag_id="transaction_file_ingest",
    description="Detect CSV drops in data/raw and process via shared run_pipeline (event-style)",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["transactions", "event", "2.1", "2.2"],
) as dag:
    wait_for_csv = PythonSensor(
        task_id="wait_for_csv",
        python_callable=raw_has_csv,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 60,
    )

    process_new_files = pipeline_docker_op(
        task_id="process_new_files",
        # Sweep after sensor: identical code path to make run; SUCCESS checksums are skipped.
        command="python -m pipelines.transactions.main --trigger event",
    )

    wait_for_csv >> process_new_files
