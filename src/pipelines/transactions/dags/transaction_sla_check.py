"""CRITERIA: 2.8 — SLA check at 05:00 (early warning) and 06:00 (deadline) SAST.

Equivalent to `make sla-check`. Status (ON_TIME / AT_RISK / BREACHED) depends on
warehouse state and wall clock inside the SLA module.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pipeline_docker import pipeline_docker_op

from airflow import DAG

with DAG(
    dag_id="transaction_sla_check",
    description="Evaluate partner delivery SLA (05:00 and 06:00 Africa/Johannesburg)",
    schedule="0 5,6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 0,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["transactions", "sla", "2.8"],
) as dag:
    pipeline_docker_op(
        task_id="run_sla_check",
        command="python -m shared.monitoring.sla",
    )
