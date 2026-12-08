"""CRITERIA: 2.1 / 2.2 / 2.8 — DAG schedules and DockerOperator wiring."""

from __future__ import annotations

from airflow.models import DagBag
from airflow.providers.docker.operators.docker import DockerOperator

DAG_DIR = "/opt/airflow/dags"


def _bag() -> DagBag:
    return DagBag(dag_folder=DAG_DIR, include_examples=False)


def test_sweep_dag_structure():
    dag = _bag().get_dag("transaction_sweep")
    assert dag is not None
    assert dag.max_active_runs == 1
    assert dag.schedule_interval == "0 5 * * *" or str(dag.timetable.summary) == "0 5 * * *"
    task = dag.get_task("run_sweep")
    assert isinstance(task, DockerOperator)
    assert "pipelines.transactions.main" in task.command
    assert "--trigger sweep" in task.command


def test_file_ingest_dag_structure():
    dag = _bag().get_dag("transaction_file_ingest")
    assert dag is not None
    assert "wait_for_csv" in dag.task_ids
    assert "process_new_files" in dag.task_ids
    process = dag.get_task("process_new_files")
    assert isinstance(process, DockerOperator)
    assert "--trigger event" in process.command
    # Sensor precedes process
    assert dag.get_task("wait_for_csv").downstream_task_ids == {"process_new_files"}


def test_sla_dag_structure():
    dag = _bag().get_dag("transaction_sla_check")
    assert dag is not None
    task = dag.get_task("run_sla_check")
    assert isinstance(task, DockerOperator)
    assert "shared.monitoring.sla" in task.command
