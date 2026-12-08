"""CRITERIA: 2.2 — DAG bag loads without import errors."""

from __future__ import annotations

from pathlib import Path

import pytest

from airflow.models import DagBag

DAG_DIR = Path("/opt/airflow/dags")
EXPECTED = {"transaction_sweep", "transaction_file_ingest", "transaction_sla_check"}


@pytest.fixture(scope="module")
def dag_bag() -> DagBag:
    bag = DagBag(dag_folder=str(DAG_DIR), include_examples=False)
    return bag


def test_no_import_errors(dag_bag: DagBag):
    assert dag_bag.import_errors == {}, dag_bag.import_errors


def test_expected_dag_ids_present(dag_bag: DagBag):
    assert EXPECTED.issubset(set(dag_bag.dag_ids))
