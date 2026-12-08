"""CRITERIA: 2.5 Data contracts — loader and agreement with SOURCE_SCHEMA."""

from pathlib import Path

from pipelines.transactions.domain.schema import BUSINESS_COLUMNS, BUSINESS_KEY, SOURCE_SCHEMA
from shared.data_contract.loader import load_contract

REPO = Path(__file__).resolve().parents[2]
CONTRACT = REPO / "contracts" / "transactions.odcs.yaml"


def test_contract_parses_and_has_required_odcs_keys():
    contract = load_contract(CONTRACT)
    assert contract.id == "transactions"
    assert contract.version
    assert contract.column_names == BUSINESS_COLUMNS
    assert contract.business_key == BUSINESS_KEY
    assert 0 < contract.max_reject_rate <= 1
    assert contract.evolution.on_missing_required_column == "fail"
    assert contract.evolution.on_new_column == "append_new_columns"
    assert contract.sla.timezone == "Africa/Johannesburg"
    assert contract.sla.deadline_hour == 6
    assert any(t.role == "provider" for t in contract.team)
    assert any(t.role == "owner" for t in contract.team)


def test_contract_and_source_schema_agree():
    """schema.py stays the code constant; the contract must list the same business columns."""
    contract = load_contract(CONTRACT)
    schema_fields = [f.name for f in SOURCE_SCHEMA.fields if f.name != "_corrupt_record"]
    assert schema_fields == contract.column_names == BUSINESS_COLUMNS
    assert contract.business_key == BUSINESS_KEY
