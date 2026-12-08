"""CRITERIA: 2.3 Schema evolution — header check decisions."""

from pathlib import Path

import pytest

from shared.data_contract.loader import load_contract
from shared.ingestion.schema_check import (
    RejectRateBreach,
    check_header,
    enforce_reject_rate,
)

REPO = Path(__file__).resolve().parents[2]
CONTRACT = load_contract(REPO / "contracts" / "transactions.odcs.yaml")
HEADER = (
    "transaction_id,customer_id,transaction_amount,currency,"
    "transaction_timestamp,transaction_status,ingestion_timestamp\n"
)


def _write(path: Path, header_line: str, *rows: str) -> Path:
    path.write_text(header_line + "".join(r + "\n" for r in rows), encoding="utf-8")
    return path


def test_matching_header_proceeds(tmp_path):
    path = _write(
        tmp_path / "ok.csv",
        HEADER,
        "TXN1,C1,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )
    decision = check_header(path, CONTRACT)
    assert decision.ok
    assert decision.new_columns == ()
    assert decision.read_schema is not None
    assert [f.name for f in decision.read_schema.fields if f.name != "_corrupt_record"] == list(
        decision.header
    )


def test_reordered_header_builds_name_aligned_schema(tmp_path):
    reordered = (
        "currency,transaction_id,customer_id,transaction_amount,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    path = _write(
        tmp_path / "reordered.csv",
        reordered,
        "zar,TXN1,C1,1.00,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )
    decision = check_header(path, CONTRACT)
    assert decision.ok
    names = [f.name for f in decision.read_schema.fields if f.name != "_corrupt_record"]
    assert names[0] == "currency"
    assert names[1] == "transaction_id"


def test_missing_required_column_fails_early(tmp_path):
    bad = (
        "customer_id,transaction_amount,currency,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    path = _write(
        tmp_path / "missing.csv",
        bad,
        "C1,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )
    decision = check_header(path, CONTRACT)
    assert not decision.ok
    assert "transaction_id" in decision.missing_required
    assert decision.read_schema is None


def test_new_column_appended_with_alert(tmp_path):
    extended = HEADER.strip() + ",loyalty_tier\n"
    path = _write(
        tmp_path / "newcol.csv",
        extended,
        "TXN1,C1,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z,gold",
    )
    decision = check_header(path, CONTRACT)
    assert decision.ok
    assert decision.new_columns == ("loyalty_tier",)
    assert any(a.startswith("new_column:") for a in decision.alerts)
    assert "loyalty_tier" in [f.name for f in decision.read_schema.fields]


def test_reject_rate_breaker():
    with pytest.raises(RejectRateBreach):
        enforce_reject_rate("f.csv", records_read=10, records_rejected=5, max_reject_rate=0.5)
    enforce_reject_rate("f.csv", records_read=10, records_rejected=4, max_reject_rate=0.5)
