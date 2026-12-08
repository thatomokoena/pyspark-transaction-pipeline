"""CRITERIA: 2.3 Schema evolution, 2.5 reject-rate — end-to-end against run_pipeline."""

from pathlib import Path

import pytest

from pipelines.transactions.main import run_pipeline

HEADER = (
    "transaction_id,customer_id,transaction_amount,currency,"
    "transaction_timestamp,transaction_status,ingestion_timestamp\n"
)


def _write(directory: Path, name: str, header: str, *rows: str) -> None:
    (directory / name).write_text(header + "".join(r + "\n" for r in rows), encoding="utf-8")


def test_reordered_header_loads_identically(spark, config, tmp_path):
    base = tmp_path / "base"
    reordered = tmp_path / "reordered"
    base.mkdir()
    reordered.mkdir()
    row = "TXN1,C1,10.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z"
    _write(base, "a.csv", HEADER, row)
    reordered_header = (
        "currency,transaction_id,customer_id,transaction_amount,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    _write(
        reordered,
        "a.csv",
        reordered_header,
        "zar,TXN1,C1,10.00,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )

    wh1, wh2 = tmp_path / "wh1", tmp_path / "wh2"
    run_pipeline(spark, config, str(base), str(wh1))
    run_pipeline(spark, config, str(reordered), str(wh2))

    c1 = spark.read.format("delta").load(f"{wh1}/transactions_clean").collect()[0]
    c2 = spark.read.format("delta").load(f"{wh2}/transactions_clean").collect()[0]
    assert c1.transaction_id == c2.transaction_id == "TXN1"
    assert str(c1.transaction_amount) == str(c2.transaction_amount) == "10.00"
    assert c1.currency == c2.currency == "ZAR"


def test_missing_required_fails_early_no_table_change(spark, config, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    bad = (
        "customer_id,transaction_amount,currency,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    _write(raw, "bad.csv", bad, "C1,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z")
    warehouse = tmp_path / "wh"
    with pytest.raises(RuntimeError, match="failed file"):
        run_pipeline(spark, config, str(raw), str(warehouse))
    assert not (warehouse / "transactions_clean").exists()
    manifest = spark.read.format("delta").load(f"{warehouse}/file_processing_manifest").collect()
    assert len(manifest) == 1
    assert manifest[0].status == "FAILED"
    assert "missing required" in (manifest[0].error_message or "")


def test_new_column_appended_alerted_and_excluded_from_hash(spark, config, tmp_path, capsys):
    raw = tmp_path / "raw"
    raw.mkdir()
    extended = HEADER.strip() + ",loyalty_tier\n"
    _write(
        raw,
        "new.csv",
        extended,
        "TXN1,C1,10.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z,gold",
    )
    warehouse = tmp_path / "wh"
    run_pipeline(spark, config, str(raw), str(warehouse))

    captured = capsys.readouterr().out
    assert any(
        '"kind": "schema_evolution"' in line and "loyalty_tier" in line
        for line in captured.splitlines()
        if line.startswith("{")
    )

    clean = spark.read.format("delta").load(f"{warehouse}/transactions_clean")
    assert "loyalty_tier" in clean.columns
    row = clean.collect()[0]
    assert row.loyalty_tier == "gold"

    # record_hash covers BUSINESS_COLUMNS only — replaying without the new column yields same hash.
    plain = tmp_path / "plain"
    plain.mkdir()
    _write(
        plain,
        "plain.csv",
        HEADER,
        "TXN1,C1,10.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )
    wh2 = tmp_path / "wh2"
    run_pipeline(spark, config, str(plain), str(wh2))
    h1 = spark.read.format("delta").load(f"{warehouse}/transactions_clean").collect()[0].record_hash
    h2 = spark.read.format("delta").load(f"{wh2}/transactions_clean").collect()[0].record_hash
    assert h1 == h2


def test_reject_rate_breach_fails_file_before_write(spark, config, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    # 3 of 4 rows invalid → 75% > 50% contract max
    _write(
        raw,
        "bad.csv",
        HEADER,
        "TXN1,C1,not-a-number,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
        "TXN2,C2,also-bad,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
        "TXN3,C3,nope,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
        "TXN4,C4,10.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
    )
    warehouse = tmp_path / "wh"
    with pytest.raises(RuntimeError, match="failed file"):
        run_pipeline(spark, config, str(raw), str(warehouse))
    # Nothing committed to clean for this file; FAILED is recorded in the manifest.
    assert not (warehouse / "transactions_clean").exists()
    manifest = spark.read.format("delta").load(f"{warehouse}/file_processing_manifest").collect()
    assert manifest[0].status == "FAILED"
    assert "reject rate" in (manifest[0].error_message or "").lower()
