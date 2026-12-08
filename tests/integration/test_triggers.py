"""CRITERIA: 2.1 / 2.2 / 2.7 — sweep vs event triggers and per-file failure isolation."""

from pathlib import Path

import pytest

from pipelines.transactions.main import run_pipeline

HEADER = (
    "transaction_id,customer_id,transaction_amount,currency,"
    "transaction_timestamp,transaction_status,ingestion_timestamp\n"
)


def _write(directory: Path, name: str, *rows: str, header: str = HEADER) -> None:
    (directory / name).write_text(header + "".join(r + "\n" for r in rows), encoding="utf-8")


def _snapshot(spark, warehouse):
    """Business-visible state only (lifecycle timestamps differ across independent warehouses)."""
    clean_path = f"{warehouse}/transactions_clean"
    quar_path = f"{warehouse}/transactions_quarantine"
    cols = [
        "transaction_id",
        "customer_id",
        "transaction_amount",
        "currency",
        "transaction_status",
        "record_hash",
        "is_late_arrival",
    ]
    clean = sorted(
        tuple(getattr(r, c) for c in cols)
        for r in spark.read.format("delta").load(clean_path).select(*cols).collect()
    )
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, quar_path):
        quarantine = sorted(
            r.quarantine_id for r in spark.read.format("delta").load(quar_path).collect()
        )
    else:
        quarantine = []
    return clean, quarantine


def _good_row(txn: str, customer: str) -> str:
    return f"{txn},{customer},10.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z"


def test_event_then_sweep_identical_to_sweep_then_event(spark, config, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    _write(raw, "a.csv", _good_row("TXN1", "C1"))
    _write(raw, "b.csv", _good_row("TXN2", "C2"))

    wh_es = tmp_path / "wh_es"
    run_pipeline(spark, config, str(raw), str(wh_es), only_file=str(raw / "a.csv"), trigger="event")
    run_pipeline(spark, config, str(raw), str(wh_es), trigger="sweep")
    snap_es = _snapshot(spark, wh_es)

    wh_se = tmp_path / "wh_se"
    run_pipeline(spark, config, str(raw), str(wh_se), trigger="sweep")
    # event on already-SUCCESS file is a no-op
    run_pipeline(spark, config, str(raw), str(wh_se), only_file=str(raw / "a.csv"), trigger="event")
    snap_se = _snapshot(spark, wh_se)

    assert snap_es == snap_se

    # Running each twice changes nothing.
    run_pipeline(spark, config, str(raw), str(wh_es), trigger="sweep")
    run_pipeline(spark, config, str(raw), str(wh_es), only_file=str(raw / "b.csv"), trigger="event")
    assert _snapshot(spark, wh_es) == snap_es


def test_poison_file_isolated_others_succeed_nonzero_exit(spark, config, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    _write(raw, "good.csv", _good_row("TXN1", "C1"))
    bad_header = (
        "customer_id,transaction_amount,currency,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    _write(
        raw,
        "poison.csv",
        "C9,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
        header=bad_header,
    )
    _write(raw, "also_good.csv", _good_row("TXN2", "C2"))

    warehouse = tmp_path / "wh"
    with pytest.raises(RuntimeError, match="failed file"):
        run_pipeline(spark, config, str(raw), str(warehouse), trigger="sweep")

    clean = spark.read.format("delta").load(f"{warehouse}/transactions_clean")
    assert sorted(r.transaction_id for r in clean.collect()) == ["TXN1", "TXN2"]

    manifest = {
        Path(r.file_path).name: r
        for r in spark.read.format("delta").load(f"{warehouse}/file_processing_manifest").collect()
    }
    assert manifest["good.csv"].status == "SUCCESS"
    assert manifest["also_good.csv"].status == "SUCCESS"
    assert manifest["poison.csv"].status == "FAILED"
    assert manifest["poison.csv"].attempts == 1


def test_max_attempts_skips_and_alerts(spark, config, tmp_path, capsys):
    raw = tmp_path / "raw"
    raw.mkdir()
    bad_header = (
        "customer_id,transaction_amount,currency,"
        "transaction_timestamp,transaction_status,ingestion_timestamp\n"
    )
    _write(
        raw,
        "poison.csv",
        "C9,1.00,zar,2026-11-30T08:00:00Z,settled,2026-11-30T08:01:00Z",
        header=bad_header,
    )
    warehouse = tmp_path / "wh"
    max_attempts = config["processing"]["max_attempts"]

    for _ in range(max_attempts):
        with pytest.raises(RuntimeError):
            run_pipeline(spark, config, str(raw), str(warehouse))

    capsys.readouterr()
    # Next run: skipped (no eligible files that still raise), so SUCCESS with files=0
    summary = run_pipeline(spark, config, str(raw), str(warehouse))
    assert summary["files"] == 0
    out = capsys.readouterr().out
    assert "max_attempts_exceeded" in out

    manifest = spark.read.format("delta").load(f"{warehouse}/file_processing_manifest").collect()
    assert manifest[0].attempts == max_attempts
    assert manifest[0].status == "FAILED"
