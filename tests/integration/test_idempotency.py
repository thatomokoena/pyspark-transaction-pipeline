"""End-to-end proof of the "pipeline accidentally executed twice" guarantee (docs/CRITERIA.md, 1.9).

Also exercises CRITERIA 1.7 (Delta target writes via MERGE) on every run in this module.

Each test runs the real `run_pipeline` against a private warehouse in a temp dir and compares full
snapshots of the Delta tables (business values AND created_at/updated_at), not just row counts.
"""

import shutil

from pipelines.transactions.main import run_pipeline

HEADER = (
    "transaction_id,customer_id,transaction_amount,currency,"
    "transaction_timestamp,transaction_status,ingestion_timestamp\n"
)


def _run(spark, config, input_dir, warehouse, reprocess=False):
    return run_pipeline(spark, config, str(input_dir), str(warehouse), reprocess)


def _clean(spark, warehouse):
    rows = spark.read.format("delta").load(f"{warehouse}/transactions_clean").collect()
    return {r.transaction_id: r for r in rows}


def _snapshot(spark, warehouse):
    """Everything a consumer could observe, including lifecycle timestamps."""
    clean = sorted(
        tuple(r)
        for r in spark.read.format("delta")
        .load(f"{warehouse}/transactions_clean")
        .drop("job_id", "processing_time", "batch_id")
        .sort("transaction_id")
        .collect()
    )
    quarantine = sorted(
        r.quarantine_id
        for r in spark.read.format("delta").load(f"{warehouse}/transactions_quarantine").collect()
    )
    return clean, quarantine


def _write_csv(directory, name, *rows):
    (directory / name).write_text(HEADER + "".join(r + "\n" for r in rows), encoding="utf-8")


def test_first_run_produces_expected_clean_and_quarantine(spark, config, sample_input, tmp_path):
    warehouse = tmp_path / "wh"
    summary = _run(spark, config, sample_input, warehouse)

    clean = _clean(spark, warehouse)
    assert summary["files"] == 3
    # 1.3: one row per transaction_id
    assert sorted(clean) == [
        "TXN001",
        "TXN002",
        "TXN003",
        "TXN007",
        "TXN008",
        "TXN010",
        "TXN011",
        "TXN012",
        "TXN013",
        "TXN014",
    ]
    # 1.3/1.8: the corrected TXN002 (ingested later, in the next day's file) supersedes the original
    assert str(clean["TXN002"].transaction_amount) == "99.99"
    # 1.3: of the two TXN013 rows in one file, the later ingestion_timestamp wins
    assert clean["TXN013"].ingestion_timestamp.strftime("%H:%M") == "09:02"
    # 1.5: normalised casing; 1.8: TXN011 arrived 4 days after its event
    assert clean["TXN001"].currency == "ZAR"
    assert clean["TXN011"].is_late_arrival is True
    assert clean["TXN001"].is_late_arrival is False

    quarantine = spark.read.format("delta").load(f"{warehouse}/transactions_quarantine")
    reasons = {r.transaction_id: r.rejection_reason for r in quarantine.collect()}
    assert quarantine.count() == 6
    assert reasons["TXN004"] == "INVALID_AMOUNT"
    assert reasons["TXN005"] == "MISSING_CUSTOMER_ID"
    assert reasons["TXN006"] == "INVALID_TRANSACTION_TIMESTAMP"
    assert reasons["TXN009"] == "NON_POSITIVE_AMOUNT"
    assert reasons["TXN013"] == "DUPLICATE_BUSINESS_KEY"
    assert "MISSING_TRANSACTION_ID" in reasons[None]


def test_relative_local_warehouse_override_resolves(
    spark, config, sample_input, tmp_path, monkeypatch
):
    # Scenario / pytest local overrides may pass a relative warehouse path; it must resolve.
    monkeypatch.chdir(tmp_path)
    summary = run_pipeline(spark, config, str(sample_input.relative_to(tmp_path)), "data/warehouse")
    assert summary["files"] == 3
    assert (tmp_path / "data" / "warehouse" / "transactions_clean").exists()
    assert list((tmp_path / "data" / "warehouse" / "bronze").rglob("*.ndjson"))


def test_running_twice_changes_nothing(spark, config, sample_input, tmp_path):
    warehouse = tmp_path / "wh"
    _run(spark, config, sample_input, warehouse)
    before = _snapshot(spark, warehouse)

    second = _run(spark, config, sample_input, warehouse)

    assert second["files"] == 0  # manifest skipped every file
    assert _snapshot(spark, warehouse) == before


def test_forced_replay_changes_nothing(spark, config, sample_input, tmp_path):
    """--reprocess bypasses the manifest, so this exercises the MERGE guarantee on its own."""
    warehouse = tmp_path / "wh"
    _run(spark, config, sample_input, warehouse)
    before = _snapshot(spark, warehouse)

    replay = _run(spark, config, sample_input, warehouse, reprocess=True)

    assert replay["files"] == 3
    assert (
        _snapshot(spark, warehouse) == before
    )  # same rows, same hashes, same created_at/updated_at


def test_crash_after_data_write_before_manifest_is_safe(spark, config, sample_input, tmp_path):
    warehouse = tmp_path / "wh"
    _run(spark, config, sample_input, warehouse)
    before = _snapshot(spark, warehouse)

    # Simulate dying after the Delta writes but before the manifest was updated.
    shutil.rmtree(warehouse / "file_processing_manifest")
    retry = _run(spark, config, sample_input, warehouse)

    assert retry["files"] == 3
    assert _snapshot(spark, warehouse) == before


def test_result_does_not_depend_on_file_arrival_order(spark, config, sample_input, tmp_path):
    in_order, reverse = tmp_path / "wh_a", tmp_path / "wh_b"
    _run(spark, config, sample_input, in_order)

    # Deliver the same files one per run, newest first.
    staging = tmp_path / "staging"
    staging.mkdir()
    for source in sorted(sample_input.glob("*.csv"), reverse=True):
        shutil.copy(source, staging / source.name)
        _run(spark, config, staging, reverse)

    def business(warehouse):
        return {
            k: (str(v.transaction_amount), v.record_hash, v.ingestion_timestamp)
            for k, v in _clean(spark, warehouse).items()
        }

    assert business(in_order) == business(reverse)


def test_late_stale_version_does_not_overwrite_but_late_newer_version_does(
    spark, config, sample_input, tmp_path
):
    warehouse = tmp_path / "wh"
    _run(spark, config, sample_input, warehouse)
    original = _clean(spark, warehouse)["TXN001"]

    # Delivered late, but its ingestion_timestamp is OLDER than what we already hold.
    _write_csv(
        sample_input,
        "transactions_late_stale.csv",
        "TXN001,C001,1.00,zar,2026-11-28T08:10:00Z,settled,2026-11-28T08:00:00Z",
    )
    _run(spark, config, sample_input, warehouse)
    assert _clean(spark, warehouse)["TXN001"].record_hash == original.record_hash

    # Delivered late, with a NEWER ingestion_timestamp: a genuine correction.
    _write_csv(
        sample_input,
        "transactions_late_newer.csv",
        "TXN001,C001,126.00,zar,2026-11-28T08:10:00Z,settled,2026-12-01T08:00:00Z",
    )
    _run(spark, config, sample_input, warehouse)
    updated = _clean(spark, warehouse)["TXN001"]
    assert str(updated.transaction_amount) == "126.00"
    assert updated.created_at == original.created_at
    assert updated.updated_at > original.updated_at


def test_late_arriving_new_key_with_old_event_is_inserted(spark, config, sample_input, tmp_path):
    warehouse = tmp_path / "wh"
    _run(spark, config, sample_input, warehouse)

    _write_csv(
        sample_input,
        "transactions_very_late.csv",
        "TXN099,C099,5.00,zar,2026-01-01T00:00:00Z,settled,2026-12-01T09:00:00Z",
    )
    _run(spark, config, sample_input, warehouse)

    row = _clean(spark, warehouse)["TXN099"]
    assert row.is_late_arrival is True


def test_row_with_extra_columns_is_quarantined(spark, config, tmp_path):
    # Keep reject rate under the contract max (0.5): 1 malformed + 2 valid = 33%.
    raw = tmp_path / "raw"
    raw.mkdir()
    _write_csv(
        raw,
        "transactions_wide.csv",
        "TXN199,C199,5.00,zar,2026-11-30T00:00:00Z,settled,2026-11-30T00:01:00Z",
        "TXN200,C200,5.00,zar,2026-11-30T00:00:00Z,settled,2026-11-30T00:01:00Z,unexpected",
        "TXN201,C201,5.00,zar,2026-11-30T00:00:00Z,settled,2026-11-30T00:01:00Z",
    )
    warehouse = tmp_path / "wh"
    _run(spark, config, raw, warehouse)

    assert sorted(_clean(spark, warehouse)) == ["TXN199", "TXN201"]
    quarantine = spark.read.format("delta").load(f"{warehouse}/transactions_quarantine").collect()
    assert [r.rejection_reason for r in quarantine] == ["MALFORMED_RECORD"]


def test_malformed_csv_row_is_quarantined_not_dropped(spark, config, tmp_path):
    # Keep reject rate under the contract max (0.5): 1 malformed + 2 valid = 33%.
    raw = tmp_path / "raw"
    raw.mkdir()
    _write_csv(
        raw,
        "transactions_bad.csv",
        "TXN100,C100,5.00,zar,2026-11-30T00:00:00Z,settled,2026-11-30T00:01:00Z",
        "TXN101,only,three",  # wrong column count
        "TXN102,C102,5.00,zar,2026-11-30T00:00:00Z,settled,2026-11-30T00:01:00Z",
    )
    warehouse = tmp_path / "wh"
    _run(spark, config, raw, warehouse)

    assert sorted(_clean(spark, warehouse)) == ["TXN100", "TXN102"]
    quarantine = spark.read.format("delta").load(f"{warehouse}/transactions_quarantine").collect()
    assert len(quarantine) == 1
    # Missing trailing fields are flagged too; MALFORMED_RECORD is the root cause.
    assert quarantine[0].rejection_reason.split("|")[0] == "MALFORMED_RECORD"
    assert quarantine[0].transaction_id == "TXN101"  # leading tokens that did parse are kept
    assert quarantine[0]._corrupt_record == "TXN101,only,three"
