from datetime import UTC, datetime

from shared.audit.audit_columns import AuditColumns


def test_audit_columns(spark):
    df = spark.createDataFrame([("T1",)], ["transaction_id"])
    audit = AuditColumns(
        "job-1", "batch-1", "pipe", "1.0", "source", datetime(2026, 1, 1, tzinfo=UTC)
    )
    row = audit.add_columns(df).first()
    assert row.job_id == "job-1"
    assert row.batch_id == "batch-1"
    assert row.file_path is not None
    assert row.processing_time is not None
