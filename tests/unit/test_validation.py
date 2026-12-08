import pytest
from pyspark.sql import functions as F

from pipelines.transactions.domain.rules import build_validator
from pipelines.transactions.domain.schema import SOURCE_SCHEMA


def _validate(spark, **overrides):
    row = {
        "transaction_id": "T1",
        "customer_id": "C1",
        "transaction_amount": "10.00",
        "currency": "ZAR",
        "transaction_timestamp": "2026-01-01T10:00:00Z",
        "transaction_status": "SETTLED",
        "ingestion_timestamp": "2026-01-01T10:01:00Z",
        "_corrupt_record": None,
    }
    row.update(overrides)
    df = spark.createDataFrame([tuple(row[f.name] for f in SOURCE_SCHEMA.fields)], SOURCE_SCHEMA)
    return build_validator().validate(df)


def test_valid_row_is_typed(spark):
    valid, invalid = _validate(spark)
    assert invalid.count() == 0
    row = valid.first()
    assert str(row.transaction_amount) == "10.00"
    assert row.transaction_timestamp.year == 2026
    assert "_corrupt_record" not in valid.columns


@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({"transaction_amount": "abc"}, "INVALID_AMOUNT"),
        ({"transaction_amount": "-5.00"}, "NON_POSITIVE_AMOUNT"),
        ({"transaction_id": ""}, "MISSING_TRANSACTION_ID"),
        ({"transaction_id": None}, "MISSING_TRANSACTION_ID"),
        ({"customer_id": ""}, "MISSING_CUSTOMER_ID"),
        ({"currency": "ZARR"}, "INVALID_CURRENCY"),
        ({"transaction_timestamp": "not-a-timestamp"}, "INVALID_TRANSACTION_TIMESTAMP"),
        (
            {"transaction_timestamp": "2026-01-01T10:00:00"},
            "INVALID_TRANSACTION_TIMESTAMP",
        ),  # no offset
        (
            {"transaction_timestamp": "2026-01-01 10:00:00Z"},
            "INVALID_TRANSACTION_TIMESTAMP",
        ),  # not ISO 8601
        ({"ingestion_timestamp": "garbage"}, "INVALID_INGESTION_TIMESTAMP"),
        ({"_corrupt_record": "1,2,3"}, "MALFORMED_RECORD"),
    ],
)
def test_invalid_row_is_quarantined_with_reason(spark, overrides, reason):
    valid, invalid = _validate(spark, **overrides)
    assert valid.count() == 0
    assert reason in invalid.first().rejection_reason.split("|")


def test_amount_with_extra_precision_is_rounded_not_rejected(spark):
    # Documented assumption (docs/CRITERIA.md, 1.4): scale is 2 and extra digits are rounded.
    valid, invalid = _validate(spark, transaction_amount="1.005")
    assert invalid.count() == 0
    assert str(valid.first().transaction_amount) == "1.01"


def test_currency_is_only_length_checked_and_status_is_free_text(spark):
    # Documented assumption (1.4): no ISO 4217 lookup, no status allow-list.
    valid, invalid = _validate(spark, currency="xxx", transaction_status="whatever")
    assert invalid.count() == 0


def test_invalid_hash_ignores_audit_columns(spark):
    # Same raw row, different audit values => same record_hash (required for idempotent quarantine).
    _, first = _validate(spark, transaction_amount="abc")
    _, second = _validate(spark, transaction_amount="abc")
    assert first.first().record_hash == second.first().record_hash


def test_utc_standardisation_of_offsets(spark):
    valid, _ = _validate(spark, transaction_timestamp="2026-01-01T12:00:00+02:00")
    # Rendered in the UTC session time zone, independent of the Python process time zone.
    rendered = valid.select(F.col("transaction_timestamp").cast("string")).first()[0]
    assert rendered == "2026-01-01 10:00:00"
