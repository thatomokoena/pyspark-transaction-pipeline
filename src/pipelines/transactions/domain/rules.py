"""Transaction-domain validation rules wired into shared.RuleValidator."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipelines.transactions.domain.schema import BUSINESS_COLUMNS, CORRUPT_RECORD_COLUMN
from shared.transformations.timestamps import standardise_timestamp
from shared.transformations.validation import RuleValidator

_STAGING_TEMPS = ("_amount", "_event_ts", "_ingestion_ts")


def _stage(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_amount", F.expr("try_cast(transaction_amount as DECIMAL(18,2))"))
        .withColumn("_event_ts", standardise_timestamp("transaction_timestamp"))
        .withColumn("_ingestion_ts", standardise_timestamp("ingestion_timestamp"))
    )


def build_validator() -> RuleValidator:
    checks = [
        ("MALFORMED_RECORD", F.col(CORRUPT_RECORD_COLUMN).isNotNull()),
        (
            "MISSING_TRANSACTION_ID",
            F.col("transaction_id").isNull() | (F.trim("transaction_id") == ""),
        ),
        ("MISSING_CUSTOMER_ID", F.col("customer_id").isNull() | (F.trim("customer_id") == "")),
        ("INVALID_AMOUNT", F.col("_amount").isNull()),
        ("NON_POSITIVE_AMOUNT", F.col("_amount") <= 0),
        ("INVALID_CURRENCY", F.col("currency").isNull() | (F.length(F.trim("currency")) != 3)),
        ("INVALID_TRANSACTION_TIMESTAMP", F.col("_event_ts").isNull()),
        ("INVALID_INGESTION_TIMESTAMP", F.col("_ingestion_ts").isNull()),
    ]
    return RuleValidator(
        stage=_stage,
        checks=checks,
        hash_columns=BUSINESS_COLUMNS + [CORRUPT_RECORD_COLUMN],
        promote={
            "transaction_amount": "_amount",
            "transaction_timestamp": "_event_ts",
            "ingestion_timestamp": "_ingestion_ts",
        },
        drop_on_valid=[CORRUPT_RECORD_COLUMN],
        staging_temps=_STAGING_TEMPS,
    )
