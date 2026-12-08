"""Silver: validate → domain transform → late → dedupe → MERGE clean + quarantine."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.transactions.domain.rules import build_validator
from pipelines.transactions.domain.schema import BUSINESS_COLUMNS, BUSINESS_KEY, NEWER_VERSION
from pipelines.transactions.domain.transform import transform_valid
from shared.data_contract.loader import DataContract
from shared.ingestion.schema_check import enforce_reject_rate
from shared.logging import get_logger
from shared.monitoring.reconciliation import ReconciliationChecker
from shared.storage.delta_writer import DeltaWriter
from shared.transformations.deduplication import Deduplicator
from shared.transformations.late_arrivals import LateArrivalAnnotator

_log = get_logger(__name__)


def _attach_quarantine_id(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "quarantine_id",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce("file_name", F.lit("")),
                F.coalesce(BUSINESS_KEY, F.lit("")),
                F.coalesce("rejection_reason", F.lit("")),
                F.coalesce("record_hash", F.lit("")),
            ),
            256,
        ),
    )


def curate(
    bronze: DataFrame,
    *,
    spark: SparkSession,
    path: Path,
    contract: DataContract,
    clean_path: str,
    quarantine_path: str,
    allowed_lateness_days: int,
    recon: ReconciliationChecker,
    job_id: str,
) -> tuple[DataFrame, int, int, int]:
    """Curate bronze rows into silver tables. Returns (winners, read, valid, rejected)."""
    bronze = bronze.cache()
    file_read = bronze.count()

    valid, invalid = build_validator().validate(bronze)
    valid = transform_valid(valid)
    valid = LateArrivalAnnotator(
        event_ts_col="transaction_timestamp",
        ingestion_ts_col="ingestion_timestamp",
        allowed_lateness_days=allowed_lateness_days,
    ).annotate(valid)
    winners, duplicates = Deduplicator(
        key_columns=[BUSINESS_KEY],
        order_by=[
            ("ingestion_timestamp", "desc"),
            ("record_hash", "desc"),
            ("file_name", "asc"),
        ],
        stringify_columns=BUSINESS_COLUMNS,
    ).deduplicate(valid)
    rejected = invalid.unionByName(duplicates, allowMissingColumns=True)

    winners.cache()
    rejected.cache()
    invalid.cache()
    duplicates.cache()
    file_valid = winners.count()
    file_invalid = invalid.count()
    file_dupes = duplicates.count()
    file_rejected = file_invalid + file_dupes

    enforce_reject_rate(str(path), file_read, file_rejected, contract.max_reject_rate)

    writer = DeltaWriter(spark)
    merge_metrics = writer.merge(
        clean_path,
        winners,
        merge_keys=[BUSINESS_KEY],
        newer_condition=NEWER_VERSION,
    )
    writer.merge_insert_only(
        quarantine_path,
        _attach_quarantine_id(rejected),
        id_column="quarantine_id",
    )

    unchanged = file_valid - merge_metrics["inserted"] - merge_metrics["updated"]
    recon.check_and_log(
        job_id=job_id,
        file_path=str(path.resolve()),
        records_read=file_read,
        winners=file_valid,
        invalid=file_invalid,
        duplicate_losers=file_dupes,
        inserted=merge_metrics["inserted"],
        updated=merge_metrics["updated"],
        unchanged=unchanged,
    )

    bronze.unpersist()
    rejected.unpersist()
    invalid.unpersist()
    duplicates.unpersist()
    _log.info(
        "silver curated file=%s read=%s valid=%s rejected=%s",
        path.name,
        file_read,
        file_valid,
        file_rejected,
        extra={
            "event": "silver.curated",
            "job_id": job_id,
            "file": str(path),
            "read": file_read,
            "valid": file_valid,
            "rejected": file_rejected,
        },
    )
    # winners left cached for gold; caller unpersists
    return winners, file_read, file_valid, file_rejected
