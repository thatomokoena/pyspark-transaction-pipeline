"""Bronze: schema_check + read + audit columns + NDJSON land to MinIO/local."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from pipelines.transactions.domain.reader import TransactionReader
from shared.audit.audit_columns import AuditColumns
from shared.data_contract.loader import DataContract
from shared.ingestion.schema_check import check_header
from shared.logging import get_logger
from shared.storage.ndjson_writer import write_ndjson
from shared.storage.paths import bronze_object_uri

_log = get_logger(__name__)


def ingest_file(
    path: Path,
    *,
    spark: SparkSession,
    reader: TransactionReader,
    contract: DataContract,
    alerter,
    pipeline: dict,
    job_id: str,
    batch_id: str,
    processing_time: datetime,
    bronze_root: str,
) -> DataFrame:
    decision = check_header(path, contract)
    if not decision.ok:
        alerter.send(
            "critical", "schema_check_failed", decision.reason, file=str(path), job_id=job_id
        )
        raise ValueError(f"schema check failed for {path}: {decision.reason}")

    for alert in decision.alerts:
        alerter.send("warning", "schema_evolution", alert, file=str(path), job_id=job_id)

    drop: tuple[str, ...] = ()
    if contract.evolution.on_new_column == "ignore":
        drop = tuple(decision.new_columns)

    raw = reader.read_file(
        path,
        schema=decision.read_schema,
        missing_optional=decision.missing_optional,
        drop_columns=drop,
    )
    bronze = AuditColumns(
        job_id=job_id,
        batch_id=batch_id,
        pipeline_name=pipeline["name"],
        pipeline_version=pipeline["version"],
        source_system=pipeline["source_system"],
        processing_time=processing_time,
    ).add_columns(raw)

    uri = bronze_object_uri(bronze_root, processing_time, path.stem)
    write_ndjson(spark, bronze, uri)
    _log.info(
        "bronze ingested file=%s uri=%s",
        path.name,
        uri,
        extra={"event": "bronze.ingested", "job_id": job_id, "file": str(path), "uri": uri},
    )
    return bronze
