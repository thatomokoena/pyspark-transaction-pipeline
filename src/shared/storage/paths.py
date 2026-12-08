"""Medallion path helpers: MinIO `dataset=` layout or local warehouse override for tests."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

DATASET = "transaction"

# Production roots (Spark S3A → MinIO buckets created by compose).
BRONZE_DATASET_ROOT = f"s3a://bronze/dataset={DATASET}"
SILVER_CLEAN = f"s3a://silver/dataset={DATASET}"
SILVER_QUARANTINE = f"s3a://silver/dataset={DATASET}_quarantine"
GOLD_DATASET = f"s3a://gold/dataset={DATASET}"
OPS_MANIFEST = "s3a://silver/dataset=file_processing_manifest"
OPS_EXECUTION = "s3a://silver/dataset=pipeline_execution_log"
OPS_RECONCILIATION = "s3a://silver/dataset=reconciliation_log"


def is_local_warehouse(warehouse: str | None) -> bool:
    if warehouse is None or warehouse == "":
        return False
    return not str(warehouse).startswith("s3a://")


def resolve_layer_paths(warehouse: str | None = None) -> dict[str, str]:
    """Return clean/quarantine/gold/ops/bronze_root paths.

    Local `warehouse` (pytest tmp_path / scenario dirs) keeps the historical
    `{root}/transactions_*` layout so unit tests stay offline-friendly.
    """
    if is_local_warehouse(warehouse):
        assert warehouse is not None
        root = str(Path(warehouse).resolve())
        return {
            "clean": f"{root}/transactions_clean",
            "quarantine": f"{root}/transactions_quarantine",
            "gold": f"{root}/transactions_gold",
            "manifest": f"{root}/file_processing_manifest",
            "execution": f"{root}/pipeline_execution_log",
            "reconciliation": f"{root}/reconciliation_log",
            "bronze_root": f"{root}/bronze/dataset={DATASET}",
        }
    return {
        "clean": SILVER_CLEAN,
        "quarantine": SILVER_QUARANTINE,
        "gold": GOLD_DATASET,
        "manifest": OPS_MANIFEST,
        "execution": OPS_EXECUTION,
        "reconciliation": OPS_RECONCILIATION,
        "bronze_root": BRONZE_DATASET_ROOT,
    }


def bronze_object_uri(bronze_root: str, processing_day: date | datetime, source_stem: str) -> str:
    """One NDJSON object: `{bronze_root}/year=YYYY/month=MM/day=DD/{stem}.ndjson`."""
    if isinstance(processing_day, datetime):
        processing_day = processing_day.date()
    year = f"{processing_day.year:04d}"
    month = f"{processing_day.month:02d}"
    day = f"{processing_day.day:02d}"
    stem = source_stem.replace("/", "_")
    return f"{bronze_root}/year={year}/month={month}/day={day}/{stem}.ndjson"
