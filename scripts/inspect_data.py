"""Print bronze NDJSON keys and Delta tables (MinIO by default)."""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable

from shared.storage.paths import resolve_layer_paths
from shared.utils.spark import create_spark

TABLES = {
    "transactions_clean": (
        "clean",
        [
            "transaction_id",
            "customer_id",
            "transaction_amount",
            "currency",
            "transaction_timestamp",
            "ingestion_timestamp",
            "is_late_arrival",
            "file_name",
            "created_at",
            "updated_at",
        ],
    ),
    "transactions_quarantine": (
        "quarantine",
        [
            "transaction_id",
            "rejection_reason",
            "record_status",
            "file_name",
            "transaction_amount",
            "transaction_timestamp",
        ],
    ),
    "file_processing_manifest": (
        "manifest",
        [
            "file_path",
            "file_checksum",
            "status",
            "attempts",
            "trigger",
            "records_read",
            "recorded_at",
        ],
    ),
    "pipeline_execution_log": (
        "execution",
        [
            "job_id",
            "status",
            "files_processed",
            "records_read",
            "records_valid",
            "records_rejected",
            "start_time",
            "end_time",
        ],
    ),
    "reconciliation_log": (
        "reconciliation",
        [
            "job_id",
            "file_path",
            "records_read",
            "winners",
            "invalid",
            "duplicate_losers",
            "inserted",
            "updated",
            "unchanged",
            "status",
        ],
    ),
    "transactions_gold": (
        "gold",
        [
            "transaction_id",
            "customer_id",
            "transaction_amount",
            "currency",
            "transaction_timestamp",
            "ingestion_timestamp",
            "created_at",
            "updated_at",
        ],
    ),
}


def _list_ndjson(spark, bronze_root: str) -> list[str]:
    conf = spark._jsc.hadoopConfiguration()
    root = spark._jvm.org.apache.hadoop.fs.Path(bronze_root)
    fs = root.getFileSystem(conf)
    if not fs.exists(root):
        return []
    it = fs.listFiles(root, True)
    out: list[str] = []
    while it.hasNext():
        status = it.next()
        path = status.getPath().toString()
        if path.endswith(".ndjson"):
            out.append(path)
    return out


parser = argparse.ArgumentParser()
parser.add_argument(
    "--warehouse",
    default=None,
    help="Local warehouse override. Default: MinIO s3a:// layer paths.",
)
args = parser.parse_args()
paths = resolve_layer_paths(args.warehouse)

spark = create_spark("inspect")
spark.sparkContext.setLogLevel("ERROR")
try:
    print("\n=== bronze NDJSON ===")
    ndjson = _list_ndjson(spark, paths["bronze_root"])
    if not ndjson:
        print("Not created yet")
    else:
        for uri in sorted(ndjson):
            print(uri)

    for table, (key, columns) in TABLES.items():
        uri = paths[key]
        print(f"\n=== {table} ===")
        print(f"uri: {uri}")
        if not DeltaTable.isDeltaTable(spark, uri):
            print("Not created yet")
            continue
        df = spark.read.format("delta").load(uri)
        print(f"rows: {df.count()}")
        present = [c for c in columns if c in df.columns]
        df.select(*present).orderBy(present[0]).show(50, truncate=False)
finally:
    spark.stop()
