"""CRITERIA: 2.1 / 2.2 / 2.7 — medallion orchestration (bronze → silver → gold)."""

from __future__ import annotations

import argparse
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from pipelines.transactions.bronze.ingest import ingest_file
from pipelines.transactions.domain.reader import TransactionReader
from pipelines.transactions.gold.publish import publish
from pipelines.transactions.silver.curate import curate
from shared.alerting.alerter import build_alerter
from shared.config import load_config
from shared.data_contract.loader import load_contract
from shared.logging import configure_logging, get_logger
from shared.monitoring.execution_logger import ExecutionLogger
from shared.monitoring.reconciliation import ReconciliationChecker
from shared.storage.manifest import FileManifest
from shared.storage.paths import resolve_layer_paths
from shared.utils.spark import create_spark

_log = get_logger(__name__)


def _process_one_file(
    path: Path,
    *,
    spark: SparkSession,
    config: dict,
    contract,
    reader: TransactionReader,
    recon: ReconciliationChecker,
    alerter,
    paths: dict[str, str],
    job_id: str,
    batch_id: str,
    start: datetime,
) -> tuple[int, int, int]:
    pipeline = config["pipeline"]
    bronze = ingest_file(
        path,
        spark=spark,
        reader=reader,
        contract=contract,
        alerter=alerter,
        pipeline=pipeline,
        job_id=job_id,
        batch_id=batch_id,
        processing_time=start,
        bronze_root=paths["bronze_root"],
    )
    winners, file_read, file_valid, file_rejected = curate(
        bronze,
        spark=spark,
        path=path,
        contract=contract,
        clean_path=paths["clean"],
        quarantine_path=paths["quarantine"],
        allowed_lateness_days=config["processing"]["allowed_lateness_days"],
        recon=recon,
        job_id=job_id,
    )
    try:
        publish(spark, winners, paths["gold"])
    finally:
        winners.unpersist()
    return file_read, file_valid, file_rejected


def run_pipeline(
    spark: SparkSession,
    config: dict,
    input_path: str,
    warehouse: str | None = None,
    reprocess: bool = False,
    only_file: str | None = None,
    trigger: str = "sweep",
) -> dict:
    """Run one execution. Safe to run any number of times over the same input (see docs/CRITERIA.md, 1.9).

    `warehouse=None` (production default) writes bronze NDJSON + silver/gold/ops Delta to MinIO.
    A local warehouse path is reserved for pytest / scenario overrides.
    """
    configure_logging()
    job_id = str(uuid.uuid4())
    batch_id = datetime.now(UTC).strftime("%Y%m%d")
    start = datetime.now(UTC)
    paths = resolve_layer_paths(warehouse)
    contract = load_contract(config["paths"]["contract"])
    max_attempts = int(config["processing"]["max_attempts"])
    alerter = build_alerter(config.get("alerting", {}).get("channel", "log"))

    reader = TransactionReader(spark)
    manifest = FileManifest(spark, paths["manifest"])
    logger = ExecutionLogger(spark, paths["execution"])
    recon = ReconciliationChecker(spark, paths["reconciliation"], alerter)

    if only_file:
        files = [Path(only_file)]
        if not files[0].is_file():
            raise FileNotFoundError(f"--file not found: {only_file}")
    else:
        files = reader.discover_files(input_path)

    processed = set() if reprocess else manifest.processed_checksums()
    failed_attempts = {} if reprocess else manifest.failed_attempts()
    eligible: list[tuple[Path, str, int]] = []
    seen_checksums: set[str] = set()
    for path in files:
        checksum = manifest.checksum(path)
        if checksum in processed or checksum in seen_checksums:
            continue
        seen_checksums.add(checksum)
        attempts_so_far = failed_attempts.get(checksum, 0)
        if attempts_so_far >= max_attempts:
            alerter.send(
                "critical",
                "max_attempts_exceeded",
                f"{path} exceeded max_attempts={max_attempts}",
                file=str(path),
                checksum=checksum,
                attempts=attempts_so_far,
                max_attempts=max_attempts,
                job_id=job_id,
            )
            continue
        eligible.append((path, checksum, attempts_so_far))

    pipeline_name = config["pipeline"]["name"]
    _log.info(
        "pipeline started job_id=%s trigger=%s eligible=%s",
        job_id,
        trigger,
        len(eligible),
        extra={
            "event": "pipeline.started",
            "job_id": job_id,
            "pipeline": pipeline_name,
            "trigger": trigger,
        },
    )

    records_read = records_valid = records_rejected = files_processed = 0
    failures: list[str] = []

    for path, checksum, attempts_so_far in eligible:
        try:
            file_read, file_valid, file_rejected = _process_one_file(
                path,
                spark=spark,
                config=config,
                contract=contract,
                reader=reader,
                recon=recon,
                alerter=alerter,
                paths=paths,
                job_id=job_id,
                batch_id=batch_id,
                start=start,
            )
            manifest.record(
                str(path.resolve()),
                checksum,
                job_id,
                "SUCCESS",
                records_read=file_read,
                attempts=attempts_so_far + 1,
                trigger=trigger,
            )
            records_read += file_read
            records_valid += file_valid
            records_rejected += file_rejected
            files_processed += 1
        except Exception as exc:
            attempts = attempts_so_far + 1
            manifest.record(
                str(path.resolve()),
                checksum,
                job_id,
                "FAILED",
                records_read=0,
                attempts=attempts,
                trigger=trigger,
                error_message=str(exc)[:4000],
            )
            alerter.send(
                "critical",
                "file_failed",
                str(exc)[:500],
                file=str(path),
                attempts=attempts,
                job_id=job_id,
                trigger=trigger,
            )
            _log.error(
                "pipeline file failed path=%s attempts=%s error=%s",
                path,
                attempts,
                str(exc)[:200],
                extra={
                    "event": "pipeline.file_failed",
                    "job_id": job_id,
                    "pipeline": pipeline_name,
                    "trigger": trigger,
                    "file": str(path),
                },
            )
            failures.append(str(path))

    status = "SUCCESS" if not failures else "FAILED"
    logger.log(
        job_id,
        batch_id,
        status,
        start,
        records_read,
        records_valid,
        records_rejected,
        files_processed,
        None if not failures else f"failed files: {', '.join(failures)}"[:4000],
    )

    summary = {
        "job_id": job_id,
        "files": files_processed,
        "read": records_read,
        "valid": records_valid,
        "rejected": records_rejected,
        "failed_files": failures,
        "status": status,
    }
    if failures:
        raise RuntimeError(
            f"pipeline finished with {len(failures)} failed file(s): {', '.join(failures)}"
        )
    return summary


def main():
    configure_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/pipeline.yaml")
    parser.add_argument("--input", default="data/raw")
    parser.add_argument(
        "--warehouse",
        default=None,
        help="Local warehouse override for tests/scenarios. Default: MinIO s3a:// bronze/silver/gold.",
    )
    parser.add_argument(
        "--reprocess",
        action="store_true",
        help="Re-read files even if their checksum is already in the manifest",
    )
    parser.add_argument(
        "--file",
        dest="only_file",
        default=None,
        help="Process one named file (event-style trigger). CRITERIA: 2.1/2.2",
    )
    parser.add_argument(
        "--trigger",
        default="sweep",
        choices=["sweep", "event"],
        help="Label recorded in the manifest for this run",
    )
    args = parser.parse_args()

    if args.only_file and args.trigger == "sweep":
        args.trigger = "event"

    config = load_config(args.config)
    spark = create_spark()
    try:
        summary = run_pipeline(
            spark,
            config,
            args.input,
            args.warehouse,
            reprocess=args.reprocess,
            only_file=args.only_file,
            trigger=args.trigger,
        )
        msg = (
            f"SUCCESS job_id={summary['job_id']} files={summary['files']} "
            f"read={summary['read']} valid={summary['valid']} rejected={summary['rejected']}"
        )
        _log.info(
            msg,
            extra={
                "event": "pipeline.completed",
                "job_id": summary["job_id"],
                "pipeline": config["pipeline"]["name"],
                "trigger": args.trigger,
                "files": summary["files"],
                "read": summary["read"],
                "valid": summary["valid"],
                "rejected": summary["rejected"],
            },
        )
    except RuntimeError as exc:
        _log.error("FAILED %s", exc, extra={"event": "pipeline.file_failed"})
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
