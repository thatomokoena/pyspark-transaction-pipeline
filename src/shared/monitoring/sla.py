"""CRITERIA: 2.8 SLA monitoring — ON_TIME / AT_RISK / BREACHED with injectable clock."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from shared.alerting.alerter import Alerter, LogAlerter
from shared.config import load_config
from shared.data_contract.loader import DataContract, load_contract
from shared.logging import configure_logging, get_logger
from shared.storage.paths import resolve_layer_paths
from shared.utils.spark import create_spark

_log = get_logger(__name__)


@dataclass(frozen=True)
class SlaResult:
    status: str  # ON_TIME | AT_RISK | BREACHED
    message: str
    success_files_today: int
    now_local: datetime


class SlaEvaluator:
    def __init__(
        self,
        spark: SparkSession,
        manifest_path: str,
        contract: DataContract,
        alerter: Alerter | None = None,
    ):
        self.spark = spark
        self.manifest_path = manifest_path
        self.contract = contract
        self.alerter = alerter or LogAlerter()

    def _success_count_for_local_day(self, now_local: datetime) -> int:
        if not DeltaTable.isDeltaTable(self.spark, self.manifest_path):
            return 0
        tz = self.contract.sla.timezone
        day = now_local.date().isoformat()
        df = (
            self.spark.read.format("delta")
            .load(self.manifest_path)
            .filter(F.col("status") == "SUCCESS")
        )
        counted = (
            df.withColumn(
                "local_day",
                F.date_format(F.from_utc_timestamp("recorded_at", tz), "yyyy-MM-dd"),
            )
            .filter(F.col("local_day") == day)
            .count()
        )
        return counted

    def evaluate(self, now: datetime | None = None) -> SlaResult:
        tz = ZoneInfo(self.contract.sla.timezone)
        now_local = (now or datetime.now(tz=tz)).astimezone(tz)
        success = self._success_count_for_local_day(now_local)
        hour = now_local.hour + now_local.minute / 60.0
        early = self.contract.sla.early_warning_hour
        deadline = self.contract.sla.deadline_hour

        if success > 0:
            result = SlaResult(
                "ON_TIME", f"{success} SUCCESS file(s) recorded today", success, now_local
            )
        elif hour >= deadline:
            result = SlaResult(
                "BREACHED",
                f"no SUCCESS files by {deadline:02.0f}:00 {self.contract.sla.timezone}",
                success,
                now_local,
            )
        elif hour >= early:
            result = SlaResult(
                "AT_RISK",
                f"nothing landed by ~{early:02.0f}:00 {self.contract.sla.timezone}",
                success,
                now_local,
            )
        else:
            result = SlaResult(
                "ON_TIME", "before early-warning window; waiting for delivery", success, now_local
            )

        if result.status in {"AT_RISK", "BREACHED"}:
            severity = "warning" if result.status == "AT_RISK" else "critical"
            self.alerter.send(
                severity, "sla", result.message, status=result.status, success_files_today=success
            )
        return result


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    parser = argparse.ArgumentParser(description="Evaluate the partner delivery SLA")
    parser.add_argument("--config", default="config/pipeline.yaml")
    parser.add_argument(
        "--warehouse",
        default=None,
        help="Local warehouse override. Default: MinIO s3a:// manifest path.",
    )
    parser.add_argument(
        "--now",
        default=None,
        help="Injected clock ISO-8601 with offset, e.g. 2026-12-02T05:30:00+02:00",
    )
    args = parser.parse_args(argv)

    config = load_config(args.config)
    contract = load_contract(config["paths"]["contract"])
    manifest = resolve_layer_paths(args.warehouse)["manifest"]

    now = datetime.fromisoformat(args.now) if args.now else None
    spark = create_spark("sla-check")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        result = SlaEvaluator(spark, manifest, contract).evaluate(now)
        msg = (
            f"SLA status={result.status} success_files_today={result.success_files_today} "
            f"now_local={result.now_local.isoformat()} message={result.message}"
        )
        _log.info(
            msg,
            extra={
                "event": "sla.checked",
                "status": result.status,
                "success_files_today": result.success_files_today,
            },
        )
        return 0 if result.status != "BREACHED" else 2
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
