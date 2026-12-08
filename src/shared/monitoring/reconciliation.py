"""CRITERIA: 2.9 Reconciliation — per-file invariants and reconciliation_log."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from shared.alerting.alerter import Alerter


class ReconciliationError(Exception):
    pass


class ReconciliationChecker:
    SCHEMA = StructType(
        [
            StructField("job_id", StringType(), False),
            StructField("file_path", StringType(), False),
            StructField("records_read", LongType(), False),
            StructField("winners", LongType(), False),
            StructField("invalid", LongType(), False),
            StructField("duplicate_losers", LongType(), False),
            StructField("inserted", LongType(), False),
            StructField("updated", LongType(), False),
            StructField("unchanged", LongType(), False),
            StructField("status", StringType(), False),
            StructField("detail", StringType(), True),
            StructField("recorded_at", TimestampType(), False),
        ]
    )

    def __init__(self, spark: SparkSession, path: str, alerter: Alerter):
        self.spark, self.path, self.alerter = spark, path, alerter

    def check_and_log(
        self,
        job_id: str,
        file_path: str,
        records_read: int,
        winners: int,
        invalid: int,
        duplicate_losers: int,
        inserted: int,
        updated: int,
        unchanged: int,
    ) -> None:
        problems: list[str] = []
        if records_read != winners + invalid + duplicate_losers:
            problems.append(
                f"read={records_read} != winners={winners}+invalid={invalid}+dup={duplicate_losers}"
            )
        if winners != inserted + updated + unchanged:
            problems.append(
                f"winners={winners} != inserted={inserted}+updated={updated}+unchanged={unchanged}"
            )

        status = "PASS" if not problems else "FAIL"
        detail = "; ".join(problems) if problems else None
        row = [
            (
                job_id,
                file_path,
                int(records_read),
                int(winners),
                int(invalid),
                int(duplicate_losers),
                int(inserted),
                int(updated),
                int(unchanged),
                status,
                detail,
                datetime.now(UTC).replace(tzinfo=None),
            )
        ]
        df = self.spark.createDataFrame(row, self.SCHEMA)
        df.write.format("delta").mode("append").save(self.path)

        if problems:
            self.alerter.send(
                "critical",
                "reconciliation_failed",
                f"reconciliation failed for {file_path}: {detail}",
                job_id=job_id,
                file_path=file_path,
            )
            raise ReconciliationError(detail)
