import hashlib
from datetime import UTC, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType


class FileManifest:
    """CRITERIA: 1.6 Incremental processing (and the first line of defence for 1.9).
    CRITERIA: 2.4 Duplicate detection / 2.7 Failure recovery — attempts, trigger, FAILED.

    Records the SHA-256 of each fully processed file. A later run skips any file whose content is already
    recorded as SUCCESS, so unchanged inputs cost nothing on a second execution. Skipping is by CONTENT:
    a re-delivery of byte-identical data under a new name is skipped too, which loses nothing because
    replaying it through the MERGE would be a no-op anyway.

    The manifest is an optimisation, NOT the correctness mechanism: it is written after the data, so a
    crash can leave a file unrecorded. The retry then re-reads it and the idempotent MERGE
    (storage/delta_writer.py) guarantees the target is still correct.
    """

    SCHEMA = StructType(
        [
            StructField("file_path", StringType(), False),
            StructField("file_checksum", StringType(), False),
            StructField("job_id", StringType(), False),
            StructField("status", StringType(), False),
            StructField("records_read", LongType(), False),
            StructField("attempts", LongType(), False),
            StructField("trigger", StringType(), True),
            StructField("error_message", StringType(), True),
            StructField("recorded_at", TimestampType(), False),
        ]
    )

    def __init__(self, spark: SparkSession, path: str):
        self.spark, self.path = spark, path

    @staticmethod
    def checksum(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def processed_checksums(self) -> set[str]:
        if not DeltaTable.isDeltaTable(self.spark, self.path):
            return set()
        return {
            r["file_checksum"]
            for r in self.spark.read.format("delta")
            .load(self.path)
            .filter(F.col("status") == "SUCCESS")
            .select("file_checksum")
            .distinct()
            .collect()
        }

    def failed_attempts(self) -> dict[str, int]:
        """checksum -> attempt count for the latest FAILED row of that checksum."""
        if not DeltaTable.isDeltaTable(self.spark, self.path):
            return {}
        rows = (
            self.spark.read.format("delta")
            .load(self.path)
            .filter(F.col("status") == "FAILED")
            .select("file_checksum", "attempts")
            .collect()
        )
        out: dict[str, int] = {}
        for r in rows:
            out[r["file_checksum"]] = max(out.get(r["file_checksum"], 0), int(r["attempts"]))
        return out

    def record(
        self,
        file_path: str,
        checksum: str,
        job_id: str,
        status: str,
        records_read: int = 0,
        attempts: int = 1,
        trigger: str = "sweep",
        error_message: str | None = None,
    ):
        row = [
            (
                file_path,
                checksum,
                job_id,
                status,
                int(records_read),
                int(attempts),
                trigger,
                error_message,
                datetime.now(UTC).replace(tzinfo=None),
            )
        ]
        df = self.spark.createDataFrame(row, self.SCHEMA)
        if not DeltaTable.isDeltaTable(self.spark, self.path):
            df.write.format("delta").mode("overwrite").save(self.path)
        else:
            delta = DeltaTable.forPath(self.spark, self.path)
            (
                delta.alias("t")
                .merge(
                    df.alias("s"), "t.file_path = s.file_path AND t.file_checksum = s.file_checksum"
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
