from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType


class ExecutionLogger:
    def __init__(self, spark: SparkSession, path: str):
        self.spark, self.path = spark, path

    def log(
        self,
        job_id: str,
        batch_id: str,
        status: str,
        start_time: datetime,
        records_read: int = 0,
        records_valid: int = 0,
        records_rejected: int = 0,
        files_processed: int = 0,
        error_message: str | None = None,
    ):
        schema = StructType(
            [
                StructField("job_id", StringType(), False),
                StructField("batch_id", StringType(), False),
                StructField("status", StringType(), False),
                StructField("start_time", TimestampType(), False),
                StructField("end_time", TimestampType(), False),
                StructField("files_processed", LongType(), False),
                StructField("records_read", LongType(), False),
                StructField("records_valid", LongType(), False),
                StructField("records_rejected", LongType(), False),
                StructField("error_message", StringType(), True),
            ]
        )
        end = datetime.now(UTC).replace(tzinfo=None)
        start = start_time.astimezone(UTC).replace(tzinfo=None)
        row = [
            (
                job_id,
                batch_id,
                status,
                start,
                end,
                files_processed,
                records_read,
                records_valid,
                records_rejected,
                error_message,
            )
        ]
        df = self.spark.createDataFrame(row, schema)
        mode = "append"
        df.write.format("delta").mode(mode).save(self.path)
