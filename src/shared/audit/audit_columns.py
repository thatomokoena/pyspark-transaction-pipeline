from datetime import UTC, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class AuditColumns:
    """Adds execution- and source-lineage metadata to every input row.

    Audit fields describe THIS execution (job_id, processing_time) and are deliberately excluded from
    record_hash, so they never affect idempotency decisions.
    """

    def __init__(
        self,
        job_id: str,
        batch_id: str,
        pipeline_name: str,
        pipeline_version: str,
        source_system: str,
        processing_time: datetime | None = None,
    ):
        self.job_id = job_id
        self.batch_id = batch_id
        self.pipeline_name = pipeline_name
        self.pipeline_version = pipeline_version
        self.source_system = source_system
        self.processing_time = processing_time or datetime.now(UTC)

    def add_columns(self, df: DataFrame) -> DataFrame:
        # Capture processing_time once in Python so all files/partitions in this run share it.
        processing_time = self.processing_time
        return (
            df.withColumn("processing_time", F.lit(processing_time).cast("timestamp"))
            .withColumn("job_id", F.lit(self.job_id))
            .withColumn("batch_id", F.lit(self.batch_id))
            .withColumn("pipeline_name", F.lit(self.pipeline_name))
            .withColumn("pipeline_version", F.lit(self.pipeline_version))
            .withColumn("source_system", F.lit(self.source_system))
            .withColumn("file_path", F.input_file_name())
            .withColumn("file_name", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
        )
