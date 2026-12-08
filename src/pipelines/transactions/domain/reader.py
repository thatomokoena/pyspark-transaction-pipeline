from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from pipelines.transactions.domain.schema import SOURCE_SCHEMA


class TransactionReader:
    """CRITERIA: 1.1 Schema enforcement (read side) and 1.6 Incremental processing (file discovery)."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def discover_files(self, input_path: str) -> list[Path]:
        # 1.6: candidate files; the manifest decides which of these are new.
        return sorted(p for p in Path(input_path).glob("*.csv") if p.is_file())

    def read_file(
        self,
        path: Path,
        schema: StructType | None = None,
        missing_optional: tuple[str, ...] = (),
        drop_columns: tuple[str, ...] = (),
    ) -> DataFrame:
        # 1.1: explicit schema, PERMISSIVE so unparsable rows are routed to `_corrupt_record`.
        read_schema = schema or SOURCE_SCHEMA
        df = (
            self.spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(read_schema)
            .csv(str(path.resolve()))
        )
        for col in drop_columns:
            if col in df.columns:
                df = df.drop(col)
        for col in missing_optional:
            if col not in df.columns:
                df = df.withColumn(col, F.lit(None).cast("string"))
        return df
