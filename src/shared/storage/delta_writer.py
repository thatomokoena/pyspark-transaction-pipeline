"""Generic Delta MERGE helpers — merge keys and version order are injected by the caller."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, TimestampType


class DeltaWriter:
    """CRITERIA: 1.7 Writing to a Delta target, and the mechanism behind 1.9 (double execution).

    Both targets are written ONLY through MERGE, never through overwrite/append of data. A MERGE keyed on
    a deterministic identity makes every write a no-op when it is replayed.
    Version order (newer_condition) is supplied by the pipeline so shared stays domain-agnostic.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def _create_if_not_exists(self, path: str, schema: StructType):
        # Creating an empty table (instead of `mode("overwrite")` on first write) means every run takes
        # the same MERGE path and can never wipe an existing table, even if two runs race at start-up.
        (DeltaTable.createIfNotExists(self.spark).location(path).addColumns(schema).execute())

    def merge(
        self,
        path: str,
        source: DataFrame,
        *,
        merge_keys: list[str],
        newer_condition: str,
    ) -> dict[str, int]:
        """Versioned upsert. Returns insert/update counts for reconciliation (2.9)."""
        if source.limit(1).count() == 0:
            return {"inserted": 0, "updated": 0}
        lifecycle = StructType(
            [
                StructField("created_at", TimestampType(), True),
                StructField("updated_at", TimestampType(), True),
            ]
        )
        self._create_if_not_exists(path, StructType(source.schema.fields + lifecycle.fields))

        source = source.withColumn("_merge_ts", F.current_timestamp())
        columns = [c for c in source.columns if c != "_merge_ts"]
        updates = {c: f"s.`{c}`" for c in columns}
        updates["updated_at"] = "s._merge_ts"
        inserts = dict(updates)
        inserts["created_at"] = "s._merge_ts"

        on_clause = " AND ".join(f"t.`{k}` = s.`{k}`" for k in merge_keys)
        (
            DeltaTable.forPath(self.spark, path)
            .alias("t")
            .merge(source.alias("s"), on_clause)
            .whenMatchedUpdate(condition=newer_condition, set=updates)
            .whenNotMatchedInsert(values=inserts)
            .execute()
        )

        metrics = (
            (
                DeltaTable.forPath(self.spark, path)
                .history(1)
                .select("operationMetrics")
                .collect()[0][0]
            )
            or {}
        )
        return {
            "inserted": int(metrics.get("numTargetRowsInserted", 0)),
            "updated": int(metrics.get("numTargetRowsUpdated", 0)),
        }

    def merge_insert_only(self, path: str, source: DataFrame, *, id_column: str) -> None:
        """Insert-only MERGE on a deterministic id => replays add nothing."""
        if source.limit(1).count() == 0:
            return
        # MERGE does not de-duplicate its own source: collapse identical ids first.
        source = source.dropDuplicates([id_column])
        self._create_if_not_exists(path, source.schema)
        (
            DeltaTable.forPath(self.spark, path)
            .alias("t")
            .merge(source.alias("s"), f"t.`{id_column}` = s.`{id_column}`")
            .whenNotMatchedInsertAll()
            .execute()
        )
