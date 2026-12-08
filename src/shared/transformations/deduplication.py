"""Generic business-key deduplicator. Key, order, and stringify columns are injected."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


class Deduplicator:
    """CRITERIA: 1.3 Duplicate removal using a defined business key (engine).

    Version order is supplied by the caller so winners match the Delta MERGE newer_condition.
    Losers are kept (quarantined), never silently dropped.
    """

    def __init__(
        self,
        *,
        key_columns: Sequence[str],
        order_by: Sequence[tuple[str, str]],
        stringify_columns: Sequence[str],
        rejection_reason: str = "DUPLICATE_BUSINESS_KEY",
        record_status: str = "DUPLICATE",
    ):
        self.key_columns = list(key_columns)
        self.order_by = list(order_by)
        self.stringify_columns = list(stringify_columns)
        self.rejection_reason = rejection_reason
        self.record_status = record_status

    def deduplicate(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        order_exprs = []
        for col, direction in self.order_by:
            c = F.col(col)
            order_exprs.append(c.desc() if direction.lower() == "desc" else c.asc())
        window = Window.partitionBy(*self.key_columns).orderBy(*order_exprs)
        ranked = df.withColumn("_rank", F.row_number().over(window))
        winners = ranked.filter(F.col("_rank") == 1).drop("_rank")
        duplicates = ranked.filter(F.col("_rank") > 1).drop("_rank")
        for column in self.stringify_columns:
            duplicates = duplicates.withColumn(column, F.col(column).cast("string"))
        duplicates = duplicates.withColumn(
            "rejection_reason", F.lit(self.rejection_reason)
        ).withColumn("record_status", F.lit(self.record_status))
        return winners, duplicates
