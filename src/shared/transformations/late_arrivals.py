"""Generic late-arrival annotation. Event/ingest column names are injected."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class LateArrivalAnnotator:
    """CRITERIA: 1.8 Handling late-arriving data (annotation only).

    Flags rows where ingestion is more than `allowed_lateness_days` after the event timestamp.
    Computed from source fields only (not wall clock), so replays are stable.
    """

    def __init__(
        self,
        *,
        event_ts_col: str,
        ingestion_ts_col: str,
        allowed_lateness_days: int,
        out_col: str = "is_late_arrival",
    ):
        self.event_ts_col = event_ts_col
        self.ingestion_ts_col = ingestion_ts_col
        self.allowed_lateness_days = allowed_lateness_days
        self.out_col = out_col

    def annotate(self, df: DataFrame) -> DataFrame:
        return df.withColumn(
            self.out_col,
            F.col(self.ingestion_ts_col)
            > F.col(self.event_ts_col) + F.expr(f"INTERVAL {int(self.allowed_lateness_days)} DAYS"),
        )
