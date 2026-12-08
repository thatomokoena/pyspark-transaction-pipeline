"""Generic rule-driven valid/invalid splitter. Domain supplies staging, checks, and promote map."""

from __future__ import annotations

from collections.abc import Callable, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from shared.transformations.hashing import canonical_hash


class RuleValidator:
    """CRITERIA: 1.2 Invalid record handling, 1.4 Data-type validation (engine).

    Splits a DataFrame into (valid, invalid). Invalid rows keep raw values, a `rejection_reason`
    (all failed checks, '|' separated) and a stable `record_hash`.
    """

    def __init__(
        self,
        *,
        stage: Callable[[DataFrame], DataFrame],
        checks: Sequence[tuple[str, Column]],
        hash_columns: Sequence[str],
        promote: dict[str, str],
        drop_on_valid: Sequence[str] = (),
        staging_temps: Sequence[str] = (),
    ):
        self._stage = stage
        self._checks = list(checks)
        self._hash_columns = list(hash_columns)
        self._promote = dict(promote)
        self._drop_on_valid = list(drop_on_valid)
        self._staging_temps = list(staging_temps)

    def validate(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        staged = self._stage(df)
        reason = F.concat_ws(
            "|",
            *[F.when(pred, F.lit(code)) for code, pred in self._checks],
        )
        staged = staged.withColumn("rejection_reason", reason)

        invalid = (
            staged.filter(F.col("rejection_reason") != "")
            .drop(*self._staging_temps)
            .withColumn("record_hash", canonical_hash(self._hash_columns))
            .withColumn("record_status", F.lit("INVALID"))
        )

        valid = staged.filter(F.col("rejection_reason") == "").drop("rejection_reason")
        for final_col, temp_col in self._promote.items():
            valid = valid.withColumn(final_col, F.col(temp_col))
        drop_cols = list(dict.fromkeys([*self._staging_temps, *self._drop_on_valid]))
        for col in drop_cols:
            if col in valid.columns:
                valid = valid.drop(col)
        return valid, invalid
