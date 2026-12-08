"""Gold: publish silver winners into transactions_gold via shared DeltaWriter."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from pipelines.transactions.domain.schema import BUSINESS_KEY, NEWER_VERSION
from shared.logging import get_logger
from shared.storage.delta_writer import DeltaWriter

_log = get_logger(__name__)


def publish(spark: SparkSession, winners: DataFrame, gold_path: str) -> dict[str, int]:
    metrics = DeltaWriter(spark).merge(
        gold_path,
        winners,
        merge_keys=[BUSINESS_KEY],
        newer_condition=NEWER_VERSION,
    )
    _log.info(
        "gold published inserted=%s updated=%s",
        metrics.get("inserted"),
        metrics.get("updated"),
        extra={"event": "gold.published"},
    )
    return metrics
