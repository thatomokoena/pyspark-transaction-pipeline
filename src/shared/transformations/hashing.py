from pyspark.sql import Column
from pyspark.sql import functions as F


def canonical_hash(columns: list[str]) -> Column:
    """SHA-256 over the string form of `columns` (NULL-safe).

    Used for both valid rows (typed values) and rejected rows (raw source strings). The hash covers
    business content only, never audit fields such as job_id or processing_time, so it is identical
    across re-executions of the same input. That stability is what makes quarantine and MERGE idempotent.
    """
    canonical = F.to_json(
        F.struct(*[F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")).alias(c) for c in columns])
    )
    return F.sha2(canonical, 256)
