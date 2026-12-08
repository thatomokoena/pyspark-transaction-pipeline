from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipelines.transactions.domain.schema import BUSINESS_COLUMNS
from shared.transformations.hashing import canonical_hash


def transform_valid(df: DataFrame) -> DataFrame:
    """Normalises text fields and computes the content hash of a validated row.

    Timestamp standardisation (1.5) is NOT done here: the validator already applied
    `standardise_timestamp`, so timestamps arrive as UTC TIMESTAMPs.
    """
    return (
        df.withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("transaction_status", F.upper(F.trim("transaction_status")))
        .withColumn("record_hash", canonical_hash(BUSINESS_COLUMNS))
    )
