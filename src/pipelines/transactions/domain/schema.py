from pyspark.sql.types import StringType, StructField, StructType

from shared.ingestion.schema_check import CORRUPT_RECORD_COLUMN

# CRITERIA: 1.1 Schema enforcement
# The source contract is declared explicitly (no inferSchema). Everything is read as STRING so that
# malformed values reach the validator and are quarantined with a reason instead of being silently
# nulled or dropped by Spark's cast/CSV parser.
SOURCE_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("transaction_timestamp", StringType(), True),
        StructField("transaction_status", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
        StructField(CORRUPT_RECORD_COLUMN, StringType(), True),
    ]
)

# Business attributes that define a record's content (and therefore its record_hash).
BUSINESS_COLUMNS = [
    "transaction_id",
    "customer_id",
    "transaction_amount",
    "currency",
    "transaction_timestamp",
    "transaction_status",
    "ingestion_timestamp",
]

# CRITERIA: 1.3 Duplicate removal using a defined business key
BUSINESS_KEY = "transaction_id"

# 1.3/1.8/1.9: total order over versions of one transaction_id. Same order as Deduplicator.
NEWER_VERSION = (
    "s.ingestion_timestamp > t.ingestion_timestamp OR "
    "(s.ingestion_timestamp = t.ingestion_timestamp AND s.record_hash > t.record_hash)"
)
