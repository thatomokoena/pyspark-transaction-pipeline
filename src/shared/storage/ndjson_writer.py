"""Write exactly one NDJSON object (avoids Spark JSON part-files)."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession


def _jsonable(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes | bytearray):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(v) for v in value]
    return value


def write_ndjson(spark: SparkSession, df: DataFrame, uri: str) -> str:
    """Serialize `df` to a single `.ndjson` object at `uri` (overwrite).

    Uses the Hadoop FileSystem for the URI scheme (local or s3a) so we never
    emit Spark `part-*` files or `_SUCCESS` markers on bronze landings.
    """
    rows = [_jsonable(row.asDict(recursive=True)) for row in df.collect()]
    body = (
        "\n".join(json.dumps(row, separators=(",", ":")) for row in rows) + ("\n" if rows else "")
    ).encode("utf-8")

    conf = spark._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(conf)
    parent = path.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)
    stream = fs.create(path, True)
    try:
        stream.write(body)
    finally:
        stream.close()
    return uri
