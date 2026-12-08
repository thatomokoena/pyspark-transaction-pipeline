from pathlib import Path

from pyspark.sql import Row

from shared.storage.ndjson_writer import write_ndjson


def test_write_ndjson_single_local_object(spark, tmp_path):
    df = spark.createDataFrame([Row(transaction_id="TXN1", amount=1.5)])
    uri = str(
        tmp_path / "dataset=transaction" / "year=2026" / "month=03" / "day=08" / "sample.ndjson"
    )
    write_ndjson(spark, df, uri)
    path = Path(uri)
    assert path.is_file()
    lines = path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    assert "TXN1" in lines[0]
    # No Spark part-* / _SUCCESS files (Hadoop may still write a .crc sidecar locally)
    siblings = [
        p.name
        for p in path.parent.iterdir()
        if not p.name.startswith(".") and not p.name.endswith(".crc")
    ]
    assert siblings == ["sample.ndjson"]
