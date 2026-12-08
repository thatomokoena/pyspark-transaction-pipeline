"""Phase 2 gate: Spark S3A can put and read an object in the bronze bucket."""

from __future__ import annotations

import sys

from shared.utils.spark import create_spark


def main() -> int:
    spark = create_spark("smoke-s3a")
    spark.sparkContext.setLogLevel("ERROR")
    uri = "s3a://bronze/dataset=transaction/_smoke/phase2.txt"
    try:
        conf = spark._jsc.hadoopConfiguration()
        path = spark._jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(conf)
        stream = fs.create(path, True)
        payload = b"phase2-s3a-ok\n"
        stream.write(payload)
        stream.close()
        if not fs.exists(path):
            print("SMOKE FAIL: object missing after write", file=sys.stderr)
            return 1
        length = int(fs.getFileStatus(path).getLen())
        if length != len(payload):
            print(f"SMOKE FAIL: length={length} want={len(payload)}", file=sys.stderr)
            return 1
        lines = spark.sparkContext.textFile(uri).collect()
        if lines != ["phase2-s3a-ok"]:
            print(f"SMOKE FAIL: content mismatch {lines!r}", file=sys.stderr)
            return 1
        fs.delete(path, False)
        print("PHASE2_S3A_SMOKE PASS")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
