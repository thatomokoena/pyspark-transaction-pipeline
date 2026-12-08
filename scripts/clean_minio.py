"""Wipe all objects under MinIO bronze/silver/gold (keeps buckets)."""

from __future__ import annotations

import sys

from shared.utils.spark import create_spark

BUCKETS = ("bronze", "silver", "gold")


def main() -> int:
    spark = create_spark("clean-minio")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        conf = spark._jsc.hadoopConfiguration()
        for bucket in BUCKETS:
            root = spark._jvm.org.apache.hadoop.fs.Path(f"s3a://{bucket}/")
            fs = root.getFileSystem(conf)
            if not fs.exists(root):
                print(f"skip missing bucket root s3a://{bucket}/")
                continue
            # delete children, keep bucket
            statuses = fs.listStatus(root)
            deleted = 0
            for status in statuses:
                if fs.delete(status.getPath(), True):
                    deleted += 1
            print(f"cleaned s3a://{bucket}/ entries={deleted}")
        print("CLEAN_MINIO PASS")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
