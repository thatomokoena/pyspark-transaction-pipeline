"""Spark session factory with Delta + MinIO S3A (fail-fast on missing MinIO env)."""

from __future__ import annotations

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Spark 3.5.3 ships Hadoop 3.3.4; keep the AWS connector on the same line.
_HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"
_AWS_SDK = "com.amazonaws:aws-java-sdk-bundle:1.12.262"


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        raise RuntimeError(f"{name} is required for Spark S3A / MinIO")
    return str(value).strip()


def create_spark(app_name: str = "transaction-pipeline") -> SparkSession:
    endpoint = _require_env("MINIO_ENDPOINT")
    access_key = _require_env("MINIO_ACCESS_KEY")
    secret_key = _require_env("MINIO_SECRET_KEY")
    # Spark/Hadoop S3A wants host:port without scheme.
    endpoint_host = endpoint.replace("https://", "").replace("http://", "").rstrip("/")

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint_host)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )
    return configure_spark_with_delta_pip(
        builder,
        extra_packages=[_HADOOP_AWS, _AWS_SDK],
    ).getOrCreate()
