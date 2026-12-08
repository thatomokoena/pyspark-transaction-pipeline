class MinioReader:
    """STUB: replace local CSV discovery with MinIO object listing and S3A reads.

    Warehouse writes already use Spark S3A (bronze NDJSON / silver/gold Delta).
    Required production work for *source* files:
      1. List objects in configured bucket/prefix.
      2. Capture object key, ETag/version ID, size and last-modified metadata.
      3. Read s3a://bucket/key with the explicit source schema (Spark S3A is already configured).
    See docs/STUBS.md. The runnable demo uses TransactionReader and local mounted files.
    """

    def list_objects(self, bucket: str, prefix: str = ""):
        raise NotImplementedError("STUB: MinIO/S3A object listing is not implemented")
