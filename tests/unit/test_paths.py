from datetime import date

from shared.storage.paths import (
    BRONZE_DATASET_ROOT,
    SILVER_CLEAN,
    bronze_object_uri,
    resolve_layer_paths,
)


def test_resolve_minio_defaults():
    paths = resolve_layer_paths(None)
    assert paths["bronze_root"] == BRONZE_DATASET_ROOT
    assert paths["clean"] == SILVER_CLEAN
    assert paths["gold"] == "s3a://gold/dataset=transaction"
    assert paths["manifest"] == "s3a://silver/dataset=file_processing_manifest"


def test_resolve_local_override(tmp_path):
    paths = resolve_layer_paths(str(tmp_path / "wh"))
    assert paths["clean"].endswith("/transactions_clean")
    assert "bronze/dataset=transaction" in paths["bronze_root"]
    assert not paths["clean"].startswith("s3a://")


def test_bronze_object_uri_zero_padded():
    uri = bronze_object_uri(BRONZE_DATASET_ROOT, date(2026, 3, 8), "transactions_2026-11-30")
    assert uri == (
        "s3a://bronze/dataset=transaction/year=2026/month=03/day=08/transactions_2026-11-30.ndjson"
    )
