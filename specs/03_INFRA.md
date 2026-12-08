# 03 - Infrastructure

## Purpose

Docker Compose, Makefile, MinIO medallion layout, and local runtime pins.

## Brief requirements covered

Author note B3 (Make and/or Docker Compose; data directory with scenario datasets).

## Decisions

- Compose profiles: `pipeline` (app image) and `airflow` (Postgres + webserver +
  scheduler). `make up` starts MinIO with buckets `bronze`, `silver`, `gold`.
- Spark 3.5.3 / Delta 3.2.1 / Python 3.11 / Java 17 in the app image.
- Spark S3A (`hadoop-aws` 3.3.4 + AWS SDK bundle) talks to MinIO; `MINIO_ENDPOINT`,
  `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` are required (fail-fast, no defaults).
- **Warehouse is MinIO-only.** Bronze NDJSON + silver/gold/ops Delta. No writes under
  `data/warehouse/` for the demo path. CSV **input** remains mounted `data/raw/`.
- Path scheme (Hive-style, reference-aligned):
  - `s3a://bronze/dataset=transaction/year=YYYY/month=MM/day=DD/<stem>.ndjson`
  - `s3a://silver/dataset=transaction` (clean MERGE)
  - `s3a://silver/dataset=transaction_quarantine`
  - `s3a://silver/dataset=file_processing_manifest` (+ execution / reconciliation)
  - `s3a://gold/dataset=transaction`
- Bronze is **one NDJSON object per source file** (overwrite on rerun) to avoid many
  small Spark/Delta part-files on raw landings.
- MinIO image: frozen `bitnamilegacy/minio`; AIStor rejected (licence).
- Sample CSVs under `data/raw/`; scenario fixtures under `tests/fixtures/scenarios/`
  still use local `--warehouse` overrides for isolation.
- Console: MinIO UI on `http://localhost:9001` (API `:9000`).

## Specification

### Make targets

`build`, `seed`, `run`, `run-file`, `run-twice`, `replay`, `sla-check`, `test`,
`inspect`, `e2e`, `clean` (wipes MinIO prefixes), `up`/`down`/`logs` (MinIO),
`airflow-up` / `airflow-down` / `airflow-test` / `airflow-e2e` / `airflow-trigger`.

### Data directory

- `data/raw/` — daily transaction CSVs for the demo (ingestion source).
- `data/warehouse_scenarios/` — optional local per-scenario warehouses for e2e fixtures.
- `data/expected/` — expected-output notes.
- Generated medallion tables live in MinIO, not under `data/warehouse/`.

### Config

`config/pipeline.yaml` for runtime; layer URIs in `shared/storage/paths.py`;
schema / evolution / SLA / team live in `contracts/transactions.odcs.yaml`.

## Out of scope

Baking Delta/S3A jars into the image for offline CI; reading partner CSVs from S3
(`minio_reader` stub).

## Verification

`make up` → buckets exist; `make run` → NDJSON + Delta objects; `make e2e` /
`scripts/check_state.py` assert counts and bronze `.ndjson` keys.

## Source

Plan minio_s3a_medallion; author note B3; partition scheme aligned with the
github-compliance-monitoring storage spec (Hive-style dataset=/year=/month=/day=).
