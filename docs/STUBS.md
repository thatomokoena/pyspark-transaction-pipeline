# Intentionally incomplete stubs

The following are clearly marked extension points, not silently claimed as implemented.

## 1. MinIO / S3A **CSV ingestion** — STUB (warehouse is implemented)

**Implemented:** Pipeline warehouse writes use Spark S3A against MinIO buckets
`bronze` / `silver` / `gold` with Hive-style `dataset=` keys. Bronze lands as a
single `.ndjson` object per source file; silver/gold/ops are Delta tables. See
`shared/storage/paths.py`, `shared/utils/spark.py`, and `specs/03_INFRA.md`.

**Still a stub:** Listing/reading **source** CSVs from object storage.
`shared/ingestion/minio_reader.py` shows where S3 listing, object metadata/checksum
retrieval and `s3a://` reads of partner files should replace the mounted
`data/raw/` `TransactionReader` path.

MinIO no longer publishes images to Docker Hub or Quay. This repo uses the frozen
`bitnamilegacy/minio:2024.12.18` image for local S3A. AIStor
(`quay.io/minio/aistor/minio`) is not used: it needs a personal licence file, is
dev/test and non-commercial only, and forbids redistribution. Replace with your
organisation's MinIO/S3 for production endpoints/credentials.

## 2. Cloud orchestrator (EventBridge / Step Functions) — STUB (local Airflow is implemented)

**Local:** Apache Airflow 2.9 runs under the Docker Compose profile `airflow`
(`make airflow-up`, UI on `:8080`). DAGs in `src/pipelines/transactions/dags/` call the existing pipeline image via
`DockerOperator` (sweep, file-landing sensor, SLA check). See `APPROACH.md`.

**Not deployed:** AWS EventBridge, SQS, Step Functions, or MWAA. Those remain design-only for the
partner AWS architecture. Airflow here is LocalExecutor / single-node and not an HA production setup.

## 3. Cloud secret management — STUB

`.env.example` documents local MinIO and Airflow demo credentials. Production credentials should come from a secret
manager or workload identity, never committed environment files.

## 4. Source-system-specific schema registry — PARTIALLY ADDRESSED

Header checks and a dbt-style evolution policy live in `contracts/transactions.odcs.yaml` and
`shared/ingestion/schema_check.py` (criteria 2.3, 2.5). A remote schema registry, compatibility API and
human approval workflow are not implemented.

## 5. Distributed/concurrent-run coordination — STUB

Correctness does not depend on this: both targets are only changed through idempotent MERGE and are never
created with `overwrite`, so overlapping runs cannot duplicate or wipe data, and Delta's optimistic
concurrency makes one of two conflicting commits fail (retry-safe). What is NOT built is prevention: there is
no distributed lock, orchestrator single-flight policy, or automatic conflict retry, so an accidental
concurrent run can cost a failed job and wasted compute. Production deployments should add a scheduler-level
concurrency limit and retry on `ConcurrentModificationException`. See `docs/CRITERIA.md` (1.9).
The AWS design uses DynamoDB conditional claims and Step Functions single-flight.

## 6. Email / chat alerting channels — STUB

`shared/alerting/alerter.py` ships `LogAlerter` (structured JSON to stdout) plus `EmailAlerter` and
`ChatAlerter`, which raise `NotImplementedError`. Design target: Amazon SNS to provider email and
internal Slack/PagerDuty (criterion 2.11).

## 7. AWS deploy workflow execution — STUB

`.github/workflows/deploy.yml` documents OIDC → Terraform → smoke test → rollback. It is not
executed in this repository (no AWS account wired). See criterion 2.10.

## 8. Part 3 governance / PII gate — DESIGN-ONLY

Criteria 3.1–3.9 (access layers, elevate, Presidio PII gate, export options, AI-agent
fallback, partner contracts with PII tags, secrets/SSO) are documented in
`APPROACH.md` and `docs/CRITERIA.md`. There is no runnable Presidio gate or elevate
workflow in this repository. Data access layers diagram:
`docs/images/data-access-layers.png`. Presidio SA recognisers PRs are linked from
`BRIEF.md` / `APPROACH.md`
([#2069](https://github.com/data-privacy-stack/presidio/pull/2069),
[#2064](https://github.com/data-privacy-stack/presidio/pull/2064)).
