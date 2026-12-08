# PySpark Transaction Pipeline

A local, interview-friendly transaction pipeline demonstrating schema enforcement,
validation/quarantine, deduplication, audit lineage, incremental file processing,
late-arriving data, Delta Lake MERGE idempotency, ODCS contracts, Airflow
orchestration, and structured JSON logging.

> **Scope:** Runnable local reference covering Part 1 (1.1–1.9) and Part 2 (2.1–2.11).
> Part 3 (3.1–3.9) is **design-only**. Warehouse writes go to MinIO via Spark S3A
> (bronze NDJSON + silver/gold Delta under `dataset=transaction/...`). CSV **input**
> still comes from mounted `data/raw/`; reading partner files from S3 remains a
> **STUB**. AWS services (EventBridge, SQS, Step Functions, …) are design-only —
> see [`APPROACH.md`](APPROACH.md) and [`docs/STUBS.md`](docs/STUBS.md).

## How this repo was built

```text
BRIEF.md  →  prompts/  →  specs/  →  implementation  →  docs/evidence/
```

| Doc | Role |
|---|---|
| [`BRIEF.md`](BRIEF.md) | Assessment brief (column A) + author notes (column B) |
| [`prompts/`](prompts/) | Initial → refined prompts (historical record) |
| [`specs/`](specs/) | Build contract (start at [`00_OVERVIEW.md`](specs/00_OVERVIEW.md)) |
| [`docs/CRITERIA.md`](docs/CRITERIA.md) | Criterion → code → test map (1.x / 2.x / 3.x) |
| [`APPROACH.md`](APPROACH.md) | Design decisions + mermaid diagrams |
| [`AI_USAGE.md`](AI_USAGE.md) | Honest AI usage declaration |
| [`AGENTS.md`](AGENTS.md) | Conventions for AI coding tools |
| [`docs/evidence/`](docs/evidence/) | Gate logs and [`PROGRESS.md`](docs/evidence/PROGRESS.md) |

Deliberate brief divergences: [`specs/01_BRIEF_ALIGNMENT.md`](specs/01_BRIEF_ALIGNMENT.md).

## Architecture

```text
data/raw/*.csv
    |
    v
shared FileManifest (1.6: skip files whose checksum is already SUCCESS)
    |
    v
bronze.ingest (domain reader + schema_check + audit columns)
    |
    v
silver.curate
    RuleValidator + domain rules (1.2, 1.4, 1.5) -----> quarantine MERGE
    domain transform (normalize + record_hash)
    LateArrivalAnnotator (1.8)
    Deduplicator (1.3) + shared DeltaWriter MERGE (1.7, 1.9)
    |
    +----> transactions_clean (silver)
    +----> transactions_quarantine
    |
    v
gold.publish (shared DeltaWriter) ----> transactions_gold
    |
    +----> file_processing_manifest / pipeline_execution_log / reconciliation_log
    |
    v
make inspect (Spark reads the Delta tables)

Layout: src/shared (reusable libs) + src/pipelines/transactions (medallion jobs + domain + dags)
```

Local pipeline mermaid and Part 3 design write-up: [`APPROACH.md`](APPROACH.md).

## Requirements

- Docker + Docker Compose. Spark, Java and Python all live in the image; no local venv is needed.
- Make (optional; the commands are plain `docker compose` calls, see the `Makefile`).

## Quick start (Docker)

```bash
make help       # list targets
make run        # process data/raw (builds the image first if needed)
make inspect    # print the Delta tables
make test       # unit + integration tests, including the executed-twice tests
```

`make seed` regenerates the sample CSVs. `make run-file FILE=data/raw/...csv` is the event-style trigger.
`make sla-check` evaluates the 06:00 SAST delivery SLA (`NOW=...` injects the clock). `make e2e` runs the
full regression and writes evidence under `docs/evidence/`.

### Airflow orchestration (local)

```bash
make airflow-up       # Postgres + webserver :8080 + scheduler (profile airflow)
# UI: http://localhost:8080  (admin / admin)
make airflow-trigger DAG=transaction_sweep
make airflow-test     # DAG import tests + dags test smoke
make airflow-e2e      # gated proof that DAGs process data/
make airflow-down
```

| DAG | Maps to | Schedule (Africa/Johannesburg) |
|---|---|---|
| `transaction_sweep` | `make run` | `0 5 * * *` |
| `transaction_file_ingest` | file landing → same `run_pipeline` | every 5 min + sensor |
| `transaction_sla_check` | `make sla-check` | `0 5,6 * * *` |

Pipeline DAGs live in `src/pipelines/transactions/dags/`; shared Airflow helpers stay in `airflow/`
(e.g. `pipeline_docker.py`). DAGs use `DockerOperator` against the pipeline image; Spark stays out of
the Airflow image. See `.env.example` and [`APPROACH.md`](APPROACH.md).

`make up` starts MinIO with buckets `bronze`, `silver`, and `gold` (required for warehouse writes).
CSV input is still `data/raw/`. Console: `http://localhost:9001`. MinIO no longer publishes images to
Docker Hub or Quay, so compose uses frozen `bitnamilegacy/minio` (AIStor is not used — personal licence).
The first Spark start downloads Delta + Hadoop AWS jars (cached in a Docker volume).

Medallion layout:

```text
s3a://bronze/dataset=transaction/year=YYYY/month=MM/day=DD/<stem>.ndjson
s3a://silver/dataset=transaction
s3a://silver/dataset=transaction_quarantine
s3a://silver/dataset=file_processing_manifest   # + execution / reconciliation
s3a://gold/dataset=transaction
```

Demonstrate "executed twice" (1.9):

```bash
make clean && make run-twice   # 2nd run: "files=0", tables unchanged
make replay                    # bypass the manifest: every file re-read, MERGEs are no-ops
make inspect
```

Expected: the clean table stays at 10 business keys, quarantine stays at 6 rows, and `created_at` /
`updated_at` do not move. [`docs/CRITERIA.md`](docs/CRITERIA.md) explains why.

Stop services:

```bash
make down
```

Warehouse objects live in MinIO. `make clean` wipes bronze/silver/gold prefixes; it does not remove source CSVs.

## Configuration

Defaults are in `config/pipeline.yaml` (pipeline name/version/source system and
`processing.allowed_lateness_days`). Layer URIs are in `shared/storage/paths.py`.
`--warehouse` is a **local override for tests/scenarios**; the demo default writes to MinIO.
Also: `--config`, `--input`, `--reprocess`. `job_id` is generated once per pipeline execution;
`batch_id` defaults to the execution's date.

## Audit metadata

The clean and quarantine datasets carry:

- `processing_time`: one UTC timestamp captured for the execution.
- `job_id`: one UUID per execution attempt.
- `batch_id`: logical batch identifier.
- `file_path`, `file_name`: source-file lineage captured immediately after reading.
- `pipeline_name`, `pipeline_version`, `source_system`.
- `record_hash`: SHA-256 of canonical business fields (not audit fields).
- `created_at`, `updated_at`: target lifecycle timestamps maintained by the Delta writer.

`ingestion_timestamp` is a source/business attribute and is deliberately not overwritten by processing time.
`processing_time` means this execution processed the record. `created_at` is preserved on updates.

## Timestamp format

Source timestamps must be **ISO 8601 with an explicit offset**: `YYYY-MM-DDThh:mm:ss[.ffffff](Z|+hh:mm|-hh:mm)`,
for example `2026-12-01T20:45:00+02:00` or `2026-12-01T18:45:00Z`. They are converted to a UTC instant.
Anything else (no offset, space separator, date only, other layouts) is quarantined as
`INVALID_TRANSACTION_TIMESTAMP` / `INVALID_INGESTION_TIMESTAMP`, never guessed. Details:
[`docs/CRITERIA.md`](docs/CRITERIA.md#15-timestamp-contract).

## Logging format

Application logs are single-line JSON on stdout ([`specs/04_OBSERVABILITY.md`](specs/04_OBSERVABILITY.md)):

```json
{
  "ts": "2026-12-03T15:40:12.345678+00:00",
  "level": "INFO",
  "logger": "pipelines.transactions.main",
  "message": "SUCCESS job_id=… files=0 read=0 valid=0 rejected=0",
  "event": "pipeline.completed",
  "job_id": "…",
  "pipeline": "transaction_pipeline",
  "trigger": "sweep"
}
```

- `event` uses `<stage>.<action>` (for example `bronze.ingested`, `sla.checked`, `alert.raised`).
- Human `message` strings keep substrings that e2e greps for (`SUCCESS job_id=`, `files=0`, `SLA status=`).
- Delta `pipeline_execution_log` / `reconciliation_log` are separate from stdout logs.

## Alerting

- `LogAlerter` emits structured alerts through the same JSON logger (`event=alert.raised`, `alert=true`).
- Email / Chat alerters are stubs (`NotImplementedError`); AWS design uses SNS.
- SLA AT_RISK / BREACHED and schema / file failures call the alerter.

## Assessment mapping

Full detail, tests, assumptions and the “what if it runs twice” answer:
[`docs/CRITERIA.md`](docs/CRITERIA.md). Every implementing file carries a matching
`CRITERIA: n.m` marker (`grep -rn "CRITERIA: 1.5" src`).

| ID | Requirement | Implementation |
|---|---|---|
| 1.1 | Schema enforcement | `pipelines/transactions/domain/schema.py`, `pipelines/transactions/domain/reader.py` |
| 1.2 | Invalid record handling | `shared/transformations/validation.py`, `pipelines/transactions/domain/rules.py`, quarantine via `shared/storage/delta_writer.py` |
| 1.3 | Business-key duplicate removal | `shared/transformations/deduplication.py`, `BUSINESS_KEY` in domain schema, MERGE keys |
| 1.4 | Data-type validation | domain rules + shared `RuleValidator` |
| 1.5 | Timestamp standardisation | `shared/transformations/timestamps.py` |
| 1.6 | Incremental processing | `shared/storage/manifest.py`, `pipelines/transactions/main.py` |
| 1.7 | Delta target | `shared/storage/delta_writer.py`; silver + gold jobs |
| 1.8 | Late-arriving data | `shared/transformations/late_arrivals.py` |
| 1.9 | Executed twice | Manifest + deterministic identity + idempotent MERGE |
| 2.1–2.11 | Partner pipeline / integration | [`docs/CRITERIA.md`](docs/CRITERIA.md); architecture in [`APPROACH.md`](APPROACH.md) |
| 3.1–3.9 | Governance / security | Design-only in [`APPROACH.md`](APPROACH.md) Part 3 |
| - | Audit / logging | `shared/audit/audit_columns.py`, `shared/logging/` |

## Divergences from the brief

See also [`specs/01_BRIEF_ALIGNMENT.md`](specs/01_BRIEF_ALIGNMENT.md) and [`APPROACH.md`](APPROACH.md).

- **AWS.** Cloud services are design-only; local is Docker Compose + Airflow 2.9.
- **Alerting.** LogAlerter + Email/Chat stubs.
- **Part 3.** Design documentation; no runnable Presidio gate.
- **Public GitHub.** Deferred until the folder is a git repo and the author asks.

Intentional choices (not divergences): MinIO medallion warehouse as an S3 stand-in
(NDJSON bronze + Delta silver/gold), ODCS, Make/evidence gates, colocated DAGs,
JSON logging, pre-commit / `make lint` so CI checks can be run locally first.
Partner landing is shown in the approach diagram; locally files land in `data/raw/`.

## Project layout

```text
pyspark-transaction-pipeline/
├── BRIEF.md, APPROACH.md, AI_USAGE.md, AGENTS.md, README.md
├── prompts/                           INITIAL_PROMPT.md, REFINED_PROMPT.md
├── specs/                             00_OVERVIEW … 12_DOCUMENTATION
├── .pre-commit-config.yaml            ruff, yamllint, mypy, datacontract
├── .github/workflows/                 ci.yml, deploy.yml
├── airflow/                           shared Airflow only (compose profile airflow)
│   ├── dags/pipeline_docker.py        shared DockerOperator factory
│   └── plugins/
├── contracts/transactions.odcs.yaml   data contract (schema, evolution, SLA, team)
├── config/pipeline.yaml               runtime settings only
├── data/raw/                          CSV inputs (warehouse is MinIO, not local)
├── docs/                              CRITERIA, DESIGN, STUBS, evidence/, images/
├── scripts/                           e2e.sh, airflow_e2e.sh, check_state.py, check_docs.py
├── src/
│   ├── shared/                        reusable libs (+ logging/)
│   └── pipelines/transactions/        medallion jobs + domain + dags
├── tests/unit/, tests/integration/, tests/airflow/
└── Makefile, Dockerfile, docker-compose.yml, pyproject.toml
```

## Caveats

This is an assessment-sized reference implementation, not a fully hardened production service. See
[`docs/STUBS.md`](docs/STUBS.md) for intentionally incomplete integrations and [`docs/DESIGN.md`](docs/DESIGN.md)
for trade-offs and extension points. AI usage: [`AI_USAGE.md`](AI_USAGE.md).
