# Design notes

## Record identity and versioning

- Business key: `transaction_id`.
- Version ordering (criteria 1.3, 1.8, 1.9): `ingestion_timestamp`, then `record_hash`. The deduplicator and the
  MERGE (`DeltaWriter.NEWER_VERSION`) share this exact total order, so the surviving row is independent of
  file order and of how many times a file is processed. `file_name` is only a last-resort tie-break between
  byte-identical rows inside one file.
- A newer ingestion version supersedes an older target version. Older late-arriving events are still inserted
  when their transaction ID is new; they do not overwrite a newer version of an existing ID.

## Timestamp contract (criterion 1.5)

Source timestamps must be ISO 8601 with an explicit offset (`2026-12-01T20:45:00+02:00`, or `Z`).
`standardise_timestamp` enforces this and yields a UTC instant; anything else is quarantined. Zoneless text
is rejected rather than assumed to be UTC, because guessing would silently shift events. See
`docs/CRITERIA.md`.
- If a source system can issue explicit transaction version numbers, use that instead of ingestion timestamp.

## Audit semantics

| Field | Meaning |
|---|---|
| `processing_time` | Execution timestamp shared by all rows processed in one run |
| `job_id` | Unique pipeline execution attempt |
| `batch_id` | Logical delivery/batch |
| `file_path` | Physical source path from Spark's `input_file_name()` |
| `file_name` | Basename of source path |
| `record_hash` | Hash of canonical business attributes |
| `created_at` | First insertion time in clean target |
| `updated_at` | Last time business attributes were updated |

`file_path` is captured immediately after read. For a multi-file read, Spark's `input_file_name()` provides
per-row file lineage. The reader currently reads discovered files in deterministic per-file operations to make
manifest accounting straightforward.

Audit fields describe an execution, so they are excluded from `record_hash` and from `quarantine_id`. If
they were included, every re-execution would look like new data.

## Why file manifest and MERGE are both used

The manifest avoids repeatedly reading unchanged files. It is not the correctness mechanism: a job may fail
after writing the clean table but before marking a file processed. On retry, the file is read again, and the
Delta MERGE prevents duplicate business records.

## Quarantine identity

Quarantine is append-safe through a deterministic `quarantine_id` based on source file name, business key,
rejection reasons and a hash of the raw source row. It is written with an insert-only MERGE, so replays add
nothing. A production implementation should consider a durable source record offset/ID when
available and define retention/replay policies.

## Application logging

Stdout is single-line JSON via `shared/logging` (`JsonFormatter` + `configure_logging`).
`event` uses `<stage>.<action>`. This is separate from the Delta `pipeline_execution_log`
and from reconciliation rows. Alerts (`LogAlerter`) share the same stream
(`event=alert.raised`). See `specs/04_OBSERVABILITY.md` and the README logging section.

## Part 2 additions (local)

- Data contract: `contracts/transactions.odcs.yaml` + `shared/data_contract/loader.py`.
- Schema evolution: `shared/ingestion/schema_check.py` maps columns by header name and applies the contract policy.
- Triggers: `make run` (sweep) and `make run-file` (event) share `run_pipeline`; manifest stores `trigger` and `attempts`.
- Orchestration: Apache Airflow 2.9 (`make airflow-up`, profile `airflow`) with DAGs in `src/pipelines/transactions/dags/` (shared factory in `airflow/dags/pipeline_docker.py`) that
  call the pipeline image via `DockerOperator` (sweep at 05:00 SAST, file-landing sensor, SLA at 05:00/06:00).
- Reconciliation: `shared/monitoring/reconciliation.py` writes `reconciliation_log` per file.
- SLA: `make sla-check` / `shared/monitoring/sla.py` with an injectable `--now` clock.
- Alerting: `shared/alerting/alerter.py` (`LogAlerter`; Email/Chat stubs).

AWS topology and assumptions: [`APPROACH.md`](../APPROACH.md).

## Operational extension points

- Replace local file discovery with an object-storage listing and immutable object version/checksum
  (`shared/ingestion/minio_reader.py` stub for source CSV listing; warehouse
  already uses MinIO S3A — see `docs/STUBS.md` and `specs/03_INFRA.md`).
- Wire Email/Chat alerters to SNS; run the PySpark job behind Step Functions.
- For concurrent writers, add orchestration-level concurrency controls and consider Delta transaction
  conflict retries (`S3DynamoDBLogStore` on S3).
- For high-volume streams, consider Structured Streaming with checkpoints and event-time watermarks. This
  batch example deliberately handles late arrivals by discovering newly delivered files, not by relying on
  a streaming watermark.
