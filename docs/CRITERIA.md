# Assessment criteria map

Part 1 requirements use IDs `1.1`–`1.9`. Part 2 requirements use IDs `2.1`–`2.11`.
Part 3 (governance) uses IDs `3.1`–`3.9` and is **design-only**. The same ID appears as a
`CRITERIA: n.m` marker in the docstring or comment of the code that implements it (Parts 1–2), so
`grep -rn "CRITERIA: 1.5" src` finds the implementation of any criterion.
Build specs: [`specs/`](../specs/). Brief: [`BRIEF.md`](../BRIEF.md).

## Part 1 map (1.1–1.9)

| ID | Criterion | Where it is implemented | Proven by | Spec |
|---|---|---|---|---|
| 1.1 | Schema enforcement | `pipelines/transactions/domain/schema.py` (`SOURCE_SCHEMA`), `pipelines/transactions/domain/reader.py` (`read_file`) | `test_malformed_csv_row_is_quarantined_not_dropped` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.2 | Invalid record handling | `shared/transformations/validation.py` (`RuleValidator`), `pipelines/transactions/domain/rules.py`, `shared/storage/delta_writer.py` (`merge_insert_only`) | `tests/unit/test_validation.py`, `test_first_run_produces_expected_clean_and_quarantine` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.3 | Duplicate removal using a defined business key | `pipelines/transactions/domain/schema.py` (`BUSINESS_KEY = transaction_id`), `shared/transformations/deduplication.py`, MERGE keys in `shared/storage/delta_writer.py` | `test_first_run_produces_expected_clean_and_quarantine` (TXN013, TXN002) | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.4 | Data-type validation | `pipelines/transactions/domain/rules.py` + `shared/transformations/validation.py` (`try_cast` to `DECIMAL(18,2)`, timestamp parse, currency length) | `tests/unit/test_validation.py` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.5 | Timestamp standardisation (ISO 8601 with offset, to UTC) | `shared/transformations/timestamps.py` (`ISO_8601_PATTERN`, `standardise_timestamp`), applied via domain rules | `tests/unit/test_timestamps.py` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.6 | Incremental processing | `shared/storage/manifest.py` (`FileManifest`), `pipelines/transactions/main.py` (`eligible` files) | `test_running_twice_changes_nothing` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.7 | Writing to a Delta target | `shared/storage/delta_writer.py` (`merge`, `merge_insert_only`); silver/gold jobs | all integration tests | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.8 | Handling late-arriving data | `shared/transformations/late_arrivals.py`, version order `NEWER_VERSION` in `pipelines/transactions/domain/schema.py` | `test_late_stale_version_does_not_overwrite_but_late_newer_version_does`, `test_late_arriving_new_key_with_old_event_is_inserted`, `test_result_does_not_depend_on_file_arrival_order` | [05](../specs/05_PART1_TRANSFORM.md) |
| 1.9 | Pipeline accidentally executed twice | See below | `tests/integration/test_idempotency.py` | [05](../specs/05_PART1_TRANSFORM.md) |

Supporting code: `shared/audit/audit_columns.py` (lineage), `shared/monitoring/execution_logger.py` (run log),
`shared/transformations/hashing.py` (stable content hash), `pipelines/transactions/main.py` (`run_pipeline` bronze→silver→gold).

## Part 2 map (2.1–2.11)

Part 2 is design-backed and implemented locally on top of Part 1. AWS services named in the design are
design-only; the local code stays on Docker Compose + MinIO S3A warehouse (bronze NDJSON /
silver/gold Delta). CSV input remains `data/raw/`. See [`APPROACH.md`](../APPROACH.md).

| ID | Criterion | Where it is implemented | Proven by | Spec |
|---|---|---|---|---|
| 2.1 | Ingestion mechanism (scheduled + event) | `pipelines/transactions/main.py` (`make run` / `make run-file`); Airflow DAGs `transaction_sweep`, `transaction_file_ingest`; AWS design: Transfer/S3 + EventBridge | trigger-order tests; `make airflow-e2e` | [07](../specs/07_TRIGGERS_RECOVERY.md) |
| 2.2 | File detection / orchestration | `src/pipelines/transactions/dags/` + shared `airflow/dags/pipeline_docker.py` → same `run_pipeline`; AWS design: EventBridge, SQS, Step Functions | `tests/airflow/*`; `make airflow-test` / `airflow-e2e` | [07](../specs/07_TRIGGERS_RECOVERY.md), [09](../specs/09_ORCHESTRATION_AIRFLOW.md) |
| 2.3 | Schema evolution | `contracts/transactions.odcs.yaml`, `shared/ingestion/schema_check.py` | evolution unit/integration tests | [06](../specs/06_CONTRACTS_SCHEMA_EVOLUTION.md) |
| 2.4 | Duplicate detection | Reuses 1.3 + 1.6 + 1.9; manifest attempts/trigger | existing idempotency + trigger tests | [07](../specs/07_TRIGGERS_RECOVERY.md) |
| 2.5 | Data contracts | `contracts/transactions.odcs.yaml`, `shared/data_contract/loader.py` | contract unit tests | [06](../specs/06_CONTRACTS_SCHEMA_EVOLUTION.md) |
| 2.6 | Reprocessing | `--reprocess`, `--file`; design: Delta `RESTORE` | existing replay tests | [07](../specs/07_TRIGGERS_RECOVERY.md) |
| 2.7 | Failure recovery | per-file isolation, `FAILED` + attempts, `max_attempts` | failure-isolation tests | [07](../specs/07_TRIGGERS_RECOVERY.md) |
| 2.8 | SLA monitoring | `shared/monitoring/sla.py`, `make sla-check`, Airflow DAG `transaction_sla_check` | SLA unit tests; `airflow dags test transaction_sla_check` | [08](../specs/08_OPS_RECON_SLA_ALERTING.md) |
| 2.9 | Reconciliation | `shared/monitoring/reconciliation.py`, `reconciliation_log` | reconciliation tests | [08](../specs/08_OPS_RECON_SLA_ALERTING.md) |
| 2.10 | CI/CD | `.github/workflows/ci.yml`, `deploy.yml` | workflows parse; CI commands run locally | [10](../specs/10_CICD.md) |
| 2.11 | Alerting | `shared/alerting/alerter.py` (`LogAlerter` + stubs) | alerter unit tests | [08](../specs/08_OPS_RECON_SLA_ALERTING.md) |

## Part 3 map (3.1–3.9) — design only

Part 3 answers the brief’s governance / security question. There is **no runnable PII gate**
in this repository; see [`APPROACH.md`](../APPROACH.md) and [`docs/STUBS.md`](STUBS.md) item 8.
Data access layers: [`docs/images/data-access-layers.png`](images/data-access-layers.png).

Presidio SA recognisers (merged): [PR #2069 — nine SA predefined recognizers](https://github.com/data-privacy-stack/presidio/pull/2069); [PR #2064 — ZA ID number](https://github.com/data-privacy-stack/presidio/pull/2064).

| ID | Criterion | Where it is addressed | Proven by | Spec |
|---|---|---|---|---|
| 3.1 | Data access layers | `APPROACH.md` Part 3; `docs/images/data-access-layers.png` | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.2 | Role-based IAM with PII tags | `APPROACH.md` Part 3 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.3 | Time-bound elevated access | `APPROACH.md` Part 3 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.4 | Deterministic PII gate (Presidio) | `APPROACH.md` Part 3; STUBS §8 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.5 | Export options + audit log | `APPROACH.md` Part 3 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.6 | AI-agent fallback (self-host / DPA, POPIA) | `APPROACH.md` Part 3 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.7 | Partner sharing via data contracts | `APPROACH.md` Part 3; local ODCS is the pattern (`contracts/`) | design review + 2.5 | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.8 | Secrets store and SSO attribution | `APPROACH.md` Part 3; STUBS §3 | design review | [11](../specs/11_GOVERNANCE_SECURITY.md) |
| 3.9 | Data-quality controls | Implemented via 1.2 / 2.3 / 2.5 / 2.9 | existing tests | [11](../specs/11_GOVERNANCE_SECURITY.md) |

## Assumptions

Each assumption says what the implementation relies on and what to revisit if it turns out to be false.
Items marked **Gap** are known weaknesses the code does not currently defend against.

### General assumptions (apply to every criterion)

| # | Assumption | If it is false |
|---|---|---|
| G1 | **Batch, not streaming.** Data arrives as CSV files dropped into one directory; each run processes the files it has not seen. | Move to Structured Streaming with checkpoints and event-time watermarks (see `docs/DESIGN.md`). |
| G2 | **One source system, one record type** (`source_system=demo_transactions`). No per-source schemas or key namespaces. | Add `source_system` to the business key and per-source schemas/contracts. |
| G3 | **Small volume, single node.** Spark runs as `local[*]`; per-file `count()`, driver-side checksums and driver-side manifest reads are acceptable. | Remove the driver-side steps, partition the Delta tables, and move to a cluster. |
| G4 | **Files are immutable once delivered.** A changed file is a new file (new checksum) and is reprocessed in full. | Use object-store versioning/ETags and a per-object delivery contract. |
| G5 | **The pipeline owns the Delta tables.** Nobody edits them outside the pipeline; the clean table is "current state" (one row per business key), not an append-only history. | Add Delta change-data-feed or a history table if audit of every version is required. |
| G6 | **Source timestamps are trustworthy.** `ingestion_timestamp` is assigned by the source when it produced that version of the record; it is not our receive time. It is used as the version number. | Use an explicit version/sequence number from the source if one can be provided. |
| G7 | **Local Docker runtime.** Spark 3.5.3 and Delta 3.2.1 as pinned; Delta + Hadoop AWS jars are fetched at first Spark start (ivy volume caches them). Warehouse is MinIO S3A; CSV source listing from S3 remains a stub (`docs/STUBS.md`). | Bake jars into the image for offline/CI use; read partner CSVs from S3. |
| G8 | **No security or privacy requirements** are modelled (no PII masking, encryption, access control or secret management; see `docs/STUBS.md`). `customer_id` is treated as an opaque string. | Add column-level controls and a secret manager before real data is used. |
| G9 | **Failures are retried by re-running the same command.** Per-file failures are recorded `FAILED` with an attempt count; other files continue (2.7). Nothing resumes mid-file. | Add orchestrator backoff / DLQ (AWS design). |
| G10 | **The execution log records attempts, not state.** `pipeline_execution_log` appends one row per run (including no-op runs); it is intentionally not idempotent. Only the clean, quarantine and manifest tables carry the idempotency guarantee. | n/a (by design). |
| G11 | **Python/Spark config is correct for the environment.** The Docker image is built from the checked-in `Dockerfile`; `config/pipeline.yaml` and `contracts/transactions.odcs.yaml` are present and valid (missing keys fail fast, there are no silent defaults). | n/a |
| G12 | **AWS is design-only.** EventBridge, SQS, Step Functions, DynamoDB and SNS appear in `APPROACH.md` only. Local runtime stays Spark 3.5.3 / Delta 3.2.1 / Python 3.11. | Re-run tests on the target AWS compute runtime before a real deploy. |
| G13 | **Part 3 is design-only.** No Presidio runtime, elevate API, or partner IAM wiring in this repo. | Implement behind a dedicated service boundary before production PII. |

### Assumptions per criterion

| ID | Assumptions | If it is false |
|---|---|---|
| 1.1 Schema enforcement | The file is UTF-8, comma-delimited CSV with a header row. Headers are checked by name against the data contract (`schema_check`) before any write; the read schema is built in header order so cells map to the right names. Extra or missing trailing fields on a row are still caught (`MALFORMED_RECORD`). | Tighten evolution policy (`on_new_column: fail`) if additive columns must be rejected. |
| 1.2 Invalid record handling | Bad rows must never stop the run or disappear: they are quarantined with every failed reason and their raw values. If a file's reject share reaches the contract `max_reject_rate`, the file fails before writing. Quarantine retention/replay from quarantine is out of scope. A rejected row is not retried automatically: the source must send a corrected record (with a newer `ingestion_timestamp`). | Add a replay path from quarantine. |
| 1.3 Duplicate removal using a defined business key | `transaction_id` is the business key, unique per transaction across all files, **compared exactly as sent** (case-sensitive, not trimmed, so `TXN1` and ` TXN1` are different keys). Records sharing a key are versions of one transaction; the highest `(ingestion_timestamp, record_hash)` is the truth and replaces the older one whole (no field-level merge). Equal timestamps with different content are resolved deterministically by hash, which is stable but not necessarily "latest". Duplicate losers inside a batch are quarantined; an older version that loses to the target in the MERGE is ignored without a quarantine row. | Normalise the key (trim/case) in the validator, or switch the version column to a source sequence number. |
| 1.4 Data-type validation | Amount uses `.` as the decimal separator with no thousands separators or currency symbols. It is cast to `DECIMAL(18,2)`: values with more than two decimal places are **rounded, not rejected**. Amounts must be strictly positive: refunds and reversals are assumed to arrive as separate positive records distinguished by `transaction_status`, not as negative amounts. `currency` must be exactly 3 characters (uppercased); it is **not** checked against the ISO 4217 list. `transaction_status` is free text (trimmed, uppercased, not validated against an allowed set). | Add an ISO 4217 lookup, a status allow-list, or a stricter scale check as needed. |
| 1.5 Timestamp standardisation | Both timestamps follow the contract in the next section: ISO 8601 with an explicit offset. A producer that sends local time without an offset is a contract violation to fix at source; those rows are quarantined, never assumed to be UTC. Precision is microseconds. The output is a UTC instant; the original offset is not preserved. | If the offset must be kept for reporting, store the raw text alongside the standardised value. |
| 1.6 Incremental processing | The unit of increment is a whole file in one directory (`*.csv`, not recursive). "New" means "content checksum not yet recorded as `SUCCESS`" (so byte-identical content under a new name is skipped, which is safe because replaying it would be a no-op). Checksums are computed on the driver, so files are assumed small and on a local/mounted filesystem. Processed files stay where they are; nothing is moved or deleted. | Use object listing with ETag/version IDs for S3-style storage (`shared/ingestion/minio_reader.py` stub). |
| 1.7 Delta target | The clean table holds the current version of each transaction, with `created_at` (first insert) and `updated_at` (last real change). Tables are unpartitioned (small data). Additive schema changes are tolerated by `autoMerge`; type changes and removals are not. Writes go through MERGE only. | Partition by event date and add compaction/`OPTIMIZE` at volume. |
| 1.8 Late-arriving data | "Late" means a record is delivered after the time its event happened, in a later file than the one it logically belongs to. **Any** amount of lateness is accepted and processed; nothing is dropped. `is_late_arrival` flags records ingested more than `allowed_lateness_days` (3, configurable) after their event; it is an annotation, not a rule, and does not change processing. Late corrections are recognised by a newer `ingestion_timestamp` (G6). There are no downstream aggregates or snapshots that need recomputing when late data lands. | If downstream aggregates exist, add a re-aggregation trigger for the affected event dates. |
| 1.9 Executed twice | Runs are normally sequential (accidental duplicates, retries, re-triggers). Overlapping runs are not prevented but are safe for correctness (a conflicting commit fails and can be retried); see `docs/STUBS.md` item 5. The clean, quarantine and manifest tables are separate Delta tables, so there is **no cross-table atomicity**: a crash can leave the data written but the manifest not, which the design tolerates by being idempotent. The guarantee covers the clean and quarantine tables, not the execution log (G10). | Add scheduler-level single-flight and retry-on-conflict. |
| 2.1 Ingestion mechanism | Locally, files land in `data/raw`. Sweep and event triggers both call `run_pipeline` (Make or Airflow). Partner delivery channel on AWS is design-only. | Wire S3 landing + Transfer Family. |
| 2.2 File detection / orchestration | Local Airflow (LocalExecutor) schedules DAGs; Docker socket required for DockerOperator. AWS EventBridge/SQS/Step Functions remain design-only. | Deploy EventBridge / SQS / Step Functions as in the architecture diagram. |
| 2.3 Schema evolution | Policy lives in the contract (`on_missing_required_column`, `on_new_column`, …). New columns are strings, excluded from `record_hash`. | Change policy in the contract; no code change required for the common cases. |
| 2.4 Duplicate detection | Reuses 1.3 / 1.6 / 1.9. Manifest attempts/trigger label deliveries. | DynamoDB conditional claim in the AWS design. |
| 2.5 Data contracts | One ODCS file per dataset under `contracts/`. Runtime uses PyYAML; `datacontract-cli` is CI-only. | Add more datasets as additional ODCS files. |
| 2.6 Reprocessing | `--reprocess` and `--file` replays; MERGE absorbs them. Bad-data rollback via Delta `RESTORE` is documented, not automated. | Automate restore runbooks. |
| 2.7 Failure recovery | One bad file is `FAILED` with attempts; others continue; process exits non-zero. At `max_attempts` the file is skipped and alerted. | SQS DLQ + Step Functions retry/backoff. |
| 2.8 SLA monitoring | Deadline 06:00 and early warning 05:00 in `Africa/Johannesburg` from the contract. Clock is injectable for tests. | EventBridge schedule + CloudWatch alarms. |
| 2.9 Reconciliation | Per SUCCESS file: `read = winners+invalid+dupes` and `winners = inserted+updated+unchanged`. | Same checks inside the PySpark job; publish metrics. |
| 2.10 CI/CD | `ci.yml` is locally runnable; `deploy.yml` is not executed here (no AWS account). | Wire OIDC role and Terraform folder. |
| 2.11 Alerting | `LogAlerter` is the local default. Email/Chat raise "not implemented". Routing keys exist in config. | SNS subscriptions for provider and owner. |
| 3.1 Data access layers | Documented layers match how data actually moves (landing → quality → PII gate → consumption). | Redraw if a new consumption path bypasses the gate. |
| 3.2 Role-based IAM with PII tags | Job roles and PII tags are the same vocabulary across platforms. | Per-system role forks create gaps; keep a central catalogue. |
| 3.3 Time-bound elevated access | Elevate is temporary and audited; standing PII access is the exception. | Standing grants for “ops convenience” defeat the control. |
| 3.4 Deterministic PII gate | Presidio (+ SA recognisers) catches known structured PII; free text is incomplete. | Pair with 3.6; do not claim 100% recall on unstructured text. |
| 3.5 Export options + audit | Every share records Anonymised / Masked / Original. | Unsigned exports outside the gate are a compliance incident. |
| 3.6 AI-agent fallback | Agent is self-hosted or under a DPA; prompts/outputs stay in the trust boundary. | Sending PII to an unvetted SaaS model breaks POPIA controls. |
| 3.7 Partner contracts with PII tags | Contract fields and tags are agreed before share; deterministic. | Ad-hoc CSV extracts bypass the contract. |
| 3.8 Secrets store and SSO | Automation uses the secret store; humans use SSO (no shared service accounts for queries). | Long-lived keys in developer laptops defeat attribution. |
| 3.9 Data-quality controls | Local pipeline quality (1.2 / 2.3 / 2.5 / 2.9) is the implemented slice. | Governance without enforceable quality still ships bad data. |

## 1.5 timestamp contract

Both source timestamps (`transaction_timestamp`, `ingestion_timestamp`) must be **ISO 8601 with an
explicit UTC offset**:

```text
YYYY-MM-DDThh:mm:ss[.ffffff](Z|+hh:mm|-hh:mm)
e.g. 2026-12-01T20:45:00+02:00      (the same instant as 2026-12-01T18:45:00Z)
```

`standardise_timestamp` (`shared/transformations/timestamps.py`) is the one function that enforces this and it is
applied by the validator. Accepted values become a Spark `TIMESTAMP`, an absolute instant stored in UTC.
Everything else becomes NULL and the row is quarantined as `INVALID_TRANSACTION_TIMESTAMP` or
`INVALID_INGESTION_TIMESTAMP` with its raw text preserved. Nothing is guessed or repaired.

| Input | Result |
|---|---|
| `2026-12-01T20:45:00+02:00` | accepted, `2026-12-01 18:45:00` UTC |
| `2026-12-01T18:45:00Z`, `...00.250Z` | accepted |
| `2026-12-01T20:45:00` (no offset) | rejected: ambiguous; assuming UTC could shift events by hours |
| `2026-12-01 20:45:00+02:00` (no `T`), `2026-12-01` (date only), `01/12/2026`, `+0200`, padded text | rejected |
| `2026-13-45T00:00:00Z` (right shape, impossible date), blank, NULL | rejected |

Because the offset is mandatory, the result does not depend on the Spark session time zone or the machine
(proved by `test_result_does_not_depend_on_session_timezone`). If a source sends zoneless local times,
that is a contract change to agree with the producer, not something to fix silently in the pipeline.

## 1.1-1.8 in one pass (what happens to a row)

1. **1.1** The CSV is read with an explicit, all-string schema. Rows the parser cannot fit go to
   `_corrupt_record`.
2. **1.4 / 1.5 / 1.2** The validator casts amount to `DECIMAL(18,2)`, enforces ISO 8601-with-offset on both
   timestamps and converts them to UTC with `standardise_timestamp`, and collects every failed check into `rejection_reason`. Failing rows are
   quarantined with their raw values.
3. **1.3** Valid rows are ranked per `transaction_id` by `(ingestion_timestamp, record_hash)`; the winner
   continues, losers are quarantined as `DUPLICATE_BUSINESS_KEY`.
4. **1.8** Each winner is flagged `is_late_arrival` (ingested more than N days after the event). Nothing is
   dropped for being late.
5. **1.7** Winners are MERGEd into `transactions_clean` on `transaction_id`; rejects are MERGEd into
   `transactions_quarantine` on `quarantine_id`.
6. **1.6** Only then is the file's checksum recorded in the manifest, so later runs skip it.

## 1.9: "If today's pipeline is accidentally executed twice, how do you guarantee the target remains correct?"

**Answer: correctness comes from the target writes being idempotent, not from the pipeline running once.**
The file manifest only avoids wasted work. There are three independent layers, and the guarantee holds
even if the first is bypassed.

| Layer | What it does | Fails safe because |
|---|---|---|
| 1. File manifest (`FileManifest`) | Skips files whose SHA-256 is already recorded as `SUCCESS`. | It is an optimisation. If it is missing or stale, layers 2 and 3 still hold. |
| 2. Deterministic, content-based identity | `transaction_id` is the key of the clean table; `quarantine_id = sha256(file_name, key, reasons, record_hash)` is the key of the quarantine table. `record_hash` covers business content only, never `job_id` or `processing_time`. | The same input row always produces the same identity, however many times it is processed. |
| 3. Idempotent MERGE (`DeltaWriter`) | Clean: update only if the incoming version is strictly newer under `(ingestion_timestamp, record_hash)`, insert if absent. Quarantine: insert-only. Neither table is ever overwritten or blindly appended. | A replay finds an equal version, so `NEWER_VERSION` is false and nothing changes, including `created_at` and `updated_at`. |

Failure windows:

- **Second run after success:** the manifest skips every file; zero writes.
- **Forced replay (`--reprocess`) or lost manifest:** files are re-read; every MERGE is a no-op.
- **Crash after the Delta writes, before the manifest write:** the file looks unprocessed, so the retry
  re-reads it and the MERGE absorbs it. The manifest is deliberately written last for this reason.
- **Two overlapping runs:** the targets are only ever changed through MERGE and never created with
  `overwrite`, so concurrent runs cannot wipe or duplicate data. Delta's optimistic concurrency makes one
  of two conflicting commits fail with a concurrent-modification error; that run can simply be retried.
  The cost is a failed run, not an incorrect table. See `docs/STUBS.md` item 5 for what is not built
  (scheduler-level single-flight).
- **Out-of-order delivery:** the version order is the same in the deduplicator and the MERGE, so the
  final table does not depend on which file is processed first.

Known, deliberate limits: `batch_id` is a run-date label and not an idempotency key; a source that
re-sends a *different* version of a row with the *same* `ingestion_timestamp` is resolved by
`record_hash` (deterministic, but not necessarily "latest"). If the source can supply an explicit version
number, use it in place of `ingestion_timestamp`.

Tests that prove it (`tests/integration/test_idempotency.py`): they snapshot the whole clean and
quarantine tables, including `created_at`/`updated_at`, and compare before and after:
`test_running_twice_changes_nothing`, `test_forced_replay_changes_nothing`,
`test_crash_after_data_write_before_manifest_is_safe`,
`test_result_does_not_depend_on_file_arrival_order`.

Run them: `make test`. See the behaviour by hand: `make run-twice`, `make replay`, `make inspect`.
