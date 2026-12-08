# Refined prompt — PySpark transaction pipeline

> **Superseded.** The single source of truth is now the numbered specs under
> [`specs/`](../specs/). Start at [`specs/00_OVERVIEW.md`](../specs/00_OVERVIEW.md).
> This prompt is kept unchanged below as the historical record for `AI_USAGE.md`.
>
> Reconstructed from [`INITIAL_PROMPT.md`](INITIAL_PROMPT.md) and the Cursor plan
> files `part_2_pipeline_design_be06885d`, `airflow_orchestration_setup_9df5c521`,
> `src_shared_pipelines_split_a722b8a2`, `colocate_pipeline_dags_e5271165`, and
> `structured_json_logging_4c5c3fe1`.

## Context

We are building the take-home described in [`BRIEF.md`](../BRIEF.md): a local
PySpark + Delta pipeline for daily transaction files (Part 1), partner delivery /
integration design with a runnable local stand-in (Part 2), and a design-only
governance and security answer (Part 3).

Read `BRIEF.md` in full before starting. Where this prompt and the brief differ,
this prompt reflects deliberate decisions; call them out rather than silently
picking one.

The author will be questioned on every line. Prefer simple, explainable solutions
over clever or exhaustive ones, and flag over-engineering instead of adding it.

## Working agreement

- Work in gated phases. At the end of each phase, stop and summarise: what was
  built, how it was verified, the evidence file path, and anything corrected.
- Log every verification run into `docs/evidence/` (`PROGRESS.md` + raw tee logs).
- Fail fast on missing config. No fallback defaults for required values.
- Do not commit, push or open PRs unless explicitly asked.
- Do not weaken tests to make a gate pass.
- Docker only; no local venv for the pipeline runtime.
- Do not write `AI_USAGE.md` unless the author asks (drafts are allowed when asked).

## Tech stack

- **Processing:** PySpark 3.5.3, Delta Lake 3.2.1, Python 3.11, Java 17 (local).
- **Containers:** Docker + docker-compose. Make as the single entry point.
- **Orchestration (local):** Apache Airflow 2.9, LocalExecutor, DockerOperator
  against the pipeline image. Compose profile `airflow`.
- **Object storage:** MinIO required for warehouse (bronze NDJSON + silver/gold
  Delta via S3A). CSV landing stand-in remains `data/raw/`; source object listing
  is still a stub. Frozen `bitnamilegacy/minio`; AIStor rejected (licence).
- **Contracts:** ODCS YAML under `contracts/`, read at runtime with PyYAML;
  `datacontract-cli` in CI only.
- **AWS:** design-only (EventBridge, SQS, Step Functions, DynamoDB, SNS).
  Local remains executable PySpark.

## Architecture

```mermaid
flowchart LR
  Raw["data/raw CSV"] -->|bronze.ingest| Bronze["schema_check + audit"]
  Bronze -->|silver.curate| Silver["validate, late, dedup, MERGE"]
  Silver -->|gold.publish| Gold["transactions_gold Delta"]
```

Medallion layout under `src/pipelines/transactions/` (bronze → silver → gold) with
generic libs in `src/shared/`. Criteria markers `CRITERIA: n.m` in implementing code.

### Part 1 (1.1–1.9)

Schema enforcement, invalid record handling / quarantine, business-key dedup on
`transaction_id`, data-type validation, ISO 8601-with-offset → UTC timestamps,
file-checksum incremental processing, Delta MERGE targets, late-arrival annotation
(not a drop rule), and idempotent double-run correctness via manifest + MERGE.

### Part 2 (2.1–2.11)

Event + sweep triggers sharing `run_pipeline`; Airflow DAGs colocated under the
pipeline; ODCS contracts and dbt-style schema evolution; reuse Part 1 for
duplicates; `--reprocess` / `--file`; per-file failure isolation; SLA check at
05:00 / 06:00 Africa/Johannesburg; reconciliation invariants; GitHub Actions
ci/deploy workflows; LogAlerter + Email/Chat stubs.

### Part 3 (3.1–3.9) — design only

Access layers, role-tagged IAM, time-bound elevation, Presidio PII gate with
Anonymised / Masked / Original export options, AI-agent fallback under
self-host/DPA + POPIA, partner contracts with PII tags, secrets store + SSO,
and data-quality controls that point at existing 1.2 / 2.3 / 2.5 / 2.9 code.

## Layout

```text
src/shared/                 Cross-pipeline platform
src/pipelines/transactions/ Medallion jobs + domain + dags
contracts/                  ODCS contracts
config/pipeline.yaml        Runtime settings
airflow/                    Shared Airflow helpers only
docs/                       CRITERIA, DESIGN, STUBS, evidence
specs/                      Build contract (this prompt's successor)
prompts/                    Historical prompts
```

Keep the name `src/pipelines/` as-is.

## Logging

Single-line JSON on stdout:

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

`event` uses `<stage>.<action>`. Human summary strings in `message` must keep
e2e grep substrings (`SUCCESS job_id=`, `files=0`, `SLA status=`).

## Divergences from the brief / author notes

- **AWS.** Design mapping only; local is Docker Compose + Airflow.
- **Part 3.** Design-only documentation; no runnable PII gate in this repo.
- **Public GitHub.** Out of scope until the folder is a git repo and the author asks.
- **Alerting.** LogAlerter locally; email/chat stubs.

Intentional (not divergences): Delta warehouse on MinIO; ODCS; Make/evidence gates;
medallion; colocated DAGs; JSON logging. Partner landing in diagrams; local stand-in
`data/raw/`.

## Sources

| Section | Plan / artefact |
|---|---|
| Part 2 gated build | `part_2_pipeline_design_be06885d.plan.md` |
| Airflow | `airflow_orchestration_setup_9df5c521.plan.md` |
| Shared / pipelines | `src_shared_pipelines_split_a722b8a2.plan.md` |
| DAG colocation | `colocate_pipeline_dags_e5271165.plan.md` |
| JSON logging | `structured_json_logging_4c5c3fe1.plan.md` |
| Verbatim prompts | [`INITIAL_PROMPT.md`](INITIAL_PROMPT.md) |
| Brief | [`BRIEF.md`](../BRIEF.md) |
