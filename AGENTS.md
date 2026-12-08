# AGENTS.md

Context for AI coding tools working on this repository.

## Project

Local PySpark + Delta transaction pipeline (Part 1), partner delivery / integration
with runnable Airflow stand-ins (Part 2), and design-only governance / security
(Part 3). Specs in `specs/` are the build contract; `BRIEF.md` is the assignment.
Deliberate brief divergences live in `specs/01_BRIEF_ALIGNMENT.md`.
Criterion → code → test maps live in `docs/CRITERIA.md` (IDs 1.1–1.9, 2.1–2.11, 3.1–3.9).

## Non-negotiables

- Do not commit, push, or open PRs unless explicitly asked.
- Fail fast on missing config/env. No fallback defaults for required values.
- Docker only for the pipeline runtime (no local venv requirement).
- Never weaken, skip or delete a test to make a gate pass.
- Log every verification run under `docs/evidence/` (raw tee + `PROGRESS.md` entry).
- Keep `CRITERIA: n.m` markers in sync with `docs/CRITERIA.md`.
- Keep the folder name `src/pipelines/` as-is.
- Do not write `AI_USAGE.md` unless the author asks (drafts are allowed when asked).
- Part 3 is design-only; do not silently implement a Presidio gate.

## Stack

- PySpark 3.5.3, Delta 3.2.1, Python 3.11, Java 17
- Airflow 2.9 LocalExecutor (compose profile `airflow`), DockerOperator → pipeline image
- ODCS contracts + PyYAML runtime; `datacontract-cli` in CI
- MinIO required for warehouse (bronze NDJSON + silver/gold Delta via S3A; CSV input still `data/raw/`)

## Layout

- `src/shared/` — cross-pipeline platform (transforms, Delta writer, contracts, logging, ops).
- `src/pipelines/transactions/` — medallion jobs + domain + colocated DAGs.
- `airflow/` — shared Airflow helpers only (`pipeline_docker.py`).
- `specs/` — implementation specs; `prompts/` — historical prompts.

## Commands

- `make up` / `make down` / `make clean`
- `make run` / `make run-file` / `make run-twice` / `make replay`
- `make test` / `make e2e` / `make sla-check` / `make inspect`
- `make airflow-up` / `make airflow-test` / `make airflow-e2e`
- `python3 scripts/check_docs.py`
