# 02 - Coding standards

## Purpose

Layout, criteria markers, fail-fast config, typing, and tests.

## Brief requirements covered

Source-code quality implied by Parts 1–2; supports all of 1.1–1.9 and 2.1–2.11.

## Decisions

- `src/shared/` owns anything another pipeline could reuse.
- `src/pipelines/<name>/` owns medallion jobs (bronze/silver/gold), domain rules,
  and colocated DAGs. Keep the folder name `pipelines`.
- No compatibility shims or fallback defaults for required config.
- Every implementing module carries a `CRITERIA: n.m` marker.

## Specification

### Layout

```text
src/shared/                 alerting, audit, data_contract, ingestion, monitoring,
                            storage, transformations, utils, logging, config.py
src/pipelines/transactions/ main.py, bronze/, silver/, gold/, domain/, dags/
tests/                      unit/, integration/, airflow/, fixtures/scenarios/
```

### Fail-fast

`shared.config.load_config` and contract loading raise on missing required keys.
No silent defaults for values we expect to exist.

### Markers and docs

`grep -rn "CRITERIA: 1.5" src` must find the implementation. Maps and assumptions
live in [docs/CRITERIA.md](../docs/CRITERIA.md).

### Tests

- Unit tests under `tests/unit/` for validators, timestamps, alerter, logging, SLA,
  reconciliation, schema check, contracts.
- Integration tests under `tests/integration/` for idempotency, triggers, schema
  evolution.
- Airflow tests under `tests/airflow/` (run inside the Airflow image).
- `pyproject.toml` sets `norecursedirs` so the pipeline image does not collect
  `tests/airflow`.

### Runtime

Docker only for the pipeline. Spark, Java and Python live in the image.

### Pre-commit

`.pre-commit-config.yaml` (inspired by github-compliance-monitoring): ruff,
ruff-format, yamllint, mypy on `src/`, and datacontract lint via Docker.
`make lint` runs `pre-commit run --all-files`. Install once with
`pre-commit install`.

## Out of scope

Full mypy strict coverage across every module without third-party import ignores.

## Verification

Gates src-split and colocate-dags; `make test` / `make e2e` / `make lint`. Evidence:
`docs/evidence/gate-src-split-*.log`, `gate-colocate-dags.log`.

## Source

Plans `src_shared_pipelines_split_a722b8a2`, `colocate_pipeline_dags_e5271165`;
prompts 2026-12-03 08:56–10:05.
