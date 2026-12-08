# 00 - Overview

## Purpose

Defines the project context, architecture, working agreement, and how the numbered
specs map to build phases. Read this first, then follow the specs in number order.

## Context

We are building the take-home assignment described in [BRIEF.md](../BRIEF.md): a
local PySpark + Delta transaction pipeline (Part 1), partner delivery and
integration with a runnable local stand-in (Part 2), and a design-only governance
and security answer (Part 3).

Where these specs and the brief differ, the divergences in
[01_BRIEF_ALIGNMENT.md](01_BRIEF_ALIGNMENT.md) are deliberate. Prefer simple,
explainable solutions; flag over-engineering instead of adding it.

The historical prompt that produced these specs is
[prompts/REFINED_PROMPT.md](../prompts/REFINED_PROMPT.md) (superseded; kept for
`AI_USAGE.md`).

## Design principles

- **Idempotent writes over run-once.** Correctness comes from Delta MERGE and
  deterministic identity, not from preventing a second run ([05_PART1_TRANSFORMATION.md](05_PART1_TRANSFORMATION.md)).
- **Contracts as schema truth.** ODCS YAML defines columns, evolution policy, SLA
  and reject rate ([06_CONTRACTS_SCHEMA_EVOLUTION.md](06_CONTRACTS_SCHEMA_EVOLUTION.md)).
- **Gated delivery with evidence.** Each phase ends in a stop gate; raw logs and
  `docs/evidence/PROGRESS.md` record pass and fail.
- **Local runnable, AWS design-only.** Docker Compose + Make execute Parts 1 and 2
  locally. EventBridge / Step Functions appear in diagrams and assumptions only
  ([03_INFRA.md](03_INFRA.md), [APPROACH.md](../APPROACH.md)).
- **Shared platform, self-contained pipelines.** `src/shared/` is reusable;
  `src/pipelines/<name>/` owns medallion jobs, domain rules and DAGs
  ([02_CODING_STANDARDS.md](02_CODING_STANDARDS.md)).

## Architecture

```mermaid
flowchart LR
  Raw["data/raw CSV"] -->|bronze.ingest| Bronze["schema_check + audit"]
  Bronze -->|silver.curate| Silver["validate, late, dedup, MERGE"]
  Silver -->|gold.publish| Gold["transactions_gold Delta"]
```

## Working agreement

- Work phase by phase. After each phase: summary, evidence path, corrections for
  `AI_USAGE.md`.
- Fail fast on missing config. No fallback defaults for required values.
- Do not commit, push or open PRs unless explicitly asked.
- Never weaken tests to pass a gate. Log every verification under `docs/evidence/`.
- Keep `CRITERIA: n.m` markers in sync with [docs/CRITERIA.md](../docs/CRITERIA.md).
- Do not write `AI_USAGE.md` unless the author asks.

## Spec index (build order)

| Spec | Title |
|------|-------|
| [00_OVERVIEW.md](00_OVERVIEW.md) | Overview (this file) |
| [01_BRIEF_ALIGNMENT.md](01_BRIEF_ALIGNMENT.md) | Divergences, checklist, assumptions pointer |
| [02_CODING_STANDARDS.md](02_CODING_STANDARDS.md) | Layout, markers, tests, fail-fast |
| [03_INFRA.md](03_INFRA.md) | Docker Compose, Make, MinIO |
| [04_OBSERVABILITY.md](04_OBSERVABILITY.md) | JSON logging, execution / recon logs, alerts |
| [05_PART1_TRANSFORM.md](05_PART1_TRANSFORM.md) | Criteria 1.1–1.9 |
| [06_CONTRACTS_SCHEMA_EVOLUTION.md](06_CONTRACTS_SCHEMA_EVOLUTION.md) | 2.3, 2.5 |
| [07_TRIGGERS_RECOVERY.md](07_TRIGGERS_RECOVERY.md) | 2.1, 2.2, 2.4, 2.6, 2.7 |
| [08_OPS_RECON_SLA_ALERTING.md](08_OPS_RECON_SLA_ALERTING.md) | 2.8, 2.9, 2.11 |
| [09_ORCHESTRATION_AIRFLOW.md](09_ORCHESTRATION_AIRFLOW.md) | Local Airflow DAGs |
| [10_CICD.md](10_CICD.md) | 2.10 |
| [11_GOVERNANCE_SECURITY.md](11_GOVERNANCE_SECURITY.md) | 3.1–3.9 design-only |
| [12_DOCUMENTATION.md](12_DOCUMENTATION.md) | README, APPROACH, check_docs |

## Spec-to-gate map

| Gate | Specs | Evidence |
|------|-------|----------|
| Gate 0 — Part 1 baseline | [05](05_PART1_TRANSFORM.md) | `docs/evidence/gate-0-attempt-1.log` |
| Gate 1 — criteria renumber | [01](01_BRIEF_ALIGNMENT.md), [05](05_PART1_TRANSFORM.md) | `gate-1-attempt-1.log` |
| Gate 2 — contracts | [06](06_CONTRACTS_SCHEMA_EVOLUTION.md) | `gate-2-attempt-*.log` |
| Gate 3 — triggers / recovery | [07](07_TRIGGERS_RECOVERY.md) | `gate-3-attempt-*.log` |
| Gate 4 — recon / SLA / alert | [08](08_OPS_RECON_SLA_ALERTING.md) | `gate-4-attempt-1.log` |
| Gate 5 — docs (original) | [12](12_DOCUMENTATION.md) | `gate-5-attempt-*.log` |
| Gate 6 — CI/CD | [10](10_CICD.md) | `gate-6-attempt-1.log` |
| Gate 7 — final e2e | all Part 1–2 | `gate-7-attempt-*.log`, `final-e2e.log` |
| Airflow A0–A3 | [09](09_ORCHESTRATION_AIRFLOW.md) | `gate-airflow-*.log` |
| src-split | [02](02_CODING_STANDARDS.md) | `gate-src-split-*.log` |
| colocate-dags | [09](09_ORCHESTRATION_AIRFLOW.md) | `gate-colocate-dags.log` |
| Gate logging | [04](04_OBSERVABILITY.md) | `gate-logging-attempt-*.log` |
| Gate docs-restructure | [12](12_DOCUMENTATION.md), [01](01_BRIEF_ALIGNMENT.md) | `gate-docs-restructure-attempt-*.log` |
| Gate airflow-regression | [09](09_ORCHESTRATION_AIRFLOW.md) | `gate-airflow-regression-attempt-*.log` |

## Source

Reconstructed from `prompts/REFINED_PROMPT.md` and the plan files listed there.
Criteria maps live in [docs/CRITERIA.md](../docs/CRITERIA.md).
