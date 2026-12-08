# 01 - Brief alignment

## Purpose

Records every deliberate difference from [BRIEF.md](../BRIEF.md), points at the
assumptions in CRITERIA.md, and provides a conformance checklist. If a new
difference appears while building, add it here instead of silently choosing.

## Brief requirements covered

All of 1.1–1.9, 2.1–2.11, 3.1–3.9 (as the index of what must be either satisfied
or listed under Divergences).

## Decisions

- Assumptions G1–G12 and per-criterion assumptions stay in
  [docs/CRITERIA.md](../docs/CRITERIA.md) (single source; not duplicated here).
- Divergences must also appear in `README.md` and `APPROACH.md`.
- Part 3 is design-only; runnable PII controls are out of scope for this repo.
- **Write target.** Clean / quarantine / gold are Delta (brief 1.7). Airflow uses
  Postgres only as its metadata database. Spec: [05_PART1_TRANSFORM.md](05_PART1_TRANSFORM.md).
- **MinIO medallion warehouse.** Bronze lands as one NDJSON object per source file
  under `dataset=transaction/year=/month=/day=/`; silver/gold/ops are Delta on
  MinIO via Spark S3A. Partner landing is design-shown as a landing zone; the
  local stand-in is mounted `data/raw/` (source object listing remains a stub —
  [docs/STUBS.md](../docs/STUBS.md)). Spec: [03_INFRA.md](03_INFRA.md).
- **Intentional platform choices** beyond the brief wording: ODCS contracts, Make
  and gated evidence logs, medallion layout, colocated Airflow DAGs, structured
  JSON logging, pre-commit / local CI parity, MinIO as S3 stand-in. AWS design
  concepts are intended to translate to Databricks-native services where needed
  ([APPROACH.md](../APPROACH.md)).

## Specification

### Divergences from the brief / author notes

- **Public GitHub (author note B3).** Full public repo push is deferred until the
  folder is a git repo and the author explicitly asks. Spec: [12_DOCUMENTATION.md](12_DOCUMENTATION.md).
- **AWS services.** Author note B8 asks for AWS-named design. Local runtime stays
  Docker Compose; EventBridge / SQS / Step Functions / DynamoDB / SNS are
  design-only (per-criterion AWS column in [APPROACH.md](../APPROACH.md)). Specs:
  [07](07_TRIGGERS_RECOVERY.md), [09](09_ORCHESTRATION_AIRFLOW.md).
- **Airflow version.** Local Airflow is **2.9** (not 3.x). Spec: [09_ORCHESTRATION_AIRFLOW.md](09_ORCHESTRATION_AIRFLOW.md).
- **Alerting channels.** Brief 2.11 asks for alerting. Local default is
  `LogAlerter`; Email/Chat raise `NotImplementedError` (stubs). Spec:
  [08_OPS_RECON_SLA_ALERTING.md](08_OPS_RECON_SLA_ALERTING.md).
- **Part 3 (governance).** Brief Part 3 is answered as design documentation and
  criteria 3.1–3.9; no runnable Presidio gate in this repo. Spec:
  [11_GOVERNANCE_SECURITY.md](11_GOVERNANCE_SECURITY.md).

### Assumptions pointer

See [docs/CRITERIA.md](../docs/CRITERIA.md#assumptions) for G1–G12 and every
per-criterion assumption (including Part 3).

### Brief conformance checklist

Before declaring the docs-restructure gate done, check each item and note where
it is satisfied. Anything not satisfied must appear in Divergences above.

### Part 1

| Item | ID | Satisfied by |
|---|---|---|
| Schema enforcement | 1.1 | [05](05_PART1_TRANSFORM.md), `domain/schema.py`, `domain/reader.py` |
| Invalid record handling | 1.2 | [05](05_PART1_TRANSFORM.md), `RuleValidator`, quarantine MERGE |
| Duplicate removal (business key) | 1.3 | [05](05_PART1_TRANSFORM.md), `Deduplicator`, MERGE keys |
| Data-type validation | 1.4 | [05](05_PART1_TRANSFORM.md), domain rules |
| Timestamp standardisation | 1.5 | [05](05_PART1_TRANSFORM.md), `timestamps.py` |
| Incremental processing | 1.6 | [05](05_PART1_TRANSFORM.md), `FileManifest` |
| Writing to a Delta target | 1.7 | [05](05_PART1_TRANSFORM.md), `DeltaWriter` |
| Late-arriving data | 1.8 | [05](05_PART1_TRANSFORM.md), `LateArrivalAnnotator` |
| Executed twice | 1.9 | [05](05_PART1_TRANSFORM.md), idempotency tests |
| Author note: Make / Docker / data dir | — | [03](03_INFRA.md), `data/raw`, Makefile |
| Author note: stack / public share | — | PySpark + Delta (1.7) + Compose; public GitHub **deferred** |

### Part 2

| Item | ID | Satisfied by |
|---|---|---|
| Ingestion mechanism | 2.1 | [07](07_TRIGGERS_RECOVERY.md), sweep + event |
| File detection/orchestration | 2.2 | [07](07_TRIGGERS_RECOVERY.md), [09](09_ORCHESTRATION_AIRFLOW.md); AWS design |
| Schema evolution | 2.3 | [06](06_CONTRACTS_SCHEMA_EVOLUTION.md) |
| Duplicate detection | 2.4 | Reuses 1.3 / 1.6 / 1.9 |
| Data contracts | 2.5 | [06](06_CONTRACTS_SCHEMA_EVOLUTION.md) |
| Reprocessing | 2.6 | [07](07_TRIGGERS_RECOVERY.md), `--reprocess` / `--file` |
| Failure recovery | 2.7 | [07](07_TRIGGERS_RECOVERY.md), per-file isolation |
| SLA monitoring | 2.8 | [08](08_OPS_RECON_SLA_ALERTING.md); author note B7 event-driven + 06:00 alert |
| Reconciliation | 2.9 | [08](08_OPS_RECON_SLA_ALERTING.md) |
| CI/CD | 2.10 | [10](10_CICD.md) |
| Alerting | 2.11 | [08](08_OPS_RECON_SLA_ALERTING.md); stubs for email/chat |
| Author note B8: AWS-named design | — | [APPROACH.md](../APPROACH.md) per-criterion AWS column |

### Part 3

| Item | ID | Satisfied by |
|---|---|---|
| Data access layers | 3.1 | [11](11_GOVERNANCE_SECURITY.md); `docs/images/data-access-layers.png` |
| Role-based IAM with PII tags | 3.2 | [11](11_GOVERNANCE_SECURITY.md) design |
| Time-bound elevated access | 3.3 | [11](11_GOVERNANCE_SECURITY.md) design |
| Deterministic PII gate | 3.4 | [11](11_GOVERNANCE_SECURITY.md) design; **no runnable gate** |
| Export options + audit | 3.5 | [11](11_GOVERNANCE_SECURITY.md) design |
| AI-agent fallback | 3.6 | [11](11_GOVERNANCE_SECURITY.md) design |
| Partner contracts with PII tags | 3.7 | [11](11_GOVERNANCE_SECURITY.md) design; local ODCS is the pattern |
| Secrets store + SSO | 3.8 | [11](11_GOVERNANCE_SECURITY.md) design; [docs/STUBS.md](../docs/STUBS.md) |
| Data-quality controls | 3.9 | Points at implemented 1.2 / 2.3 / 2.5 / 2.9 |

## Out of scope

A runnable Presidio gate, or pushing a public GitHub repo without an explicit ask.

## Verification

Gate docs-restructure: walk this checklist; every row is PASS or a divergence
link. Evidence: `docs/evidence/gate-docs-restructure-attempt-*.log`.

## Source

[BRIEF.md](../BRIEF.md); author notes B3/B7/B8/B12; plan
`part_2_pipeline_design_be06885d`.
