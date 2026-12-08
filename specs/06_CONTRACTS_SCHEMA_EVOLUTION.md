# 06 - Contracts and schema evolution

## Purpose

ODCS data contract and header-level schema evolution policy.

## Brief requirements covered

2.3, 2.5.

## Decisions

- One ODCS file: `contracts/transactions.odcs.yaml`.
- Runtime loader: PyYAML (`shared/data_contract/loader.py`). `datacontract-cli`
  is CI-only (`lint` / `breaking`).
- Evolution policy (dbt-style) lives in the contract: fail on missing required;
  append / alert on new columns; optional columns null-filled.
- Reject-rate limit in contract `customProperties.max_reject_rate`.

## Specification

- `shared/ingestion/schema_check.py` maps CSV headers by name to the contract
  schema before any write.
- New columns are strings and excluded from `record_hash` when
  `on_new_column: append`.
- `SOURCE_SCHEMA` in domain must agree with the contract (tested).

## Out of scope

Remote schema registry; human approval workflow for breaking changes.

## Verification

Gate 2; evolution unit/integration tests; `datacontract lint` when available.
Evidence: `docs/evidence/gate-2-attempt-*.log`.

## Source

Plan `part_2_pipeline_design_be06885d` Phase 2; prompt 2026-12-02 12:19.
