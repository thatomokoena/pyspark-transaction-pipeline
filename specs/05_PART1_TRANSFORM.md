# 05 - Part 1 transform (1.1–1.9)

## Purpose

PySpark transformation that produces a clean transaction dataset with quarantine,
idempotent Delta writes, and late-arrival handling.

## Brief requirements covered

1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9.

## Decisions

- Business key: `transaction_id`. Version order: `(ingestion_timestamp, record_hash)`.
- Timestamps: ISO 8601 with explicit offset → UTC; zoneless text quarantined.
- Late arrivals are annotated (`is_late_arrival`), never dropped for lateness.
- Manifest is an optimisation; MERGE is the correctness mechanism.
- Gold is a Delta table on MinIO (`dataset=transaction` / local override
  `transactions_gold`) per brief 1.7.

## Specification

Condensed from [docs/CRITERIA.md](../docs/CRITERIA.md) and [docs/DESIGN.md](../docs/DESIGN.md):

1. **1.1** Read CSV with explicit all-string schema; header checked against contract.
2. **1.4 / 1.5 / 1.2** Validate types and timestamps; quarantine failures with reasons;
   reject-rate breaker from contract.
3. **1.3** Deduplicate on business key; losers quarantined as `DUPLICATE_BUSINESS_KEY`.
4. **1.8** Flag late arrivals from source timestamps only.
5. **1.7** MERGE into `transactions_clean` / insert-only quarantine / gold publish.
6. **1.6** Record file checksum as SUCCESS only after writes succeed.
7. **1.9** Double run is a no-op via manifest + deterministic IDs + idempotent MERGE.

Audit columns: `processing_time`, `job_id`, `batch_id`, `file_path`, `file_name`,
`pipeline_*`, `source_system`, `record_hash`, `created_at`, `updated_at`.

## Out of scope

Streaming watermarks; cross-table atomicity; scheduler single-flight (stub).

## Verification

Gates 0, 1, 7; `tests/integration/test_idempotency.py`; `make run-twice` /
`make replay`. Evidence under `docs/evidence/gate-0*`, `gate-1*`, `gate-7*`.

## Source

BRIEF Part 1; prompts 2026-12-01; [docs/CRITERIA.md](../docs/CRITERIA.md).
