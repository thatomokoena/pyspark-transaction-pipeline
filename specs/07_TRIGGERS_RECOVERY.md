# 07 - Triggers, duplicates, reprocessing, failure recovery

## Purpose

Event + sweep ingestion, integrity across triggers, reprocessing, and per-file
failure isolation.

## Brief requirements covered

2.1, 2.2 (local portion), 2.4, 2.6, 2.7. Author note B7 (event-driven preference).

## Decisions

- Both triggers call the same `run_pipeline`; manifest + MERGE keep mixed runs safe.
- Sweep: `make run` / DAG `transaction_sweep`. Event: `make run-file` / DAG
  `transaction_file_ingest`.
- AWS file detection (EventBridge / SQS / Step Functions) is design-only.
- Duplicate detection reuses 1.3 / 1.6 / 1.9; manifest stores `trigger` and `attempts`.
- `--reprocess` bypasses SUCCESS skip; MERGE absorbs replays.
- One bad file is `FAILED` with attempts; others continue; process exits non-zero.
  At `max_attempts` the file is skipped and alerted.
- Within a run, byte-identical checksums are skipped via `seen_checksums`.

## Specification

See `pipelines/transactions/main.py` and
[docs/CRITERIA.md](../docs/CRITERIA.md) rows 2.1–2.2, 2.4, 2.6, 2.7.

## Out of scope

Deployed EventBridge / SQS / Step Functions; DynamoDB claim leases locally.

## Verification

Gate 3; trigger-order and poison-file tests; `make run-file` twice (second no-op).
Evidence: `docs/evidence/gate-3-attempt-*.log`.

## Source

Plan `part_2_pipeline_design_be06885d` Phase 3; author note B7.
