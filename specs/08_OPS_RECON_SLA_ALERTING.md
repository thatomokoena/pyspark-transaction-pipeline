# 08 - Reconciliation, SLA, alerting

## Purpose

Operational checks that loyalty data landed on time and that file-level counts
reconcile, plus the alert channel.

## Brief requirements covered

2.8, 2.9, 2.11. Author note B7 (06:00 breach alert to provider and owner).

## Decisions

- SLA timezone `Africa/Johannesburg`; early warning ~05:00; deadline 06:00.
- Clock injectable via `--now` for tests.
- Reconciliation per SUCCESS file: `read = winners+invalid+dupes` and
  `winners = inserted+updated+unchanged`.
- Local alerter: `LogAlerter` (structured JSON). Email/Chat stubs raise.
- Routing keys in config; AWS design uses SNS → provider email / Slack / PagerDuty.

## Specification

- `shared/monitoring/sla.py` — `SlaEvaluator` statuses ON_TIME / AT_RISK / BREACHED.
- `shared/monitoring/reconciliation.py` — writes `reconciliation_log`.
- `shared/alerting/alerter.py` — `build_alerter(channel)`.
- Make: `make sla-check`; Airflow DAG `transaction_sla_check`.

## Out of scope

`sla_log` Delta table; live SNS subscriptions.

## Verification

Gate 4; SLA unit tests at three clocks; stub alerter tests.
Evidence: `docs/evidence/gate-4-attempt-1.log`.

## Source

Plan `part_2_pipeline_design_be06885d` Phase 4; author note B7.
