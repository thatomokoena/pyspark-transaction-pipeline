# 04 - Observability

## Purpose

Structured JSON application logging, Delta execution / reconciliation logs, and
the alert stream.

## Brief requirements covered

2.8 (SLA visibility), 2.9 (reconciliation), 2.11 (alerting); operational logging
supporting Parts 1–2.

## Decisions

- One JSON object per log line on stdout (Docker / CloudWatch friendly).
- `event` uses `<stage>.<action>` (e.g. `pipeline.completed`, `sla.checked`,
  `alert.raised`).
- Human `message` strings keep e2e grep substrings (`SUCCESS job_id=`, `files=0`,
  `SLA status=`).
- `LogAlerter` emits through the same logger (`alert=true`); Email/Chat stay stubs.
- Delta `pipeline_execution_log` and `reconciliation_log` remain separate from
  stdout logs.

## Specification

### Log shape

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

Always: `ts`, `level`, `logger`, `message`. Optional extras: `event`, `job_id`,
`pipeline`, `trigger`, counts, `alert`, `severity`, `kind`.

### Module

`src/shared/logging/` — `JsonFormatter`, `configure_logging()`, `get_logger()`.
Wire CLIs (`main`, `sla`) and stage boundaries (bronze/silver/gold). Spark / py4j
loggers at WARNING.

### Events

`pipeline.started`, `bronze.ingested`, `silver.curated`, `gold.published`,
`pipeline.completed`, `pipeline.file_failed`, `sla.checked`, `alert.raised`.

## Out of scope

CloudWatch / OpenTelemetry shipping; changing Delta log schemas; per-row Spark DEBUG.

## Verification

Gate logging: `make test` + `make e2e`; JSON lines parseable; counts unchanged.
Evidence: `docs/evidence/gate-logging-attempt-*.log`.

## Source

Plan `structured_json_logging_4c5c3fe1`; prompt 2026-12-03 17:37; reference
project `AI_USAGE.md` / README logging section.
