# 09 - Orchestration (local Airflow)

## Purpose

Local Airflow as the runnable stand-in for file detection / orchestration and
SLA schedules.

## Brief requirements covered

2.1, 2.2, 2.8 (orchestration portion).

## Decisions

- Airflow **2.9**, LocalExecutor, Postgres metadata, compose profile `airflow`.
- DAGs use `DockerOperator` against the pipeline image; Spark stays out of the
  Airflow image.
- Pipeline DAGs live under `src/pipelines/transactions/dags/`; shared factory
  stays in `airflow/dags/pipeline_docker.py`. Compose mounts only the `dags/`
  subfolder into `/opt/airflow/dags/transactions`.
- Timezone `Africa/Johannesburg`.

## Specification

### DAGs

| DAG | Maps to | Schedule |
|---|---|---|
| `transaction_sweep` | `make run` | `0 5 * * *` |
| `transaction_file_ingest` | file landing → `run_pipeline` | every 5 min + sensor |
| `transaction_sla_check` | `make sla-check` | `0 5,6 * * *` |

Compose profile `airflow`; `AIRFLOW_UID=50000`; Docker socket required for
`DockerOperator`. Make targets: `airflow-up`, `airflow-test`, `airflow-e2e`.

## Out of scope

MWAA / Celery / HA; deployed EventBridge / Step Functions.

## Verification

Gates Airflow A0–A3, colocate-dags, airflow-regression.
Evidence: `docs/evidence/gate-airflow-*.log`, `gate-colocate-dags.log`.

## Source

Plans `airflow_orchestration_setup_9df5c521`, `colocate_pipeline_dags_e5271165`.
