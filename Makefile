# Everything runs in Docker; no local Python/Java/venv needed.
# Offline/local-path commands use --no-deps; warehouse runs need MinIO on the compose network.
APP = docker compose --profile pipeline run --rm app
APP_NODEPS = docker compose --profile pipeline run --rm --no-deps app
# Absolute host path for DockerOperator bind mounts from inside Airflow containers.
export HOST_PROJECT_DIR := $(CURDIR)
# Use the UID baked into the official Airflow image (50000). Host `id -u` on macOS is not in the image passwd DB.
export AIRFLOW_UID ?= 50000
export PIPELINE_IMAGE ?= pyspark-transaction-pipeline-app:latest
AF = docker compose --profile airflow

.PHONY: help build up down seed run run-twice run-file replay test lint inspect clean logs e2e sla-check \
	airflow-up airflow-down airflow-logs airflow-trigger airflow-test airflow-e2e

help:
	@echo "make build      build the app image (also done automatically before run/test)"
	@echo "make seed       regenerate the sample CSVs in data/raw"
	@echo "make run        process any new files in data/raw (sweep trigger)"
	@echo "make run-file FILE=path/to.csv  process one file (event trigger)"
	@echo "make run-twice  run the pipeline twice back to back (1.9 demo: 2nd run is a no-op)"
	@echo "make replay     force re-read of every file (bypasses the manifest; MERGE must absorb it)"
	@echo "make sla-check  evaluate delivery SLA (optional NOW=2026-12-02T05:30:00+02:00)"
	@echo "make test       run unit + integration tests, including the double-execution tests"
	@echo "make lint       pre-commit run --all-files (local CI parity)"
	@echo "make inspect    print bronze NDJSON keys + Delta tables in MinIO"
	@echo "make e2e        end-to-end regression (clean, seed, run, run-twice, replay, inspect, state, test)"
	@echo "make clean      wipe MinIO bronze/silver/gold prefixes (keeps source CSVs)"
	@echo "make up/down/logs  start/stop MinIO (required warehouse: bronze/silver/gold)"
	@echo "make airflow-up    start Airflow (Postgres + webserver :8080 + scheduler)"
	@echo "make airflow-down  stop Airflow stack (this project only)"
	@echo "make airflow-logs  follow Airflow webserver/scheduler logs"
	@echo "make airflow-trigger DAG=transaction_sweep  trigger a DAG run"
	@echo "make airflow-test  DAG import/structure tests + sweep dags test smoke"
	@echo "make airflow-e2e   gated Airflow orchestration proof (see scripts/airflow_e2e.sh)"

build:
	docker compose --profile pipeline build app

up:
	docker compose up -d --wait minio

down:
	docker compose --profile pipeline down

seed: build
	$(APP_NODEPS) python scripts/generate_data.py

run: build up
	$(APP)

run-file: build up
	@test -n "$(FILE)" || (echo "FILE is required, e.g. make run-file FILE=data/raw/transactions_2026-11-30.csv" >&2; exit 1)
	$(APP) python -m pipelines.transactions.main --file $(FILE) --trigger event

# Not `run run`: make runs a repeated prerequisite only once, so invoke it twice explicitly.
run-twice: build up
	$(APP)
	$(APP)

replay: build up
	$(APP) python -m pipelines.transactions.main --reprocess

# Unit/integration tests use local tmp_path warehouses; MinIO env is still required for Spark S3A config.
test: build
	$(APP_NODEPS) pytest -q

# Local CI parity: same class of checks as remote CI / pre-commit (needs pre-commit on PATH).
lint:
	@command -v pre-commit >/dev/null 2>&1 || (echo "pre-commit not installed; pip install 'pre-commit>=4' or use the dev extras" >&2; exit 1)
	pre-commit run --all-files

inspect: build up
	$(APP) python scripts/inspect_data.py

sla-check: build up
	$(APP) python -m shared.monitoring.sla $(if $(NOW),--now $(NOW),)

e2e: build
	bash scripts/e2e.sh

airflow-up: build
	@test -n "$(HOST_PROJECT_DIR)" || (echo "HOST_PROJECT_DIR is empty" >&2; exit 1)
	$(AF) up -d --wait postgres airflow-init airflow-webserver airflow-scheduler

airflow-down:
	$(AF) down

airflow-logs:
	$(AF) logs -f airflow-webserver airflow-scheduler

airflow-trigger:
	@test -n "$(DAG)" || (echo "DAG is required, e.g. make airflow-trigger DAG=transaction_sweep" >&2; exit 1)
	$(AF) exec airflow-webserver airflow dags trigger $(DAG)

airflow-test: build airflow-up
	$(AF) exec airflow-webserver bash -lc 'pip install -q pytest && pytest -q /opt/airflow/tests_airflow'
	$(AF) exec airflow-webserver airflow dags list-import-errors
	$(AF) exec airflow-webserver airflow dags test transaction_sweep 2026-12-01

airflow-e2e: build
	bash scripts/airflow_e2e.sh

logs:
	docker compose logs -f minio

clean: build up
	$(APP) python scripts/clean_minio.py
	rm -rf data/warehouse data/checkpoints data/warehouse_scenarios
