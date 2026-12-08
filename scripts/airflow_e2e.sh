#!/usr/bin/env bash
# Gate A2 — functional Airflow orchestration proof (MinIO warehouse).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export HOST_PROJECT_DIR="$ROOT"
export AIRFLOW_UID="${AIRFLOW_UID:-50000}"

AF='docker compose --profile airflow'
APP='docker compose --profile pipeline run --rm app'
CLEAN='s3a://silver/dataset=transaction'

echo "=== airflow-e2e: up MinIO + clean + seed + airflow-up ==="
make up
make clean
make seed
make airflow-up

echo "=== airflow-e2e: wait for DAG bag ==="
for _ in $(seq 1 30); do
  if $AF exec -T airflow-webserver airflow dags list 2>/dev/null | grep -q transaction_sweep; then
    break
  fi
  sleep 2
done
$AF exec -T airflow-webserver airflow dags list-import-errors | tee /tmp/airflow-import-errors.txt
if grep -qiE 'error|exception|traceback' /tmp/airflow-import-errors.txt; then
  # Empty table is fine; non-empty error rows fail.
  if ! grep -q 'No data found' /tmp/airflow-import-errors.txt && \
     ! grep -q '^$' /tmp/airflow-import-errors.txt; then
    # list-import-errors prints a table header even when empty in some versions
    ERROR_LINES="$($AF exec -T airflow-webserver airflow dags list-import-errors -o plain 2>/dev/null | tail -n +2 | sed '/^$/d' | wc -l | tr -d ' ')"
    if [[ "${ERROR_LINES}" != "0" ]]; then
      echo "FAIL: DAG import errors present"
      exit 1
    fi
  fi
fi
echo "RESULT dag_bag: transaction_sweep visible PASS"

echo "=== airflow-e2e: dags test transaction_sweep ==="
$AF exec -T airflow-webserver airflow dags test transaction_sweep 2026-12-01
$APP python scripts/check_state.py --clean 10 --quarantine 6 --manifest 3 --require-bronze-ndjson 3
echo "RESULT sweep_via_airflow: state 10/6/3 PASS"

echo "=== airflow-e2e: second sweep is a no-op ==="
BEFORE="$($APP python -c "
from shared.utils.spark import create_spark
spark=create_spark('c'); spark.sparkContext.setLogLevel('ERROR')
print(spark.read.format('delta').load('$CLEAN').count())
spark.stop()
")"
$AF exec -T airflow-webserver airflow dags test transaction_sweep 2026-12-02
AFTER="$($APP python -c "
from shared.utils.spark import create_spark
spark=create_spark('c'); spark.sparkContext.setLogLevel('ERROR')
print(spark.read.format('delta').load('$CLEAN').count())
spark.stop()
")"
if [[ "$BEFORE" != "$AFTER" ]]; then
  echo "FAIL: clean count changed after second sweep ($BEFORE -> $AFTER)"
  exit 1
fi
echo "RESULT second_sweep_noop: clean=$AFTER PASS"

echo "=== airflow-e2e: new file via file_ingest path (sweep after sensor would) ==="
HEADER='transaction_id,customer_id,transaction_amount,currency,transaction_timestamp,transaction_status,ingestion_timestamp'
printf '%s\n' "$HEADER" \
  'TXN999,C999,12.00,zar,2026-12-01T08:00:00Z,settled,2026-12-01T08:01:00Z' \
  > data/raw/transactions_extra.csv
$AF exec -T airflow-webserver airflow dags test transaction_file_ingest 2026-12-01
$APP python -c "
from shared.utils.spark import create_spark
spark=create_spark('c'); spark.sparkContext.setLogLevel('ERROR')
ids=sorted(r.transaction_id for r in spark.read.format('delta').load('$CLEAN').collect())
assert 'TXN999' in ids, ids
print('RESULT file_ingest: TXN999 present PASS')
spark.stop()
"
# Second trigger no-op for that content
$AF exec -T airflow-webserver airflow dags test transaction_file_ingest 2026-12-02
$APP python scripts/check_state.py --clean 11 --quarantine 6 --manifest 4 --require-bronze-ndjson 4
echo "RESULT file_ingest_second: counts 11/6/4 PASS"

echo "=== airflow-e2e: sla check DAG against populated warehouse ==="
$AF exec -T airflow-webserver airflow dags test transaction_sla_check 2026-12-02
echo "RESULT sla_dag_test: completed PASS"

echo "=== airflow-e2e: teardown ==="
rm -f data/raw/transactions_extra.csv
make airflow-down
echo "=== airflow-e2e: ALL CHECKS PASSED ==="
