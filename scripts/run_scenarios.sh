#!/usr/bin/env bash
# Gate 7 scenario runs. Each scenario uses its own warehouse under data/warehouse_scenarios/<name>.
# Paths are relative to /app inside the container (tests are COPY'd; data/ is mounted).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
APP='docker compose --profile pipeline run --rm --no-deps app'
FIX="tests/fixtures/scenarios"
WH_ROOT="data/warehouse_scenarios"
rm -rf "$WH_ROOT"
mkdir -p "$WH_ROOT"

run_ok() {
  local name="$1"
  local input="$FIX/$name"
  local wh="$WH_ROOT/$name"
  mkdir -p "$wh"
  echo "=== scenario: $name (expect SUCCESS) ==="
  $APP python -m pipelines.transactions.main --input "$input" --warehouse "$wh"
}

run_fail() {
  local name="$1"
  local input="$FIX/$name"
  local wh="$WH_ROOT/$name"
  mkdir -p "$wh"
  echo "=== scenario: $name (expect non-zero exit) ==="
  set +e
  OUT="$($APP python -m pipelines.transactions.main --input "$input" --warehouse "$wh" 2>&1)"
  RC=$?
  set -e
  echo "$OUT" | tail -30
  if [[ "$RC" -eq 0 ]]; then
    echo "SCENARIO FAIL: $name expected non-zero exit"
    exit 1
  fi
  echo "RESULT $name: non-zero exit PASS"
}

run_ok schema_drift_new_col
$APP python -c "
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
df = spark.read.format('delta').load('data/warehouse_scenarios/schema_drift_new_col/transactions_clean')
assert 'loyalty_tier' in df.columns
assert df.count() == 1
print('RESULT schema_drift_new_col: loyalty_tier present PASS')
spark.stop()
"

run_fail schema_drift_missing_required
$APP python -c "
from delta.tables import DeltaTable
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
assert not DeltaTable.isDeltaTable(spark, 'data/warehouse_scenarios/schema_drift_missing_required/transactions_clean')
m = spark.read.format('delta').load('data/warehouse_scenarios/schema_drift_missing_required/file_processing_manifest')
assert m.filter(\"status = 'FAILED'\").count() == 1
print('RESULT schema_drift_missing_required: FAILED, no clean table PASS')
spark.stop()
"

run_fail poison_file
$APP python -c "
from pathlib import Path
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
clean = spark.read.format('delta').load('data/warehouse_scenarios/poison_file/transactions_clean')
ids = sorted(r.transaction_id for r in clean.collect())
assert ids == ['TXN1', 'TXN2'], ids
m = {Path(r.file_path).name: r.status for r in
     spark.read.format('delta').load('data/warehouse_scenarios/poison_file/file_processing_manifest').collect()}
assert m['good1.csv'] == 'SUCCESS' and m['good2.csv'] == 'SUCCESS' and m['poison.csv'] == 'FAILED'
print('RESULT poison_file: isolation PASS')
spark.stop()
"

run_ok duplicate_redelivery
$APP python -c "
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
clean = spark.read.format('delta').load('data/warehouse_scenarios/duplicate_redelivery/transactions_clean')
assert clean.count() == 1
m = spark.read.format('delta').load('data/warehouse_scenarios/duplicate_redelivery/file_processing_manifest')
assert m.filter(\"status = 'SUCCESS'\").count() == 1
print('RESULT duplicate_redelivery: single SUCCESS checksum PASS')
spark.stop()
"

run_ok late_arrival
$APP python -c "
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
row = spark.read.format('delta').load('data/warehouse_scenarios/late_arrival/transactions_clean').collect()[0]
assert str(row.transaction_amount) == '99.99', row.transaction_amount
print('RESULT late_arrival: newer version applied PASS')
spark.stop()
"

run_fail reject_rate_breach
$APP python -c "
from delta.tables import DeltaTable
from shared.utils.spark import create_spark
spark = create_spark('sc')
spark.sparkContext.setLogLevel('ERROR')
assert not DeltaTable.isDeltaTable(spark, 'data/warehouse_scenarios/reject_rate_breach/transactions_clean')
m = spark.read.format('delta').load('data/warehouse_scenarios/reject_rate_breach/file_processing_manifest')
assert m.filter(\"status = 'FAILED'\").count() == 1
assert 'reject rate' in (m.collect()[0].error_message or '').lower()
print('RESULT reject_rate_breach: FAILED before write PASS')
spark.stop()
"

echo "=== scenarios: ALL PASSED ==="
