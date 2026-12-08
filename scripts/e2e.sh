#!/usr/bin/env bash
# End-to-end regression for the Docker + MinIO path.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

APP='docker compose --profile pipeline run --rm app'

echo "=== e2e: up (MinIO bronze/silver/gold) ==="
make up

echo "=== e2e: clean ==="
make clean

echo "=== e2e: seed ==="
make seed

echo "=== e2e: first run ==="
make run

echo "=== e2e: run-twice (both passes must process 0 files) ==="
# Capture SUCCESS lines from both invocations.
RUN_TWICE_OUT="$(make run-twice 2>&1)"
echo "$RUN_TWICE_OUT" | grep -E 'SUCCESS job_id=' || true
ZERO_COUNT="$(echo "$RUN_TWICE_OUT" | grep -c 'SUCCESS job_id=.*files=0' || true)"
if [[ "$ZERO_COUNT" -lt 2 ]]; then
  echo "E2E FAIL: run-twice expected two files=0 SUCCESS lines, got $ZERO_COUNT"
  exit 1
fi
echo "RESULT run-twice: files=0 twice PASS"

echo "=== e2e: run-file on an already-processed file (must be a no-op) ==="
RUN_FILE_OUT="$(make run-file FILE=data/raw/transactions_2026-11-30.csv 2>&1)"
echo "$RUN_FILE_OUT" | grep -E 'SUCCESS job_id=' || true
if ! echo "$RUN_FILE_OUT" | grep -q 'SUCCESS job_id=.*files=0'; then
  echo "E2E FAIL: run-file on processed file expected files=0"
  exit 1
fi
echo "RESULT run-file no-op PASS"

echo "=== e2e: replay ==="
make replay

echo "=== e2e: inspect ==="
make inspect

echo "=== e2e: state assertions (MinIO NDJSON bronze + Delta silver/gold) ==="
$APP python scripts/check_state.py --clean 10 --quarantine 6 --manifest 3 --require-bronze-ndjson 3 --require-recon

echo "=== e2e: no local warehouse writes ==="
if [[ -d data/warehouse ]] && [[ -n "$(find data/warehouse -type f 2>/dev/null | head -1)" ]]; then
  echo "E2E FAIL: unexpected files under data/warehouse"
  find data/warehouse -type f | head -20
  exit 1
fi
echo "RESULT no local warehouse PASS"

echo "=== e2e: sla-check at three injected clocks ==="
# After a successful run today, all three should report ON_TIME (data already landed).
# Use the Africa/Johannesburg calendar day of the run so recorded_at day-bucketing matches.
SLA_DAY="$(python3 -c 'from datetime import datetime; from zoneinfo import ZoneInfo; print(datetime.now(ZoneInfo("Africa/Johannesburg")).date().isoformat())')"
for WHEN in "${SLA_DAY}T04:00:00+02:00" "${SLA_DAY}T05:30:00+02:00" "${SLA_DAY}T06:30:00+02:00"; do
  OUT="$(make sla-check NOW="$WHEN" 2>&1)"
  echo "$OUT" | grep -E 'SLA status=' || true
  if ! echo "$OUT" | grep -q 'SLA status=ON_TIME'; then
    echo "E2E FAIL: expected ON_TIME after successful delivery at $WHEN"
    exit 1
  fi
done
echo "RESULT sla-check after delivery: ON_TIME at 04:00/05:30/06:30 PASS"

echo "=== e2e: full test suite ==="
TEST_OUT="$(make test 2>&1)"
echo "$TEST_OUT" | tail -20
if ! echo "$TEST_OUT" | grep -Eq '[0-9]+ passed'; then
  echo "E2E FAIL: make test did not report passed tests"
  exit 1
fi

echo "=== e2e: scenario fixtures ==="
bash scripts/run_scenarios.sh

echo "=== e2e: docs check ==="
python3 scripts/check_docs.py

echo "=== e2e: ALL CHECKS PASSED ==="
