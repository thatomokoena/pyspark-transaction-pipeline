"""CRITERIA: 2.8 SLA monitoring with injectable clock."""

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from shared.data_contract.loader import load_contract
from shared.monitoring.sla import SlaEvaluator
from shared.storage.manifest import FileManifest

REPO = Path(__file__).resolve().parents[2]
CONTRACT = load_contract(REPO / "contracts" / "transactions.odcs.yaml")
TZ = ZoneInfo("Africa/Johannesburg")


def test_sla_states_with_empty_manifest(spark, tmp_path):
    manifest = str(tmp_path / "file_processing_manifest")
    evaluator = SlaEvaluator(spark, manifest, CONTRACT)

    before = evaluator.evaluate(datetime(2026, 12, 2, 4, 0, tzinfo=TZ))
    assert before.status == "ON_TIME"

    risk = evaluator.evaluate(datetime(2026, 12, 2, 5, 30, tzinfo=TZ))
    assert risk.status == "AT_RISK"

    breached = evaluator.evaluate(datetime(2026, 12, 2, 6, 30, tzinfo=TZ))
    assert breached.status == "BREACHED"


def test_sla_on_time_when_success_recorded(spark, tmp_path):
    path = tmp_path / "file_processing_manifest"
    FileManifest(spark, str(path)).record(
        "/tmp/a.csv",
        "abc",
        "job",
        "SUCCESS",
        records_read=1,
        attempts=1,
        trigger="sweep",
    )
    # recorded_at is "now" in UTC; evaluate with current SAST so the local day matches.
    now = datetime.now(tz=TZ)
    result = SlaEvaluator(spark, str(path), CONTRACT).evaluate(now)
    assert result.status == "ON_TIME"
    assert result.success_files_today >= 1
