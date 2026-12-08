"""CRITERIA: 2.9 Reconciliation invariants."""

import pytest

from shared.alerting.alerter import LogAlerter
from shared.monitoring.reconciliation import ReconciliationChecker, ReconciliationError


def test_reconciliation_pass_and_fail(spark, tmp_path, capsys):
    path = str(tmp_path / "reconciliation_log")
    checker = ReconciliationChecker(spark, path, LogAlerter())

    checker.check_and_log(
        job_id="j1",
        file_path="/a.csv",
        records_read=10,
        winners=7,
        invalid=2,
        duplicate_losers=1,
        inserted=5,
        updated=1,
        unchanged=1,
    )
    rows = spark.read.format("delta").load(path).collect()
    assert rows[0].status == "PASS"

    with pytest.raises(ReconciliationError):
        checker.check_and_log(
            job_id="j2",
            file_path="/b.csv",
            records_read=10,
            winners=7,
            invalid=2,
            duplicate_losers=0,  # broken
            inserted=5,
            updated=1,
            unchanged=1,
        )
    out = capsys.readouterr().out
    assert "reconciliation_failed" in out
    statuses = [r.status for r in spark.read.format("delta").load(path).collect()]
    assert "FAIL" in statuses
