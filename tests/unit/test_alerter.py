"""CRITERIA: 2.11 Alerting."""

import json

import pytest

from shared.alerting.alerter import ChatAlerter, EmailAlerter, LogAlerter, build_alerter
from shared.logging import configure_logging


def test_log_alerter_emits_structured_json(capsys):
    configure_logging()
    LogAlerter().send("warning", "schema_evolution", "new_column:x", file="a.csv")
    lines = [ln for ln in capsys.readouterr().out.strip().splitlines() if ln]
    payload = json.loads(lines[-1])
    assert payload["alert"] is True
    assert payload["severity"] == "warning"
    assert payload["kind"] == "schema_evolution"
    assert payload["file"] == "a.csv"
    assert payload["event"] == "alert.raised"
    assert payload["level"] == "WARNING"


def test_stub_alerters_raise():
    with pytest.raises(NotImplementedError, match="stub"):
        EmailAlerter().send("critical", "sla", "breached")
    with pytest.raises(NotImplementedError, match="stub"):
        ChatAlerter().send("critical", "sla", "breached")


def test_build_alerter_routing():
    assert isinstance(build_alerter("log"), LogAlerter)
    with pytest.raises(ValueError):
        build_alerter("pagerduty")
