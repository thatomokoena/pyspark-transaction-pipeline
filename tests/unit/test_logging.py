"""Unit tests for shared JSON logging."""

from __future__ import annotations

import json
import logging

from shared.logging.setup import JsonFormatter, configure_logging, get_logger


def test_json_formatter_required_keys_and_extras():
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="pipelines.transactions.main",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="SUCCESS job_id=abc files=0",
        args=(),
        exc_info=None,
    )
    record.event = "pipeline.completed"
    record.job_id = "abc"
    record.pipeline = "transaction_pipeline"
    record.trigger = "sweep"
    payload = json.loads(formatter.format(record))
    assert payload["level"] == "INFO"
    assert payload["logger"] == "pipelines.transactions.main"
    assert payload["message"] == "SUCCESS job_id=abc files=0"
    assert payload["event"] == "pipeline.completed"
    assert payload["job_id"] == "abc"
    assert payload["pipeline"] == "transaction_pipeline"
    assert payload["trigger"] == "sweep"
    assert "ts" in payload


def test_configure_logging_is_idempotent(capsys):
    from shared.logging.setup import _reset_for_tests

    _reset_for_tests()
    configure_logging()
    configure_logging()  # second call is a no-op
    log = get_logger("shared.logging.test")
    log.info("hello", extra={"event": "test.ping"})
    out = [ln for ln in capsys.readouterr().out.strip().splitlines() if ln]
    assert out
    payload = json.loads(out[-1])
    assert payload["message"] == "hello"
    assert payload["event"] == "test.ping"
