"""CRITERIA: observability — single-line JSON logs on stdout."""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

_CONFIGURED = False

# Extra keys copied onto the JSON object when present on the LogRecord.
_EXTRA_KEYS = (
    "event",
    "job_id",
    "pipeline",
    "trigger",
    "file",
    "alert",
    "severity",
    "kind",
    "status",
    "files",
    "read",
    "valid",
    "rejected",
    "success_files_today",
)


class _StdoutProxy:
    """Always write to the current sys.stdout (pytest replaces the stream per test)."""

    def write(self, s: str) -> int:
        return sys.stdout.write(s)

    def flush(self) -> None:
        sys.stdout.flush()


class JsonFormatter(logging.Formatter):
    """One JSON object per log line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in _EXTRA_KEYS:
            if hasattr(record, key):
                value = getattr(record, key)
                if value is not None:
                    payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info).splitlines()[-1]
        return json.dumps(payload, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Idempotent setup: JSON on stdout for shared.* / pipelines.*; quiet Spark."""
    global _CONFIGURED
    if _CONFIGURED:
        return

    root = logging.getLogger()
    root.handlers.clear()
    handler = logging.StreamHandler(_StdoutProxy())  # type: ignore[arg-type]
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    for name in ("shared", "pipelines"):
        logging.getLogger(name).setLevel(getattr(logging, level.upper(), logging.INFO))

    for noisy in ("pyspark", "py4j", "py4j.clientserver", "org.apache"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    _CONFIGURED = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def _reset_for_tests() -> None:
    """Test helper: allow configure_logging to run again."""
    global _CONFIGURED
    _CONFIGURED = False
