"""CRITERIA: 2.11 Alerting — LogAlerter plus Email/Chat stubs."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any

from shared.logging import get_logger

_log = get_logger("shared.alerting")


class Alerter(ABC):
    @abstractmethod
    def send(self, severity: str, kind: str, message: str, **fields: Any) -> None:
        raise NotImplementedError


def _level_for(severity: str) -> int:
    if severity == "critical":
        return logging.ERROR
    if severity == "warning":
        return logging.WARNING
    return logging.INFO


class LogAlerter(Alerter):
    """Structured JSON alerts via the shared logger (local default)."""

    def send(self, severity: str, kind: str, message: str, **fields: Any) -> None:
        _log.log(
            _level_for(severity),
            message,
            extra={
                "event": "alert.raised",
                "alert": True,
                "severity": severity,
                "kind": kind,
                **fields,
            },
        )


class EmailAlerter(Alerter):
    """STUB: provider email channel (design: SNS email)."""

    def send(self, severity: str, kind: str, message: str, **fields: Any) -> None:
        raise NotImplementedError(
            "EmailAlerter is a stub; use LogAlerter locally (see docs/STUBS.md)"
        )


class ChatAlerter(Alerter):
    """STUB: internal owner chat channel (design: Slack / PagerDuty via SNS)."""

    def send(self, severity: str, kind: str, message: str, **fields: Any) -> None:
        raise NotImplementedError(
            "ChatAlerter is a stub; use LogAlerter locally (see docs/STUBS.md)"
        )


def build_alerter(channel: str = "log") -> Alerter:
    if channel == "log":
        return LogAlerter()
    if channel == "email":
        return EmailAlerter()
    if channel == "chat":
        return ChatAlerter()
    raise ValueError(f"unknown alert channel: {channel}")
