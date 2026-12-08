"""CRITERIA: 2.5 Data contracts — load Open Data Contract Standard YAML at runtime."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    required: bool
    primary_key: bool = False
    logical_type: str = "string"
    description: str = ""


@dataclass(frozen=True)
class EvolutionPolicy:
    on_missing_required_column: str = "fail"
    on_new_column: str = "append_new_columns"
    on_missing_optional_column: str = "warn_null_fill"
    alert_on: tuple[str, ...] = ("new_column", "missing_optional_column")


@dataclass(frozen=True)
class SlaSpec:
    timezone: str = "Africa/Johannesburg"
    deadline_hour: int = 6
    early_warning_hour: int = 5


@dataclass(frozen=True)
class TeamContact:
    username: str
    role: str
    email: str


@dataclass(frozen=True)
class DataContract:
    """CRITERIA: 2.5 Data contracts."""

    id: str
    name: str
    version: str
    columns: tuple[ColumnSpec, ...]
    business_key: str
    max_reject_rate: float
    evolution: EvolutionPolicy
    sla: SlaSpec
    team: tuple[TeamContact, ...] = field(default_factory=tuple)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    @property
    def required_columns(self) -> list[str]:
        return [c.name for c in self.columns if c.required]

    @property
    def optional_columns(self) -> list[str]:
        return [c.name for c in self.columns if not c.required]


def _customs(raw: dict) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in raw.get("customProperties") or []:
        out[item["property"]] = item["value"]
    return out


def _sla(raw: dict) -> SlaSpec:
    props = {p["property"]: p["value"] for p in (raw.get("slaProperties") or [])}
    return SlaSpec(
        timezone=str(props.get("timezone", "Africa/Johannesburg")),
        deadline_hour=int(props.get("latency", 6) if props.get("latency") is not None else 6),
        early_warning_hour=int(props.get("earlyWarningHour", 5)),
    )


def load_contract(path: str | Path) -> DataContract:
    """Parse an ODCS YAML contract. Missing required keys fail fast (no silent defaults for schema)."""
    path = Path(path)
    with path.open(encoding="utf-8") as stream:
        raw = yaml.safe_load(stream)

    schemas = raw.get("schema") or []
    if not schemas:
        raise ValueError(f"contract {path} has no schema block")
    table = schemas[0]
    properties = table.get("properties") or []
    if not properties:
        raise ValueError(f"contract {path} schema has no properties")

    columns = tuple(
        ColumnSpec(
            name=p["name"],
            required=bool(p.get("required", False)),
            primary_key=bool(p.get("primaryKey", False)),
            logical_type=str(p.get("logicalType", "string")),
            description=str(p.get("description", "")),
        )
        for p in properties
    )

    customs = _customs(raw)
    max_reject = float(customs.get("max_reject_rate", 0.5))

    alert_on = customs.get("alert_on", ["new_column", "missing_optional_column"])
    if isinstance(alert_on, str):
        alert_on = [alert_on]

    team = tuple(
        TeamContact(username=t["username"], role=t["role"], email=t.get("email", ""))
        for t in (raw.get("team") or [])
    )

    business_key = str(
        customs.get("business_key") or next(c.name for c in columns if c.primary_key)
    )

    return DataContract(
        id=str(raw["id"]),
        name=str(raw["name"]),
        version=str(raw["version"]),
        columns=columns,
        business_key=business_key,
        max_reject_rate=max_reject,
        evolution=EvolutionPolicy(
            on_missing_required_column=str(customs.get("on_missing_required_column", "fail")),
            on_new_column=str(customs.get("on_new_column", "append_new_columns")),
            on_missing_optional_column=str(
                customs.get("on_missing_optional_column", "warn_null_fill")
            ),
            alert_on=tuple(alert_on),
        ),
        sla=_sla(raw),
        team=team,
        raw=raw,
    )
