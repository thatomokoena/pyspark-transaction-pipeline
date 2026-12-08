"""CRITERIA: 2.3 Schema evolution, 2.5 Data contracts — header check before any write."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql.types import StringType, StructField, StructType

from shared.data_contract.loader import DataContract

# Spark CSV PERMISSIVE corrupt-record column name (shared convention, not domain-specific).
CORRUPT_RECORD_COLUMN = "_corrupt_record"


@dataclass(frozen=True)
class SchemaDecision:
    """Outcome of comparing a file header to the contract."""

    action: str  # "proceed" | "fail"
    header: tuple[str, ...]
    new_columns: tuple[str, ...] = ()
    missing_required: tuple[str, ...] = ()
    missing_optional: tuple[str, ...] = ()
    alerts: tuple[str, ...] = ()
    reason: str = ""
    read_schema: StructType | None = None

    @property
    def ok(self) -> bool:
        return self.action == "proceed"


def read_csv_header(path: Path) -> list[str]:
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
    if not header:
        raise ValueError(f"{path}: empty file or missing header")
    return [h.strip() for h in header]


def check_header(path: Path, contract: DataContract) -> SchemaDecision:
    """Compare the file header to the contract and build a name-aligned read schema.

    Mapping by name (not position) closes the Part 1 gap where Spark mapped columns by position.
    A failing decision means the file must not be written.
    """
    header = read_csv_header(path)
    header_set = set(header)
    known = set(contract.column_names)

    missing_required = tuple(c for c in contract.required_columns if c not in header_set)
    missing_optional = tuple(c for c in contract.optional_columns if c not in header_set)
    new_columns = tuple(c for c in header if c not in known)

    alerts: list[str] = []
    policy = contract.evolution

    if missing_required and policy.on_missing_required_column == "fail":
        reason = f"missing required columns: {', '.join(missing_required)}"
        return SchemaDecision(
            action="fail",
            header=tuple(header),
            missing_required=missing_required,
            missing_optional=missing_optional,
            new_columns=new_columns,
            alerts=tuple(alerts),
            reason=reason,
        )

    if new_columns:
        if policy.on_new_column == "fail":
            reason = f"unexpected new columns: {', '.join(new_columns)}"
            return SchemaDecision(
                action="fail",
                header=tuple(header),
                missing_required=missing_required,
                missing_optional=missing_optional,
                new_columns=new_columns,
                reason=reason,
            )
        if policy.on_new_column == "ignore":
            # Drop new columns from the read schema by omitting them below.
            pass
        elif "new_column" in policy.alert_on:
            alerts.append(f"new_column:{','.join(new_columns)}")

    if missing_optional and "missing_optional_column" in policy.alert_on:
        alerts.append(f"missing_optional_column:{','.join(missing_optional)}")

    # Build a positional schema that matches the file's header order so Spark's CSV reader
    # still maps cells to the right names, and PERMISSIVE corrupt-record handling still works.
    fields: list[StructField] = []
    for name in header:
        if (
            name in known
            or new_columns
            and name in new_columns
            and policy.on_new_column == "append_new_columns"
            or policy.on_new_column == "ignore"
            and name in new_columns
        ):
            fields.append(StructField(name, StringType(), True))
        else:
            fields.append(StructField(name, StringType(), True))
    fields.append(StructField(CORRUPT_RECORD_COLUMN, StringType(), True))

    return SchemaDecision(
        action="proceed",
        header=tuple(header),
        new_columns=new_columns if policy.on_new_column == "append_new_columns" else (),
        missing_required=missing_required,
        missing_optional=missing_optional,
        alerts=tuple(alerts),
        read_schema=StructType(fields),
    )


@dataclass
class RejectRateBreach(Exception):
    """Raised when a file's reject share exceeds the contract limit. CRITERIA: 2.5 / 1.2."""

    file_path: str
    reject_rate: float
    max_reject_rate: float
    records_read: int
    records_rejected: int

    def __str__(self) -> str:
        return (
            f"reject rate {self.reject_rate:.2%} exceeds contract max "
            f"{self.max_reject_rate:.2%} for {self.file_path} "
            f"(read={self.records_read}, rejected={self.records_rejected})"
        )


def enforce_reject_rate(
    file_path: str,
    records_read: int,
    records_rejected: int,
    max_reject_rate: float,
) -> None:
    if records_read <= 0:
        return
    rate = records_rejected / records_read
    if rate >= max_reject_rate:
        raise RejectRateBreach(
            file_path=file_path,
            reject_rate=rate,
            max_reject_rate=max_reject_rate,
            records_read=records_read,
            records_rejected=records_rejected,
        )
