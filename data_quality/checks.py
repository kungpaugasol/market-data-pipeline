"""Declarative data-quality checks evaluated directly against DuckDB.

Each check is a small, immutable dataclass with an ``evaluate`` method. Checks
never raise for missing tables or bad data: SQL/configuration errors are turned
into an ``error`` result so the rest of the report still runs.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Protocol

import duckdb

from data_quality.models import CheckResult, CheckStatus, Severity

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class CheckError(ValueError):
    """Raised internally when a check targets an unsafe SQL identifier."""


class Check(Protocol):
    """Structural contract shared by every concrete check."""

    name: str
    kind: str
    table: str
    severity: Severity
    description: str

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult: ...


def _ident(name: str) -> str:
    if not _IDENTIFIER.match(name):
        raise CheckError(f"unsafe SQL identifier {name!r}; use letters, digits, and underscores")
    return f'"{name}"'


def _columns(columns: Sequence[str]) -> str:
    if not columns:
        raise CheckError("at least one column is required")
    return ", ".join(_ident(column) for column in columns)


def _scalar(connection: duckdb.DuckDBPyConnection, sql: str) -> Any:
    row = connection.execute(sql).fetchone()
    return row[0] if row else None


def _result(
    check: Check,
    *,
    passed: bool,
    observed: Any,
    expected: Any,
    detail: str,
) -> CheckResult:
    status = CheckStatus.PASSED if passed else CheckStatus.FAILED
    return CheckResult(
        name=check.name,
        kind=check.kind,
        table=check.table,
        severity=check.severity,
        status=status,
        observed=observed,
        expected=expected,
        detail=detail,
    )


def _error(check: Any, exc: Exception) -> CheckResult:
    return CheckResult(
        name=check.name,
        kind=check.kind,
        table=check.table,
        severity=check.severity,
        status=CheckStatus.ERROR,
        observed={"error": f"{type(exc).__name__}: {exc}"},
        expected=None,
        detail=f"check could not be evaluated: {exc}",
    )


@dataclass(frozen=True)
class NullCheck:
    """Fail when the null fraction of any watched column exceeds a threshold."""

    name: str
    table: str
    columns: tuple[str, ...]
    severity: Severity = Severity.CRITICAL
    max_null_fraction: float = 0.0
    kind: str = "nulls"
    description: str = "Required columns must not contain nulls."

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult:
        try:
            table = _ident(self.table)
            total = int(_scalar(connection, f"select count(*) from {table}") or 0)
            observed_columns: dict[str, dict[str, float | int]] = {}
            violations: list[str] = []
            for column in self.columns:
                ident = _ident(column)
                nulls = int(
                    _scalar(
                        connection,
                        f"select count(*) from {table} where {ident} is null",
                    )
                    or 0
                )
                fraction = (nulls / total) if total else 0.0
                observed_columns[column] = {
                    "nulls": nulls,
                    "null_fraction": round(fraction, 6),
                }
                if fraction > self.max_null_fraction:
                    violations.append(column)
            passed = not violations
            detail = (
                f"no nulls above {self.max_null_fraction:.0%} across {len(self.columns)} column(s)"
                if passed
                else "null fraction above threshold in: " + ", ".join(violations)
            )
            return _result(
                self,
                passed=passed,
                observed={"rows": total, "columns": observed_columns},
                expected={"max_null_fraction": self.max_null_fraction},
                detail=detail,
            )
        except Exception as exc:
            return _error(self, exc)


@dataclass(frozen=True)
class UniqueCheck:
    """Fail when one or more rows share a business key."""

    name: str
    table: str
    columns: tuple[str, ...]
    severity: Severity = Severity.CRITICAL
    kind: str = "uniqueness"
    description: str = "Business key must be unique."

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult:
        try:
            table = _ident(self.table)
            columns = _columns(self.columns)
            duplicate_groups = int(
                _scalar(
                    connection,
                    f"select count(*) from ("
                    f"  select {columns} from {table}"
                    f"  group by {columns} having count(*) > 1"
                    f") as duplicate_keys",
                )
                or 0
            )
            duplicate_rows = int(
                _scalar(
                    connection,
                    f"select coalesce(sum(n - 1), 0) from ("
                    f"  select count(*) as n from {table}"
                    f"  group by {columns} having count(*) > 1"
                    f") as duplicate_counts",
                )
                or 0
            )
            passed = duplicate_groups == 0
            detail = (
                "business key is unique"
                if passed
                else f"{duplicate_groups} duplicate key group(s), {duplicate_rows} extra row(s)"
            )
            return _result(
                self,
                passed=passed,
                observed={
                    "columns": list(self.columns),
                    "duplicate_key_groups": duplicate_groups,
                    "duplicate_rows": duplicate_rows,
                },
                expected={"max_duplicate_key_groups": 0},
                detail=detail,
            )
        except Exception as exc:
            return _error(self, exc)


@dataclass(frozen=True)
class ReferentialIntegrityCheck:
    """Fail when child rows point at keys that do not exist in the parent."""

    name: str
    table: str
    column: str
    ref_table: str
    ref_column: str
    severity: Severity = Severity.CRITICAL
    max_orphans: int = 0
    kind: str = "referential_integrity"
    description: str = "Foreign keys must resolve in the referenced dimension."

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult:
        try:
            child = _ident(self.table)
            child_column = _ident(self.column)
            parent = _ident(self.ref_table)
            parent_column = _ident(self.ref_column)
            orphans = int(
                _scalar(
                    connection,
                    f"select count(*) from {child} as c "
                    f"where c.{child_column} is not null "
                    f"and not exists ("
                    f"  select 1 from {parent} as p "
                    f"  where p.{parent_column} = c.{child_column}"
                    f")",
                )
                or 0
            )
            passed = orphans <= self.max_orphans
            detail = (
                "all foreign keys resolve"
                if passed
                else f"{orphans} orphan row(s) in {self.ref_table}.{self.ref_column}"
            )
            return _result(
                self,
                passed=passed,
                observed={"orphan_rows": orphans},
                expected={"max_orphans": self.max_orphans},
                detail=detail,
            )
        except Exception as exc:
            return _error(self, exc)


@dataclass(frozen=True)
class RowCountCheck:
    """Fail when a table falls outside an expected row-count band."""

    name: str
    table: str
    severity: Severity = Severity.CRITICAL
    min_rows: int = 1
    max_rows: int | None = None
    kind: str = "row_count"
    description: str = "Table must contain an expected number of rows."

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult:
        try:
            count = int(_scalar(connection, f"select count(*) from {_ident(self.table)}") or 0)
            below = count < self.min_rows
            above = self.max_rows is not None and count > self.max_rows
            passed = not below and not above
            if below:
                detail = f"{count} row(s) is below the minimum of {self.min_rows}"
            elif above:
                detail = f"{count} row(s) is above the maximum of {self.max_rows}"
            else:
                detail = f"{count} row(s) within expected range"
            return _result(
                self,
                passed=passed,
                observed={"row_count": count},
                expected={"min_rows": self.min_rows, "max_rows": self.max_rows},
                detail=detail,
            )
        except Exception as exc:
            return _error(self, exc)


@dataclass(frozen=True)
class FreshnessCheck:
    """Fail when the newest row is older than the freshness SLA."""

    name: str
    table: str
    column: str
    as_of: date
    max_age_days: int
    severity: Severity = Severity.WARNING
    kind: str = "freshness"
    description: str = "Newest record must be within the freshness window."

    def evaluate(self, connection: duckdb.DuckDBPyConnection) -> CheckResult:
        try:
            raw = _scalar(
                connection,
                f"select max({_ident(self.column)}) from {_ident(self.table)}",
            )
            if raw is None:
                return _result(
                    self,
                    passed=False,
                    observed={"max_value": None},
                    expected={
                        "max_age_days": self.max_age_days,
                        "as_of": self.as_of.isoformat(),
                    },
                    detail="table is empty; freshness cannot be assessed",
                )
            max_date = _as_date(raw)
            age_days = (self.as_of - max_date).days
            passed = age_days <= self.max_age_days
            detail = (
                f"latest {self.column}={max_date.isoformat()} is {age_days} day(s) old"
                if passed
                else (
                    f"latest {self.column}={max_date.isoformat()} is {age_days} day(s) old, "
                    f"older than {self.max_age_days} day(s)"
                )
            )
            return _result(
                self,
                passed=passed,
                observed={"max_value": max_date.isoformat(), "age_days": age_days},
                expected={
                    "max_age_days": self.max_age_days,
                    "as_of": self.as_of.isoformat(),
                },
                detail=detail,
            )
        except Exception as exc:
            return _error(self, exc)


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])
