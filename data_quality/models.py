"""Typed results and report objects for data-quality checks.

Every object in this module is JSON-serializable (via ``as_dict``) so the same
report can feed the pipeline ledger, a human summary, and a trend dashboard.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

REPORT_VERSION = 1


class Severity(StrEnum):
    """How seriously a failed check should be treated by the pipeline gate."""

    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class CheckStatus(StrEnum):
    """Outcome of a single check evaluation."""

    PASSED = "passed"
    FAILED = "failed"
    ERROR = "error"


class GateDecision(StrEnum):
    """Whether the pipeline should continue or fail after evaluating checks."""

    PASS = "pass"
    FAIL = "fail"


@dataclass(frozen=True)
class CheckResult:
    """Observed outcome of one check against one table."""

    name: str
    kind: str
    table: str
    severity: Severity
    status: CheckStatus
    observed: Any
    expected: Any
    detail: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "table": self.table,
            "severity": self.severity.value,
            "status": self.status.value,
            "observed": self.observed,
            "expected": self.expected,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class QualityReport:
    """Aggregate result of a data-quality run, ready to persist."""

    run_id: str
    generated_at: str
    warehouse: str
    raw_source: str
    fail_on: str
    status: str
    gate: str
    results: tuple[CheckResult, ...]

    def failures(self) -> tuple[CheckResult, ...]:
        return tuple(
            result
            for result in self.results
            if result.status in (CheckStatus.FAILED, CheckStatus.ERROR)
        )

    def summary(self) -> dict[str, int]:
        failures = self.failures()
        return {
            "total": len(self.results),
            "passed": sum(1 for result in self.results if result.status is CheckStatus.PASSED),
            "failed": sum(1 for result in self.results if result.status is CheckStatus.FAILED),
            "errors": sum(1 for result in self.results if result.status is CheckStatus.ERROR),
            "critical_failures": sum(
                1 for result in failures if result.severity is Severity.CRITICAL
            ),
            "warning_failures": sum(
                1 for result in failures if result.severity is Severity.WARNING
            ),
            "info_failures": sum(1 for result in failures if result.severity is Severity.INFO),
        }

    def as_dict(self) -> dict[str, Any]:
        return {
            "report_version": REPORT_VERSION,
            "run_id": self.run_id,
            "generated_at": self.generated_at,
            "warehouse": self.warehouse,
            "raw_source": self.raw_source,
            "fail_on": self.fail_on,
            "status": self.status,
            "gate": self.gate,
            "summary": self.summary(),
            "checks": [result.as_dict() for result in self.results],
        }

    def history_record(self) -> dict[str, Any]:
        """Compact, append-only record used for cross-run trend visibility."""
        return {
            "run_id": self.run_id,
            "generated_at": self.generated_at,
            "warehouse": self.warehouse,
            "raw_source": self.raw_source,
            "fail_on": self.fail_on,
            "status": self.status,
            "gate": self.gate,
            **self.summary(),
            "checks": {result.name: result.status.value for result in self.results},
        }

    def human_summary(self) -> str:
        counts = self.summary()
        lines = [
            f"Data quality report - run {self.run_id}",
            f"Generated: {self.generated_at}",
            f"Warehouse: {self.warehouse}",
            f"Source mode: {self.raw_source}",
            f"Gate: {self.gate.upper()} (fail_on={self.fail_on})",
            (
                f"Status: {self.status.upper()} - "
                f"{counts['passed']}/{counts['total']} passed, "
                f"{counts['failed']} failed, {counts['errors']} errors "
                f"({counts['critical_failures']} critical, "
                f"{counts['warning_failures']} warning)"
            ),
            "",
            f"{'RESULT':<6} {'SEVERITY':<8} {'KIND':<22} {'CHECK':<30} {'TABLE':<20} DETAIL",
        ]
        for result in self.results:
            lines.append(
                f"{_label(result):<6} {result.severity.value:<8} {result.kind:<22} "
                f"{result.name:<30} {result.table:<20} {result.detail}"
            )
        return "\n".join(lines)


def _label(result: CheckResult) -> str:
    if result.status is CheckStatus.PASSED:
        return "PASS"
    if result.status is CheckStatus.ERROR:
        return "ERROR"
    if result.severity is Severity.CRITICAL:
        return "FAIL"
    return "WARN"
