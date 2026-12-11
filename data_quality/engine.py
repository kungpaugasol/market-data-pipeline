"""Execute data-quality checks and persist report artifacts.

The engine is intentionally small: it wires a default check catalog to a DuckDB
warehouse, applies the configured fail/warn gate, and writes three artifacts:

* a structured JSON report,
* a human-readable summary,
* an append-only history record for cross-run trend visibility.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from data_quality.checks import (
    Check,
    FreshnessCheck,
    NullCheck,
    ReferentialIntegrityCheck,
    RowCountCheck,
    UniqueCheck,
)
from data_quality.config import DQConfig
from data_quality.models import (
    CheckResult,
    CheckStatus,
    GateDecision,
    QualityReport,
    Severity,
)

FAILING_STATUSES = (CheckStatus.FAILED, CheckStatus.ERROR)


def build_default_checks(config: DQConfig) -> tuple[Check, ...]:
    """Return the declarative check catalog for the star schema."""
    as_of = config.reference_date()
    return (
        UniqueCheck(
            name="fct_grain_unique",
            table="fct_daily_ohlcv",
            columns=("symbol_key", "date_key"),
            severity=Severity.CRITICAL,
            description="Fact grain (symbol_key, date_key) must be unique.",
        ),
        UniqueCheck(
            name="dim_date_key_unique",
            table="dim_date",
            columns=("date_key",),
            severity=Severity.CRITICAL,
            description="Date dimension key must be unique.",
        ),
        UniqueCheck(
            name="dim_symbol_key_unique",
            table="dim_symbol",
            columns=("symbol_key",),
            severity=Severity.CRITICAL,
            description="Symbol dimension surrogate key must be unique.",
        ),
        UniqueCheck(
            name="dim_symbol_symbol_unique",
            table="dim_symbol",
            columns=("symbol",),
            severity=Severity.CRITICAL,
            description="Symbol dimension business key must be unique.",
        ),
        NullCheck(
            name="fct_required_fields_not_null",
            table="fct_daily_ohlcv",
            columns=("symbol_key", "date_key", "close", "volume"),
            severity=Severity.CRITICAL,
            description="Required fact columns must never be null.",
        ),
        NullCheck(
            name="stg_required_fields_not_null",
            table="stg_daily_ohlcv",
            columns=("symbol", "trade_date", "close"),
            severity=Severity.CRITICAL,
            description="Required staging columns must never be null.",
        ),
        ReferentialIntegrityCheck(
            name="fct_dim_symbol_fk",
            table="fct_daily_ohlcv",
            column="symbol_key",
            ref_table="dim_symbol",
            ref_column="symbol_key",
            severity=Severity.CRITICAL,
            description="Every fact symbol_key must resolve in dim_symbol.",
        ),
        ReferentialIntegrityCheck(
            name="fct_dim_date_fk",
            table="fct_daily_ohlcv",
            column="date_key",
            ref_table="dim_date",
            ref_column="date_key",
            severity=Severity.CRITICAL,
            description="Every fact date_key must resolve in dim_date.",
        ),
        RowCountCheck(
            name="fct_min_rows",
            table="fct_daily_ohlcv",
            severity=Severity.CRITICAL,
            min_rows=config.min_fact_rows,
            description="Fact table must contain at least the configured row count.",
        ),
        RowCountCheck(
            name="dim_symbol_min_rows",
            table="dim_symbol",
            severity=Severity.WARNING,
            min_rows=config.min_symbols,
            description="Symbol dimension must not be empty.",
        ),
        RowCountCheck(
            name="dim_date_min_rows",
            table="dim_date",
            severity=Severity.WARNING,
            min_rows=365,
            description="Date dimension must cover at least one year.",
        ),
        FreshnessCheck(
            name="fct_freshness",
            table="fct_daily_ohlcv",
            column="trade_date",
            as_of=as_of,
            max_age_days=config.max_age_days,
            severity=Severity.WARNING,
            description="Newest fact trade_date must be within the freshness SLA.",
        ),
    )


def run_checks(
    connection: duckdb.DuckDBPyConnection,
    checks: Sequence[Check],
) -> tuple[CheckResult, ...]:
    """Evaluate every check against an open DuckDB connection."""
    return tuple(check.evaluate(connection) for check in checks)


def evaluate_gate(
    results: Sequence[CheckResult],
    fail_on: str,
) -> tuple[str, str]:
    """Return ``(status, gate)`` for a set of check results.

    ``status`` is one of ``passed`` / ``warned`` / ``failed``. ``gate`` is
    ``pass`` or ``fail`` according to ``fail_on`` (``critical`` / ``warning`` /
    ``never``).
    """
    failures = [result for result in results if result.status in FAILING_STATUSES]
    critical = [result for result in failures if result.severity is Severity.CRITICAL]
    warnings = [result for result in failures if result.severity is Severity.WARNING]

    if critical:
        status = "failed"
    elif failures:
        status = "warned"
    else:
        status = "passed"

    if fail_on == "never":
        gate = GateDecision.PASS
    elif fail_on == "warning":
        gate = GateDecision.FAIL if critical or warnings else GateDecision.PASS
    else:
        gate = GateDecision.FAIL if critical else GateDecision.PASS
    return status, gate.value


def build_report(
    *,
    results: Sequence[CheckResult],
    run_id: str,
    warehouse: str,
    raw_source: str = "unknown",
    fail_on: str = "critical",
    generated_at: datetime | None = None,
) -> QualityReport:
    """Assemble a report and apply the gate policy."""
    status, gate = evaluate_gate(results, fail_on)
    timestamp = generated_at or datetime.now(UTC)
    return QualityReport(
        run_id=run_id,
        generated_at=timestamp.isoformat(),
        warehouse=str(warehouse),
        raw_source=raw_source,
        fail_on=fail_on,
        status=status,
        gate=gate,
        results=tuple(results),
    )


def run_quality_checks(
    warehouse_path: str | Path,
    *,
    config: DQConfig | None = None,
    checks: Sequence[Check] | None = None,
    run_id: str = "manual",
    raw_source: str = "unknown",
    report_dir: str | Path | None = None,
    history_path: str | Path | None = None,
) -> QualityReport:
    """Open a warehouse, run the catalog, and persist report artifacts."""
    resolved_config = config or DQConfig()
    resolved_checks = tuple(checks) if checks is not None else build_default_checks(resolved_config)
    warehouse = Path(warehouse_path)
    if not warehouse.exists():
        raise FileNotFoundError(f"warehouse not found: {warehouse}")

    connection = duckdb.connect(str(warehouse), read_only=True)
    try:
        results = run_checks(connection, resolved_checks)
    finally:
        connection.close()

    report = build_report(
        results=results,
        run_id=run_id,
        warehouse=str(warehouse),
        raw_source=raw_source,
        fail_on=resolved_config.fail_on,
    )
    resolved_history = (
        Path(history_path) if history_path is not None else resolved_config.history_path
    )
    persist_report(
        report,
        report_dir=report_dir,
        history_path=resolved_history,
    )
    return report


def persist_report(
    report: QualityReport,
    *,
    report_dir: str | Path | None = None,
    history_path: str | Path | None = None,
) -> list[Path]:
    """Write JSON, human summary, and history artifacts. Returns written paths."""
    written: list[Path] = []
    if report_dir is not None:
        directory = Path(report_dir)
        written.append(write_json_report(report, directory / "report.json"))
        written.append(write_human_summary(report, directory / "summary.txt"))
    if history_path is not None:
        written.append(append_history(report, history_path))
    return written


def write_json_report(report: QualityReport, path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(report.as_dict(), indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    return target


def write_human_summary(report: QualityReport, path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(report.human_summary() + "\n", encoding="utf-8")
    return target


def append_history(report: QualityReport, path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    record: dict[str, Any] = report.history_record()
    with target.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, default=str) + "\n")
    return target
