"""Unit coverage for the data-quality checks, gate, and report artifacts."""

from __future__ import annotations

import json
from datetime import date, datetime

import duckdb
import pytest

from data_quality.checks import (
    FreshnessCheck,
    NullCheck,
    ReferentialIntegrityCheck,
    RowCountCheck,
    UniqueCheck,
)
from data_quality.config import DQConfig, DQConfigError, load_dq_config
from data_quality.engine import (
    append_history,
    build_default_checks,
    build_report,
    evaluate_gate,
    persist_report,
    run_checks,
)
from data_quality.models import CheckResult, CheckStatus, GateDecision, Severity

ENV_KEYS = (
    "MDP_DQ_FAIL_ON",
    "MDP_DQ_MAX_AGE_DAYS",
    "MDP_DQ_AS_OF",
    "MDP_DQ_MIN_FACT_ROWS",
    "MDP_DQ_MIN_SYMBOLS",
    "MDP_DQ_HISTORY_PATH",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def connection():
    conn = duckdb.connect()
    _seed_warehouse(conn)
    yield conn
    conn.close()


def _seed_warehouse(
    connection: duckdb.DuckDBPyConnection,
    *,
    null_close: bool = False,
    duplicate_grain: bool = False,
    orphan_symbol: bool = False,
) -> None:
    connection.execute("create table dim_date (date_key integer)")
    connection.execute("insert into dim_date select 20240101 + i from range(365) as t(i)")
    connection.execute("create table dim_symbol (symbol_key integer, symbol varchar)")
    connection.execute("insert into dim_symbol values (1, 'aapl'), (2, 'msft'), (3, 'nvda')")
    connection.execute(
        "create table stg_daily_ohlcv (symbol varchar, trade_date date, close double)"
    )
    connection.execute(
        "insert into stg_daily_ohlcv values "
        "('aapl', DATE '2024-01-02', 185.0), "
        "('msft', DATE '2024-01-02', 370.0), "
        "('nvda', DATE '2024-01-02', 48.0)"
    )
    connection.execute(
        "create table fct_daily_ohlcv "
        "(symbol_key integer, date_key integer, close double, volume bigint, trade_date date)"
    )
    if null_close:
        connection.execute(
            "insert into fct_daily_ohlcv values (1, 20240102, NULL, 1000, DATE '2024-01-02')"
        )
    else:
        connection.execute(
            "insert into fct_daily_ohlcv values (1, 20240102, 185.0, 1000, DATE '2024-01-02')"
        )
    connection.execute(
        "insert into fct_daily_ohlcv values (2, 20240102, 370.0, 2000, DATE '2024-01-02')"
    )
    connection.execute(
        "insert into fct_daily_ohlcv values (3, 20240102, 48.0, 3000, DATE '2024-01-02')"
    )
    if duplicate_grain:
        connection.execute(
            "insert into fct_daily_ohlcv values (1, 20240102, 186.0, 900, DATE '2024-01-02')"
        )
    if orphan_symbol:
        connection.execute(
            "insert into fct_daily_ohlcv values (99, 20240103, 10.0, 1, DATE '2024-01-03')"
        )


def _result(name: str, severity: Severity, status: CheckStatus) -> CheckResult:
    return CheckResult(
        name=name,
        kind="nulls",
        table="fct_daily_ohlcv",
        severity=severity,
        status=status,
        observed={},
        expected={},
        detail="",
    )


def test_null_check_passes_on_clean_table(connection):
    result = NullCheck(
        name="fct_required_fields_not_null",
        table="fct_daily_ohlcv",
        columns=("symbol_key", "date_key", "close", "volume"),
        severity=Severity.CRITICAL,
    ).evaluate(connection)
    assert result.status is CheckStatus.PASSED
    assert result.observed["rows"] == 3


def test_null_check_fails_and_reports_column(connection):
    connection.execute(
        "insert into fct_daily_ohlcv values (1, 20240103, NULL, 10, DATE '2024-01-03')"
    )
    result = NullCheck(
        name="fct_required_fields_not_null",
        table="fct_daily_ohlcv",
        columns=("symbol_key", "date_key", "close", "volume"),
        severity=Severity.CRITICAL,
    ).evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["columns"]["close"]["nulls"] == 1
    assert "close" in result.detail


def test_unique_check_pass_and_fail(connection):
    check = UniqueCheck(
        name="fct_grain_unique",
        table="fct_daily_ohlcv",
        columns=("symbol_key", "date_key"),
        severity=Severity.CRITICAL,
    )
    assert check.evaluate(connection).status is CheckStatus.PASSED

    connection.execute(
        "insert into fct_daily_ohlcv values (1, 20240102, 186.0, 900, DATE '2024-01-02')"
    )
    result = check.evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["duplicate_key_groups"] == 1
    assert result.observed["duplicate_rows"] == 1


def test_referential_integrity_pass_and_fail(connection):
    check = ReferentialIntegrityCheck(
        name="fct_dim_symbol_fk",
        table="fct_daily_ohlcv",
        column="symbol_key",
        ref_table="dim_symbol",
        ref_column="symbol_key",
        severity=Severity.CRITICAL,
    )
    assert check.evaluate(connection).status is CheckStatus.PASSED

    connection.execute(
        "insert into fct_daily_ohlcv values (99, 20240103, 10.0, 1, DATE '2024-01-03')"
    )
    result = check.evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["orphan_rows"] == 1


def test_row_count_check_bands(connection):
    check = RowCountCheck(
        name="fct_min_rows",
        table="fct_daily_ohlcv",
        severity=Severity.CRITICAL,
        min_rows=3,
    )
    assert check.evaluate(connection).status is CheckStatus.PASSED

    too_many = RowCountCheck(
        name="fct_max_rows",
        table="fct_daily_ohlcv",
        severity=Severity.WARNING,
        min_rows=1,
        max_rows=2,
    )
    result = too_many.evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["row_count"] == 3

    too_few = RowCountCheck(
        name="fct_min_rows",
        table="fct_daily_ohlcv",
        severity=Severity.CRITICAL,
        min_rows=10,
    )
    assert too_few.evaluate(connection).status is CheckStatus.FAILED


def test_freshness_check_pass_fail_and_empty(connection):
    fresh = FreshnessCheck(
        name="fct_freshness",
        table="fct_daily_ohlcv",
        column="trade_date",
        as_of=date(2024, 1, 2),
        max_age_days=1,
        severity=Severity.WARNING,
    )
    assert fresh.evaluate(connection).status is CheckStatus.PASSED

    stale = FreshnessCheck(
        name="fct_freshness",
        table="fct_daily_ohlcv",
        column="trade_date",
        as_of=date(2024, 2, 1),
        max_age_days=7,
        severity=Severity.WARNING,
    )
    result = stale.evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["age_days"] == 30

    empty_as_of = FreshnessCheck(
        name="empty_freshness",
        table="stg_daily_ohlcv",
        column="trade_date",
        as_of=date(2024, 1, 2),
        max_age_days=7,
        severity=Severity.WARNING,
    )
    connection.execute("delete from stg_daily_ohlcv")
    result = empty_as_of.evaluate(connection)
    assert result.status is CheckStatus.FAILED
    assert result.observed["max_value"] is None


def test_missing_table_is_reported_as_error(connection):
    result = NullCheck(
        name="missing_table",
        table="does_not_exist",
        columns=("id",),
        severity=Severity.CRITICAL,
    ).evaluate(connection)
    assert result.status is CheckStatus.ERROR
    assert "does_not_exist" in result.detail


def test_default_catalog_passes_on_clean_warehouse(connection):
    config = DQConfig(as_of=date(2024, 1, 2), max_age_days=7)
    results = run_checks(connection, build_default_checks(config))
    report = build_report(
        results=results,
        run_id="pass",
        warehouse=":memory:",
        raw_source="seed",
        fail_on="critical",
    )
    assert report.status == "passed"
    assert report.gate == GateDecision.PASS.value
    assert report.summary()["total"] == len(build_default_checks(config))
    assert all(result.status is CheckStatus.PASSED for result in results)


def test_default_catalog_fails_on_null_close(connection):
    connection.execute(
        "insert into fct_daily_ohlcv values (1, 20240103, NULL, 10, DATE '2024-01-03')"
    )
    config = DQConfig(as_of=date(2024, 1, 2), max_age_days=7)
    results = run_checks(connection, build_default_checks(config))
    report = build_report(
        results=results,
        run_id="fail",
        warehouse=":memory:",
        raw_source="parquet",
        fail_on="critical",
    )
    assert report.status == "failed"
    assert report.gate == GateDecision.FAIL.value
    failed = {result.name for result in results if result.status is not CheckStatus.PASSED}
    assert "fct_required_fields_not_null" in failed


def test_gate_policy_is_configurable():
    critical_failure = [_result("critical", Severity.CRITICAL, CheckStatus.FAILED)]
    warning_failure = [_result("warning", Severity.WARNING, CheckStatus.FAILED)]
    info_failure = [_result("info", Severity.INFO, CheckStatus.FAILED)]
    clean = [_result("ok", Severity.CRITICAL, CheckStatus.PASSED)]

    assert evaluate_gate(clean, "critical") == ("passed", "pass")
    assert evaluate_gate(warning_failure, "critical") == ("warned", "pass")
    assert evaluate_gate(warning_failure, "warning") == ("warned", "fail")
    assert evaluate_gate(info_failure, "warning") == ("warned", "pass")
    assert evaluate_gate(critical_failure, "critical") == ("failed", "fail")
    assert evaluate_gate(critical_failure, "never") == ("failed", "pass")


def test_persist_report_writes_json_summary_and_history(connection, tmp_path):
    results = run_checks(connection, build_default_checks(DQConfig(as_of=date(2024, 1, 2))))
    report = build_report(
        results=results,
        run_id="run-42",
        warehouse=":memory:",
        raw_source="seed",
        fail_on="critical",
        generated_at=datetime(2026, 12, 11, 12, 0, 0),
    )
    report_dir = tmp_path / "report"
    history_path = tmp_path / "history.jsonl"

    written = persist_report(report, report_dir=report_dir, history_path=history_path)
    assert {path.name for path in written} == {"report.json", "summary.txt", "history.jsonl"}

    payload = json.loads((report_dir / "report.json").read_text())
    assert payload["report_version"] == 1
    assert payload["run_id"] == "run-42"
    assert payload["status"] == "passed"
    assert payload["gate"] == "pass"
    assert payload["summary"]["total"] == len(results)
    assert len(payload["checks"]) == len(results)

    summary_text = (report_dir / "summary.txt").read_text()
    assert "Data quality report - run run-42" in summary_text
    assert "PASS" in summary_text

    append_history(report, history_path)
    lines = history_path.read_text().splitlines()
    assert len(lines) == 2
    record = json.loads(lines[0])
    assert record["run_id"] == "run-42"
    assert record["status"] == "passed"
    assert record["checks"]["fct_grain_unique"] == "passed"


def test_load_dq_config_defaults_and_env(monkeypatch, tmp_path):
    config = load_dq_config()
    assert config.fail_on == "critical"
    assert config.max_age_days == 7
    assert isinstance(config.reference_date(), date)
    assert config.history_path is not None
    assert config.history_path.name == "history.jsonl"

    history_path = tmp_path / "dq" / "history.jsonl"
    monkeypatch.setenv("MDP_DQ_FAIL_ON", "warning")
    monkeypatch.setenv("MDP_DQ_MAX_AGE_DAYS", "3")
    monkeypatch.setenv("MDP_DQ_AS_OF", "2024-01-08")
    monkeypatch.setenv("MDP_DQ_MIN_FACT_ROWS", "5")
    monkeypatch.setenv("MDP_DQ_MIN_SYMBOLS", "2")
    monkeypatch.setenv("MDP_DQ_HISTORY_PATH", str(history_path))

    config = load_dq_config()
    assert config.fail_on == "warning"
    assert config.max_age_days == 3
    assert config.as_of == date(2024, 1, 8)
    assert config.min_fact_rows == 5
    assert config.min_symbols == 2
    assert config.history_path == history_path.resolve()


def test_load_dq_config_rejects_invalid_values(monkeypatch):
    monkeypatch.setenv("MDP_DQ_FAIL_ON", "sometimes")
    with pytest.raises(DQConfigError):
        load_dq_config()
    monkeypatch.setenv("MDP_DQ_FAIL_ON", "critical")
    monkeypatch.setenv("MDP_DQ_MAX_AGE_DAYS", "-1")
    with pytest.raises(DQConfigError):
        load_dq_config()
    monkeypatch.setenv("MDP_DQ_MAX_AGE_DAYS", "7")
    monkeypatch.setenv("MDP_DQ_AS_OF", "not-a-date")
    with pytest.raises(DQConfigError):
        load_dq_config()
