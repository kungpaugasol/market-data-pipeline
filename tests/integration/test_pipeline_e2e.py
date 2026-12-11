"""End-to-end integration coverage for the orchestrated pipeline.

These tests exercise the real dependency chain: fixture Parquet -> orchestrator
-> dbt CLI -> DuckDB -> mart tables -> run ledger. They are excluded from
``make check`` and run via ``make test-integration``.
"""

from __future__ import annotations

import json

import pytest

pytestmark = pytest.mark.integration


def test_happy_path_builds_star_schema_and_records_metrics(harness):
    partitions = harness.seed_fixture("bronze_happy.csv")
    assert len(partitions) == 6

    assert harness.run() == 0

    summary = harness.summary()
    assert summary["status"] == "succeeded"
    assert summary["row_counts"] == {
        "dim_date": 4018,
        "dim_symbol": 4,
        "fct_daily_ohlcv": 6,
    }

    statuses = harness.statuses(summary)
    assert statuses["ingest"] == "skipped"
    assert statuses["dbt_seed"] == "succeeded"
    assert statuses["dbt_run"] == "succeeded"
    assert statuses["dbt_test"] == "succeeded"
    assert statuses["summarize"] == "succeeded"
    assert statuses["dq_check"] == "succeeded"

    for task in (
        "validate",
        "dbt_deps",
        "ingest",
        "dbt_seed",
        "dbt_run",
        "dbt_test",
        "summarize",
        "dq_check",
    ):
        assert (harness.run_dir / "tasks" / f"{task}.json").is_file()

    report = json.loads((harness.run_dir / "data_quality" / "report.json").read_text())
    assert report["status"] in {"passed", "warned"}
    assert report["gate"] == "pass"
    assert report["summary"]["total"] == len(report["checks"])
    assert (harness.run_dir / "data_quality" / "summary.txt").is_file()
    history = (harness.workspace.run_root / "data_quality" / "history.jsonl").read_text()
    assert json.loads(history.splitlines()[-1])["run_id"] == harness.settings.run_id

    events = harness.events()
    assert events[0]["event"] == "pipeline_start"
    assert events[-1]["event"] == "pipeline_end"
    assert events[-1]["status"] == "succeeded"
    metrics = [event for event in events if event["event"] == "pipeline_metrics"]
    assert metrics[-1]["row_counts"] == summary["row_counts"]
    quality = [event for event in events if event["event"] == "data_quality_report"]
    assert quality[-1]["gate"] == "pass"

    # Intermediate state: staging deduplicates by latest ingestion_ts.
    staged = harness.query(
        "select close from stg_daily_ohlcv where symbol = 'aapl' and trade_date = DATE '2024-01-02'"
    )
    assert len(staged) == 1
    assert staged[0][0] == pytest.approx(190.0)

    # Final artifact: derived measures land in the fact table.
    fact = harness.query(
        "select close, dollar_volume from fct_daily_ohlcv "
        "where symbol = 'aapl' and trade_date = DATE '2024-01-02'"
    )
    assert len(fact) == 1
    assert fact[0][0] == pytest.approx(190.0)
    assert fact[0][1] == pytest.approx(190.0 * 90_000_000)
    assert harness.query("select count(*) from fct_daily_ohlcv") == [(6,)]


def test_empty_input_fails_at_summary_guard(harness):
    harness.seed_empty()

    assert harness.run() == 1

    summary = harness.summary()
    statuses = harness.statuses(summary)
    assert summary["status"] == "failed"
    assert statuses["dbt_run"] == "succeeded"
    assert statuses["dbt_test"] == "succeeded"
    assert statuses["summarize"] == "failed"
    assert "row_counts" not in summary

    # Intermediate state: the fact table was built but contains no rows.
    assert harness.query("select count(*) from fct_daily_ohlcv") == [(0,)]
    summarize = next(task for task in summary["tasks"] if task["task"] == "summarize")
    assert "fact table is empty" in summarize["error"]


def test_malformed_input_fails_during_dbt_run(harness):
    harness.seed_fixture("bronze_missing_close.csv")

    assert harness.run() == 1

    summary = harness.summary()
    statuses = harness.statuses(summary)
    assert summary["status"] == "failed"
    assert statuses["dbt_run"] == "failed"
    assert "dbt_test" not in statuses
    assert "summarize" not in statuses
    assert (harness.run_dir / "tasks" / "dbt_run.json").is_file()
    assert not (harness.run_dir / "tasks" / "dbt_test.json").exists()

    failure = next(
        event
        for event in harness.events()
        if event["event"] == "task_end" and event.get("task") == "dbt_run"
    )
    output = f"{failure.get('stdout', '')}{failure.get('stderr', '')}".lower()
    assert "close" in output or "binder" in output


def test_mid_pipeline_failure_stops_before_summarize(harness):
    harness.seed_fixture("bronze_null_close.csv")

    assert harness.run() == 1

    summary = harness.summary()
    statuses = harness.statuses(summary)
    assert summary["status"] == "failed"
    assert statuses["dbt_run"] == "succeeded"
    assert statuses["dbt_test"] == "failed"
    assert "summarize" not in statuses
    assert not (harness.run_dir / "tasks" / "summarize.json").exists()

    # Intermediate state: dbt built the fact table, then the test gate rejected
    # the null measure before metrics could be emitted.
    assert harness.query("select count(*) from fct_daily_ohlcv") == [(2,)]
    assert harness.query("select count(*) from fct_daily_ohlcv where close is null") == [(1,)]

    failure = next(
        event
        for event in harness.events()
        if event["event"] == "task_end" and event.get("task") == "dbt_test"
    )
    output = f"{failure.get('stdout', '')}{failure.get('stderr', '')}".lower()
    assert "not_null" in output or "fail" in output


def test_incremental_rerun_upserts_late_arrivals_without_duplicates(harness):
    harness.seed_fixture("bronze_happy.csv")
    assert harness.run() == 0
    assert harness.query("select count(*) from fct_daily_ohlcv") == [(6,)]
    assert str(harness.query("select max(trade_date) from fct_daily_ohlcv")[0][0]) == "2024-01-04"

    # Second run re-reads the lookback window and applies records that arrived
    # out of order: a brand-new earlier day plus a corrected existing day.
    harness.seed_fixture("bronze_late_arrival.csv")
    assert harness.run() == 0

    summary = harness.summary()
    assert summary["status"] == "succeeded"
    assert summary["row_counts"]["fct_daily_ohlcv"] == 7
    assert str(harness.query("select max(trade_date) from fct_daily_ohlcv")[0][0]) == "2024-01-04"

    assert harness.query(
        "select close from fct_daily_ohlcv where symbol = 'aapl' and trade_date = DATE '2023-12-29'"
    ) == [(pytest.approx(181.50),)]
    assert harness.query(
        "select close from fct_daily_ohlcv where symbol = 'aapl' and trade_date = DATE '2024-01-03'"
    ) == [(pytest.approx(188.00),)]

    # The corrected day recomputes its return from the prior trading day.
    daily_return = harness.query(
        "select daily_return from fct_daily_ohlcv "
        "where symbol = 'aapl' and trade_date = DATE '2024-01-03'"
    )
    assert daily_return[0][0] == pytest.approx(188.00 / 190.00 - 1)

    duplicates = harness.query(
        "select count(*) from ("
        "  select symbol_key, date_key, count(*) as n"
        "  from fct_daily_ohlcv group by 1, 2 having n > 1"
        ")"
    )
    assert duplicates == [(0,)]

    # A third run with unchanged bronze data is a no-op for the fact grain.
    assert harness.run() == 0
    assert harness.query("select count(*) from fct_daily_ohlcv") == [(7,)]
    assert harness.query(
        "select count(*) from ("
        "  select symbol_key, date_key, count(*) as n"
        "  from fct_daily_ohlcv group by 1, 2 having n > 1"
        ")"
    ) == [(0,)]
