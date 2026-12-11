import io
import json

import pytest

from orchestration import runner
from orchestration.config import ConfigError, load_settings
from orchestration.dag import DAGError, Task, TaskResult, describe, topological_order
from orchestration.logging_utils import EventLogger
from orchestration.tasks import TASKS, TaskError

ENV_KEYS = (
    "MDP_RAW_SOURCE",
    "MDP_SKIP_INGEST",
    "MDP_INGEST_STRICT",
    "MDP_FULL_REFRESH",
    "MDP_INCREMENTAL_LOOKBACK_DAYS",
    "MDP_BACKFILL_START",
    "MDP_BACKFILL_END",
    "MDP_BACKFILL_CHUNK_DAYS",
    "MDP_BACKFILL_STATE_DIR",
    "MDP_BACKFILL_RESUME",
    "MDP_SYMBOLS",
    "MDP_TARGET_DATE",
    "MDP_BRONZE_ROOT",
    "MDP_UNIVERSE_PATH",
    "MDP_DBT_DIR",
    "MDP_DUCKDB_PATH",
    "MDP_RUN_ROOT",
    "MDP_RUN_ID",
    "MDP_DBT_CMD",
    "MDP_LOG_FORMAT",
    "BRONZE_ROOT",
    "UNIVERSE_PATH",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def _ok(_ctx):
    return TaskResult.succeeded("ok")


def test_topological_order_respects_dependencies():
    tasks = (
        Task("c", _ok, depends_on=("a", "b")),
        Task("a", _ok),
        Task("b", _ok, depends_on=("a",)),
    )
    assert [task.name for task in topological_order(tasks)] == ["a", "b", "c"]


def test_topological_order_rejects_unknown_dependency():
    with pytest.raises(DAGError, match="unknown task"):
        topological_order((Task("a", _ok, depends_on=("missing",)),))


def test_topological_order_detects_cycle():
    tasks = (
        Task("a", _ok, depends_on=("b",)),
        Task("b", _ok, depends_on=("a",)),
    )
    with pytest.raises(DAGError, match="cycle"):
        topological_order(tasks)


def test_declared_pipeline_dag_is_valid():
    ordered = topological_order(TASKS)
    names = [task.name for task in ordered]
    assert names.index("validate") < names.index("ingest")
    assert names.index("ingest") < names.index("dbt_run")
    assert names.index("dbt_run") < names.index("dbt_test")
    assert names[-1] == "summarize"
    assert len(describe(TASKS)) == len(TASKS)


def test_load_settings_defaults():
    settings = load_settings()
    assert settings.raw_source == "parquet"
    assert settings.use_seed is False
    assert settings.dbt_dir.name == "market_data_dbt"
    assert settings.dbt_dir.is_absolute()
    assert settings.bronze_root.is_absolute()
    assert settings.run_dir.parent == settings.run_root
    assert settings.dbt_vars()["raw_source"] == "parquet"
    assert settings.full_refresh is False
    assert settings.incremental_lookback_days == 7
    assert settings.dbt_vars()["incremental_lookback_days"] == "7"


def test_load_settings_env_overrides(monkeypatch):
    monkeypatch.setenv("MDP_RAW_SOURCE", "seed")
    monkeypatch.setenv("MDP_SYMBOLS", "aapl, msft")
    monkeypatch.setenv("MDP_SKIP_INGEST", "1")
    monkeypatch.setenv("MDP_FULL_REFRESH", "1")
    monkeypatch.setenv("MDP_INCREMENTAL_LOOKBACK_DAYS", "14")
    monkeypatch.setenv("MDP_RUN_ID", "unit-run")

    settings = load_settings()
    assert settings.raw_source == "seed"
    assert settings.symbols == ("AAPL", "MSFT")
    assert settings.skip_ingest is True
    assert settings.run_id == "unit-run"
    assert settings.ingest_enabled is False
    assert settings.full_refresh is True
    assert settings.incremental_lookback_days == 14


def test_load_settings_rejects_bad_source(monkeypatch):
    monkeypatch.setenv("MDP_RAW_SOURCE", "bogus")
    with pytest.raises(ConfigError):
        load_settings()


def test_load_settings_rejects_bad_lookback(monkeypatch):
    monkeypatch.setenv("MDP_INCREMENTAL_LOOKBACK_DAYS", "-1")
    with pytest.raises(ConfigError):
        load_settings()
    monkeypatch.setenv("MDP_INCREMENTAL_LOOKBACK_DAYS", "not-a-number")
    with pytest.raises(ConfigError):
        load_settings()


def test_load_settings_backfill_range(monkeypatch):
    monkeypatch.setenv("MDP_BACKFILL_START", "2024-01-01")
    monkeypatch.setenv("MDP_BACKFILL_END", "2024-01-31")
    monkeypatch.setenv("MDP_BACKFILL_CHUNK_DAYS", "7")

    settings = load_settings()

    assert settings.backfill_enabled is True
    assert settings.backfill_start == "2024-01-01"
    assert settings.backfill_end == "2024-01-31"
    assert settings.backfill_chunk_days == 7
    assert settings.backfill_resume is True
    assert settings.backfill_state_dir.name == "backfill"


def test_load_settings_rejects_invalid_backfill(monkeypatch):
    monkeypatch.setenv("MDP_BACKFILL_START", "2024-01-01")
    with pytest.raises(ConfigError):
        load_settings()

    monkeypatch.setenv("MDP_BACKFILL_END", "2023-12-31")
    with pytest.raises(ConfigError, match="on or before"):
        load_settings()

    monkeypatch.setenv("MDP_BACKFILL_END", "not-a-date")
    with pytest.raises(ConfigError):
        load_settings()

    monkeypatch.delenv("MDP_BACKFILL_START")
    monkeypatch.setenv("MDP_BACKFILL_END", "2024-01-01")
    with pytest.raises(ConfigError):
        load_settings()


def test_event_logger_emits_structured_json():
    stream = io.StringIO()
    logger = EventLogger(stream=stream)
    logger.emit("task_start", task="ingest")
    payload = json.loads(stream.getvalue().strip())
    assert payload["event"] == "task_start"
    assert payload["task"] == "ingest"
    assert payload["level"] == "INFO"
    assert "ts" in payload


def test_runner_aborts_with_nonzero_exit_on_failure(monkeypatch, tmp_path):
    monkeypatch.setenv("MDP_RUN_ROOT", str(tmp_path))
    monkeypatch.setenv("MDP_RUN_ID", "failure-run")
    settings = load_settings(raw_source="seed")

    def boom(_ctx):
        raise TaskError("boom")

    failing_tasks = (
        Task("a", _ok),
        Task("b", boom, depends_on=("a",)),
        Task("c", _ok, depends_on=("b",)),
    )
    monkeypatch.setattr(runner, "TASKS", failing_tasks)

    assert runner.run_pipeline(settings) == 1

    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["status"] == "failed"
    statuses = {task["task"]: task["status"] for task in summary["tasks"]}
    assert statuses == {"a": "succeeded", "b": "failed"}
    assert (settings.run_dir / "tasks" / "b.json").exists()


def test_runner_returns_zero_when_all_tasks_succeed(monkeypatch, tmp_path):
    monkeypatch.setenv("MDP_RUN_ROOT", str(tmp_path))
    monkeypatch.setenv("MDP_RUN_ID", "success-run")
    settings = load_settings(raw_source="seed")

    happy_tasks = (Task("a", _ok), Task("b", _ok, depends_on=("a",)))
    monkeypatch.setattr(runner, "TASKS", happy_tasks)

    assert runner.run_pipeline(settings) == 0
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["status"] == "succeeded"
