"""Crash-resume tests for the orchestrator.

These tests inject fake tasks so they are fast and deterministic. They simulate
a crash *after* a task wrote its side effect but *before* the checkpoint was
updated, then restart with the same run id and assert the pipeline:

* skips tasks whose checkpoint is already complete,
* retries the crashed task and all downstream work,
* and leaves the durable sink with exactly one copy of every record.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestration import runner
from orchestration.config import load_settings
from orchestration.dag import Task, TaskResult
from orchestration.tasks import TaskError

ENV_KEYS = (
    "MDP_RAW_SOURCE",
    "MDP_RUN_ROOT",
    "MDP_RUN_ID",
    "MDP_CHECKPOINT_PATH",
    "MDP_DEAD_LETTER_PATH",
    "MDP_RECOVERY_ENABLED",
    "MDP_RESUME",
    "MDP_RETRY_MAX_ATTEMPTS",
    "MDP_RETRY_INITIAL_BACKOFF",
    "MDP_RETRY_MAX_BACKOFF",
    "MDP_RETRY_MULTIPLIER",
    "MDP_FAIL_ON_QUARANTINE",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


class CrashAfterWrite(RuntimeError):
    """Simulated process crash after a side effect but before checkpointing."""


class IdempotentSink:
    """JSONL sink with an upsert keyed by record id, like a real warehouse."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _read(self) -> dict[int, dict]:
        if not self.path.exists():
            return {}
        records: dict[int, dict] = {}
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                record = json.loads(line)
                records[int(record["id"])] = record
        return records

    def upsert(self, *records: dict) -> None:
        current = self._read()
        for record in records:
            current[int(record["id"])] = record
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        lines = [json.dumps(current[key], sort_keys=True) for key in sorted(current)]
        temporary.write_text("\n".join(lines) + "\n", encoding="utf-8")
        temporary.replace(self.path)

    def ids(self) -> list[int]:
        return sorted(self._read())


def _settings(monkeypatch, tmp_path, run_id: str, **overrides):
    monkeypatch.setenv("MDP_RUN_ROOT", str(tmp_path / "run"))
    monkeypatch.setenv("MDP_RUN_ID", run_id)
    return load_settings(raw_source="seed", run_id=run_id, **overrides)


def _write_tasks(sink: IdempotentSink, *, crash_in_b: bool) -> tuple[Task, ...]:
    def task_a(_ctx):
        sink.upsert({"id": 1}, {"id": 2})
        return TaskResult.succeeded("a wrote 2")

    def task_b(_ctx):
        sink.upsert({"id": 3}, {"id": 4})
        if crash_in_b:
            raise CrashAfterWrite("simulated crash after write, before checkpoint")
        return TaskResult.succeeded("b wrote 2")

    def task_c(_ctx):
        sink.upsert({"id": 5})
        return TaskResult.succeeded("c wrote 1")

    return (
        Task("a", task_a),
        Task("b", task_b, depends_on=("a",)),
        Task("c", task_c, depends_on=("b",)),
    )


def test_crash_mid_run_resumes_with_no_loss_or_duplication(monkeypatch, tmp_path):
    settings = _settings(monkeypatch, tmp_path, "crash-run")
    sink = IdempotentSink(tmp_path / "sink.jsonl")
    monkeypatch.setattr(runner, "TASKS", _write_tasks(sink, crash_in_b=True))

    assert runner.run_pipeline(settings) == 1
    assert sink.ids() == [1, 2, 3, 4]  # b committed before the simulated crash

    first_summary = json.loads((settings.run_dir / "summary.json").read_text())
    statuses = {task["task"]: task["status"] for task in first_summary["tasks"]}
    assert statuses == {"a": "succeeded", "b": "failed"}

    checkpoint = json.loads(settings.checkpoint_path.read_text())
    assert checkpoint["tasks"]["a"]["status"] == "succeeded"
    assert checkpoint["tasks"]["b"]["status"] == "failed"

    # Restart the same run: a is skipped from the checkpoint, b and c run.
    monkeypatch.setattr(runner, "TASKS", _write_tasks(sink, crash_in_b=False))
    assert runner.run_pipeline(settings) == 0

    assert sink.ids() == [1, 2, 3, 4, 5]  # exactly once, despite b writing twice
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["status"] == "succeeded"
    assert summary["recovery"]["tasks_resumed"] == 1
    assert {task["task"]: task["status"] for task in summary["tasks"]} == {
        "a": "succeeded",
        "b": "succeeded",
        "c": "succeeded",
    }

    events = [
        json.loads(line) for line in (settings.run_dir / "pipeline.log").read_text().splitlines()
    ]
    resumed = [event for event in events if event["event"] == "task_resume_skipped"]
    assert [event["task"] for event in resumed] == ["a"]
    assert resumed[0]["recovery_action"] == "resume_checkpoint"


def test_transient_task_failure_retries_with_configured_policy(monkeypatch, tmp_path):
    settings = _settings(
        monkeypatch,
        tmp_path,
        "retry-run",
        retry_max_attempts=3,
        retry_initial_backoff=0.0,
        retry_max_backoff=0.0,
    )
    calls: list[int] = []

    def flaky(_ctx):
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionResetError("connection reset by peer")
        return TaskResult.succeeded("third attempt")

    monkeypatch.setattr(runner, "TASKS", (Task("flaky", flaky),))

    assert runner.run_pipeline(settings) == 0
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["tasks"][0]["attempts"] == 3
    assert summary["recovery"]["retries"] == 2

    events = [
        json.loads(line) for line in (settings.run_dir / "pipeline.log").read_text().splitlines()
    ]
    retries = [event for event in events if event["event"] == "task_retry"]
    assert [event["attempt"] for event in retries] == [1, 2]
    assert all(event["recovery_action"] == "retry" for event in retries)


def test_permanent_task_failure_is_not_retried_and_is_logged(monkeypatch, tmp_path):
    settings = _settings(monkeypatch, tmp_path, "permanent-run", retry_max_attempts=5)

    def boom(_ctx):
        raise TaskError("deterministic dbt failure")

    monkeypatch.setattr(runner, "TASKS", (Task("boom", boom),))

    assert runner.run_pipeline(settings) == 1
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["tasks"][0]["attempts"] == 1
    assert summary["recovery"]["retries"] == 0

    events = [
        json.loads(line) for line in (settings.run_dir / "pipeline.log").read_text().splitlines()
    ]
    assert not [event for event in events if event["event"] == "task_retry"]
    failure = next(event for event in events if event["event"] == "task_failure")
    assert failure["task"] == "boom"
    assert "deterministic dbt failure" in failure["error"]
    assert failure["recovery_action"] == "abort"


def test_rerun_skips_all_completed_tasks(monkeypatch, tmp_path):
    settings = _settings(monkeypatch, tmp_path, "idempotent-run")
    sink = IdempotentSink(tmp_path / "sink.jsonl")
    monkeypatch.setattr(runner, "TASKS", _write_tasks(sink, crash_in_b=False))
    assert runner.run_pipeline(settings) == 0
    assert sink.ids() == [1, 2, 3, 4, 5]

    def should_not_run(_ctx):
        raise AssertionError("completed task should have been resumed, not re-run")

    monkeypatch.setattr(
        runner,
        "TASKS",
        (
            Task("a", should_not_run),
            Task("b", should_not_run, depends_on=("a",)),
            Task("c", should_not_run, depends_on=("b",)),
        ),
    )

    assert runner.run_pipeline(settings) == 0
    assert sink.ids() == [1, 2, 3, 4, 5]
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["recovery"]["tasks_resumed"] == 3


def test_corrupt_checkpoint_recovers_and_reruns(monkeypatch, tmp_path):
    settings = _settings(monkeypatch, tmp_path, "corrupt-run")
    sink = IdempotentSink(tmp_path / "sink.jsonl")
    monkeypatch.setattr(runner, "TASKS", _write_tasks(sink, crash_in_b=False))
    assert runner.run_pipeline(settings) == 0

    settings.checkpoint_path.write_text("{corrupt", encoding="utf-8")

    assert runner.run_pipeline(settings) == 0
    summary = json.loads((settings.run_dir / "summary.json").read_text())
    assert summary["recovery"]["discarded"] is True
    assert summary["recovery"]["discard_reason"] == "corrupt"
    assert sink.ids() == [1, 2, 3, 4, 5]


def test_recovery_status_cli_reports_checkpoint(monkeypatch, tmp_path, capsys):
    settings = _settings(monkeypatch, tmp_path, "status-run")
    monkeypatch.setattr(
        runner,
        "TASKS",
        (Task("a", lambda _ctx: TaskResult.succeeded("ok")),),
    )
    assert runner.run_pipeline(settings) == 0
    capsys.readouterr()  # discard the pipeline event stream from the first run

    from orchestration.__main__ import main

    assert main(["--recovery-status", "--raw-source", "seed", "--run-id", "status-run"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["run_id"] == "status-run"
    assert payload["tasks"]["a"]["status"] == "succeeded"


def test_changed_configuration_invalidates_checkpoint(monkeypatch, tmp_path):
    monkeypatch.setenv("MDP_RUN_ROOT", str(tmp_path / "run"))
    first_settings = load_settings(raw_source="seed", run_id="config-run", symbols="AAPL")
    monkeypatch.setattr(
        runner,
        "TASKS",
        (Task("a", lambda _ctx: TaskResult.succeeded("ok")),),
    )
    assert runner.run_pipeline(first_settings) == 0

    second_settings = load_settings(raw_source="seed", run_id="config-run", symbols="MSFT")
    assert runner.run_pipeline(second_settings) == 0
    summary = json.loads((second_settings.run_dir / "summary.json").read_text())
    assert summary["recovery"]["discarded"] is True
    assert summary["recovery"]["discard_reason"] == "fingerprint"
