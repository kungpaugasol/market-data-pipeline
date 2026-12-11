"""Unit tests for the recovery primitives: retry, checkpoint, dead-letter, executor."""

from __future__ import annotations

from pathlib import Path

import pytest

from recovery import (
    CheckpointStore,
    DeadLetterQueue,
    RetryPolicy,
    execute_partition,
    fingerprint_payload,
    is_transient,
    retry_call,
)


def test_retry_call_retries_transient_then_succeeds():
    calls: list[int] = []
    sleeps: list[float] = []

    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise TimeoutError("upstream timed out")
        return "ok"

    policy = RetryPolicy(max_attempts=3, initial_backoff=0.5, max_backoff=2.0)
    assert retry_call(flaky, policy=policy, sleep=sleeps.append) == "ok"
    assert len(calls) == 3
    assert sleeps == [0.5, 1.0]


def test_retry_call_does_not_retry_permanent_failure():
    sleeps: list[float] = []

    def bad() -> None:
        raise ValueError("invalid configuration")

    with pytest.raises(ValueError, match="invalid configuration"):
        retry_call(bad, policy=RetryPolicy(max_attempts=5), sleep=sleeps.append)
    assert sleeps == []


def test_retry_call_exhausts_and_preserves_error():
    sleeps: list[float] = []

    def always() -> None:
        raise ConnectionResetError("connection reset by peer")

    policy = RetryPolicy(max_attempts=3, initial_backoff=1.0, max_backoff=5.0)
    with pytest.raises(ConnectionResetError):
        retry_call(always, policy=policy, sleep=sleeps.append)
    assert sleeps == [1.0, 2.0]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_attempts": 0},
        {"initial_backoff": -1.0},
        {"initial_backoff": 2.0, "max_backoff": 1.0},
        {"multiplier": 0.5},
        {"jitter": 2.0},
    ],
)
def test_retry_policy_rejects_invalid_values(kwargs):
    with pytest.raises(ValueError):
        RetryPolicy(**kwargs)


def test_is_transient_classifies_common_failures():
    assert is_transient(TimeoutError("timed out"))
    assert is_transient(ConnectionResetError("reset"))
    assert is_transient(RuntimeError("HTTP 503 Service Unavailable"))
    assert is_transient(RuntimeError("database is locked"))
    assert not is_transient(ValueError("bad schema"))
    assert not is_transient(RuntimeError("boom"))


def test_fingerprint_is_order_independent_and_sensitive():
    assert fingerprint_payload({"a": 1, "b": 2}) == fingerprint_payload({"b": 2, "a": 1})
    assert fingerprint_payload({"a": 1}) != fingerprint_payload({"a": 2})


def test_checkpoint_roundtrip_and_resume(tmp_path):
    path = tmp_path / "checkpoint.json"
    store = CheckpointStore(path, run_id="run-1", fingerprint="fp-1")
    assert store.load(resume=True).resumed is True

    store.begin_task("ingest", "task-fp")
    store.mark_partition("ingest", "symbol=AAPL", "succeeded", attempts=1, detail="10")
    store.complete_task("ingest", "succeeded", detail="ok", attempts=1)
    assert store.should_skip_task("ingest", "task-fp")
    assert store.is_partition_succeeded("ingest", "symbol=AAPL")
    assert not path.with_name(path.name + ".tmp").exists()

    reopened = CheckpointStore(path, run_id="run-1", fingerprint="fp-1")
    report = reopened.load(resume=True)
    assert report.completed_tasks == 1
    assert reopened.should_skip_task("ingest", "task-fp")
    assert not reopened.should_skip_task("ingest", "different-fp")
    assert reopened.summary()["tasks"]["ingest"]["partitions"] == {"symbol=AAPL": "succeeded"}


def test_checkpoint_corrupt_file_is_archived(tmp_path):
    path = tmp_path / "checkpoint.json"
    path.write_text("{not valid json", encoding="utf-8")

    store = CheckpointStore(path, run_id="run-1", fingerprint="fp-1")
    report = store.load(resume=True)

    assert report.discarded is True
    assert report.reason == "corrupt"
    assert report.archived_path is not None
    assert Path(report.archived_path).exists()
    assert store.tasks == {}


def test_checkpoint_non_object_json_is_archived(tmp_path):
    path = tmp_path / "checkpoint.json"
    path.write_text("[]", encoding="utf-8")

    store = CheckpointStore(path, run_id="run-1", fingerprint="fp-1")
    report = store.load(resume=True)

    assert report.discarded is True
    assert report.reason == "corrupt"
    assert store.tasks == {}


def test_checkpoint_fingerprint_mismatch_starts_fresh(tmp_path):
    path = tmp_path / "checkpoint.json"
    first = CheckpointStore(path, run_id="run-1", fingerprint="fp-A")
    first.load()
    first.begin_task("validate", "task-fp")
    first.complete_task("validate", "succeeded", detail="ok")

    second = CheckpointStore(path, run_id="run-1", fingerprint="fp-B")
    report = second.load(resume=True)

    assert report.discarded is True
    assert report.reason == "fingerprint"
    assert second.tasks == {}


def test_checkpoint_resume_disabled_archives_prior_state(tmp_path):
    path = tmp_path / "checkpoint.json"
    first = CheckpointStore(path, run_id="run-1", fingerprint="fp")
    first.load()
    first.begin_task("validate", "task-fp")
    first.complete_task("validate", "succeeded", detail="ok")

    second = CheckpointStore(path, run_id="run-1", fingerprint="fp")
    report = second.load(resume=False)

    assert report.discarded is True
    assert report.reason == "resume_disabled"
    assert report.archived_path is not None
    assert second.tasks == {}


def test_dead_letter_queue_appends_and_reads(tmp_path):
    path = tmp_path / "dead_letter.jsonl"
    queue = DeadLetterQueue(path, run_id="run-1")

    first = queue.add(
        task="ingest",
        partition="symbol=BAD",
        error="ValueError: poison",
        attempts=3,
        payload={"symbol": "BAD"},
    )
    queue.add(
        task="ingest",
        partition="symbol=BAD2",
        error="timeout",
        retryable=True,
        stage="partition",
    )

    assert path.read_text(encoding="utf-8").count("\n") == 2
    entries = queue.entries()
    assert [entry.partition for entry in entries] == ["symbol=BAD", "symbol=BAD2"]
    assert entries[0].payload == {"symbol": "BAD"}
    assert entries[0].record_id == first.record_id
    assert entries[1].retryable is True
    assert queue.count() == 2


def test_dead_letter_queue_skips_unreadable_lines(tmp_path):
    path = tmp_path / "dead_letter.jsonl"
    path.write_text('{"task": "ok"}\nnot-json\n', encoding="utf-8")

    entries = DeadLetterQueue(path, run_id="run-1").entries()
    assert len(entries) == 1
    assert entries[0].task == "ok"


def _emit_into(events: list[tuple[str, dict]]) -> object:
    def emit(event: str, **fields: object) -> None:
        events.append((event, fields))

    return emit


def test_execute_partition_skips_completed_and_quarantines_poison(tmp_path):
    checkpoint = CheckpointStore(tmp_path / "checkpoint.json", run_id="run", fingerprint="fp")
    checkpoint.load()
    dead_letter = DeadLetterQueue(tmp_path / "dead_letter.jsonl", run_id="run")
    events: list[tuple[str, dict]] = []
    emit = _emit_into(events)
    calls: list[int] = []

    def good() -> int:
        calls.append(1)
        return 7

    first = execute_partition(
        "symbol=AAPL",
        good,
        task="ingest",
        run_id="run",
        checkpoint=checkpoint,
        dead_letter=dead_letter,
        policy=RetryPolicy(max_attempts=1),
        emit=emit,
    )
    assert first.status == "succeeded"
    assert first.value == 7
    assert checkpoint.is_partition_succeeded("ingest", "symbol=AAPL")

    second = execute_partition(
        "symbol=AAPL",
        good,
        task="ingest",
        run_id="run",
        checkpoint=checkpoint,
        dead_letter=dead_letter,
        policy=RetryPolicy(max_attempts=1),
        emit=emit,
    )
    assert second.status == "skipped"
    assert len(calls) == 1
    assert dead_letter.count() == 0

    def poison() -> None:
        raise ValueError("bad record")

    third = execute_partition(
        "symbol=BAD",
        poison,
        task="ingest",
        run_id="run",
        checkpoint=checkpoint,
        dead_letter=dead_letter,
        policy=RetryPolicy(max_attempts=2, initial_backoff=0.0),
        payload={"symbol": "BAD"},
        emit=emit,
    )
    assert third.status == "quarantined"
    assert third.attempts == 1  # ValueError is permanent, so no retry
    assert third.dead_letter is not None
    assert dead_letter.count() == 1
    entry = dead_letter.entries()[0]
    assert entry.partition == "symbol=BAD"
    assert entry.payload == {"symbol": "BAD"}
    assert checkpoint.task_state("ingest").partitions["symbol=BAD"].status == "quarantined"
    assert [event for event, _ in events].count("partition_quarantined") == 1


def test_execute_partition_retries_transient_failures(tmp_path):
    checkpoint = CheckpointStore(tmp_path / "checkpoint.json", run_id="run", fingerprint="fp")
    checkpoint.load()
    dead_letter = DeadLetterQueue(tmp_path / "dead_letter.jsonl", run_id="run")
    events: list[tuple[str, dict]] = []
    emit = _emit_into(events)
    calls: list[int] = []

    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise TimeoutError("timed out")
        return "done"

    outcome = execute_partition(
        "symbol=AAPL",
        flaky,
        task="ingest",
        run_id="run",
        checkpoint=checkpoint,
        dead_letter=dead_letter,
        policy=RetryPolicy(max_attempts=3, initial_backoff=0.0, max_backoff=0.0),
        emit=emit,
    )

    assert outcome.status == "succeeded"
    assert outcome.attempts == 3
    assert len(calls) == 3
    assert [event for event, _ in events].count("partition_retry") == 2
    assert dead_letter.count() == 0
