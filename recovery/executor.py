"""Partition executor: checkpoint, retry, and quarantine in one place.

Ingestion work is naturally partitioned (per symbol, per date range). Wrapping
each partition in :func:`execute_partition` gives the pipeline the same
guarantees at partition scope that the orchestrator provides at task scope:

* completed partitions are skipped on resume and never re-fetched,
* transient failures are retried with the configured backoff,
* failures that exhaust retries are written to the dead-letter ledger,
* every transition emits a structured event with the recovery action taken.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from recovery.checkpoint import CheckpointStore
from recovery.deadletter import DeadLetter, DeadLetterQueue
from recovery.retry import RetryPolicy, exception_text, retry_call

EmitFn = Callable[..., None]


@dataclass(frozen=True)
class PartitionOutcome[T]:
    """Result of one partition attempt."""

    key: str
    status: str
    attempts: int = 0
    value: T | None = None
    dead_letter: DeadLetter | None = None

    @property
    def succeeded(self) -> bool:
        return self.status in ("succeeded", "skipped")


def execute_partition[T](
    key: str,
    action: Callable[[], T],
    *,
    task: str,
    run_id: str,
    checkpoint: CheckpointStore | None = None,
    dead_letter: DeadLetterQueue | None = None,
    policy: RetryPolicy | None = None,
    payload: dict[str, Any] | None = None,
    emit: EmitFn | None = None,
    resume: bool = True,
) -> PartitionOutcome[T]:
    """Run one idempotent partition with checkpointing, retries, and quarantine."""
    active = policy or RetryPolicy()

    if resume and checkpoint is not None and checkpoint.is_partition_succeeded(task, key):
        _emit(
            emit,
            "partition_resume_skipped",
            task=task,
            partition=key,
            recovery_action="resume_checkpoint",
        )
        return PartitionOutcome(key=key, status="skipped")

    if checkpoint is not None:
        checkpoint.begin_partition(task, key)

    attempts = 0

    def attempt_fn() -> T:
        nonlocal attempts
        attempts += 1
        return action()

    def on_retry(exc: BaseException, attempt: int, backoff: float) -> None:
        if checkpoint is not None:
            checkpoint.mark_partition(
                task,
                key,
                "running",
                attempts=attempt,
                error=exception_text(exc),
            )
        _emit(
            emit,
            "partition_retry",
            level="WARNING",
            task=task,
            partition=key,
            attempt=attempt,
            max_attempts=active.max_attempts,
            error=exception_text(exc),
            backoff_s=backoff,
            recovery_action="retry",
        )

    try:
        value = retry_call(attempt_fn, policy=active, on_retry=on_retry)
    except Exception as exc:
        error = exception_text(exc)
        if dead_letter is not None:
            entry = dead_letter.add(
                task=task,
                partition=key,
                error=error,
                stage="partition",
                retryable=active.retry_on(exc),
                attempts=attempts,
                recovery_action="quarantined",
                payload=payload,
                run_id=run_id,
            )
            if checkpoint is not None:
                checkpoint.mark_partition(
                    task,
                    key,
                    "quarantined",
                    attempts=attempts,
                    error=error,
                    detail=f"dead_letter={dead_letter.path}#{entry.record_id}",
                )
            _emit(
                emit,
                "partition_quarantined",
                level="ERROR",
                task=task,
                partition=key,
                attempts=attempts,
                error=error,
                retryable=active.retry_on(exc),
                dead_letter=str(dead_letter.path),
                record_id=entry.record_id,
                recovery_action="quarantined",
            )
            return PartitionOutcome(
                key=key,
                status="quarantined",
                attempts=attempts,
                dead_letter=entry,
            )

        if checkpoint is not None:
            checkpoint.mark_partition(task, key, "failed", attempts=attempts, error=error)
        _emit(
            emit,
            "partition_failed",
            level="ERROR",
            task=task,
            partition=key,
            attempts=attempts,
            error=error,
            recovery_action="abort",
        )
        raise

    if checkpoint is not None:
        checkpoint.mark_partition(
            task,
            key,
            "succeeded",
            attempts=attempts,
            detail=str(value),
        )
    _emit(
        emit,
        "partition_end",
        task=task,
        partition=key,
        status="succeeded",
        attempts=attempts,
        recovery_action="checkpoint",
    )
    return PartitionOutcome(key=key, status="succeeded", attempts=attempts, value=value)


def _emit(emit: EmitFn | None, event: str, *, level: str = "INFO", **fields: Any) -> None:
    if emit is None:
        return
    try:
        emit(event, level=level, **fields)
    except Exception:  # pragma: no cover - logging must never break the pipeline
        return
