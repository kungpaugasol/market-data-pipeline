"""Sequential DAG executor with checkpoints, retries, and structured logging."""

from __future__ import annotations

import json
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration.config import Settings
from orchestration.dag import Status, Task, TaskContext, TaskResult, describe, topological_order
from orchestration.logging_utils import EventLogger
from orchestration.tasks import TASKS, TaskError
from recovery import (
    CheckpointStore,
    DeadLetterQueue,
    RecoveryContext,
    RetryPolicy,
    exception_text,
    fingerprint_payload,
    retry_call,
)


def _now() -> datetime:
    return datetime.now(UTC)


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")


def _run_fingerprint(settings: Settings) -> str:
    """Fingerprint of data-affecting configuration, used to scope resume state."""
    return fingerprint_payload(
        {
            "raw_source": settings.raw_source,
            "target_date": settings.target_date,
            "symbols": list(settings.symbols) if settings.symbols else None,
            "skip_ingest": settings.skip_ingest,
            "ingest_strict": settings.ingest_strict,
            "full_refresh": settings.full_refresh,
            "incremental_lookback_days": settings.incremental_lookback_days,
            "backfill_start": settings.backfill_start,
            "backfill_end": settings.backfill_end,
            "backfill_chunk_days": settings.backfill_chunk_days,
            "bronze_root": str(settings.bronze_root),
            "universe_path": str(settings.universe_path),
            "dbt_dir": str(settings.dbt_dir),
            "duckdb_path": str(settings.duckdb_path),
            "dq_enabled": settings.dq_enabled,
            "dq_fail_on": settings.dq_fail_on,
            "dq_min_fact_rows": settings.dq_min_fact_rows,
            "dq_min_symbols": settings.dq_min_symbols,
        }
    )


def _task_fingerprint(run_fingerprint: str, task: Task, upstream: dict[str, TaskResult]) -> str:
    """A task is only skippable when its upstream results are unchanged."""
    return fingerprint_payload(
        {
            "run": run_fingerprint,
            "task": task.name,
            "upstream": {
                dependency: {
                    "status": upstream[dependency].status.value,
                    "detail": upstream[dependency].detail,
                }
                for dependency in task.depends_on
                if dependency in upstream
            },
        }
    )


def _build_recovery(
    settings: Settings, logger: EventLogger
) -> tuple[RecoveryContext | None, str, dict[str, Any]]:
    run_fingerprint = _run_fingerprint(settings)
    info: dict[str, Any] = {
        "enabled": settings.recovery_enabled,
        "resume": settings.resume,
        "run_fingerprint": run_fingerprint,
        "checkpoint": str(settings.checkpoint_path),
        "dead_letter": str(settings.dead_letter_path),
        "discarded": False,
        "discard_reason": "",
        "archived_path": None,
    }
    if not settings.recovery_enabled:
        return None, run_fingerprint, info

    checkpoint = CheckpointStore(
        settings.checkpoint_path,
        run_id=settings.run_id,
        fingerprint=run_fingerprint,
    )
    load = checkpoint.load(resume=settings.resume)
    info.update(
        discarded=load.discarded,
        discard_reason=load.reason,
        archived_path=load.archived_path,
        tasks_already_complete=load.completed_tasks,
    )
    if load.discarded:
        logger.emit(
            "recovery_checkpoint_discarded",
            level="WARNING",
            reason=load.reason,
            archived=load.archived_path,
            checkpoint=str(settings.checkpoint_path),
            recovery_action="fresh_start",
        )
    elif load.completed_tasks:
        logger.emit(
            "recovery_checkpoint_loaded",
            completed_tasks=load.completed_tasks,
            checkpoint=str(settings.checkpoint_path),
            recovery_action="resume",
        )

    context = RecoveryContext(
        run_id=settings.run_id,
        checkpoint=checkpoint,
        dead_letter=DeadLetterQueue(settings.dead_letter_path, run_id=settings.run_id),
        retry_policy=RetryPolicy(
            max_attempts=settings.retry_max_attempts,
            initial_backoff=settings.retry_initial_backoff,
            max_backoff=settings.retry_max_backoff,
            multiplier=settings.retry_multiplier,
        ),
        resume=settings.resume,
        fail_on_quarantine=settings.fail_on_quarantine,
    )
    return context, run_fingerprint, info


def run_pipeline(settings: Settings) -> int:
    """Execute the full DAG. Returns a process exit code (0 == success)."""
    run_dir = settings.run_dir
    tasks_dir = run_dir / "tasks"
    tasks_dir.mkdir(parents=True, exist_ok=True)

    logger = EventLogger(log_format=settings.log_format)
    logger.attach_file(run_dir / "pipeline.log")

    started_at = _now()
    started_perf = time.perf_counter()

    try:
        ordered = topological_order(TASKS)
    except Exception as exc:  # pragma: no cover - guarded by tests on the DAG
        logger.emit("pipeline_end", level="ERROR", status="failed", error=str(exc))
        logger.close()
        return 1

    recovery, run_fingerprint, recovery_info = _build_recovery(settings, logger)

    logger.emit(
        "pipeline_start",
        run_id=settings.run_id,
        dag=describe(TASKS),
        config=settings.as_log_fields(),
        recovery=recovery_info,
    )

    results: dict[str, TaskResult] = {}
    records: list[dict[str, object]] = []
    exit_code = 0
    tasks_resumed = 0
    retry_count = 0

    try:
        for task in ordered:
            upstream = {dep: results[dep] for dep in task.depends_on if dep in results}
            task_fingerprint = _task_fingerprint(run_fingerprint, task, upstream)

            if (
                recovery is not None
                and recovery.resume
                and recovery.checkpoint.should_skip_task(task.name, task_fingerprint)
            ):
                stored = recovery.checkpoint.task_state(task.name)
                assert stored is not None  # should_skip_task implies state exists
                result = TaskResult(Status(stored.status), stored.detail)
                results[task.name] = result
                tasks_resumed += 1
                record = _record(
                    task.name,
                    result.status,
                    _now(),
                    0.0,
                    detail=result.detail,
                    attempts=stored.attempts,
                    resumed=True,
                    recovery_action="resume_checkpoint",
                )
                records.append(record)
                _write_json(tasks_dir / f"{task.name}.json", record)
                logger.emit(
                    "task_resume_skipped",
                    task=task.name,
                    status=result.status.value,
                    attempts=stored.attempts,
                    detail=result.detail,
                    checkpoint=str(settings.checkpoint_path),
                    recovery_action="resume_checkpoint",
                )
                continue

            context = TaskContext(
                settings=settings,
                logger=logger,
                run_dir=run_dir,
                upstream=upstream,
                recovery=recovery,
            )
            task_started_at = _now()
            task_perf = time.perf_counter()
            logger.emit("task_start", task=task.name, depends_on=list(task.depends_on))

            attempts = 0
            if recovery is not None:
                recovery.checkpoint.begin_task(task.name, task_fingerprint)

            def attempt_fn(_task: Task = task, _context: TaskContext = context) -> TaskResult:
                nonlocal attempts
                attempts += 1
                return _task.run(_context)

            def on_retry(
                exc: BaseException,
                attempt: int,
                backoff: float,
                _task: Task = task,
            ) -> None:
                nonlocal retry_count
                retry_count += 1
                error = exception_text(exc)
                if recovery is not None:
                    recovery.checkpoint.retry_task(_task.name, error=error, attempts=attempt)
                logger.emit(
                    "task_retry",
                    level="WARNING",
                    task=_task.name,
                    attempt=attempt,
                    max_attempts=(recovery.retry_policy.max_attempts if recovery else 1),
                    error=error,
                    backoff_s=backoff,
                    recovery_action="retry",
                )

            try:
                if recovery is not None:
                    result = retry_call(attempt_fn, policy=recovery.retry_policy, on_retry=on_retry)
                else:
                    result = attempt_fn()
            except TaskError as exc:
                exit_code = _handle_failure(
                    task,
                    exc,
                    task_started_at,
                    task_perf,
                    attempts,
                    records,
                    tasks_dir,
                    logger,
                    recovery,
                    include_traceback=False,
                )
                break
            except Exception as exc:  # unexpected bug in a task
                exit_code = _handle_failure(
                    task,
                    exc,
                    task_started_at,
                    task_perf,
                    attempts,
                    records,
                    tasks_dir,
                    logger,
                    recovery,
                    include_traceback=True,
                )
                break

            duration_ms = round((time.perf_counter() - task_perf) * 1000, 2)
            results[task.name] = result
            if recovery is not None:
                recovery.checkpoint.complete_task(
                    task.name,
                    result.status.value,
                    detail=result.detail,
                    attempts=attempts,
                )
            record = _record(
                task.name,
                result.status,
                task_started_at,
                duration_ms,
                detail=result.detail,
                attempts=attempts,
            )
            records.append(record)
            _write_json(tasks_dir / f"{task.name}.json", record)
            logger.emit(
                "task_end",
                task=task.name,
                status=result.status.value,
                duration_ms=duration_ms,
                detail=result.detail,
                attempts=attempts,
            )
    except KeyboardInterrupt:  # pragma: no cover - interactive only
        logger.emit("pipeline_end", level="ERROR", status=Status.ABORTED.value, error="interrupted")
        logger.close()
        return 130

    total_ms = round((time.perf_counter() - started_perf) * 1000, 2)
    final_status = Status.SUCCEEDED.value if exit_code == 0 else Status.FAILED.value
    if recovery is not None:
        recovery_info.update(
            tasks_resumed=tasks_resumed,
            retries=retry_count,
            dead_letter_count=recovery.dead_letter.count(),
            checkpoint_updated_at=recovery.checkpoint.updated_at,
        )
    else:
        recovery_info.update(tasks_resumed=0, retries=0, dead_letter_count=0)

    summary: dict[str, object] = {
        "run_id": settings.run_id,
        "status": final_status,
        "raw_source": settings.raw_source,
        "started_at": started_at.isoformat(),
        "ended_at": _now().isoformat(),
        "duration_ms": total_ms,
        "tasks": records,
        "recovery": recovery_info,
    }
    summary.update(_metrics_from(records))
    _write_json(run_dir / "summary.json", summary)
    logger.emit(
        "pipeline_end",
        level="INFO" if exit_code == 0 else "ERROR",
        status=final_status,
        duration_ms=total_ms,
        run_dir=str(run_dir),
        recovery=recovery_info,
    )
    logger.close()
    return exit_code


def _handle_failure(
    task: Task,
    exc: BaseException,
    started_at: datetime,
    task_perf: float,
    attempts: int,
    records: list[dict[str, object]],
    tasks_dir: Path,
    logger: EventLogger,
    recovery: RecoveryContext | None,
    *,
    include_traceback: bool,
) -> int:
    duration_ms = round((time.perf_counter() - task_perf) * 1000, 2)
    error = str(exc) if isinstance(exc, TaskError) else f"{type(exc).__name__}: {exc}"
    retryable = recovery.retry_policy.retry_on(exc) if recovery is not None else False
    if recovery is not None:
        recovery.checkpoint.fail_task(task.name, error=error, attempts=attempts)
    record = _record(
        task.name,
        Status.FAILED,
        started_at,
        duration_ms,
        error=error,
        attempts=attempts,
        recovery_action="abort",
    )
    records.append(record)
    _write_json(tasks_dir / f"{task.name}.json", record)
    logger.emit(
        "task_failure",
        level="ERROR",
        task=task.name,
        error=error,
        attempts=attempts,
        retryable=retryable,
        recovery_action="abort",
        checkpoint=str(recovery.checkpoint.path) if recovery is not None else None,
        dead_letter=str(recovery.dead_letter.path) if recovery is not None else None,
    )
    fields: dict[str, Any] = {
        "task": task.name,
        "status": Status.FAILED.value,
        "duration_ms": duration_ms,
        "error": error,
        "attempts": attempts,
    }
    if isinstance(exc, TaskError):
        fields["stdout"] = exc.stdout
        fields["stderr"] = exc.stderr
    if include_traceback:
        fields["traceback"] = traceback.format_exc()
    logger.emit("task_end", level="ERROR", **fields)
    return 1


def _record(
    name: str,
    status: Status,
    started_at: datetime,
    duration_ms: float,
    *,
    detail: str = "",
    error: str = "",
    attempts: int = 1,
    resumed: bool = False,
    recovery_action: str = "none",
) -> dict[str, object]:
    return {
        "task": name,
        "status": status.value,
        "started_at": started_at.isoformat(),
        "ended_at": _now().isoformat(),
        "duration_ms": duration_ms,
        "detail": detail,
        "error": error,
        "attempts": attempts,
        "resumed": resumed,
        "recovery_action": recovery_action,
    }


def _metrics_from(records: list[dict[str, object]]) -> dict[str, object]:
    for record in records:
        if record["task"] == "summarize" and record["status"] == Status.SUCCEEDED.value:
            try:
                return {"row_counts": json.loads(str(record["detail"]))}
            except (ValueError, TypeError):
                return {}
    return {}
