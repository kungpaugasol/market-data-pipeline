"""Sequential DAG executor with structured per-task logging and run ledger."""

from __future__ import annotations

import json
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path

from orchestration.config import Settings
from orchestration.dag import Status, TaskContext, TaskResult, describe, topological_order
from orchestration.logging_utils import EventLogger
from orchestration.tasks import TASKS, TaskError


def _now() -> datetime:
    return datetime.now(UTC)


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")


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

    logger.emit(
        "pipeline_start",
        run_id=settings.run_id,
        dag=describe(TASKS),
        config=settings.as_log_fields(),
    )

    results: dict[str, TaskResult] = {}
    records: list[dict[str, object]] = []
    exit_code = 0

    try:
        for task in ordered:
            context = TaskContext(
                settings=settings,
                logger=logger,
                run_dir=run_dir,
                upstream={dep: results[dep] for dep in task.depends_on if dep in results},
            )
            task_started_at = _now()
            task_perf = time.perf_counter()
            logger.emit("task_start", task=task.name, depends_on=list(task.depends_on))

            try:
                result = task.run(context)
            except TaskError as exc:
                duration_ms = round((time.perf_counter() - task_perf) * 1000, 2)
                record = _record(
                    task.name, Status.FAILED, task_started_at, duration_ms, error=str(exc)
                )
                records.append(record)
                _write_json(tasks_dir / f"{task.name}.json", record)
                logger.emit(
                    "task_end",
                    level="ERROR",
                    task=task.name,
                    status=Status.FAILED.value,
                    duration_ms=duration_ms,
                    error=str(exc),
                    stdout=exc.stdout,
                    stderr=exc.stderr,
                )
                exit_code = 1
                break
            except Exception as exc:  # unexpected bug in a task
                duration_ms = round((time.perf_counter() - task_perf) * 1000, 2)
                record = _record(
                    task.name,
                    Status.FAILED,
                    task_started_at,
                    duration_ms,
                    error=f"{type(exc).__name__}: {exc}",
                )
                records.append(record)
                _write_json(tasks_dir / f"{task.name}.json", record)
                logger.emit(
                    "task_end",
                    level="ERROR",
                    task=task.name,
                    status=Status.FAILED.value,
                    duration_ms=duration_ms,
                    error=f"{type(exc).__name__}: {exc}",
                    traceback=traceback.format_exc(),
                )
                exit_code = 1
                break

            duration_ms = round((time.perf_counter() - task_perf) * 1000, 2)
            results[task.name] = result
            record = _record(
                task.name, result.status, task_started_at, duration_ms, detail=result.detail
            )
            records.append(record)
            _write_json(tasks_dir / f"{task.name}.json", record)
            logger.emit(
                "task_end",
                task=task.name,
                status=result.status.value,
                duration_ms=duration_ms,
                detail=result.detail,
            )
    except KeyboardInterrupt:  # pragma: no cover - interactive only
        logger.emit("pipeline_end", level="ERROR", status=Status.ABORTED.value, error="interrupted")
        logger.close()
        return 130

    total_ms = round((time.perf_counter() - started_perf) * 1000, 2)
    final_status = Status.SUCCEEDED.value if exit_code == 0 else Status.FAILED.value
    summary: dict[str, object] = {
        "run_id": settings.run_id,
        "status": final_status,
        "raw_source": settings.raw_source,
        "started_at": started_at.isoformat(),
        "ended_at": _now().isoformat(),
        "duration_ms": total_ms,
        "tasks": records,
    }
    summary.update(_metrics_from(records))
    _write_json(run_dir / "summary.json", summary)
    logger.emit(
        "pipeline_end",
        level="INFO" if exit_code == 0 else "ERROR",
        status=final_status,
        duration_ms=total_ms,
        run_dir=str(run_dir),
    )
    logger.close()
    return exit_code


def _record(
    name: str,
    status: Status,
    started_at: datetime,
    duration_ms: float,
    *,
    detail: str = "",
    error: str = "",
) -> dict[str, object]:
    return {
        "task": name,
        "status": status.value,
        "started_at": started_at.isoformat(),
        "ended_at": _now().isoformat(),
        "duration_ms": duration_ms,
        "detail": detail,
        "error": error,
    }


def _metrics_from(records: list[dict[str, object]]) -> dict[str, object]:
    for record in records:
        if record["task"] == "summarize" and record["status"] == Status.SUCCEEDED.value:
            try:
                return {"row_counts": json.loads(str(record["detail"]))}
            except (ValueError, TypeError):
                return {}
    return {}
