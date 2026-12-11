"""Explicit task DAG with deterministic topological ordering."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from orchestration.config import Settings
    from orchestration.logging_utils import EventLogger
    from recovery.context import RecoveryContext


class DAGError(ValueError):
    """Raised when the declared task graph is invalid."""


class Status(StrEnum):
    SUCCEEDED = "succeeded"
    SKIPPED = "skipped"
    FAILED = "failed"
    ABORTED = "aborted"


@dataclass(frozen=True)
class TaskResult:
    """Outcome returned by a task that completed without raising."""

    status: Status
    detail: str = ""

    @classmethod
    def succeeded(cls, detail: str = "") -> TaskResult:
        return cls(Status.SUCCEEDED, detail)

    @classmethod
    def skipped(cls, detail: str = "") -> TaskResult:
        return cls(Status.SKIPPED, detail)


@dataclass(frozen=True)
class Task:
    """A named unit of work plus its explicit upstream dependencies."""

    name: str
    run: Callable[[TaskContext], TaskResult]
    depends_on: tuple[str, ...] = field(default_factory=tuple)
    description: str = ""


@dataclass(frozen=True)
class TaskContext:
    """Runtime context handed to each task."""

    settings: Settings
    logger: EventLogger
    run_dir: Path
    upstream: dict[str, TaskResult] = field(default_factory=dict)
    recovery: RecoveryContext | None = None


def topological_order(tasks: Sequence[Task]) -> list[Task]:
    """Return tasks in dependency order, rejecting cycles and dangling deps.

    Ordering is stable: among tasks whose dependencies are satisfied, the
    declaration order is preserved.
    """
    by_name: dict[str, Task] = {}
    for task in tasks:
        if task.name in by_name:
            raise DAGError(f"duplicate task name: {task.name!r}")
        by_name[task.name] = task

    for task in tasks:
        for dep in task.depends_on:
            if dep not in by_name:
                raise DAGError(f"task {task.name!r} depends on unknown task {dep!r}")

    indegree = {task.name: len(set(task.depends_on)) for task in tasks}
    dependents: dict[str, list[str]] = {task.name: [] for task in tasks}
    for task in tasks:
        for dep in set(task.depends_on):
            dependents[dep].append(task.name)

    ready = [task.name for task in tasks if indegree[task.name] == 0]
    ordered: list[Task] = []
    while ready:
        name = ready.pop(0)
        ordered.append(by_name[name])
        for child in dependents[name]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)

    if len(ordered) != len(tasks):
        unresolved = sorted(name for name, deg in indegree.items() if deg > 0)
        raise DAGError(f"cycle detected among tasks: {unresolved}")

    return ordered


def describe(tasks: Sequence[Task]) -> list[dict[str, object]]:
    """Render the DAG as log-friendly records."""
    return [
        {
            "task": task.name,
            "depends_on": list(task.depends_on),
            "description": task.description,
        }
        for task in topological_order(tasks)
    ]
