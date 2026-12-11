"""Durable, atomic checkpoints for task- and partition-level resume.

The checkpoint is a single JSON document written with a temp-file + ``os.replace``
swap, so a crash can never leave a partially-written ledger. Every task records
a fingerprint derived from the run configuration and the upstream task results;
a task is only skipped on resume when its stored fingerprint still matches. When
the configuration changes (or the ledger is corrupt), the old checkpoint is
archived and the run starts clean instead of silently resuming against stale
inputs.

Partition entries nest inside a task, so a crashed task resumes at the last
successful partition instead of replaying work that already committed.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

CHECKPOINT_VERSION = 1
RESUMABLE_STATUSES = ("succeeded", "skipped")


def _now() -> str:
    return datetime.now(UTC).isoformat()


def fingerprint_payload(payload: Any) -> str:
    """Stable SHA-256 fingerprint for JSON-serializable configuration state."""
    canonical = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CheckpointLoadReport:
    """What happened when a checkpoint was opened."""

    resumed: bool
    discarded: bool = False
    reason: str = ""
    completed_tasks: int = 0
    archived_path: str | None = None


@dataclass
class PartitionState:
    """Checkpoint entry for one partition of a task (for example, one symbol)."""

    status: str = "pending"
    attempts: int = 0
    detail: str = ""
    error: str = ""
    updated_at: str = field(default_factory=_now)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> PartitionState:
        return cls(
            status=str(payload.get("status", "pending")),
            attempts=int(payload.get("attempts", 0)),
            detail=str(payload.get("detail", "")),
            error=str(payload.get("error", "")),
            updated_at=str(payload.get("updated_at", _now())),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "attempts": self.attempts,
            "detail": self.detail,
            "error": self.error,
            "updated_at": self.updated_at,
        }


@dataclass
class TaskState:
    """Checkpoint entry for one orchestrated task."""

    name: str
    status: str = "pending"
    fingerprint: str = ""
    attempts: int = 0
    detail: str = ""
    error: str = ""
    started_at: str = ""
    updated_at: str = field(default_factory=_now)
    partitions: dict[str, PartitionState] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TaskState:
        raw_partitions = payload.get("partitions", {})
        partitions = {
            str(key): PartitionState.from_dict(value)
            for key, value in raw_partitions.items()
            if isinstance(value, dict)
        }
        return cls(
            name=str(payload.get("name", "")),
            status=str(payload.get("status", "pending")),
            fingerprint=str(payload.get("fingerprint", "")),
            attempts=int(payload.get("attempts", 0)),
            detail=str(payload.get("detail", "")),
            error=str(payload.get("error", "")),
            started_at=str(payload.get("started_at", "")),
            updated_at=str(payload.get("updated_at", _now())),
            partitions=partitions,
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status,
            "fingerprint": self.fingerprint,
            "attempts": self.attempts,
            "detail": self.detail,
            "error": self.error,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "partitions": {key: state.as_dict() for key, state in sorted(self.partitions.items())},
        }


class CheckpointStore:
    """Single-writer, atomic checkpoint ledger for one pipeline run."""

    def __init__(
        self,
        path: Path | str,
        *,
        run_id: str,
        fingerprint: str,
    ) -> None:
        self.path = Path(path)
        self.run_id = run_id
        self.fingerprint = fingerprint
        self.created_at = _now()
        self.updated_at = self.created_at
        self.tasks: dict[str, TaskState] = {}

    def load(self, *, resume: bool = True) -> CheckpointLoadReport:
        """Load prior state, archiving it when it is unreadable or mismatched."""
        if not self.path.exists():
            return CheckpointLoadReport(resumed=resume)

        archived = self._archive(reason="resume_disabled") if not resume else None
        if not resume:
            self._reset()
            return CheckpointLoadReport(
                resumed=False,
                discarded=True,
                reason="resume_disabled",
                archived_path=archived,
            )

        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            archived = self._archive(reason="corrupt")
            logger.warning("Ignoring unreadable checkpoint %s: %s", self.path, exc)
            self._reset()
            return CheckpointLoadReport(
                resumed=False,
                discarded=True,
                reason="corrupt",
                archived_path=archived,
            )
        if not isinstance(payload, dict):
            archived = self._archive(reason="corrupt")
            self._reset()
            return CheckpointLoadReport(
                resumed=False,
                discarded=True,
                reason="corrupt",
                archived_path=archived,
            )

        mismatch = None
        if payload.get("version") != CHECKPOINT_VERSION:
            mismatch = "version"
        elif payload.get("run_id") != self.run_id:
            mismatch = "run_id"
        elif payload.get("fingerprint") != self.fingerprint:
            mismatch = "fingerprint"
        if mismatch is not None:
            archived = self._archive(reason=mismatch)
            logger.info(
                "Checkpoint %s does not match the current run (%s); starting fresh",
                self.path,
                mismatch,
            )
            self._reset()
            return CheckpointLoadReport(
                resumed=False,
                discarded=True,
                reason=mismatch,
                archived_path=archived,
            )

        self.created_at = str(payload.get("created_at", self.created_at))
        self.updated_at = str(payload.get("updated_at", self.updated_at))
        raw_tasks = payload.get("tasks", {})
        if not isinstance(raw_tasks, dict):
            raw_tasks = {}
        self.tasks = {
            str(name): TaskState.from_dict(state)
            for name, state in raw_tasks.items()
            if isinstance(state, dict)
        }
        completed = sum(1 for state in self.tasks.values() if state.status in RESUMABLE_STATUSES)
        return CheckpointLoadReport(resumed=True, completed_tasks=completed)

    def save(self) -> None:
        """Atomically persist the checkpoint (temp file + fsync + replace)."""
        self.updated_at = _now()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(self.path.name + ".tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(self.as_dict(), indent=2, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.path)
        self._fsync_parent()

    def as_dict(self) -> dict[str, Any]:
        return {
            "version": CHECKPOINT_VERSION,
            "run_id": self.run_id,
            "fingerprint": self.fingerprint,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "tasks": {name: state.as_dict() for name, state in sorted(self.tasks.items())},
        }

    def task_state(self, name: str) -> TaskState | None:
        return self.tasks.get(name)

    def should_skip_task(self, name: str, fingerprint: str) -> bool:
        state = self.tasks.get(name)
        if state is None:
            return False
        return state.status in RESUMABLE_STATUSES and state.fingerprint == fingerprint

    def begin_task(self, name: str, fingerprint: str = "") -> TaskState:
        state = self.tasks.get(name)
        if state is None:
            state = TaskState(name=name, started_at=_now())
            self.tasks[name] = state
        elif state.fingerprint != fingerprint:
            state.partitions.clear()
            state.attempts = 0
            state.detail = ""
            state.error = ""
        if not state.started_at:
            state.started_at = _now()
        state.fingerprint = fingerprint
        state.status = "running"
        state.attempts += 1
        state.updated_at = _now()
        self.save()
        return state

    def retry_task(self, name: str, *, error: str, attempts: int) -> TaskState:
        state = self._require_task(name)
        state.status = "retrying"
        state.error = error
        state.attempts = attempts
        state.updated_at = _now()
        self.save()
        return state

    def complete_task(
        self,
        name: str,
        status: str,
        *,
        detail: str = "",
        error: str = "",
        attempts: int = 1,
    ) -> TaskState:
        state = self._require_task(name)
        state.status = status
        state.detail = detail
        state.error = error
        state.attempts = attempts
        state.updated_at = _now()
        self.save()
        return state

    def fail_task(self, name: str, *, error: str, attempts: int) -> TaskState:
        return self.complete_task(name, status="failed", error=error, attempts=attempts)

    def begin_partition(self, task: str, key: str, *, attempts: int = 0) -> PartitionState:
        state = self._ensure_task(task)
        partition = state.partitions.get(key)
        if partition is None:
            partition = PartitionState()
            state.partitions[key] = partition
        partition.status = "running"
        partition.attempts = attempts
        partition.updated_at = _now()
        state.updated_at = partition.updated_at
        self.save()
        return partition

    def mark_partition(
        self,
        task: str,
        key: str,
        status: str,
        *,
        attempts: int,
        detail: str = "",
        error: str = "",
    ) -> PartitionState:
        state = self._ensure_task(task)
        partition = state.partitions.get(key, PartitionState())
        partition.status = status
        partition.attempts = attempts
        partition.detail = detail
        partition.error = error
        partition.updated_at = _now()
        state.partitions[key] = partition
        state.updated_at = partition.updated_at
        self.save()
        return partition

    def is_partition_succeeded(self, task: str, key: str) -> bool:
        state = self.tasks.get(task)
        if state is None:
            return False
        partition = state.partitions.get(key)
        return partition is not None and partition.status == "succeeded"

    def summary(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "run_id": self.run_id,
            "updated_at": self.updated_at,
            "tasks": {
                name: {
                    "status": state.status,
                    "attempts": state.attempts,
                    "partitions": {
                        key: partition.status for key, partition in sorted(state.partitions.items())
                    },
                }
                for name, state in sorted(self.tasks.items())
            },
        }

    def _require_task(self, name: str) -> TaskState:
        state = self.tasks.get(name)
        if state is None:
            raise KeyError(f"task {name!r} has no checkpoint state")
        return state

    def _ensure_task(self, name: str) -> TaskState:
        state = self.tasks.get(name)
        if state is None:
            state = TaskState(name=name, status="running", started_at=_now())
            self.tasks[name] = state
        return state

    def _reset(self) -> None:
        self.created_at = _now()
        self.updated_at = self.created_at
        self.tasks = {}

    def _archive(self, *, reason: str) -> str | None:
        if not self.path.exists():
            return None
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        archive = self.path.with_name(f"{self.path.name}.{reason}.{stamp}.bak")
        try:
            os.replace(self.path, archive)
        except OSError as exc:  # pragma: no cover - filesystem-specific
            logger.warning("Could not archive checkpoint %s: %s", self.path, exc)
            return None
        return str(archive)

    def _fsync_parent(self) -> None:
        try:
            fd = os.open(self.path.parent, os.O_RDONLY)
        except OSError:  # pragma: no cover - platform-specific
            return
        try:
            os.fsync(fd)
        except OSError:  # pragma: no cover - platform-specific
            pass
        finally:
            os.close(fd)


def checkpoint_summary(path: Path | str) -> dict[str, Any]:
    """Read-only summary used by the ``--recovery-status`` CLI."""
    target = Path(path)
    if not target.exists():
        return {"path": str(target), "status": "missing"}
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return {"path": str(target), "status": "unreadable", "error": str(exc)}
    if not isinstance(payload, dict):
        return {"path": str(target), "status": "unreadable", "error": "not a JSON object"}
    tasks = payload.get("tasks", {})
    if not isinstance(tasks, dict):
        tasks = {}
    return {
        "path": str(target),
        "status": "ok",
        "run_id": payload.get("run_id"),
        "fingerprint": payload.get("fingerprint"),
        "updated_at": payload.get("updated_at"),
        "tasks": {
            name: {
                "status": state.get("status"),
                "attempts": state.get("attempts"),
                "partitions": len(state.get("partitions", {})),
            }
            for name, state in tasks.items()
            if isinstance(state, dict)
        },
    }
