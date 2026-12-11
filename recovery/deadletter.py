"""Append-only dead-letter / quarantine store for poison records.

A record that cannot be processed after retries is never dropped silently. It is
written to a durable JSONL ledger with the task, partition, error, attempt count,
and a bounded payload so an operator can inspect and replay it. Each write is
flushed and fsynced before the caller continues.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from recovery.checkpoint import fingerprint_payload

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeadLetter:
    """One quarantined unit of work."""

    run_id: str
    task: str
    partition: str
    stage: str
    error: str
    retryable: bool
    attempts: int
    recovery_action: str
    payload: dict[str, Any] = field(default_factory=dict)
    recorded_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    @property
    def record_id(self) -> str:
        """Stable id for a given failure, useful for de-duplicating replays."""
        return fingerprint_payload(
            {
                "run_id": self.run_id,
                "task": self.task,
                "partition": self.partition,
                "error": self.error,
            }
        )[:16]

    def as_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "run_id": self.run_id,
            "task": self.task,
            "partition": self.partition,
            "stage": self.stage,
            "error": self.error,
            "retryable": self.retryable,
            "attempts": self.attempts,
            "recovery_action": self.recovery_action,
            "payload": self.payload,
            "recorded_at": self.recorded_at,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DeadLetter:
        return cls(
            run_id=str(payload.get("run_id", "")),
            task=str(payload.get("task", "")),
            partition=str(payload.get("partition", "")),
            stage=str(payload.get("stage", "partition")),
            error=str(payload.get("error", "")),
            retryable=bool(payload.get("retryable", False)),
            attempts=int(payload.get("attempts", 0)),
            recovery_action=str(payload.get("recovery_action", "quarantined")),
            payload=dict(payload.get("payload", {})),
            recorded_at=str(payload.get("recorded_at", "")),
        )


class DeadLetterQueue:
    """Durable append-only JSONL dead-letter ledger."""

    def __init__(self, path: Path | str, *, run_id: str) -> None:
        self.path = Path(path)
        self.run_id = run_id
        self._lock = threading.Lock()

    def add(
        self,
        *,
        task: str,
        partition: str,
        error: str,
        stage: str = "partition",
        retryable: bool = False,
        attempts: int = 1,
        recovery_action: str = "quarantined",
        payload: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> DeadLetter:
        """Append one quarantine entry and return it."""
        entry = DeadLetter(
            run_id=run_id or self.run_id,
            task=task,
            partition=partition,
            stage=stage,
            error=_truncate(error),
            retryable=retryable,
            attempts=attempts,
            recovery_action=recovery_action,
            payload=payload or {},
        )
        line = json.dumps(entry.as_dict(), default=str, sort_keys=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, self.path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        return entry

    def entries(self) -> list[DeadLetter]:
        """Read every valid entry, skipping unreadable lines with a warning."""
        if not self.path.exists():
            return []
        entries: list[DeadLetter] = []
        for number, line in enumerate(self.path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
                if not isinstance(payload, dict):
                    raise ValueError("dead-letter line is not a JSON object")
                entries.append(DeadLetter.from_dict(payload))
            except (ValueError, TypeError) as exc:
                logger.warning(
                    "Skipping unreadable dead-letter line %s:%d: %s",
                    self.path,
                    number,
                    exc,
                )
        return entries

    def count(self) -> int:
        return len(self.entries())


def _truncate(error: str, limit: int = 4000) -> str:
    return error if len(error) <= limit else error[:limit] + "...<truncated>"
