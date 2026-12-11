"""Shared recovery handles passed from the orchestrator into tasks."""

from __future__ import annotations

from dataclasses import dataclass

from recovery.checkpoint import CheckpointStore
from recovery.deadletter import DeadLetterQueue
from recovery.retry import RetryPolicy


@dataclass(frozen=True)
class RecoveryContext:
    """Recovery primitives for one pipeline run."""

    run_id: str
    checkpoint: CheckpointStore
    dead_letter: DeadLetterQueue
    retry_policy: RetryPolicy
    resume: bool = True
    fail_on_quarantine: bool = True
