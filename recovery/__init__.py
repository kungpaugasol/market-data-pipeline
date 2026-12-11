"""Failure-recovery primitives for the market-data pipeline.

Public surface:

* :class:`RetryPolicy` / :func:`retry_call` -- configurable backoff for transient errors.
* :class:`CheckpointStore` -- atomic task/partition checkpoints and resume decisions.
* :class:`DeadLetterQueue` -- durable quarantine for poison records.
* :func:`execute_partition` -- checkpoint + retry + quarantine for one partition.
* :class:`RecoveryContext` -- handles shared by orchestrator tasks.
"""

from recovery.checkpoint import (
    CheckpointLoadReport,
    CheckpointStore,
    PartitionState,
    TaskState,
    checkpoint_summary,
    fingerprint_payload,
)
from recovery.context import RecoveryContext
from recovery.deadletter import DeadLetter, DeadLetterQueue
from recovery.executor import PartitionOutcome, execute_partition
from recovery.retry import (
    NO_RETRY,
    RetryPolicy,
    exception_text,
    is_transient,
    retry_call,
)

__all__ = [
    "NO_RETRY",
    "CheckpointLoadReport",
    "CheckpointStore",
    "DeadLetter",
    "DeadLetterQueue",
    "PartitionOutcome",
    "PartitionState",
    "RecoveryContext",
    "RetryPolicy",
    "TaskState",
    "checkpoint_summary",
    "exception_text",
    "execute_partition",
    "fingerprint_payload",
    "is_transient",
    "retry_call",
]
