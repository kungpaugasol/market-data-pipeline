"""Configurable retry-with-backoff for transient failures.

The pipeline distinguishes *transient* failures (timeouts, connection resets,
rate limits, database lock contention) from *permanent* failures (bad config,
validation errors, deterministic dbt test failures). Transient failures are
retried with exponential backoff; permanent ones fail immediately so the run
does not waste time repeating a guaranteed-to-fail operation.

The policy is intentionally small and dependency-free so it can be reused by
the orchestrator, the ingestion layer, and tests that inject a fake clock.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass

TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    ConnectionError,
    TimeoutError,
    OSError,
)

_TRANSIENT_MARKERS: tuple[str, ...] = (
    "timeout",
    "timed out",
    "connection reset",
    "connection refused",
    "temporary failure",
    "temporarily unavailable",
    "rate limit",
    "too many requests",
    "429",
    "500",
    "502",
    "503",
    "504",
    "database is locked",
    "deadlock",
    "try again",
)


def is_transient(exc: BaseException) -> bool:
    """Return True when an exception looks safe to retry."""
    if isinstance(exc, TRANSIENT_EXCEPTIONS):
        return True
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(marker in text for marker in _TRANSIENT_MARKERS)


def exception_text(exc: BaseException, limit: int = 4000) -> str:
    """Render ``task``/``partition`` safe error text for ledgers and logs."""
    text = f"{type(exc).__name__}: {exc}"
    return text if len(text) <= limit else text[:limit] + "...<truncated>"


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential-backoff retry policy with a pluggable retry predicate."""

    max_attempts: int = 3
    initial_backoff: float = 1.0
    max_backoff: float = 30.0
    multiplier: float = 2.0
    jitter: float = 0.0
    retry_on: Callable[[BaseException], bool] = is_transient

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.initial_backoff < 0:
            raise ValueError("initial_backoff must be >= 0")
        if self.max_backoff < 0:
            raise ValueError("max_backoff must be >= 0")
        if self.max_backoff < self.initial_backoff:
            raise ValueError("max_backoff must be >= initial_backoff")
        if self.multiplier < 1:
            raise ValueError("multiplier must be >= 1")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")

    def backoff_for(self, failed_attempt: int) -> float:
        """Seconds to sleep after ``failed_attempt`` (1-based) failed."""
        exponent = max(0, failed_attempt - 1)
        delay = self.initial_backoff * (self.multiplier**exponent)
        delay = min(delay, self.max_backoff)
        if self.jitter > 0 and delay > 0:
            delay += random.uniform(0, delay * self.jitter)
        return round(delay, 6)


NO_RETRY = RetryPolicy(max_attempts=1)


def retry_call[T](
    fn: Callable[[], T],
    *,
    policy: RetryPolicy | None = None,
    sleep: Callable[[float], None] = time.sleep,
    on_retry: Callable[[BaseException, int, float], None] | None = None,
    retry_exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> T:
    """Call ``fn`` until it succeeds, is non-transient, or attempts run out.

    The original exception type is always preserved, so callers can keep their
    existing ``except TaskError``-style handling. ``on_retry`` receives the
    exception, the 1-based number of the attempt that just failed, and the
    backoff (in seconds) that will be applied before the next attempt.
    """
    active = policy or RetryPolicy()
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn()
        except retry_exceptions as exc:
            if not active.retry_on(exc) or attempt >= active.max_attempts:
                raise
            delay = active.backoff_for(attempt)
            if on_retry is not None:
                on_retry(exc, attempt, delay)
            sleep(delay)
