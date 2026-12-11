from collections.abc import Callable
from typing import Any

from recovery.retry import RetryPolicy, retry_call

DEFAULT_FETCH_POLICY = RetryPolicy(
    max_attempts=4,
    initial_backoff=2.0,
    max_backoff=30.0,
    multiplier=2.0,
)


def fetch_with_backoff(
    fn: Callable[..., Any],
    *args: Any,
    policy: RetryPolicy | None = None,
    **kwargs: Any,
) -> Any:
    """Call ``fn`` with exponential backoff on transient failures."""
    return retry_call(
        lambda: fn(*args, **kwargs),
        policy=policy or DEFAULT_FETCH_POLICY,
    )
