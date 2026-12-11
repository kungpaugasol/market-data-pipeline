from collections.abc import Callable
from typing import Any

from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential


@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(4),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    reraise=True,
)
def fetch_with_backoff(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call fn with exponential backoff retries on failure."""
    return fn(*args, **kwargs)
