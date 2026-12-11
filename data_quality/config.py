"""Configuration for data-quality checks (environment plus explicit overrides)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

FAIL_ON_VALUES = ("critical", "warning", "never")
DEFAULT_FAIL_ON = "critical"
DEFAULT_MAX_AGE_DAYS = 7
DEFAULT_MIN_FACT_ROWS = 1
DEFAULT_MIN_SYMBOLS = 1


class DQConfigError(ValueError):
    """Raised when data-quality configuration is invalid."""


def _env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    raw = raw.strip()
    return raw or None


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise DQConfigError(f"{name} must be an integer, got {raw!r}") from exc


def _parse_date(name: str, raw: str | None) -> date | None:
    if raw is None:
        return None
    try:
        return date.fromisoformat(raw.strip())
    except ValueError as exc:
        raise DQConfigError(f"{name} must be a YYYY-MM-DD date, got {raw!r}") from exc


@dataclass(frozen=True)
class DQConfig:
    """Resolved data-quality thresholds and gate policy."""

    fail_on: str = DEFAULT_FAIL_ON
    max_age_days: int = DEFAULT_MAX_AGE_DAYS
    as_of: date | None = None
    min_fact_rows: int = DEFAULT_MIN_FACT_ROWS
    min_symbols: int = DEFAULT_MIN_SYMBOLS
    history_path: Path | None = None

    def reference_date(self) -> date:
        """Reference date for freshness; defaults to today in UTC."""
        return self.as_of or datetime.now(UTC).date()


def load_dq_config(
    *,
    fail_on: str | None = None,
    max_age_days: int | None = None,
    as_of: str | None = None,
    min_fact_rows: int | None = None,
    min_symbols: int | None = None,
    history_path: str | None = None,
) -> DQConfig:
    """Resolve DQ settings from explicit overrides, then environment defaults."""
    resolved_fail_on = (fail_on or _env("MDP_DQ_FAIL_ON") or DEFAULT_FAIL_ON).lower()
    if resolved_fail_on not in FAIL_ON_VALUES:
        raise DQConfigError(
            f"MDP_DQ_FAIL_ON must be one of {FAIL_ON_VALUES}, got {resolved_fail_on!r}"
        )

    resolved_max_age = (
        max_age_days
        if max_age_days is not None
        else _env_int("MDP_DQ_MAX_AGE_DAYS", DEFAULT_MAX_AGE_DAYS)
    )
    if resolved_max_age < 0:
        raise DQConfigError("MDP_DQ_MAX_AGE_DAYS must be >= 0")

    resolved_min_fact_rows = (
        min_fact_rows
        if min_fact_rows is not None
        else _env_int("MDP_DQ_MIN_FACT_ROWS", DEFAULT_MIN_FACT_ROWS)
    )
    if resolved_min_fact_rows < 0:
        raise DQConfigError("MDP_DQ_MIN_FACT_ROWS must be >= 0")

    resolved_min_symbols = (
        min_symbols
        if min_symbols is not None
        else _env_int("MDP_DQ_MIN_SYMBOLS", DEFAULT_MIN_SYMBOLS)
    )
    if resolved_min_symbols < 0:
        raise DQConfigError("MDP_DQ_MIN_SYMBOLS must be >= 0")

    resolved_history = history_path or _env("MDP_DQ_HISTORY_PATH")
    path = (
        Path(resolved_history).expanduser()
        if resolved_history
        else REPO_ROOT / "run" / "data_quality" / "history.jsonl"
    )
    if not path.is_absolute():
        path = REPO_ROOT / path
    resolved_history_path: Path | None = path.resolve()

    return DQConfig(
        fail_on=resolved_fail_on,
        max_age_days=resolved_max_age,
        as_of=_parse_date("MDP_DQ_AS_OF", as_of or _env("MDP_DQ_AS_OF")),
        min_fact_rows=resolved_min_fact_rows,
        min_symbols=resolved_min_symbols,
        history_path=resolved_history_path,
    )
