"""Environment-driven configuration for the pipeline orchestrator.

All paths are resolved relative to the repository root so the pipeline can be
launched from any working directory. No paths or credentials are hardcoded:

``MDP_RAW_SOURCE``   seed | parquet   (default: parquet)
``MDP_SKIP_INGEST``  1 | 0            (default: 0; reuse existing bronze data)
``MDP_INGEST_STRICT``1 | 0            (default: 0; fail-closed on partial ingest)
``MDP_FULL_REFRESH`` 1 | 0            (default: 0; rebuild incremental models from scratch)
``MDP_INCREMENTAL_LOOKBACK_DAYS`` int (default: 7; late-arrival re-read window)
``MDP_SYMBOLS``      comma-separated symbol override
``MDP_TARGET_DATE``  yyyy-mm-dd ingestion target (default: all days returned)
``MDP_BACKFILL_START`` yyyy-mm-dd backfill range start (inclusive)
``MDP_BACKFILL_END``   yyyy-mm-dd backfill range end (inclusive)
``MDP_BACKFILL_CHUNK_DAYS`` int      (default: 1; calendar days per backfill chunk)
``MDP_BACKFILL_STATE_DIR`` path      (default: repo ``run/backfill``)
``MDP_BACKFILL_RESUME`` 1 | 0        (default: 1; skip completed backfill chunks)
``MDP_DQ_ENABLED``   1 | 0            (default: 1; run post-pipeline data-quality checks)
``MDP_DQ_FAIL_ON``   critical | warning | never (default: critical)
``MDP_DQ_MAX_AGE_DAYS`` int           (default: 7; freshness SLA in days)
``MDP_DQ_AS_OF``     yyyy-mm-dd       (default: today; freshness reference date)
``MDP_DQ_MIN_FACT_ROWS`` int          (default: 1; minimum fact row count)
``MDP_DQ_MIN_SYMBOLS`` int            (default: 1; minimum symbol-dimension row count)
``MDP_DQ_HISTORY_PATH`` path          (default: repo ``run/data_quality/history.jsonl``)
``MDP_RECOVERY_ENABLED`` 1 | 0        (default: 1; checkpoint/resume/retry/quarantine)
``MDP_RESUME``       1 | 0            (default: 1; resume from the run checkpoint)
``MDP_CHECKPOINT_PATH`` path          (default: ``<run_dir>/checkpoint.json``)
``MDP_DEAD_LETTER_PATH`` path         (default: ``<run_dir>/dead_letter.jsonl``)
``MDP_RETRY_MAX_ATTEMPTS`` int        (default: 3; per task/partition)
``MDP_RETRY_INITIAL_BACKOFF`` float   (default: 1.0 seconds)
``MDP_RETRY_MAX_BACKOFF`` float       (default: 30.0 seconds)
``MDP_RETRY_MULTIPLIER`` float        (default: 2.0)
``MDP_FAIL_ON_QUARANTINE`` 1 | 0      (default: 1; fail when poison records are quarantined)
``MDP_BRONZE_ROOT``  bronze parquet root (default: repo ``data/bronze``)
``MDP_UNIVERSE_PATH`` universe CSV (default: repo ``ingestion/universe/...``)
``MDP_DBT_DIR``      dbt project dir (default: repo ``transforms/market_data_dbt``)
``MDP_DUCKDB_PATH``  warehouse path used for summary metrics
``MDP_RUN_ROOT``     run-ledger root (default: repo ``run``)
``MDP_RUN_ID``       run identifier (default: UTC timestamp)
``MDP_DBT_CMD``      dbt command (default: ``uv run dbt``)
``MDP_LOG_FORMAT``   json | text      (default: json)
"""

from __future__ import annotations

import os
import shlex
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

VALID_RAW_SOURCES = ("seed", "parquet")
VALID_LOG_FORMATS = ("json", "text")
VALID_DQ_FAIL_ON = ("critical", "warning", "never")


class ConfigError(ValueError):
    """Raised when orchestrator configuration is invalid."""


def _env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    raw = raw.strip()
    return raw or None


def _env_bool(name: str, default: bool) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    return raw.lower() in {"1", "true", "yes", "on"}


def _resolve_path(raw: str | None, default: Path) -> Path:
    path = Path(raw).expanduser() if raw else default
    if not path.is_absolute():
        path = REPO_ROOT / path
    return path.resolve()


def _parse_symbols(raw: str | None) -> tuple[str, ...] | None:
    if raw is None:
        return None
    symbols = tuple(sym.strip().upper() for sym in raw.split(",") if sym.strip())
    return symbols or None


def _parse_iso_date(name: str, raw: str | None) -> str | None:
    if raw is None:
        return None
    try:
        return date.fromisoformat(raw.strip()).isoformat()
    except ValueError as exc:
        raise ConfigError(f"{name} must be a YYYY-MM-DD date, got {raw!r}") from exc


def _parse_int(name: str, raw: object, minimum: int = 0) -> int:
    try:
        value = int(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return value


def _parse_float(name: str, raw: object, minimum: float = 0.0) -> float:
    try:
        value = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return value


@dataclass(frozen=True)
class Settings:
    """Resolved, immutable pipeline configuration."""

    repo_root: Path
    dbt_dir: Path
    bronze_root: Path
    universe_path: Path
    duckdb_path: Path
    run_root: Path
    run_id: str
    raw_source: str
    target_date: str | None
    symbols: tuple[str, ...] | None
    skip_ingest: bool
    ingest_strict: bool
    full_refresh: bool
    incremental_lookback_days: int
    backfill_start: str | None
    backfill_end: str | None
    backfill_chunk_days: int
    backfill_state_dir: Path
    backfill_resume: bool
    dq_enabled: bool
    dq_fail_on: str
    dq_max_age_days: int
    dq_as_of: str | None
    dq_min_fact_rows: int
    dq_min_symbols: int
    dq_history_path: Path
    recovery_enabled: bool
    resume: bool
    checkpoint_path: Path
    dead_letter_path: Path
    retry_max_attempts: int
    retry_initial_backoff: float
    retry_max_backoff: float
    retry_multiplier: float
    fail_on_quarantine: bool
    dbt_command: tuple[str, ...]
    log_format: str

    @property
    def use_seed(self) -> bool:
        """True when transforms read the committed synthetic seed."""
        return self.raw_source == "seed"

    @property
    def ingest_enabled(self) -> bool:
        """True when the ingest task should hit the upstream data source."""
        return self.raw_source == "parquet" and not self.skip_ingest

    @property
    def backfill_enabled(self) -> bool:
        """True when ingestion should run a historical backfill instead of live."""
        return self.backfill_start is not None and self.backfill_end is not None

    @property
    def run_dir(self) -> Path:
        return self.run_root / self.run_id

    def dbt_vars(self) -> dict[str, str]:
        """dbt ``--vars`` payload derived from the resolved source mode."""
        vars_: dict[str, str] = {
            "raw_source": self.raw_source,
            "incremental_lookback_days": str(self.incremental_lookback_days),
        }
        if self.raw_source == "parquet":
            glob = self.bronze_root / "daily_ohlcv" / "*" / "*" / "*.parquet"
            vars_["bronze_glob"] = str(glob)
        return vars_

    def as_log_fields(self) -> dict[str, object]:
        """Non-secret, JSON-serializable view for structured logs."""
        return {
            "repo_root": str(self.repo_root),
            "dbt_dir": str(self.dbt_dir),
            "bronze_root": str(self.bronze_root),
            "universe_path": str(self.universe_path),
            "duckdb_path": str(self.duckdb_path),
            "raw_source": self.raw_source,
            "target_date": self.target_date,
            "symbols": list(self.symbols) if self.symbols else None,
            "skip_ingest": self.skip_ingest,
            "ingest_strict": self.ingest_strict,
            "full_refresh": self.full_refresh,
            "incremental_lookback_days": self.incremental_lookback_days,
            "backfill_start": self.backfill_start,
            "backfill_end": self.backfill_end,
            "backfill_chunk_days": self.backfill_chunk_days,
            "backfill_resume": self.backfill_resume,
            "dq_enabled": self.dq_enabled,
            "dq_fail_on": self.dq_fail_on,
            "dq_max_age_days": self.dq_max_age_days,
            "dq_as_of": self.dq_as_of,
            "dq_min_fact_rows": self.dq_min_fact_rows,
            "dq_min_symbols": self.dq_min_symbols,
            "dq_history_path": str(self.dq_history_path),
            "recovery_enabled": self.recovery_enabled,
            "resume": self.resume,
            "checkpoint_path": str(self.checkpoint_path),
            "dead_letter_path": str(self.dead_letter_path),
            "retry_max_attempts": self.retry_max_attempts,
            "retry_initial_backoff": self.retry_initial_backoff,
            "retry_max_backoff": self.retry_max_backoff,
            "retry_multiplier": self.retry_multiplier,
            "fail_on_quarantine": self.fail_on_quarantine,
            "run_id": self.run_id,
            "log_format": self.log_format,
        }


def _default_run_id() -> str:
    # Microsecond precision prevents two back-to-back runs from sharing a
    # checkpoint (which would incorrectly resume the second one).
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")


def load_settings(
    *,
    raw_source: str | None = None,
    symbols: str | None = None,
    target_date: str | None = None,
    skip_ingest: bool | None = None,
    full_refresh: bool | None = None,
    incremental_lookback_days: int | None = None,
    backfill_start: str | None = None,
    backfill_end: str | None = None,
    backfill_chunk_days: int | None = None,
    backfill_state_dir: str | None = None,
    backfill_resume: bool | None = None,
    dq_enabled: bool | None = None,
    dq_fail_on: str | None = None,
    dq_max_age_days: int | None = None,
    dq_as_of: str | None = None,
    dq_min_fact_rows: int | None = None,
    dq_min_symbols: int | None = None,
    dq_history_path: str | None = None,
    recovery_enabled: bool | None = None,
    resume: bool | None = None,
    checkpoint_path: str | None = None,
    dead_letter_path: str | None = None,
    retry_max_attempts: int | None = None,
    retry_initial_backoff: float | None = None,
    retry_max_backoff: float | None = None,
    retry_multiplier: float | None = None,
    fail_on_quarantine: bool | None = None,
    run_id: str | None = None,
    log_format: str | None = None,
) -> Settings:
    """Resolve configuration from explicit overrides, then environment defaults."""
    resolved_source = (raw_source or _env("MDP_RAW_SOURCE") or "parquet").lower()
    if resolved_source not in VALID_RAW_SOURCES:
        raise ConfigError(
            f"MDP_RAW_SOURCE must be one of {VALID_RAW_SOURCES}, got {resolved_source!r}"
        )

    resolved_log_format = (log_format or _env("MDP_LOG_FORMAT") or "json").lower()
    if resolved_log_format not in VALID_LOG_FORMATS:
        raise ConfigError(
            f"MDP_LOG_FORMAT must be one of {VALID_LOG_FORMATS}, got {resolved_log_format!r}"
        )

    dbt_dir = _resolve_path(_env("MDP_DBT_DIR"), REPO_ROOT / "transforms" / "market_data_dbt")
    bronze_root = _resolve_path(
        _env("MDP_BRONZE_ROOT") or _env("BRONZE_ROOT"), REPO_ROOT / "data" / "bronze"
    )
    universe_path = _resolve_path(
        _env("MDP_UNIVERSE_PATH") or _env("UNIVERSE_PATH"),
        REPO_ROOT / "ingestion" / "universe" / "equities_universe.csv",
    )
    duckdb_path = _resolve_path(_env("MDP_DUCKDB_PATH"), dbt_dir / "dev.duckdb")
    run_root = _resolve_path(_env("MDP_RUN_ROOT"), REPO_ROOT / "run")

    dbt_command = tuple(shlex.split(_env("MDP_DBT_CMD") or "uv run dbt"))
    resolved_run_id = run_id or _env("MDP_RUN_ID") or _default_run_id()

    raw_lookback = (
        incremental_lookback_days
        if incremental_lookback_days is not None
        else _env("MDP_INCREMENTAL_LOOKBACK_DAYS") or "7"
    )
    try:
        resolved_lookback = int(raw_lookback)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"MDP_INCREMENTAL_LOOKBACK_DAYS must be an integer, got {raw_lookback!r}"
        ) from exc
    if resolved_lookback < 0:
        raise ConfigError("MDP_INCREMENTAL_LOOKBACK_DAYS must be >= 0")

    resolved_backfill_start = _parse_iso_date(
        "MDP_BACKFILL_START", backfill_start or _env("MDP_BACKFILL_START")
    )
    resolved_backfill_end = _parse_iso_date(
        "MDP_BACKFILL_END", backfill_end or _env("MDP_BACKFILL_END")
    )
    if (resolved_backfill_start is None) != (resolved_backfill_end is None):
        raise ConfigError("MDP_BACKFILL_START and MDP_BACKFILL_END must be set together")
    if (
        resolved_backfill_start
        and resolved_backfill_end
        and resolved_backfill_start > resolved_backfill_end
    ):
        raise ConfigError("MDP_BACKFILL_START must be on or before MDP_BACKFILL_END")

    raw_chunk_days = (
        backfill_chunk_days
        if backfill_chunk_days is not None
        else _env("MDP_BACKFILL_CHUNK_DAYS") or "1"
    )
    try:
        resolved_chunk_days = int(raw_chunk_days)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"MDP_BACKFILL_CHUNK_DAYS must be an integer, got {raw_chunk_days!r}"
        ) from exc
    if resolved_chunk_days < 1:
        raise ConfigError("MDP_BACKFILL_CHUNK_DAYS must be >= 1")

    backfill_state_dir = _resolve_path(
        backfill_state_dir or _env("MDP_BACKFILL_STATE_DIR"), run_root / "backfill"
    )

    resolved_dq_fail_on = (dq_fail_on or _env("MDP_DQ_FAIL_ON") or "critical").lower()
    if resolved_dq_fail_on not in VALID_DQ_FAIL_ON:
        raise ConfigError(
            f"MDP_DQ_FAIL_ON must be one of {VALID_DQ_FAIL_ON}, got {resolved_dq_fail_on!r}"
        )

    raw_dq_max_age = (
        dq_max_age_days if dq_max_age_days is not None else _env("MDP_DQ_MAX_AGE_DAYS") or "7"
    )
    try:
        resolved_dq_max_age = int(raw_dq_max_age)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"MDP_DQ_MAX_AGE_DAYS must be an integer, got {raw_dq_max_age!r}"
        ) from exc
    if resolved_dq_max_age < 0:
        raise ConfigError("MDP_DQ_MAX_AGE_DAYS must be >= 0")

    raw_dq_min_fact = (
        dq_min_fact_rows if dq_min_fact_rows is not None else _env("MDP_DQ_MIN_FACT_ROWS") or "1"
    )
    try:
        resolved_dq_min_fact = int(raw_dq_min_fact)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"MDP_DQ_MIN_FACT_ROWS must be an integer, got {raw_dq_min_fact!r}"
        ) from exc
    if resolved_dq_min_fact < 0:
        raise ConfigError("MDP_DQ_MIN_FACT_ROWS must be >= 0")

    raw_dq_min_symbols = (
        dq_min_symbols if dq_min_symbols is not None else _env("MDP_DQ_MIN_SYMBOLS") or "1"
    )
    try:
        resolved_dq_min_symbols = int(raw_dq_min_symbols)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"MDP_DQ_MIN_SYMBOLS must be an integer, got {raw_dq_min_symbols!r}"
        ) from exc
    if resolved_dq_min_symbols < 0:
        raise ConfigError("MDP_DQ_MIN_SYMBOLS must be >= 0")

    resolved_dq_as_of = _parse_iso_date("MDP_DQ_AS_OF", dq_as_of or _env("MDP_DQ_AS_OF"))
    dq_history_path = _resolve_path(
        dq_history_path or _env("MDP_DQ_HISTORY_PATH"),
        run_root / "data_quality" / "history.jsonl",
    )

    run_dir = run_root / resolved_run_id
    resolved_checkpoint_path = _resolve_path(
        checkpoint_path or _env("MDP_CHECKPOINT_PATH"),
        run_dir / "checkpoint.json",
    )
    resolved_dead_letter_path = _resolve_path(
        dead_letter_path or _env("MDP_DEAD_LETTER_PATH"),
        run_dir / "dead_letter.jsonl",
    )
    resolved_retry_max_attempts = _parse_int(
        "MDP_RETRY_MAX_ATTEMPTS",
        retry_max_attempts
        if retry_max_attempts is not None
        else _env("MDP_RETRY_MAX_ATTEMPTS") or "3",
        minimum=1,
    )
    resolved_retry_initial_backoff = _parse_float(
        "MDP_RETRY_INITIAL_BACKOFF",
        retry_initial_backoff
        if retry_initial_backoff is not None
        else _env("MDP_RETRY_INITIAL_BACKOFF") or "1.0",
    )
    resolved_retry_max_backoff = _parse_float(
        "MDP_RETRY_MAX_BACKOFF",
        retry_max_backoff
        if retry_max_backoff is not None
        else _env("MDP_RETRY_MAX_BACKOFF") or "30.0",
    )
    if resolved_retry_max_backoff < resolved_retry_initial_backoff:
        raise ConfigError("MDP_RETRY_MAX_BACKOFF must be >= MDP_RETRY_INITIAL_BACKOFF")
    resolved_retry_multiplier = _parse_float(
        "MDP_RETRY_MULTIPLIER",
        retry_multiplier if retry_multiplier is not None else _env("MDP_RETRY_MULTIPLIER") or "2.0",
        minimum=1.0,
    )

    return Settings(
        repo_root=REPO_ROOT,
        dbt_dir=dbt_dir,
        bronze_root=bronze_root,
        universe_path=universe_path,
        duckdb_path=duckdb_path,
        run_root=run_root,
        run_id=resolved_run_id,
        raw_source=resolved_source,
        target_date=target_date or _env("MDP_TARGET_DATE"),
        symbols=_parse_symbols(symbols) or _parse_symbols(_env("MDP_SYMBOLS")),
        skip_ingest=skip_ingest if skip_ingest is not None else _env_bool("MDP_SKIP_INGEST", False),
        ingest_strict=_env_bool("MDP_INGEST_STRICT", False),
        full_refresh=(
            full_refresh if full_refresh is not None else _env_bool("MDP_FULL_REFRESH", False)
        ),
        incremental_lookback_days=resolved_lookback,
        backfill_start=resolved_backfill_start,
        backfill_end=resolved_backfill_end,
        backfill_chunk_days=resolved_chunk_days,
        backfill_state_dir=backfill_state_dir,
        backfill_resume=(
            backfill_resume
            if backfill_resume is not None
            else _env_bool("MDP_BACKFILL_RESUME", True)
        ),
        dq_enabled=(dq_enabled if dq_enabled is not None else _env_bool("MDP_DQ_ENABLED", True)),
        dq_fail_on=resolved_dq_fail_on,
        dq_max_age_days=resolved_dq_max_age,
        dq_as_of=resolved_dq_as_of,
        dq_min_fact_rows=resolved_dq_min_fact,
        dq_min_symbols=resolved_dq_min_symbols,
        dq_history_path=dq_history_path,
        recovery_enabled=(
            recovery_enabled
            if recovery_enabled is not None
            else _env_bool("MDP_RECOVERY_ENABLED", True)
        ),
        resume=(resume if resume is not None else _env_bool("MDP_RESUME", True)),
        checkpoint_path=resolved_checkpoint_path,
        dead_letter_path=resolved_dead_letter_path,
        retry_max_attempts=resolved_retry_max_attempts,
        retry_initial_backoff=resolved_retry_initial_backoff,
        retry_max_backoff=resolved_retry_max_backoff,
        retry_multiplier=resolved_retry_multiplier,
        fail_on_quarantine=(
            fail_on_quarantine
            if fail_on_quarantine is not None
            else _env_bool("MDP_FAIL_ON_QUARANTINE", True)
        ),
        dbt_command=dbt_command,
        log_format=resolved_log_format,
    )
