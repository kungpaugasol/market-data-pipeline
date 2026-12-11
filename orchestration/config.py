"""Environment-driven configuration for the pipeline orchestrator.

All paths are resolved relative to the repository root so the pipeline can be
launched from any working directory. No paths or credentials are hardcoded:

``MDP_RAW_SOURCE``   seed | parquet   (default: parquet)
``MDP_SKIP_INGEST``  1 | 0            (default: 0; reuse existing bronze data)
``MDP_INGEST_STRICT``1 | 0            (default: 0; fail-closed on partial ingest)
``MDP_SYMBOLS``      comma-separated symbol override
``MDP_TARGET_DATE``  yyyy-mm-dd ingestion target (default: all days returned)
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
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

VALID_RAW_SOURCES = ("seed", "parquet")
VALID_LOG_FORMATS = ("json", "text")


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
    def run_dir(self) -> Path:
        return self.run_root / self.run_id

    def dbt_vars(self) -> dict[str, str]:
        """dbt ``--vars`` payload derived from the resolved source mode."""
        vars_: dict[str, str] = {"raw_source": self.raw_source}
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
            "run_id": self.run_id,
            "log_format": self.log_format,
        }


def _default_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def load_settings(
    *,
    raw_source: str | None = None,
    symbols: str | None = None,
    target_date: str | None = None,
    skip_ingest: bool | None = None,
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
        dbt_command=dbt_command,
        log_format=resolved_log_format,
    )
