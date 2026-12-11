"""Fixtures for end-to-end integration tests.

Every scenario runs the real orchestrator, which shells out to the real dbt CLI
against an embedded DuckDB warehouse and reads real Parquet files seeded from the
committed CSVs in ``fixtures/``. No external services or network access are
required, so the suite is safe to run in CI.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from orchestration.config import REPO_ROOT, Settings, load_settings
from orchestration.runner import run_pipeline

FIXTURES = Path(__file__).parent / "fixtures"
DBT_DIR = REPO_ROOT / "transforms" / "market_data_dbt"
ENV_KEYS = (
    "MDP_DBT_CMD",
    "MDP_DBT_DIR",
    "MDP_LOG_FORMAT",
    "MDP_SYMBOLS",
    "MDP_TARGET_DATE",
    "MDP_UNIVERSE_PATH",
    "MDP_RAW_SOURCE",
    "MDP_SKIP_INGEST",
    "MDP_INGEST_STRICT",
    "MDP_FULL_REFRESH",
    "MDP_INCREMENTAL_LOOKBACK_DAYS",
    "MDP_BACKFILL_START",
    "MDP_BACKFILL_END",
    "MDP_BACKFILL_CHUNK_DAYS",
    "MDP_BACKFILL_STATE_DIR",
    "MDP_BACKFILL_RESUME",
    "MDP_DQ_ENABLED",
    "MDP_DQ_FAIL_ON",
    "MDP_DQ_MAX_AGE_DAYS",
    "MDP_DQ_AS_OF",
    "MDP_DQ_MIN_FACT_ROWS",
    "MDP_DQ_MIN_SYMBOLS",
    "MDP_DQ_HISTORY_PATH",
    "MDP_RECOVERY_ENABLED",
    "MDP_RESUME",
    "MDP_CHECKPOINT_PATH",
    "MDP_DEAD_LETTER_PATH",
    "MDP_RETRY_MAX_ATTEMPTS",
    "MDP_RETRY_INITIAL_BACKOFF",
    "MDP_RETRY_MAX_BACKOFF",
    "MDP_RETRY_MULTIPLIER",
    "MDP_FAIL_ON_QUARANTINE",
    "MDP_BRONZE_ROOT",
    "MDP_DUCKDB_PATH",
    "MDP_RUN_ROOT",
    "MDP_RUN_ID",
    "BRONZE_ROOT",
    "UNIVERSE_PATH",
)


@dataclass(frozen=True)
class Workspace:
    """Per-test isolated paths for the three durable pipeline artifacts."""

    bronze_root: Path
    duckdb_path: Path
    run_root: Path
    run_id: str = "integration"

    @property
    def run_dir(self) -> Path:
        return self.run_root / self.run_id


class Harness:
    """Thin helper around a workspace that seeds fixtures and inspects results."""

    def __init__(self, workspace: Workspace) -> None:
        self.workspace = workspace
        self.run_count = 0
        self.settings: Settings = load_settings(
            raw_source="parquet",
            skip_ingest=True,
            run_id=workspace.run_id,
        )

    def seed_fixture(self, name: str) -> list[Path]:
        frame = pd.read_csv(FIXTURES / name)
        for column in ("Date", "ingestion_ts"):
            if column in frame.columns:
                frame[column] = pd.to_datetime(frame[column])
        return self._write_bronze(frame)

    def seed_empty(self) -> list[Path]:
        frame = pd.DataFrame(
            {
                "symbol": pd.Series(dtype="object"),
                "Date": pd.Series(dtype="datetime64[ns]"),
                "Open": pd.Series(dtype="float64"),
                "High": pd.Series(dtype="float64"),
                "Low": pd.Series(dtype="float64"),
                "Close": pd.Series(dtype="float64"),
                "Adj Close": pd.Series(dtype="float64"),
                "Volume": pd.Series(dtype="int64"),
                "source": pd.Series(dtype="object"),
                "run_id": pd.Series(dtype="object"),
                "ingestion_ts": pd.Series(dtype="datetime64[ns]"),
            }
        )
        return self._write_bronze(frame)

    def _write_bronze(self, frame: pd.DataFrame) -> list[Path]:
        if frame.empty:
            target = self.workspace.bronze_root / "daily_ohlcv" / "dt=1970-01-01" / "symbol=EMPTY"
            target.mkdir(parents=True, exist_ok=True)
            path = target / "data.parquet"
            frame.to_parquet(path, index=False)
            return [path]

        working = frame.copy()
        working["_partition_date"] = working["Date"].dt.date
        paths: list[Path] = []
        for (symbol, partition_date), group in working.groupby(["symbol", "_partition_date"]):
            group = group.drop(columns=["_partition_date"])
            target = (
                self.workspace.bronze_root
                / "daily_ohlcv"
                / f"dt={partition_date}"
                / f"symbol={symbol}"
            )
            target.mkdir(parents=True, exist_ok=True)
            path = target / "data.parquet"
            group.to_parquet(path, index=False)
            paths.append(path)
        return paths

    def run(self) -> int:
        # Each invocation is a distinct scheduled run, so it gets its own
        # checkpoint. Re-running the *same* id is reserved for crash resume.
        self.run_count += 1
        self.settings = load_settings(
            raw_source="parquet",
            skip_ingest=True,
            run_id=f"{self.workspace.run_id}-{self.run_count}",
        )
        return run_pipeline(self.settings)

    @property
    def run_dir(self) -> Path:
        return self.settings.run_dir

    def summary(self) -> dict:
        return json.loads((self.run_dir / "summary.json").read_text())

    def events(self) -> list[dict]:
        lines = (self.run_dir / "pipeline.log").read_text().splitlines()
        return [json.loads(line) for line in lines if line.strip()]

    def query(self, sql: str) -> list[tuple]:
        connection = duckdb.connect(str(self.settings.duckdb_path), read_only=True)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()

    @staticmethod
    def statuses(summary: dict) -> dict[str, str]:
        return {task["task"]: task["status"] for task in summary["tasks"]}


@pytest.fixture
def harness(tmp_path, monkeypatch) -> Harness:
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)

    workspace = Workspace(
        bronze_root=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        run_root=tmp_path / "run",
    )
    monkeypatch.setenv("MDP_RAW_SOURCE", "parquet")
    monkeypatch.setenv("MDP_SKIP_INGEST", "1")
    monkeypatch.setenv("MDP_INGEST_STRICT", "0")
    monkeypatch.setenv("MDP_LOG_FORMAT", "json")
    monkeypatch.setenv("MDP_BRONZE_ROOT", str(workspace.bronze_root))
    monkeypatch.setenv("MDP_DUCKDB_PATH", str(workspace.duckdb_path))
    monkeypatch.setenv("MDP_RUN_ROOT", str(workspace.run_root))
    monkeypatch.setenv("MDP_RUN_ID", workspace.run_id)

    # Start each scenario with a clean compile cache so dbt really recompiles
    # the model SQL against this test's isolated warehouse and fixtures.
    shutil.rmtree(DBT_DIR / "target", ignore_errors=True)

    return Harness(workspace)
