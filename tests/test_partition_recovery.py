"""Partition-level crash-resume and quarantine tests for ingestion."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from ingestion.backfill import BackfillRequest, BackfillRunner
from ingestion.bronze.daily_ohlcv import IngestionError, run_daily_ingestion
from recovery import (
    CheckpointStore,
    DeadLetterQueue,
    RecoveryContext,
    RetryPolicy,
)


def _frame(symbol: str, day: str, run_id: str) -> pd.DataFrame:
    close = 100.0
    return pd.DataFrame(
        [
            {
                "Date": pd.Timestamp(day),
                "Open": close - 0.5,
                "High": close + 1.0,
                "Low": close - 1.0,
                "Close": close,
                "Adj Close": close,
                "Volume": 1_000,
                "symbol": symbol,
                "source": "test",
                "run_id": run_id,
                "ingestion_ts": pd.Timestamp("2024-01-01T00:00:00Z"),
            }
        ]
    )


class SymbolFetcher:
    def __init__(self, poisoned: set[str] | None = None, crash_on: str | None = None) -> None:
        self.poisoned = poisoned or set()
        self.crash_on = crash_on
        self.calls: list[str] = []

    def __call__(self, symbol, run_id, ingestion_ts, *, start=None, end=None):
        self.calls.append(symbol)
        if symbol == self.crash_on:
            raise KeyboardInterrupt("simulated process crash")
        if symbol in self.poisoned:
            raise ValueError(f"poison record for {symbol}")
        day = "2024-01-02" if start is None else start.isoformat()
        return _frame(symbol, day, run_id)


def _recovery(tmp_path: Path, *, fail_on_quarantine: bool = False) -> RecoveryContext:
    checkpoint = CheckpointStore(
        tmp_path / "checkpoint.json", run_id="partition-run", fingerprint="fp"
    )
    checkpoint.load()
    return RecoveryContext(
        run_id="partition-run",
        checkpoint=checkpoint,
        dead_letter=DeadLetterQueue(tmp_path / "dead_letter.jsonl", run_id="partition-run"),
        retry_policy=RetryPolicy(max_attempts=2, initial_backoff=0.0, max_backoff=0.0),
        resume=True,
        fail_on_quarantine=fail_on_quarantine,
    )


def _partition(root: Path, symbol: str, day: str) -> Path:
    return root / "daily_ohlcv" / f"dt={day}" / f"symbol={symbol}" / "data.parquet"


def test_poison_symbol_is_quarantined_then_replayed_without_duplicates(tmp_path):
    bronze_root = tmp_path / "bronze"
    recovery = _recovery(tmp_path)
    poisoned = SymbolFetcher(poisoned={"BAD"})

    first = run_daily_ingestion(
        target_date="2024-01-02",
        symbols=["AAPL", "BAD", "MSFT"],
        fetch_fn=poisoned,
        bronze_root=bronze_root,
        run_id="partition-run",
        recovery=recovery,
    )

    assert first.succeeded == 2
    assert first.quarantined == ["BAD"]
    assert recovery.dead_letter.count() == 1
    entry = recovery.dead_letter.entries()[0]
    assert entry.partition == "dt=2024-01-02/symbol=BAD"
    assert "ValueError" in entry.error
    assert recovery.checkpoint.is_partition_succeeded("ingest", "dt=2024-01-02/symbol=AAPL")
    bad = recovery.checkpoint.task_state("ingest").partitions["dt=2024-01-02/symbol=BAD"]
    assert bad.status == "quarantined"
    for symbol in ("AAPL", "MSFT"):
        assert _partition(bronze_root, symbol, "2024-01-02").exists()

    # Replay: completed partitions are skipped, the poison partition is retried.
    healthy = SymbolFetcher()
    second = run_daily_ingestion(
        target_date="2024-01-02",
        symbols=["AAPL", "BAD", "MSFT"],
        fetch_fn=healthy,
        bronze_root=bronze_root,
        run_id="partition-run",
        recovery=recovery,
    )

    assert second.succeeded == 3
    assert second.quarantined == []
    assert healthy.calls == ["BAD"]  # AAPL/MSFT came from the checkpoint
    assert recovery.dead_letter.count() == 1  # no synthetic failure on replay
    for symbol in ("AAPL", "BAD", "MSFT"):
        frame = pd.read_parquet(_partition(bronze_root, symbol, "2024-01-02"))
        assert frame.shape[0] == 1  # exactly one row, no duplication


def test_crash_mid_partition_run_resumes_from_checkpoint(tmp_path):
    bronze_root = tmp_path / "bronze"
    recovery = _recovery(tmp_path)
    crashing = SymbolFetcher(crash_on="CRASH")

    with pytest.raises(KeyboardInterrupt):
        run_daily_ingestion(
            target_date="2024-01-02",
            symbols=["AAPL", "CRASH", "MSFT"],
            fetch_fn=crashing,
            bronze_root=bronze_root,
            run_id="partition-run",
            recovery=recovery,
        )

    assert recovery.checkpoint.is_partition_succeeded("ingest", "dt=2024-01-02/symbol=AAPL")
    assert _partition(bronze_root, "AAPL", "2024-01-02").exists()

    healthy = SymbolFetcher()
    result = run_daily_ingestion(
        target_date="2024-01-02",
        symbols=["AAPL", "CRASH", "MSFT"],
        fetch_fn=healthy,
        bronze_root=bronze_root,
        run_id="partition-run",
        recovery=recovery,
    )

    assert result.succeeded == 3
    assert healthy.calls == ["CRASH", "MSFT"]
    for symbol in ("AAPL", "CRASH", "MSFT"):
        assert pd.read_parquet(_partition(bronze_root, symbol, "2024-01-02")).shape[0] == 1


def test_fail_on_quarantine_raises_but_keeps_dead_letter(tmp_path):
    recovery = _recovery(tmp_path, fail_on_quarantine=True)
    poisoned = SymbolFetcher(poisoned={"BAD"})

    with pytest.raises(IngestionError, match="quarantined"):
        run_daily_ingestion(
            target_date="2024-01-02",
            symbols=["AAPL", "BAD"],
            fetch_fn=poisoned,
            bronze_root=tmp_path / "bronze",
            run_id="partition-run",
            recovery=recovery,
        )

    assert recovery.dead_letter.count() == 1
    assert recovery.checkpoint.is_partition_succeeded("ingest", "dt=2024-01-02/symbol=AAPL")


def test_backfill_quarantines_poison_symbol_and_resumes(tmp_path):
    request = BackfillRequest(
        start=date.fromisoformat("2024-01-02"),
        end=date.fromisoformat("2024-01-02"),
        symbols=("AAPL", "BAD"),
    )
    recovery = _recovery(tmp_path)
    poisoned = SymbolFetcher(poisoned={"BAD"})

    first = BackfillRunner(
        request,
        bronze_root=tmp_path / "bronze",
        state_path=tmp_path / "backfill-state.json",
        checkpoint=recovery.checkpoint,
        dead_letter=recovery.dead_letter,
        retry_policy=recovery.retry_policy,
        fail_on_quarantine=False,
        fetch_fn=poisoned,
    ).run()

    assert first.quarantined_chunks == 1
    assert first.quarantined_records == 1
    assert first.complete is False
    assert recovery.dead_letter.count() == 1
    assert _partition(tmp_path / "bronze", "AAPL", "2024-01-02").exists()
    assert not _partition(tmp_path / "bronze", "BAD", "2024-01-02").exists()

    healthy = SymbolFetcher()
    second = BackfillRunner(
        request,
        bronze_root=tmp_path / "bronze",
        state_path=tmp_path / "backfill-state.json",
        checkpoint=recovery.checkpoint,
        dead_letter=recovery.dead_letter,
        retry_policy=recovery.retry_policy,
        fail_on_quarantine=False,
        fetch_fn=healthy,
    ).run()

    assert second.complete is True
    assert second.completed_chunks == 1
    assert healthy.calls == ["BAD"]  # AAPL was resumed from the checkpoint
    for symbol in ("AAPL", "BAD"):
        assert pd.read_parquet(_partition(tmp_path / "bronze", symbol, "2024-01-02")).shape[0] == 1
