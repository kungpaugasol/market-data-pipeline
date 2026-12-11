"""Unit tests for the chunked, resumable historical backfill.

All tests use an injected fetch function, so no network access or dbt build is
required. They cover the full range path, idempotent replays, and partial
resume after a failed chunk.
"""

from __future__ import annotations

import json
from datetime import date

import pandas as pd
import pytest

from ingestion.backfill import (
    BackfillRequest,
    BackfillRunner,
    BackfillState,
    iter_chunks,
)
from ingestion.bronze.daily_ohlcv import ingest_symbol, run_daily_ingestion

ARCHIVE_COLUMNS = ["run_id", "ingestion_ts"]


def _day(value: str) -> date:
    return date.fromisoformat(value)


def _frame(
    symbol: str,
    dates: list[pd.Timestamp],
    run_id: str,
    ingestion_ts: pd.Timestamp,
) -> pd.DataFrame:
    rows = []
    for offset, trade_date in enumerate(dates):
        close = 100.0 + offset
        rows.append(
            {
                "Date": pd.Timestamp(trade_date),
                "Open": close - 0.5,
                "High": close + 1.0,
                "Low": close - 1.0,
                "Close": close,
                "Adj Close": close,
                "Volume": 1_000 + offset,
                "symbol": symbol,
                "source": "test",
                "run_id": run_id,
                "ingestion_ts": ingestion_ts,
            }
        )
    if not rows:
        return pd.DataFrame(
            columns=[
                "Date",
                "Open",
                "High",
                "Low",
                "Close",
                "Adj Close",
                "Volume",
                "symbol",
                "source",
                "run_id",
                "ingestion_ts",
            ]
        )
    return pd.DataFrame(rows)


class FakeFetcher:
    """Deterministic business-day fetcher that records every call."""

    def __init__(self, fail_dates: set[date] | None = None) -> None:
        self.fail_dates = fail_dates or set()
        self.calls: list[tuple[str, date | None, date | None]] = []

    def __call__(self, symbol, run_id, ingestion_ts, *, start=None, end=None):
        self.calls.append((symbol, start, end))
        if start is None or end is None:
            raise AssertionError("backfill must request an explicit date range")
        business_days = list(pd.bdate_range(start, end))
        if any(day.date() in self.fail_dates for day in business_days):
            raise RuntimeError("simulated upstream failure")
        return _frame(symbol, business_days, run_id, ingestion_ts)

    def call_dates(self) -> list[date]:
        return sorted({start for _symbol, start, _end in self.calls})


class DayFetcher:
    """Mimics the live path's trailing window returning one known day."""

    def __init__(self, day: str) -> None:
        self.day = day

    def __call__(self, symbol, run_id, ingestion_ts, *, start=None, end=None):
        return _frame(symbol, [pd.Timestamp(self.day)], run_id, ingestion_ts)


def _request(
    start: str, end: str, symbols: tuple[str, ...], chunk_days: int = 1
) -> BackfillRequest:
    return BackfillRequest(start=_day(start), end=_day(end), symbols=symbols, chunk_days=chunk_days)


def _partition(bronze_root, symbol: str, day: str) -> pd.DataFrame:
    path = bronze_root / "daily_ohlcv" / f"dt={day}" / f"symbol={symbol}" / "data.parquet"
    return pd.read_parquet(path)


def _normalized(frame: pd.DataFrame) -> pd.DataFrame:
    return (
        frame.drop(columns=ARCHIVE_COLUMNS).sort_values(["symbol", "Date"]).reset_index(drop=True)
    )


def test_iter_chunks_covers_range_and_validates_input():
    assert list(iter_chunks(_day("2024-01-01"), _day("2024-01-05"), 2)) == [
        (_day("2024-01-01"), _day("2024-01-02")),
        (_day("2024-01-03"), _day("2024-01-04")),
        (_day("2024-01-05"), _day("2024-01-05")),
    ]
    assert len(list(iter_chunks(_day("2024-01-01"), _day("2024-01-03"), 1))) == 3

    with pytest.raises(ValueError):
        list(iter_chunks(_day("2024-01-05"), _day("2024-01-01"), 1))
    with pytest.raises(ValueError):
        list(iter_chunks(_day("2024-01-01"), _day("2024-01-05"), 0))


def test_range_backfill_writes_every_chunk_and_reports_progress(tmp_path):
    fetcher = FakeFetcher()
    request = _request("2024-01-02", "2024-01-05", ("AAPL", "MSFT"))
    state_path = tmp_path / "state.json"

    summary = BackfillRunner(
        request,
        bronze_root=tmp_path / "bronze",
        state_path=state_path,
        fetch_fn=fetcher,
    ).run()

    assert summary.status == "succeeded"
    assert summary.complete is True
    assert summary.total_chunks == 4
    assert summary.completed_chunks == 4
    assert summary.skipped_chunks == 0
    assert summary.failed_chunks == 0
    assert summary.rows_written == 8  # 4 weekdays x 2 symbols

    for day in ("2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"):
        for symbol in ("AAPL", "MSFT"):
            assert _partition(tmp_path / "bronze", symbol, day).shape[0] == 1

    payload = json.loads(state_path.read_text())
    assert payload["fingerprint"] == request.fingerprint()
    assert len(payload["completed"]) == 4

    # A second identical run skips everything and performs no fetches.
    replay = BackfillRunner(
        request,
        bronze_root=tmp_path / "bronze",
        state_path=state_path,
        fetch_fn=fetcher,
    ).run()
    assert replay.skipped_chunks == 4
    assert replay.completed_chunks == 0
    assert replay.rows_written == 0
    assert replay.complete is True
    assert len(fetcher.calls) == 8  # unchanged by the replay


def test_backfill_replay_is_idempotent_without_resume(tmp_path):
    fetcher = FakeFetcher()
    request = _request("2024-01-02", "2024-01-04", ("AAPL",))
    state_path = tmp_path / "state.json"
    bronze_root = tmp_path / "bronze"

    first = BackfillRunner(
        request, bronze_root=bronze_root, state_path=state_path, fetch_fn=fetcher
    ).run()
    assert first.rows_written == 3

    before = _normalized(_partition(bronze_root, "AAPL", "2024-01-02"))
    file_path = bronze_root / "daily_ohlcv" / "dt=2024-01-02" / "symbol=AAPL" / "data.parquet"

    # Forced replay rewrites every chunk; the logical row is unchanged.
    second = BackfillRunner(
        request,
        bronze_root=bronze_root,
        state_path=state_path,
        resume=False,
        fetch_fn=fetcher,
    ).run()
    assert second.completed_chunks == 3
    assert second.rows_written == 3

    after_frame = _partition(bronze_root, "AAPL", "2024-01-02")
    assert after_frame.shape[0] == 1
    pd.testing.assert_frame_equal(before, _normalized(after_frame))
    bytes_after_forced = file_path.read_bytes()

    # A resumed replay is a strict no-op and does not touch the partition bytes.
    BackfillRunner(request, bronze_root=bronze_root, state_path=state_path, fetch_fn=fetcher).run()
    assert file_path.read_bytes() == bytes_after_forced


def test_partial_failure_resumes_only_unfinished_chunks(tmp_path):
    state_path = tmp_path / "state.json"
    bronze_root = tmp_path / "bronze"
    request = _request("2024-01-02", "2024-01-04", ("AAPL",))

    failing = FakeFetcher(fail_dates={_day("2024-01-03")})
    first = BackfillRunner(
        request, bronze_root=bronze_root, state_path=state_path, fetch_fn=failing
    ).run()

    assert first.status == "failed"
    assert first.complete is False
    assert first.total_chunks == 3
    assert first.completed_chunks == 2
    assert first.failed_chunks == 1
    assert first.rows_written == 2
    failed_chunk = next(chunk for chunk in first.chunks if chunk.status == "failed")
    assert failed_chunk.start == "2024-01-03"
    assert failing.call_dates() == [
        _day("2024-01-02"),
        _day("2024-01-03"),
        _day("2024-01-04"),
    ]

    healthy = FakeFetcher()
    second = BackfillRunner(
        request, bronze_root=bronze_root, state_path=state_path, fetch_fn=healthy
    ).run()

    assert second.status == "succeeded"
    assert second.complete is True
    assert second.skipped_chunks == 2
    assert second.completed_chunks == 1
    assert second.failed_chunks == 0
    assert second.rows_written == 1
    assert healthy.call_dates() == [_day("2024-01-03")]
    assert [chunk.status for chunk in second.chunks] == ["skipped", "complete", "skipped"]

    for day in ("2024-01-02", "2024-01-03", "2024-01-04"):
        assert _partition(bronze_root, "AAPL", day).shape[0] == 1

    payload = json.loads(state_path.read_text())
    assert len(payload["completed"]) == 3


def test_strict_backfill_stops_at_first_failure_then_resumes(tmp_path):
    state_path = tmp_path / "state.json"
    bronze_root = tmp_path / "bronze"
    request = _request("2024-01-02", "2024-01-04", ("AAPL",))

    failing = FakeFetcher(fail_dates={_day("2024-01-03")})
    first = BackfillRunner(
        request,
        bronze_root=bronze_root,
        state_path=state_path,
        strict=True,
        fetch_fn=failing,
    ).run()

    assert first.completed_chunks == 1
    assert first.failed_chunks == 1
    assert failing.call_dates() == [_day("2024-01-02"), _day("2024-01-03")]

    healthy = FakeFetcher()
    second = BackfillRunner(
        request, bronze_root=bronze_root, state_path=state_path, fetch_fn=healthy
    ).run()

    assert second.complete is True
    assert second.skipped_chunks == 1
    assert second.completed_chunks == 2
    assert healthy.call_dates() == [_day("2024-01-03"), _day("2024-01-04")]


def test_backfill_and_incremental_paths_share_the_same_write_logic(tmp_path):
    fetcher = FakeFetcher()
    request = _request("2024-01-02", "2024-01-04", ("AAPL",))
    backfill_root = tmp_path / "backfill"
    incremental_root = tmp_path / "incremental"

    BackfillRunner(
        request,
        bronze_root=backfill_root,
        state_path=tmp_path / "state.json",
        fetch_fn=fetcher,
    ).run()

    # The live/incremental path writes one target date at a time.
    for day in ("2024-01-02", "2024-01-03", "2024-01-04"):
        run_daily_ingestion(
            target_date=day,
            symbols=["AAPL"],
            fetch_fn=DayFetcher(day),
            bronze_root=incremental_root,
        )

    for day in ("2024-01-02", "2024-01-03", "2024-01-04"):
        backfilled = _normalized(_partition(backfill_root, "AAPL", day))
        incremental = _normalized(_partition(incremental_root, "AAPL", day))
        pd.testing.assert_frame_equal(backfilled, incremental)


def test_state_from_a_different_request_is_not_reused(tmp_path):
    state_path = tmp_path / "state.json"
    bronze_root = tmp_path / "bronze"

    first = _request("2024-01-02", "2024-01-03", ("AAPL",))
    BackfillRunner(
        first,
        bronze_root=bronze_root,
        state_path=state_path,
        fetch_fn=FakeFetcher(),
    ).run()
    previous = BackfillState(state_path, first)
    previous.load()
    assert len(previous.completed) == 2

    other = _request("2024-01-02", "2024-01-03", ("MSFT",))
    fetcher = FakeFetcher()
    summary = BackfillRunner(
        other, bronze_root=bronze_root, state_path=state_path, fetch_fn=fetcher
    ).run()
    assert summary.skipped_chunks == 0
    assert summary.completed_chunks == 2
    assert len(fetcher.calls) == 2


def test_ingest_symbol_is_shared_entrypoint_for_a_chunk(tmp_path):
    fetcher = FakeFetcher()
    rows = ingest_symbol(
        "AAPL",
        run_id="test-run",
        ingestion_ts=pd.Timestamp("2024-01-01T00:00:00Z"),
        start=_day("2024-01-02"),
        end=_day("2024-01-03"),
        bronze_root=tmp_path / "bronze",
        fetch_fn=fetcher,
    )
    assert rows == 2
    assert _partition(tmp_path / "bronze", "AAPL", "2024-01-03").shape[0] == 1
