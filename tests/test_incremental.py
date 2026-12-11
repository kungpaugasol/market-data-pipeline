"""Tests for the watermark-driven incremental loader.

Each test uses a throwaway DuckDB database so the target table and the
persistent watermark state survive multiple loader instances exactly as they
would across pipeline runs.
"""

from __future__ import annotations

import duckdb
import pandas as pd
import pytest

from ingestion.incremental import IncrementalLoader, WatermarkStore


def _row(symbol: str, trade_date: str, close: float, ingestion_ts: str) -> dict[str, object]:
    return {
        "symbol": symbol,
        "trade_date": pd.Timestamp(trade_date),
        "close": float(close),
        "ingestion_ts": pd.Timestamp(ingestion_ts),
    }


def _frame(*rows: dict[str, object]) -> pd.DataFrame:
    return pd.DataFrame(list(rows))


def _loader(connection: duckdb.DuckDBPyConnection, **overrides) -> IncrementalLoader:
    options = {
        "target_table": "daily_ohlcv",
        "key_columns": ("symbol", "trade_date"),
        "watermark_column": "ingestion_ts",
        "strategy": "merge",
        "mode": "incremental",
        "lookback": pd.Timedelta(days=2),
    }
    options.update(overrides)
    return IncrementalLoader(connection, "daily_ohlcv", **options)


def _count(connection: duckdb.DuckDBPyConnection) -> int:
    return connection.execute("select count(*) from daily_ohlcv").fetchone()[0]


def _close(connection: duckdb.DuckDBPyConnection, symbol: str, trade_date: str) -> float:
    return connection.execute(
        "select close from daily_ohlcv where symbol = ? and trade_date = ?",
        [symbol, pd.Timestamp(trade_date)],
    ).fetchone()[0]


@pytest.fixture
def connection(tmp_path):
    conn = duckdb.connect(str(tmp_path / "incremental.duckdb"))
    try:
        yield conn
    finally:
        conn.close()


def test_rerunning_same_batch_does_not_duplicate(connection):
    loader = _loader(connection)
    batch = _frame(
        _row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z"),
        _row("AAPL", "2024-01-03", 184.25, "2024-01-09T00:00:00Z"),
        _row("MSFT", "2024-01-02", 370.87, "2024-01-09T00:00:00Z"),
    )

    first = loader.load(batch)
    assert first.rows_inserted == 3
    assert first.watermark_after == pd.Timestamp("2024-01-09T00:00:00Z")
    assert _count(connection) == 3

    second = loader.load(batch)
    assert second.rows_inserted == 0
    assert second.rows_updated == 3
    assert _count(connection) == 3


def test_merge_upserts_changed_key_and_advances_watermark(connection):
    loader = _loader(connection, lookback=pd.Timedelta(days=5))
    loader.load(_frame(_row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z")))

    result = loader.load(_frame(_row("AAPL", "2024-01-02", 190.00, "2024-01-10T00:00:00Z")))

    assert result.rows_inserted == 0
    assert result.rows_updated == 1
    assert result.watermark_before == pd.Timestamp("2024-01-09T00:00:00Z")
    assert result.watermark_after == pd.Timestamp("2024-01-10T00:00:00Z")
    assert _count(connection) == 1
    assert _close(connection, "AAPL", "2024-01-02") == pytest.approx(190.00)


def test_out_of_order_batch_keeps_latest_watermark_per_key(connection):
    loader = _loader(connection)
    batch = _frame(
        _row("AAPL", "2024-01-02", 191.00, "2024-01-11T00:00:00Z"),
        _row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z"),
    )

    result = loader.load(batch)

    assert result.rows_out_of_order == 1
    assert result.rows_inserted == 1
    assert _count(connection) == 1
    assert _close(connection, "AAPL", "2024-01-02") == pytest.approx(191.00)


def test_late_arrival_within_lookback_is_applied_and_watermark_does_not_regress(connection):
    loader = _loader(connection, lookback=pd.Timedelta(days=2))
    loader.load(_frame(_row("AAPL", "2024-01-02", 185.64, "2024-01-10T00:00:00Z")))

    late = loader.load(_frame(_row("MSFT", "2024-01-03", 370.60, "2024-01-09T00:00:00Z")))

    assert late.rows_late == 1
    assert late.rows_inserted == 1
    assert late.watermark_before == pd.Timestamp("2024-01-10T00:00:00Z")
    assert late.watermark_after == pd.Timestamp("2024-01-10T00:00:00Z")
    assert _count(connection) == 2

    outside = loader.load(_frame(_row("NVDA", "2024-01-04", 47.99, "2024-01-01T00:00:00Z")))

    assert outside.rows_eligible == 0
    assert outside.rows_inserted == 0
    assert outside.watermark_after == pd.Timestamp("2024-01-10T00:00:00Z")
    assert _count(connection) == 2


def test_full_refresh_replaces_target_and_removes_stale_rows(connection):
    loader = _loader(connection)
    loader.load(
        _frame(
            _row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z"),
            _row("MSFT", "2024-01-02", 370.87, "2024-01-09T00:00:00Z"),
        )
    )

    refreshed = _loader(connection, mode="full-refresh").load(
        _frame(_row("AAPL", "2024-01-02", 200.00, "2024-01-12T00:00:00Z"))
    )

    assert refreshed.mode == "full-refresh"
    assert refreshed.rows_inserted == 1
    assert refreshed.watermark_after == pd.Timestamp("2024-01-12T00:00:00Z")
    assert _count(connection) == 1
    assert _close(connection, "AAPL", "2024-01-02") == pytest.approx(200.00)


def test_watermark_state_persists_across_connections(tmp_path):
    path = tmp_path / "persistent.duckdb"
    first_connection = duckdb.connect(str(path))
    try:
        _loader(first_connection).load(
            _frame(_row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z"))
        )
    finally:
        first_connection.close()

    second_connection = duckdb.connect(str(path))
    try:
        loader = _loader(second_connection)
        assert loader.read_watermark() == pd.Timestamp("2024-01-09T00:00:00Z")

        raw = WatermarkStore(second_connection).read("daily_ohlcv")
        assert raw == ("2024-01-09T00:00:00+00:00", "timestamp")
    finally:
        second_connection.close()


def test_append_is_idempotent_and_skips_existing_keys(connection):
    loader = _loader(connection, strategy="append", lookback=pd.Timedelta(days=5))
    original = _frame(_row("AAPL", "2024-01-02", 185.64, "2024-01-09T00:00:00Z"))
    assert loader.load(original).rows_inserted == 1

    replay = loader.load(original)
    assert replay.rows_inserted == 0
    assert replay.rows_updated == 0
    assert _count(connection) == 1
    assert _close(connection, "AAPL", "2024-01-02") == pytest.approx(185.64)

    mixed = loader.load(
        _frame(
            _row("AAPL", "2024-01-02", 999.00, "2024-01-11T00:00:00Z"),
            _row("MSFT", "2024-01-02", 370.87, "2024-01-11T00:00:00Z"),
        )
    )
    assert mixed.rows_inserted == 1
    assert mixed.rows_updated == 0
    assert _count(connection) == 2
    assert _close(connection, "AAPL", "2024-01-02") == pytest.approx(185.64)


def test_numeric_watermark_and_lookback(connection):
    loader = _loader(
        connection,
        target_table="events",
        key_columns=("event_id",),
        watermark_column="version",
        lookback=5,
        strategy="merge",
    )
    loader.load(pd.DataFrame([{"event_id": "a", "version": 10, "value": "v10"}]))

    updated = loader.load(pd.DataFrame([{"event_id": "a", "version": 8, "value": "v08"}]))
    assert updated.rows_late == 1
    assert updated.rows_updated == 1
    assert updated.watermark_before == 10
    assert updated.watermark_after == 10
    assert connection.execute("select value from events").fetchone()[0] == "v08"

    ignored = loader.load(pd.DataFrame([{"event_id": "b", "version": 3, "value": "v03"}]))
    assert ignored.rows_eligible == 0
    assert connection.execute("select count(*) from events").fetchone()[0] == 1


def test_invalid_configuration_is_rejected(connection):
    with pytest.raises(ValueError):
        _loader(connection, strategy="overwrite")
    with pytest.raises(ValueError):
        _loader(connection, mode="delta")
    with pytest.raises(ValueError):
        _loader(connection, key_columns=())
