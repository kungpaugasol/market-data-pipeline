"""Incremental loading primitives for DuckDB-backed models.

This module implements a reusable, watermark-driven loader for DuckDB-backed
models.  It is intentionally source-agnostic: callers hand it a
``pandas.DataFrame`` plus the model's key and watermark columns, and the loader
takes care of:

* **full-refresh vs incremental** modes (``mode="full-refresh"`` replaces the
  target, ``mode="incremental"`` only applies the unprocessed window),
* **dedup / upsert** semantics (``merge`` upserts on the business key, while
  ``append`` inserts only keys that do not yet exist),
* **late-arriving and out-of-order** records (a configurable ``lookback`` window
  is re-read so older records can still be applied), and
* **persistent watermark state** (stored in the ``_incremental_watermarks``
  metadata table inside the same DuckDB database).

The watermark never moves backwards, and a re-run of the same batch is
idempotent: merge overwrites the same keys and append skips keys already
present.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

import duckdb
import pandas as pd

Strategy = Literal["merge", "append"]
Mode = Literal["incremental", "full-refresh"]

DEFAULT_STATE_TABLE = "_incremental_watermarks"
DEFAULT_TEMP_TABLE = "_incremental_incoming"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class IncrementalError(ValueError):
    """Raised when an incremental load is configured or fed invalid data."""


@dataclass(frozen=True)
class LoadResult:
    """Outcome of one incremental load, safe to serialize into logs."""

    model: str
    mode: str
    strategy: str
    rows_received: int
    rows_eligible: int
    rows_inserted: int
    rows_updated: int
    rows_late: int
    rows_out_of_order: int
    watermark_before: Any
    watermark_after: Any

    def as_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "mode": self.mode,
            "strategy": self.strategy,
            "rows_received": self.rows_received,
            "rows_eligible": self.rows_eligible,
            "rows_inserted": self.rows_inserted,
            "rows_updated": self.rows_updated,
            "rows_late": self.rows_late,
            "rows_out_of_order": self.rows_out_of_order,
            "watermark_before": self.watermark_before,
            "watermark_after": self.watermark_after,
        }


def _ident(name: str) -> str:
    if not _IDENTIFIER.match(name):
        raise IncrementalError(
            f"unsafe SQL identifier {name!r}; use letters, digits, and underscores"
        )
    return f'"{name}"'


def _sql_columns(columns: Sequence[str]) -> str:
    return ", ".join(_ident(column) for column in columns)


def _fetch_one(result: duckdb.DuckDBPyConnection) -> tuple[Any, ...] | None:
    rows = result.fetchall()
    return rows[0] if rows else None


def _watermark_dtype(series: pd.Series) -> str:
    if pd.api.types.is_datetime64_any_dtype(series):
        return "timestamp"
    if pd.api.types.is_integer_dtype(series):
        return "integer"
    if pd.api.types.is_float_dtype(series):
        return "float"
    return "string"


def _watermark_to_text(value: Any, dtype: str) -> str | None:
    if value is None or pd.isna(value):
        return None
    if dtype == "timestamp":
        return pd.Timestamp(value).isoformat()
    return str(value)


def _watermark_from_text(value: str | None, dtype: str) -> Any:
    if value is None:
        return None
    if dtype == "timestamp":
        return pd.Timestamp(value)
    if dtype == "integer":
        return int(value)
    if dtype == "float":
        return float(value)
    return value


class WatermarkStore:
    """Persistent per-model watermark state backed by a DuckDB table."""

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        state_table: str = DEFAULT_STATE_TABLE,
    ) -> None:
        self.connection = connection
        self.state_table = _ident(state_table)
        self._ensure()

    def _ensure(self) -> None:
        self.connection.execute(
            f"""
            create table if not exists {self.state_table} (
                model_name varchar primary key,
                watermark varchar,
                watermark_type varchar,
                row_count bigint,
                strategy varchar,
                mode varchar,
                updated_at timestamp
            )
            """
        ).fetchall()

    def read(self, model_name: str) -> tuple[str | None, str | None]:
        row = _fetch_one(
            self.connection.execute(
                f"select watermark, watermark_type from {self.state_table} where model_name = ?",
                [model_name],
            )
        )
        if row is None:
            return None, None
        return row[0], row[1]

    def write(
        self,
        model_name: str,
        *,
        watermark: Any,
        watermark_type: str,
        row_count: int,
        strategy: str,
        mode: str,
    ) -> None:
        self.connection.execute(
            f"""
            insert or replace into {self.state_table}
                (model_name, watermark, watermark_type, row_count, strategy, mode, updated_at)
            values (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                model_name,
                _watermark_to_text(watermark, watermark_type),
                watermark_type,
                row_count,
                strategy,
                mode,
                pd.Timestamp.now(tz="UTC").tz_localize(None),
            ],
        ).fetchall()


class IncrementalLoader:
    """Watermark-driven merge/append loader for a single DuckDB target table."""

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        model: str,
        *,
        target_table: str,
        key_columns: Sequence[str],
        watermark_column: str,
        strategy: Strategy = "merge",
        mode: Mode = "incremental",
        lookback: int | float | dt.timedelta | pd.Timedelta | None = None,
        state_table: str = DEFAULT_STATE_TABLE,
    ) -> None:
        if not key_columns:
            raise IncrementalError("key_columns must contain at least one column")
        if strategy not in ("merge", "append"):
            raise IncrementalError(f"strategy must be 'merge' or 'append', got {strategy!r}")
        normalized_mode = str(mode).replace("_", "-")
        if normalized_mode not in ("incremental", "full-refresh"):
            raise IncrementalError(f"mode must be 'incremental' or 'full-refresh', got {mode!r}")

        self.connection = connection
        self.model = model
        self.target_table = _ident(target_table)
        self.target_name = target_table
        self.key_columns = tuple(key_columns)
        self.watermark_column = watermark_column
        self.strategy = strategy
        self.mode = normalized_mode
        self.lookback = lookback
        self.store = WatermarkStore(connection, state_table)

    def read_watermark(self, frame: pd.DataFrame | None = None) -> Any:
        """Return the persisted watermark, coerced to ``frame``'s column type."""
        raw, stored_type = self.store.read(self.model)
        dtype = stored_type or (self._dtype(frame) if frame is not None else "timestamp")
        return _watermark_from_text(raw, dtype)

    def load(self, frame: pd.DataFrame) -> LoadResult:
        """Apply ``frame`` to the target using the configured incremental mode."""
        self._validate_frame(frame)
        if frame.empty:
            return LoadResult(
                model=self.model,
                mode=self.mode,
                strategy=self.strategy,
                rows_received=0,
                rows_eligible=0,
                rows_inserted=0,
                rows_updated=0,
                rows_late=0,
                rows_out_of_order=0,
                watermark_before=self.read_watermark(frame),
                watermark_after=self.read_watermark(frame),
            )

        incoming = frame.reset_index(drop=True)
        dtype = self._dtype(incoming)
        batch_max = incoming[self.watermark_column].max()
        target_exists = self._table_exists()
        full_refresh = self.mode == "full-refresh" or not target_exists

        if full_refresh:
            prepared = self._deduplicate(incoming)
            self._replace_target(prepared)
            watermark_after = prepared[self.watermark_column].max()
            self._persist_state(watermark_after, dtype, len(prepared))
            return LoadResult(
                model=self.model,
                mode="full-refresh",
                strategy=self.strategy,
                rows_received=len(frame),
                rows_eligible=len(prepared),
                rows_inserted=len(prepared),
                rows_updated=0,
                rows_late=0,
                rows_out_of_order=self._out_of_order(incoming),
                watermark_before=None,
                watermark_after=watermark_after,
            )

        watermark_before = self._current_watermark(incoming, dtype)
        window_start = self._window_start(watermark_before, dtype)
        eligible = incoming[incoming[self.watermark_column] >= window_start]
        rows_late = int((eligible[self.watermark_column] < watermark_before).sum())
        rows_out_of_order = self._out_of_order(incoming)
        prepared = self._deduplicate(eligible)

        if prepared.empty:
            self._persist_state(watermark_before, dtype, self._row_count())
            return LoadResult(
                model=self.model,
                mode="incremental",
                strategy=self.strategy,
                rows_received=len(frame),
                rows_eligible=0,
                rows_inserted=0,
                rows_updated=0,
                rows_late=rows_late,
                rows_out_of_order=rows_out_of_order,
                watermark_before=watermark_before,
                watermark_after=watermark_before,
            )

        matched = self._count_matching(prepared)
        if self.strategy == "merge":
            inserted = len(prepared) - matched
            updated = matched
            self._merge(prepared)
        else:
            inserted = len(prepared) - matched
            updated = 0
            self._append_new(prepared)

        watermark_after = max(watermark_before, batch_max)
        self._persist_state(watermark_after, dtype, self._row_count())
        return LoadResult(
            model=self.model,
            mode="incremental",
            strategy=self.strategy,
            rows_received=len(frame),
            rows_eligible=len(prepared),
            rows_inserted=inserted,
            rows_updated=updated,
            rows_late=rows_late,
            rows_out_of_order=rows_out_of_order,
            watermark_before=watermark_before,
            watermark_after=watermark_after,
        )

    def _validate_frame(self, frame: pd.DataFrame) -> None:
        required = (*self.key_columns, self.watermark_column)
        missing = [column for column in required if column not in frame.columns]
        if missing:
            raise IncrementalError(f"frame is missing required columns: {missing}")
        if not frame.empty:
            for column in self.key_columns:
                if frame[column].isna().any():
                    raise IncrementalError(f"key column {column!r} contains null values")
            if frame[self.watermark_column].isna().any():
                raise IncrementalError(
                    f"watermark column {self.watermark_column!r} contains null values"
                )

    def _dtype(self, frame: pd.DataFrame) -> str:
        return _watermark_dtype(frame[self.watermark_column])

    def _table_exists(self) -> bool:
        row = _fetch_one(
            self.connection.execute(
                """
                select 1
                from information_schema.tables
                where table_name = ?
                  and table_schema not in ('information_schema', 'pg_catalog')
                """,
                [self.target_name],
            )
        )
        return row is not None

    def _row_count(self) -> int:
        row = _fetch_one(self.connection.execute(f"select count(*) from {self.target_table}"))
        return int(row[0]) if row else 0

    def _current_watermark(self, frame: pd.DataFrame, dtype: str) -> Any:
        stored_raw, _ = self.store.read(self.model)
        stored = _watermark_from_text(stored_raw, dtype)
        target_row = _fetch_one(
            self.connection.execute(
                f"select max({_ident(self.watermark_column)}) from {self.target_table}"
            )
        )
        target_max = target_row[0] if target_row else None
        if target_max is not None:
            target_max = _watermark_from_text(_watermark_to_text(target_max, dtype), dtype)
        candidates = [value for value in (stored, target_max) if value is not None]
        return max(candidates) if candidates else None

    def _window_start(self, watermark: Any, dtype: str) -> Any:
        if self.lookback is None or watermark is None:
            return watermark
        if dtype == "timestamp":
            if isinstance(self.lookback, (dt.timedelta, pd.Timedelta)):
                delta = pd.Timedelta(self.lookback)
            else:
                delta = pd.Timedelta(days=float(self.lookback))
            return pd.Timestamp(watermark) - delta
        if dtype in ("integer", "float"):
            if isinstance(self.lookback, (dt.timedelta, pd.Timedelta)):
                raise IncrementalError("numeric watermarks require a numeric lookback")
            return watermark - self.lookback
        return watermark

    def _out_of_order(self, frame: pd.DataFrame) -> int:
        deltas = frame[self.watermark_column].diff().dropna()
        if deltas.empty:
            return 0
        if pd.api.types.is_timedelta64_dtype(deltas.dtype):
            return int((deltas < pd.Timedelta(0)).sum())
        return int((deltas < 0).sum())

    def _deduplicate(self, frame: pd.DataFrame) -> pd.DataFrame:
        if frame.empty:
            return frame
        sequenced = frame.assign(_incremental_seq=range(len(frame)))
        ordered = sequenced.sort_values(
            [self.watermark_column, "_incremental_seq"], kind="mergesort"
        )
        deduped = ordered.drop_duplicates(subset=list(self.key_columns), keep="last")
        return deduped.drop(columns="_incremental_seq").reset_index(drop=True)

    def _stage(self, frame: pd.DataFrame) -> str:
        view = f"{DEFAULT_TEMP_TABLE}_df"
        self.connection.register(view, frame)
        self.connection.execute(
            f"create or replace temp table {_ident(DEFAULT_TEMP_TABLE)} as "
            f"select * from {_ident(view)}"
        ).fetchall()
        self.connection.unregister(view)
        return _ident(DEFAULT_TEMP_TABLE)

    def _replace_target(self, frame: pd.DataFrame) -> None:
        staged = self._stage(frame)
        self.connection.execute(
            f"create or replace table {self.target_table} as select * from {staged}"
        ).fetchall()

    def _key_match(self, left: str, right: str) -> str:
        return " and ".join(
            f"{left}.{_ident(key)} is not distinct from {right}.{_ident(key)}"
            for key in self.key_columns
        )

    def _count_matching(self, frame: pd.DataFrame) -> int:
        staged = self._stage(frame)
        row = _fetch_one(
            self.connection.execute(
                f"""
                select count(*)
                from {staged} as s
                where exists (
                    select 1 from {self.target_table} as t where {self._key_match("t", "s")}
                )
                """
            )
        )
        return int(row[0]) if row else 0

    def _merge(self, frame: pd.DataFrame) -> None:
        staged = self._stage(frame)
        columns = list(frame.columns)
        updates = [column for column in columns if column not in self.key_columns]
        if updates:
            update_clause = ", ".join(
                f"{_ident(column)} = s.{_ident(column)}" for column in updates
            )
        else:
            update_clause = f"{_ident(self.key_columns[0])} = s.{_ident(self.key_columns[0])}"
        insert_columns = _sql_columns(columns)
        insert_values = ", ".join(f"s.{_ident(column)}" for column in columns)
        self.connection.execute(
            f"""
            merge into {self.target_table} as t
            using {staged} as s
            on {self._key_match("t", "s")}
            when matched then update set {update_clause}
            when not matched then insert ({insert_columns}) values ({insert_values})
            """
        ).fetchall()

    def _append_new(self, frame: pd.DataFrame) -> None:
        staged = self._stage(frame)
        columns = _sql_columns(list(frame.columns))
        self.connection.execute(
            f"""
            insert into {self.target_table} ({columns})
            select {columns}
            from {staged} as s
            where not exists (
                select 1 from {self.target_table} as t where {self._key_match("t", "s")}
            )
            """
        ).fetchall()

    def _persist_state(self, watermark: Any, dtype: str, row_count: int) -> None:
        self.store.write(
            self.model,
            watermark=watermark,
            watermark_type=dtype,
            row_count=row_count,
            strategy=self.strategy,
            mode=self.mode,
        )
