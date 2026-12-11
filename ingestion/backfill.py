"""Chunked, resumable historical backfill for bronze OHLCV ingestion.

The runner walks an inclusive ``[start, end]`` date range in fixed-size chunks
(one day by default) and reuses the exact same per-symbol path as the live
incremental job: :func:`ingestion.bronze.daily_ohlcv.ingest_symbol`, which
fetches, validates with Pandera, and upserts into the ``(symbol, Date)``
partitioned Parquet layout.

Progress is checkpointed to a JSON ledger after every successful chunk. If a
run is interrupted or a chunk fails, the next invocation with the same request
skips completed chunks and retries only the unfinished work. Because every write
is an idempotent upsert, replaying a chunk never creates duplicate rows.

Usage::

    uv run python -m ingestion.backfill --start 2024-01-01 --end 2024-03-31
    uv run python -m ingestion.backfill --start 2024-01-01 --end 2024-03-31 \\
        --chunk-days 7 --symbols AAPL,MSFT --summary-path run/backfill.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from ingestion.bronze.daily_ohlcv import (
    FetchFn,
    fetch_daily_ohlcv,
    ingest_symbol,
)
from ingestion.common.config import BACKFILL_STATE_ROOT, BRONZE_ROOT, UNIVERSE_PATH
from ingestion.common.logging_config import configure_logging
from ingestion.universe.loader import get_active_universe
from recovery import (
    NO_RETRY,
    CheckpointStore,
    DeadLetterQueue,
    RetryPolicy,
    execute_partition,
)

logger = logging.getLogger(__name__)


class BackfillError(RuntimeError):
    """Raised when a backfill request is invalid or cannot be completed."""


def parse_date(value: str) -> date:
    """Argparse type that accepts ``YYYY-MM-DD``."""
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid date {value!r}; expected YYYY-MM-DD") from exc


def parse_symbols(value: str | None) -> tuple[str, ...] | None:
    """Parse a comma-separated symbol override, upper-casing entries."""
    if value is None:
        return None
    symbols = tuple(symbol.strip().upper() for symbol in value.split(",") if symbol.strip())
    return symbols or None


def iter_chunks(start: date, end: date, chunk_days: int = 1) -> Iterator[tuple[date, date]]:
    """Yield inclusive ``(chunk_start, chunk_end)`` pairs covering ``[start, end]``."""
    if chunk_days < 1:
        raise ValueError(f"chunk_days must be >= 1, got {chunk_days}")
    if start > end:
        raise ValueError(f"start ({start}) must be on or before end ({end})")
    step = timedelta(days=chunk_days)
    current = start
    while current <= end:
        chunk_end = min(current + step - timedelta(days=1), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


@dataclass(frozen=True)
class BackfillRequest:
    """Immutable description of a historical backfill request."""

    start: date
    end: date
    symbols: tuple[str, ...]
    chunk_days: int = 1

    def __post_init__(self) -> None:
        if not self.symbols:
            raise ValueError("symbols must contain at least one symbol")
        if self.chunk_days < 1:
            raise ValueError(f"chunk_days must be >= 1, got {self.chunk_days}")
        if self.start > self.end:
            raise ValueError(f"start ({self.start}) must be on or before end ({self.end})")

    def fingerprint(self) -> str:
        """Stable identifier so unrelated requests never share a ledger."""
        payload = json.dumps(
            {
                "start": self.start.isoformat(),
                "end": self.end.isoformat(),
                "chunk_days": self.chunk_days,
                "symbols": list(self.symbols),
            },
            sort_keys=True,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def chunks(self) -> list[tuple[date, date]]:
        return list(iter_chunks(self.start, self.end, self.chunk_days))

    def as_dict(self) -> dict[str, Any]:
        return {
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "symbols": list(self.symbols),
            "chunk_days": self.chunk_days,
            "fingerprint": self.fingerprint(),
        }


@dataclass
class ChunkReport:
    """Outcome for a single date chunk."""

    start: str
    end: str
    status: str
    rows: int = 0
    succeeded_symbols: int = 0
    failed_symbols: list[str] = field(default_factory=list)
    quarantined_symbols: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    duration_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BackfillSummary:
    """Aggregate report emitted at the end of a backfill run."""

    request: BackfillRequest
    state_path: str
    resumed: bool
    total_chunks: int
    completed_chunks: int = 0
    skipped_chunks: int = 0
    failed_chunks: int = 0
    quarantined_chunks: int = 0
    quarantined_records: int = 0
    rows_written: int = 0
    duration_ms: float = 0.0
    chunks: list[ChunkReport] = field(default_factory=list)

    @property
    def status(self) -> str:
        return "succeeded" if self.failed_chunks == 0 else "failed"

    @property
    def complete(self) -> bool:
        finished = self.completed_chunks + self.skipped_chunks
        return (
            self.failed_chunks == 0
            and self.quarantined_chunks == 0
            and finished == self.total_chunks
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "complete": self.complete,
            "state_path": self.state_path,
            "resumed": self.resumed,
            "total_chunks": self.total_chunks,
            "completed_chunks": self.completed_chunks,
            "skipped_chunks": self.skipped_chunks,
            "failed_chunks": self.failed_chunks,
            "quarantined_chunks": self.quarantined_chunks,
            "quarantined_records": self.quarantined_records,
            "rows_written": self.rows_written,
            "duration_ms": self.duration_ms,
            "request": self.request.as_dict(),
            "chunks": [chunk.as_dict() for chunk in self.chunks],
        }

    def write_json(self, path: Path | str) -> Path:
        """Persist the report atomically and return the written path."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(target.suffix + ".tmp")
        temporary.write_text(
            json.dumps(self.as_dict(), indent=2, default=str) + "\n", encoding="utf-8"
        )
        os.replace(temporary, target)
        return target


class BackfillState:
    """Resumable JSON ledger of completed chunks for one request fingerprint."""

    def __init__(self, path: Path | str, request: BackfillRequest) -> None:
        self.path = Path(path)
        self.request = request
        self.completed: dict[str, dict[str, Any]] = {}

    @staticmethod
    def chunk_key(start: date, end: date) -> str:
        return f"{start.isoformat()}/{end.isoformat()}"

    def load(self) -> None:
        """Load prior progress; ignore missing, corrupt, or unrelated ledgers."""
        if not self.path.exists():
            return
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Ignoring unreadable backfill state %s: %s", self.path, exc)
            return
        if payload.get("fingerprint") != self.request.fingerprint():
            logger.info(
                "Backfill state %s belongs to a different request; starting fresh",
                self.path,
            )
            return
        self.completed = dict(payload.get("completed", {}))

    def is_complete(self, start: date, end: date) -> bool:
        return self.chunk_key(start, end) in self.completed

    def mark_complete(self, start: date, end: date, rows: int) -> None:
        self.completed[self.chunk_key(start, end)] = {
            "rows": rows,
            "completed_at": datetime.now(UTC).isoformat(),
        }

    def save(self) -> None:
        payload = {
            "fingerprint": self.request.fingerprint(),
            "request": self.request.as_dict(),
            "completed": self.completed,
            "updated_at": datetime.now(UTC).isoformat(),
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        temporary.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        os.replace(temporary, self.path)


class BackfillRunner:
    """Execute a :class:`BackfillRequest` chunk-by-chunk with checkpointing."""

    def __init__(
        self,
        request: BackfillRequest,
        *,
        bronze_root: Path | None = None,
        state_path: Path | None = None,
        resume: bool = True,
        strict: bool = False,
        fetch_fn: FetchFn = fetch_daily_ohlcv,
        run_id: str | None = None,
        checkpoint: CheckpointStore | None = None,
        dead_letter: DeadLetterQueue | None = None,
        retry_policy: RetryPolicy | None = None,
        fail_on_quarantine: bool = True,
        emit: Callable[..., None] | None = None,
    ) -> None:
        self.request = request
        self.bronze_root = Path(bronze_root) if bronze_root is not None else BRONZE_ROOT
        self.resume = resume
        self.strict = strict
        self.fetch_fn = fetch_fn
        self.run_id = run_id or f"backfill-{request.fingerprint()}"
        self.checkpoint = checkpoint
        self.dead_letter = dead_letter
        self.retry_policy = retry_policy or RetryPolicy()
        self.fail_on_quarantine = fail_on_quarantine
        self.emit = emit
        default_state = BACKFILL_STATE_ROOT / f"{request.fingerprint()}.json"
        self.state = BackfillState(state_path or default_state, request)
        if resume:
            self.state.load()

    def run(self) -> BackfillSummary:
        chunks = self.request.chunks()
        summary = BackfillSummary(
            request=self.request,
            state_path=str(self.state.path),
            resumed=self.resume,
            total_chunks=len(chunks),
        )
        logger.info(
            "Backfill start: %s..%s (%d chunk(s), <=%d day(s) each, %d symbol(s), "
            "resume=%s, state=%s)",
            self.request.start,
            self.request.end,
            len(chunks),
            self.request.chunk_days,
            len(self.request.symbols),
            self.resume,
            self.state.path,
        )
        started = time.perf_counter()

        for index, (chunk_start, chunk_end) in enumerate(chunks, 1):
            if self.resume and self.state.is_complete(chunk_start, chunk_end):
                summary.skipped_chunks += 1
                summary.chunks.append(
                    ChunkReport(
                        start=chunk_start.isoformat(), end=chunk_end.isoformat(), status="skipped"
                    )
                )
                logger.info(
                    "Backfill progress %d/%d %s..%s: skipped (already complete)",
                    index,
                    len(chunks),
                    chunk_start,
                    chunk_end,
                )
                continue

            report = self._run_chunk(chunk_start, chunk_end)
            summary.chunks.append(report)

            if report.status == "failed":
                summary.failed_chunks += 1
                logger.error(
                    "Backfill progress %d/%d %s..%s: FAILED (%d/%d symbols, %d rows) errors=%s",
                    index,
                    len(chunks),
                    chunk_start,
                    chunk_end,
                    report.succeeded_symbols,
                    len(self.request.symbols),
                    report.rows,
                    report.errors,
                )
                if self.strict:
                    logger.error("Strict backfill stopping at first failed chunk")
                    break
            elif report.status == "quarantined":
                summary.quarantined_chunks += 1
                summary.quarantined_records += len(report.quarantined_symbols)
                logger.error(
                    "Backfill progress %d/%d %s..%s: QUARANTINED %s (dead-letter=%s)",
                    index,
                    len(chunks),
                    chunk_start,
                    chunk_end,
                    report.quarantined_symbols,
                    self.dead_letter.path if self.dead_letter else None,
                )
                if self.strict or self.fail_on_quarantine:
                    break
            else:
                summary.completed_chunks += 1
                summary.rows_written += report.rows
                self.state.mark_complete(chunk_start, chunk_end, report.rows)
                self.state.save()
                logger.info(
                    "Backfill progress %d/%d %s..%s: complete (%d rows, %d/%d symbols)",
                    index,
                    len(chunks),
                    chunk_start,
                    chunk_end,
                    report.rows,
                    report.succeeded_symbols,
                    len(self.request.symbols),
                )

        summary.duration_ms = round((time.perf_counter() - started) * 1000, 2)
        self._log_summary(summary)
        return summary

    def _run_chunk(self, chunk_start: date, chunk_end: date) -> ChunkReport:
        report = ChunkReport(
            start=chunk_start.isoformat(),
            end=chunk_end.isoformat(),
            status="complete",
        )
        started = time.perf_counter()
        ingestion_ts = pd.Timestamp.now("UTC")

        for symbol in self.request.symbols:
            partition = f"{chunk_start.isoformat()}..{chunk_end.isoformat()}/symbol={symbol}"
            try:
                outcome = execute_partition(
                    partition,
                    lambda symbol=symbol: ingest_symbol(
                        symbol,
                        run_id=self.run_id,
                        ingestion_ts=ingestion_ts,
                        start=chunk_start,
                        end=chunk_end,
                        bronze_root=self.bronze_root,
                        fetch_fn=self.fetch_fn,
                        retry_policy=NO_RETRY,
                    ),
                    task="ingest",
                    run_id=self.run_id,
                    checkpoint=self.checkpoint,
                    dead_letter=self.dead_letter,
                    policy=self.retry_policy,
                    payload={
                        "symbol": symbol,
                        "start": chunk_start.isoformat(),
                        "end": chunk_end.isoformat(),
                        "mode": "backfill",
                        "request": self.request.fingerprint(),
                    },
                    emit=self.emit,
                    resume=self.resume,
                )
            except Exception as exc:  # keep other symbols/chunks moving unless strict
                report.failed_symbols.append(symbol)
                report.errors.append(f"{symbol}: {type(exc).__name__}: {exc}")
                logger.warning(
                    "Backfill %s..%s symbol %s failed: %s",
                    chunk_start,
                    chunk_end,
                    symbol,
                    exc,
                )
                continue

            if outcome.status == "quarantined":
                report.quarantined_symbols.append(symbol)
                report.errors.append(f"{symbol}: quarantined (see dead-letter ledger)")
                continue
            if outcome.status == "skipped":
                report.succeeded_symbols += 1
                continue
            report.rows += int(outcome.value or 0)
            report.succeeded_symbols += 1

        report.duration_ms = round((time.perf_counter() - started) * 1000, 2)
        if report.failed_symbols:
            report.status = "failed"
        elif report.quarantined_symbols:
            report.status = "quarantined"
        return report

    def _log_summary(self, summary: BackfillSummary) -> None:
        logger.info(
            "Backfill summary: status=%s complete=%s chunks=%d completed=%d skipped=%d "
            "failed=%d quarantined=%d rows_written=%d duration_ms=%s state=%s",
            summary.status,
            summary.complete,
            summary.total_chunks,
            summary.completed_chunks,
            summary.skipped_chunks,
            summary.failed_chunks,
            summary.quarantined_chunks,
            summary.rows_written,
            summary.duration_ms,
            summary.state_path,
        )


def resolve_symbols(symbols: str | Sequence[str] | None) -> tuple[str, ...]:
    """Normalize a CLI override or fall back to the active universe."""
    if isinstance(symbols, str):
        parsed = parse_symbols(symbols)
    elif symbols is None:
        parsed = None
    else:
        parsed = tuple(str(symbol).strip().upper() for symbol in symbols if str(symbol).strip())
        parsed = parsed or None
    if parsed:
        return parsed

    # The universe loader reads UNIVERSE_PATH at call time; honor it for CLI use.
    if os.getenv("UNIVERSE_PATH") is None:
        os.environ["UNIVERSE_PATH"] = str(UNIVERSE_PATH)
    universe = tuple(get_active_universe())
    if not universe:
        raise BackfillError(f"no symbols resolved from universe {UNIVERSE_PATH}")
    return universe


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.backfill",
        description="Chunked, resumable historical OHLCV backfill into bronze Parquet.",
    )
    parser.add_argument("--start", required=True, type=parse_date, help="inclusive start date")
    parser.add_argument("--end", required=True, type=parse_date, help="inclusive end date")
    parser.add_argument(
        "--symbols",
        default=None,
        help="comma-separated symbol override (default: active universe)",
    )
    parser.add_argument(
        "--chunk-days",
        type=int,
        default=1,
        help="calendar days per chunk (default: 1)",
    )
    parser.add_argument(
        "--state-file",
        default=None,
        help="resumable JSON ledger path (default: run/backfill/<fingerprint>.json)",
    )
    parser.add_argument(
        "--no-resume",
        dest="resume",
        action="store_false",
        default=True,
        help="re-fetch every chunk instead of skipping completed ones",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="stop at the first failed chunk instead of continuing",
    )
    parser.add_argument(
        "--bronze-root",
        default=None,
        help="override the bronze Parquet root",
    )
    parser.add_argument(
        "--summary-path",
        default=None,
        help="write the end-of-run summary report as JSON",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    try:
        request = BackfillRequest(
            start=args.start,
            end=args.end,
            symbols=resolve_symbols(args.symbols),
            chunk_days=args.chunk_days,
        )
    except (ValueError, BackfillError) as exc:
        logger.error("Invalid backfill request: %s", exc)
        return 2

    runner = BackfillRunner(
        request,
        bronze_root=Path(args.bronze_root) if args.bronze_root else None,
        state_path=Path(args.state_file) if args.state_file else None,
        resume=args.resume,
        strict=args.strict,
    )
    summary = runner.run()
    if args.summary_path:
        summary.write_json(args.summary_path)
    return 0 if summary.status == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
