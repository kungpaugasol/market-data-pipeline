import argparse
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import yfinance as yf

from ingestion.bronze.schemas import daily_ohlcv_schema
from ingestion.common.config import BRONZE_ROOT, SLACK_WEBHOOK_URL
from ingestion.common.logging_config import configure_logging
from ingestion.common.notifications import notify_slack
from ingestion.common.retry import fetch_with_backoff
from ingestion.universe.loader import get_active_universe
from recovery import NO_RETRY, RecoveryContext, RetryPolicy, execute_partition

logger = logging.getLogger(__name__)

FetchFn = Callable[..., pd.DataFrame]


class IngestionError(RuntimeError):
    """Raised when strict ingestion cannot satisfy the requested universe."""


@dataclass
class IngestionResult:
    """Summary of one ingestion run; safe to serialize for structured logs."""

    run_id: str
    requested: int
    succeeded: int
    failed: list[str] = field(default_factory=list)
    quarantined: list[str] = field(default_factory=list)
    rows_written: int = 0
    target_date: str | None = None

    def as_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "requested": self.requested,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "quarantined": self.quarantined,
            "rows_written": self.rows_written,
            "target_date": self.target_date,
        }


def fetch_daily_ohlcv(
    symbol: str,
    run_id: str,
    ingestion_ts: pd.Timestamp,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
) -> pd.DataFrame:
    """Fetch OHLCV history for one symbol.

    ``start``/``end`` are inclusive dates used by the historical backfill. When
    omitted, the live incremental path keeps its original trailing 5-day window.
    """
    ticker = yf.Ticker(symbol)
    if start is not None and end is not None:
        start_date = date.fromisoformat(start) if isinstance(start, str) else start
        end_date = date.fromisoformat(end) if isinstance(end, str) else end
        # yfinance's ``end`` is exclusive, so request one day past the range.
        df = ticker.history(
            start=start_date.isoformat(),
            end=(end_date + timedelta(days=1)).isoformat(),
            auto_adjust=False,
        )
    else:
        df = ticker.history(period="5d", auto_adjust=False)
    df = df.reset_index()
    df["symbol"] = symbol
    df["source"] = "yfinance"
    df["run_id"] = run_id
    df["ingestion_ts"] = ingestion_ts
    return df


def write_partitioned(
    df: pd.DataFrame,
    symbol: str,
    target_date: str | None = None,
    *,
    bronze_root: Path | None = None,
) -> int:
    """Upsert rows into per-day bronze partitions.

    Existing partitions are merged with the new batch by ``(symbol, Date)``,
    keeping the row with the latest ``ingestion_ts``. Returns the number of
    incoming rows that were written.
    """
    if df.empty:
        return 0

    root = Path(bronze_root) if bronze_root is not None else BRONZE_ROOT
    written = 0
    for run_date, group in df.groupby(df["Date"].dt.date):
        if target_date and str(run_date) != target_date:
            continue  # skip rows outside the requested date when --date is given

        partition_path = root / "daily_ohlcv" / f"dt={run_date}" / f"symbol={symbol}"
        partition_path.mkdir(parents=True, exist_ok=True)
        file_path = partition_path / "data.parquet"

        if file_path.exists():
            existing = pd.read_parquet(file_path)
            combined = pd.concat([existing, group])
            combined = combined.sort_values("ingestion_ts").drop_duplicates(
                subset=["symbol", "Date"], keep="last"
            )
        else:
            combined = group

        combined.to_parquet(file_path, index=False)
        written += len(group)

    return written


def ingest_symbol(
    symbol: str,
    *,
    run_id: str,
    ingestion_ts: pd.Timestamp,
    target_date: str | None = None,
    start: date | str | None = None,
    end: date | str | None = None,
    bronze_root: Path | None = None,
    fetch_fn: FetchFn = fetch_daily_ohlcv,
    retry_policy: RetryPolicy | None = None,
) -> int:
    """Fetch, validate, and upsert one symbol; return rows written.

    Shared by the live/incremental path (``run_daily_ingestion``) and the
    historical backfill runner so both use identical fetch, validation, and
    partition-upsert logic. Pass ``NO_RETRY`` when an outer executor already
    owns retries, so a failure is not retried twice.
    """
    df = fetch_with_backoff(
        fetch_fn,
        symbol,
        run_id,
        ingestion_ts,
        start=start,
        end=end,
        policy=retry_policy,
    )
    if df is None or df.empty:
        return 0
    df = daily_ohlcv_schema.validate(df, lazy=True)
    return write_partitioned(df, symbol, target_date=target_date, bronze_root=bronze_root)


def run_daily_ingestion(
    target_date: str | None = None,
    symbols: list[str] | None = None,
    strict: bool = False,
    *,
    fetch_fn: FetchFn = fetch_daily_ohlcv,
    bronze_root: Path | None = None,
    run_id: str | None = None,
    ingestion_ts: pd.Timestamp | None = None,
    recovery: RecoveryContext | None = None,
    emit: Callable[..., None] | None = None,
) -> IngestionResult:
    run_id = run_id or str(uuid.uuid4())
    ingestion_ts = ingestion_ts if ingestion_ts is not None else pd.Timestamp.now("UTC")
    universe = symbols if symbols else get_active_universe()

    success_count = 0
    rows_written = 0
    failed: list[str] = []
    quarantined: list[str] = []

    checkpoint = recovery.checkpoint if recovery else None
    dead_letter = recovery.dead_letter if recovery else None
    policy = recovery.retry_policy if recovery else None
    resume = recovery.resume if recovery else True

    for symbol in universe:
        partition = f"dt={target_date}/symbol={symbol}" if target_date else f"symbol={symbol}"
        try:
            outcome = execute_partition(
                partition,
                lambda symbol=symbol: ingest_symbol(
                    symbol,
                    run_id=run_id,
                    ingestion_ts=ingestion_ts,
                    target_date=target_date,
                    bronze_root=bronze_root,
                    fetch_fn=fetch_fn,
                    retry_policy=NO_RETRY if recovery else None,
                ),
                task="ingest",
                run_id=run_id,
                checkpoint=checkpoint,
                dead_letter=dead_letter,
                policy=policy if recovery else NO_RETRY,
                payload={
                    "symbol": symbol,
                    "target_date": target_date,
                    "mode": "live",
                },
                emit=emit,
                resume=resume,
            )
        except Exception as exc:  # no dead-letter store: surface as a failed symbol
            logger.error("Failed to ingest %s: %s [run_id=%s]", symbol, exc, run_id)
            failed.append(symbol)
            continue

        if outcome.status == "quarantined":
            quarantined.append(symbol)
            continue
        if outcome.status == "skipped":
            success_count += 1
            continue
        rows = int(outcome.value or 0)
        rows_written += rows
        logger.info("Ingested %s: %s rows [run_id=%s]", symbol, rows, run_id)
        success_count += 1

    result = IngestionResult(
        run_id=run_id,
        requested=len(universe),
        succeeded=success_count,
        failed=failed,
        quarantined=quarantined,
        rows_written=rows_written,
        target_date=target_date,
    )
    summary = (
        f"Daily ingestion complete: {success_count}/{len(universe)} symbols, "
        f"rows={rows_written}, failed={len(failed)}, quarantined={len(quarantined)}, "
        f"run_id={run_id}"
    )
    logger.info(summary)
    if SLACK_WEBHOOK_URL:
        notify_slack(summary, webhook_url=SLACK_WEBHOOK_URL)

    if strict and (failed or quarantined):
        raise IngestionError(
            f"strict ingestion failed for symbols {failed + quarantined} [run_id={run_id}]"
        )
    if recovery is not None and recovery.fail_on_quarantine and quarantined:
        raise IngestionError(
            f"quarantined {len(quarantined)} symbol(s) {quarantined}; "
            f"see dead-letter ledger [run_id={run_id}]"
        )
    if universe and success_count == 0:
        raise IngestionError(
            f"ingestion produced no data for {len(universe)} symbols [run_id={run_id}]"
        )

    return result


def parse_args():
    parser = argparse.ArgumentParser(description="Bronze daily OHLCV ingestion")
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target date, e.g. 2026-08-15 (re-run a historical day)",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated symbols to override the universe, e.g. AAPL,MSFT",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero if any symbol fails to ingest",
    )
    return parser.parse_args()


if __name__ == "__main__":
    configure_logging()
    args = parse_args()
    symbol_list = args.symbols.split(",") if args.symbols else None
    try:
        run_daily_ingestion(
            target_date=args.date,
            symbols=symbol_list,
            strict=args.strict,
        )
    except IngestionError as exc:
        logger.error(f"Ingestion failed: {exc}")
        raise SystemExit(1) from exc
