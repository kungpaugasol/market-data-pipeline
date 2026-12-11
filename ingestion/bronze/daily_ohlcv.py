import argparse
import logging
import uuid
from dataclasses import dataclass, field

import pandas as pd
import yfinance as yf

from ingestion.bronze.schemas import daily_ohlcv_schema
from ingestion.common.config import BRONZE_ROOT, SLACK_WEBHOOK_URL
from ingestion.common.logging_config import configure_logging
from ingestion.common.notifications import notify_slack
from ingestion.common.retry import fetch_with_backoff
from ingestion.universe.loader import get_active_universe

logger = logging.getLogger(__name__)


class IngestionError(RuntimeError):
    """Raised when strict ingestion cannot satisfy the requested universe."""


@dataclass
class IngestionResult:
    """Summary of one ingestion run; safe to serialize for structured logs."""

    run_id: str
    requested: int
    succeeded: int
    failed: list[str] = field(default_factory=list)
    target_date: str | None = None

    def as_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "requested": self.requested,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "target_date": self.target_date,
        }


def fetch_daily_ohlcv(symbol: str, run_id: str, ingestion_ts: pd.Timestamp) -> pd.DataFrame:
    ticker = yf.Ticker(symbol)
    df = ticker.history(period="5d", auto_adjust=False)
    df = df.reset_index()
    df["symbol"] = symbol
    df["source"] = "yfinance"
    df["run_id"] = run_id
    df["ingestion_ts"] = ingestion_ts
    return df


def write_partitioned(df: pd.DataFrame, symbol: str, target_date: str | None = None):
    for run_date, group in df.groupby(df["Date"].dt.date):
        if target_date and str(run_date) != target_date:
            continue  # skip rows outside the requested date when --date is given

        partition_path = BRONZE_ROOT / "daily_ohlcv" / f"dt={run_date}" / f"symbol={symbol}"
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


def run_daily_ingestion(
    target_date: str | None = None,
    symbols: list[str] | None = None,
    strict: bool = False,
) -> IngestionResult:
    run_id = str(uuid.uuid4())
    ingestion_ts = pd.Timestamp.now("UTC")
    universe = symbols if symbols else get_active_universe()

    success_count = 0
    failed: list[str] = []

    for symbol in universe:
        try:
            df = fetch_with_backoff(fetch_daily_ohlcv, symbol, run_id, ingestion_ts)
            df = daily_ohlcv_schema.validate(df, lazy=True)
            write_partitioned(df, symbol, target_date=target_date)
            logger.info(f"Ingested {symbol}: {len(df)} rows [run_id={run_id}]")
            success_count += 1
        except Exception as e:
            logger.error(f"Failed to ingest {symbol}: {e} [run_id={run_id}]")
            failed.append(symbol)

    result = IngestionResult(
        run_id=run_id,
        requested=len(universe),
        succeeded=success_count,
        failed=failed,
        target_date=target_date,
    )
    summary = f"Daily ingestion complete: {success_count}/{len(universe)} symbols, run_id={run_id}"
    logger.info(summary)
    if SLACK_WEBHOOK_URL:
        notify_slack(summary, webhook_url=SLACK_WEBHOOK_URL)

    if universe and success_count == 0:
        raise IngestionError(
            f"ingestion produced no data for {len(universe)} symbols [run_id={run_id}]"
        )
    if strict and failed:
        raise IngestionError(f"strict ingestion failed for symbols {failed} [run_id={run_id}]")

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
