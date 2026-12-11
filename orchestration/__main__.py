"""CLI entrypoint: ``python -m orchestration``."""

from __future__ import annotations

import argparse
import json
import sys

from orchestration.config import ConfigError, load_settings
from orchestration.dag import describe
from orchestration.runner import run_pipeline
from orchestration.tasks import TASKS


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m orchestration",
        description="Run the market-data pipeline end-to-end (ingest -> dbt -> tests).",
    )
    parser.add_argument("--list", action="store_true", help="print the task DAG and exit")
    parser.add_argument("--raw-source", choices=("seed", "parquet"), default=None)
    parser.add_argument("--symbols", default=None, help="comma-separated symbol override")
    parser.add_argument("--date", dest="target_date", default=None, help="ingestion target date")
    parser.add_argument(
        "--skip-ingest",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="reuse existing bronze Parquet instead of fetching upstream",
    )
    parser.add_argument(
        "--full-refresh",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="rebuild incremental models from scratch instead of applying the watermark window",
    )
    parser.add_argument(
        "--incremental-lookback-days",
        type=int,
        default=None,
        help="days of history to re-read for late-arriving records (default: 7)",
    )
    parser.add_argument(
        "--backfill-start",
        default=None,
        help="inclusive YYYY-MM-DD start date for a historical backfill",
    )
    parser.add_argument(
        "--backfill-end",
        default=None,
        help="inclusive YYYY-MM-DD end date for a historical backfill",
    )
    parser.add_argument(
        "--backfill-chunk-days",
        type=int,
        default=None,
        help="calendar days per backfill chunk (default: 1)",
    )
    parser.add_argument(
        "--backfill-state-dir",
        default=None,
        help="directory for resumable backfill ledgers (default: run/backfill)",
    )
    parser.add_argument(
        "--backfill-resume",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="skip already-completed backfill chunks (default: true)",
    )
    parser.add_argument(
        "--dq-enabled",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="run post-pipeline data-quality checks (default: true)",
    )
    parser.add_argument(
        "--dq-fail-on",
        choices=("critical", "warning", "never"),
        default=None,
        help="data-quality gate policy (default: critical)",
    )
    parser.add_argument(
        "--dq-max-age-days",
        type=int,
        default=None,
        help="freshness SLA in days (default: 7)",
    )
    parser.add_argument(
        "--dq-as-of",
        default=None,
        help="freshness reference date YYYY-MM-DD (default: today)",
    )
    parser.add_argument(
        "--dq-min-fact-rows",
        type=int,
        default=None,
        help="minimum fact row count (default: 1)",
    )
    parser.add_argument(
        "--dq-min-symbols",
        type=int,
        default=None,
        help="minimum symbol-dimension row count (default: 1)",
    )
    parser.add_argument(
        "--dq-history-path",
        default=None,
        help="append-only data-quality history JSONL path",
    )
    parser.add_argument(
        "--recovery-enabled",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="enable checkpoint/resume, retries, and dead-letter quarantine (default: true)",
    )
    parser.add_argument(
        "--resume",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="resume from the run checkpoint instead of starting fresh (default: true)",
    )
    parser.add_argument(
        "--checkpoint-path",
        default=None,
        help="task/partition checkpoint JSON path (default: <run_dir>/checkpoint.json)",
    )
    parser.add_argument(
        "--dead-letter-path",
        default=None,
        help="dead-letter JSONL path (default: <run_dir>/dead_letter.jsonl)",
    )
    parser.add_argument(
        "--retry-max-attempts",
        type=int,
        default=None,
        help="max attempts per task/partition (default: 3)",
    )
    parser.add_argument(
        "--retry-initial-backoff",
        type=float,
        default=None,
        help="initial retry backoff in seconds (default: 1.0)",
    )
    parser.add_argument(
        "--retry-max-backoff",
        type=float,
        default=None,
        help="maximum retry backoff in seconds (default: 30.0)",
    )
    parser.add_argument(
        "--retry-multiplier",
        type=float,
        default=None,
        help="retry backoff multiplier (default: 2.0)",
    )
    parser.add_argument(
        "--fail-on-quarantine",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="fail the run when poison records are quarantined (default: true)",
    )
    parser.add_argument(
        "--recovery-status",
        action="store_true",
        help="print the resolved run checkpoint status and exit",
    )
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--log-format", choices=("json", "text"), default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.list:
        for record in describe(TASKS):
            print(json.dumps(record))
        return 0

    try:
        settings = load_settings(
            raw_source=args.raw_source,
            symbols=args.symbols,
            target_date=args.target_date,
            skip_ingest=args.skip_ingest,
            full_refresh=args.full_refresh,
            incremental_lookback_days=args.incremental_lookback_days,
            backfill_start=args.backfill_start,
            backfill_end=args.backfill_end,
            backfill_chunk_days=args.backfill_chunk_days,
            backfill_state_dir=args.backfill_state_dir,
            backfill_resume=args.backfill_resume,
            dq_enabled=args.dq_enabled,
            dq_fail_on=args.dq_fail_on,
            dq_max_age_days=args.dq_max_age_days,
            dq_as_of=args.dq_as_of,
            dq_min_fact_rows=args.dq_min_fact_rows,
            dq_min_symbols=args.dq_min_symbols,
            dq_history_path=args.dq_history_path,
            recovery_enabled=args.recovery_enabled,
            resume=args.resume,
            checkpoint_path=args.checkpoint_path,
            dead_letter_path=args.dead_letter_path,
            retry_max_attempts=args.retry_max_attempts,
            retry_initial_backoff=args.retry_initial_backoff,
            retry_max_backoff=args.retry_max_backoff,
            retry_multiplier=args.retry_multiplier,
            fail_on_quarantine=args.fail_on_quarantine,
            run_id=args.run_id,
            log_format=args.log_format,
        )
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    if args.recovery_status:
        from recovery import checkpoint_summary

        print(json.dumps(checkpoint_summary(settings.checkpoint_path), indent=2))
        return 0

    return run_pipeline(settings)


if __name__ == "__main__":
    raise SystemExit(main())
