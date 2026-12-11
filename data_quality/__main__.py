"""CLI entrypoint: ``python -m data_quality``."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from data_quality.config import REPO_ROOT, DQConfigError, load_dq_config
from data_quality.engine import build_default_checks, run_quality_checks


def _default_warehouse() -> Path:
    raw = os.getenv("MDP_DUCKDB_PATH")
    if raw:
        path = Path(raw).expanduser()
        return path if path.is_absolute() else (REPO_ROOT / path).resolve()
    return REPO_ROOT / "transforms" / "market_data_dbt" / "dev.duckdb"


def _resolve(path: str | None) -> Path | None:
    if path is None:
        return None
    resolved = Path(path).expanduser()
    if not resolved.is_absolute():
        resolved = REPO_ROOT / resolved
    return resolved.resolve()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m data_quality",
        description="Run data-quality checks against the DuckDB star schema.",
    )
    parser.add_argument("--warehouse", default=None, help="DuckDB warehouse path")
    parser.add_argument("--run-id", default=None, help="run identifier for the report")
    parser.add_argument("--raw-source", default="manual", help="source mode label in the report")
    parser.add_argument(
        "--fail-on",
        choices=("critical", "warning", "never"),
        default=None,
        help="gate policy (default: critical)",
    )
    parser.add_argument("--max-age-days", type=int, default=None, help="freshness SLA in days")
    parser.add_argument("--as-of", default=None, help="freshness reference date (YYYY-MM-DD)")
    parser.add_argument("--min-fact-rows", type=int, default=None)
    parser.add_argument("--min-symbols", type=int, default=None)
    parser.add_argument("--report-dir", default=None, help="directory for report artifacts")
    parser.add_argument("--history-path", default=None, help="append-only history JSONL path")
    parser.add_argument("--json", action="store_true", help="print the structured report")
    parser.add_argument("--list", action="store_true", help="print the declared checks and exit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    try:
        config = load_dq_config(
            fail_on=args.fail_on,
            max_age_days=args.max_age_days,
            as_of=args.as_of,
            min_fact_rows=args.min_fact_rows,
            min_symbols=args.min_symbols,
            history_path=args.history_path,
        )
    except DQConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    if args.list:
        for check in build_default_checks(config):
            print(
                json.dumps(
                    {
                        "name": check.name,
                        "kind": check.kind,
                        "table": check.table,
                        "severity": check.severity.value,
                        "description": check.description,
                    }
                )
            )
        return 0

    warehouse = _resolve(args.warehouse) or _default_warehouse()
    if not warehouse.exists():
        print(f"warehouse not found: {warehouse}", file=sys.stderr)
        return 2

    run_id = args.run_id or os.getenv("MDP_RUN_ID") or "manual"
    report_dir = _resolve(args.report_dir) or REPO_ROOT / "run" / "data_quality" / run_id

    report = run_quality_checks(
        warehouse,
        config=config,
        run_id=run_id,
        raw_source=args.raw_source,
        report_dir=report_dir,
        history_path=config.history_path,
    )

    if args.json:
        print(json.dumps(report.as_dict(), indent=2, default=str))
    else:
        print(report.human_summary())
        print(f"\nArtifacts: {report_dir}")

    return 1 if report.gate == "fail" else 0


if __name__ == "__main__":
    raise SystemExit(main())
