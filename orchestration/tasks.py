"""Task implementations and the explicit pipeline DAG."""

from __future__ import annotations

import json
import os
import subprocess
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from orchestration.dag import Task, TaskContext, TaskResult

if TYPE_CHECKING:
    from orchestration.config import Settings

METRIC_TABLES = ("dim_date", "dim_symbol", "fct_daily_ohlcv")


class TaskError(RuntimeError):
    """Task failure carrying captured subprocess output for structured logs."""

    def __init__(self, message: str, *, stdout: str = "", stderr: str = "") -> None:
        super().__init__(message)
        self.stdout = stdout
        self.stderr = stderr


def _settings(ctx: TaskContext) -> Settings:
    return ctx.settings


def _exec(ctx: TaskContext, command: list[str], *, cwd: Path | None = None) -> str:
    workdir = cwd or _settings(ctx).repo_root
    ctx.logger.emit("task_command", command=command, cwd=str(workdir))
    completed = subprocess.run(command, cwd=workdir, capture_output=True, text=True)
    if completed.returncode != 0:
        raise TaskError(
            f"command failed with exit code {completed.returncode}: {' '.join(command)}",
            stdout=completed.stdout[-4000:],
            stderr=completed.stderr[-4000:],
        )
    return completed.stdout


def _dbt_command(
    ctx: TaskContext,
    *args: str,
    with_vars: bool = True,
    full_refresh: bool = False,
) -> list[str]:
    settings = _settings(ctx)
    command = [*settings.dbt_command, *args]
    if full_refresh:
        command.append("--full-refresh")
    command.extend(["--profiles-dir", "."])
    if with_vars:
        command.extend(["--vars", json.dumps(settings.dbt_vars())])
    return command


def task_validate(ctx: TaskContext) -> TaskResult:
    """Fail fast on missing project layout or unusable source configuration."""
    settings = _settings(ctx)
    project_file = settings.dbt_dir / "dbt_project.yml"
    if not project_file.exists():
        raise TaskError(f"dbt project not found: {project_file}")
    if not settings.use_seed and not settings.symbols and not settings.universe_path.exists():
        raise TaskError(
            f"universe CSV not found and no MDP_SYMBOLS override: {settings.universe_path}"
        )
    if settings.use_seed and settings.ingest_enabled:
        raise TaskError("raw_source=seed cannot run ingestion; use parquet or set skip_ingest")
    if settings.backfill_enabled and not settings.ingest_enabled:
        raise TaskError(
            "backfill requires live ingestion "
            f"(raw_source={settings.raw_source}, skip_ingest={settings.skip_ingest})"
        )
    if settings.backfill_enabled:
        return TaskResult.succeeded(
            f"raw_source={settings.raw_source} backfill={settings.backfill_start}"
            f"..{settings.backfill_end} chunk_days={settings.backfill_chunk_days} "
            f"resume={settings.backfill_resume}"
        )
    return TaskResult.succeeded(
        f"raw_source={settings.raw_source} ingest_enabled={settings.ingest_enabled} "
        f"skip_ingest={settings.skip_ingest}"
    )


def task_dbt_deps(ctx: TaskContext) -> TaskResult:
    """Install dbt package dependencies (no-op when none are declared)."""
    _exec(ctx, _dbt_command(ctx, "deps", with_vars=False), cwd=_settings(ctx).dbt_dir)
    return TaskResult.succeeded("dbt deps complete")


def task_ingest(ctx: TaskContext) -> TaskResult:
    """Fetch bronze OHLCV parquet; idempotent via per-(symbol, date) upsert."""
    settings = _settings(ctx)
    if not settings.ingest_enabled:
        return TaskResult.skipped(
            "ingestion disabled "
            f"(raw_source={settings.raw_source}, skip_ingest={settings.skip_ingest})"
        )

    os.environ["BRONZE_ROOT"] = str(settings.bronze_root)
    os.environ["UNIVERSE_PATH"] = str(settings.universe_path)

    recovery = ctx.recovery
    fail_on_quarantine = recovery.fail_on_quarantine if recovery else False

    if settings.backfill_enabled:
        from ingestion.backfill import BackfillRequest, BackfillRunner, resolve_symbols

        request = BackfillRequest(
            start=date.fromisoformat(str(settings.backfill_start)),
            end=date.fromisoformat(str(settings.backfill_end)),
            symbols=tuple(settings.symbols) if settings.symbols else resolve_symbols(None),
            chunk_days=settings.backfill_chunk_days,
        )
        state_path = settings.backfill_state_dir / f"{request.fingerprint()}.json"
        runner = BackfillRunner(
            request,
            bronze_root=settings.bronze_root,
            state_path=state_path,
            resume=settings.backfill_resume,
            strict=settings.ingest_strict,
            checkpoint=recovery.checkpoint if recovery else None,
            dead_letter=recovery.dead_letter if recovery else None,
            retry_policy=recovery.retry_policy if recovery else None,
            fail_on_quarantine=fail_on_quarantine,
            emit=ctx.logger.emit,
        )
        summary = runner.run()
        report_path = summary.write_json(ctx.run_dir / "backfill_summary.json")
        if summary.status != "succeeded":
            raise TaskError(
                f"backfill failed for {summary.failed_chunks} chunk(s); report={report_path}"
            )
        if summary.quarantined_chunks and fail_on_quarantine:
            raise TaskError(
                f"backfill quarantined {summary.quarantined_records} record(s) "
                f"across {summary.quarantined_chunks} chunk(s); report={report_path}"
            )
        return TaskResult.succeeded(
            f"backfill {request.start}..{request.end}: "
            f"{summary.completed_chunks} completed, {summary.skipped_chunks} skipped, "
            f"{summary.quarantined_chunks} quarantined, "
            f"{summary.rows_written} rows; report={report_path}"
        )

    from ingestion.bronze.daily_ohlcv import IngestionError, run_daily_ingestion

    try:
        result = run_daily_ingestion(
            target_date=settings.target_date,
            symbols=list(settings.symbols) if settings.symbols else None,
            strict=settings.ingest_strict,
            recovery=recovery,
            emit=ctx.logger.emit,
        )
    except IngestionError as exc:
        raise TaskError(str(exc)) from exc
    return TaskResult.succeeded(
        f"ingested {result.succeeded}/{result.requested} symbols "
        f"run_id={result.run_id} failed={result.failed} "
        f"quarantined={result.quarantined}"
    )


def task_dbt_seed(ctx: TaskContext) -> TaskResult:
    """Load seeds needed by the configured source mode.

    Parquet mode still needs the ``symbols`` reference seed for ``dim_symbol``;
    only the synthetic ``raw_daily_ohlcv`` seed is skipped.
    """
    settings = _settings(ctx)
    if not settings.use_seed:
        _exec(ctx, _dbt_command(ctx, "seed", "--select", "symbols"), cwd=settings.dbt_dir)
        return TaskResult.succeeded("dbt seed complete (symbols reference only)")
    _exec(ctx, _dbt_command(ctx, "seed"), cwd=settings.dbt_dir)
    return TaskResult.succeeded("dbt seed complete")


def task_dbt_run(ctx: TaskContext) -> TaskResult:
    """Build staging views and apply the incremental / full-refresh mart path.

    A historical backfill can add dates older than the incremental watermark, so
    it deliberately reuses the same models through dbt's full-refresh branch.
    """
    settings = _settings(ctx)
    full_refresh = settings.full_refresh or settings.backfill_enabled
    _exec(
        ctx,
        _dbt_command(ctx, "run", full_refresh=full_refresh),
        cwd=settings.dbt_dir,
    )
    if settings.backfill_enabled:
        mode = "full-refresh (backfill)"
    else:
        mode = "full-refresh" if settings.full_refresh else "incremental"
    return TaskResult.succeeded(
        f"dbt run complete ({mode}, lookback_days={settings.incremental_lookback_days})"
    )


def task_dbt_test(ctx: TaskContext) -> TaskResult:
    """Run all dbt data tests; any failed test makes the task exit non-zero."""
    _exec(ctx, _dbt_command(ctx, "test"), cwd=_settings(ctx).dbt_dir)
    return TaskResult.succeeded("dbt test complete")


def task_summarize(ctx: TaskContext) -> TaskResult:
    """Read warehouse row counts and emit pipeline metrics."""
    settings = _settings(ctx)
    if not settings.duckdb_path.exists():
        raise TaskError(f"warehouse not found at {settings.duckdb_path}")

    import duckdb

    counts: dict[str, int] = {}
    connection = duckdb.connect(str(settings.duckdb_path), read_only=True)
    try:
        for table in METRIC_TABLES:
            try:
                row = connection.execute(f"select count(*) from {table}").fetchone()
                counts[table] = int(row[0]) if row else 0
            except duckdb.Error:
                counts[table] = -1
    finally:
        connection.close()

    if counts.get("fct_daily_ohlcv", 0) <= 0:
        raise TaskError(f"fact table is empty or missing: row_counts={counts}")

    ctx.logger.emit("pipeline_metrics", row_counts=counts)
    return TaskResult.succeeded(json.dumps(counts))


def task_dq_check(ctx: TaskContext) -> TaskResult:
    """Run post-pipeline data-quality checks and persist the quality report.

    The report always lands in the run ledger and appends to the shared history
    log. A gate failure raises ``TaskError`` so the pipeline exits non-zero while
    still leaving the artifacts on disk for inspection.
    """
    settings = _settings(ctx)
    if not settings.dq_enabled:
        return TaskResult.skipped("data quality checks disabled (MDP_DQ_ENABLED=0)")

    from data_quality.config import DQConfig
    from data_quality.engine import run_quality_checks

    config = DQConfig(
        fail_on=settings.dq_fail_on,
        max_age_days=settings.dq_max_age_days,
        as_of=date.fromisoformat(settings.dq_as_of) if settings.dq_as_of else None,
        min_fact_rows=settings.dq_min_fact_rows,
        min_symbols=settings.dq_min_symbols,
        history_path=settings.dq_history_path,
    )
    report_dir = ctx.run_dir / "data_quality"
    report = run_quality_checks(
        settings.duckdb_path,
        config=config,
        run_id=settings.run_id,
        raw_source=settings.raw_source,
        report_dir=report_dir,
        history_path=settings.dq_history_path,
    )
    summary = report.summary()
    ctx.logger.emit(
        "data_quality_report",
        status=report.status,
        gate=report.gate,
        fail_on=report.fail_on,
        summary=summary,
        report_path=str(report_dir / "report.json"),
        history_path=str(settings.dq_history_path),
    )
    detail = json.dumps(
        {
            "status": report.status,
            "gate": report.gate,
            "summary": summary,
            "report": str(report_dir / "report.json"),
        }
    )
    if report.gate == "fail":
        raise TaskError(
            "data quality gate failed: "
            f"{summary['critical_failures']} critical, "
            f"{summary['warning_failures']} warning failure(s); "
            f"report={report_dir / 'report.json'}"
        )
    return TaskResult.succeeded(detail)


TASKS: tuple[Task, ...] = (
    Task(
        "validate",
        task_validate,
        depends_on=(),
        description="Validate project layout and source configuration",
    ),
    Task(
        "dbt_deps",
        task_dbt_deps,
        depends_on=("validate",),
        description="Install dbt package dependencies",
    ),
    Task(
        "ingest",
        task_ingest,
        depends_on=("validate",),
        description="Fetch and upsert bronze daily OHLCV Parquet",
    ),
    Task(
        "dbt_seed",
        task_dbt_seed,
        depends_on=("dbt_deps", "ingest"),
        description="Load deterministic seed (seed mode only)",
    ),
    Task(
        "dbt_run",
        task_dbt_run,
        depends_on=("dbt_seed",),
        description="Build staging views and star-schema mart tables",
    ),
    Task(
        "dbt_test",
        task_dbt_test,
        depends_on=("dbt_run",),
        description="Run dbt data tests",
    ),
    Task(
        "summarize",
        task_summarize,
        depends_on=("dbt_test",),
        description="Emit warehouse row-count metrics",
    ),
    Task(
        "dq_check",
        task_dq_check,
        depends_on=("summarize",),
        description="Run post-pipeline data-quality checks and persist reports",
    ),
)
