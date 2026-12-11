# Market Data Pipeline

Batch market-data pipeline: Parquet ingestion -> dbt star schema on DuckDB -> CI.

## Architecture

```
make run ──▶ orchestration   (explicit task DAG, structured logs, fail-fast exit)
                  │
yfinance ─────────┤
                  ▼
bronze partitioned Parquet   (data/bronze/daily_ohlcv/dt=YYYY-MM-DD/symbol=TICKER/data.parquet)
   │
   ▼
dbt staging                  (stg_daily_ohlcv: typed, normalized, deduped view)
   │
   ├──▶ dim_date             (calendar date spine, 2020-01-01 to 2030-12-31)
   ├──▶ dim_symbol           (symbol reference metadata + surrogate symbol_key)
   │
   ▼
fct_daily_ohlcv              (star-schema fact at symbol_key + date_key grain)
   │
   ▼
orchestration summarize      (DuckDB row-count metrics)
   │
   ▼
data_quality dq_check        (nulls / uniqueness / referential / row-count / freshness → JSON + history)
```

## Stack

| Layer | Tools |
| --- | --- |
| Language & Packaging | Python 3.12, uv |
| Ingestion | yfinance, pandas, pyarrow, pandera, tenacity |
| Warehouse | DuckDB |
| Transforms | dbt-core, dbt-duckdb |
| Quality & CI | GitHub Actions, ruff, pytest |

## Repository Layout

```
ingestion/
  bronze/daily_ohlcv.py        Daily OHLCV fetch, Pandera validation, partitioned Parquet write
  bronze/schemas.py            Pandera schema for bronze daily OHLCV
  backfill.py                  Chunked, resumable historical backfill runner + CLI
  incremental.py               Watermark-driven DuckDB merge/append loader + state store
  common/                      Env config, logging, retry, notifications
  universe/                    Active symbol universe CSV and loader
transforms/
  market_data_dbt/             dbt project (models, seeds, macros, tests, DuckDB profiles)
orchestration/
  __main__.py                  CLI entrypoint (`python -m orchestration`)
  config.py                    Env-driven `Settings`, repo-root path resolution
  dag.py                       Task DAG, topological ordering, cycle/dep validation
  tasks.py                     validate / ingest / dbt seed·run·test / summarize / dq_check
  runner.py                    Sequential executor, structured logging, run ledger
  logging_utils.py             JSONL structured event logger
data_quality/
  checks.py                    Null, uniqueness, referential, row-count, freshness checks
  engine.py                    Check catalog, fail/warn gate, JSON/human/history writers
  config.py                    DQ thresholds and gate policy (`MDP_DQ_*`)
  models.py                    CheckResult / QualityReport typed result objects
  __main__.py                  CLI (`python -m data_quality`)
recovery/
  checkpoint.py                Atomic task/partition checkpoints + fingerprint resume
  retry.py                     Transient-failure classification + backoff policy
  deadletter.py                Durable JSONL dead-letter / quarantine queue
  executor.py                  Partition executor: checkpoint + retry + quarantine
  context.py                   Recovery handles passed into orchestrated tasks
tests/                         pytest suite (unit + tests/integration end-to-end)
tests/test_recovery.py         Retry/checkpoint/dead-letter unit coverage
tests/test_crash_resume.py     Crash-mid-task resume, no loss/duplication
tests/test_partition_recovery.py  Crash/quarantine resume at partition scope
docs/                          Scaffolded documentation directory
infra/                         Scaffolded infrastructure directory
.github/workflows/ci.yml       CI workflow: make check + integration job
Makefile                       Unified fmt-check, lint, test, dbt build, and pipeline targets
```

## Quickstart

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --all-extras
make check
```

## Orchestration

`make run` is the single entrypoint. It executes the full pipeline through an
explicit task DAG, emits one structured JSON log line per task lifecycle event,
and exits non-zero if any task fails.

```bash
make run          # live: yfinance -> bronze Parquet -> dbt -> tests -> metrics
make run-offline  # deterministic: committed seed -> dbt -> tests -> metrics
make backfill START=2024-01-01 END=2024-03-31   # historical range, resumable
make plan         # print the DAG without executing anything
```

### Task DAG

```
validate ──┬──▶ dbt_deps ──┐
           └──▶ ingest ─────┴──▶ dbt_seed ──▶ dbt_run ──▶ dbt_test ──▶ summarize ──▶ dq_check
```

| Task | Depends on | Behavior | Idempotency |
| --- | --- | --- | --- |
| `validate` | — | Checks dbt project, universe CSV, and source mode | Read-only |
| `dbt_deps` | `validate` | Installs dbt packages | Re-runnable |
| `ingest` | `validate` | Fetches/upserts bronze Parquet; skipped when `raw_source=seed` | Upsert per `(symbol, date)`, latest `ingestion_ts` wins |
| `dbt_seed` | `dbt_deps`, `ingest` | Loads all seeds, or only the `symbols` reference seed when `raw_source=parquet` | `dbt seed` truncates and reloads |
| `dbt_run` | `dbt_seed` | Builds staging views and applies the incremental / full-refresh mart path | Idempotent merge on model keys; `--full-refresh` rebuilds history |
| `dbt_test` | `dbt_run` | Runs all dbt data tests | Pure assertions |
| `summarize` | `dbt_test` | Reads DuckDB row counts, writes metrics | Read-only |
| `dq_check` | `summarize` | Runs post-pipeline data-quality checks, writes JSON/human/history artifacts, applies the fail/warn gate | Read-only checks; append-only history |

Skipped tasks count as satisfied for downstream dependencies, so the same
declared DAG serves both source modes.

### Configuration

All settings come from environment variables (no hardcoded paths or credentials).
CLI flags (`--raw-source`, `--symbols`, `--date`, `--skip-ingest`,
`--backfill-start`, `--backfill-end`, `--backfill-chunk-days`,
`--backfill-state-dir`, `--backfill-resume`, `--full-refresh`,
`--incremental-lookback-days`, `--dq-enabled`, `--dq-fail-on`,
`--dq-max-age-days`, `--dq-as-of`, `--dq-min-fact-rows`, `--dq-min-symbols`,
`--dq-history-path`, `--recovery-enabled`, `--resume`, `--checkpoint-path`,
`--dead-letter-path`, `--retry-max-attempts`, `--retry-initial-backoff`,
`--retry-max-backoff`, `--retry-multiplier`, `--fail-on-quarantine`,
`--recovery-status`, `--run-id`, `--log-format`) override the environment.

| Variable | Default | Purpose |
| --- | --- | --- |
| `MDP_RAW_SOURCE` | `parquet` | `parquet` = live ingest + read bronze; `seed` = offline synthetic seed |
| `MDP_SKIP_INGEST` | `0` | Reuse existing bronze Parquet instead of fetching upstream |
| `MDP_INGEST_STRICT` | `0` | Fail the ingest task if any symbol fails (0 symbols succeeding always fails) |
| `MDP_FULL_REFRESH` | `0` | Rebuild incremental models from complete history instead of the watermark window |
| `MDP_INCREMENTAL_LOOKBACK_DAYS` | `7` | Days of history re-read on incremental runs for late-arriving records |
| `MDP_SYMBOLS` | universe CSV | Comma-separated symbol override, e.g. `AAPL,MSFT` |
| `MDP_TARGET_DATE` | all returned | Keep only rows for a specific `YYYY-MM-DD` |
| `MDP_BACKFILL_START` | unset | Inclusive `YYYY-MM-DD` start of a historical backfill (set with `MDP_BACKFILL_END`) |
| `MDP_BACKFILL_END` | unset | Inclusive `YYYY-MM-DD` end of a historical backfill |
| `MDP_BACKFILL_CHUNK_DAYS` | `1` | Calendar days per backfill chunk |
| `MDP_BACKFILL_STATE_DIR` | `run/backfill` | Directory for resumable backfill ledgers keyed by request fingerprint |
| `MDP_BACKFILL_RESUME` | `1` | Skip chunks already marked complete in the ledger |
| `MDP_DQ_ENABLED` | `1` | Run post-pipeline data-quality checks |
| `MDP_DQ_FAIL_ON` | `critical` | Gate policy: `critical`, `warning`, or `never` |
| `MDP_DQ_MAX_AGE_DAYS` | `7` | Maximum allowed age of the newest fact `trade_date` before freshness warns |
| `MDP_DQ_AS_OF` | today | Reference date (`YYYY-MM-DD`) for freshness, useful for replays and tests |
| `MDP_DQ_MIN_FACT_ROWS` | `1` | Minimum `fct_daily_ohlcv` row count |
| `MDP_DQ_MIN_SYMBOLS` | `1` | Minimum `dim_symbol` row count |
| `MDP_DQ_HISTORY_PATH` | `run/data_quality/history.jsonl` | Append-only quality trend log |
| `MDP_RECOVERY_ENABLED` | `1` | Task/partition checkpoints, resume, retries, and quarantine |
| `MDP_RESUME` | `1` | Resume a run from its checkpoint instead of starting fresh |
| `MDP_CHECKPOINT_PATH` | `<run_dir>/checkpoint.json` | Atomic task/partition checkpoint ledger |
| `MDP_DEAD_LETTER_PATH` | `<run_dir>/dead_letter.jsonl` | Append-only poison-record quarantine ledger |
| `MDP_RETRY_MAX_ATTEMPTS` | `3` | Max attempts per task **and** per partition |
| `MDP_RETRY_INITIAL_BACKOFF` | `1.0` | First retry delay in seconds |
| `MDP_RETRY_MAX_BACKOFF` | `30.0` | Retry delay cap in seconds |
| `MDP_RETRY_MULTIPLIER` | `2.0` | Exponential backoff multiplier |
| `MDP_FAIL_ON_QUARANTINE` | `1` | Fail the run when records are quarantined (0 = continue) |
| `MDP_BRONZE_ROOT` | `data/bronze` | Bronze Parquet root (also honors `BRONZE_ROOT`) |
| `MDP_UNIVERSE_PATH` | `ingestion/universe/equities_universe.csv` | Universe CSV (also honors `UNIVERSE_PATH`) |
| `MDP_DBT_DIR` | `transforms/market_data_dbt` | dbt project directory |
| `MDP_DUCKDB_PATH` | `<dbt_dir>/dev.duckdb` | Warehouse read for summary metrics |
| `MDP_RUN_ROOT` | `run` | Run-ledger root |
| `MDP_RUN_ID` | UTC timestamp | Run identifier / ledger directory name |
| `MDP_DBT_CMD` | `uv run dbt` | dbt invocation |
| `MDP_LOG_FORMAT` | `json` | `json` (JSONL) or `text` |

Relative paths are resolved against the repository root, so `make run` works
from any directory.

### Structured Logs & Run Ledger

Every task emits `task_start` and `task_end` events with `status` and
`duration_ms`; the run is bracketed by `pipeline_start` / `pipeline_end`.
Artifacts are written per run:

```
run/<run_id>/
  pipeline.log                 JSONL stream of every event
  tasks/<task>.json            Per-task status, timing, detail, error
  summary.json                 Overall status, task records, row-count metrics
```

Exit codes: `0` success, `1` task failure (fail-fast), `2` configuration error,
`130` interrupt.

### Example Run

```bash
$ make run
{"ts":"2026-12-11T19:15:46Z","level":"INFO","event":"pipeline_start","run_id":"20261211T191546Z",...}
{"event":"task_start","task":"validate","depends_on":[]}
{"event":"task_end","task":"validate","status":"succeeded","duration_ms":0.06,...}
{"event":"task_end","task":"ingest","status":"succeeded","duration_ms":3077.02,"detail":"ingested 4/4 symbols ..."}
{"event":"task_end","task":"dbt_seed","status":"succeeded","detail":"dbt seed complete (symbols reference only)"}
{"event":"task_end","task":"dbt_run","status":"succeeded","duration_ms":8285.96,"detail":"dbt run complete"}
{"event":"task_end","task":"dbt_test","status":"succeeded","duration_ms":6035.64,"detail":"dbt test complete"}
{"event":"pipeline_metrics","row_counts":{"dim_date":4018,"dim_symbol":4,"fct_daily_ohlcv":20}}
{"event":"pipeline_end","status":"succeeded","duration_ms":21197.13,"run_dir":".../run/20261211T191546Z"}
$ echo $?
0
```

(Lines abridged for readability.) Re-running is safe: ingestion upserts by
`(symbol, Date)` keeping the latest `ingestion_ts`, and dbt rebuilds relations
deterministically — a second `make run` leaves `fct_daily_ohlcv` at the same 20
rows.

## Failure Recovery & Operations

The pipeline is designed for at-least-once execution with idempotent sinks: a
crash can force a task or partition to be replayed, but it can never lose data
or leave duplicate rows at the modeled grain.

### Recovery layers

| Layer | Ledger | Unit | Resume behavior |
| --- | --- | --- | --- |
| Orchestrator task checkpoint | `run/<run_id>/checkpoint.json` | task | Tasks with a matching config fingerprint and `succeeded`/`skipped` status are not re-run. |
| Ingestion partition checkpoint | same checkpoint (`tasks.ingest.partitions`) | symbol / backfill chunk+symbol | Succeeded partitions are skipped; a `running` partition from a crash is retried. |
| Backfill ledger | `run/backfill/<fingerprint>.json` | date chunk | Completed chunks are skipped before any symbol work starts. |
| Dead-letter queue | `run/<run_id>/dead_letter.jsonl` | poison record | Failed records are captured with task, partition, error, attempts, and payload. |

A task checkpoint stores a fingerprint of the resolved run configuration **and**
its upstream task results. If configuration changes, or the checkpoint is
corrupt/mismatched, the old file is archived (`<path>.<reason>.<ts>.bak`) and the
run starts clean rather than resuming against stale inputs. The checkpoint is
written with `fsync` + atomic `os.replace`, so a crash mid-write cannot corrupt
it.

### Retry and dead-letter semantics

- Only **transient** failures are retried: timeouts, connection resets/refusals,
  HTTP 429/5xx, rate limits, and database lock contention. Deterministic
  failures (bad config, validation errors, failing dbt tests) fail immediately.
- Each task and each ingestion partition gets up to `MDP_RETRY_MAX_ATTEMPTS`
  attempts with exponential backoff (`initial * multiplier^(n-1)`, capped at
  `max`).
- After retries are exhausted, a partition failure is written to the dead-letter
  ledger and the checkpoint marks it `quarantined`. No record is dropped without
  a durable entry. Remaining partitions are still processed; backfill `--strict`
  stops at the first failed chunk.
- `MDP_FAIL_ON_QUARANTINE=1` (default) fails the task after the dead-letter entry
  is written, so downstream marts never silently run on incomplete data. Set it
  to `0` to quarantine-and-continue, then replay deliberately.
- Task-level failures are recorded in `tasks/<task>.json` and emitted as a
  structured `task_failure` event with `task`, `error`, `attempts`,
  `retryable`, and `recovery_action`.

### Structured recovery events

Every recovery decision is logged to `pipeline.log` and stdout:

| Event | Meaning |
| --- | --- |
| `recovery_checkpoint_loaded` | A matching checkpoint was found and resume is active. |
| `recovery_checkpoint_discarded` | Checkpoint was corrupt/mismatched; `reason` says why. |
| `task_resume_skipped` | Task skipped because it already completed with the same fingerprint. |
| `task_retry` | Transient task failure; includes `attempt`, `max_attempts`, `backoff_s`. |
| `task_failure` | Task failed permanently; includes `error` and `recovery_action=abort`. |
| `partition_resume_skipped` | Partition skipped from the checkpoint. |
| `partition_retry` | Transient partition failure with attempt and backoff. |
| `partition_quarantined` | Record written to the dead-letter ledger; includes `record_id`. |

Example:

```json
{"event":"task_retry","task":"ingest","attempt":1,"max_attempts":3,"error":"ConnectionError: reset by peer","backoff_s":1.0,"recovery_action":"retry"}
{"event":"partition_quarantined","task":"ingest","partition":"dt=2024-01-02/symbol=BAD","attempts":3,"retryable":true,"dead_letter":"run/.../dead_letter.jsonl","record_id":"...","recovery_action":"quarantined"}
```

### Runbook: recover an interrupted run

1. Find the run id and status:

   ```bash
   jq -r '.status, .run_id' run/*/summary.json
   make recovery-status RUN_ID=<run_id>
   ```

2. Inspect the failed task and checkpoint. `tasks/<task>.json` has the captured
   error; `checkpoint.json` shows `running`/`failed`/`quarantined` partitions.

3. Fix the root cause (credentials, network, upstream outage, bad source file).

4. Resume the same run. Reusing the run id is required so the checkpoint is
   found; completed tasks/partitions are skipped and only unfinished work runs:

   ```bash
   make resume RUN_ID=<run_id>
   # equivalent:
   uv run python -m orchestration --resume --run-id <run_id>
   ```

5. If records were quarantined, inspect them before replay:

   ```bash
   jq . run/<run_id>/dead_letter.jsonl
   ```

   Each entry contains the `task`, `partition`, `error`, `retryable`, `attempts`,
   and a bounded `payload`. After fixing the data/code, replay by resuming with
   the same run id (quarantined partitions are retried) or start a fresh run
   with `--no-resume` / a new run id.

6. Verify no loss or duplication. The modeled grains are intentionally
   idempotent, so this should return zero duplicate keys:

   ```sql
   select count(*) from (
     select symbol_key, date_key, count(*) n
     from fct_daily_ohlcv group by 1, 2 having n > 1
   );
   ```

   Also compare `summary.json.recovery.dead_letter_count` to the rows you
   intentionally quarantined.

### Resetting recovery state

- Start over for the same run id:
  `uv run python -m orchestration --no-resume --run-id <run_id>`. The old
  checkpoint is archived automatically.
- Force a full data rebuild: `make run-full` (dbt full refresh) or a new run id.
- To quarantine-and-continue instead of failing:
  `MDP_FAIL_ON_QUARANTINE=0 make run`.

### Guarantees and limits

- **At-least-once execution, idempotent sinks.** Ingestion upserts by
  `(symbol, Date)`; dbt incrementals merge on model keys. A crash between a
  write and its checkpoint causes a replay, not a duplicate.
- **Single writer per run id.** The checkpoint is not a distributed lock; do not
  run two processes with the same `MDP_RUN_ID` concurrently. Use a new run id
  for each scheduled batch; reuse an id only to resume an interrupted attempt.
  If upstream data changed for an existing id, pass `--no-resume` or use a new
  id.
- **Fingerprint-scoped resume.** Changing source mode, symbols, date range,
  warehouse paths, or quality thresholds invalidates the checkpoint on purpose.
- **Config-only recoverability.** If `MDP_CHECKPOINT_PATH` or
  `MDP_DEAD_LETTER_PATH` point at ephemeral storage, resume guarantees are only
  as durable as that storage.

## Manual Ingestion

```bash
# Full active universe
uv run python -m ingestion.bronze.daily_ohlcv

# Target a specific date or override symbols
uv run python -m ingestion.bronze.daily_ohlcv --date 2026-08-15
uv run python -m ingestion.bronze.daily_ohlcv --symbols AAPL,MSFT
```

Bronze partitions are written to `data/bronze/daily_ohlcv/dt=<date>/symbol=<ticker>/data.parquet`.

## Manual dbt

```bash
# Default deterministic seed build from repo root
make dbt-build

# Or run directly inside transforms/market_data_dbt
cd transforms/market_data_dbt
uv run dbt deps
uv run dbt build --profiles-dir .
```

## dbt Models

The dbt project (`transforms/market_data_dbt`) builds a star schema on DuckDB (`staging` as views, `marts` as tables):

| Model | Materialization | Grain | Merge / append strategy | Description |
| --- | --- | --- | --- | --- |
| `stg_daily_ohlcv` | view | `(symbol, trade_date)` | None (dedup, latest `ingestion_ts` wins) | Typed, lowercased, and deduplicated raw OHLCV |
| `dim_date` | table | `date_key` | Full rebuild (deterministic calendar) | One row per calendar day (`2020-01-01` through `2030-12-31`) |
| `dim_symbol` | table | `symbol_key` | Full rebuild (small reference, stable keys) | One row per symbol with surrogate `symbol_key` and metadata from `symbols` seed |
| `fct_daily_ohlcv` | incremental | `(symbol_key, date_key)` | **Merge/upsert** on `(symbol_key, date_key)`, watermark `max(trade_date)`, lookback window | Daily OHLCV fact joined to dims with derived `dollar_volume` and `daily_return` |

### Incremental Processing

The fact table is incremental by default. Each run reads the persisted watermark,
re-reads a lookback window, deduplicates the incoming rows, and **merges** them
on the model's unique key. Re-running the same source batch is a no-op at the
grain: existing keys are updated in place and missing keys are inserted, so row
counts never grow from replays.

**Modes.** Incremental is the default. A full refresh rebuilds the model from
complete history and ignores the watermark:

```bash
make dbt-build-full                       # dbt build --full-refresh
make run-full                             # orchestrator with MDP_FULL_REFRESH=1
cd transforms/market_data_dbt && uv run dbt build --profiles-dir . --full-refresh
```

You can also pass `--full-refresh` to `python -m orchestration`.

**Watermark and state.** `fct_daily_ohlcv` stores its watermark as
`max(trade_date)` in the materialized target table. Because the target table is
durable, the watermark survives process restarts with no extra state file; the
next incremental run reads it and filters to
`trade_date >= watermark - incremental_lookback_days`. The generic Python loader
in `ingestion/incremental.py` additionally persists explicit per-model state in
the DuckDB `_incremental_watermarks` table (watermark, type, row count, strategy,
mode, timestamp) and supports both `merge` (upsert) and idempotent `append`
(insert-new-keys-only) strategies.

**Late-arriving and out-of-order records.** Staging deduplicates every
`(symbol, trade_date)` by the latest `ingestion_ts`, so out-of-order rows within
a batch cannot create duplicates. The configurable lookback
(`--vars '{incremental_lookback_days: N}'` or
`MDP_INCREMENTAL_LOOKBACK_DAYS`) re-reads the last N days so records that arrive
after the watermark has advanced are still merged. The watermark never moves
backwards; widen the lookback to cover your late-arrival SLA. Records older than
the lookback window are intentionally skipped by incremental runs (a full refresh
picks them up). Incremental runs merge/upsert but do not delete rows that were
removed upstream; use a full refresh when the source deletes history.

**Idempotency proof.** `tests/test_incremental.py` replays the same batch,
out-of-order batches, and late arrivals against a throwaway DuckDB database and
asserts stable row counts, correct upserts, and persistent watermarks. The
end-to-end integration test replays the pipeline and asserts
`fct_daily_ohlcv` stays at the same row count with no duplicate
`(symbol_key, date_key)` pairs.

### Historical Backfill

Backfill an arbitrary inclusive date range without duplicating ingestion logic.
The runner walks the range in fixed-size chunks (one calendar day by default) and
calls the **same** `ingest_symbol` function as the live/incremental path:
fetch -> Pandera validation -> `(symbol, Date)` partition upsert. The orchestrated
form then builds the **same** dbt models, using their full-refresh branch because
backfilled dates may be older than the incremental watermark.

```bash
# Full pipeline: backfill bronze Parquet, then rebuild the star schema.
make backfill START=2024-01-01 END=2024-03-31
make backfill START=2024-01-01 END=2024-03-31 CHUNK_DAYS=7 SYMBOLS=AAPL,MSFT

# Bronze only (no dbt), useful for a fast fetch/repair run.
uv run python -m ingestion.backfill --start 2024-01-01 --end 2024-03-31 \
  --chunk-days 7 --symbols AAPL,MSFT --summary-path run/backfill-summary.json
```

**Resumability.** After every successful chunk the runner checkpoints the
completed chunks to `run/backfill/<fingerprint>.json` (configurable). The
fingerprint covers start, end, chunk size, and symbols, so unrelated requests
never share a ledger. Re-run the identical command after an interruption or a
failed chunk and completed chunks are skipped, while failed/unfinished chunks are
retried. `--no-resume` (or `MDP_BACKFILL_RESUME=0`) forces a full re-fetch.

**Idempotency.** Every chunk writes through the existing latest-`ingestion_ts`
upsert, so replaying a chunk updates rows in place instead of appending. A
resumed replay is a strict no-op (bronze files are not rewritten); a forced replay
produces the same logical rows and the same `(symbol, Date)` grain.

**Progress and summary.** Each chunk logs `Backfill progress i/N start..end:
complete|skipped|FAILED` with row and symbol counts. At the end the runner logs a
summary line and returns a `BackfillSummary`; the orchestrated path also writes
`run/<run_id>/backfill_summary.json` with per-chunk statuses, rows written,
skipped/failed counts, duration, and the request fingerprint.

Failed chunks are retried on the next run. Set `--strict` (or
`MDP_INGEST_STRICT=1`) to stop at the first failed chunk instead of continuing.

`tests/test_backfill.py` covers full range runs, idempotent replay, partial
failure followed by resume (including strict mode), chunk sizing, ledger scoping,
and parity between the backfill and live ingestion write paths.

### Data Source Modes

The dbt macro defaults to `seed` so `make check` and CI stay deterministic and
offline; the orchestrator defaults to `parquet`.

- **`seed`**: Reads from the offline synthetic seed `raw_daily_ohlcv`; used by `make check` and `make run-offline`.
- **`parquet`**: Reads real ingested Parquet files from `data/bronze/daily_ohlcv/*/*/*.parquet` (overridable via `bronze_glob`); used by `make run`.

```bash
cd transforms/market_data_dbt
uv run dbt build --profiles-dir . --vars '{raw_source: parquet}'
```

## Data Quality

Post-pipeline checks run as the final orchestrated task (`dq_check`, after
`summarize`). The `data_quality` package evaluates declarative checks against
DuckDB, writes a structured JSON report plus a human-readable summary, appends a
compact record to a history log for trend analysis, and gates the run according
to the configured policy.

```bash
make dq                                        # run against transforms/market_data_dbt/dev.duckdb
uv run python -m data_quality --json           # machine-readable report
uv run python -m data_quality --list           # list the declared check catalog
uv run python -m data_quality --fail-on warning --report-dir run/dq-sample
```

### Check Catalog

Each check records `status` (`passed` / `failed` / `error`), `severity`, the
observed value, the expected threshold, and a human-readable detail. A missing
table or SQL error becomes an `error` result instead of aborting the report.

| Check | Type | Target | Severity | Threshold / expectation |
| --- | --- | --- | --- | --- |
| `fct_grain_unique` | uniqueness | `fct_daily_ohlcv(symbol_key, date_key)` | critical | 0 duplicate keys |
| `dim_date_key_unique` | uniqueness | `dim_date.date_key` | critical | 0 duplicate keys |
| `dim_symbol_key_unique` | uniqueness | `dim_symbol.symbol_key` | critical | 0 duplicate keys |
| `dim_symbol_symbol_unique` | uniqueness | `dim_symbol.symbol` | critical | 0 duplicate keys |
| `fct_required_fields_not_null` | nulls | `fct_daily_ohlcv(symbol_key, date_key, close, volume)` | critical | null fraction `<= 0` |
| `stg_required_fields_not_null` | nulls | `stg_daily_ohlcv(symbol, trade_date, close)` | critical | null fraction `<= 0` |
| `fct_dim_symbol_fk` | referential integrity | `fct_daily_ohlcv.symbol_key → dim_symbol.symbol_key` | critical | 0 orphan fact rows |
| `fct_dim_date_fk` | referential integrity | `fct_daily_ohlcv.date_key → dim_date.date_key` | critical | 0 orphan fact rows |
| `fct_min_rows` | row count | `fct_daily_ohlcv` | critical | `>= MDP_DQ_MIN_FACT_ROWS` (default 1) |
| `dim_symbol_min_rows` | row count | `dim_symbol` | warning | `>= MDP_DQ_MIN_SYMBOLS` (default 1) |
| `dim_date_min_rows` | row count | `dim_date` | warning | `>= 365` |
| `fct_freshness` | freshness | `fct_daily_ohlcv.trade_date` | warning | age `<= MDP_DQ_MAX_AGE_DAYS` (default 7) relative to `MDP_DQ_AS_OF`/today |

### Fail Policy

`MDP_DQ_FAIL_ON` (or `--dq-fail-on`) controls whether a failed check fails the
pipeline:

- `critical` (default) — fail the run on any failed/errored `critical` check;
  warnings are reported but do not fail.
- `warning` — fail on any `critical` or `warning` failure.
- `never` — report-only/audit mode; the pipeline never fails on quality results.

Set `MDP_DQ_ENABLED=0` (or `--no-dq`) to skip the task entirely. The task still
writes its artifacts before raising, so a failed gate leaves the JSON report and
history record on disk for inspection.

### Report and History Artifacts

Each orchestrated run writes:

```
run/<run_id>/data_quality/report.json     # structured report (JSON)
run/<run_id>/data_quality/summary.txt     # human-readable summary
run/data_quality/history.jsonl            # one compact record per run (trend data)
```

`history.jsonl` captures the run id, status, gate, pass/fail counts by severity,
and each check's status, so dashboards can trend quality over time. Committed
sample artifacts live at [`docs/data_quality_report.example.json`](docs/data_quality_report.example.json)
and [`docs/data_quality_summary.example.txt`](docs/data_quality_summary.example.txt).

## Quality & Testing

Run the full check suite with:

```bash
make check
```

`make check` executes:
1. `ruff format --check .` (formatting check)
2. `ruff check .` (linting)
3. `uv run pytest` (unit/smoke tests, including DAG ordering, config, and runner exit-code tests)
4. `make dbt-build` (`dbt deps` + `dbt build --profiles-dir .`, running seeds, models, and data tests)

`make dq` runs the standalone data-quality CLI against the local warehouse;
`tests/test_data_quality.py` covers passing and failing paths for every check
type, the configurable gate policy, and report/history persistence.

`tests/test_recovery.py`, `tests/test_crash_resume.py`, and
`tests/test_partition_recovery.py` cover retry classification/backoff, atomic
checkpoint round-trips and corruption recovery, dead-letter persistence, a
crash after a write but before its checkpoint, and clean resume with no data
loss or duplication at both task and partition scope.

### Integration tests

`make test-integration` runs the end-to-end suite in `tests/integration/`. It
exercises the real orchestrator, dbt CLI, embedded DuckDB, and seeded Parquet
fixtures with no mocks or network access. Each test gets isolated bronze,
warehouse, and run-ledger paths under pytest's `tmp_path`; the fixture reseeds
committed CSVs, clears the dbt compile cache, and lets `tmp_path`/`monkeypatch`
handle teardown. See [`tests/integration/README.md`](tests/integration/README.md)
for the setup/teardown details and the scenario/coverage matrix (happy path,
empty input, malformed input, and mid-pipeline failure). CI runs this in a
separate `integration` job.

Key dbt tests enforced on every build:
- `unique` and `not_null` on dimension keys (`dim_date.date_key`, `dim_symbol.symbol_key`, `dim_symbol.symbol`) and required staging/fact columns
- `relationships` from `fct_daily_ohlcv.symbol_key` -> `dim_symbol.symbol_key` and `fct_daily_ohlcv.date_key` -> `dim_date.date_key`
- Singular grain test `assert_fct_daily_ohlcv_grain_unique` verifying `(symbol_key, date_key)` uniqueness in `fct_daily_ohlcv`

## Status

- **Implemented**: Bronze Parquet ingestion (`ingestion/`), chunked/resumable historical backfill (`ingestion/backfill.py`), watermark-driven incremental dbt models with full-refresh support, a reusable DuckDB incremental loader (`ingestion/incremental.py`), DuckDB dbt star schema (`transforms/market_data_dbt/`), orchestrator with explicit DAG + structured logging and failure recovery (`orchestration/`, `recovery/`), post-pipeline data-quality checks with JSON/history reports (`data_quality/`), unit, crash-resume, dbt, and end-to-end integration tests (`tests/`, `tests/integration/`), and GitHub Actions CI (`.github/workflows/ci.yml`).
- **Scaffolded**: `infra/` and `docs/` (currently placeholder directories).
