# Integration tests

These tests cover the pipeline end-to-end against **real dependencies**: the real
orchestrator, the real `dbt` CLI, an embedded DuckDB warehouse, and Parquet files
written to a production-style Hive layout. There are no mocks on the end-to-end
path, and the suite needs no network access.

## How it runs

```bash
uv sync --all-extras
make test-integration
```

`make check` intentionally excludes this suite (`pytest -m "not integration"`), so
the fast unit/dbt gate stays quick. CI runs both jobs independently.

## Setup / teardown

The `harness` fixture in `conftest.py` performs the setup for each test:

1. Deletes `transforms/market_data_dbt/target/` so dbt recompiles model SQL
   against this test's isolated paths (no stale partial-parse state).
2. Creates a per-test `tmp_path` workspace with three isolated locations:
   - `bronze/` — seeded Parquet, `daily_ohlcv/dt=.../symbol=.../data.parquet`
   - `warehouse.duckdb` — isolated test DB (no schema sharing between tests)
   - `run/` — isolated run ledger (`pipeline.log`, `tasks/*.json`, `summary.json`)
3. Exports `MDP_BRONZE_ROOT`, `MDP_DUCKDB_PATH`, `MDP_RUN_ROOT`, `MDP_RUN_ID`,
   `MDP_RAW_SOURCE=parquet`, and `MDP_SKIP_INGEST=1`. `profiles.yml` reads
   `MDP_DUCKDB_PATH`, so dbt and the summarizer share the same test warehouse.
4. Loads a committed CSV fixture and writes it as partitioned Parquet.

Teardown is handled by pytest: `tmp_path` is removed and `monkeypatch` restores
the previous environment, so tests leave no DuckDB, Parquet, or ledger artifacts
in the repository.

## Scenario coverage

| Scenario | Fixture | Expected exit | Final artifacts asserted | Intermediate state asserted |
| --- | --- | --- | --- | --- |
| Happy path | `fixtures/bronze_happy.csv` (2 symbols, 3 days, one duplicate) | `0` | `summary.json` succeeded; row counts `dim_date=4018`, `dim_symbol=4`, `fct_daily_ohlcv=6`; every `tasks/*.json` written; JSONL `pipeline_start`/`pipeline_metrics`/`pipeline_end` | 6 bronze partitions; staging dedup keeps latest `ingestion_ts` (close `190.0`); `dollar_volume` derived in fact table |
| Empty input | zero-row Parquet with full schema | `1` | `summary.json` failed; no `row_counts`; summarize error mentions empty fact table | `dbt_run` and `dbt_test` succeed, `summarize` fails; `fct_daily_ohlcv` exists with 0 rows |
| Malformed input | `fixtures/bronze_missing_close.csv` (missing `Close`) | `1` | `summary.json` failed at `dbt_run`; no `dbt_test`/`summarize` records or task files | real dbt binder error captured in the `task_end` JSONL event |
| Mid-pipeline failure | `fixtures/bronze_null_close.csv` (null `Close`) | `1` | `summary.json` failed at `dbt_test`; `summarize` never runs | `dbt_run` built 2 fact rows; the test gate rejects 1 null close before metrics |
| Incremental re-run | `fixtures/bronze_happy.csv` then `fixtures/bronze_late_arrival.csv` | `0` | fact row count `6 -> 7`, no duplicate `(symbol_key, date_key)` pairs, watermark still `2024-01-04` | late earlier day inserted, corrected existing day upserted, `daily_return` recomputed; a third run leaves the grain at 7 |

## Coverage note

Coverage is **scenario-based** rather than line-based, because the value of these
tests is the integration contract rather than branch coverage:

- **Covered**: the `parquet` source mode from Parquet contract to dbt models to
  DuckDB marts, the orchestrator DAG/fail-fast behavior, per-task run-ledger
  artifacts, structured event logs, staging deduplication, incremental
  re-run/upsert idempotency with late-arriving records, and the fact-table health
  gate in `summarize`. The loader-level watermark, dedup, and full-refresh
  semantics are additionally covered by `tests/test_incremental.py`.
- **Not covered here**: live `yfinance` network ingestion. It is non-deterministic
  and is deliberately left to the manual `make run` path. The fixture Parquet
  files mirror the exact bronze contract (`Date`, OHLCV, `Adj Close`,
  `ingestion_ts`, …) so the downstream contract is still exercised.
- **Optional line coverage**: `uv run pytest -m integration --cov=orchestration
  --cov=ingestion --cov-report=term-missing` (requires `pytest-cov`).

## Notable behavior verified by these tests

Parquet mode still loads the `symbols` reference seed (only the synthetic
`raw_daily_ohlcv` seed is skipped), so `make run` works against a clean warehouse
instead of relying on a previous `make check`/`dbt build`.
