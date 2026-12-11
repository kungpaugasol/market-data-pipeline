# Market Data Pipeline

End-to-end batch pipeline: ingestion → dbt transforms → orchestration → CI. Built to demonstrate the full production DE stack.

Ingest daily equity OHLCV from Yahoo Finance into partitioned Parquet, model it with dbt on Postgres, orchestrate the batch, and ship it with CI that lints, tests, and compiles the warehouse project.

This is the batch counterpart to [apex-stream](https://github.com/kungpaugasol/apex-stream): same pipeline, batch vs. streaming — what changes and what doesn't.

## Architecture

```
yfinance
   │
   ▼
ingestion/        Bronze: partition-aware Parquet landing zone
   │              (dt=YYYY-MM-DD / symbol=TICKER, validated, retried)
   ▼
transforms/       dbt: staging → marts on Postgres
   │
   ▼
orchestration/    Batch scheduling and run wiring
   │
   ▼
.github/          CI: ruff · black · pytest · dbt compile
```

## Stack

| Layer         | Tools                                                        |
| ------------- | ------------------------------------------------------------ |
| Ingestion     | Python 3.12, yfinance, pandas, pyarrow, pandera, tenacity    |
| Storage       | Partitioned Parquet (bronze), Postgres (warehouse)           |
| Transforms    | dbt-core, dbt-postgres                                       |
| Orchestration | Batch scheduler over the ingestion and dbt DAG               |
| CI            | GitHub Actions, ruff, black, pytest, Postgres 16 service     |
| Packaging     | uv                                                           |

## Repository layout

```
ingestion/
  bronze/daily_ohlcv.py      Daily OHLCV fetch, validation, Parquet write
  common/config.py           Env-driven paths and settings
  universe/loader.py         Active symbol universe from CSV
transforms/
  market_data_dbt/           dbt project (models, macros, tests, CI profile)
orchestration/               Batch orchestration
tests/                       Unit tests
docs/                        Design notes
infra/                       Infrastructure definitions
.github/workflows/ci.yml     Lint, test, and dbt compile
```

## Quickstart

Requires [uv](https://docs.astral.sh/uv/) and Python 3.12.

```bash
uv sync --all-extras
```

### Run ingestion

```bash
# Full active universe
uv run python -m ingestion.bronze.daily_ohlcv

# Target a historical day
uv run python -m ingestion.bronze.daily_ohlcv --date 2026-08-15

# Override the universe
uv run python -m ingestion.bronze.daily_ohlcv --symbols AAPL,MSFT
```

Rows land at `data/bronze/daily_ohlcv/dt=<date>/symbol=<ticker>/data.parquet`, deduplicated on `(symbol, Date)` with the latest ingestion winning.

### Run transforms

```bash
cd transforms/market_data_dbt
uv run dbt deps
uv run dbt run
uv run dbt test
```

The CI profile (`ci/profiles.yml`) points dbt at Postgres using `DBT_USER`, `DBT_PASSWORD`, and `DBT_PROFILES_DIR`.

## dbt project

The dbt project lives in [`transforms/market_data_dbt`](transforms/market_data_dbt) and is configured by [`dbt_project.yml`](transforms/market_data_dbt/dbt_project.yml) (profile `market_data_dbt`, `model-paths: ["models"]`). The models below are the dbt **starter** models; the star schema in "Trade-offs & Failure Modes" is the target design, not yet built.

### Models

| Model | Materialization | Purpose |
| --- | --- | --- |
| `my_first_dbt_model` | table | Starter demo; selects an `id` column including a deliberate `null` |
| `my_second_dbt_model` | view | Selects from the first via `ref()` where `id = 1` |

`dbt_project.yml` defaults everything under `models/example/` to `view`; `my_first_dbt_model.sql` overrides itself to `table`.

```sql
-- Use the `ref` function to select from other models

select *
from {{ ref('my_first_dbt_model') }}
where id = 1
```

### Tests

| Test | Applied to | Failure mode it guards |
| --- | --- | --- |
| `unique` | `id` on both models | Duplicate keys → fact fan-out and double counting downstream |
| `not_null` | `id` on both models | Missing key → silent row drops and broken joins |

Caveat: `my_first_dbt_model` emits a `null` id without filtering it, so its `not_null` test is expected to fail until the starter is replaced.

`macros/`, `tests/`, `seeds/`, `snapshots/`, and `analyses/` are empty placeholders for now.

## Configuration

Configuration is read from the environment (optionally via `.env`):

| Variable            | Default                                   | Purpose                       |
| ------------------- | ----------------------------------------- | ----------------------------- |
| `BRONZE_ROOT`       | `data/bronze`                             | Bronze Parquet root           |
| `UNIVERSE_PATH`     | `ingestion/universe/equities_universe.csv`| Active symbol universe        |
| `SLACK_WEBHOOK_URL` | _(unset)_                                 | Optional run-summary webhook  |

## CI

On every push and pull request to `main`, GitHub Actions:

1. Spins up a Postgres 16 service.
2. Installs dependencies with `uv sync --all-extras`.
3. Lints with `ruff` and checks formatting with `black`.
4. Runs `pytest`.
5. Runs `dbt deps`, `dbt debug`, and `dbt compile` against the CI profile.

## Trade-offs & Failure Modes

### Star schema vs. wide table

The dbt layer targets a **star schema**: a narrow `fct_daily_ohlcv` fact keyed on `(symbol, date)` surrounded by dimensions (`dim_symbol`, `dim_date`). The alternative is a single wide, denormalized OHLCV table.

| | Star schema | Wide table |
| --- | --- | --- |
| Dimension changes | Update one dim row; facts untouched | Rewrite every historical row |
| Query surface | Flexible joins for BI, consistent grain | Simple, fast reads for one shape |
| Cost | More joins, more models to maintain | Denormalization drift, storage bloat |

Trade-off: we pay join and modeling complexity to keep a stable grain and make additions like sector or exchange metadata a dimension update rather than a full backfill. A wide table wins when there is exactly one consumer and one query shape.

**Failure modes:** many-to-many joins fan out the fact and inflate volume; a fact arriving before its dimension row yields a missing surrogate key (see late-arriving data); and silently duplicated dimension rows break `unique`/`not_null` tests on every fact join.

### Incremental models and late-arriving data

Fact builds are **incremental**, keyed on `(symbol, date)`. Because upstream data is not append-only — yfinance restates a day after a split, backfills gaps, or corrects an earlier close — a naive `where date > max(date)` filter silently drops corrections.

The write path handles this two ways:

- Bronze ingestion deduplicates on `(symbol, Date)`, keeping the **latest** `ingestion_ts` per key.
- The incremental model reprocesses a **lookback window** (recent days, not just the newest) and merges on the unique key — delete+insert or merge — so late rows overwrite stale ones.

**Failure modes:** a filter keyed only on `max(ingestion_ts)` loses rows that arrive out of order; too small a lookback misses restatements older than the window; a non-idempotent merge double-counts on re-run; and comparing on timestamp instead of the business key produces phantom rows. Any logic change to the incremental predicate requires a deliberate `--full-refresh`.

### Schema evolution

Upstream fields drift: new price columns appear, names change, types shift (e.g. a float close arriving as a string). Ingestion validates against a pandera schema before writing; dbt handles column additions on rebuild.

**Failure modes:** a strict schema that rejects *any* new column halts ingestion on harmless upstream drift — validation should allow additive columns and only guard required ones; `on_schema_change` left at `ignore` quietly nulls new columns; a type change that passes coercion can corrupt aggregates; and Parquet partitions written under different schemas fail to read back uniformly, forcing a partition rewrite.

## Status

Ingestion and the dbt project are the working core. `orchestration/`, `tests/`, `docs/`, and `infra/` are scaffolded placeholders that will grow into the full run wiring, test suite, and deployment layer.
