# Market Data Pipeline

Batch market-data pipeline: Parquet ingestion -> dbt star schema on DuckDB -> CI.

## Architecture

```
yfinance
   │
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
CI                           (GitHub Actions: ruff format/lint, pytest, dbt build)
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
  common/                      Env config, logging, retry, notifications
  universe/                    Active symbol universe CSV and loader
transforms/
  market_data_dbt/             dbt project (models, seeds, macros, tests, DuckDB profiles)
tests/                         pytest suite
docs/                          Scaffolded documentation directory
infra/                         Scaffolded infrastructure directory
orchestration/                 Scaffolded orchestration directory
.github/workflows/ci.yml       CI workflow running make check
Makefile                       Unified fmt-check, lint, test, and dbt build targets
```

## Quickstart

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --all-extras
make check
```

### Run Ingestion

```bash
# Full active universe
uv run python -m ingestion.bronze.daily_ohlcv

# Target a specific date or override symbols
uv run python -m ingestion.bronze.daily_ohlcv --date 2026-08-15
uv run python -m ingestion.bronze.daily_ohlcv --symbols AAPL,MSFT
```

Bronze partitions are written to `data/bronze/daily_ohlcv/dt=<date>/symbol=<ticker>/data.parquet`.

### Run dbt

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

| Model | Materialization | Grain | Description |
| --- | --- | --- | --- |
| `stg_daily_ohlcv` | view | `(symbol, trade_date)` | Typed, lowercased, and deduplicated raw OHLCV (latest `ingestion_ts` wins) |
| `dim_date` | table | `date_key` | One row per calendar day (`2020-01-01` through `2030-12-31`) |
| `dim_symbol` | table | `symbol_key` | One row per symbol with surrogate `symbol_key` and metadata from `symbols` seed |
| `fct_daily_ohlcv` | table | `(symbol_key, date_key)` | Daily OHLCV fact joined to dims with derived `dollar_volume` and `daily_return` |

### Data Source Modes

- **`seed` (default)**: Reads from the offline synthetic seed `raw_daily_ohlcv` so `make check` and CI are deterministic without network access or local Parquet files.
- **`parquet`**: Reads real ingested Parquet files from `data/bronze/daily_ohlcv/*/*/*.parquet` (overridable via `bronze_glob`):

```bash
cd transforms/market_data_dbt
uv run dbt build --profiles-dir . --vars '{raw_source: parquet}'
```

## Quality & Testing

Run the full check suite with:

```bash
make check
```

`make check` executes:
1. `ruff format --check .` (formatting check)
2. `ruff check .` (linting)
3. `uv run pytest` (unit/smoke tests)
4. `make dbt-build` (`dbt deps` + `dbt build --profiles-dir .`, running seeds, models, and data tests)

Key dbt tests enforced on every build:
- `unique` and `not_null` on dimension keys (`dim_date.date_key`, `dim_symbol.symbol_key`, `dim_symbol.symbol`) and required staging/fact columns
- `relationships` from `fct_daily_ohlcv.symbol_key` -> `dim_symbol.symbol_key` and `fct_daily_ohlcv.date_key` -> `dim_date.date_key`
- Singular grain test `assert_fct_daily_ohlcv_grain_unique` verifying `(symbol_key, date_key)` uniqueness in `fct_daily_ohlcv`

## Status

- **Implemented**: Bronze Parquet ingestion (`ingestion/`), DuckDB dbt star schema (`transforms/market_data_dbt/`), unit & dbt tests, and GitHub Actions CI (`.github/workflows/ci.yml`).
- **Scaffolded**: `orchestration/`, `infra/`, and `docs/` (currently placeholder directories).
