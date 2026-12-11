# market_data_dbt

dbt project transforming daily equity OHLCV data into a star schema on DuckDB.

## Running Builds

From the repository root:

```bash
make dbt-build
```

This runs `dbt deps` and `dbt build --profiles-dir .` inside `transforms/market_data_dbt`, building seeds, models, and data tests.

### Data Source Modes

By default (`raw_source: seed`), `stg_daily_ohlcv` reads from the `raw_daily_ohlcv` seed so builds are offline and deterministic.

To build against ingested bronze Parquet files (`data/bronze/daily_ohlcv/*/*/*.parquet`):

```bash
cd transforms/market_data_dbt
uv run dbt build --profiles-dir . --vars '{raw_source: parquet}'
```

You can also override the Parquet glob with `--vars '{raw_source: parquet, bronze_glob: "path/to/*.parquet"}'`.

## Incremental Models

`fct_daily_ohlcv` is materialized incrementally with `unique_key =
['symbol_key', 'date_key']` and `incremental_strategy = 'merge'`. On each run it:

1. reads the persisted watermark `max(trade_date)` from the existing target
   table,
2. re-reads `incremental_lookback_days` (default `7`) of history so
   late-arriving records can still be applied,
3. deduplicates staging by `(symbol, trade_date)` keeping the latest
   `ingestion_ts`, then
4. merges new keys and upserts changed keys on `(symbol_key, date_key)`.

Re-running the same batch updates rows in place and never duplicates the fact
grain. `daily_return` is recomputed for the lookback window, seeding the prior
close from the existing target at the window boundary.

Full refresh (ignore the watermark and rebuild from complete history):

```bash
uv run dbt build --profiles-dir . --full-refresh
# or from the repo root: make dbt-build-full
```

Late arrivals older than the lookback window are skipped by incremental runs;
widen the window with, for example,
`--vars '{incremental_lookback_days: 30}'`. `dim_date` and `dim_symbol` are
small, deterministic tables rebuilt on every run (no watermark).

## Profiles (`profiles.yml`)

`profiles.yml` defines the `market_data_dbt` profile using `dbt-duckdb`:

- `dev` (default target): writes to `dev.duckdb` (`threads: 4`)
- `ci`: writes to `ci.duckdb` (`threads: 4`), selectable via `--target ci`

## Model Layering

Models are organized into two layers configured in `dbt_project.yml`:

1. **`staging` (`+materialized: view`)**:
   - `stg_daily_ohlcv`: Reads from `read_bronze()`, casts types, lowercases `symbol`, and deduplicates by `(symbol, trade_date)` keeping the latest `ingestion_ts`.
2. **`marts`**:
   - `dim_date` (`table`): Calendar date dimension (`2020-01-01` to `2030-12-31`) generated via `date_spine()`; full rebuild.
   - `dim_symbol` (`table`): Symbol dimension built from the `symbols` seed with surrogate `symbol_key`; full rebuild.
   - `fct_daily_ohlcv` (`incremental`, merge on `(symbol_key, date_key)`): Fact table joining `stg_daily_ohlcv` to `dim_symbol` and `dim_date`, with derived `dollar_volume` and `daily_return`; watermark `max(trade_date)` plus a lookback window.
