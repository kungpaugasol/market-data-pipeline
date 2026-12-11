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

## Profiles (`profiles.yml`)

`profiles.yml` defines the `market_data_dbt` profile using `dbt-duckdb`:

- `dev` (default target): writes to `dev.duckdb` (`threads: 4`)
- `ci`: writes to `ci.duckdb` (`threads: 4`), selectable via `--target ci`

## Model Layering

Models are organized into two layers configured in `dbt_project.yml`:

1. **`staging` (`+materialized: view`)**:
   - `stg_daily_ohlcv`: Reads from `read_bronze()`, casts types, lowercases `symbol`, and deduplicates by `(symbol, trade_date)` keeping the latest `ingestion_ts`.
2. **`marts` (`+materialized: table`)**:
   - `dim_date`: Calendar date dimension (`2020-01-01` to `2030-12-31`) generated via `date_spine()`.
   - `dim_symbol`: Symbol dimension built from the `symbols` seed with surrogate `symbol_key`.
   - `fct_daily_ohlcv`: Fact table at `(symbol_key, date_key)` grain joining `stg_daily_ohlcv` to `dim_symbol` and `dim_date`, with derived `dollar_volume` and `daily_return`.
