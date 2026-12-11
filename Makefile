SHELL := /bin/bash
.DEFAULT_GOAL := check

DBT_DIR := transforms/market_data_dbt

.PHONY: check fmt fmt-check lint test test-integration dbt-build dbt-build-full dbt-seed dbt-clean run run-offline run-full plan

check: fmt-check lint test dbt-build

fmt:
	uv run ruff format .

fmt-check:
	uv run ruff format --check .

lint:
	uv run ruff check .

test:
	uv run pytest -m "not integration"

# End-to-end suite: real dbt + embedded DuckDB against seeded Parquet fixtures.
test-integration:
	uv run pytest -m integration tests/integration -v

dbt-build:
	cd $(DBT_DIR) && uv run dbt deps && uv run dbt build --profiles-dir .

# Force every incremental model to rebuild from complete history.
dbt-build-full:
	cd $(DBT_DIR) && uv run dbt deps && uv run dbt build --profiles-dir . --full-refresh

dbt-seed:
	cd $(DBT_DIR) && uv run dbt seed --profiles-dir .

dbt-clean:
	cd $(DBT_DIR) && uv run dbt clean

# Full pipeline: ingest bronze Parquet -> dbt seed/run/test -> metrics.
run:
	uv run python -m orchestration

# Offline, deterministic path (committed seed, no network).
run-offline:
	MDP_RAW_SOURCE=seed uv run python -m orchestration

# Rebuild incremental models from scratch instead of applying the watermark.
run-full:
	MDP_FULL_REFRESH=1 uv run python -m orchestration

# Print the orchestration DAG without executing.
plan:
	uv run python -m orchestration --list
