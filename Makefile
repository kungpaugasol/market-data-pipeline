SHELL := /bin/bash
.DEFAULT_GOAL := check

DBT_DIR := transforms/market_data_dbt

.PHONY: check fmt fmt-check lint test dbt-build dbt-seed dbt-clean

check: fmt-check lint test dbt-build

fmt:
	uv run ruff format .

fmt-check:
	uv run ruff format --check .

lint:
	uv run ruff check .

test:
	uv run pytest

dbt-build:
	cd $(DBT_DIR) && uv run dbt deps && uv run dbt build --profiles-dir .

dbt-seed:
	cd $(DBT_DIR) && uv run dbt seed --profiles-dir .

dbt-clean:
	cd $(DBT_DIR) && uv run dbt clean
