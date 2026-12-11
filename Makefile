SHELL := /bin/bash
.DEFAULT_GOAL := check

DBT_DIR := transforms/market_data_dbt

.PHONY: check fmt fmt-check lint test test-integration dbt-build dbt-build-full dbt-seed dbt-clean run run-offline run-full resume recovery-status backfill plan dq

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

# Resume an interrupted run from its checkpoint. Usage: make resume RUN_ID=<id>
RUN_ID ?=
resume:
	@test -n "$(RUN_ID)" || { echo "RUN_ID=<run id> is required (see run/*/summary.json)" >&2; exit 2; }
	uv run python -m orchestration --resume --run-id $(RUN_ID)

# Inspect the checkpoint for a run. Usage: make recovery-status RUN_ID=<id>
recovery-status:
	@test -n "$(RUN_ID)" || { echo "RUN_ID=<run id> is required (see run/*/summary.json)" >&2; exit 2; }
	uv run python -m orchestration --recovery-status --run-id $(RUN_ID)

# Historical backfill through the same dbt models (auto full-refresh).
# Usage: make backfill START=2024-01-01 END=2024-03-31 [SYMBOLS=AAPL,MSFT] [CHUNK_DAYS=7]
START ?=
END ?=
SYMBOLS ?=
CHUNK_DAYS ?= 1
backfill:
	@test -n "$(START)" || { echo "START=YYYY-MM-DD is required" >&2; exit 2; }
	@test -n "$(END)" || { echo "END=YYYY-MM-DD is required" >&2; exit 2; }
	uv run python -m orchestration --backfill-start $(START) --backfill-end $(END) \
		--backfill-chunk-days $(CHUNK_DAYS) $(if $(SYMBOLS),--symbols $(SYMBOLS),)

# Print the orchestration DAG without executing.
plan:
	uv run python -m orchestration --list

# Run data-quality checks against the local DuckDB warehouse and write reports.
dq:
	uv run python -m data_quality
