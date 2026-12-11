# plan.md — dbt star schema (Lean MVP, DuckDB)

## Objective
Ship a green `make check` + real dbt star schema (staging → dim_date → dim_symbol → fct_daily_ohlcv) on DuckDB, reading Parquet locally and a committed seed in CI. SCD2 is out of scope; watermark-driven incremental processing is layered on top in the incremental extension below.

## Execution contract (token-optimized)
- `plan.md` is the only shared context. Workers get **one task card**, never the full plan or repo.
- One task = ≤3 owned files + **one** verify command. No drive-by reformatting outside `allowed_files`.
- Cards reference `plan.md` task IDs; agents never paste logs/transcripts back.
- Reviewer receives only `git diff` + acceptance output.
- Foundation is serial (bootstrap gate), then **2 write workers/wave**. `agent-stop` on drift.
- Verify via `herdr agent wait`; retry only 429/5xx (5s→15s→45s→fallback→stop).
- Prefer free `agent-agy-*` while `agy usage` ≥ 10%. Log tokens to `run/<ts>/results/<ID>.json`.
- Follow-up on a failed task reuses its `task_id` (no fresh context).

## Task card template
```
TASK <ID> | wave <n> | slot <A|B>
goal:      <one sentence>
files:     <owned paths only>
ref:       <single file/range to read>
verify:    <one command>
do_not:    touch other paths; run full suite; paste logs
return:    {"task","status","files","verify","tokens"}
```

## make check contract (created in P4)
```
check: fmt-check lint test dbt-build
dbt-build: cd transforms/market_data_dbt && uv run dbt deps && uv run dbt build --profiles-dir .
```
Defaults to seed (offline-green). Real Parquet: `dbt build --vars '{raw_source: parquet}'`.

## Tasks

| ID | Wave | Purpose | Owned files | Verify |
|----|------|---------|-------------|--------|
| P1 | 1A | Fix packaging/config: drop stdlib-shadow deps, add `dbt-duckdb`, pin `>=3.12,<3.13`, fix build backend, add ruff+pytest config | `pyproject.toml` | `uv sync --all-extras` |
| P2 | 1B | Hygiene: convert `docs\|infra\|orchestration\|tests` placeholder files → dirs; untrack `transforms/logs/dbt.log`; extend `.gitignore` | `docs/`, `infra/`, `orchestration/`, `tests/`, `.gitignore`, git index for log | `git status` clean of log |
| P3 | 2A | Importable package + smoke test | `src/market_data_platform/__init__.py`, `tests/test_smoke.py` | `uv run pytest -q` |
| P4 | 2B | Makefile gate | `Makefile` | `make check` (dbt no-op ok) |
| P5 | 3A | dbt scaffold: per-layer materializations, DuckDB dev+ci profiles, delete starter models | `transforms/.../dbt_project.yml`, `transforms/.../profiles.yml`, `models/example/` | `dbt debug` |
| P6 | 3B | Ingestion helpers | `ingestion/common/{retry,logging_config,notifications}.py` | `uv run python -c "import ingestion.common.retry"` |
| P7 | 4A | Ingestion schema + universe | `ingestion/bronze/schemas.py`, `ingestion/universe/equities_universe.csv`, `ingestion/**/__init__.py` | `python -m ingestion.bronze.daily_ohlcv --help` |
| P8 | 4B | Deterministic seed fixture | `seeds/raw_daily_ohlcv.csv`, `seeds/_seeds.yml` | `dbt seed` |
| P9 | 5A | Bronze read macro (parquet/seed switch) | `macros/read_bronze.sql` | `dbt parse` |
| P10 | 5B | Date-spine macro | `macros/date_spine.sql` | `dbt parse` |
| P11 | 6A | Staging model + tests | `models/staging/stg_daily_ohlcv.sql`, `models/staging/_stg.yml` | `dbt build -s stg_daily_ohlcv` |
| P12 | 6B | dim_date + tests | `models/marts/dim_date.sql`, `models/marts/dim_date.yml` | `dbt build -s dim_date` |
| P13 | 7A | dim_symbol + seed + tests | `models/marts/dim_symbol.sql`, `models/marts/dim_symbol.yml`, `seeds/symbols.csv` | `dbt build -s dim_symbol` |
| P14 | 7B | CI workflow → DuckDB + `make check` | `.github/workflows/ci.yml` | YAML parses (`python -c yaml`) |
| P15 | 8A | Fact + relationship tests | `models/marts/fct_daily_ohlcv.sql`, `models/marts/fct_daily_ohlcv.yml` | `dbt build -s fct_daily_ohlcv` |
| P16 | 8B | README + dbt README reflect real models | `README.md`, `transforms/.../README.md` | `make check` |
| P17 | 9 | Review gate (free agy) | read-only | `make check` ×2, stable row counts |

Dependencies: P1→P2; P3,P4 after P2; P5 after P4; P8 before P11; P9 before P11; P10 before P12; P11+P12+P13 before P15; P16/P17 last.

## Bootstrap note
`agent-pre-dispatch` cannot gate P1/P2 (no `make check` yet). Run P1→P2 solo; from P3 onward every wave is gated by `make check`.

## Incremental extension

| ID | Purpose | Owned files | Verify |
|----|---------|-------------|--------|
| I1 | Watermark loader module (full-refresh/incremental, merge/append, persistent state) | `ingestion/incremental.py`, `tests/test_incremental.py` | `uv run pytest tests/test_incremental.py` |
| I2 | Incremental fact model + lookback + full-refresh config | `transforms/market_data_dbt/models/marts/fct_daily_ohlcv.sql`, `dbt_project.yml`, `orchestration/{config,tasks,__main__}.py`, `Makefile` | `make check` |
| I3 | Late-arrival integration proof + README per-model strategy docs | `tests/integration/*`, `README.md`, `transforms/market_data_dbt/README.md` | `make test-integration` |

## Data quality extension

| ID | Purpose | Owned files | Verify |
|----|---------|-------------|--------|
| DQ1 | Declarative checks + gate + report/history engine + CLI | `data_quality/**` | `uv run python -m data_quality --list` |
| DQ2 | Orchestration `dq_check` task, settings, flags, Makefile target | `orchestration/{config,tasks,__main__}.py`, `Makefile`, `pyproject.toml` | `make check` |
| DQ3 | Docs, sample artifacts, pass/fail unit + integration coverage | `README.md`, `docs/data_quality_*`, `tests/test_data_quality.py`, `tests/integration/test_pipeline_e2e.py` | `make check` |

## Failure recovery extension

| ID | Purpose | Owned files | Verify |
|----|---------|-------------|--------|
| FR1 | Recovery primitives: backoff retry, atomic checkpoints, dead-letter, partition executor | `recovery/**` | `uv run pytest tests/test_recovery.py` |
| FR2 | Task checkpoint/resume + retry + structured recovery events | `orchestration/**` | `uv run pytest tests/test_crash_resume.py` |
| FR3 | Partition checkpoint/quarantine in live + backfill ingestion | `ingestion/**` | `uv run pytest tests/test_partition_recovery.py` |
| FR4 | Ops runbook, config keys, CLI flags, Make targets | `README.md`, `Makefile` | `make check` |

## Risks
- P1 must resolve `dbt-duckdb` + pandas pins on 3.12; verify before any model work.
- Seed is synthetic — label clearly so it can't mask ingestion bugs.
- `raw_source` must default to `seed` so `make check` stays offline-green.
