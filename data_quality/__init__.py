"""Data-quality (DQ) checks for the DuckDB star schema.

The package is deliberately independent of dbt and the orchestrator:

* :mod:`data_quality.checks` defines declarative null, uniqueness, referential
  integrity, row-count, and freshness checks.
* :mod:`data_quality.engine` runs checks, applies the fail/warn gate, and
  persists JSON, human-readable, and history artifacts.
* :mod:`data_quality.__main__` exposes the same behaviour as a CLI.
"""

from data_quality.checks import (
    Check,
    FreshnessCheck,
    NullCheck,
    ReferentialIntegrityCheck,
    RowCountCheck,
    UniqueCheck,
)
from data_quality.config import DQConfig, DQConfigError, load_dq_config
from data_quality.engine import (
    append_history,
    build_default_checks,
    build_report,
    evaluate_gate,
    persist_report,
    run_checks,
    run_quality_checks,
    write_human_summary,
    write_json_report,
)
from data_quality.models import (
    CheckResult,
    CheckStatus,
    GateDecision,
    QualityReport,
    Severity,
)

__all__ = [
    "Check",
    "CheckResult",
    "CheckStatus",
    "DQConfig",
    "DQConfigError",
    "FreshnessCheck",
    "GateDecision",
    "NullCheck",
    "QualityReport",
    "ReferentialIntegrityCheck",
    "RowCountCheck",
    "Severity",
    "UniqueCheck",
    "append_history",
    "build_default_checks",
    "build_report",
    "evaluate_gate",
    "load_dq_config",
    "persist_report",
    "run_checks",
    "run_quality_checks",
    "write_human_summary",
    "write_json_report",
]
