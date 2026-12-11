import importlib


def test_ingestion_package_imports():
    module = importlib.import_module("ingestion")
    assert module.__name__ == "ingestion"


def test_dbt_duckdb_adapter_available():
    adapter = importlib.import_module("dbt.adapters.duckdb")
    assert adapter is not None
