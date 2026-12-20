"""Reusable integration-test templates for database-family suites."""

from importlib import import_module
from typing import Any

_SUITE_MODULES = (
    "crud_contract",
    "data_transfer_contract",
    "extensions_contract",
    "lifecycle_contract",
    "metadata_contract",
    "migrations_contract",
    "queries_contract",
    "transactions_contract",
)


def install_shared_tests(namespace: dict[str, Any], family: str) -> None:
    """Install shared test templates into a database-family module.

    Args:
        namespace: The family test module globals receiving the test callables.
        family: Database family that owns the receiving module.
    """
    for module_name in _SUITE_MODULES:
        module = import_module(f"tests.integration.adapters._shared.suite_{module_name}")
        test_families: dict[str, frozenset[str]] = getattr(module, "TEST_FAMILIES", {})
        for name, value in vars(module).items():
            if not name.startswith("test_") or not callable(value):
                continue
            if family not in test_families.get(name, {family}):
                continue
            if name in namespace:
                msg = f"Duplicate shared test template: {name}"
                raise RuntimeError(msg)
            namespace[name] = value


CONTRACT_OWNED_REMOVED_TEST_PATHS: tuple[str, ...] = (
    "tests/integration/adapters/db2/test_reconcile.py",
    "tests/integration/adapters/db2/test_table_fixtures.py",
    "tests/integration/adapters/duckdb/duckdb/extensions/litestar/test_store.py",
    "tests/integration/adapters/duckdb/duckdb/test_pool_robustness.py",
    "tests/integration/adapters/gizmosql/adbc/test_arrow.py",
    "tests/integration/adapters/gizmosql/adbc/test_driver.py",
    "tests/integration/adapters/mssql/test_table_fixtures.py",
    "tests/integration/adapters/mysql/mysqlconnector/test_driver_sync.py",
    "tests/integration/adapters/mysql/pymysql/test_driver.py",
    "tests/integration/adapters/oracle/test_table_fixtures.py",
    "tests/integration/adapters/postgres/adbc/extensions/litestar/test_store.py",
    "tests/integration/adapters/postgres/asyncpg/test_migrations.py",
    "tests/integration/adapters/postgres/psqlpy/extensions/adk/test_owner_id_column.py",
    "tests/integration/adapters/postgres/psqlpy/test_parameter_variants.py",
    "tests/integration/adapters/postgres/psycopg/extensions/adk/test_owner_id_column.py",
    "tests/integration/adapters/postgres/psycopg/extensions/litestar/test_store_sync.py",
    "tests/integration/adapters/pydrda/test_reconcile.py",
    "tests/integration/adapters/sqlanywhere/test_reconcile.py",
    "tests/integration/adapters/sqlite/adbc/extensions/adk/test_owner_id_column.py",
    "tests/integration/adapters/sqlite/adbc/test_session.py",
    "tests/integration/adapters/sqlite/aiosqlite/extensions/adk/test_store.py",
    "tests/integration/adapters/sqlite/aiosqlite/test_driver.py",
    "tests/integration/adapters/sqlite/aiosqlite/test_pool_robustness.py",
    "tests/integration/adapters/sqlite/sqlite/extensions/litestar/test_store.py",
    "tests/integration/adapters/sqlite/sqlite/test_driver_features.py",
    "tests/integration/adapters/sqlite/sqlite/test_load_from_records.py",
    "tests/integration/adapters/sqlite/sqlite/test_migrations.py",
    "tests/integration/adapters/sqlite/test_exceptions.py",
)

__all__ = ("CONTRACT_OWNED_REMOVED_TEST_PATHS", "install_shared_tests")
