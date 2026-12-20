"""Reusable integration-test templates for database-family suites."""

import functools
import inspect
from importlib import import_module
from typing import Any

import pytest
from _pytest.mark.structures import Mark, MarkDecorator, ParameterSet

from tests.integration.adapters._shared._adk_cases import ADK_STORE_PARAMS
from tests.integration.adapters._shared._cases import ASYNC_DRIVER_PARAMS, DRIVER_PARAMS, SYNC_DRIVER_PARAMS
from tests.integration.adapters._shared._events_cases import (
    ASYNC_EVENTS_PARAMS,
    ASYNC_LISTEN_NOTIFY_PARAMS,
    SYNC_EVENTS_PARAMS,
    SYNC_LISTEN_NOTIFY_PARAMS,
)
from tests.integration.adapters._shared._migration_cases import ASYNC_MIGRATION_PARAMS, SYNC_MIGRATION_PARAMS
from tests.integration.adapters._shared._store_cases import STORE_PARAMS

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

_FAMILY_ADAPTERS: dict[str, frozenset[str]] = {
    "bigquery": frozenset({"bigquery"}),
    "cockroach": frozenset({"cockroach_asyncpg", "cockroach_psycopg"}),
    "databricks": frozenset({"databricks"}),
    "db2": frozenset({"db2"}),
    "duckdb": frozenset({"duckdb"}),
    "mssql": frozenset({"arrow_odbc", "mssql_python", "pymssql"}),
    "mysql": frozenset({"aiomysql", "asyncmy", "mysqlconnector", "pymysql"}),
    "oracle": frozenset({"oracledb"}),
    "postgres": frozenset({"asyncpg", "pg8000", "psqlpy", "psycopg"}),
    "pydrda": frozenset({"pydrda"}),
    "snowflake": frozenset({"snowflake"}),
    "spanner": frozenset({"spanner"}),
    "sqlanywhere": frozenset({"sqlanywhere"}),
    "sqlite": frozenset({"aiosqlite", "sqlite"}),
    "sybase": frozenset({"sybase"}),
    "teradata": frozenset({"teradata"}),
}
_SHARED_TEST_FAMILIES: frozenset[str] = frozenset((*_FAMILY_ADAPTERS, "adbc", "gizmosql", "snowflake"))

_FIXTURE_CASE_PARAMS: dict[str, tuple[ParameterSet, ...]] = {
    "adk_store_case": ADK_STORE_PARAMS,
    "async_driver_case": ASYNC_DRIVER_PARAMS,
    "async_events_case": ASYNC_EVENTS_PARAMS,
    "async_listen_notify_case": ASYNC_LISTEN_NOTIFY_PARAMS,
    "async_migration_case": ASYNC_MIGRATION_PARAMS,
    "driver_case": DRIVER_PARAMS,
    "store_case": STORE_PARAMS,
    "sync_driver_case": SYNC_DRIVER_PARAMS,
    "sync_events_case": SYNC_EVENTS_PARAMS,
    "sync_listen_notify_case": SYNC_LISTEN_NOTIFY_PARAMS,
    "sync_migration_case": SYNC_MIGRATION_PARAMS,
}

_CASE_PARAM_NAMES: frozenset[str] = frozenset({
    *_FIXTURE_CASE_PARAMS,
    "adk_capability_store_case",
    "async_capability_driver_case",
    "async_lifecycle_driver_case",
    "async_postgres_extension_case",
    "sync_capability_driver_case",
    "sync_lifecycle_driver_case",
    "sync_postgres_extension_case",
})


def _unwrap_param_case(value: object) -> object:
    if isinstance(value, ParameterSet) and len(value.values) == 1:
        return value.values[0]
    return value


def _case_family(value: object) -> str | None:
    """Resolve the database family owning a shared contract case object or ParameterSet."""
    raw = _unwrap_param_case(value)
    case = getattr(raw, "case", raw)
    adapter = getattr(case, "adapter", None)
    identity = " ".join(
        str(part).lower()
        for part in (
            getattr(case, "id", ""),
            adapter or "",
            getattr(case, "fixture_name", ""),
            getattr(case, "factory_fixture", ""),
            getattr(case, "config_fixture_name", ""),
        )
    )
    if "gizmosql" in identity:
        return "gizmosql"
    if "cockroach" in identity:
        return "cockroach"
    if "adbc" in identity:
        if "sqlite" in identity:
            return "sqlite"
        if "duckdb" in identity:
            return "duckdb"
        if "bigquery" in identity:
            return "bigquery"
        if "oracle" in identity:
            return "oracle"
        if "db2" in identity:
            return "db2"
        if "snowflake" in identity:
            return "snowflake"
        if "teradata" in identity:
            return "teradata"
        return "postgres"
    for family, adapters in _FAMILY_ADAPTERS.items():
        if adapter in adapters:
            return family
    return None


def _is_embedded_adbc_case(value: object) -> bool:
    """Return True when a shared case exercises an embedded ADBC backend (SQLite or DuckDB)."""
    raw = _unwrap_param_case(value)
    case = getattr(raw, "case", raw)
    return getattr(case, "adapter", None) == "adbc" and _case_family(case) in {"sqlite", "duckdb"}


def _case_matches_family(value: object, family: str) -> bool:
    """Return True when a shared contract case belongs in ``family``'s shared suite."""
    if family == "adbc":
        return _is_embedded_adbc_case(value)
    return _case_family(value) == family


def _extract_marks(func: object) -> list[Mark]:
    raw_marks = getattr(func, "pytestmark", ())
    if isinstance(raw_marks, MarkDecorator):
        return [raw_marks.mark]
    if isinstance(raw_marks, Mark):
        return [raw_marks]
    result: list[Mark] = []
    for entry in raw_marks:
        if isinstance(entry, MarkDecorator):
            result.append(entry.mark)
        elif isinstance(entry, Mark):
            result.append(entry)
    return result


def _clone_test_function(func: Any, marks: list[Mark]) -> Any:
    if inspect.iscoroutinefunction(func):

        @functools.wraps(func)
        async def _async_wrapped(*args: Any, **kwargs: Any) -> Any:
            return await func(*args, **kwargs)

        wrapped: Any = _async_wrapped
    else:

        @functools.wraps(func)
        def _sync_wrapped(*args: Any, **kwargs: Any) -> Any:
            return func(*args, **kwargs)

        wrapped = _sync_wrapped
    wrapped.__module__ = func.__module__
    wrapped.pytestmark = marks
    return wrapped


def _filter_template_for_family(func: Any, family: str) -> Any | None:
    """Filter shared contract case parameters to ``family`` before pytest parametrization.

    Returns ``None`` when no cases belong to ``family``, preventing collection of empty or
    doomed-to-skip parameter sets.
    """
    existing_marks = _extract_marks(func)
    new_marks: list[Mark] = []
    explicit_case_argnames: set[str] = set()
    has_case_param = False

    for mark in existing_marks:
        if mark.name != "parametrize":
            new_marks.append(mark)
            continue
        argnames = mark.args[0] if len(mark.args) >= 1 else mark.kwargs.get("argnames")
        argvalues = mark.args[1] if len(mark.args) >= 2 else mark.kwargs.get("argvalues")
        if isinstance(argnames, str) and argnames in _CASE_PARAM_NAMES and argvalues is not None:
            has_case_param = True
            explicit_case_argnames.add(argnames)
            filtered = tuple(param for param in argvalues if _case_matches_family(param, family))
            if not filtered:
                return None
            extra_kwargs = {k: v for k, v in mark.kwargs.items() if k not in {"argnames", "argvalues"}}
            new_marks.append(pytest.mark.parametrize(argnames, filtered, **extra_kwargs).mark)
        else:
            new_marks.append(mark)

    for param_name in inspect.signature(func).parameters:
        if param_name in explicit_case_argnames or param_name not in _FIXTURE_CASE_PARAMS:
            continue
        has_case_param = True
        filtered = tuple(param for param in _FIXTURE_CASE_PARAMS[param_name] if _case_matches_family(param, family))
        if not filtered:
            return None
        new_marks.append(pytest.mark.parametrize(param_name, filtered, indirect=True).mark)

    if not has_case_param and family != "sqlite":
        return None
    return _clone_test_function(func, new_marks)


def install_shared_tests(namespace: dict[str, Any], family: str) -> None:
    """Install family-filtered shared test templates into a database-family module.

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
            filtered = _filter_template_for_family(value, family)
            if filtered is not None:
                namespace[name] = filtered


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

__all__ = (
    "CONTRACT_OWNED_REMOVED_TEST_PATHS",
    "_FAMILY_ADAPTERS",
    "_SHARED_TEST_FAMILIES",
    "_case_family",
    "_case_matches_family",
    "_is_embedded_adbc_case",
    "install_shared_tests",
)
