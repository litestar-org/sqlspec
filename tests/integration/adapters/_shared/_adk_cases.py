"""Case records for shared ADK session/event store contract tests."""

from dataclasses import dataclass

import pytest
from _pytest.mark.structures import Mark, MarkDecorator, ParameterSet

from tests.integration.adapters._shared._cases import (
    ADBC_MARK,
    ARROW_ODBC_MARK,
    DB2_MARK,
    DB2_XDIST_MARK,
    MSSQL_MARK,
    PYDRDA_MARK,
    PYDRDA_XDIST_MARK,
)


@dataclass(frozen=True)
class AdkStoreCase:
    """Store-factory and capability metadata for ADK store contract tests."""

    id: str
    factory_fixture: str
    adapter: str
    marks: tuple[Mark | MarkDecorator, ...] = ()
    supports_atomic_state_update: bool = True


@dataclass(frozen=True)
class AdkStoreCaseContext:
    """Resolved store factory paired with its case metadata."""

    case: AdkStoreCase
    make_store: object


ADK_STORE_CASES = (
    AdkStoreCase("sqlite", "adk_store_sqlite", "sqlite", marks=()),
    AdkStoreCase("aiosqlite", "adk_store_aiosqlite", "aiosqlite", marks=()),
    AdkStoreCase("duckdb", "adk_store_duckdb", "duckdb", marks=(), supports_atomic_state_update=False),
    AdkStoreCase("aiomysql", "adk_store_aiomysql", "aiomysql", marks=()),
    AdkStoreCase("asyncmy", "adk_store_asyncmy", "asyncmy", marks=()),
    AdkStoreCase("mysqlconnector-async", "adk_store_mysqlconnector_async", "mysqlconnector", marks=()),
    AdkStoreCase("mysqlconnector-sync", "adk_store_mysqlconnector_sync", "mysqlconnector", marks=()),
    AdkStoreCase("asyncpg", "adk_store_asyncpg", "asyncpg", marks=()),
    AdkStoreCase("psqlpy", "adk_store_psqlpy", "psqlpy", marks=()),
    AdkStoreCase("psycopg-async", "adk_store_psycopg_async", "psycopg", marks=()),
    AdkStoreCase("psycopg-sync", "adk_store_psycopg_sync", "psycopg", marks=()),
    AdkStoreCase("pymysql", "adk_store_pymysql", "pymysql", marks=()),
    AdkStoreCase("cockroach-asyncpg", "adk_store_cockroach_asyncpg", "cockroach_asyncpg", marks=()),
    AdkStoreCase("cockroach-psycopg-async", "adk_store_cockroach_psycopg_async", "cockroach_psycopg", marks=()),
    AdkStoreCase("cockroach-psycopg-sync", "adk_store_cockroach_psycopg_sync", "cockroach_psycopg", marks=()),
    AdkStoreCase("oracledb-async", "adk_store_oracle_async", "oracledb", marks=()),
    AdkStoreCase("oracledb-sync", "adk_store_oracle_sync", "oracledb", marks=()),
    AdkStoreCase("adbc-sqlite", "adk_store_adbc_sqlite", "adbc", marks=(ADBC_MARK,)),
    AdkStoreCase(
        "adbc-duckdb", "adk_store_adbc_duckdb", "adbc", marks=(ADBC_MARK,), supports_atomic_state_update=False
    ),
    AdkStoreCase("adbc-postgres", "adk_store_adbc_postgres", "adbc", marks=(ADBC_MARK,)),
    AdkStoreCase("arrow-odbc", "adk_store_arrow_odbc_mssql", "arrow_odbc", marks=(MSSQL_MARK, ARROW_ODBC_MARK)),
    AdkStoreCase("mssql-python", "adk_store_mssql_python", "mssql_python", marks=(MSSQL_MARK,)),
    AdkStoreCase("pymssql", "adk_store_pymssql", "pymssql", marks=(MSSQL_MARK,)),
    AdkStoreCase("db2-sync", "adk_store_db2_sync", "db2", marks=(DB2_MARK, DB2_XDIST_MARK)),
    AdkStoreCase("db2-async", "adk_store_db2_async", "db2", marks=(DB2_MARK, DB2_XDIST_MARK)),
    AdkStoreCase("pydrda-sync", "adk_store_pydrda_sync", "pydrda", marks=(PYDRDA_MARK, PYDRDA_XDIST_MARK)),
    AdkStoreCase("pydrda-async", "adk_store_pydrda_async", "pydrda", marks=(PYDRDA_MARK, PYDRDA_XDIST_MARK)),
)

ADK_STORE_PARAMS = tuple(pytest.param(case, id=case.id, marks=case.marks) for case in ADK_STORE_CASES)


def adk_store_params_with(*capability_names: str) -> "tuple[ParameterSet, ...]":
    """Return ADK store params that opt into at least one named capability."""
    return tuple(
        pytest.param(case, id=case.id, marks=case.marks)
        for case in ADK_STORE_CASES
        if any(getattr(case, name) for name in capability_names)
    )
