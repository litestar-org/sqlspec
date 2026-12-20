"""Case records for shared Litestar session-store contract tests."""

from dataclasses import dataclass

import pytest
from _pytest.mark.structures import Mark, MarkDecorator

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
class StoreCase:
    """Store fixture and capability metadata for Litestar store contract tests."""

    id: str
    fixture_name: str
    adapter: str
    marks: tuple[Mark | MarkDecorator, ...] = ()
    supports_concurrent_writes: bool = False
    supports_large_data: bool = True


@dataclass(frozen=True)
class StoreCaseContext:
    """Resolved store instance paired with its case metadata."""

    case: StoreCase
    store: object


STORE_CASES = (
    StoreCase("sqlite", "contract_sqlite_store", "sqlite", marks=()),
    StoreCase("aiosqlite", "contract_aiosqlite_store", "aiosqlite", marks=()),
    StoreCase("duckdb", "contract_duckdb_store", "duckdb", marks=()),
    StoreCase("arrow-odbc", "contract_arrow_odbc_store", "arrow_odbc", marks=(MSSQL_MARK, ARROW_ODBC_MARK)),
    StoreCase("mssql-python", "contract_mssql_python_store", "mssql_python", marks=(MSSQL_MARK,)),
    StoreCase("pymssql", "contract_pymssql_store", "pymssql", marks=(MSSQL_MARK,)),
    StoreCase("asyncpg", "contract_asyncpg_store", "asyncpg", marks=()),
    StoreCase("psqlpy", "contract_psqlpy_store", "psqlpy", marks=()),
    StoreCase("psycopg-async", "contract_psycopg_async_store", "psycopg", marks=()),
    StoreCase("psycopg-sync", "contract_psycopg_sync_store", "psycopg", marks=()),
    StoreCase("aiomysql", "contract_aiomysql_store", "aiomysql", marks=()),
    StoreCase("asyncmy", "contract_asyncmy_store", "asyncmy", marks=()),
    StoreCase("mysqlconnector-async", "contract_mysqlconnector_async_store", "mysqlconnector", marks=()),
    StoreCase("mysqlconnector-sync", "contract_mysqlconnector_sync_store", "mysqlconnector", marks=()),
    StoreCase("pymysql", "contract_pymysql_store", "pymysql", marks=()),
    StoreCase("adbc", "contract_adbc_store", "adbc", marks=(ADBC_MARK,), supports_concurrent_writes=True),
    StoreCase("oracledb-async", "contract_oracle_async_store", "oracledb", marks=()),
    StoreCase("oracledb-sync", "contract_oracle_sync_store", "oracledb", marks=()),
    StoreCase("db2-sync", "contract_db2_sync_store", "db2", marks=(DB2_MARK, DB2_XDIST_MARK)),
    StoreCase("db2-async", "contract_db2_async_store", "db2", marks=(DB2_MARK, DB2_XDIST_MARK)),
    StoreCase(
        "pydrda-sync",
        "contract_pydrda_sync_store",
        "pydrda",
        marks=(PYDRDA_MARK, PYDRDA_XDIST_MARK),
        supports_large_data=False,
    ),
    StoreCase(
        "pydrda-async",
        "contract_pydrda_async_store",
        "pydrda",
        marks=(PYDRDA_MARK, PYDRDA_XDIST_MARK),
        supports_large_data=False,
    ),
)

STORE_PARAMS = tuple(pytest.param(case, id=case.id, marks=case.marks) for case in STORE_CASES)
