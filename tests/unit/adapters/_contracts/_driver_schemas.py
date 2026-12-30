"""Lazy driver schema extractors for all 27 SQLSpec adapters."""

import ast
import importlib
import inspect
import sqlite3
import sys
import textwrap
from collections.abc import Callable, Collection
from typing import Any

import pytest

from sqlspec.utils.module_loader import import_optional

__all__ = ("DRIVER_SCHEMA_EXTRACTORS", "get_driver_schema")

_SQLITE_PROBE_VALUES: dict[str, Any] = {
    "database": ":memory:",
    "timeout": 5.0,
    "detect_types": 0,
    "isolation_level": None,
    "check_same_thread": True,
    "factory": sqlite3.Connection,
    "cached_statements": 100,
    "uri": False,
    "autocommit": False,
}
_DUCKDB_EXTRA_PROBES: dict[str, Any] = {"enable_object_cache": True, "extension_directory": "/tmp"}


def get_driver_schema(
    adapter: str, variant_mode: str | None = None, *, candidate_keys: Collection[str] | None = None
) -> frozenset[str]:
    """Return the installed driver's accepted parameter names for ``adapter``.

    Skips the active test when the optional driver package is not installed.
    For DuckDB, when ``candidate_keys`` is supplied, only those keys are probed
    against ``duckdb.connect(":memory:", config={key: default})``.
    """
    if adapter == "duckdb":
        return _duckdb_schema(candidate_keys=candidate_keys)
    key = (
        f"{adapter}:{variant_mode}"
        if variant_mode and f"{adapter}:{variant_mode}" in DRIVER_SCHEMA_EXTRACTORS
        else adapter
    )
    return DRIVER_SCHEMA_EXTRACTORS[key]()


def _signature_keys(*targets: Callable[..., Any]) -> frozenset[str]:
    keys: set[str] = set()
    for target in targets:
        signature = inspect.signature(target)
        for name, parameter in signature.parameters.items():
            if name in {"self", "cls"}:
                continue
            if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                continue
            keys.add(name)
    return frozenset(keys)


def _kwarg_literals_from_source(*functions: Callable[..., Any]) -> frozenset[str]:
    keys: set[str] = set()
    for func in functions:
        try:
            source = inspect.getsource(inspect.unwrap(func))
        except (OSError, TypeError):
            continue
        tree = ast.parse(textwrap.dedent(source))
        for node in ast.walk(tree):
            if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], (ast.In, ast.NotIn)):
                target = node.comparators[0]
                if (
                    isinstance(node.left, ast.Constant)
                    and isinstance(node.left.value, str)
                    and isinstance(target, ast.Name)
                    and target.id in {"kwargs", "config"}
                ):
                    keys.add(node.left.value)
            elif isinstance(node, ast.Subscript) and isinstance(node.value, ast.Name):
                if node.value.id in {"kwargs", "config"} and isinstance(node.slice, ast.Constant):
                    if isinstance(node.slice.value, str):
                        keys.add(node.slice.value)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"pop", "get"}
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in {"kwargs", "config"}
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                keys.add(node.args[0].value)
    return frozenset(keys)


def _require_module(module_name: str) -> Any:
    module = import_optional(module_name)
    if module is None:
        pytest.skip(f"Optional dependency {module_name!r} is not installed")
    return module


def _sqlite_schema() -> frozenset[str]:
    accepted: set[str] = set()
    for key, value in _SQLITE_PROBE_VALUES.items():
        if key == "autocommit" and sys.version_info < (3, 12):
            continue
        kwargs: dict[str, Any] = {"database": ":memory:"}
        if key != "database":
            kwargs[key] = value
        try:
            conn = sqlite3.connect(**kwargs)
        except TypeError as exc:
            if "invalid keyword argument" in str(exc) or "unexpected keyword argument" in str(exc):
                continue
            raise
        conn.close()
        accepted.add(key)
    return frozenset(accepted)


def _aiosqlite_schema() -> frozenset[str]:
    aiosqlite = _require_module("aiosqlite")
    return _sqlite_schema() | _signature_keys(aiosqlite.connect)


def _duckdb_schema(*, candidate_keys: Collection[str] | None = None) -> frozenset[str]:
    duckdb = _require_module("duckdb")
    conn = duckdb.connect(":memory:")
    try:
        rows = conn.execute("SELECT name, value FROM duckdb_settings()").fetchall()
    finally:
        conn.close()
    defaults: dict[str, Any] = {str(row[0]): row[1] for row in rows}
    keys_to_probe = (
        sorted(set(candidate_keys) & (set(defaults) | set(_DUCKDB_EXTRA_PROBES)))
        if candidate_keys is not None
        else sorted(set(defaults) | set(_DUCKDB_EXTRA_PROBES))
    )
    accepted: set[str] = {"database", "read_only", "config"}
    for key in keys_to_probe:
        probe_value = _DUCKDB_EXTRA_PROBES[key] if key in _DUCKDB_EXTRA_PROBES else defaults.get(key)
        if probe_value is None:
            continue
        try:
            probe_conn = duckdb.connect(":memory:", config={key: probe_value})
        except duckdb.Error:
            continue
        probe_conn.close()
        accepted.add(key)
    return frozenset(accepted)


def _asyncpg_schema() -> frozenset[str]:
    asyncpg = _require_module("asyncpg")
    return _signature_keys(asyncpg.connect, asyncpg.create_pool)


def _psycopg_schema() -> frozenset[str]:
    psycopg = _require_module("psycopg")
    psycopg_pool = _require_module("psycopg_pool")
    pq = importlib.import_module("psycopg.pq")
    libpq_keys = {
        item.keyword.decode("ascii") if isinstance(item.keyword, bytes) else str(item.keyword)
        for item in pq.Conninfo.get_defaults()
    }
    conn_keys = _signature_keys(psycopg.Connection.connect, psycopg.AsyncConnection.connect)
    pool_keys = _signature_keys(psycopg_pool.ConnectionPool.__init__, psycopg_pool.AsyncConnectionPool.__init__)
    return frozenset(libpq_keys | conn_keys | pool_keys)


def _psqlpy_schema() -> frozenset[str]:
    psqlpy = _require_module("psqlpy")
    return _signature_keys(psqlpy.ConnectionPool)


def _pg8000_schema() -> frozenset[str]:
    _require_module("pg8000")
    pg8000_dbapi = importlib.import_module("pg8000.dbapi")
    return _signature_keys(pg8000_dbapi.connect)


def _pymysql_schema() -> frozenset[str]:
    pymysql = _require_module("pymysql")
    return _signature_keys(pymysql.connect)


def _asyncmy_schema() -> frozenset[str]:
    asyncmy = _require_module("asyncmy")
    return _signature_keys(asyncmy.connect, asyncmy.create_pool)


def _aiomysql_schema() -> frozenset[str]:
    aiomysql = _require_module("aiomysql")
    return _signature_keys(aiomysql.connect, aiomysql.create_pool)


def _mysqlconnector_sync_schema() -> frozenset[str]:
    mc = _require_module("mysql.connector")
    constants = importlib.import_module("mysql.connector.constants")
    pooling = importlib.import_module("mysql.connector.pooling")
    optionfiles = importlib.import_module("mysql.connector.optionfiles")
    keys = set(constants.DEFAULT_CONFIGURATION.keys())
    keys.update(_signature_keys(pooling.MySQLConnectionPool.__init__))
    keys.update(_kwarg_literals_from_source(mc.connect, optionfiles.read_option_files))
    return frozenset(keys)


def _mysqlconnector_async_schema() -> frozenset[str]:
    _require_module("mysql.connector")
    mc_aio = importlib.import_module("mysql.connector.aio")
    aio_abstracts = importlib.import_module("mysql.connector.aio.abstracts")
    optionfiles = importlib.import_module("mysql.connector.optionfiles")
    keys = set(_signature_keys(aio_abstracts.MySQLConnectionAbstract.__init__))
    keys.update(_kwarg_literals_from_source(mc_aio.connect, optionfiles.read_option_files))
    return frozenset(keys)


def _pymssql_schema() -> frozenset[str]:
    pymssql = _require_module("pymssql")
    return _signature_keys(pymssql.connect)


def _mssql_python_schema() -> frozenset[str]:
    mssql_python = _require_module("mssql_python")
    constants = importlib.import_module("mssql_python.constants")
    pooling = importlib.import_module("mssql_python.pooling")
    keys = set(_signature_keys(mssql_python.connect, pooling.PoolingManager.enable))
    keys.update(str(item) for item in constants._ALLOWED_CONNECTION_STRING_PARAMS)
    return frozenset(keys)


def _sqlanywhere_schema() -> frozenset[str]:
    sqlanydb = _require_module("sqlanydb")
    return _signature_keys(sqlanydb.connect)


def _oracledb_schema() -> frozenset[str]:
    oracledb = _require_module("oracledb")
    return _signature_keys(
        oracledb.connect,
        oracledb.create_pool,
        oracledb.ConnectParams.__init__,
        oracledb.PoolParams.__init__,
        oracledb.init_oracle_client,
    )


def _db2_schema() -> frozenset[str]:
    _require_module("ibm_db")
    return frozenset()


def _pydrda_schema() -> frozenset[str]:
    drda = _require_module("drda")
    return _signature_keys(drda.connect)


def _adbc_schema() -> frozenset[str]:
    _require_module("adbc_driver_manager")
    keys: set[str] = set()
    modules = (
        "adbc_driver_sqlite.dbapi",
        "adbc_driver_postgresql.dbapi",
        "adbc_driver_duckdb.dbapi",
        "adbc_driver_flightsql.dbapi",
        "adbc_driver_snowflake.dbapi",
        "adbc_driver_bigquery.dbapi",
        "adbc_driver_db2.dbapi",
        "adbc_driver_oracle.dbapi",
        "adbc_driver_gizmosql.dbapi",
    )
    for dbapi_name in modules:
        dbapi_mod = import_optional(dbapi_name)
        if dbapi_mod is None:
            continue
        keys.update(_signature_keys(dbapi_mod.connect))
        base_name = dbapi_name.rsplit(".", 1)[0]
        base_mod = import_optional(base_name)
        if base_mod is not None and hasattr(base_mod, "DatabaseOptions"):
            keys.update(str(option.value) for option in base_mod.DatabaseOptions)
    return frozenset(keys)


def _arrow_odbc_schema() -> frozenset[str]:
    arrow_odbc = _require_module("arrow_odbc")
    return _signature_keys(arrow_odbc.connect)


def _teradata_schema() -> frozenset[str]:
    _require_module("teradatasql")
    return frozenset()


def _databricks_schema() -> frozenset[str]:
    databricks_sql = _require_module("databricks.sql")
    client_mod = importlib.import_module("databricks.sql.client")
    return _signature_keys(databricks_sql.connect, client_mod.Connection.__init__)


def _snowflake_schema() -> frozenset[str]:
    _require_module("snowflake.connector")
    config_mod = importlib.import_module("snowflake.connector.connection_config")
    cfg = config_mod.ConnectionConfig
    rejected = set(getattr(cfg, "_REJECTED_PARAMS", ()))
    unsupported = set(getattr(cfg, "_UNSUPPORTED_PARAMS", ()))
    fields = {name for name in getattr(cfg, "__dataclass_fields__", {}) if not name.startswith("_")}
    aliases = set(getattr(cfg, "_ALIAS_MAP", {}).keys())
    return frozenset((fields | aliases) - rejected - unsupported)


def _bigquery_schema() -> frozenset[str]:
    bigquery = _require_module("google.cloud.bigquery")
    return _signature_keys(bigquery.Client.__init__)


def _spanner_schema() -> frozenset[str]:
    spanner = _require_module("google.cloud.spanner")
    instance_mod = importlib.import_module("google.cloud.spanner_v1.instance")
    pool_mod = importlib.import_module("google.cloud.spanner_v1.pool")
    return _signature_keys(
        spanner.Client.__init__,
        instance_mod.Instance.database,
        pool_mod.FixedSizePool.__init__,
        pool_mod.BurstyPool.__init__,
    )


DRIVER_SCHEMA_EXTRACTORS: dict[str, Callable[[], frozenset[str]]] = {
    "adbc": _adbc_schema,
    "aiomysql": _aiomysql_schema,
    "aiosqlite": _aiosqlite_schema,
    "arrow_odbc": _arrow_odbc_schema,
    "asyncmy": _asyncmy_schema,
    "asyncpg": _asyncpg_schema,
    "bigquery": _bigquery_schema,
    "cockroach_asyncpg": _asyncpg_schema,
    "cockroach_psycopg": _psycopg_schema,
    "databricks": _databricks_schema,
    "db2": _db2_schema,
    "duckdb": _duckdb_schema,
    "mssql_python": _mssql_python_schema,
    "mysqlconnector": _mysqlconnector_sync_schema,
    "mysqlconnector:sync": _mysqlconnector_sync_schema,
    "mysqlconnector:async": _mysqlconnector_async_schema,
    "oracledb": _oracledb_schema,
    "pg8000": _pg8000_schema,
    "psqlpy": _psqlpy_schema,
    "psycopg": _psycopg_schema,
    "pydrda": _pydrda_schema,
    "pymssql": _pymssql_schema,
    "pymysql": _pymysql_schema,
    "snowflake": _snowflake_schema,
    "spanner": _spanner_schema,
    "sqlanywhere": _sqlanywhere_schema,
    "sqlite": _sqlite_schema,
    "sybase": _pymssql_schema,
    "teradata": _teradata_schema,
}
