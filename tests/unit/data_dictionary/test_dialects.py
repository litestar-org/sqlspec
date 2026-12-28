"""Unit tests for built-in data dictionary dialect registration."""

import importlib
from typing import Any

import pytest
from sqlglot import exp

from sqlspec.data_dictionary import get_dialect_config
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase

SHARED_DIALECT_BASE_CLASSES: tuple[tuple[str, str, str], ...] = (
    ("mysql", "MySQLSyncDataDictionary", "mysql"),
    ("mysql", "MySQLAsyncDataDictionary", "mysql"),
    ("mariadb", "MariaDBSyncDataDictionary", "mariadb"),
    ("mariadb", "MariaDBAsyncDataDictionary", "mariadb"),
    ("postgres", "PostgresSyncDataDictionary", "postgres"),
    ("postgres", "PostgresAsyncDataDictionary", "postgres"),
    ("cockroachdb", "CockroachDBSyncDataDictionary", "cockroachdb"),
    ("cockroachdb", "CockroachDBAsyncDataDictionary", "cockroachdb"),
    ("sqlite", "SqliteSyncDataDictionary", "sqlite"),
    ("sqlite", "SqliteAsyncDataDictionary", "sqlite"),
    ("mssql", "MssqlSyncDataDictionary", "mssql"),
    ("mssql", "MssqlAsyncDataDictionary", "mssql"),
    ("oracle", "OracleSyncDataDictionary", "oracle"),
    ("oracle", "OracleAsyncDataDictionary", "oracle"),
    ("duckdb", "DuckDBSyncDataDictionary", "duckdb"),
    ("duckdb", "DuckDBAsyncDataDictionary", "duckdb"),
    ("bigquery", "BigQuerySyncDataDictionary", "bigquery"),
    ("bigquery", "BigQueryAsyncDataDictionary", "bigquery"),
    ("spanner", "SpannerSyncDataDictionary", "spanner"),
    ("spanner", "SpannerAsyncDataDictionary", "spanner"),
    ("db2", "Db2SyncDataDictionary", "db2"),
    ("db2", "Db2AsyncDataDictionary", "db2"),
    ("databricks", "DatabricksSyncDataDictionary", "databricks"),
    ("snowflake", "SnowflakeSyncDataDictionary", "snowflake"),
    ("sybase", "SybaseSyncDataDictionary", "sybase"),
    ("sqlanywhere", "SqlanywhereSyncDataDictionary", "sqlanywhere"),
    ("teradata", "TeradataSyncDataDictionary", "teradata"),
)

ADAPTER_DICTIONARY_SUBCLASSES: tuple[tuple[str, str, str, str, str, str | None], ...] = (
    ("pymysql", "PyMysqlDataDictionary", "mysql", "MySQLSyncDataDictionary", "mysql", "pymysql"),
    ("aiomysql", "AiomysqlDataDictionary", "mysql", "MySQLAsyncDataDictionary", "mysql", "aiomysql"),
    ("asyncmy", "AsyncmyDataDictionary", "mysql", "MySQLAsyncDataDictionary", "mysql", "asyncmy"),
    (
        "mysqlconnector",
        "MysqlConnectorSyncDataDictionary",
        "mysql",
        "MySQLSyncDataDictionary",
        "mysql",
        "mysql.connector",
    ),
    (
        "mysqlconnector",
        "MysqlConnectorAsyncDataDictionary",
        "mysql",
        "MySQLAsyncDataDictionary",
        "mysql",
        "mysql.connector",
    ),
    ("asyncpg", "AsyncpgDataDictionary", "postgres", "PostgresAsyncDataDictionary", "postgres", "asyncpg"),
    ("psqlpy", "PsqlpyDataDictionary", "postgres", "PostgresAsyncDataDictionary", "postgres", "psqlpy"),
    ("psycopg", "PsycopgSyncDataDictionary", "postgres", "PostgresSyncDataDictionary", "postgres", "psycopg"),
    ("psycopg", "PsycopgAsyncDataDictionary", "postgres", "PostgresAsyncDataDictionary", "postgres", "psycopg"),
    (
        "cockroach_asyncpg",
        "CockroachAsyncpgDataDictionary",
        "cockroachdb",
        "CockroachDBAsyncDataDictionary",
        "cockroachdb",
        "asyncpg",
    ),
    (
        "cockroach_psycopg",
        "CockroachPsycopgSyncDataDictionary",
        "cockroachdb",
        "CockroachDBSyncDataDictionary",
        "cockroachdb",
        "psycopg",
    ),
    (
        "cockroach_psycopg",
        "CockroachPsycopgAsyncDataDictionary",
        "cockroachdb",
        "CockroachDBAsyncDataDictionary",
        "cockroachdb",
        "psycopg",
    ),
    ("sqlite", "SqliteDataDictionary", "sqlite", "SqliteSyncDataDictionary", "sqlite", None),
    ("aiosqlite", "AiosqliteDataDictionary", "sqlite", "SqliteAsyncDataDictionary", "sqlite", "aiosqlite"),
    ("mssql_python", "MssqlPythonSyncDataDictionary", "mssql", "MssqlSyncDataDictionary", "mssql", "mssql_python"),
    ("pymssql", "PymssqlSyncDataDictionary", "mssql", "MssqlSyncDataDictionary", "mssql", "pymssql"),
    ("oracledb", "OracledbSyncDataDictionary", "oracle", "OracleSyncDataDictionary", "oracle", "oracledb"),
    ("oracledb", "OracledbAsyncDataDictionary", "oracle", "OracleAsyncDataDictionary", "oracle", "oracledb"),
    ("duckdb", "DuckDBDataDictionary", "duckdb", "DuckDBSyncDataDictionary", "duckdb", "duckdb"),
    (
        "bigquery",
        "BigQueryDataDictionary",
        "bigquery",
        "BigQuerySyncDataDictionary",
        "bigquery",
        "google.cloud.bigquery",
    ),
    (
        "spanner",
        "SpannerSyncDataDictionary",
        "spanner",
        "SpannerSyncDataDictionary",
        "spanner",
        "google.cloud.spanner_v1",
    ),
    (
        "spanner",
        "SpannerAsyncDataDictionary",
        "spanner",
        "SpannerAsyncDataDictionary",
        "spanner",
        "google.cloud.spanner_v1",
    ),
    ("db2", "Db2SyncDataDictionary", "db2", "Db2SyncDataDictionary", "db2", "ibm_db"),
    ("db2", "Db2AsyncDataDictionary", "db2", "Db2AsyncDataDictionary", "db2", "ibm_db"),
    ("databricks", "DatabricksSyncDataDictionary", "databricks", "DatabricksSyncDataDictionary", "databricks", None),
    ("snowflake", "SnowflakeSyncDataDictionary", "snowflake", "SnowflakeSyncDataDictionary", "snowflake", None),
    ("sybase", "SybaseSyncDataDictionary", "sybase", "SybaseSyncDataDictionary", "sybase", "pymssql"),
    (
        "sqlanywhere",
        "SqlanywhereSyncDataDictionary",
        "sqlanywhere",
        "SqlanywhereSyncDataDictionary",
        "sqlanywhere",
        "sqlanydb",
    ),
    ("teradata", "TeradataSyncDataDictionary", "teradata", "TeradataSyncDataDictionary", "teradata", None),
)

MULTI_DIALECT_ADAPTER_DICTIONARIES: tuple[tuple[str, str, str], ...] = (
    ("adbc", "AdbcDataDictionary", "adbc_driver_manager"),
    ("arrow_odbc", "ArrowOdbcDataDictionary", "arrow_odbc"),
)

ADAPTER_DICTIONARY_EXPORTS: tuple[tuple[str, tuple[str, ...], str | None], ...] = (
    ("pymysql", ("PyMysqlDataDictionary",), "pymysql"),
    ("aiomysql", ("AiomysqlDataDictionary",), "aiomysql"),
    ("asyncmy", ("AsyncmyDataDictionary",), "asyncmy"),
    ("mysqlconnector", ("MysqlConnectorAsyncDataDictionary", "MysqlConnectorSyncDataDictionary"), "mysql.connector"),
    ("asyncpg", ("AsyncpgDataDictionary",), "asyncpg"),
    ("psqlpy", ("PsqlpyDataDictionary",), "psqlpy"),
    ("psycopg", ("PsycopgAsyncDataDictionary", "PsycopgSyncDataDictionary"), "psycopg"),
    ("cockroach_asyncpg", ("CockroachAsyncpgDataDictionary",), "asyncpg"),
    ("cockroach_psycopg", ("CockroachPsycopgAsyncDataDictionary", "CockroachPsycopgSyncDataDictionary"), "psycopg"),
    ("sqlite", ("SqliteDataDictionary",), None),
    ("aiosqlite", ("AiosqliteDataDictionary",), "aiosqlite"),
    ("mssql_python", ("MssqlPythonSyncDataDictionary", "MssqlVersionInfo"), "mssql_python"),
    ("pymssql", ("MssqlVersionInfo", "PymssqlSyncDataDictionary"), "pymssql"),
    (
        "oracledb",
        (
            "JSONStorageType",
            "OracleVersionCache",
            "OracleVersionInfo",
            "OracledbAsyncDataDictionary",
            "OracledbSyncDataDictionary",
            "resolve_oracle_connection_compatible_major",
            "resolve_oracle_connection_major",
            "storage_type_from_version",
        ),
        "oracledb",
    ),
    ("duckdb", ("DuckDBDataDictionary",), "duckdb"),
    ("bigquery", ("BigQueryDataDictionary", "BigQueryMetadataScope"), "google.cloud.bigquery"),
    ("spanner", ("SpannerAsyncDataDictionary", "SpannerSyncDataDictionary"), "google.cloud.spanner_v1"),
    (
        "db2",
        (
            "DB2_CONFIG",
            "Db2AsyncDataDictionary",
            "Db2SyncDataDictionary",
            "Db2VersionInfo",
            "build_column_metadata",
            "build_foreign_key_metadata",
            "build_index_metadata",
            "parse_db2_version",
        ),
        "ibm_db",
    ),
    ("databricks", ("DatabricksSyncDataDictionary",), None),
    ("snowflake", ("SnowflakeSyncDataDictionary",), None),
    (
        "sybase",
        (
            "SYBASE_CONFIG",
            "SybaseDataDictionary",
            "SybaseSyncDataDictionary",
            "SybaseVersionInfo",
            "build_column_metadata",
            "build_foreign_key_metadata",
            "build_index_metadata",
            "parse_sybase_version",
        ),
        "pymssql",
    ),
    (
        "sqlanywhere",
        (
            "SQLANYWHERE_CONFIG",
            "SqlanywhereDataDictionary",
            "SqlanywhereSyncDataDictionary",
            "SqlanywhereVersionInfo",
            "build_column_metadata",
            "build_foreign_key_metadata",
            "build_index_metadata",
            "parse_sqlanywhere_version",
        ),
        "sqlanydb",
    ),
    (
        "teradata",
        (
            "TERADATA_CONFIG",
            "TeradataDataDictionary",
            "TeradataSyncDataDictionary",
            "TeradataVersionInfo",
            "build_column_metadata",
            "build_foreign_key_metadata",
            "build_index_metadata",
            "parse_teradata_version",
        ),
        None,
    ),
)


def test_mssql_dialect_registered() -> None:
    """The MSSQL data-dictionary dialect should be available by canonical name."""
    cfg = get_dialect_config("mssql")

    assert cfg.name == "mssql"


def test_tsql_alias_resolves_to_mssql() -> None:
    """The tsql alias should resolve to the MSSQL dialect config."""
    assert get_dialect_config("tsql") is get_dialect_config("mssql")


def test_sqlserver_alias_resolves_to_mssql() -> None:
    """The sqlserver alias should resolve to the MSSQL dialect config."""
    assert get_dialect_config("sqlserver") is get_dialect_config("mssql")


@pytest.mark.parametrize(
    ("dialect", "parser_dialect", "expected_types", "unbounded"),
    [
        ("postgres", "postgres", ("INTEGER", "BIGINT", "DOUBLE PRECISION", "VARCHAR(255)"), "TEXT"),
        ("mssql", "tsql", ("INT", "BIGINT", "FLOAT", "NVARCHAR(255)"), "NVARCHAR(MAX)"),
        ("oracle", "oracle", ("NUMBER(10)", "NUMBER(19)", "BINARY_DOUBLE", "VARCHAR2(255)"), "CLOB"),
        ("mysql", "mysql", ("INT", "BIGINT", "DOUBLE", "VARCHAR(255)"), "TEXT"),
        ("mariadb", "mysql", ("INT", "BIGINT", "DOUBLE", "VARCHAR(255)"), "TEXT"),
        ("sqlite", "sqlite", ("INTEGER", "INTEGER", "REAL", "TEXT"), "TEXT"),
        ("duckdb", "duckdb", ("INTEGER", "BIGINT", "DOUBLE", "TEXT"), "TEXT"),
        ("spanner", "spanner", ("INT64", "INT64", "FLOAT64", "STRING(255)"), "STRING(MAX)"),
        ("bigquery", "bigquery", ("INT64", "INT64", "FLOAT64", "STRING"), "STRING"),
        ("cockroachdb", "postgres", ("INT8", "INT8", "FLOAT8", "VARCHAR(255)"), "STRING"),
    ],
)
def test_logical_types_use_dialect_syntax(
    dialect: str, parser_dialect: str, expected_types: tuple[str, ...], unbounded: str
) -> None:
    config = get_dialect_config(dialect)
    for logical_type, expected in zip(("integer", "bigint", "float", "varchar"), expected_types):
        actual = config.get_optimal_type(logical_type, length=255)
        assert actual == expected
        assert isinstance(exp.DataType.build(actual, dialect=parser_dialect), exp.DataType)
    assert config.get_optimal_type("varchar") == unbounded
    assert config.get_optimal_type("text") == unbounded


@pytest.mark.parametrize(
    ("category", "expected"),
    [
        ("json", "VARIANT"),
        ("datetime", "TIMESTAMP_TZ"),
        ("timestamp", "TIMESTAMP_TZ"),
        ("timestamptz", "TIMESTAMP_TZ"),
        ("binary", "BINARY"),
        ("boolean", "BOOLEAN"),
        ("uuid", "VARCHAR(36)"),
        ("integer", "NUMBER(38,0)"),
        ("varchar", "VARCHAR"),
    ],
)
def test_snowflake_dialect_types(category: str, expected: str) -> None:
    """Snowflake catalog configuration exposes lossless native logical types."""
    config = get_dialect_config("snowflake")
    assert config.get_optimal_type(category) == expected
    assert config.default_schema is None
    assert config.parameter_style == "qmark"
    assert config.get_feature_flag("supports_time_travel") is True
    assert config.get_feature_flag("supports_returning") is False


@pytest.mark.parametrize(
    ("category", "expected"),
    [
        ("json", "STRING"),
        ("varchar", "STRING"),
        ("text", "STRING"),
        ("uuid", "STRING"),
        ("integer", "INT"),
        ("bigint", "BIGINT"),
        ("float", "DOUBLE"),
        ("double", "DOUBLE"),
        ("binary", "BINARY"),
        ("boolean", "BOOLEAN"),
        ("timestamp", "TIMESTAMP_NTZ"),
        ("timestamptz", "TIMESTAMP"),
        ("datetime", "TIMESTAMP"),
    ],
)
def test_databricks_dialect_types(category: str, expected: str) -> None:
    """Databricks catalog configuration exposes native Delta Lake logical types and aliases."""
    config = get_dialect_config("databricks")
    assert config.get_optimal_type(category) == expected
    assert get_dialect_config("dbx") is config
    assert get_dialect_config("databricks_sql") is config
    assert config.parameter_style == "qmark"
    assert config.get_feature_flag("supports_time_travel") is True
    assert config.get_feature_flag("supports_returning") is False


def test_snowflake_composite_primary_and_unique_keys() -> None:
    """SHOW keys preserve catalog identity and composite column order."""
    from sqlspec.data_dictionary.dialects.snowflake import parse_snowflake_primary_or_unique_keys

    rows: list[dict[str, Any]] = [
        {
            "schema_name": "PUBLIC",
            "table_name": "ITEMS",
            "constraint_name": "PK_ITEMS",
            "column_name": "LINE",
            "key_sequence": 2,
        },
        {
            "SCHEMA_NAME": "PUBLIC",
            "TABLE_NAME": "ITEMS",
            "CONSTRAINT_NAME": "PK_ITEMS",
            "COLUMN_NAME": "ORDER_ID",
            "KEY_SEQUENCE": "1",
        },
    ]
    assert parse_snowflake_primary_or_unique_keys(rows) == [
        {
            "schema_name": "PUBLIC",
            "database_name": None,
            "table_name": "ITEMS",
            "constraint_name": "PK_ITEMS",
            "constraint_type": "PRIMARY KEY",
            "column_names": ["ORDER_ID", "LINE"],
            "columns": ["ORDER_ID", "LINE"],
        }
    ]
    unique = parse_snowflake_primary_or_unique_keys(rows, unique=True)
    assert unique[0]["constraint_type"] == "UNIQUE"
    assert parse_snowflake_primary_or_unique_keys(rows, table_name="OTHER") == []


def test_snowflake_imported_keys_order_and_referential_actions() -> None:
    """Foreign keys use fk_name and normalize actions without guessing unnamed keys."""
    from sqlspec.data_dictionary import ForeignKeyMetadata
    from sqlspec.data_dictionary.dialects.snowflake import parse_snowflake_imported_keys

    base: dict[str, Any] = {
        "fk_table_name": "LEDGER",
        "fk_schema_name": "FIN",
        "fk_name": "FK_LEDGER",
        "pk_name": "PK_ACCOUNTS",
        "pk_table_name": "ACCOUNTS",
        "pk_schema_name": "CORE",
        "delete_rule": "set_null",
        "update_rule": "NO ACTION",
    }
    rows: list[dict[str, Any]] = [
        {**base, "fk_column_name": "LINE_ID", "pk_column_name": "ID_2", "key_sequence": 2},
        {**base, "fk_column_name": "ACCT_ID", "pk_column_name": "ID_1", "key_sequence": "1"},
    ]
    assert parse_snowflake_imported_keys(rows) == [
        ForeignKeyMetadata(
            "LEDGER", "ACCT_ID", "ACCOUNTS", "ID_1", "FK_LEDGER", "FIN", "CORE", "SET NULL", "NO ACTION"
        ),
        ForeignKeyMetadata(
            "LEDGER", "LINE_ID", "ACCOUNTS", "ID_2", "FK_LEDGER", "FIN", "CORE", "SET NULL", "NO ACTION"
        ),
    ]
    unnamed = parse_snowflake_imported_keys([{**rows[0], "fk_name": ""}])
    assert unnamed[0].constraint_name is None
    assert parse_snowflake_imported_keys(rows, table_name="OTHER") == []


@pytest.mark.parametrize(
    ("identifier", "dialect", "expected"),
    [
        ("orders", "snowflake", "ORDERS"),
        ("MyTable", "sf", "MYTABLE"),
        ('"MyTable"', "snowflake", "MyTable"),
        ('  "My""Table"  ', "snowflake", 'My"Table'),
    ],
)
def test_snowflake_identifier_folding(identifier: str, dialect: str, expected: str) -> None:
    """Quoted identifiers retain exact case and escaped double quotes."""
    from sqlspec.utils.text import normalize_identifier

    assert normalize_identifier(identifier, dialect) == expected


def test_snowflake_key_parsers_handle_incomplete_catalog_rows() -> None:
    """Incomplete rows do not fabricate keys, and malformed ordinals remain stable."""
    from sqlspec.data_dictionary.dialects.snowflake import (
        parse_snowflake_imported_keys,
        parse_snowflake_primary_or_unique_keys,
    )

    assert parse_snowflake_imported_keys([{}, {"fk_table_name": "ORDERS"}]) == []
    rows: list[dict[str, Any]] = [
        {},
        {"table_name": "ORDERS", "column_name": "ID", "key_sequence": "unknown"},
        {"table_name": "ORDERS", "column_name": "ID", "key_sequence": None},
    ]
    assert parse_snowflake_primary_or_unique_keys(rows)[0]["column_names"] == ["ID"]


_SNOWFLAKE_ROWS = [
    {"schema_name": "PUBLIC", "table_name": "ORDERS", "column_name": "ID"},
    {"schema_name": "public", "table_name": "orders", "column_name": "id"},
    {"schema_name": "app", "table_name": "items", "column_name": "id"},
]


@pytest.mark.parametrize(
    ("schema_name", "schema_exact", "table_name", "table_exact", "expected"),
    [
        ("PUBLIC", False, "ORDERS", False, ["ID"]),
        ("APP", False, "ITEMS", False, ["id"]),
        ("public", True, "orders", True, ["id"]),
        ("APP", True, None, False, []),
        ("app", True, "ITEMS", True, []),
    ],
    ids=["exact-wins", "unique-case-insensitive", "quoted-exact", "quoted-schema-no-fold", "quoted-table-no-fold"],
)
def test_snowflake_catalog_rows_match_exact_then_unique_insensitive(
    schema_name: str, schema_exact: bool, table_name: str | None, table_exact: bool, expected: list[str]
) -> None:
    from sqlspec.data_dictionary.dialects.snowflake import match_snowflake_catalog_rows

    rows = match_snowflake_catalog_rows(
        _SNOWFLAKE_ROWS,
        schema_name=schema_name,
        schema_exact=schema_exact,
        table_name=table_name,
        table_exact=table_exact,
    )

    assert [row["column_name"] for row in rows] == expected


def test_snowflake_catalog_rows_reject_ambiguous_unquoted_names() -> None:
    from sqlspec.data_dictionary.dialects.snowflake import match_snowflake_catalog_rows
    from sqlspec.exceptions import AmbiguousIdentifierError

    with pytest.raises(AmbiguousIdentifierError):
        match_snowflake_catalog_rows(_SNOWFLAKE_ROWS, schema_name="Public", schema_exact=False)


@pytest.mark.parametrize(
    ("schema", "table", "expected"),
    [(None, None, (True, False)), ("app", "orders", (False, False)), ('"app"', '"Orders"', (True, True))],
)
def test_snowflake_scope_exactness_follows_quoting(
    schema: str | None, table: str | None, expected: tuple[bool, bool]
) -> None:
    from sqlspec.data_dictionary.dialects.snowflake import snowflake_scope_exactness

    assert snowflake_scope_exactness(schema, table) == expected
    if table is not None:
        assert snowflake_scope_exactness(None, f"{schema}.{table}") == expected


@pytest.mark.parametrize(
    ("schema", "table", "database", "expected"),
    [
        (None, None, None, "IN SCHEMA"),
        ("SALES", None, None, 'IN SCHEMA "SALES"'),
        ("SALES", None, "DB", 'IN SCHEMA "DB"."SALES"'),
        (None, None, "DB", 'IN DATABASE "DB"'),
        ("sales", "Orders", "DB", 'IN TABLE "DB"."sales"."Orders"'),
        (None, "Orders", None, 'IN TABLE "Orders"'),
    ],
)
def test_snowflake_show_scope_quotes_exact_names(
    schema: str | None, table: str | None, database: str | None, expected: str
) -> None:
    from sqlspec.data_dictionary.dialects.snowflake import format_snowflake_show_scope

    assert format_snowflake_show_scope(schema, table, database_name=database) == expected


def test_snowflake_show_scope_rejects_nul_names() -> None:
    from sqlspec.data_dictionary.dialects.snowflake import format_snowflake_show_scope
    from sqlspec.exceptions import SQLSpecError

    with pytest.raises(SQLSpecError, match="NUL"):
        format_snowflake_show_scope("sales", "orders\x00")


@pytest.mark.parametrize(("dialect", "class_name", "expected_dialect"), SHARED_DIALECT_BASE_CLASSES)
def test_shared_dialect_base_class_instantiation(dialect: str, class_name: str, expected_dialect: str) -> None:
    """Shared dialect base dictionary classes instantiate directly with the expected dialect attribute."""
    package = importlib.import_module(f"sqlspec.data_dictionary.dialects.{dialect}")
    cls = getattr(package, class_name)
    instance = cls()

    assert cls.dialect == expected_dialect
    assert instance.dialect == expected_dialect
    assert isinstance(instance, (SyncDataDictionaryBase, AsyncDataDictionaryBase))
    if dialect == "spanner":
        assert getattr(instance, "mode", None) == "googlesql"


def _require_driver_dep(driver_dep: str) -> None:
    try:
        importlib.import_module(driver_dep)
    except (ImportError, OSError) as exc:
        pytest.skip(f"optional driver dependency unavailable ({driver_dep}): {exc}")


@pytest.mark.parametrize(
    ("adapter_name", "adapter_class", "base_dialect", "base_class", "expected_dialect", "driver_dep"),
    ADAPTER_DICTIONARY_SUBCLASSES,
)
def test_adapter_dictionary_subclass_linkage(
    adapter_name: str,
    adapter_class: str,
    base_dialect: str,
    base_class: str,
    expected_dialect: str,
    driver_dep: str | None,
) -> None:
    """Adapter data dictionaries subclass their shared dialect base without aliasing it."""
    if driver_dep is not None:
        _require_driver_dep(driver_dep)

    adapter_module = importlib.import_module(f"sqlspec.adapters.{adapter_name}.data_dictionary")
    base_module = importlib.import_module(f"sqlspec.data_dictionary.dialects.{base_dialect}.dictionary")
    adapter_cls = getattr(adapter_module, adapter_class)
    shared_base = getattr(base_module, base_class)
    instance = adapter_cls()

    assert issubclass(adapter_cls, shared_base)
    assert adapter_cls is not shared_base
    assert isinstance(instance, (SyncDataDictionaryBase, AsyncDataDictionaryBase))
    assert adapter_cls.dialect == expected_dialect
    assert instance.dialect == expected_dialect


@pytest.mark.parametrize(("adapter_name", "adapter_class", "driver_dep"), MULTI_DIALECT_ADAPTER_DICTIONARIES)
def test_multi_dialect_adapter_dictionaries_stay_independent(
    adapter_name: str, adapter_class: str, driver_dep: str
) -> None:
    """Multi-dialect dispatchers inherit directly from SyncDataDictionaryBase without single-dialect bases."""
    _require_driver_dep(driver_dep)

    adapter_module = importlib.import_module(f"sqlspec.adapters.{adapter_name}.data_dictionary")
    adapter_cls = getattr(adapter_module, adapter_class)
    shared_bases = tuple(
        getattr(importlib.import_module(f"sqlspec.data_dictionary.dialects.{dialect}.dictionary"), class_name)
        for dialect, class_name, _ in SHARED_DIALECT_BASE_CLASSES
    )

    assert issubclass(adapter_cls, SyncDataDictionaryBase)
    assert adapter_cls.__bases__ == (SyncDataDictionaryBase,)
    assert not issubclass(adapter_cls, shared_bases)


@pytest.mark.parametrize(("adapter_name", "expected_all", "driver_dep"), ADAPTER_DICTIONARY_EXPORTS)
def test_adapter_dictionary_exports(adapter_name: str, expected_all: tuple[str, ...], driver_dep: str | None) -> None:
    """Adapter data_dictionary modules preserve their exact public __all__ exports."""
    if driver_dep is not None:
        _require_driver_dep(driver_dep)

    adapter_module = importlib.import_module(f"sqlspec.adapters.{adapter_name}.data_dictionary")

    assert adapter_module.__all__ == expected_all
    assert all(hasattr(adapter_module, export_name) for export_name in expected_all)


@pytest.mark.parametrize(
    ("cls_name", "is_async"), [("OracleSyncDataDictionary", False), ("OracleAsyncDataDictionary", True)]
)
async def test_oracle_get_columns_binds_null_table_name_for_schema_scope(cls_name: str, is_async: bool) -> None:
    """Oracle get_columns(table=None) binds table_name=None for the by_schema catalog query."""
    from unittest.mock import AsyncMock, Mock

    oracle_module = importlib.import_module("sqlspec.data_dictionary.dialects.oracle.dictionary")
    dictionary = getattr(oracle_module, cls_name)()
    driver = Mock(select=AsyncMock(return_value=[]) if is_async else Mock(return_value=[]))

    pending = dictionary.get_columns(driver, table=None, schema="HR")
    result = await pending if is_async else pending

    assert result == []
    call_kwargs = driver.select.call_args.kwargs
    assert call_kwargs["schema_name"] == "HR"
    assert "table_name" in call_kwargs
    assert call_kwargs["table_name"] is None


@pytest.mark.parametrize(
    ("domain", "query_name", "required_fragments", "forbidden_fragments"),
    [
        (
            "grants",
            "by_schema",
            ("table_schema AS schema_name", "WHERE table_schema = COALESCE(:schema_name, USER)"),
            ("owner AS schema_name", "WHERE owner ="),
        ),
        ("indexes", "by_schema", ("AS is_unique", "AS is_primary", "all_constraints c"), ()),
        (
            "foreign_keys",
            "by_schema",
            ("c.delete_rule AS on_delete", "ORDER BY c.owner, c.table_name, c.constraint_name, cc.position"),
            (),
        ),
        (
            "foreign_keys",
            "by_table",
            ("c.delete_rule AS on_delete", "ORDER BY c.owner, c.table_name, c.constraint_name, cc.position"),
            (),
        ),
    ],
)
def test_oracle_catalog_sql_contracts(
    domain: str, query_name: str, required_fragments: tuple[str, ...], forbidden_fragments: tuple[str, ...]
) -> None:
    """Oracle grants, indexes, and foreign_keys catalog queries project valid columns and deterministic order."""
    from sqlspec.data_dictionary import DataDictionaryLoader

    sql_text = DataDictionaryLoader().get_domain_query_text("oracle", domain, query_name) or ""

    assert sql_text
    assert all(fragment in sql_text for fragment in required_fragments)
    assert all(fragment not in sql_text for fragment in forbidden_fragments)
