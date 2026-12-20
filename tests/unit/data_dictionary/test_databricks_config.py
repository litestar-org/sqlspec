"""Unit tests for Databricks dialect config, identifier helpers, and row parsers."""

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import sqlglot

from sqlspec.core.parameters import ParameterValidator
from sqlspec.data_dictionary import ForeignKeyMetadata, get_dialect_config
from sqlspec.data_dictionary.dialects import databricks as databricks_dialect
from sqlspec.data_dictionary.dialects.databricks import (
    DATABRICKS_CONFIG,
    DATABRICKS_FEATURE_FLAGS,
    DATABRICKS_FEATURE_VERSIONS,
    DATABRICKS_TYPE_MAPPINGS,
    DATABRICKS_VERSION_PATTERN,
    format_databricks_identifier,
    parse_databricks_catalog_scope,
    parse_databricks_constraints,
    parse_databricks_describe_columns,
    parse_databricks_foreign_keys,
    parse_databricks_show_tables,
    quote_databricks_identifier,
)
from sqlspec.exceptions import SQLSpecError
from sqlspec.loader import SQLFileLoader


@pytest.mark.parametrize(
    ("type_category", "expected_sql_type"),
    [
        ("array", "ARRAY"),
        ("bigint", "BIGINT"),
        ("binary", "BINARY"),
        ("blob", "BINARY"),
        ("boolean", "BOOLEAN"),
        ("date", "DATE"),
        ("datetime", "TIMESTAMP"),
        ("decimal", "DECIMAL"),
        ("double", "DOUBLE"),
        ("float", "DOUBLE"),
        ("integer", "INT"),
        ("json", "STRING"),
        ("map", "MAP"),
        ("numeric", "DECIMAL"),
        ("smallint", "SMALLINT"),
        ("struct", "STRUCT"),
        ("text", "STRING"),
        ("time", "STRING"),
        ("timestamp", "TIMESTAMP_NTZ"),
        ("timestamptz", "TIMESTAMP"),
        ("uuid", "STRING"),
        ("varchar", "STRING"),
    ],
)
def test_databricks_type_mappings(type_category: str, expected_sql_type: str) -> None:
    """Verify Databricks logical type categories map to Delta Lake SQL types."""
    assert DATABRICKS_TYPE_MAPPINGS[type_category] == expected_sql_type
    assert DATABRICKS_CONFIG.get_optimal_type(type_category) == expected_sql_type
    assert get_dialect_config("databricks").get_optimal_type(type_category) == expected_sql_type


@pytest.mark.parametrize(
    ("feature_name", "expected"),
    [
        ("supports_arrays", True),
        ("supports_clustering", True),
        ("supports_cte", True),
        ("supports_for_update", False),
        ("supports_generated_columns", True),
        ("supports_geography", False),
        ("supports_json", True),
        ("supports_maps", True),
        ("supports_merge", True),
        ("supports_on_conflict", False),
        ("supports_partitioning", True),
        ("supports_prepared_statements", True),
        ("supports_returning", False),
        ("supports_roles", True),
        ("supports_schemas", True),
        ("supports_sequences", False),
        ("supports_skip_locked", False),
        ("supports_structs", True),
        ("supports_time_travel", True),
        ("supports_transactional_ddl", False),
        ("supports_transactions", False),
        ("supports_update_from", False),
        ("supports_upsert", True),
        ("supports_uuid", False),
        ("supports_vectors", False),
        ("supports_window_functions", True),
    ],
)
def test_databricks_feature_flags(feature_name: str, expected: bool) -> None:
    """Verify static Databricks dialect feature flags and config metadata."""
    feature_flags = dict(DATABRICKS_FEATURE_FLAGS)
    assert feature_flags[feature_name] is expected
    assert DATABRICKS_CONFIG.get_feature_flag(feature_name) is expected
    assert DATABRICKS_FEATURE_VERSIONS == {}
    assert DATABRICKS_CONFIG.name == "databricks"
    assert DATABRICKS_CONFIG.parameter_style == "qmark"


@pytest.mark.parametrize(
    ("version_text", "expected_groups"),
    [("15.4", ("15", "4", None)), ("15.4.0", ("15", "4", "0")), ("DBR 16.2.1-photon", ("16", "2", "1"))],
)
def test_databricks_version_pattern(version_text: str, expected_groups: tuple[str, str, str | None]) -> None:
    """Verify Databricks Runtime version pattern extraction."""
    match = DATABRICKS_VERSION_PATTERN.search(version_text)
    assert match is not None
    assert match.groups() == expected_groups


@pytest.mark.parametrize(
    ("raw_name", "expected"), [("orders", "`orders`"), ("raw`tbl", "`raw``tbl`"), ("my table", "`my table`")]
)
def test_quote_databricks_identifier_valid(raw_name: str, expected: str) -> None:
    """Quote single Databricks identifiers with doubled-backtick escaping."""
    assert quote_databricks_identifier(raw_name) == expected


@pytest.mark.parametrize("bad_name", ["", "   ", "bad\x00name", "\x00"])
def test_quote_databricks_identifier_rejects_invalid(bad_name: str) -> None:
    """Reject blank or NUL-containing single identifiers."""
    with pytest.raises(SQLSpecError):
        quote_databricks_identifier(bad_name)


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("orders", "`orders`"),
        ("analytics.orders", "`analytics`.`orders`"),
        ("main.analytics.orders", "`main`.`analytics`.`orders`"),
        ("`Main`.`Sales`.`Raw``Tbl`", "`Main`.`Sales`.`Raw``Tbl`"),
        ("`my.catalog`.`my.schema`.`my.table`", "`my.catalog`.`my.schema`.`my.table`"),
    ],
)
def test_format_databricks_identifier_valid(identifier: str, expected: str) -> None:
    """Format 1-, 2-, and 3-part Databricks identifiers with backtick quoting."""
    assert format_databricks_identifier(identifier) == expected


@pytest.mark.parametrize(
    "bad_identifier",
    [
        "",
        "   ",
        "bad\x00name",
        ".orders",
        "orders.",
        "main..orders",
        "main. .orders",
        "a.b.c.d",
        "`unclosed",
        "``",
        "`   `",
        "main.`a`b",
        "a`b.c",
    ],
)
def test_format_databricks_identifier_rejects_invalid(bad_identifier: str) -> None:
    """Reject malformed, empty, NUL, or over-qualified Databricks identifiers."""
    with pytest.raises(SQLSpecError):
        format_databricks_identifier(bad_identifier)


@pytest.mark.parametrize(
    ("schema", "table", "expected"),
    [
        (None, None, (None, None, None)),
        ("Analytics", None, (None, "analytics", None)),
        ("Main.Analytics", "Events", ("main", "analytics", "events")),
        ("main.analytics", "prod.raw.clicks", ("prod", "raw", "clicks")),
        ("main.analytics", "raw.clicks", ("main", "raw", "clicks")),
        ("`Main`.Analytics", "`Raw``Tbl`", ("Main", "analytics", "Raw`Tbl")),
        (None, "`Prod`.`Sales`.`Orders`", ("Prod", "Sales", "Orders")),
    ],
)
def test_parse_databricks_catalog_scope(
    schema: str | None, table: str | None, expected: tuple[str | None, str | None, str | None]
) -> None:
    """Resolve catalog, schema, and table scope with table precedence and folding."""
    assert parse_databricks_catalog_scope(schema, table) == expected


@pytest.mark.parametrize(
    ("schema", "table"),
    [("a.b.c", None), (None, "a.b.c.d"), ("a.", None), (None, ".b"), ("", "orders"), ("main", "bad\x00tbl")],
)
def test_parse_databricks_catalog_scope_rejects_invalid(schema: str | None, table: str | None) -> None:
    """Reject over-qualified or malformed schema/table scope arguments."""
    with pytest.raises(SQLSpecError):
        parse_databricks_catalog_scope(schema, table)


def test_parse_databricks_show_tables_filters_temp_and_maps_fields() -> None:
    """Parse SHOW TABLES rows while skipping temporary views and blank names."""
    rows: list[dict[str, Any]] = [
        {"database": "analytics", "tableName": "orders", "isTemporary": False},
        {"namespace": "analytics", "tableName": "temp_view", "isTemporary": True},
        {"database": "analytics", "tableName": "temp_str", "isTemporary": "true"},
        {"database": "", "tableName": "fallback_tbl", "isTemporary": "false"},
        {"database": "analytics", "tableName": "", "isTemporary": False},
    ]

    parsed = parse_databricks_show_tables(rows, catalog_name="main", schema_name="default")

    assert parsed == [
        {
            "table_catalog": "main",
            "schema_name": "analytics",
            "table_schema": "analytics",
            "table_name": "orders",
            "table_type": "TABLE",
            "dependency_level": 0,
            "level": 0,
        },
        {
            "table_catalog": "main",
            "schema_name": "default",
            "table_schema": "default",
            "table_name": "fallback_tbl",
            "table_type": "TABLE",
            "dependency_level": 0,
            "level": 0,
        },
    ]


def test_parse_databricks_describe_columns_stops_at_section_header() -> None:
    """Parse DESCRIBE TABLE columns until the first blank row or metadata header."""
    rows: list[dict[str, Any]] = [
        {"col_name": "id", "data_type": "bigint", "comment": "primary key"},
        {"COL_NAME": "payload", "DATA_TYPE": "string", "COMMENT": ""},
        {"col_name": "# Partition Information", "data_type": "", "comment": ""},
        {"col_name": "dt", "data_type": "date", "comment": "partition col"},
    ]

    parsed = parse_databricks_describe_columns(rows, catalog_name="main", schema_name="analytics", table_name="events")

    assert parsed == [
        {
            "schema_name": "analytics",
            "table_name": "events",
            "column_name": "id",
            "data_type": "bigint",
            "is_nullable": None,
            "ordinal_position": 1,
            "column_comment": "primary key",
        },
        {
            "schema_name": "analytics",
            "table_name": "events",
            "column_name": "payload",
            "data_type": "string",
            "is_nullable": None,
            "ordinal_position": 2,
            "column_comment": None,
        },
    ]


def test_parse_databricks_constraints_groups_and_orders_composite_columns() -> None:
    """Group multi-column constraints in ascending ordinal_position order."""
    rows: list[dict[str, Any]] = [
        {
            "CATALOG_NAME": "main",
            "SCHEMA_NAME": "analytics",
            "TABLE_NAME": "order_items",
            "CONSTRAINT_NAME": "pk_order_items",
            "CONSTRAINT_TYPE": "PRIMARY KEY",
            "COLUMN_NAME": "line_no",
            "ORDINAL_POSITION": 2,
            "IS_DEFERRABLE": "NO",
            "INITIALLY_DEFERRED": "NO",
            "ENFORCED": "NO",
        },
        {
            "catalog_name": "main",
            "schema_name": "analytics",
            "table_name": "order_items",
            "constraint_name": "pk_order_items",
            "constraint_type": "PRIMARY KEY",
            "column_name": "order_id",
            "ordinal_position": 1,
            "is_deferrable": "NO",
            "initially_deferred": "NO",
            "enforced": "NO",
        },
        {
            "catalog_name": "main",
            "schema_name": "analytics",
            "table_name": "order_items",
            "constraint_name": "fk_order_items_orders",
            "constraint_type": "FOREIGN KEY",
            "column_name": "order_id",
            "ordinal_position": 1,
            "referenced_catalog": "main",
            "referenced_schema": "analytics",
            "referenced_constraint_name": "pk_orders",
            "update_rule": "no_action",
            "delete_rule": "cascade",
        },
        {"table_name": "", "constraint_name": "ignored", "constraint_type": "CHECK"},
    ]

    parsed = parse_databricks_constraints(rows)

    assert len(parsed) == 2
    assert parsed[0]["constraint_name"] == "pk_order_items"
    assert parsed[0]["column_names"] == ["order_id", "line_no"]
    assert parsed[0]["columns"] == ["order_id", "line_no"]
    assert parsed[1]["constraint_name"] == "fk_order_items_orders"
    assert parsed[1]["update_rule"] == "NO ACTION"
    assert parsed[1]["delete_rule"] == "CASCADE"


def test_parse_databricks_foreign_keys_orders_and_omits_incomplete_rows() -> None:
    """Order composite foreign key rows by constraint and ordinal and drop incomplete rows."""
    rows: list[dict[str, Any]] = [
        {
            "CATALOG_NAME": "main",
            "SCHEMA_NAME": "analytics",
            "TABLE_NAME": "order_items",
            "COLUMN_NAME": "line_id",
            "REFERENCED_SCHEMA": "analytics",
            "REFERENCED_TABLE": "orders",
            "REFERENCED_COLUMN": "line_id",
            "CONSTRAINT_NAME": "fk_orders",
            "ORDINAL_POSITION": 2,
            "UPDATE_RULE": "NO_ACTION",
            "DELETE_RULE": "CASCADE",
        },
        {
            "catalog_name": "main",
            "schema_name": "analytics",
            "table_name": "order_items",
            "column_name": "order_id",
            "referenced_schema": "analytics",
            "referenced_table": "orders",
            "referenced_column": "id",
            "constraint_name": "fk_orders",
            "ordinal_position": 1,
            "update_rule": "NO_ACTION",
            "delete_rule": "CASCADE",
        },
        {
            "catalog_name": "main",
            "schema_name": "analytics",
            "table_name": "order_items",
            "column_name": "orphan_col",
            "referenced_table": "",
            "referenced_column": "id",
            "constraint_name": "fk_incomplete",
            "ordinal_position": 1,
        },
    ]

    parsed = parse_databricks_foreign_keys(rows)

    assert parsed == [
        ForeignKeyMetadata(
            table_name="order_items",
            column_name="order_id",
            referenced_table="orders",
            referenced_column="id",
            constraint_name="fk_orders",
            schema="analytics",
            referenced_schema="analytics",
            on_delete="CASCADE",
            on_update="NO ACTION",
        ),
        ForeignKeyMetadata(
            table_name="order_items",
            column_name="line_id",
            referenced_table="orders",
            referenced_column="line_id",
            constraint_name="fk_orders",
            schema="analytics",
            referenced_schema="analytics",
            on_delete="CASCADE",
            on_update="NO ACTION",
        ),
    ]


def test_databricks_package_lazy_init_and_ast_isolation() -> None:
    """Keep DatabricksSyncDataDictionary lazy and avoid sqlspec.adapters imports."""
    repo_root = Path(__file__).resolve().parents[3]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    script = """
import importlib
import sys

pkg = importlib.import_module("sqlspec.data_dictionary.dialects.databricks")
assert "sqlspec.data_dictionary.dialects.databricks.dictionary" not in sys.modules
assert "DatabricksSyncDataDictionary" in pkg.__all__
assert "DatabricksSyncDataDictionary" in dir(pkg)
assert "sqlspec.data_dictionary.dialects.databricks.dictionary" not in sys.modules
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout
    assert "DatabricksSyncDataDictionary" in databricks_dialect.__all__
    assert "DatabricksSyncDataDictionary" in dir(databricks_dialect)
    with pytest.raises(AttributeError):
        getattr(databricks_dialect, "DoesNotExist")


DATABRICKS_SQL_DIR = (
    Path(__file__).resolve().parents[3] / "sqlspec" / "data_dictionary" / "dialects" / "databricks" / "sql"
)


@pytest.mark.parametrize(
    ("filename", "query_name", "expected_params", "expected_fragments"),
    [
        (
            "columns.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            (
                "WITH pk_cols AS",
                "system.information_schema.columns c",
                "COALESCE(c.full_data_type, c.data_type) AS data_type",
                "AS is_primary",
                "AS is_generated",
                "c.partition_index",
                "column_comment",
            ),
        ),
        (
            "columns.sql",
            "by_table",
            {"catalog_name", "schema_name", "table_name"},
            (
                "WITH pk_cols AS",
                "system.information_schema.columns c",
                "LOWER(c.table_name) = LOWER(:table_name)",
                "AS is_primary",
                "is_identity",
            ),
        ),
        (
            "constraints.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            (
                "system.information_schema.table_constraints",
                "system.information_schema.key_column_usage",
                "AND tc.table_catalog = kcu.table_catalog",
                "AND tc.table_schema = kcu.table_schema",
                "system.information_schema.referential_constraints",
                "referenced_constraint_name",
            ),
        ),
        (
            "constraints.sql",
            "by_table",
            {"catalog_name", "schema_name", "table_name"},
            (
                "system.information_schema.table_constraints",
                "AND tc.table_catalog = kcu.table_catalog",
                "AND tc.table_schema = kcu.table_schema",
                "LOWER(tc.table_name) = LOWER(:table_name)",
            ),
        ),
        (
            "foreign_keys.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            (
                "system.information_schema.referential_constraints",
                "system.information_schema.key_column_usage fk",
                "system.information_schema.key_column_usage pk",
                "referenced_table",
                "referenced_column",
            ),
        ),
        (
            "foreign_keys.sql",
            "by_table",
            {"catalog_name", "schema_name", "table_name"},
            (
                "COALESCE(fk.position_in_unique_constraint, fk.ordinal_position) = pk.ordinal_position",
                "LOWER(fk.table_name) = LOWER(:table_name)",
            ),
        ),
    ],
)
def test_databricks_columns_and_constraints_sql_queries(
    filename: str, query_name: str, expected_params: set[str], expected_fragments: tuple[str, ...]
) -> None:
    """Load, parse under SQLGlot databricks dialect, and verify named parameter contracts."""
    loader = SQLFileLoader()
    loader.load_sql(DATABRICKS_SQL_DIR / filename)

    statement = loader.get_sql(query_name)
    parsed = sqlglot.parse_one(statement.raw_sql, read="databricks")
    extracted = ParameterValidator().extract_parameters(statement.raw_sql, dialect="databricks")

    assert parsed is not None
    assert {parameter.name for parameter in extracted} == expected_params
    for fragment in expected_fragments:
        assert fragment in statement.raw_sql


@pytest.mark.parametrize(
    ("filename", "query_name", "expected_params", "expected_fragments"),
    [
        ("version.sql", "current", set(), ("current_version().dbr_version", "AS version")),
        (
            "schemas.sql",
            "list",
            {"catalog_name"},
            ("system.information_schema.schemata", "information_schema", "owner_name"),
        ),
        ("schemas.sql", "current", set(), ("current_catalog()", "current_schema()")),
        (
            "tables.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            ("system.information_schema.tables", "STREAMING_TABLE", "dependency_level"),
        ),
        (
            "tables.sql",
            "by_table",
            {"catalog_name", "schema_name", "table_name"},
            ("system.information_schema.tables", "LOWER(table_name) = LOWER(:table_name)"),
        ),
    ],
)
def test_databricks_core_sql_queries_parse_and_extract_parameters(
    filename: str, query_name: str, expected_params: set[str], expected_fragments: tuple[str, ...]
) -> None:
    """Load, parse under SQLGlot databricks dialect, and validate parameter contracts."""
    loader = SQLFileLoader()
    loader.load_sql(DATABRICKS_SQL_DIR / filename)

    statement = loader.get_sql(query_name)
    parsed = sqlglot.parse_one(statement.raw_sql, read="databricks")
    extracted = ParameterValidator().extract_parameters(statement.raw_sql, dialect="databricks")

    assert parsed is not None
    assert {parameter.name for parameter in extracted} == expected_params
    for fragment in expected_fragments:
        assert fragment in statement.raw_sql


@pytest.mark.parametrize(
    ("filename", "query_name", "expected_params", "expected_fragments"),
    [
        (
            "objects.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            ("system.information_schema.tables", "object_name", "object_type", "owner_name"),
        ),
        (
            "views.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            ("system.information_schema.views", "view_name", "view_definition AS definition", "is_updatable"),
        ),
        (
            "views.sql",
            "by_name",
            {"catalog_name", "schema_name", "view_name"},
            ("system.information_schema.views", "LOWER(table_name) = LOWER(:view_name)"),
        ),
        (
            "routines.sql",
            "by_schema",
            {"catalog_name", "schema_name"},
            ("system.information_schema.routines", "routine_name", "routine_definition", "owner_name"),
        ),
        (
            "routines.sql",
            "by_name",
            {"catalog_name", "schema_name", "routine_name"},
            ("system.information_schema.routines", "LOWER(routine_name) = LOWER(:routine_name)"),
        ),
    ],
)
def test_databricks_objects_views_routines_sql_queries(
    filename: str, query_name: str, expected_params: set[str], expected_fragments: tuple[str, ...]
) -> None:
    """Load, parse under SQLGlot databricks dialect, and verify named parameter contracts."""
    loader = SQLFileLoader()
    loader.load_sql(DATABRICKS_SQL_DIR / filename)

    statement = loader.get_sql(query_name)
    parsed = sqlglot.parse_one(statement.raw_sql, read="databricks")
    extracted = ParameterValidator().extract_parameters(statement.raw_sql, dialect="databricks")

    assert parsed is not None
    assert {parameter.name for parameter in extracted} == expected_params
    for fragment in expected_fragments:
        assert fragment in statement.raw_sql
