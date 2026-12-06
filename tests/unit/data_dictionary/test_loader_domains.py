"""Unit tests for namespaced data-dictionary query loading."""

import pytest

from sqlspec.core import SQL, ParameterValidator
from sqlspec.data_dictionary import (
    DataDictionaryLoader,
    MetadataQuery,
    MetadataRisk,
    MetadataSource,
    MetadataSupport,
    VersionInfo,
    get_dialect_config,
)
from sqlspec.data_dictionary.dialects.databricks import DATABRICKS_CONFIG
from sqlspec.exceptions import SQLBuilderError
from sqlspec.storage._staging_sql import build_create_table_from_arrow_schema
from sqlspec.utils.arrow_helpers import sql_type_from_arrow_type


def test_domain_query_lookup() -> None:
    """Domain query lookup resolves dialect aliases to direct domain paths."""
    loader = DataDictionaryLoader()

    query = loader.get_domain_query("postgresql", "objects", "by_schema")

    assert isinstance(query, MetadataQuery)
    assert query.dialect == "postgres"
    assert query.domain == "objects"
    assert query.name == "by_schema"
    assert query.mode is None
    assert query.is_supported is True
    assert query.capability.support == MetadataSupport.SUPPORTED
    assert isinstance(query.sql, SQL)
    assert query.query_text is not None
    assert "pg_catalog.pg_class" in query.query_text
    assert loader.get_domain_query_text("postgres", "objects", "by_schema") == query.query_text


def test_missing_domain_returns_unsupported_status() -> None:
    """Missing domain query files report unsupported instead of false-empty metadata."""
    loader = DataDictionaryLoader()

    query = loader.get_domain_query("postgres", "policies", "by_schema")

    assert query.is_supported is False
    assert query.sql is None
    assert query.query_text is None
    assert query.capability.support == MetadataSupport.UNSUPPORTED
    assert query.capability.source == MetadataSource.UNKNOWN
    assert query.capability.warnings == ("No data-dictionary query found for postgres/policies/by_schema",)


def test_dialect_mode_dispatch() -> None:
    """Server products with multiple SQL modes can dispatch distinct packs."""
    loader = DataDictionaryLoader()

    googlesql = loader.get_domain_query("spanner", "objects", "by_schema", mode="googlesql")
    postgresql = loader.get_domain_query("spanner", "objects", "by_schema", mode="postgresql")

    assert googlesql.is_supported is True
    assert postgresql.is_supported is True
    assert googlesql.dialect == "spanner"
    assert googlesql.mode == "googlesql"
    assert postgresql.mode == "postgresql"
    assert googlesql.query_text is not None
    assert postgresql.query_text is not None
    assert googlesql.query_text != postgresql.query_text
    assert "INFORMATION_SCHEMA.TABLES" in googlesql.query_text
    assert "information_schema.tables" in postgresql.query_text


def test_version_and_feature_gates_return_unsupported_status() -> None:
    """Version and feature gates are reported through the query capability."""
    loader = DataDictionaryLoader()

    query = loader.get_domain_query(
        "postgres",
        "objects",
        "by_schema",
        version=VersionInfo(8, 3, 0),
        required_features=("supports_window_functions",),
    )

    assert query.is_supported is False
    assert query.sql is None
    assert query.capability.support == MetadataSupport.UNSUPPORTED
    assert query.capability.risks == (MetadataRisk.VERSION_GATED,)
    assert query.capability.warnings == ("postgres/objects/by_schema requires supports_window_functions >= 8.4.0",)


def test_domain_query_batch_lookup_reuses_domain_results() -> None:
    """Batch lookup returns one structured result per requested query name."""
    loader = DataDictionaryLoader()

    queries = loader.get_domain_queries("postgres", "objects", ("by_schema", "missing"))

    assert tuple(queries) == ("by_schema", "missing")
    assert queries["by_schema"].is_supported is True
    assert queries["missing"].is_supported is False


def test_snowflake_catalog_domains_load_with_named_parameter_contracts() -> None:
    """Snowflake SQL catalog packs resolve the complete public reflection surface."""
    loader = DataDictionaryLoader()
    expected = {
        ("version", "current"): set(),
        ("schemas", "list"): set(),
        ("tables", "by_schema"): {"schema_name"},
        ("tables", "by_table"): {"schema_name", "table_name"},
        ("columns", "by_schema"): {"schema_name"},
        ("columns", "by_table"): {"schema_name", "table_name"},
        ("views", "by_schema"): {"schema_name"},
        ("objects", "by_schema"): {"schema_name"},
        ("constraints", "by_table"): {"schema_name", "table_name"},
        ("foreign_keys", "by_table"): set(),
        ("ddl", "by_object"): {"object_type", "object_name"},
        ("sequences", "by_name"): {"schema_name", "sequence_name"},
        ("routines", "by_schema"): {"schema_name"},
    }
    for (domain, operation), parameters in expected.items():
        query = loader.get_domain_query("sf", domain, operation)
        assert query.is_supported is True
        assert query.capability.source == MetadataSource.CATALOG
        assert isinstance(query.sql, SQL)
        extracted = ParameterValidator().extract_parameters(query.sql.raw_sql, dialect="snowflake")
        assert {parameter.name for parameter in extracted} == parameters
    version_query = loader.get_domain_query_text("snowflake", "version", "current")
    assert isinstance(version_query, str)
    assert version_query.strip() == 'SELECT CURRENT_VERSION() AS "version";'
    foreign_keys_query = loader.get_domain_query_text("snowflake", "foreign_keys", "by_table")
    assert isinstance(foreign_keys_query, str)
    assert (
        foreign_keys_query.format(scope_clause='IN TABLE "PUBLIC"."ORDERS"').strip()
        == 'SHOW IMPORTED KEYS IN TABLE "PUBLIC"."ORDERS";'
    )


@pytest.mark.parametrize("alias", ["databricks", "dbx", "databricks_sql"])
def test_databricks_dialect_aliases_resolve_to_config(alias: str) -> None:
    """Databricks canonical name and aliases resolve to DATABRICKS_CONFIG."""
    assert get_dialect_config(alias) is DATABRICKS_CONFIG


@pytest.mark.parametrize("alias", ["dbx", "databricks_sql"])
def test_databricks_catalog_domains_load_with_named_parameter_contracts(alias: str) -> None:
    """Databricks SQL catalog packs resolve all nine domains with exact named parameters."""
    loader = DataDictionaryLoader()
    expected = {
        ("version", "current"): set(),
        ("schemas", "list"): {"catalog_name"},
        ("schemas", "current"): set(),
        ("tables", "by_schema"): {"catalog_name", "schema_name"},
        ("tables", "by_table"): {"catalog_name", "schema_name", "table_name"},
        ("columns", "by_schema"): {"catalog_name", "schema_name"},
        ("columns", "by_table"): {"catalog_name", "schema_name", "table_name"},
        ("constraints", "by_schema"): {"catalog_name", "schema_name"},
        ("constraints", "by_table"): {"catalog_name", "schema_name", "table_name"},
        ("foreign_keys", "by_schema"): {"catalog_name", "schema_name"},
        ("foreign_keys", "by_table"): {"catalog_name", "schema_name", "table_name"},
        ("objects", "by_schema"): {"catalog_name", "schema_name"},
        ("views", "by_schema"): {"catalog_name", "schema_name"},
        ("views", "by_name"): {"catalog_name", "schema_name", "view_name"},
        ("routines", "by_schema"): {"catalog_name", "schema_name"},
        ("routines", "by_name"): {"catalog_name", "schema_name", "routine_name"},
    }
    for (domain, operation), parameters in expected.items():
        query = loader.get_domain_query(alias, domain, operation)
        assert query.is_supported is True
        assert query.dialect == "databricks"
        assert query.capability.support == MetadataSupport.SUPPORTED
        assert query.capability.source == MetadataSource.CATALOG
        assert isinstance(query.sql, SQL)
        extracted = ParameterValidator().extract_parameters(query.sql.raw_sql, dialect="databricks")
        assert {parameter.name for parameter in extracted} == parameters


@pytest.mark.parametrize(
    ("type_factory", "expected_sql"),
    [
        ("string", "STRING"),
        ("float64", "DOUBLE"),
        ("timestamp_naive", "TIMESTAMP_NTZ"),
        ("timestamp_aware", "TIMESTAMP"),
        ("decimal128", "DECIMAL(18, 2)"),
        ("binary", "BINARY"),
        ("boolean", "BOOLEAN"),
    ],
)
def test_databricks_arrow_type_mapping_emits_delta_sql_types(type_factory: str, expected_sql: str) -> None:
    """PyArrow types map to native Databricks Delta Lake SQL column types."""
    pa = pytest.importorskip("pyarrow")
    factories = {
        "string": lambda: pa.string(),
        "float64": lambda: pa.float64(),
        "timestamp_naive": lambda: pa.timestamp("us"),
        "timestamp_aware": lambda: pa.timestamp("us", tz="UTC"),
        "decimal128": lambda: pa.decimal128(18, 2),
        "binary": lambda: pa.binary(),
        "boolean": lambda: pa.bool_(),
    }
    assert sql_type_from_arrow_type(factories[type_factory](), dialect="databricks") == expected_sql


def test_databricks_arrow_decimal_precision_overflow_raises() -> None:
    """Decimal precision above 38 raises SQLBuilderError for Databricks."""
    pa = pytest.importorskip("pyarrow")
    with pytest.raises(SQLBuilderError, match="38"):
        sql_type_from_arrow_type(pa.decimal256(40, 2), dialect="databricks")


def test_databricks_create_table_from_arrow_schema_uses_delta_types() -> None:
    """CREATE TABLE generation for Databricks emits native Delta Lake column types."""
    pa = pytest.importorskip("pyarrow")
    schema = pa.schema([
        pa.field("name", pa.string()),
        pa.field("score", pa.float64()),
        pa.field("created_naive", pa.timestamp("us")),
        pa.field("created_utc", pa.timestamp("us", tz="UTC")),
        pa.field("amount", pa.decimal128(18, 2)),
        pa.field("payload", pa.binary()),
        pa.field("active", pa.bool_()),
    ])

    ddl = build_create_table_from_arrow_schema("prod.analytics.events", schema, dialect="databricks")

    assert "prod.analytics.events" in ddl
    assert "name STRING" in ddl
    assert "score DOUBLE" in ddl
    assert "created_naive TIMESTAMP_NTZ" in ddl
    assert "created_utc TIMESTAMP" in ddl
    assert "amount DECIMAL(18, 2)" in ddl
    assert "payload BINARY" in ddl
    assert "active BOOLEAN" in ddl
