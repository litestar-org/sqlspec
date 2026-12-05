"""Unit tests for Databricks Unity Catalog core SQL files (version, schemas, tables)."""

from pathlib import Path

import pytest
import sqlglot

from sqlspec.core.parameters import ParameterValidator
from sqlspec.loader import SQLFileLoader

DATABRICKS_SQL_DIR = (
    Path(__file__).resolve().parents[3] / "sqlspec" / "data_dictionary" / "dialects" / "databricks" / "sql"
)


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
