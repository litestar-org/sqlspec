"""Unit tests for Databricks Unity Catalog objects, views, and routines SQL files."""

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
