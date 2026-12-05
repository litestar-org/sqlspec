"""Unit tests for Databricks Unity Catalog columns, constraints, and foreign_keys SQL files."""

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
