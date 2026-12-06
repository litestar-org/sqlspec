"""Integration tests for SQL Server default schema introspection."""

from typing import Any, cast
from uuid import uuid4

import pytest

from sqlspec.adapters.mssql_python import MssqlPythonConfig
from sqlspec.adapters.pymssql import PymssqlConfig

pytestmark = [pytest.mark.mssql, pytest.mark.xdist_group("mssql")]


def test_mssql_python_introspects_connection_default_schema(
    mssql_python_migration_connection_config: dict[str, Any],
) -> None:
    """mssql-python data dictionary uses connection default schema when schema is omitted."""
    schema = f"introspect_{uuid4().hex[:8]}"
    table = f"tbl_{uuid4().hex[:8]}"
    config = MssqlPythonConfig(connection_config=dict(mssql_python_migration_connection_config))
    try:
        with config.provide_session() as driver:
            driver.execute_script(f"CREATE SCHEMA [{schema}];")
            driver.execute_script(f"CREATE TABLE [{schema}].[{table}] (id INT);")
            driver.commit()

            assert driver.data_dictionary.resolve_connection_schema(driver, None) == "dbo"

            driver.set_migration_session_schema(schema)
            try:
                assert driver.data_dictionary.resolve_connection_schema(driver, None) == schema
                tables = driver.data_dictionary.get_tables(driver)
                table_names = [t["table_name"] for t in tables]
                assert table in table_names
            finally:
                driver.reset_migration_session_schema()
        with config.provide_session() as verify:
            assert verify.select_value("SELECT SCHEMA_NAME()") == "dbo"
    finally:
        with config.provide_session() as driver:
            driver.execute_script(f"DROP TABLE IF EXISTS [{schema}].[{table}];")
            driver.execute_script(f"DROP SCHEMA IF EXISTS [{schema}];")
            driver.commit()
        config.close_pool()


def test_pymssql_introspects_connection_default_schema(mssql_migration_connection_config: dict[str, Any]) -> None:
    """pymssql data dictionary uses connection default schema when schema is omitted."""
    schema = f"introspect_{uuid4().hex[:8]}"
    table = f"tbl_{uuid4().hex[:8]}"
    config = PymssqlConfig(connection_config=dict(mssql_migration_connection_config))
    try:
        with config.provide_session() as driver:
            driver.execute_script(f"CREATE SCHEMA [{schema}];")
            driver.execute_script(f"CREATE TABLE [{schema}].[{table}] (id INT);")
            driver.commit()

            assert driver.data_dictionary.resolve_connection_schema(driver, None) == "dbo"

            driver.set_migration_session_schema(schema)
            try:
                assert driver.data_dictionary.resolve_connection_schema(driver, None) == schema
                tables = driver.data_dictionary.get_tables(driver)
                table_names = [t["table_name"] for t in tables]
                assert table in table_names
            finally:
                driver.reset_migration_session_schema()
        verify_config = PymssqlConfig(connection_config=dict(mssql_migration_connection_config))
        try:
            with verify_config.provide_session() as verify:
                assert verify.select_value("SELECT SCHEMA_NAME()") == "dbo"
        finally:
            verify_config.close_pool()
    finally:
        with config.provide_session() as driver:
            driver.execute_script(f"DROP TABLE IF EXISTS [{schema}].[{table}];")
            driver.execute_script(f"DROP SCHEMA IF EXISTS [{schema}];")
            driver.commit()
        config.close_pool()


def test_pymssql_index_and_constraint_columns_keep_key_order(mssql_migration_connection_config: dict[str, Any]) -> None:
    """pymssql index and constraint catalog queries preserve key and included column order."""
    table = f"idx_{uuid4().hex[:8]}"
    config = PymssqlConfig(connection_config=dict(mssql_migration_connection_config))
    try:
        with config.provide_session() as driver:
            driver.execute_script(
                f"CREATE TABLE [dbo].[{table}] (a INT NOT NULL, b INT NOT NULL, c INT, CONSTRAINT [pk_{table}] PRIMARY KEY (b, a));"
                f"CREATE INDEX [ix_{table}] ON [dbo].[{table}] (c, a) INCLUDE (b);"
            )
            driver.commit()

            indexes = {
                row["index_name"]: cast("dict[str, Any]", row)
                for row in driver.data_dictionary.get_indexes(driver, table=table, schema="dbo")
            }
            constraints = driver.data_dictionary.get_constraints(driver, table=table, schema="dbo")

            assert indexes[f"ix_{table}"]["columns"] == "c,a"
            assert indexes[f"ix_{table}"]["included_columns"] == "b"
            assert any(isinstance(item, dict) and item.get("column_name") == "b,a" for item in constraints.items)
    finally:
        with config.provide_session() as driver:
            driver.execute_script(f"DROP TABLE IF EXISTS [dbo].[{table}];")
            driver.commit()
        config.close_pool()
