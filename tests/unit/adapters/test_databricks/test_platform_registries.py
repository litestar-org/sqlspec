"""Unit tests for Databricks observability, index-DDL, and migration lock registries."""

import pytest

from sqlspec.data_dictionary._index_ddl import (
    _INDEXLESS_DIALECTS,
    SyncWithoutIndexesContext,
    build_create_index_sql,
    build_drop_index_sql,
)
from sqlspec.migrations.base import _UNSUPPORTED_LOCK_DIALECTS, BaseMigrationTracker
from sqlspec.observability._common import redact_sql_literals, resolve_db_system


class _StubDatabricksDataDictionary:
    """Stub data dictionary that fails if index introspection is invoked for an indexless dialect."""

    def get_indexes(self, driver: object, *, table: str, schema: str | None = None) -> list[dict[str, object]]:
        msg = f"Unexpected get_indexes call for {driver!r} on {schema}.{table}"
        raise AssertionError(msg)


class _StubDatabricksDriver:
    """Minimal stub driver exposing the databricks dialect for registry checks."""

    dialect = "databricks"

    def __init__(self) -> None:
        self.executed: list[str] = []
        self.data_dictionary = _StubDatabricksDataDictionary()

    def execute(self, statement: str) -> None:
        self.executed.append(statement)


@pytest.mark.parametrize("name", ["databricks", "DatabricksConfig", "DatabricksDriver", "DATABRICKS"])
def test_resolve_db_system_maps_databricks_identifiers(name: str) -> None:
    """OpenTelemetry db.system resolution maps Databricks adapter and driver names to databricks."""
    assert resolve_db_system(name) == "databricks"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ('SELECT "secret"', "SELECT '***'"),
        (
            "SELECT `col`, \"secret\", 'val' FROM `cat`.`tbl` WHERE id = 42",
            "SELECT `col`, '***', '***' FROM `cat`.`tbl` WHERE id = ***",
        ),
        (
            'SELECT 1 FROM t WHERE note = "say \\"hi\\" now" AND id = 7',
            "SELECT *** FROM t WHERE note = '***' AND id = ***",
        ),
    ],
)
def test_redact_sql_literals_masks_double_quoted_strings_for_databricks(sql: str, expected: str) -> None:
    """Databricks literal redaction masks double-quoted string literals while keeping backtick identifiers."""
    assert redact_sql_literals(sql, dialect="databricks") == expected


def test_databricks_enrolled_in_indexless_dialects() -> None:
    """Databricks is enrolled as an indexless dialect so index drop/create helpers return None."""
    assert "databricks" in _INDEXLESS_DIALECTS
    index_meta = {"index_name": "idx_events_ts", "columns": ["ts"]}
    assert build_drop_index_sql("databricks", index_meta, "events") is None
    assert build_create_index_sql("databricks", index_meta, "events") is None


def test_sync_without_indexes_context_is_noop_for_databricks() -> None:
    """SyncWithoutIndexesContext exits cleanly without querying metadata or running DDL for databricks."""
    driver = _StubDatabricksDriver()
    with SyncWithoutIndexesContext(driver, "main.default.events"):
        pass
    assert driver.executed == []


def test_databricks_enrolled_in_unsupported_migration_lock_dialects() -> None:
    """Databricks is registered in _UNSUPPORTED_LOCK_DIALECTS and resolves to unsupported lock backend."""
    assert "databricks" in _UNSUPPORTED_LOCK_DIALECTS
    assert BaseMigrationTracker._resolve_lock_backend(_StubDatabricksDriver()) == "unsupported"  # pyright: ignore[reportPrivateUsage]
