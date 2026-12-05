"""Databricks ADK memory store unit tests."""

import datetime as dt
import logging
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKMemoryStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.exceptions import NotFoundError, PermissionDeniedError, SQLSpecError
from sqlspec.extensions.adk.memory._types import StoredMemory
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.adapters import resolve_extension_store_class


def _store_config(
    monkeypatch: pytest.MonkeyPatch, extension_config: dict[str, Any] | None = None
) -> tuple[DatabricksConfig, MagicMock]:
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.cloud.databricks.com",
            "http_path": "/sql/1.0/warehouses/wh-1",
            "access_token": "test-token-placeholder",
        },
        extension_config=extension_config or {},
    )
    driver = MagicMock()
    driver.execute.return_value.get_affected_count.return_value = 1
    driver.execute.return_value.rows_affected = 1
    driver.select_one_or_none.return_value = None
    driver.select.return_value = []

    @contextmanager
    def provide_session(self: DatabricksConfig, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield driver

    monkeypatch.setattr(DatabricksConfig, "provide_session", provide_session)
    return config, driver


def _memory(event_id: str = "e1") -> StoredMemory:
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    return StoredMemory(
        id="m1",
        session_id="s1",
        app_name="app",
        user_id="u1",
        scope="user",
        event_id=event_id,
        author="agent",
        timestamp=now,
        content_json={"text": "budget"},
        content_text="budget",
        metadata_json={"source": "conversation"},
        inserted_at=now,
        embedding=None,
    )


def _configure_reconcile_catalog(driver: MagicMock, targets: list[Any]) -> None:
    columns_by_table = {
        target.table_name: [
            {"column_name": column.name, "data_type": column.dtype, "is_nullable": "NO" if column.not_null else "YES"}
            for column in target.create_table.columns
        ]
        for target in targets
    }
    driver.data_dictionary.get_columns.side_effect = lambda _drv, table=None, schema=None: columns_by_table.get(
        str(table), []
    )


def test_memory_store_resolution_three_part_name_and_delta_ddl(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _ = _store_config(monkeypatch, {"adk": {"memory_table": "main.app.memories"}})
    assert (
        resolve_extension_store_class(
            config, extension="adk", store_attr="adk_memory_store_class", store_suffix="ADKMemoryStore"
        )
        is DatabricksADKMemoryStore
    )
    assert DatabricksADKMemoryStore.adapter_name == "databricks"
    assert DatabricksADKMemoryStore._max_table_name_parts == 3
    assert DatabricksADKMemoryStore.__slots__ == ()

    store = DatabricksADKMemoryStore(config)
    assert store.memory_table == "main.app.memories"
    ddl = store._memory_table_ddl()
    assert "CREATE TABLE IF NOT EXISTS main.app.memories" in ddl
    assert "id STRING NOT NULL PRIMARY KEY" in ddl
    assert "content_json STRING NOT NULL" in ddl
    assert "scope STRING NOT NULL" in ddl
    assert "inserted_at TIMESTAMP NOT NULL" in ddl
    assert "UNIQUE (" not in ddl
    assert "DEFAULT " not in ddl
    assert "VARIANT" not in ddl
    target = SchemaTarget.from_ddl("main.app.memories", ddl, dialect="databricks")
    assert target.table_name == "memories"
    assert target.schema == "app"
    assert store._drop_memory_table_sql() == ["DROP TABLE IF EXISTS main.app.memories"]

    bad_config, _ = _store_config(monkeypatch, {"adk": {"memory_table": "a.b.c.d"}})
    with pytest.raises(ValueError, match="table name"):
        DatabricksADKMemoryStore(bad_config)


@pytest.mark.parametrize(
    ("settings", "creates_table", "expected_assume_existing"),
    [
        pytest.param({"enable_memory": True, "create_schema": True}, True, True, id="enabled-create-true"),
        pytest.param({"enable_memory": True, "create_schema": False}, False, False, id="enabled-create-false"),
    ],
)
def test_memory_create_tables_honors_create_schema(
    monkeypatch: pytest.MonkeyPatch, settings: dict[str, bool], creates_table: bool, expected_assume_existing: bool
) -> None:
    config, driver = _store_config(monkeypatch, {"adk": settings})
    reconcile_calls: list[bool] = []
    monkeypatch.setattr(
        DatabricksADKMemoryStore,
        "reconcile_schema",
        lambda self, *, assume_existing=False: reconcile_calls.append(assume_existing),
    )
    DatabricksADKMemoryStore(config).create_tables()
    assert driver.execute.call_count == (1 if creates_table else 0)
    assert reconcile_calls == [expected_assume_existing]


def test_memory_merges_by_event_id_without_parse_json_or_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    first = MagicMock()
    first.get_affected_count.return_value = 1
    duplicate = MagicMock()
    duplicate.get_affected_count.return_value = 0
    driver.execute.side_effect = [first, duplicate]
    store = DatabricksADKMemoryStore(config)

    assert store.insert_memory_entries([_memory(), _memory()]) == 1
    sql, parameters = driver.execute.call_args.args
    assert "PARSE_JSON" not in sql
    assert (
        "ON t.app_name = s.app_name AND t.user_id = s.user_id AND t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT"
        in sql
    )
    assert "? AS content_json" in sql
    assert "? AS metadata_json" in sql
    assert '{"text":"budget"}' in parameters
    assert '{"source":"conversation"}' in parameters
    driver.transaction.assert_not_called()
    assert store.insert_memory_entries([]) == 0


@pytest.mark.parametrize(
    ("scope", "expected_predicate"),
    [
        pytest.param("user", "AND user_id = ? AND scope = 'user'", id="user-scope"),
        pytest.param("app", "AND scope = 'app'", id="app-scope"),
        pytest.param("all", "AND ((scope = 'user' AND user_id = ?) OR scope = 'app')", id="all-scopes"),
    ],
)
def test_memory_search_uses_contains_without_wildcards_and_hydrates_json(
    monkeypatch: pytest.MonkeyPatch, scope: Any, expected_predicate: str
) -> None:
    config, driver = _store_config(monkeypatch)
    row: dict[str, Any] = dict(_memory())
    row["content_json"] = '{"text":"budget"}'
    row["metadata_json"] = '{"source":"conversation"}'
    row["timestamp"] = row["timestamp"].isoformat()
    row["inserted_at"] = row["inserted_at"].isoformat()
    driver.select.return_value = [row]

    results = DatabricksADKMemoryStore(config).search_entries(" budget ", "app", "u1", limit=5, scope_filter=scope)
    assert len(results) == 1
    assert results[0]["content_json"] == {"text": "budget"}
    assert results[0]["metadata_json"] == {"source": "conversation"}
    assert results[0]["timestamp"] == dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    sql, parameters = driver.select.call_args.args
    assert expected_predicate in sql
    assert "AND CONTAINS(LOWER(content_text), LOWER(?)) ORDER BY timestamp DESC, id DESC LIMIT ?" in sql
    assert parameters[-2:] == ["budget", 5]


def test_memory_guards_disabled_embeddings_and_invalid_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKMemoryStore(config)
    assert store.search_entries("   ", "app", "u1") == []
    assert store.search_entries("budget", "app", "u1", limit=0) == []
    driver.select.assert_not_called()

    entry = _memory()
    entry["embedding"] = [0.1]
    with pytest.raises(NotImplementedError, match="DatabricksADKMemoryStore does not support vector embeddings"):
        store.insert_memory_entries([entry])
    with pytest.raises(NotImplementedError, match="DatabricksADKMemoryStore does not support vector embeddings"):
        store.search_entries("budget", "app", "u1", embedding=[0.1])
    with pytest.raises(ValueError, match="non-negative"):
        store.search_entries("budget", "app", "u1", limit=-1)
    with pytest.raises(ValueError, match="non-negative"):
        store.search_entries("budget", "app", "u1", limit=True)
    with pytest.raises(ValueError, match="scope_filter"):
        store.search_entries("budget", "app", "u1", scope_filter="invalid")  # type: ignore[arg-type]

    disabled_config, disabled_driver = _store_config(monkeypatch, {"adk": {"enable_memory": False}})
    disabled = DatabricksADKMemoryStore(disabled_config)
    disabled.create_tables()
    disabled_driver.execute.assert_not_called()
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        disabled.insert_memory_entries([])
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        disabled.search_entries("budget", "app", "u1")


def test_memory_owner_column_null_metadata_fts_log_and_retention(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    config, driver = _store_config(monkeypatch, {"adk": {"owner_id_column": "owner STRING", "memory_use_fts": True}})
    store = DatabricksADKMemoryStore(config)
    _configure_reconcile_catalog(driver, store._schema_targets())
    store.create_tables()
    assert "owner STRING" in driver.execute.call_args.args[0]
    assert "content_json STRING NOT NULL" in driver.execute.call_args.args[0]

    entry = _memory()
    entry["metadata_json"] = None
    assert store.insert_memory_entries([entry], owner_id="owner1") == 1
    sql, parameters = driver.execute.call_args.args
    assert "? AS owner" in sql
    assert parameters[7] == "owner1"

    row: dict[str, Any] = dict(entry)
    driver.select.return_value = [row]
    with caplog.at_level(logging.DEBUG, logger="sqlspec.adapters.databricks.adk"):
        results = store.search_entries("budget", "app", "u1")
    assert results[0]["metadata_json"] is None
    assert driver.select.call_args.args[1][-1] == 20
    assert "Databricks memory search uses CONTAINS case-insensitive matching." in caplog.text

    assert store.delete_entries_by_session("s1", "app", "u1") == 1
    assert driver.execute.call_args.args == (
        "DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?",
        ["s1", "app", "u1"],
    )
    assert store.delete_entries_older_than(7, "app", "user") == 1
    assert "inserted_at < ? AND app_name = ? AND scope = ?" in driver.execute.call_args.args[0]
    assert driver.execute.call_args.args[1][1:] == ["app", "user"]


@pytest.mark.parametrize(
    "error_message",
    [
        pytest.param("[TABLE_OR_VIEW_NOT_FOUND] Table adk_memory cannot be found", id="spark-error-class"),
        pytest.param("Table main.app.adk_memory cannot be found", id="cannot-be-found"),
        pytest.param("Table adk_memory does not exist", id="does-not-exist"),
    ],
)
def test_memory_missing_tables_and_other_failures(monkeypatch: pytest.MonkeyPatch, error_message: str) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKMemoryStore(config)
    missing = NotFoundError(error_message)
    driver.select.side_effect = missing
    driver.execute.side_effect = missing

    assert store.search_entries("budget", "app", "u1") == []
    assert store.delete_entries_by_session("s1", "app", "user") == 0
    assert store.delete_entries_older_than(7) == 0

    driver.select.side_effect = PermissionDeniedError("permission denied")
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        store.search_entries("budget", "app", "u1")

    driver.select.side_effect = SQLSpecError("Table does not exist")
    with pytest.raises(SQLSpecError, match="does not exist"):
        store.search_entries("budget", "app", "u1")
