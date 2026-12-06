"""Databricks ADK memory store unit tests."""

import datetime as dt
import logging
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any, cast

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKMemoryStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.driver import DatabricksDriver
from sqlspec.data_dictionary.dialects.databricks.config import parse_databricks_catalog_scope
from sqlspec.exceptions import NotFoundError, PermissionDeniedError, SQLSpecError
from sqlspec.extensions.adk.memory._types import StoredMemory
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake, DatabricksCursorFake


class _StoreCursorFake(DatabricksCursorFake):
    """Recording cursor fake supporting scripted responses and auto-derived descriptions."""

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "_StoreCursorFake":
        super().execute(sql, parameters, **kwargs)
        conn = cast("_StoreConnectionFake", self.connection)
        if conn.handler is not None:
            outcome = conn.handler(sql, parameters)
            if outcome is not None:
                self._apply_outcome(outcome)
                return self
        for idx, (predicate, outcome) in enumerate(conn.queued_outcomes):
            if predicate(sql, parameters):
                conn.queued_outcomes.pop(idx)
                self._apply_outcome(outcome)
                return self
        if self.description is None and self.rows and isinstance(self.rows[0], dict):
            self.description = [(key, "STRING", None, None, None, None, True) for key in self.rows[0]]
        return self

    def _apply_outcome(self, outcome: Any) -> None:
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, int):
            self.description = None
            self.rows = []
            self.rowcount = outcome
            return
        rows = list(outcome.get("rows", []))
        desc = outcome.get("description")
        if desc is None and rows and isinstance(rows[0], dict):
            desc = [(key, "STRING", None, None, None, None, True) for key in rows[0]]
        self.description = desc
        self.rows = rows
        self.rowcount = outcome.get("rowcount", len(rows))


class _StoreConnectionFake(DatabricksConnectionFake):
    """Recording connection fake with sequential outcome queue and optional dynamic handler."""

    def __init__(self, *, ignore_transactions: bool = False) -> None:
        super().__init__(ignore_transactions=ignore_transactions)
        self.handler: Callable[[str, Any], Any] | None = None
        self.queued_outcomes: list[tuple[Callable[[str, Any], bool], Any]] = []

    def cursor(self) -> _StoreCursorFake:
        cursor = _StoreCursorFake(self)
        self.cursors.append(cursor)
        return cursor

    def queue(self, predicate: Callable[[str, Any], bool], outcome: Any) -> None:
        self.queued_outcomes.append((predicate, outcome))


class _RecordingPoolFake:
    """Minimal pool fake exposing get_connection() for DatabricksConfig."""

    def __init__(self, connection: _StoreConnectionFake) -> None:
        self.connection = connection

    @contextmanager
    def get_connection(self) -> Generator[_StoreConnectionFake, None, None]:
        yield self.connection

    def close(self) -> None:
        self.connection.close()


def _store_config(
    extension_config: dict[str, Any] | None = None, *, paramstyle: str | None = None
) -> tuple[DatabricksConfig, _StoreConnectionFake]:
    conn = _StoreConnectionFake(ignore_transactions=False)
    connection_config: dict[str, Any] = {
        "server_hostname": "workspace.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/wh-1",
        "access_token": "test-token-placeholder",
    }
    if paramstyle is not None:
        connection_config["paramstyle"] = paramstyle
    config = DatabricksConfig(
        connection_config=connection_config,
        connection_instance=cast("Any", _RecordingPoolFake(conn)),
        extension_config=extension_config or {},
    )
    return config, conn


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


def _configure_reconcile_catalog(conn: _StoreConnectionFake, targets: list[SchemaTarget]) -> None:
    columns_by_table = {
        target.table_name: [
            {"column_name": column.name, "data_type": column.dtype, "is_nullable": "NO" if column.not_null else "YES"}
            for column in target.create_table.columns
        ]
        for target in targets
    }

    def _handler(sql: str, parameters: Any) -> Any:
        if sql.lstrip().startswith("SELECT current_catalog()"):
            return {"rows": [{"catalog_name": "main", "schema_name": "default"}]}
        if "system.information_schema.columns" in sql.lower():
            table_name = parameters["table_name"] if isinstance(parameters, dict) else parameters[-1]
            return {"rows": columns_by_table.get(str(table_name), [])}
        return None

    conn.handler = _handler


def test_memory_store_resolution_three_part_name_and_delta_ddl() -> None:
    config, _ = _store_config({"adk": {"memory_table": "main.app.memories"}})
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
    targets = store._schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "memories"
    assert targets[0].schema == "`main`.`app`"
    assert parse_databricks_catalog_scope(targets[0].schema, targets[0].table_name) == ("main", "app", "memories")
    assert store._drop_memory_table_sql() == ["DROP TABLE IF EXISTS main.app.memories"]

    bad_config, _ = _store_config({"adk": {"memory_table": "a.b.c.d"}})
    with pytest.raises(ValueError, match="table name"):
        DatabricksADKMemoryStore(bad_config)


@pytest.mark.parametrize(
    ("memory_table", "expected_catalog", "expected_schema", "expected_table"),
    [
        pytest.param("adk_memory", None, None, "adk_memory", id="one-part"),
        pytest.param("app.memories", None, "app", "memories", id="two-part"),
        pytest.param("main.app.memories", "main", "`main`.`app`", "memories", id="three-part"),
    ],
)
def test_memory_schema_targets_preserve_unity_catalog_qualifiers(
    memory_table: str, expected_catalog: str | None, expected_schema: str | None, expected_table: str
) -> None:
    config, _ = _store_config({"adk": {"memory_table": memory_table}})
    targets = DatabricksADKMemoryStore(config)._schema_targets()

    assert len(targets) == 1
    target = targets[0]
    assert target.table_name == expected_table
    assert target.schema == expected_schema
    assert parse_databricks_catalog_scope(target.schema, target.table_name) == (
        expected_catalog,
        "app" if expected_schema is not None else None,
        expected_table,
    )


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
    config, conn = _store_config({"adk": settings})
    reconcile_calls: list[tuple[Any, list[SchemaTarget], bool, bool]] = []

    def _spy_ensure_schema_sync(
        driver: Any,
        targets: list[SchemaTarget],
        *,
        manage_schema: bool = False,
        create_schema: bool = True,
        assume_existing: bool = False,
        **kwargs: Any,
    ) -> None:
        _ = (manage_schema, kwargs)
        assert isinstance(driver, DatabricksDriver)
        reconcile_calls.append((driver, list(targets), create_schema, assume_existing))

    monkeypatch.setattr("sqlspec.extensions.adk.store.ensure_schema_sync", _spy_ensure_schema_sync)
    DatabricksADKMemoryStore(config).create_tables()
    create_calls = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS")]
    assert len(create_calls) == (1 if creates_table else 0)
    assert len(reconcile_calls) == 1
    assert reconcile_calls[0][2] is settings["create_schema"]
    assert reconcile_calls[0][3] is expected_assume_existing


def test_memory_merges_by_event_id_without_parse_json_or_transaction() -> None:
    config, conn = _store_config()
    conn.queue(lambda sql, _params: sql.startswith("MERGE INTO adk_memory"), 1)
    conn.queue(lambda sql, _params: sql.startswith("MERGE INTO adk_memory"), 0)
    store = DatabricksADKMemoryStore(config)

    assert store.insert_memory_entries([_memory(), _memory()]) == 1
    sql, parameters, _ = conn.calls[-1]
    assert "PARSE_JSON" not in sql
    assert (
        "ON t.app_name = s.app_name AND t.user_id = s.user_id AND t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT"
        in sql
    )
    assert "? AS content_json" in sql
    assert "? AS metadata_json" in sql
    assert '{"text":"budget"}' in parameters
    assert '{"source":"conversation"}' in parameters
    assert all("BEGIN" not in stmt.upper() for stmt, _, _ in conn.calls)
    assert store.insert_memory_entries([]) == 0


@pytest.mark.parametrize(
    ("scope", "expected_predicate"),
    [
        pytest.param("user", "AND user_id = ? AND scope = 'user'", id="user-scope"),
        pytest.param("app", "AND scope = 'app'", id="app-scope"),
        pytest.param("all", "AND ((scope = 'user' AND user_id = ?) OR scope = 'app')", id="all-scopes"),
    ],
)
def test_memory_search_uses_contains_without_wildcards_and_hydrates_json(scope: Any, expected_predicate: str) -> None:
    config, conn = _store_config()
    row: dict[str, Any] = dict(_memory())
    row["content_json"] = '{"text":"budget"}'
    row["metadata_json"] = '{"source":"conversation"}'
    row["timestamp"] = row["timestamp"].isoformat()
    row["inserted_at"] = row["inserted_at"].isoformat()
    conn.queue(lambda sql, _params: "FROM adk_memory" in sql, {"rows": [row]})

    results = DatabricksADKMemoryStore(config).search_entries(" budget ", "app", "u1", limit=5, scope_filter=scope)
    assert len(results) == 1
    assert results[0]["content_json"] == {"text": "budget"}
    assert results[0]["metadata_json"] == {"source": "conversation"}
    assert results[0]["timestamp"] == dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    sql, parameters, _ = conn.calls[-1]
    assert expected_predicate in sql
    assert "AND CONTAINS(LOWER(content_text), LOWER(?)) ORDER BY timestamp DESC, id DESC LIMIT ?" in sql
    assert list(parameters[-2:]) == ["budget", 5]


def test_memory_guards_disabled_embeddings_and_invalid_inputs() -> None:
    config, conn = _store_config()
    store = DatabricksADKMemoryStore(config)
    assert store.search_entries("   ", "app", "u1") == []
    assert store.search_entries("budget", "app", "u1", limit=0) == []
    assert conn.calls == []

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

    disabled_config, disabled_conn = _store_config({"adk": {"enable_memory": False}})
    disabled = DatabricksADKMemoryStore(disabled_config)
    disabled.create_tables()
    assert disabled_conn.calls == []
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        disabled.insert_memory_entries([])
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        disabled.search_entries("budget", "app", "u1")


def test_memory_owner_column_null_metadata_fts_log_and_retention(caplog: pytest.LogCaptureFixture) -> None:
    config, conn = _store_config({"adk": {"owner_id_column": "owner STRING", "memory_use_fts": True}})
    store = DatabricksADKMemoryStore(config)
    _configure_reconcile_catalog(conn, store._schema_targets())
    store.create_tables()
    create_sql = conn.calls[0][0]
    assert "owner STRING" in create_sql
    assert "content_json STRING NOT NULL" in create_sql
    assert all(not sql.startswith("ALTER TABLE") for sql, _, _ in conn.calls)

    conn.handler = None
    entry = _memory()
    entry["metadata_json"] = None
    assert store.insert_memory_entries([entry], owner_id="owner1") == 1
    sql, parameters, _ = conn.calls[-1]
    assert "? AS owner" in sql
    assert parameters[7] == "owner1"

    row: dict[str, Any] = dict(entry)
    conn.queue(lambda sql, _params: "FROM adk_memory" in sql, {"rows": [row]})
    with caplog.at_level(logging.DEBUG, logger="sqlspec.adapters.databricks.adk"):
        results = store.search_entries("budget", "app", "u1")
    assert results[0]["metadata_json"] is None
    assert conn.calls[-1][1][-1] == 20
    assert "Databricks memory search uses CONTAINS case-insensitive matching." in caplog.text

    assert store.delete_entries_by_session("s1", "app", "u1") == 1
    assert conn.calls[-1][0] == "DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?"
    assert list(conn.calls[-1][1]) == ["s1", "app", "u1"]
    assert store.delete_entries_older_than(7, "app", "user") == 1
    assert "inserted_at < ? AND app_name = ? AND scope = ?" in conn.calls[-1][0]
    assert list(conn.calls[-1][1][1:]) == ["app", "user"]


@pytest.mark.parametrize(
    "error_message",
    [
        pytest.param("[TABLE_OR_VIEW_NOT_FOUND] Table adk_memory cannot be found", id="spark-error-class"),
        pytest.param("Table main.app.adk_memory cannot be found", id="cannot-be-found"),
        pytest.param("Table adk_memory does not exist", id="does-not-exist"),
    ],
)
def test_memory_missing_tables_and_other_failures(error_message: str) -> None:
    config, conn = _store_config()
    store = DatabricksADKMemoryStore(config)
    missing = NotFoundError(error_message)
    conn.handler = lambda _sql, _params: missing

    assert store.search_entries("budget", "app", "u1") == []
    assert store.delete_entries_by_session("s1", "app", "user") == 0
    assert store.delete_entries_older_than(7) == 0

    conn.handler = lambda _sql, _params: PermissionDeniedError("permission denied")
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        store.search_entries("budget", "app", "u1")

    conn.handler = lambda _sql, _params: SQLSpecError("Table does not exist")
    with pytest.raises(SQLSpecError, match="does not exist"):
        store.search_entries("budget", "app", "u1")


def test_memory_store_compiles_qmark_sql_to_named_params_through_driver() -> None:
    config, conn = _store_config(paramstyle="named")
    store = DatabricksADKMemoryStore(config)
    assert store.insert_memory_entries([_memory()]) == 1

    merge_sql, merge_params, _ = conn.calls[-1]
    assert "?" not in merge_sql
    assert ":param_0" in merge_sql
    assert isinstance(merge_params, dict)
    assert merge_params["param_0"] == "m1"

    store.search_entries("budget", "app", "u1", limit=5)
    search_sql, search_params, _ = conn.calls[-1]
    assert "?" not in search_sql
    assert ":param_0" in search_sql
    assert isinstance(search_params, dict)
    assert search_params["param_2"] == "budget"
    assert search_params["param_3"] == 5
