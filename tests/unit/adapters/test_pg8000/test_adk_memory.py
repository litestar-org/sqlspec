"""Unit tests for Pg8000ADKMemoryStore."""

import contextlib
import datetime as dt
import logging
import struct
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest

pytest.importorskip("pg8000")

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000.adk._memory import Pg8000ADKMemoryStore
from sqlspec.exceptions import ImproperConfigurationError, MigrationError, SQLSpecError
from sqlspec.extensions.adk import store as adk_base_store
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, make_pg_database_error

if TYPE_CHECKING:
    from collections.abc import Iterator

    from sqlspec.extensions.adk.memory._types import StoredMemory

__all__ = ()

_MEMORY_COLUMNS: tuple[tuple[str, int], ...] = (
    ("id", 1043),
    ("session_id", 1043),
    ("app_name", 1043),
    ("user_id", 1043),
    ("scope", 1043),
    ("event_id", 1043),
    ("author", 1043),
    ("timestamp", 1184),
    ("content_json", 3802),
    ("content_text", 25),
    ("metadata_json", 3802),
    ("inserted_at", 1184),
    ("embedding", 1043),
)


class _FakeMigrationDriver:
    def __init__(
        self, *, connection: Any = None, fail_on_substring: str | None = None, error: Exception | None = None
    ) -> None:
        self.connection = connection
        self.scripts: list[str] = []
        self.commit_calls: int = 0
        self._fail_on_substring = fail_on_substring
        self._error = error

    def execute_script(self, script: str) -> None:
        self.scripts.append(script)
        if self._fail_on_substring and self._fail_on_substring in script:
            raise self._error or SQLSpecError("extension failed")

    def commit(self) -> None:
        self.commit_calls += 1


class _FallbackPg8000Config:
    """Minimal config double without _ensure_pg_textsearch_available to test fallback guard."""

    def __init__(
        self,
        conn: FakePg8000Connection,
        *,
        extension_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
    ) -> None:
        self._conn = conn
        self.extension_config = extension_config or {}
        self.driver_features = driver_features or {}
        self.provide_connection_calls = 0

    @contextlib.contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Iterator[FakePg8000Connection]":
        self.provide_connection_calls += 1
        yield self._conn


def _make_config(
    *,
    conn: FakePg8000Connection | None = None,
    driver: _FakeMigrationDriver | None = None,
    adk_config: dict[str, Any] | None = None,
    driver_features: dict[str, Any] | None = None,
    pg_textsearch_available: bool | None = None,
) -> tuple[Pg8000Config, FakePg8000Connection, _FakeMigrationDriver]:
    fake_conn = conn or FakePg8000Connection()
    fake_driver = driver or _FakeMigrationDriver(connection=fake_conn)
    config = Pg8000Config(driver_features=driver_features or {})
    config.extension_config = {"adk": adk_config or {}}
    if pg_textsearch_available is not None:
        config._pg_textsearch_available = pg_textsearch_available

    @contextlib.contextmanager
    def _provide_connection(*args: Any, **kwargs: Any) -> "Iterator[FakePg8000Connection]":
        yield fake_conn

    @contextlib.contextmanager
    def _provide_session(*args: Any, **kwargs: Any) -> "Iterator[_FakeMigrationDriver]":
        yield fake_driver

    config.provide_connection = _provide_connection  # type: ignore[method-assign]
    config.provide_session = _provide_session  # type: ignore[method-assign]
    return config, fake_conn, fake_driver


def _sample_entry(
    *,
    entry_id: str = "mem-1",
    event_id: str = "evt-1",
    embedding: list[float] | None = None,
    metadata_json: dict[str, Any] | None = None,
) -> "StoredMemory":
    now = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    return {
        "id": entry_id,
        "session_id": "sess-1",
        "app_name": "app-1",
        "user_id": "user-1",
        "scope": "user",
        "event_id": event_id,
        "author": "assistant",
        "timestamp": now,
        "content_json": {"parts": [{"text": "hello memory"}]},
        "content_text": "hello memory",
        "metadata_json": metadata_json,
        "inserted_at": now,
        "embedding": embedding,
    }


def _sample_row_tuple(
    *,
    content_json: Any = '{"parts": [{"text": "hello memory"}]}',
    metadata_json: Any = '{"source": "chat"}',
    embedding: Any = "[0.25, 0.5]",
) -> tuple[Any, ...]:
    now = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    return (
        "mem-1",
        "sess-1",
        "app-1",
        "user-1",
        "user",
        "evt-1",
        "assistant",
        now,
        content_json,
        "hello memory",
        metadata_json,
        now,
        embedding,
    )


def test_store_class_attributes_and_ddl_delegation() -> None:
    assert Pg8000ADKMemoryStore.adapter_name == "pg8000"
    assert Pg8000ADKMemoryStore._max_table_name_parts == 2
    assert Pg8000ADKMemoryStore.__slots__ == ()

    config, _, _ = _make_config(
        adk_config={
            "memory_table": "analytics.adk_memory",
            "owner_id_column": "tenant_id BIGINT NOT NULL",
            "vector_dimensions": 384,
            "vector_index_type": "ivfflat",
            "memory_use_fts": True,
            "enable_bm25": True,
        }
    )
    store = Pg8000ADKMemoryStore(config)
    ddl = store._memory_table_ddl()
    assert "CREATE TABLE IF NOT EXISTS analytics.adk_memory" in ddl
    assert "tenant_id BIGINT NOT NULL" in ddl
    assert "VECTOR(384)" in ddl
    assert "USING ivfflat (embedding vector_cosine_ops)" in ddl
    assert "USING GIN (to_tsvector('english', content_text))" in ddl
    assert "USING bm25 (content_text)" in ddl
    assert store._drop_memory_table_sql() == ["DROP TABLE IF EXISTS analytics.adk_memory"]


def test_disabled_memory_store_noops_and_errors() -> None:
    config, conn, driver = _make_config(adk_config={"enable_memory": False})
    store = Pg8000ADKMemoryStore(config)

    store.create_tables()
    store.prepare_reconcile_sync(driver)
    store.reconcile_companion_objects_sync(driver)
    store.finalize_reconcile_sync(driver)

    assert driver.scripts == []
    assert driver.commit_calls == 0
    assert conn.cursor_calls == 0

    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        store.insert_memory_entries([_sample_entry()])
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        store.search_entries("hello", "app-1", "user-1")
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        store.delete_entries_by_session("sess-1", "app-1", "user-1")
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        store.delete_entries_older_than(7)


def test_create_tables_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _, driver = _make_config(adk_config={"create_schema": False})
    store = Pg8000ADKMemoryStore(config)
    reconcile_calls: list[tuple[Any, list[str], bool, bool, bool]] = []

    def _fake_ensure_schema_sync(
        target_driver: Any, targets: Any, *, manage_schema: bool, create_schema: bool, assume_existing: bool
    ) -> None:
        reconcile_calls.append((
            target_driver,
            [target.table_name for target in targets],
            manage_schema,
            create_schema,
            assume_existing,
        ))

    monkeypatch.setattr(adk_base_store, "ensure_schema_sync", _fake_ensure_schema_sync)

    store.create_tables()
    assert reconcile_calls == [(driver, ["adk_memory"], True, False, False)]
    assert driver.scripts == []

    config_ok, _, driver_ok = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=True)
    store_ok = Pg8000ADKMemoryStore(config_ok)
    store_ok.create_tables()
    assert len(driver_ok.scripts) == 1
    assert "CREATE TABLE IF NOT EXISTS adk_memory" in driver_ok.scripts[0]
    assert driver_ok.commit_calls == 1

    config_missing, _, driver_missing = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=False)
    store_missing = Pg8000ADKMemoryStore(config_missing)
    with pytest.raises(ImproperConfigurationError, match="pg_textsearch"):
        store_missing.create_tables()
    assert driver_missing.scripts == []
    assert driver_missing.commit_calls == 0


@pytest.mark.parametrize(
    ("enable_bm25", "expected_extensions"),
    [
        (False, ["CREATE EXTENSION IF NOT EXISTS vector"]),
        (True, ["CREATE EXTENSION IF NOT EXISTS vector", "CREATE EXTENSION IF NOT EXISTS pg_textsearch"]),
    ],
)
def test_reconcile_lifecycle_hooks(
    monkeypatch: pytest.MonkeyPatch, enable_bm25: bool, expected_extensions: list[str]
) -> None:
    config, conn, driver = _make_config(
        adk_config={"enable_bm25": enable_bm25, "memory_use_fts": True},
        driver_features={"enable_pgvector": True, "enable_pg_textsearch": True},
    )
    store = Pg8000ADKMemoryStore(config)

    registered_connections: list[Any] = []
    monkeypatch.setattr("sqlspec.adapters.pg8000.adk._memory.register_pgvector", registered_connections.append)

    store.prepare_reconcile_sync(driver)
    assert driver.scripts == expected_extensions
    assert driver.commit_calls == 0

    driver.scripts.clear()
    store.reconcile_companion_objects_sync(driver)
    assert driver.commit_calls == 0
    assert any("USING hnsw (embedding vector_cosine_ops)" in stmt for stmt in driver.scripts)
    assert any("USING GIN (to_tsvector('english', content_text))" in stmt for stmt in driver.scripts)
    assert any("USING bm25 (content_text)" in stmt for stmt in driver.scripts) is enable_bm25

    store.finalize_reconcile_sync(driver)
    assert config._pgvector_available is True
    assert config._pg_textsearch_available is enable_bm25
    assert registered_connections == [conn]


def test_prepare_reconcile_sync_errors() -> None:
    bad_config, _, driver = _make_config(adk_config={"vector_index_type": "invalid_algo"})
    bad_store = Pg8000ADKMemoryStore(bad_config)
    with pytest.raises(ImproperConfigurationError, match="Invalid vector_index_type"):
        bad_store.prepare_reconcile_sync(driver)
    assert driver.scripts == []

    fail_driver = _FakeMigrationDriver(fail_on_substring="pg_textsearch", error=SQLSpecError("permission denied"))
    bm25_config, _, _ = _make_config(adk_config={"enable_bm25": True}, driver=fail_driver)
    bm25_store = Pg8000ADKMemoryStore(bm25_config)
    with pytest.raises(
        MigrationError,
        match="Failed to install required PostgreSQL extension 'pg_textsearch' during ADK reconciliation",
    ):
        bm25_store.prepare_reconcile_sync(fail_driver)


def test_finalize_reconcile_sync_skips_registration_when_inactive_or_no_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registered: list[Any] = []
    monkeypatch.setattr("sqlspec.adapters.pg8000.adk._memory.register_pgvector", registered.append)

    config_disabled, conn, driver = _make_config(driver_features={"enable_pgvector": False})
    Pg8000ADKMemoryStore(config_disabled).finalize_reconcile_sync(driver)
    assert registered == []
    assert conn.cursor_calls == 0

    config_no_conn, _, _ = _make_config(driver_features={"enable_pgvector": True})
    Pg8000ADKMemoryStore(config_no_conn).finalize_reconcile_sync(_FakeMigrationDriver(connection=None))
    assert registered == []


def test_insert_memory_entries_empty_and_standard() -> None:
    config, conn, _ = _make_config()
    store = Pg8000ADKMemoryStore(config)

    assert store.insert_memory_entries([]) == 0
    assert conn.cursor_calls == 0

    conn.queue_result(rowcount=1)
    conn.queue_result(rowcount=0)
    entries = [
        _sample_entry(entry_id="mem-1", event_id="evt-1", embedding=[1, 2.5], metadata_json={"k": "v"}),
        _sample_entry(entry_id="mem-2", event_id="evt-1", embedding=None, metadata_json=None),
    ]
    inserted = store.insert_memory_entries(entries)

    assert inserted == 1
    assert conn.commit_calls == 1
    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1
    assert len(conn.executed) == 2

    sql_first, params_first, _ = conn.executed[0]
    assert 'INSERT INTO "adk_memory"' in sql_first
    assert "%s::float8[]::vector, %s::jsonb, %s, %s::jsonb, %s" in sql_first
    assert "ON CONFLICT DO NOTHING" in sql_first
    assert params_first[8] == [1.0, 2.5]
    assert isinstance(params_first[9], str)
    assert '"hello memory"' in params_first[9]
    assert params_first[11] == '{"k":"v"}'

    _, params_second, _ = conn.executed[1]
    assert params_second[8] is None
    assert params_second[11] is None


def test_insert_memory_entries_with_owner_id_and_rollback_on_error() -> None:
    config, conn, _ = _make_config(adk_config={"owner_id_column": "tenant_id INTEGER NOT NULL"})
    store = Pg8000ADKMemoryStore(config)

    conn.queue_result(rowcount=1)
    inserted = store.insert_memory_entries([_sample_entry()], owner_id=42)
    assert inserted == 1
    sql, params, _ = conn.executed[0]
    assert '"tenant_id"' in sql
    assert params[7] == 42
    assert conn.commit_calls == 1
    assert conn.cursor_close_calls == 1

    conn.queue_error(RuntimeError("disk full"))
    with pytest.raises(RuntimeError, match="disk full"):
        store.insert_memory_entries([_sample_entry()], owner_id=42)
    assert conn.rollback_calls == 1
    assert conn.cursor_calls == conn.cursor_close_calls


def test_search_entries_blank_query_without_embedding() -> None:
    config, conn, _ = _make_config()
    store = Pg8000ADKMemoryStore(config)

    assert store.search_entries("   ", "app-1", "user-1", embedding=None) == []
    assert conn.cursor_calls == 0


@pytest.mark.parametrize(
    ("scope_filter", "expected_scope_sql", "expected_scope_params"),
    [
        ("all", "app_name = %s AND ((scope = 'user' AND user_id = %s) OR scope = 'app')", ("app-1", "user-1")),
        ("user", "app_name = %s AND scope = 'user' AND user_id = %s", ("app-1", "user-1")),
        ("app", "app_name = %s AND scope = 'app'", ("app-1",)),
    ],
)
def test_search_entries_hybrid_rrf(
    scope_filter: Literal["all", "user", "app"], expected_scope_sql: str, expected_scope_params: tuple[str, ...]
) -> None:
    config, conn, _ = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=True)
    store = Pg8000ADKMemoryStore(config)
    conn.queue_result(rows=[_sample_row_tuple()], columns=_MEMORY_COLUMNS, rowcount=1)

    results = store.search_entries(
        "memory", "app-1", "user-1", limit=10, scope_filter=scope_filter, embedding=[0.25, 0.5]
    )

    assert len(results) == 1
    assert results[0]["id"] == "mem-1"
    assert results[0]["content_json"] == {"parts": [{"text": "hello memory"}]}
    assert results[0]["metadata_json"] == {"source": "chat"}
    assert results[0]["embedding"] == [0.25, 0.5]
    assert conn.cursor_calls == conn.cursor_close_calls == 1

    sql, params, _ = conn.executed[0]
    assert "embedding <=> %s::float8[]::vector" in sql
    assert "content_text <@> %s" in sql
    assert "rrf_score" in sql
    assert expected_scope_sql in sql
    expected_params = ([0.25, 0.5], *expected_scope_params, 50, "memory", *expected_scope_params, 50, 10)
    assert params == expected_params


def test_search_entries_hybrid_pg_textsearch_guard_and_fallback_config() -> None:
    config, conn, _ = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=False)
    store = Pg8000ADKMemoryStore(config)
    with pytest.raises(ImproperConfigurationError, match="pg_textsearch"):
        store.search_entries("hello", "app-1", "user-1", embedding=[0.1, 0.2])
    assert conn.cursor_calls == 0

    fallback_conn = FakePg8000Connection()
    fallback_cfg_inactive = _FallbackPg8000Config(
        fallback_conn, extension_config={"adk": {"enable_bm25": True}}, driver_features={"active_extensions": set()}
    )
    fallback_store = Pg8000ADKMemoryStore(cast("Pg8000Config", fallback_cfg_inactive))
    with pytest.raises(ImproperConfigurationError, match="pg_textsearch"):
        fallback_store.search_entries("hello", "app-1", "user-1", embedding=[0.1, 0.2])

    fallback_conn.queue_result(rows=[_sample_row_tuple()], columns=_MEMORY_COLUMNS, rowcount=1)
    fallback_cfg_active = _FallbackPg8000Config(
        fallback_conn,
        extension_config={"adk": {"enable_bm25": True}},
        driver_features={"active_extensions": {"pg_textsearch"}},
    )
    fallback_store_ok = Pg8000ADKMemoryStore(cast("Pg8000Config", fallback_cfg_active))
    records = fallback_store_ok.search_entries("hello", "app-1", "user-1", embedding=[0.1, 0.2])
    assert len(records) == 1


def test_search_entries_vector_mode_and_mapping_rows() -> None:
    config, conn, _ = _make_config(adk_config={"enable_bm25": False})
    store = Pg8000ADKMemoryStore(config)
    now = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    binary_vec = struct.pack(">hh2f", 2, 0, 1.5, -0.5)
    mapping_row: dict[str, Any] = {
        "id": "mem-vec",
        "session_id": "sess-1",
        "app_name": "app-1",
        "user_id": "user-1",
        "scope": "app",
        "event_id": "evt-2",
        "author": None,
        "timestamp": now,
        "content_json": {"parts": [{"text": "vec"}]},
        "content_text": "vec",
        "metadata_json": None,
        "inserted_at": now,
        "embedding": binary_vec,
    }
    conn.queue_result(rows=cast("Any", [mapping_row]), columns=None, rowcount=1)

    results = store.search_entries("", "app-1", "user-1", limit=5, scope_filter="app", embedding=[1.5, -0.5])

    assert len(results) == 1
    assert results[0]["id"] == "mem-vec"
    assert results[0]["metadata_json"] is None
    assert results[0]["embedding"] == [1.5, -0.5]
    sql, params, _ = conn.executed[0]
    assert "ORDER BY embedding <=> %s::float8[]::vector ASC, timestamp DESC" in sql
    assert params == ("app-1", [1.5, -0.5], 5)
    assert conn.cursor_calls == conn.cursor_close_calls == 1


def test_search_entries_fts_success_fallback_and_undefined_table(caplog: pytest.LogCaptureFixture) -> None:
    config, conn, _ = _make_config(adk_config={"memory_use_fts": True})
    store = Pg8000ADKMemoryStore(config)

    conn.queue_result(rows=[_sample_row_tuple()], columns=_MEMORY_COLUMNS, rowcount=1)
    results = store.search_entries("memory", "app-1", "user-1", limit=7)
    assert len(results) == 1
    fts_sql, fts_params, _ = conn.executed[0]
    assert "ts_rank(to_tsvector('english', content_text), plainto_tsquery('english', %s))" in fts_sql
    assert fts_params == ("memory", "app-1", "user-1", "memory", 7)

    conn.executed.clear()
    conn.rollback_calls = 0
    conn.queue_error(make_pg_database_error("42704", 'text search configuration "english" does not exist'))
    conn.queue_result(rows=[_sample_row_tuple()], columns=_MEMORY_COLUMNS, rowcount=1)
    with caplog.at_level(logging.WARNING):
        fallback_results = store.search_entries("memory", "app-1", "user-1", limit=4)

    assert len(fallback_results) == 1
    assert conn.rollback_calls == 1
    assert len(conn.executed) == 2
    assert "content_text ILIKE %s" in conn.executed[1][0]
    assert conn.executed[1][1] == ("app-1", "user-1", "%memory%", 4)
    assert "falling back to simple search" in caplog.text

    conn.executed.clear()
    conn.rollback_calls = 0
    conn.queue_error(make_pg_database_error("42P01", 'relation "adk_memory" does not exist'))
    missing_results = store.search_entries("memory", "app-1", "user-1")
    assert missing_results == []
    assert conn.rollback_calls == 1
    assert len(conn.executed) == 1
    assert conn.cursor_calls == conn.cursor_close_calls


def test_search_entries_simple_undefined_table_and_non_42p01_error() -> None:
    config, conn, _ = _make_config(adk_config={"memory_use_fts": False})
    store = Pg8000ADKMemoryStore(config)

    conn.queue_error(make_pg_database_error("42P01", 'relation "adk_memory" does not exist'))
    assert store.search_entries("hello", "app-1", "user-1") == []
    assert conn.rollback_calls == 1

    conn.queue_error(make_pg_database_error("42703", 'column "bad_col" of relation "adk_memory" does not exist'))
    with pytest.raises(Exception, match="bad_col"):
        store.search_entries("hello", "app-1", "user-1")
    assert conn.rollback_calls == 2
    assert conn.cursor_calls == conn.cursor_close_calls


def test_delete_entries_by_session() -> None:
    config, conn, _ = _make_config()
    store = Pg8000ADKMemoryStore(config)

    conn.queue_result(rowcount=3)
    deleted = store.delete_entries_by_session("sess-1", "app-1", "user-1")
    assert deleted == 3
    assert conn.commit_calls == 1
    sql, params, _ = conn.executed[0]
    assert sql == 'DELETE FROM "adk_memory" WHERE session_id = %s AND app_name = %s AND user_id = %s'
    assert params == ("sess-1", "app-1", "user-1")

    conn.queue_result(rowcount=-1)
    assert store.delete_entries_by_session("sess-2", "app-1", "user-1") == 0
    assert conn.cursor_calls == conn.cursor_close_calls == 2


@pytest.mark.parametrize(
    ("app_name", "scope", "expected_where", "expected_params"),
    [
        (None, None, "inserted_at < CURRENT_TIMESTAMP - (%s * INTERVAL '1 day')", (30,)),
        ("app-1", None, "inserted_at < CURRENT_TIMESTAMP - (%s * INTERVAL '1 day') AND app_name = %s", (30, "app-1")),
        (None, "user", "inserted_at < CURRENT_TIMESTAMP - (%s * INTERVAL '1 day') AND scope = %s", (30, "user")),
        (
            "app-1",
            "app",
            "inserted_at < CURRENT_TIMESTAMP - (%s * INTERVAL '1 day') AND app_name = %s AND scope = %s",
            (30, "app-1", "app"),
        ),
    ],
)
def test_delete_entries_older_than(
    app_name: str | None, scope: str | None, expected_where: str, expected_params: tuple[Any, ...]
) -> None:
    config, conn, _ = _make_config()
    store = Pg8000ADKMemoryStore(config)

    conn.queue_result(rowcount=2)
    deleted = store.delete_entries_older_than(30, app_name=app_name, scope=scope)
    assert deleted == 2
    assert conn.commit_calls == 1
    assert conn.cursor_calls == conn.cursor_close_calls == 1
    sql, params, _ = conn.executed[0]
    assert sql == f'DELETE FROM "adk_memory" WHERE {expected_where}'
    assert params == expected_params


@pytest.mark.parametrize("bad_days", [True, "7", 3.5])
def test_delete_entries_older_than_rejects_non_int(bad_days: Any) -> None:
    config, conn, _ = _make_config()
    store = Pg8000ADKMemoryStore(config)

    with pytest.raises(TypeError, match="days must be an integer"):
        store.delete_entries_older_than(bad_days)
    assert conn.cursor_calls == 0


def test_decode_row_normalizes_json_and_vector() -> None:
    now = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    decoded = Pg8000ADKMemoryStore._decode_row({
        "id": "mem-9",
        "session_id": "sess-9",
        "app_name": "app-9",
        "user_id": "user-9",
        "event_id": "evt-9",
        "author": "user",
        "timestamp": now,
        "content_json": '{"parts": [{"text": "decoded"}]}',
        "content_text": "decoded",
        "metadata_json": '{"tag": "x"}',
        "inserted_at": now,
        "embedding": "[0.1, 0.2, 0.3]",
    })
    assert decoded["scope"] == "user"
    assert decoded["content_json"] == {"parts": [{"text": "decoded"}]}
    assert decoded["metadata_json"] == {"tag": "x"}
    assert decoded["embedding"] == [0.1, 0.2, 0.3]


def test_insert_memory_entries_autocommit_atomic_commit_and_rollback() -> None:
    observed_autocommit: list[bool] = []
    call_index = 0

    def _handler(_op: str, _args: Any, _stream: Any) -> Any:
        nonlocal call_index
        call_index += 1
        observed_autocommit.append(conn.autocommit)
        if call_index == 3:
            raise RuntimeError("mid-batch failure")
        return ([], None, 1)

    conn = FakePg8000Connection(autocommit=True, execute_handler=_handler)
    config, _, _ = _make_config(conn=conn)
    store = Pg8000ADKMemoryStore(config)

    inserted = store.insert_memory_entries([
        _sample_entry(entry_id="mem-1", event_id="evt-1"),
        _sample_entry(entry_id="mem-2", event_id="evt-2"),
    ])
    assert inserted == 2
    assert observed_autocommit == [False, False]
    assert conn.autocommit is True
    assert conn.commit_calls == 1
    assert conn.rollback_calls == 0

    observed_autocommit.clear()
    with pytest.raises(RuntimeError, match="mid-batch failure"):
        store.insert_memory_entries([
            _sample_entry(entry_id="mem-3", event_id="evt-3"),
            _sample_entry(entry_id="mem-4", event_id="evt-4"),
        ])
    assert observed_autocommit == [False]
    assert conn.autocommit is True
    assert conn.commit_calls == 1
    assert conn.rollback_calls == 1


@pytest.mark.parametrize(
    "action",
    [lambda s: s.delete_entries_by_session("sess-1", "app-1", "user-1"), lambda s: s.delete_entries_older_than(7)],
)
def test_single_statement_memory_deletes_skip_commit_when_autocommit_enabled(action: Any) -> None:
    config, conn, _ = _make_config(conn=FakePg8000Connection(autocommit=True))
    conn.queue_result(rowcount=2)
    store = Pg8000ADKMemoryStore(config)

    assert action(store) == 2
    assert conn.commit_calls == 0
    assert conn.autocommit is True


def test_search_entries_hybrid_uses_read_config_probe_when_primary_unprobed() -> None:
    primary_config, primary_conn, _ = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=None)
    read_config, read_conn, _ = _make_config(adk_config={"enable_bm25": True}, pg_textsearch_available=True)
    read_conn.queue_result(rows=[_sample_row_tuple()], columns=_MEMORY_COLUMNS, rowcount=1)

    store = Pg8000ADKMemoryStore(primary_config, read_config=read_config)
    results = store.search_entries("memory", "app-1", "user-1", embedding=[0.25, 0.5])

    assert len(results) == 1
    assert results[0]["id"] == "mem-1"
    assert primary_conn.executed == []
    assert len(read_conn.executed) == 1


def test_search_entries_simple_escapes_like_wildcards() -> None:
    """Simple ILIKE memory search escapes backslash, percent, and underscore."""
    config, conn, _ = _make_config(adk_config={"enable_bm25": False})
    conn.queue_result(rows=[], columns=_MEMORY_COLUMNS, rowcount=0)

    Pg8000ADKMemoryStore(config).search_entries("100%_x\\y", "app-1", "user-1")

    _, params, _ = conn.executed[-1]
    assert "%100\\%\\_x\\\\y%" in params
