"""Unit tests for CockroachDB asyncpg ADK store extension configuration."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from typing import Any, NotRequired, Self, cast, get_args, get_origin
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest

from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgConfig
from sqlspec.adapters.cockroach_asyncpg.adk import (
    CockroachAsyncpgADKConfig,
    CockroachAsyncpgADKMemoryStore,
    CockroachAsyncpgADKStore,
)
from sqlspec.adapters.cockroach_asyncpg.adk.store import _cockroach_hash_shard_clause
from sqlspec.config import ADKConfig
from sqlspec.exceptions import ImproperConfigurationError, SerializationConflictError


def _mock_config(adk_config: dict[str, object] | None = None) -> MagicMock:
    config = MagicMock()
    config.extension_config = {"adk": adk_config or {}}
    return config


def test_cockroach_asyncpg_adk_config_types_adapter_local_optimizations() -> None:
    """Cockroach ADK optimizations are typed on the adapter-local extension config."""

    assert cast("Any", ADKConfig).__optional_keys__ <= cast("Any", CockroachAsyncpgADKConfig).__optional_keys__

    expected_types: dict[str, object] = {
        "table_locality": str,
        "session_table_locality": str,
        "events_table_locality": str,
        "app_state_table_locality": str,
        "user_state_table_locality": str,
        "metadata_table_locality": str,
        "memory_table_locality": str,
        "enable_hash_sharded_indexes": bool,
        "hash_shard_bucket_count": int,
        "enable_storing_indexes": bool,
        "enable_memory_trigram_index": bool,
    }
    for feature_name, expected_type in expected_types.items():
        annotation = cast("Any", CockroachAsyncpgADKConfig.__annotations__[feature_name])
        assert get_origin(annotation) is NotRequired
        assert get_args(annotation) == (expected_type,)


@pytest.mark.anyio
async def test_cockroach_asyncpg_adk_tables_use_plain_schema_by_default() -> None:
    """Cockroach ADK optimization DDL stays opt-in through adapter-local extension config."""

    store = CockroachAsyncpgADKStore(_mock_config())
    memory_store = CockroachAsyncpgADKMemoryStore(_mock_config())

    session_sql = await store._sessions_table_ddl()
    events_sql = await store._events_table_ddl()
    memory_sql = await memory_store._memory_table_ddl()

    assert "LOCALITY" not in session_sql
    assert "LOCALITY" not in events_sql
    assert "LOCALITY" not in memory_sql
    assert "USING HASH" not in session_sql
    assert "USING HASH" not in events_sql
    assert "USING HASH" not in memory_sql
    assert "STORING (" not in session_sql
    assert "STORING (" not in events_sql
    assert "gin_trgm_ops" not in memory_sql


@pytest.mark.anyio
async def test_cockroach_asyncpg_adk_tables_apply_locality_hash_and_storing_indexes() -> None:
    """Cockroach ADK extension settings enable CockroachDB-specific table and index DDL."""

    config = _mock_config({
        "table_locality": 'LOCALITY REGIONAL BY TABLE IN "us-east1"',
        "events_table_locality": "LOCALITY REGIONAL BY ROW",
        "enable_hash_sharded_indexes": True,
        "hash_shard_bucket_count": 8,
        "enable_storing_indexes": True,
    })
    store = CockroachAsyncpgADKStore(config)

    session_sql = await store._sessions_table_ddl()
    events_sql = await store._events_table_ddl()

    assert 'LOCALITY REGIONAL BY TABLE IN "us-east1"' in session_sql
    assert "LOCALITY REGIONAL BY ROW" in events_sql
    assert "idx_adk_session_update_time" in session_sql
    assert "ON adk_session(update_time DESC) USING HASH WITH (bucket_count = 8)" in session_sql
    assert "ON adk_event(session_id, timestamp ASC) USING HASH WITH (bucket_count = 8)" in events_sql
    assert "STORING (state, create_time, update_time)" in session_sql
    assert "STORING (invocation_id, event_data)" in events_sql


@pytest.mark.anyio
async def test_cockroach_asyncpg_memory_table_applies_trigram_index_and_locality() -> None:
    """Cockroach memory search DDL is enabled from extension_config["adk"], not driver features."""

    config = _mock_config({"memory_table_locality": "LOCALITY GLOBAL", "enable_memory_trigram_index": True})
    memory_store = CockroachAsyncpgADKMemoryStore(config)

    sql = await memory_store._memory_table_ddl()

    assert "LOCALITY GLOBAL" in sql
    assert "idx_adk_memory_content_trgm" in sql
    assert "ON adk_memory USING GIN (content_text gin_trgm_ops)" in sql


class _RecordingConnection:
    """Captures the SQL and bound parameters issued against CockroachDB asyncpg."""

    def __init__(self, *, status: str = "INSERT 0 1", row: "dict[str, Any] | None" = None) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.status = status
        self.row = row

    async def fetch(self, sql: str, *params: Any) -> "list[Any]":
        self.calls.append((sql, params))
        return [self.row] if self.row is not None else []

    async def fetchrow(self, sql: str, *params: Any) -> "dict[str, Any] | None":
        self.calls.append((sql, params))
        return self.row

    async def execute(self, sql: str, *params: Any) -> str:
        self.calls.append((sql, params))
        return self.status

    def transaction(self) -> Any:
        return nullcontext()

    async def __aenter__(self) -> "Self":
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


def _session_store_with_connection() -> "tuple[CockroachAsyncpgADKStore, _RecordingConnection]":
    conn = _RecordingConnection()
    config = _mock_config()
    config.provide_connection = lambda *_a, **_k: conn
    return CockroachAsyncpgADKStore(config), conn


async def test_cockroach_asyncpg_list_sessions_binds_order_and_page() -> None:
    """Explicit ordering renders inline while page bounds bind as numbered parameters."""
    store, conn = _session_store_with_connection()

    await store.list_sessions("app", "u1", order_by="create_time", descending=False, limit=10, offset=20)

    sql, params = conn.calls[0]
    assert _normalized(sql) == (
        "SELECT id, app_name, user_id, state, create_time, update_time "
        "FROM adk_session WHERE app_name = $1 AND user_id = $2 "
        "ORDER BY create_time ASC, id ASC LIMIT $3 OFFSET $4"
    )
    assert params == ("app", "u1", 10, 20)


async def test_cockroach_asyncpg_list_sessions_defaults_to_recent_first_without_a_page() -> None:
    """The default listing keeps recent-first ordering and binds no page values."""
    store, conn = _session_store_with_connection()

    await store.list_sessions("app")

    sql, params = conn.calls[0]
    assert _normalized(sql).endswith("WHERE app_name = $1 ORDER BY update_time DESC, id DESC")
    assert params == ("app",)


async def test_cockroach_asyncpg_list_sessions_numbers_page_placeholders_without_a_user_filter() -> None:
    """Page placeholders follow the scope parameters that are actually present."""
    store, conn = _session_store_with_connection()

    await store.list_sessions("app", limit=5)

    sql, params = conn.calls[0]
    assert _normalized(sql).endswith("ORDER BY update_time DESC, id DESC LIMIT $2 OFFSET $3")
    assert params == ("app", 5, 0)


async def test_cockroach_asyncpg_list_sessions_zero_limit_never_opens_a_connection() -> None:
    """A zero limit short-circuits before any database work."""
    store, conn = _session_store_with_connection()

    assert await store.list_sessions("app", limit=0) == []
    assert conn.calls == []


@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"order_by": "id"}, id="unknown-order-column"),
        pytest.param({"limit": -1}, id="negative-limit"),
        pytest.param({"limit": True}, id="boolean-limit"),
        pytest.param({"offset": 5}, id="unbounded-offset"),
    ],
)
async def test_cockroach_asyncpg_list_sessions_rejects_invalid_options_before_connecting(
    options: "dict[str, Any]",
) -> None:
    """Invalid ordering or paging fails before a connection is acquired."""
    store, conn = _session_store_with_connection()

    with pytest.raises(ValueError):
        await store.list_sessions("app", **options)

    assert conn.calls == []


def test_cockroach_asyncpg_adk_hash_shard_bucket_count_validation() -> None:
    """Invalid hash_shard_bucket_count must raise ValueError matching litestar store."""
    bad_config = CockroachAsyncpgADKConfig(enable_hash_sharded_indexes=True, hash_shard_bucket_count=-1)
    with pytest.raises(ValueError, match="hash_shard_bucket_count"):
        _cockroach_hash_shard_clause(bad_config)


@pytest.mark.parametrize("use_fts", [False, True])
async def test_cockroach_asyncpg_adk_memory_search_with_embedding(use_fts: bool) -> None:
    """Embedding arguments retain text search against the canonical memory schema."""
    executed_sql: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeConn:
        async def fetch(self, sql: str, *params: Any) -> list[Any]:
            executed_sql.append((sql, params))
            return []

    class _FakeCtx:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *_args: Any) -> None:
            return None

    config = CockroachAsyncpgConfig(extension_config={"adk": {"enable_memory": True, "memory_use_fts": use_fts}})
    object.__setattr__(config, "provide_connection", MagicMock(return_value=_FakeCtx()))
    store = CockroachAsyncpgADKMemoryStore(config)

    await store.search_entries(query="hello", app_name="app", user_id="u1", embedding=[0.1, 0.2, 0.3])
    assert len(executed_sql) == 1
    sql, params = executed_sql[0]
    assert "plainto_tsquery" in sql if use_fts else "content_text ILIKE" in sql
    assert params == ("app", "u1", "hello" if use_fts else "%hello%", 20)

    assert await store.search_entries("", "app", "u1", embedding=[0.1]) == []
    assert len(executed_sql) == 1


@pytest.mark.parametrize(("owner_type", "owner_id"), [("INTEGER", 42), ("UUID", UUID(int=1))])
async def test_cockroach_asyncpg_memory_batch_preserves_owner_type(
    owner_type: str, owner_id: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scalar owner bind retains integer and UUID ownership contracts."""
    conn = MagicMock()
    conn.execute = AsyncMock(return_value="INSERT 0 1")
    context = MagicMock()
    context.__aenter__.return_value = conn
    monkeypatch.setattr(CockroachAsyncpgConfig, "provide_connection", lambda *_a, **_k: context)
    config = CockroachAsyncpgConfig(extension_config={"adk": {"owner_id_column": f"owner_id {owner_type}"}})
    now = datetime.now(UTC)
    entry = {
        "id": "mem-1",
        "session_id": "sess-1",
        "app_name": "app",
        "user_id": "u1",
        "scope": "user",
        "event_id": "evt-1",
        "author": "user",
        "timestamp": now,
        "content_json": {"text": "hello"},
        "content_text": "hello",
        "metadata_json": None,
        "inserted_at": now,
        "embedding": None,
    }

    assert await CockroachAsyncpgADKMemoryStore(config).insert_memory_entries([cast("Any", entry)], owner_id) == 1

    sql, *params = conn.execute.call_args.args
    assert "author, $13, timestamp" in _normalized(sql)
    assert params[-1] == owner_id
    assert params[0] == ["mem-1"]


async def test_cockroach_asyncpg_session_companions_use_qualified_identity() -> None:
    """Session and event companion DDL uses schema-qualified index names without table DDL or commits."""
    config = _mock_config({"session_table": "app.sessions", "events_table": "app.events"})
    driver = MagicMock()
    driver.execute_script = AsyncMock()
    driver.commit = AsyncMock()
    store = CockroachAsyncpgADKStore(config)

    await store.reconcile_companion_objects_async(driver)

    statements = [_normalized(call.args[0]) for call in driver.execute_script.call_args_list]
    assert statements == [
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_app_user ON app.sessions(app_name, user_id);",
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_update_time ON app.sessions(update_time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_state ON app.sessions USING GIN (state) WHERE state != '{}'::jsonb;",
        "CREATE INDEX IF NOT EXISTS idx_app_events_session ON app.events(session_id, timestamp ASC);",
        "CREATE INDEX IF NOT EXISTS idx_app_events_event_data ON app.events USING GIN (event_data);",
        "CREATE INDEX IF NOT EXISTS idx_app_events_app_timestamp ON app.events(app_name, timestamp ASC);",
    ]
    assert all("CREATE TABLE" not in sql for sql in statements)
    driver.commit.assert_not_called()


@pytest.mark.parametrize(
    ("adk_config", "expected_names"),
    [
        pytest.param({"enable_memory": False}, [], id="disabled"),
        pytest.param(
            {"enable_memory": True},
            ["idx_adk_memory_app_scope_user_time", "idx_adk_memory_scope", "idx_adk_memory_session"],
            id="default",
        ),
        pytest.param(
            {"enable_memory": True, "memory_use_fts": True, "enable_memory_trigram_index": True},
            [
                "idx_adk_memory_app_scope_user_time",
                "idx_adk_memory_scope",
                "idx_adk_memory_session",
                "idx_adk_memory_fts",
                "idx_adk_memory_content_trgm",
            ],
            id="fts-and-trigram",
        ),
    ],
)
async def test_cockroach_asyncpg_memory_companions_follow_settings(
    adk_config: dict[str, object], expected_names: list[str]
) -> None:
    """Memory companion indexes follow enable_memory, FTS, and trigram settings."""
    driver = MagicMock()
    driver.execute_script = AsyncMock()
    driver.commit = AsyncMock()
    store = CockroachAsyncpgADKMemoryStore(_mock_config(adk_config))

    await store.reconcile_companion_objects_async(driver)

    statements = [_normalized(call.args[0]) for call in driver.execute_script.call_args_list]
    assert len(statements) == len(expected_names)
    for statement, index_name in zip(statements, expected_names, strict=True):
        assert f"CREATE INDEX IF NOT EXISTS {index_name} ON adk_memory" in statement
    driver.commit.assert_not_called()


async def test_cockroach_asyncpg_companions_carry_tuning_clauses() -> None:
    """Hash-sharded and STORING clauses propagate into companion index statements."""
    config = _mock_config({"enable_hash_sharded_indexes": True, "enable_storing_indexes": True})
    driver = MagicMock()
    driver.execute_script = AsyncMock()
    store = CockroachAsyncpgADKStore(config)

    await store.reconcile_companion_objects_async(driver)

    statements = [_normalized(call.args[0]) for call in driver.execute_script.call_args_list]
    assert (
        "CREATE INDEX IF NOT EXISTS idx_adk_session_app_user "
        "ON adk_session(app_name, user_id) STORING (state, create_time, update_time);"
    ) in statements
    assert (
        "CREATE INDEX IF NOT EXISTS idx_adk_session_update_time ON adk_session(update_time DESC) USING HASH;"
    ) in statements
    assert (
        "CREATE INDEX IF NOT EXISTS idx_adk_event_session "
        "ON adk_event(session_id, timestamp ASC) USING HASH STORING (invocation_id, event_data);"
    ) in statements


async def test_cockroach_asyncpg_prepare_installs_nothing() -> None:
    """CockroachDB memory stores install zero PostgreSQL extensions during schema or reconcile prep."""
    driver = MagicMock()
    driver.execute_script = AsyncMock()
    store = CockroachAsyncpgADKMemoryStore(_mock_config({"enable_memory": True}))

    await store.prepare_schema_async(driver)
    await store.prepare_reconcile_async(driver)

    driver.execute_script.assert_not_called()


@pytest.mark.parametrize(
    ("adk_config", "expected_key"),
    [
        pytest.param({"enable_bm25": True}, "enable_bm25", id="bm25"),
        pytest.param({"vector_index_type": "hnsw"}, "vector_index_type", id="vector-index"),
    ],
)
def test_cockroach_asyncpg_rejects_unsupported_search_settings(
    adk_config: dict[str, object], expected_key: str
) -> None:
    """Unsupported PostgreSQL vector/BM25 settings raise ImproperConfigurationError before DDL."""
    with pytest.raises(ImproperConfigurationError, match=expected_key):
        CockroachAsyncpgConfig(extension_config={"adk": cast("Any", adk_config)})


@pytest.mark.parametrize(
    ("renew_for", "expect_update"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero"),
        pytest.param(-1, False, id="negative"),
        pytest.param(timedelta(milliseconds=500), True, id="subsecond"),
        pytest.param(30, True, id="positive-int"),
    ],
)
async def test_cockroach_asyncpg_get_session_renews_only_for_positive_durations(
    renew_for: "int | timedelta | None", expect_update: bool
) -> None:
    now = datetime.now(UTC)
    conn = _RecordingConnection(
        row={"id": "s1", "app_name": "app", "user_id": "u1", "state": {}, "create_time": now, "update_time": now}
    )
    config = _mock_config()
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)

    result = await store.get_session("app", "u1", "s1", renew_for=renew_for)

    assert result is not None
    sql, params = conn.calls[0]
    if expect_update:
        assert _normalized(sql).startswith("UPDATE adk_session SET update_time = CURRENT_TIMESTAMP")
    else:
        assert _normalized(sql).startswith("SELECT id, app_name, user_id, state, create_time, update_time")
    assert params == ("app", "u1", "s1")


@pytest.mark.parametrize(("status", "should_raise"), [("INSERT 0 1", False), ("INSERT 0 0", True)])
async def test_cockroach_asyncpg_append_event_checks_session_ownership(status: str, should_raise: bool) -> None:
    conn = _RecordingConnection(status=status)
    config = _mock_config()
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)
    now = datetime.now(UTC)
    event_record = {
        "id": "evt-1",
        "app_name": "app",
        "user_id": "u1",
        "session_id": "s1",
        "invocation_id": "inv-1",
        "timestamp": now,
        "event_data": {"author": "user"},
    }

    if should_raise:
        with pytest.raises(ValueError, match="Session s1 not found"):
            await store.append_event(cast("Any", event_record))
    else:
        await store.append_event(cast("Any", event_record))

    sql, params = conn.calls[0]
    assert "WHERE EXISTS ( SELECT 1 FROM adk_session WHERE id = $4 AND app_name = $2 AND user_id = $3 )" in _normalized(
        sql
    )
    assert params[1:4] == ("app", "u1", "s1")


@pytest.mark.parametrize(
    ("record_overrides", "expect_mismatch"),
    [
        pytest.param({}, False, id="matching"),
        pytest.param({"app_name": "other-app"}, True, id="mismatched-app"),
        pytest.param({"user_id": "other-user"}, True, id="mismatched-user"),
        pytest.param({"session_id": "other-session"}, True, id="mismatched-session"),
    ],
)
async def test_cockroach_asyncpg_append_event_and_update_state_validates_scope_and_updates_first(
    record_overrides: dict[str, str], expect_mismatch: bool
) -> None:
    now = datetime.now(UTC)
    conn = _RecordingConnection(
        row={
            "id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "state": {"k": "v"},
            "create_time": now,
            "update_time": now,
        }
    )
    config = _mock_config()
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)
    event_record = {
        "id": "evt-1",
        "app_name": "app",
        "user_id": "u1",
        "session_id": "s1",
        "invocation_id": "inv-1",
        "timestamp": now,
        "event_data": {"author": "user"},
        **record_overrides,
    }

    if expect_mismatch:
        with pytest.raises(ValueError, match="event_record scope"):
            await store.append_event_and_update_state(cast("Any", event_record), "app", "u1", "s1", {"k": "v"})
        assert conn.calls == []
        return

    updated = await store.append_event_and_update_state(cast("Any", event_record), "app", "u1", "s1", {"k": "v"})
    assert updated["id"] == "s1"
    assert _normalized(conn.calls[0][0]).startswith("UPDATE adk_session")
    assert _normalized(conn.calls[1][0]).startswith("INSERT INTO adk_event")


async def test_cockroach_asyncpg_get_events_joins_on_session_and_owner_columns() -> None:
    store, conn = _session_store_with_connection()

    await store.get_events("app", "u1", "s1")

    sql, params = conn.calls[0]
    normalized = _normalized(sql)
    assert (
        "JOIN adk_session s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id" in normalized
    )
    assert "WHERE s.app_name = $1 AND s.user_id = $2 AND s.id = $3" in normalized
    assert params == ("app", "u1", "s1")


@pytest.mark.parametrize(
    ("app_name", "user_id", "expected_where", "expected_params"),
    [
        pytest.param(
            "app",
            "u1",
            "WHERE session_id = $1 AND app_name = $2 AND user_id = $3",
            ("s1", "app", "u1"),
            id="session-app-user",
        )
    ],
)
async def test_cockroach_asyncpg_delete_entries_by_session_scopes_predicates(
    app_name: str, user_id: str, expected_where: str, expected_params: tuple[str, ...]
) -> None:
    conn = _RecordingConnection(status="DELETE 2")
    config = _mock_config({"enable_memory": True})
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKMemoryStore(config)

    deleted = await store.delete_entries_by_session("s1", app_name=app_name, user_id=user_id)

    assert deleted == 2
    sql, params = conn.calls[0]
    assert _normalized(sql) == f"DELETE FROM adk_memory {expected_where}"
    assert params == expected_params


@pytest.mark.parametrize("owner_column", [None, "tenant_id UUID"])
async def test_cockroach_asyncpg_memory_ddl_and_insert_use_composite_dedup_and_targetless_conflict(
    owner_column: "str | None",
) -> None:
    conn = _RecordingConnection(status="INSERT 0 1")
    adk_cfg: dict[str, object] = {"enable_memory": True}
    if owner_column:
        adk_cfg["owner_id_column"] = owner_column
    config = _mock_config(adk_cfg)
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKMemoryStore(config)
    ddl = await store._memory_table_ddl()
    assert "event_id VARCHAR(128) NOT NULL," in ddl
    assert "event_id VARCHAR(128) NOT NULL UNIQUE" not in ddl
    assert "UNIQUE (app_name, user_id, event_id)" in ddl

    now = datetime.now(UTC)
    entry = {
        "id": "mem-1",
        "session_id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "scope": "user",
        "event_id": "evt-1",
        "author": "user",
        "timestamp": now,
        "content_json": {"text": "hello"},
        "content_text": "hello",
        "metadata_json": None,
        "inserted_at": now,
        "embedding": None,
    }
    await store.insert_memory_entries([cast("Any", entry)], owner_id="tenant-1")
    sql, _ = conn.calls[0]
    assert "ON CONFLICT DO NOTHING" in sql
    assert "ON CONFLICT (event_id)" not in sql


@pytest.mark.parametrize(("status", "expected"), [("DELETE OK", 0), ("", 0), ("DELETE 4", 4)])
async def test_cockroach_asyncpg_memory_delete_parses_status_rowcount_safely(status: str, expected: int) -> None:
    """Memory store deletes guard status strings before parsing affected row counts."""
    conn = _RecordingConnection(status=status)
    config = _mock_config({"enable_memory": True})
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKMemoryStore(config)

    assert await store.delete_entries_by_session("s1", "app", "user") == expected
    assert await store.delete_entries_older_than(7) == expected


class _SequencedCockroachConnection(_RecordingConnection):
    def __init__(
        self,
        *,
        fetchrow_queue: "list[dict[str, Any] | Exception | None] | None" = None,
        fetch_rows: "list[dict[str, Any]] | None" = None,
    ) -> None:
        super().__init__()
        self._fetchrow_queue = list(fetchrow_queue or [])
        self._fetch_rows = list(fetch_rows or [])

    async def fetchrow(self, sql: str, *params: Any) -> "dict[str, Any] | None":
        self.calls.append((sql, params))
        item = self._fetchrow_queue.pop(0) if self._fetchrow_queue else None
        if isinstance(item, Exception):
            raise item
        return item

    async def fetch(self, sql: str, *params: Any) -> "list[Any]":
        self.calls.append((sql, params))
        if self._fetchrow_queue and not self._fetch_rows:
            item = self._fetchrow_queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return [item] if item is not None else []
        return list(self._fetch_rows)


@pytest.mark.parametrize(
    ("app_delta", "user_delta", "queue_rows", "expected_state", "expect_for_update"),
    [
        pytest.param(
            None,
            None,
            [{"state": {"app:kept": "yes"}}, {"state": {"user:kept": 1}}],
            {"s": 1, "app:kept": "yes", "user:kept": 1},
            False,
            id="untouched-reads",
        ),
        pytest.param(
            {"app:added": 2, "app:null": None},
            {"user:flag": False},
            [{"state": {"app:kept": "yes", "app:null": "old"}}, {"state": {"user:kept": 1}}],
            {"s": 1, "app:kept": "yes", "app:added": 2, "app:null": None, "user:kept": 1, "user:flag": False},
            True,
            id="delta-merges",
        ),
    ],
)
async def test_cockroach_asyncpg_create_session_scoped_state_contract(
    app_delta: "dict[str, Any] | None",
    user_delta: "dict[str, Any] | None",
    queue_rows: "list[dict[str, Any]]",
    expected_state: "dict[str, Any]",
    expect_for_update: bool,
) -> None:
    """create_session reads untouched scopes or locks and merges deltas via ON CONFLICT DO NOTHING + FOR UPDATE."""
    now = datetime.now(UTC)
    session_row = {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": {"s": 1},
        "create_time": now,
        "update_time": now,
    }
    conn = _SequencedCockroachConnection(fetchrow_queue=[session_row, *queue_rows])
    config = _mock_config()
    config.driver_features = {
        "enable_auto_retry": True,
        "max_retries": 2,
        "retry_delay_base_ms": 0.0,
        "retry_delay_max_ms": 0.0,
    }
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)

    created = await store.create_session(
        "s1", "app", "u1", {"s": 1}, app_state_delta=app_delta, user_state_delta=user_delta
    )

    assert created["state"] == expected_state
    joined_sql = " | ".join(_normalized(sql) for sql, _ in conn.calls)
    assert ("FOR UPDATE" in joined_sql) is expect_for_update
    assert "UPSERT INTO" not in joined_sql


async def test_cockroach_asyncpg_append_retries_on_40001_and_locks_deterministically() -> None:
    """append_event_and_update_state retries full transaction on 40001 and locks app before user state."""
    now = datetime.now(UTC)
    session_row = {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": {"s": 2},
        "create_time": now,
        "update_time": now,
    }
    conn = _SequencedCockroachConnection(
        fetchrow_queue=[
            session_row,
            SerializationConflictError("restart transaction 40001"),
            session_row,
            {"state": {"app:keep": "a", "app:clear": "old"}},
            {"state": {"user:lang": "en"}},
        ]
    )
    config = _mock_config()
    config.driver_features = {
        "enable_auto_retry": True,
        "max_retries": 2,
        "retry_delay_base_ms": 0.0,
        "retry_delay_max_ms": 0.0,
        "enable_retry_logging": False,
    }
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)
    event_record = {
        "id": "evt-1",
        "app_name": "app",
        "user_id": "u1",
        "session_id": "s1",
        "invocation_id": "inv-1",
        "timestamp": now,
        "event_data": {"author": "user"},
    }

    updated = await store.append_event_and_update_state(
        cast("Any", event_record),
        "app",
        "u1",
        "s1",
        {"s": 2},
        app_state_delta={"app:new": 1, "app:clear": None},
        user_state_delta={"user:mode": "fast"},
    )

    assert updated["state"] == {
        "s": 2,
        "app:keep": "a",
        "app:new": 1,
        "app:clear": None,
        "user:lang": "en",
        "user:mode": "fast",
    }
    sqls = [_normalized(sql) for sql, _ in conn.calls]
    assert sum(1 for sql in sqls if sql.startswith("UPDATE adk_session")) == 2
    assert not any("UPSERT INTO" in sql for sql in sqls)
    assert "ON CONFLICT (app_name) DO NOTHING" in sqls[6]
    assert "SELECT state FROM adk_app_state WHERE app_name = $1 FOR UPDATE" in sqls[7]
    assert "ON CONFLICT (app_name, user_id) DO NOTHING" in sqls[9]
    assert "SELECT state FROM adk_user_state WHERE app_name = $1 AND user_id = $2 FOR UPDATE" in sqls[10]


async def test_cockroach_asyncpg_get_events_limit_queries_desc_and_reverses_to_asc() -> None:
    """get_events(limit=N) queries newest N descending and reverses to ascending order."""
    t2 = datetime(2026, 1, 2, tzinfo=UTC)
    t3 = datetime(2026, 1, 3, tzinfo=UTC)
    rows = [
        {
            "id": "evt-3",
            "session_id": "s1",
            "invocation_id": "i3",
            "timestamp": t3,
            "event_data": {},
            "app_name": "app",
            "user_id": "u1",
        },
        {
            "id": "evt-2",
            "session_id": "s1",
            "invocation_id": "i2",
            "timestamp": t2,
            "event_data": {},
            "app_name": "app",
            "user_id": "u1",
        },
    ]
    conn = _SequencedCockroachConnection(fetch_rows=rows)
    config = _mock_config()
    config.provide_connection = lambda *_a, **_k: conn
    store = CockroachAsyncpgADKStore(config)

    events = await store.get_events("app", "u1", "s1", after_timestamp=datetime(2026, 1, 1, tzinfo=UTC), limit=2)

    sql, params = conn.calls[0]
    assert "JOIN adk_session s" in _normalized(sql)
    assert "ORDER BY e.timestamp DESC, e.id DESC LIMIT $5" in _normalized(sql)
    assert params == ("app", "u1", "s1", datetime(2026, 1, 1, tzinfo=UTC), 2)
    assert [e["id"] for e in events] == ["evt-2", "evt-3"]


async def test_cockroach_asyncpg_memory_simple_search_escapes_like_wildcards() -> None:
    """Simple ILIKE memory search escapes backslash, percent, and underscore."""
    executed_sql: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeConn:
        async def fetch(self, sql: str, *params: Any) -> list[Any]:
            executed_sql.append((sql, params))
            return []

    class _FakeCtx:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *_args: Any) -> None:
            return None

    config = CockroachAsyncpgConfig(extension_config={"adk": {"enable_memory": True, "memory_use_fts": False}})
    object.__setattr__(config, "provide_connection", MagicMock(return_value=_FakeCtx()))
    store = CockroachAsyncpgADKMemoryStore(config)

    await store.search_entries(query="100%_x\\y", app_name="app", user_id="u1")

    _, params = executed_sql[0]
    assert params[2] == "%100\\%\\_x\\\\y%"
