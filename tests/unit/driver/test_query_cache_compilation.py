"""Tests for SQL query caching functionality."""

import sqlite3
import threading
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
from sqlglot import parse_one

from sqlspec import ObservabilityConfig
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.base import SQLSpec
from sqlspec.config import LifecycleConfig
from sqlspec.core import SQL, OperationProfile, OperationType, ParameterProfile, ProcessedState
from sqlspec.core.cache import CachedQuery, QueryCache
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.exceptions import SQLSpecError
from sqlspec.observability import LoggingConfig, StatementEvent


def _make_cached(
    compiled_sql: str = "SELECT 1",
    param_count: int = 0,
    operation_type: OperationType = "SELECT",
    operation_profile: OperationProfile | None = None,
    parameter_profile: ParameterProfile | None = None,
    processed_state: ProcessedState | None = None,
    input_named_parameters: tuple[str, ...] = (),
) -> CachedQuery:
    if operation_profile is None:
        operation_profile = OperationProfile(returns_rows=True, modifies_rows=False)
    if processed_state is None:
        processed_state = ProcessedState(
            compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type
        )
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=parameter_profile or ParameterProfile(),
        input_named_parameters=input_named_parameters,
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=operation_profile,
        param_count=param_count,
        processed_state=processed_state,
    )


@pytest.fixture
def cached_async_cursor(
    sqlite_sync_driver: Any, aiosqlite_async_driver: Any, monkeypatch: Any
) -> Generator[tuple[Any, Any, list[str], AsyncMock], None, None]:
    raw_cursor = sqlite_sync_driver.connection.cursor()
    cursor = Mock(spec=["execute", "fetchall", "rowcount", "description"])
    cursor.rowcount = 0

    def execute(sql: str, params: Any = ()) -> None:
        raw_cursor.execute(sql, params)
        cursor.description = raw_cursor.description
        cursor.rowcount = raw_cursor.rowcount

    cursor.execute = Mock(side_effect=execute)
    cursor.fetchall = raw_cursor.fetchall

    @asynccontextmanager
    async def with_cursor(_connection: Any) -> AsyncGenerator[Any, None]:
        yield cursor

    async def dispatch(_cursor: Any, statement: SQL) -> Any:
        return sqlite_sync_driver.dispatch_execute(raw_cursor, statement)

    fallback = AsyncMock(side_effect=dispatch)
    monkeypatch.setattr(aiosqlite_async_driver, "with_cursor", with_cursor)
    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute", fallback)
    statements: list[str] = []
    sqlite_sync_driver.connection.set_trace_callback(statements.append)
    try:
        yield aiosqlite_async_driver, cursor, statements, fallback
    finally:
        sqlite_sync_driver.connection.set_trace_callback(None)
        raw_cursor.close()


@pytest.mark.anyio
@pytest.mark.parametrize("returns_rows", [True, False], ids=["select", "insert"])
async def test_async_cache_hit_missing_cursor_capability_dispatches_once(
    cached_async_cursor: Any, returns_rows: bool
) -> None:
    driver, cursor, statements, fallback = cached_async_cursor
    delattr(cursor, "fetchall" if returns_rows else "rowcount")
    sql = "SELECT ? AS value" if returns_rows else "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type="SELECT" if returns_rows else "INSERT",
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
    )
    result = await AsyncDriverAdapterBase._execute_cache_hit_with_cursor(driver, sql, ("once",), cached)

    assert len([statement for statement in statements if statement.startswith(("SELECT", "INSERT"))]) == 1
    fallback.assert_awaited_once()
    cursor.execute.assert_not_called()
    if returns_rows:
        assert result.get_data() == [{"value": "once"}]
    else:
        assert result.rows_affected == 1


@pytest.mark.anyio
async def test_aiosqlite_cached_dml_does_not_read_proxy_metadata(aiosqlite_async_driver: Any, monkeypatch: Any) -> None:
    await aiosqlite_async_driver.execute("CREATE TABLE worker_metadata (id INTEGER PRIMARY KEY)")

    class MetadataForbiddenCursor:
        async def execute(self, _sql: str, _params: tuple[Any, ...]) -> None:
            return None

        @property
        def rowcount(self) -> int:
            raise AssertionError("proxy rowcount read on event-loop thread")

        @property
        def lastrowid(self) -> int:
            raise AssertionError("proxy lastrowid read on event-loop thread")

    class MetadataForbiddenContext:
        async def __aenter__(self) -> MetadataForbiddenCursor:
            return MetadataForbiddenCursor()

        async def __aexit__(self, *_args: object) -> None:
            return None

    monkeypatch.setattr(aiosqlite_async_driver, "with_cursor", lambda _connection: MetadataForbiddenContext())
    cached = _make_cached(
        compiled_sql="INSERT INTO worker_metadata (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
        processed_state=ProcessedState(
            compiled_sql="INSERT INTO worker_metadata (id) VALUES (?)",
            execution_parameters=[1],
            parsed_expression=parse_one("INSERT INTO worker_metadata (id) VALUES (?)", read="sqlite"),
            operation_type="INSERT",
        ),
    )

    result = await aiosqlite_async_driver._execute_cache_hit(
        "INSERT INTO worker_metadata (id) VALUES (?)", (1,), cached
    )

    assert result.last_inserted_id == 1


@pytest.mark.anyio
async def test_async_execute_cached_statement_re_raises_mapped_exception(
    aiosqlite_async_driver: Any, monkeypatch: Any
) -> None:
    import aiosqlite

    async def _fake_dispatch_execute(cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise aiosqlite.OperationalError("boom")

    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute", _fake_dispatch_execute)
    statement = SQL("SELECT ?", (1,), statement_config=aiosqlite_async_driver.statement_config)
    statement.compile()

    with pytest.raises(SQLSpecError, match="AIOSQLite operational error: boom"):
        await aiosqlite_async_driver._execute_cached_statement(statement)


@pytest.mark.anyio
async def test_async_execute_cache_hit_re_raises_mapped_exception(
    aiosqlite_async_driver: Any, monkeypatch: Any
) -> None:
    import aiosqlite

    await aiosqlite_async_driver.execute("CREATE TABLE t (id INTEGER)")

    def fail_on_worker(*_args: object, **_kwargs: object) -> object:
        raise aiosqlite.OperationalError("boom")

    monkeypatch.setattr("sqlspec.adapters.aiosqlite.driver.execute_and_resolve_metadata", fail_on_worker)

    cached = _make_cached(
        compiled_sql="INSERT INTO t (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
        processed_state=ProcessedState(
            compiled_sql="INSERT INTO t (id) VALUES (?)", execution_parameters=[1], operation_type="INSERT"
        ),
    )

    with pytest.raises(SQLSpecError, match="AIOSQLite operational error: boom"):
        await aiosqlite_async_driver._execute_cache_hit("INSERT INTO t (id) VALUES (?)", (1,), cached)


def test_query_cache_lru_eviction_after_final() -> None:
    """QueryCache LRU eviction still works after final/native annotations."""
    cache = QueryCache(max_size=2)
    cache.set("SELECT 1", _make_cached("SELECT 1"))
    cache.set("SELECT 2", _make_cached("SELECT 2"))

    assert len(cache) == 2

    cache.set("SELECT 3", _make_cached("SELECT 3"))

    assert len(cache) == 2
    assert cache.get("SELECT 1") is None
    assert cache.get("SELECT 2") is not None
    assert cache.get("SELECT 3") is not None


def test_query_cache_zero_size_is_noop() -> None:
    """Zero-sized caches should ignore inserts instead of raising."""
    cache = QueryCache(max_size=0)

    cache.set("SELECT 1", _make_cached("SELECT 1"))

    assert len(cache) == 0
    assert cache.get("SELECT 1") is None


def test_release_pooled_statement_uses_direct_pooled_attribute(sqlite_sync_driver: Any) -> None:
    """_release_pooled_statement reads SQL._pooled directly."""
    statement = SQL("SELECT 1")

    sqlite_sync_driver._release_pooled_statement(statement)

    processed = ProcessedState(compiled_sql="SELECT 1", execution_parameters=[])
    pooled = SQL._create_cached_direct("SELECT 1", sqlite_sync_driver.statement_config, processed)

    sqlite_sync_driver._release_pooled_statement(pooled)
    assert pooled._pooled is True


def test_compiled_statement_compiled_from_cache_uses_direct_attribute(sqlite_sync_driver: Any) -> None:
    """Processed cache-copy statements use direct _compiled_from_cache access."""
    statement = SQL("SELECT ?", (1,), statement_config=sqlite_sync_driver.statement_config)
    statement.compile()
    copied = statement.copy(parameters=(2,))
    assert copied._compiled_from_cache is True

    compiled, prepared = sqlite_sync_driver._compiled_statement(
        copied, sqlite_sync_driver.statement_config, flatten_single_parameters=False
    )

    assert compiled.compiled_sql == "SELECT ?"
    assert prepared == [2]


def test_compiled_statement_cache_direct_uses_direct_attribute(sqlite_sync_driver: Any) -> None:
    """Cache-direct statements use direct _is_cache_direct access."""
    processed = ProcessedState(compiled_sql="SELECT ?", execution_parameters=(1,), operation_type="SELECT")
    statement = SQL._create_cached_direct("SELECT ?", sqlite_sync_driver.statement_config, processed)
    assert statement._is_cache_direct is True

    compiled, prepared = sqlite_sync_driver._compiled_statement(
        statement, sqlite_sync_driver.statement_config, flatten_single_parameters=False
    )

    assert compiled.compiled_sql == "SELECT ?"
    assert prepared == (1,)


def test_pooled_statement_cleared_when_attached_to_sql_result(sqlite_sync_driver: Any) -> None:
    """build_statement_result clears _pooled so result.statement is not returned to the pool."""
    processed = ProcessedState(compiled_sql="SELECT 1", execution_parameters=[], operation_type="SELECT")
    pooled = SQL._create_cached_direct("SELECT 1", sqlite_sync_driver.statement_config, processed)
    assert pooled._pooled is True

    result = sqlite_sync_driver.build_statement_result(pooled, sqlite_sync_driver.create_execution_result(None))
    assert result.statement is pooled
    assert pooled._pooled is False

    sqlite_sync_driver._release_pooled_statement(pooled)
    assert result.statement.raw_sql == "SELECT 1"


def test_refresh_statement_cache_state_allows_none_observability(sqlite_sync_driver: Any) -> None:
    """_refresh_statement_cache_state enables cache when _observability is None."""
    original_obs = sqlite_sync_driver._observability
    try:
        sqlite_sync_driver._observability = None
        sqlite_sync_driver._refresh_statement_cache_state()
        assert sqlite_sync_driver._stmt_cache_enabled is True
    finally:
        sqlite_sync_driver._observability = original_obs
        sqlite_sync_driver._refresh_statement_cache_state()


def test_cache_statement_command_not_cached(sqlite_sync_driver: Any) -> None:
    """_cache_statement must refuse statements with undetermined COMMAND operation or missing AST."""
    sqlite_sync_driver._stmt_cache_enabled = True

    unparsed = SQL("SELECT ?::INTEGER AS i", 1, statement_config=sqlite_sync_driver.statement_config)
    unparsed._processed_state = ProcessedState(
        compiled_sql="SELECT ?::INTEGER AS i", execution_parameters=[1], parsed_expression=None, operation_type="SELECT"
    )
    sqlite_sync_driver._cache_statement(unparsed)
    assert sqlite_sync_driver._stmt_cache.get("SELECT ?::INTEGER AS i") is None

    command_stmt = SQL("VACUUM", statement_config=sqlite_sync_driver.statement_config)
    command_stmt.compile()
    sqlite_sync_driver._cache_statement(command_stmt)
    assert sqlite_sync_driver._stmt_cache.get("VACUUM") is None


def test_fast_path_shapes_sync(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    """Parameterless and scalar/varargs positional calls route through the statement cache while StatementFilter bypasses it."""
    sqlite_sync_driver._stmt_cache_enabled = True
    sqlite_sync_driver.execute("CREATE TABLE t_shapes (id INTEGER, label TEXT)")
    sqlite_sync_driver.execute("INSERT INTO t_shapes (id, label) VALUES (?, ?)", (1, "one"))

    cache_hits: list[str] = []
    raw_hits: list[str] = []
    original_hit = sqlite_sync_driver._cache_hit_executor
    original_raw = sqlite_sync_driver._raw_select_executor

    def tracked_hit(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> Any:
        cache_hits.append(sql)
        return original_hit(connection, sql, params, cached, config, state)

    def tracked_raw(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> Any:
        raw_hits.append(sql)
        return original_raw(connection, sql, params, cached, config, state)

    monkeypatch.setattr(sqlite_sync_driver, "_cache_hit_executor", tracked_hit)
    monkeypatch.setattr(sqlite_sync_driver, "_raw_select_executor", tracked_raw)

    r1_no_param = sqlite_sync_driver.execute("SELECT 1 AS v")
    r2_no_param = sqlite_sync_driver.execute("SELECT 1 AS v")
    assert r1_no_param.get_data() == r2_no_param.get_data() == [{"v": 1}]
    assert "SELECT 1 AS v" in cache_hits

    raw_hits.clear()
    assert sqlite_sync_driver.select_value("SELECT ? AS v", 42) == 42
    assert sqlite_sync_driver.select_value("SELECT ? AS v", 99) == 99
    assert "SELECT ? AS v" in raw_hits

    raw_hits.clear()
    assert sqlite_sync_driver.select_value("SELECT ? AS s", "hello") == "hello"
    assert sqlite_sync_driver.select_value("SELECT ? AS s", "world") == "world"
    assert "SELECT ? AS s" in raw_hits

    raw_hits.clear()
    assert sqlite_sync_driver.select_value("SELECT ? AS b", b"bytes") == b"bytes"
    assert sqlite_sync_driver.select_value("SELECT ? AS b", b"more") == b"more"
    assert "SELECT ? AS b" in raw_hits

    raw_hits.clear()
    assert sqlite_sync_driver.select_value("SELECT ? AS n", None) is None
    assert sqlite_sync_driver.select_value("SELECT ? AS n", None) is None
    assert "SELECT ? AS n" in raw_hits

    raw_hits.clear()
    assert sqlite_sync_driver.select_one("SELECT ? AS a, ? AS b", 1, "two") == {"a": 1, "b": "two"}
    assert sqlite_sync_driver.select_one("SELECT ? AS a, ? AS b", 3, "four") == {"a": 3, "b": "four"}
    assert "SELECT ? AS a, ? AS b" in raw_hits

    cache_hits.clear()
    raw_hits.clear()
    r1_filtered = sqlite_sync_driver.execute("SELECT id, label FROM t_shapes", LimitOffsetFilter(10, 0))
    r2_filtered = sqlite_sync_driver.execute("SELECT id, label FROM t_shapes", LimitOffsetFilter(10, 0))
    assert r1_filtered.get_data() == r2_filtered.get_data() == [{"id": 1, "label": "one"}]
    assert cache_hits == []
    assert raw_hits == []


@pytest.mark.anyio
async def test_fast_path_shapes_async(aiosqlite_async_driver: Any, monkeypatch: Any) -> None:
    """Async parameterless and scalar/varargs positional calls route through the statement cache while StatementFilter bypasses it."""
    aiosqlite_async_driver._stmt_cache_enabled = True
    await aiosqlite_async_driver.execute("CREATE TABLE t_shapes (id INTEGER, label TEXT)")
    await aiosqlite_async_driver.execute("INSERT INTO t_shapes (id, label) VALUES (?, ?)", (1, "one"))

    cache_hits: list[str] = []
    raw_hits: list[str] = []
    original_hit = aiosqlite_async_driver._cache_hit_executor
    original_raw = aiosqlite_async_driver._raw_select_executor

    async def tracked_hit(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> Any:
        cache_hits.append(sql)
        return await original_hit(connection, sql, params, cached, config, state)

    async def tracked_raw(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> Any:
        raw_hits.append(sql)
        return await original_raw(connection, sql, params, cached, config, state)

    monkeypatch.setattr(aiosqlite_async_driver, "_cache_hit_executor", tracked_hit)
    monkeypatch.setattr(aiosqlite_async_driver, "_raw_select_executor", tracked_raw)

    r1_no_param = await aiosqlite_async_driver.execute("SELECT 1 AS v")
    r2_no_param = await aiosqlite_async_driver.execute("SELECT 1 AS v")
    assert r1_no_param.get_data() == r2_no_param.get_data() == [{"v": 1}]
    assert "SELECT 1 AS v" in cache_hits

    raw_hits.clear()
    assert await aiosqlite_async_driver.select_value("SELECT ? AS v", 42) == 42
    assert await aiosqlite_async_driver.select_value("SELECT ? AS v", 99) == 99
    assert "SELECT ? AS v" in raw_hits

    raw_hits.clear()
    assert await aiosqlite_async_driver.select_value("SELECT ? AS s", "hello") == "hello"
    assert await aiosqlite_async_driver.select_value("SELECT ? AS s", "world") == "world"
    assert "SELECT ? AS s" in raw_hits

    raw_hits.clear()
    assert await aiosqlite_async_driver.select_value("SELECT ? AS b", b"bytes") == b"bytes"
    assert await aiosqlite_async_driver.select_value("SELECT ? AS b", b"more") == b"more"
    assert "SELECT ? AS b" in raw_hits

    raw_hits.clear()
    assert await aiosqlite_async_driver.select_value("SELECT ? AS n", None) is None
    assert await aiosqlite_async_driver.select_value("SELECT ? AS n", None) is None
    assert "SELECT ? AS n" in raw_hits

    raw_hits.clear()
    assert await aiosqlite_async_driver.select_one("SELECT ? AS a, ? AS b", 1, "two") == {"a": 1, "b": "two"}
    assert await aiosqlite_async_driver.select_one("SELECT ? AS a, ? AS b", 3, "four") == {"a": 3, "b": "four"}
    assert "SELECT ? AS a, ? AS b" in raw_hits

    cache_hits.clear()
    raw_hits.clear()
    r1_filtered = await aiosqlite_async_driver.execute("SELECT id, label FROM t_shapes", LimitOffsetFilter(10, 0))
    r2_filtered = await aiosqlite_async_driver.execute("SELECT id, label FROM t_shapes", LimitOffsetFilter(10, 0))
    assert r1_filtered.get_data() == r2_filtered.get_data() == [{"id": 1, "label": "one"}]
    assert cache_hits == []
    assert raw_hits == []


def test_statement_cache_shared_across_sessions(tmp_path: Any, monkeypatch: Any) -> None:
    """Sessions opened from the same database config share StatementCacheHolder, QueryCache, and rebind processor."""
    db_file = tmp_path / "shared_cache.db"
    spec = SQLSpec()
    config = SqliteConfig(connection_config={"database": str(db_file)})
    spec.add_config(config)

    try:
        with spec.provide_session(config) as session1:
            session1.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            session1.execute("INSERT INTO items (id, name) VALUES (?, ?)", (1, "alpha"))
            session1.execute("INSERT INTO items (id, name) VALUES (?, ?)", (2, "beta"))
            r1 = session1.select_one("SELECT id, name FROM items WHERE id = ?", 1)
            assert r1 == {"id": 1, "name": "alpha"}
            cache1 = session1._stmt_cache
            processor1 = session1._stmt_cache_rebind_processor
            holder1 = session1._cache_holder

        with spec.provide_session(config) as session2:
            assert session2._stmt_cache is cache1
            assert session2._stmt_cache_rebind_processor is processor1
            assert session2._cache_holder is holder1

            hit_calls: list[str] = []
            original_raw = cast("Any", session2._raw_select_executor)

            def tracked_raw(
                connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any
            ) -> Any:
                hit_calls.append(sql)
                return original_raw(connection, sql, params, cached, config, state)

            monkeypatch.setattr(session2, "_raw_select_executor", tracked_raw)
            r2 = session2.select_one("SELECT id, name FROM items WHERE id = ?", 2)
            assert r2 == {"id": 2, "name": "beta"}
            assert hit_calls == ["SELECT id, name FROM items WHERE id = ?"]
    finally:
        config.close_pool()


def test_statement_cache_shared_across_sessions_isolated_and_thread_safe(tmp_path: Any) -> None:
    """Different configs have isolated StatementCacheHolders, standalone drivers work, and concurrent access is thread-safe."""
    spec = SQLSpec()
    cfg_a = SqliteConfig(connection_config={"database": str(tmp_path / "a.db")})
    cfg_b = SqliteConfig(connection_config={"database": str(tmp_path / "b.db")})
    spec.add_config(cfg_a)
    spec.add_config(cfg_b)

    try:
        with spec.provide_session(cfg_a) as s_a, spec.provide_session(cfg_b) as s_b:
            assert s_a._cache_holder is not s_b._cache_holder
            assert s_a._stmt_cache is not s_b._stmt_cache
            s_a.execute("SELECT 1 AS a")
            assert s_b._stmt_cache.get("SELECT 1 AS a") is None

            errors: list[Exception] = []
            holder = s_a._cache_holder

            def worker(tid: int) -> None:
                try:
                    for idx in range(50):
                        sql = f"SELECT {idx % 16} AS v"
                        stmt = SQL(sql, statement_config=s_a.statement_config)
                        holder.set_statement(sql, stmt)
                        _ = holder.get_statement(sql)
                        holder.query_cache.set(sql, _make_cached(compiled_sql=sql))
                        _ = holder.query_cache.get(sql)
                        holder.set_row_count_hint(sql, tid + idx)
                        _ = holder.get_row_count_hint(sql)
                        holder.set_bulk_insert_sql(sql, ("t", "c"))
                        _ = holder.get_bulk_insert_sql(sql)
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert errors == []
    finally:
        cfg_a.close_pool()
        cfg_b.close_pool()

    raw_conn = sqlite3.connect(":memory:")
    try:
        standalone = SqliteDriver(connection=raw_conn)
        assert standalone._cache_holder is not None
        assert standalone.select_value("SELECT ? AS v", 7) == 7
        assert standalone._stmt_cache.get("SELECT ? AS v") is not None
    finally:
        raw_conn.close()


def test_fast_path_with_observability_sync(tmp_path: Any, monkeypatch: Any) -> None:
    """Fast path stays enabled with observability active and emits matching events and error hooks."""
    events: list[StatementEvent] = []
    starts: list[dict[str, Any]] = []
    completes: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []

    obs = ObservabilityConfig(
        statement_observers=(events.append,),
        lifecycle=cast(
            "LifecycleConfig",
            {"on_query_start": [starts.append], "on_query_complete": [completes.append], "on_error": [errors.append]},
        ),
        logging=LoggingConfig(include_sql_hash=True),
    )
    spec = SQLSpec()
    config = SqliteConfig(connection_config={"database": str(tmp_path / "obs_sync.db")}, observability_config=obs)
    spec.add_config(config)

    try:
        with spec.provide_session(config) as session:
            assert session._stmt_cache_enabled is True
            session.execute("CREATE TABLE obs_items (id INTEGER PRIMARY KEY, label TEXT)")

            events.clear()
            starts.clear()
            completes.clear()
            errors.clear()

            hit_calls: list[str] = []
            original_hit = type(session)._execute_cache_hit

            def tracked_hit(self_driver: Any, sql: str, params: Any, cached: CachedQuery) -> Any:
                hit_calls.append(sql)
                return original_hit(self_driver, sql, params, cached)

            monkeypatch.setattr(type(session), "_execute_cache_hit", tracked_hit)

            insert_sql = "INSERT INTO obs_items (id, label) VALUES (?, ?)"
            session.execute(insert_sql, (1, "alpha"))
            session.execute(insert_sql, (2, "beta"))
            assert hit_calls == [insert_sql]
            assert len(events) == 2
            assert len(starts) == 2
            assert len(completes) == 2

            ev1, ev2 = events[0], events[1]
            assert ev1.sql == ev2.sql == insert_sql
            assert ev1.driver == ev2.driver == "SqliteDriver"
            assert ev1.operation == ev2.operation == "INSERT"
            assert ev1.execution_mode == ev2.execution_mode
            assert ev1.is_many == ev2.is_many is False
            assert ev1.is_script == ev2.is_script is False
            assert ev1.rows_affected == ev2.rows_affected == 1
            assert ev1.sql_hash is not None
            assert ev1.sql_hash == ev2.sql_hash
            assert type(ev1.parameters) is type(ev2.parameters)
            assert starts[0]["sql"] == starts[1]["sql"] == insert_sql
            assert starts[0]["operation"] == starts[1]["operation"] == "INSERT"
            assert completes[0]["rows_affected"] == completes[1]["rows_affected"] == 1

            events.clear()
            starts.clear()
            completes.clear()
            hit_calls.clear()

            select_sql = "SELECT id, label FROM obs_items WHERE id = ?"
            r1 = session.select_one(select_sql, (1,))
            r2 = session.select_one(select_sql, (1,))
            assert r1 == r2 == {"id": 1, "label": "alpha"}
            assert hit_calls == [select_sql]
            assert len(events) == 2
            s_ev1, s_ev2 = events[0], events[1]
            assert s_ev1.sql == s_ev2.sql == select_sql
            assert s_ev1.parameters == s_ev2.parameters == [1]
            assert s_ev1.driver == s_ev2.driver == "SqliteDriver"
            assert s_ev1.operation == s_ev2.operation == "SELECT"
            assert s_ev1.execution_mode == s_ev2.execution_mode
            assert s_ev1.is_many == s_ev2.is_many is False
            assert s_ev1.is_script == s_ev2.is_script is False
            assert s_ev1.rows_affected == s_ev2.rows_affected == 1
            assert s_ev1.sql_hash == s_ev2.sql_hash
            assert starts[0] == starts[1]
            assert completes[0] == completes[1]

            with pytest.raises(SQLSpecError):
                session.execute(insert_sql, (1, "duplicate"))
            assert len(errors) == 1
            assert isinstance(errors[0]["exception"], SQLSpecError)
            assert errors[0]["sql"] == insert_sql

            transformed_cfg = session.statement_config.replace(
                statement_transformers=((lambda expr, ctx: (expr, ctx)),)
            )
            transformed_drv = SqliteDriver(connection=session.connection, statement_config=transformed_cfg)
            assert transformed_drv._stmt_cache_enabled is False
    finally:
        config.close_pool()
