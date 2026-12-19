# pyright: reportPrivateUsage = false
"""Tests for SQL query caching functionality."""

import gc
import sqlite3
import threading
from collections import UserDict
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import attrs
import msgspec
import pydantic
import pytest
from sqlglot import parse_one

from sqlspec import ObservabilityConfig
from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver
from sqlspec.adapters.aiosqlite.core import normalize_lastrowid as aiosqlite_normalize_lastrowid
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.adapters.sqlite.core import normalize_lastrowid as sqlite_normalize_lastrowid
from sqlspec.base import SQLSpec
from sqlspec.config import LifecycleConfig
from sqlspec.core import (
    SQL,
    CachedStatement,
    OperationProfile,
    OperationType,
    ParameterInfo,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
    TypedParameter,
    build_null_pruning_transform,
    clear_all_caches,
    get_cache,
)
from sqlspec.core.cache import CachedQuery, QueryCache
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.parameters._declared import ParameterDeclaration
from sqlspec.core.parameters._processor import ParameterProcessor, type_coercion_fallbacks
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver import (
    AsyncCachedStatementExecutor,
    BaseAsyncExceptionHandler,
    BaseSyncExceptionHandler,
    ExecutionResult,
    SyncCachedStatementExecutor,
)
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import (
    _CLOSED_CONNECTION,
    CommonDriverAttributesMixin,
    _callable_cache_key,
    _check_declared_parameters,
    _raise_database_exception,
    cache_hit_hooks_unchanged,
    run_cached_execute_many,
    run_cached_execution,
)
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, MultipleResultsFoundError, NotFoundError, SQLSpecError
from sqlspec.observability import LoggingConfig, ObservabilityRuntime, StatementEvent
from tests.conftest import is_compiled, requires_patchable_internals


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


def test_sync_execute_cache_hit_uses_fast_path(sqlite_sync_driver, monkeypatch) -> None:
    """Test that direct cache execution uses the fast path bypassing dispatch_execute."""
    sqlite_sync_driver.execute("CREATE TABLE t (id INTEGER)")

    # We want to verify it bypasses dispatch_execute
    def _fake_dispatch_execute(cursor: Any, statement: Any) -> Any:
        pytest.fail("dispatch_execute should not be called on fast path")

    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute", _fake_dispatch_execute)

    cached = _make_cached(
        compiled_sql="INSERT INTO t (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
        processed_state=ProcessedState(
            compiled_sql="INSERT INTO t (id) VALUES (?)", execution_parameters=[1], operation_type="INSERT"
        ),
    )

    result = sqlite_sync_driver._execute_cache_hit("INSERT INTO t (id) VALUES (?)", (1,), cached)
    assert result.operation_type == "INSERT"
    assert result.rows_affected == 1


_FAST_PATH_CASES = pytest.mark.parametrize(
    ("statement", "args", "kwargs", "override"),
    [
        pytest.param("SELECT ? AS n", ((1,),), {}, False, id="tuple"),
        pytest.param("SELECT :id AS n", ({"id": 1},), {}, False, id="dict"),
        pytest.param("SELECT :id AS n", (), {"id": 1}, False, id="kwargs"),
        pytest.param("SELECT ? AS n", ((1,),), {}, True, id="config-override"),
    ],
)


@_FAST_PATH_CASES
def test_execute_uses_fast_path_when_eligible(
    sqlite_sync_driver: SqliteDriver, statement: str, args: tuple[Any, ...], kwargs: dict[str, Any], override: bool
) -> None:
    driver = sqlite_sync_driver
    driver._stmt_cache_enabled = True
    driver.execute(statement, (0,) if "?" in statement else {"id": 0})
    config = driver.statement_config.replace() if override else None
    result = driver.execute(statement, *args, statement_config=config, **kwargs)
    assert result.statement._is_cache_direct is not override
    assert result.statement.raw_sql == statement
    assert result.get_data() == [{"n": 1}]


def test_execute_populates_fast_path_cache_on_normal_path(sqlite_sync_driver) -> None:
    sqlite_sync_driver._stmt_cache_enabled = True

    assert sqlite_sync_driver._stmt_cache.get("SELECT ?") is None

    result = sqlite_sync_driver.execute("SELECT ?", (1,))

    cached = sqlite_sync_driver._stmt_cache.get("SELECT ?")
    assert cached is not None
    assert cached.param_count == 1
    assert cached.operation_type == "SELECT"
    assert result.operation_type == "SELECT"


def test_execute_cache_hit_rebinds_type_coercion_subclass(sqlite_sync_driver: Any) -> None:
    import json
    from collections import defaultdict

    sqlite_sync_driver._stmt_cache_enabled = True
    sqlite_sync_driver.execute("CREATE TABLE t (data TEXT)")

    statement = "INSERT INTO t (data) VALUES (?)"
    sqlite_sync_driver.execute(statement, (defaultdict(int, a=1),))
    sqlite_sync_driver.execute(statement, (defaultdict(int, b=2),))

    rows = sqlite_sync_driver.connection.execute("SELECT data FROM t ORDER BY data").fetchall()
    assert [json.loads(row[0]) for row in rows] == [{"a": 1}, {"b": 2}]


def test_prepare_statement_sql_object_cache_is_bounded(sqlite_sync_driver: Any) -> None:
    sqlite_sync_driver._stmt_cache_max_size = 2

    first = sqlite_sync_driver.prepare_statement("SELECT 1")
    second = sqlite_sync_driver.prepare_statement("SELECT 2")
    third = sqlite_sync_driver.prepare_statement("SELECT 3")

    assert first.raw_sql == "SELECT 1"
    assert second.raw_sql == "SELECT 2"
    assert third.raw_sql == "SELECT 3"
    assert list(sqlite_sync_driver._statement_cache) == ["SELECT 2", "SELECT 3"]


def test_cache_statement_skips_clone_when_raw_sql_already_cached(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    statement = SQL("SELECT ?", 1, statement_config=sqlite_sync_driver.statement_config)
    sqlite_sync_driver._compiled_statement(statement, sqlite_sync_driver.statement_config)

    assert sqlite_sync_driver._stmt_cache.get("SELECT ?") is not None

    monkeypatch.setattr(
        "sqlspec.driver._common._clone_processed_state",
        lambda *_args, **_kwargs: pytest.fail("duplicate store should not clone processed state"),
    )

    sqlite_sync_driver._cache_statement(statement)


@requires_patchable_internals
def test_stmt_cache_rebind_reuses_driver_owned_processor(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    parameter_profile = ParameterProfile([
        ParameterInfo("id", ParameterStyle.NAMED_COLON, position=31, ordinal=0, placeholder_text=":id")
    ])
    cached = _make_cached(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        param_count=1,
        parameter_profile=parameter_profile,
        input_named_parameters=("id",),
    )
    processor = sqlite_sync_driver._stmt_cache_rebind_processor
    calls: list[object] = []
    original_transform = ParameterProcessor.transform_cached_parameters

    def wrapped_transform(self: ParameterProcessor, *args: Any, **kwargs: Any) -> Any:
        calls.append(self)
        return original_transform(self, *args, **kwargs)

    monkeypatch.setattr(ParameterProcessor, "transform_cached_parameters", wrapped_transform)

    sqlite_sync_driver.stmt_cache_rebind({"id": 1}, cached)
    sqlite_sync_driver.stmt_cache_rebind({"id": 2}, cached)

    assert calls == [processor, processor]
    assert sqlite_sync_driver._stmt_cache_rebind_processor is processor


def test_compilation_cache_hit_skips_compile_and_cache_statement(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    clear_all_caches()
    statement = SQL("SELECT :id", id=2, statement_config=sqlite_sync_driver.statement_config)
    cached_statement = CachedStatement(compiled_sql="SELECT :id", parameters={"id": 1}, expression=statement.expression)
    dialect_key = str(statement.dialect) if statement.dialect else None
    get_cache().put_statement("cache-key", cached_statement, dialect_key)

    monkeypatch.setattr(sqlite_sync_driver, "_compile_cache_key", lambda *_args, **_kwargs: "cache-key")
    monkeypatch.setattr(SQL, "compile", lambda *_args, **_kwargs: pytest.fail("cache hit should not compile"))
    monkeypatch.setattr(
        sqlite_sync_driver,
        "_cache_statement",
        lambda *_args, **_kwargs: pytest.fail("cache hit should not rewrite the statement cache"),
    )

    compiled, prepared = sqlite_sync_driver._compiled_statement(
        statement, sqlite_sync_driver.statement_config, flatten_single_parameters=False
    )

    assert compiled.compiled_sql == "SELECT :id"
    assert prepared == {"id": 2}


def test_compilation_cache_hit_rebinds_dynamic_named_parameters(sqlite_sync_driver: Any) -> None:
    from sqlspec import SQLFileLoader
    from sqlspec.adapters.asyncpg.core import default_statement_config as asyncpg_statement_config

    clear_all_caches()
    loader = SQLFileLoader()
    loader.add_named_sql(
        "get-workspace-member",
        "SELECT * FROM workspace_members AS wm WHERE wm.member_id = :member_id",
        dialect="postgres",
    )

    first = sqlite_sync_driver.prepare_statement(
        loader.get_sql("get-workspace-member").where("wm.account_id = :account_id"),
        statement_config=asyncpg_statement_config,
        kwargs={"member_id": 1, "account_id": 10},
    )
    first_compiled, first_prepared = sqlite_sync_driver._compiled_statement(
        first, asyncpg_statement_config, flatten_single_parameters=False
    )

    second = sqlite_sync_driver.prepare_statement(
        loader.get_sql("get-workspace-member").where("wm.account_id = :account_id"),
        statement_config=asyncpg_statement_config,
        kwargs={"member_id": 2, "account_id": 20},
    )
    second_compiled, second_prepared = sqlite_sync_driver._compiled_statement(
        second, asyncpg_statement_config, flatten_single_parameters=False
    )

    assert first_compiled.compiled_sql == second_compiled.compiled_sql
    assert first_prepared == (1, 10)
    assert second_prepared == (2, 20)


def test_compilation_cache_miss_maps_dynamic_named_parameters_by_placeholder_order(sqlite_sync_driver: Any) -> None:
    from sqlspec import SQLFileLoader
    from sqlspec.adapters.asyncpg.core import default_statement_config as asyncpg_statement_config

    clear_all_caches()
    loader = SQLFileLoader()
    loader.add_named_sql(
        "get-workspace-member",
        "SELECT * FROM workspace_members AS wm WHERE wm.member_id = :member_id",
        dialect="postgres",
    )

    statement = sqlite_sync_driver.prepare_statement(
        loader.get_sql("get-workspace-member").where("wm.account_id = :account_id"),
        statement_config=asyncpg_statement_config,
        kwargs={"account_id": 10, "member_id": 1},
    )
    compiled, prepared = sqlite_sync_driver._compiled_statement(
        statement, asyncpg_statement_config, flatten_single_parameters=False
    )

    assert compiled.compiled_sql.endswith("WHERE wm.member_id = $1 AND wm.account_id = $2")
    assert prepared == (1, 10)


def test_sync_execute_cached_statement_re_raises_mapped_exception(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    import sqlite3

    def _fake_dispatch_execute(cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise sqlite3.OperationalError("boom")

    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute", _fake_dispatch_execute)
    statement = SQL("SELECT ?", (1,), statement_config=sqlite_sync_driver.statement_config)
    statement.compile()

    with pytest.raises(SQLSpecError, match="SQLite operational error: boom"):
        sqlite_sync_driver._execute_cached_statement(statement)


def test_sync_execute_cache_hit_re_raises_mapped_exception(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    import sqlite3

    sqlite_sync_driver.execute("CREATE TABLE t (id INTEGER)")

    # Wrap connection to allow patching 'execute'
    wrapped_conn = Mock(wraps=sqlite_sync_driver.connection)
    wrapped_conn.execute.side_effect = sqlite3.OperationalError("boom")
    monkeypatch.setattr(sqlite_sync_driver, "connection", wrapped_conn)

    cached = _make_cached(
        compiled_sql="INSERT INTO t (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
        processed_state=ProcessedState(
            compiled_sql="INSERT INTO t (id) VALUES (?)", execution_parameters=[1], operation_type="INSERT"
        ),
    )

    with pytest.raises(SQLSpecError, match="SQLite operational error: boom"):
        sqlite_sync_driver._execute_cache_hit("INSERT INTO t (id) VALUES (?)", (1,), cached)


def test_cached_execution_named_style_sets_needs_rebind(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    profile = ParameterProfile([ParameterInfo("id", ParameterStyle.NAMED_COLON, 0, 0, ":id")])
    cached = _make_cached(
        compiled_sql="SELECT :id",
        param_count=1,
        parameter_profile=profile,
        processed_state=ProcessedState(
            compiled_sql="SELECT :id", execution_parameters=[1], operation_type="SELECT", parameter_profile=profile
        ),
    )
    sqlite_sync_driver._stmt_cache.set("SELECT :id", cached)
    sqlite_sync_driver._stmt_cache_enabled = True
    called = False

    def _fake_rebind(params: tuple[Any, ...] | list[Any], cached_query: CachedQuery) -> dict[str, Any]:
        nonlocal called
        called = True
        assert params == (1,)
        assert cached_query is cached
        return {"id": params[0]}

    monkeypatch.setattr(sqlite_sync_driver, "stmt_cache_rebind", _fake_rebind)

    result = run_cached_execution(sqlite_sync_driver, "SELECT :id", (1,))

    assert result is not None
    assert called is True


@pytest.mark.anyio
@_FAST_PATH_CASES
async def test_async_execute_uses_fast_path_when_eligible(
    aiosqlite_async_driver: AiosqliteDriver,
    statement: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    override: bool,
) -> None:
    driver = aiosqlite_async_driver
    driver._stmt_cache_enabled = True
    await driver.execute(statement, (0,) if "?" in statement else {"id": 0})
    config = driver.statement_config.replace() if override else None
    result = await driver.execute(statement, *args, statement_config=config, **kwargs)
    assert result.statement._is_cache_direct is not override
    assert result.statement.raw_sql == statement
    assert result.get_data() == [{"n": 1}]


@pytest.mark.anyio
async def test_async_execute_populates_fast_path_cache_on_normal_path(aiosqlite_async_driver: Any) -> None:
    aiosqlite_async_driver._stmt_cache_enabled = True

    assert aiosqlite_async_driver._stmt_cache.get("SELECT ?") is None

    result = await aiosqlite_async_driver.execute("SELECT ?", (1,))

    cached = aiosqlite_async_driver._stmt_cache.get("SELECT ?")
    assert cached is not None
    assert cached.param_count == 1
    assert cached.operation_type == "SELECT"
    assert result.operation_type == "SELECT"


@pytest.mark.anyio
async def test_async_execute_cache_hit_uses_cursor_fast_path(aiosqlite_async_driver: Any, monkeypatch: Any) -> None:
    """Async direct cache execution should bypass adapter dispatch when cursor.execute is awaitable."""
    await aiosqlite_async_driver.execute("CREATE TABLE t (id INTEGER)")

    async def _fake_dispatch_execute(cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        pytest.fail("dispatch_execute should not be called on async direct fast path")

    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute", _fake_dispatch_execute)

    cached = _make_cached(
        compiled_sql="INSERT INTO t (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
        processed_state=ProcessedState(
            compiled_sql="INSERT INTO t (id) VALUES (?)", execution_parameters=[1], operation_type="INSERT"
        ),
    )

    result = await aiosqlite_async_driver._execute_cache_hit("INSERT INTO t (id) VALUES (?)", (1,), cached)

    assert result.operation_type == "INSERT"
    assert result.rows_affected == 1


@pytest.fixture
def cached_sync_cursor(sqlite_sync_driver: Any, monkeypatch: Any) -> Generator[Any, None, None]:
    raw_cursor = sqlite_sync_driver.connection.cursor()
    cursor = Mock(spec=["execute", "fetchall", "rowcount", "description"])
    cursor.rowcount = 0

    def execute(sql: str, params: Any = ()) -> None:
        raw_cursor.execute(sql, params)
        cursor.description = raw_cursor.description
        cursor.rowcount = raw_cursor.rowcount

    cursor.execute = Mock(side_effect=execute)
    cursor.fetchall = raw_cursor.fetchall

    @contextmanager
    def with_cursor(_connection: Any) -> Generator[Any, None, None]:
        yield cursor

    dispatch = sqlite_sync_driver.dispatch_execute
    fallback = Mock(side_effect=lambda _cursor, statement: dispatch(raw_cursor, statement))
    monkeypatch.setattr(sqlite_sync_driver, "with_cursor", with_cursor)
    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute", fallback)
    statements: list[str] = []
    sqlite_sync_driver.connection.set_trace_callback(statements.append)
    try:
        yield sqlite_sync_driver, cursor, statements, fallback
    finally:
        sqlite_sync_driver.connection.set_trace_callback(None)
        raw_cursor.close()


@pytest.mark.parametrize("error_type", [AttributeError, NotImplementedError])
@pytest.mark.parametrize("stage", ["execute", "fetchall", "collect_rows", "resolve_rowcount", "build_statement_result"])
def test_sync_cache_hit_does_not_retry_after_execute(
    cached_sync_cursor: Any, monkeypatch: Any, error_type: type[Exception], stage: str
) -> None:
    driver, cursor, statements, fallback = cached_sync_cursor
    error = error_type("failure after SQL execution")
    execute = cursor.execute

    def execute_then_error(sql: str, params: Any) -> None:
        execute(sql, params)
        if stage == "execute":
            raise error

    cursor.execute = execute_then_error
    if stage == "fetchall":
        cursor.fetchall = Mock(side_effect=error)
    elif stage == "build_statement_result":
        monkeypatch.setattr(driver, "build_statement_result", Mock(side_effect=error))
        monkeypatch.setattr(driver, "build_cached_select_result", Mock(side_effect=error))
    elif stage != "execute":
        monkeypatch.setattr(driver, stage, Mock(side_effect=error))
    returns_rows = stage not in {"execute", "resolve_rowcount"}
    sql = "SELECT ? AS value" if returns_rows else "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        operation_type="SELECT" if returns_rows else "INSERT",
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
    )
    with pytest.raises(error_type) as exc_info:
        SyncDriverAdapterBase._execute_cache_hit(driver, sql, ("once",), cached)

    assert exc_info.value is error
    assert len([statement for statement in statements if statement.startswith(("SELECT", "INSERT"))]) == 1
    fallback.assert_not_called()


def test_sync_cache_hit_insert_executes_once(cached_sync_cursor: Any) -> None:
    driver, cursor, statements, fallback = cached_sync_cursor
    sql = "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )
    result = SyncDriverAdapterBase._execute_cache_hit(driver, sql, ("once",), cached)

    assert result.rows_affected == 1
    assert len([statement for statement in statements if statement.startswith("INSERT")]) == 1
    fallback.assert_not_called()
    cursor.execute("SELECT COUNT(*) FROM users WHERE name = ?", ("once",))
    assert cursor.fetchall() == [(1,)]


@pytest.mark.parametrize("row_format", ["tuple", "dict", "record"])
def test_sync_cache_hit_preserves_row_format(cached_sync_cursor: Any, row_format: str) -> None:
    driver, cursor, statements, fallback = cached_sync_cursor
    fetchall = cursor.fetchall

    def fetch_rows() -> list[Any]:
        rows: list[Any] = fetchall()
        if row_format == "tuple":
            return rows
        mappings = [{"name": row[1], "id": row[0]} for row in rows]
        return [UserDict(row) for row in mappings] if row_format == "record" else mappings

    cursor.fetchall = Mock(side_effect=fetch_rows)
    sql = "SELECT id, name FROM users ORDER BY id"
    result = SyncDriverAdapterBase._execute_cache_hit(driver, sql, (), _make_cached(compiled_sql=sql))

    assert result.get_data() == [{"id": 1, "name": "test"}, {"id": 2, "name": "example"}]
    assert result.column_names == ["id", "name"]
    assert statements == [sql]
    cursor.fetchall.assert_called_once_with()
    fallback.assert_not_called()


@pytest.mark.parametrize("missing_capability", ["execute", "fetchall", "rowcount"])
def test_sync_cache_hit_missing_cursor_capability_dispatches_once(
    cached_sync_cursor: Any, missing_capability: str
) -> None:
    driver, cursor, statements, fallback = cached_sync_cursor
    execute = cursor.execute
    delattr(cursor, missing_capability)
    returns_rows = missing_capability != "rowcount"
    sql = "SELECT ? AS value" if returns_rows else "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        operation_type="SELECT" if returns_rows else "INSERT",
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
    )
    result = SyncDriverAdapterBase._execute_cache_hit(driver, sql, ("once",), cached)

    assert len([statement for statement in statements if statement.startswith(("SELECT", "INSERT"))]) == 1
    fallback.assert_called_once()
    execute.assert_not_called()
    if returns_rows:
        assert result.get_data() == [{"value": "once"}]
    else:
        assert result.rows_affected == 1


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
@pytest.mark.parametrize("awaitable_result", [False, True], ids=["sync", "awaitable-wrapper"])
async def test_async_cache_hit_executes_once(
    cached_async_cursor: Any, returns_rows: bool, awaitable_result: bool
) -> None:
    driver, cursor, statements, fallback = cached_async_cursor
    if awaitable_result:
        execute = cursor.execute

        async def execute_async(sql: str, params: Any) -> None:
            execute(sql, params)

        cursor.execute = lambda sql, params: execute_async(sql, params)
        if returns_rows:
            fetchall = cursor.fetchall

            async def fetchall_async() -> Any:
                return fetchall()

            cursor.fetchall = fetchall_async

    sql = "SELECT ? AS value" if returns_rows else "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type="SELECT" if returns_rows else "INSERT",
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
    )
    result = await AsyncDriverAdapterBase._execute_cache_hit_with_cursor(driver, sql, ("once",), cached)

    executed = [statement for statement in statements if statement.startswith(("SELECT", "INSERT"))]
    assert len(executed) == 1
    fallback.assert_not_called()
    if returns_rows:
        assert result.get_data() == [{"value": "once"}]
    else:
        assert result.rows_affected == 1
        if awaitable_result:
            await cursor.execute("SELECT COUNT(*) FROM users WHERE name = ?", ("once",))
        else:
            cursor.execute("SELECT COUNT(*) FROM users WHERE name = ?", ("once",))
        assert cursor.fetchall() == [(1,)]


@pytest.mark.anyio
@pytest.mark.parametrize("error_type", [AttributeError, NotImplementedError])
@pytest.mark.parametrize("stage", ["execute", "fetchall", "collect_rows", "resolve_rowcount", "build_statement_result"])
async def test_async_cache_hit_does_not_retry_after_execute(
    cached_async_cursor: Any, monkeypatch: Any, error_type: type[Exception], stage: str
) -> None:
    driver, cursor, statements, fallback = cached_async_cursor
    error = error_type("failure after SQL execution")
    execute = cursor.execute

    async def execute_async(sql: str, params: Any) -> None:
        execute(sql, params)
        if stage == "execute":
            raise error

    cursor.execute = execute_async
    if stage == "fetchall":
        cursor.fetchall = Mock(side_effect=error)
    elif stage == "build_statement_result":
        monkeypatch.setattr(driver, "build_statement_result", Mock(side_effect=error))
        monkeypatch.setattr(driver, "build_cached_select_result", Mock(side_effect=error))
    elif stage != "execute":
        monkeypatch.setattr(driver, stage, Mock(side_effect=error))

    returns_rows = stage not in {"execute", "resolve_rowcount"}
    sql = "SELECT ? AS value" if returns_rows else "INSERT INTO users (name) VALUES (?)"
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type="SELECT" if returns_rows else "INSERT",
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
    )
    with pytest.raises(error_type) as exc_info:
        await AsyncDriverAdapterBase._execute_cache_hit_with_cursor(driver, sql, ("once",), cached)

    assert exc_info.value is error
    assert len([statement for statement in statements if statement.startswith(("SELECT", "INSERT"))]) == 1
    fallback.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("row_format", ["tuple", "dict", "record"])
async def test_async_cache_hit_preserves_row_format(cached_async_cursor: Any, row_format: str) -> None:
    driver, cursor, statements, fallback = cached_async_cursor
    fetchall = cursor.fetchall

    def fetch_rows() -> list[Any]:
        rows: list[Any] = fetchall()
        if row_format == "tuple":
            return rows
        mappings = [{"name": row[1], "id": row[0]} for row in rows]
        return [UserDict(row) for row in mappings] if row_format == "record" else mappings

    cursor.fetchall = Mock(side_effect=fetch_rows)
    sql = "SELECT id, name FROM users ORDER BY id"
    result = await AsyncDriverAdapterBase._execute_cache_hit_with_cursor(
        driver, sql, (), _make_cached(compiled_sql=sql)
    )

    assert result.get_data() == [{"id": 1, "name": "test"}, {"id": 2, "name": "example"}]
    assert result.column_names == ["id", "name"]
    assert statements == [sql]
    cursor.fetchall.assert_called_once_with()
    fallback.assert_not_called()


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


@pytest.mark.anyio
async def test_fast_path_with_observability_async(tmp_path: Any, monkeypatch: Any) -> None:
    """Async fast path stays enabled with observability active and emits matching events and error hooks."""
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
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "obs_async.db")}, observability_config=obs)
    spec.add_config(config)

    try:
        async with spec.provide_session(config) as session:
            assert session._stmt_cache_enabled is True
            await session.execute("CREATE TABLE obs_items (id INTEGER PRIMARY KEY, label TEXT)")

            events.clear()
            starts.clear()
            completes.clear()
            errors.clear()

            hit_calls: list[str] = []
            original_hit = type(session)._execute_cache_hit

            async def tracked_hit(self_driver: Any, sql: str, params: Any, cached: CachedQuery) -> Any:
                hit_calls.append(sql)
                return await original_hit(self_driver, sql, params, cached)

            monkeypatch.setattr(type(session), "_execute_cache_hit", tracked_hit)

            insert_sql = "INSERT INTO obs_items (id, label) VALUES (?, ?)"
            await session.execute(insert_sql, (1, "alpha"))
            await session.execute(insert_sql, (2, "beta"))
            assert hit_calls == [insert_sql]
            assert len(events) == 2

            select_sql = "SELECT id, label FROM obs_items WHERE id = ?"
            events.clear()
            starts.clear()
            completes.clear()
            hit_calls.clear()

            r1 = await session.select_one(select_sql, (1,))
            r2 = await session.select_one(select_sql, (1,))
            assert r1 == r2 == {"id": 1, "label": "alpha"}
            assert hit_calls == [select_sql]
            assert len(events) == 2
            s_ev1, s_ev2 = events[0], events[1]
            assert s_ev1.sql == s_ev2.sql == select_sql
            assert s_ev1.parameters == s_ev2.parameters == [1]
            assert s_ev1.driver == s_ev2.driver == "AiosqliteDriver"
            assert s_ev1.operation == s_ev2.operation == "SELECT"
            assert s_ev1.rows_affected == s_ev2.rows_affected == 1
            assert s_ev1.sql_hash == s_ev2.sql_hash
            assert starts[0] == starts[1]
            assert completes[0] == completes[1]

            with pytest.raises(SQLSpecError):
                await session.execute(insert_sql, (1, "duplicate"))
            assert len(errors) == 1
            assert isinstance(errors[0]["exception"], SQLSpecError)
            assert errors[0]["sql"] == insert_sql
    finally:
        await config.close_pool()


def test_fast_path_select_lazy_statement_materialization_sync(sqlite_sync_driver: Any) -> None:
    sqlite_sync_driver._stmt_cache_enabled = True
    sql = "SELECT ? AS val"

    warm_result = sqlite_sync_driver.execute(sql, (0,))
    assert warm_result.one() == {"val": 0}
    assert warm_result._statement is not None

    r1 = sqlite_sync_driver.execute(sql, (1,))
    r2 = sqlite_sync_driver.execute(sql, (2,))
    assert r1._statement is None
    assert r2._statement is None
    assert r1.one() == {"val": 1}
    assert r2.one() == {"val": 2}
    assert r1._statement is None
    assert r2._statement is None

    stmt1 = r1.statement
    stmt2 = r2.statement
    assert stmt1 is not stmt2
    assert r1._statement is stmt1
    assert r2._statement is stmt2
    assert stmt1.raw_sql == sql
    assert stmt2.raw_sql == sql
    assert stmt1.operation_type == "SELECT"
    assert stmt2.operation_type == "SELECT"
    assert stmt1._processed_state.execution_parameters == (1,)
    assert stmt2._processed_state.execution_parameters == (2,)
    assert stmt1.parameters == [1]
    assert stmt2.parameters == [2]


@pytest.mark.anyio
async def test_fast_path_select_lazy_statement_materialization_async(aiosqlite_async_driver: Any) -> None:
    aiosqlite_async_driver._stmt_cache_enabled = True
    sql = "SELECT ? AS val"

    warm_result = await aiosqlite_async_driver.execute(sql, (0,))
    assert warm_result.one() == {"val": 0}
    assert warm_result._statement is not None

    r1 = await aiosqlite_async_driver.execute(sql, (1,))
    r2 = await aiosqlite_async_driver.execute(sql, (2,))
    assert r1._statement is None
    assert r2._statement is None
    assert r1.one() == {"val": 1}
    assert r2.one() == {"val": 2}
    assert r1._statement is None
    assert r2._statement is None

    stmt1 = r1.statement
    stmt2 = r2.statement
    assert stmt1 is not stmt2
    assert stmt1.raw_sql == sql
    assert stmt2.raw_sql == sql
    assert stmt1.operation_type == "SELECT"
    assert stmt2.operation_type == "SELECT"
    assert stmt1._processed_state.execution_parameters == (1,)
    assert stmt2._processed_state.execution_parameters == (2,)


def test_fast_path_ambient_exception_isolation_sync(cached_sync_cursor: Any, monkeypatch: Any) -> None:
    driver, _cursor, _statements, _fallback = cached_sync_cursor
    sql = "SELECT ? AS value"
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )

    helper_calls = 0
    original_helper = driver._run_with_exception_handler

    def tracked_helper(exc_handler: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal helper_calls
        helper_calls += 1
        return original_helper(exc_handler, fn, *args, **kwargs)

    monkeypatch.setattr(driver, "_run_with_exception_handler", tracked_helper)

    res_normal = SyncDriverAdapterBase._execute_cache_hit(driver, sql, ("normal",), cached)
    assert res_normal.one() == {"value": "normal"}
    assert helper_calls == 0

    try:
        raise ValueError("ambient")
    except ValueError:
        res_ambient = SyncDriverAdapterBase._execute_cache_hit(driver, sql, ("ambient",), cached)
        assert res_ambient.one() == {"value": "ambient"}
        assert helper_calls == 1


@pytest.mark.anyio
async def test_fast_path_ambient_exception_isolation_async(cached_async_cursor: Any, monkeypatch: Any) -> None:
    driver, _cursor, _statements, _fallback = cached_async_cursor
    sql = "SELECT ? AS value"
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )

    helper_calls = 0
    original_helper = driver._run_with_exception_handler

    async def tracked_helper(exc_handler: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal helper_calls
        helper_calls += 1
        return await original_helper(exc_handler, fn, *args, **kwargs)

    monkeypatch.setattr(driver, "_run_with_exception_handler", tracked_helper)

    res_normal = await AsyncDriverAdapterBase._execute_cache_hit(driver, sql, ("normal",), cached)
    assert res_normal.one() == {"value": "normal"}
    assert helper_calls == 0

    try:
        raise ValueError("ambient")
    except ValueError:
        res_ambient = await AsyncDriverAdapterBase._execute_cache_hit(driver, sql, ("ambient",), cached)
        assert res_ambient.one() == {"value": "ambient"}
        assert helper_calls == 1


def test_precomputed_fast_path_coercion_and_rebind_processor(sqlite_sync_driver: Any) -> None:
    coercion_map: dict[type, Any] = {int: str, float: str}
    fallbacks_1 = type_coercion_fallbacks(coercion_map)
    fallbacks_2 = type_coercion_fallbacks(coercion_map)
    assert fallbacks_1 is fallbacks_2

    coercion_map[bool] = int
    fallbacks_3 = type_coercion_fallbacks(coercion_map)
    assert fallbacks_3 is not fallbacks_1
    assert len(fallbacks_3) == 3

    sqlite_sync_driver._stmt_cache_enabled = True
    sqlite_sync_driver.execute("SELECT :val AS v", {"val": 10})
    cached_named = sqlite_sync_driver._stmt_cache.get("SELECT :val AS v")
    assert cached_named is not None
    assert cached_named.needs_style_remap is True

    sqlite_sync_driver.execute("SELECT ? AS v", (10,))
    cached_qmark = sqlite_sync_driver._stmt_cache.get("SELECT ? AS v")
    assert cached_qmark is not None
    assert cached_qmark.needs_style_remap is False

    base_stmt = SQL("SELECT * FROM users WHERE id = ?", 1, statement_config=sqlite_sync_driver.statement_config)
    base_stmt.compile()
    copy_1 = base_stmt.copy(parameters=(2,))
    copy_2 = base_stmt.copy(parameters=(3,))
    copy_1.compile()
    copy_2.compile()
    assert copy_1._rebind_processor is not None
    assert copy_1._rebind_processor is copy_2._rebind_processor


def test_execute_many_single_pass_parameter_preparation(sqlite_sync_driver: Any) -> None:
    coercion_calls = 0

    def coerce_decimal(val: Decimal) -> str:
        nonlocal coercion_calls
        coercion_calls += 1
        return str(val)

    def coerce_uuid(val: UUID) -> str:
        nonlocal coercion_calls
        coercion_calls += 1
        return val.hex

    def coerce_date(val: date) -> str:
        nonlocal coercion_calls
        coercion_calls += 1
        return val.isoformat()

    custom_cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            type_coercion_map={Decimal: coerce_decimal, UUID: coerce_uuid, date: coerce_date},
        ),
    )

    sample_uuid = uuid4()
    sample_date = date(2026, 10, 13)
    tuple_rows = [
        (Decimal("10.50"), sample_uuid, sample_date, TypedParameter(7, int)),
        (Decimal("20.75"), sample_uuid, sample_date, TypedParameter(8, int)),
    ]
    stmt_tuples = SQL("INSERT INTO items VALUES (?, ?, ?, ?)", tuple_rows, statement_config=custom_cfg, is_many=True)
    stmt_tuples.compile()
    _, prepared_tuples = sqlite_sync_driver._compiled_statement(stmt_tuples, custom_cfg)
    assert coercion_calls == 6
    assert prepared_tuples == [("10.50", sample_uuid.hex, "2026-10-13", 7), ("20.75", sample_uuid.hex, "2026-10-13", 8)]

    coercion_calls = 0
    list_rows = [[Decimal("1.00"), sample_uuid, sample_date], [Decimal("2.00"), sample_uuid, sample_date]]
    stmt_lists = SQL("INSERT INTO items VALUES (?, ?, ?)", list_rows, statement_config=custom_cfg, is_many=True)
    stmt_lists.compile()
    _, prepared_lists = sqlite_sync_driver._compiled_statement(stmt_lists, custom_cfg)
    assert coercion_calls == 6
    assert prepared_lists == [["1.00", sample_uuid.hex, "2026-10-13"], ["2.00", sample_uuid.hex, "2026-10-13"]]

    coercion_calls = 0
    dict_rows = [{"price": Decimal("3.50"), "uid": sample_uuid}, {"price": Decimal("4.50"), "uid": sample_uuid}]
    stmt_dicts = SQL("INSERT INTO items VALUES (:price, :uid)", dict_rows, statement_config=custom_cfg, is_many=True)
    stmt_dicts.compile()
    _, prepared_dicts = sqlite_sync_driver._compiled_statement(stmt_dicts, custom_cfg)
    assert coercion_calls == 4
    assert prepared_dicts == [("3.50", sample_uuid.hex), ("4.50", sample_uuid.hex)]

    override_calls = 0

    class CustomDriver(SqliteDriver):
        def prepare_driver_parameters(
            self,
            parameters: Any,
            statement_config: StatementConfig,
            is_many: bool = False,
            prepared_statement: Any | None = None,
        ) -> Any:
            nonlocal override_calls
            override_calls += 1
            return super().prepare_driver_parameters(
                parameters, statement_config, is_many=is_many, prepared_statement=prepared_statement
            )

    custom_driver = CustomDriver(
        connection=sqlite_sync_driver.connection,
        statement_config=custom_cfg,
        driver_features=sqlite_sync_driver.driver_features,
    )
    stmt_override = SQL("INSERT INTO items VALUES (?, ?, ?)", list_rows, statement_config=custom_cfg, is_many=True)
    stmt_override.compile()
    custom_driver._compiled_statement(stmt_override, custom_cfg)
    assert override_calls == 1


def test_declared_parameters_execute_many_copies_only_when_default_missing() -> None:
    declarations = (
        ParameterDeclaration(name="id", type_str="int", required=True),
        ParameterDeclaration(name="note", type_str="str", required=False),
    )
    row_complete = {"id": 1, "note": "present"}
    row_missing = {"id": 2}
    stmt = SQL(
        "INSERT INTO items VALUES (:id, :note)",
        [row_complete, row_missing],
        is_many=True,
        declared_parameters=declarations,
    )
    _check_declared_parameters(stmt)
    rows = stmt.positional_parameters
    assert rows[0] is row_complete
    assert rows[1] is not row_missing
    assert rows[1] == {"id": 2, "note": None}
    assert "note" not in row_missing


def test_cached_pragma_returns_rows_on_repeated_execution(sqlite_sync_driver: SqliteDriver) -> None:
    """Ensure repeated PRAGMA executions preserve row-returning behavior on statement cache hit."""
    sqlite_sync_driver.execute("CREATE TABLE pragma_test (id INTEGER PRIMARY KEY, name TEXT)")

    first_result = sqlite_sync_driver.execute("PRAGMA table_info(pragma_test)")
    second_result = sqlite_sync_driver.execute("PRAGMA table_info(pragma_test)")

    first_columns = {row["name"] for row in first_result.get_data()}
    second_columns = {row["name"] for row in second_result.get_data()}

    assert first_columns == {"id", "name"}
    assert second_columns == {"id", "name"}


@pytest.mark.parametrize("auto_begin", [False, True], ids=["disabled", "enabled"])
@pytest.mark.parametrize(
    ("query_sql", "params", "expects_begin"),
    [
        ("SELECT ?", (1,), False),
        ("INSERT INTO lazy_cache_items VALUES (?)", (1,), True),
        ("INSERT INTO lazy_cache_items VALUES (:id)", {"id": 2}, True),
    ],
)
def test_sync_statement_cache_respects_auto_begin_on_write(
    tmp_path: Path, auto_begin: bool, query_sql: str, params: Any, expects_begin: bool
) -> None:
    cfg = SqliteConfig(connection_config={"database": str(tmp_path / "cache_sync.sqlite"), "isolation_level": None})
    try:
        with cfg.provide_session() as setup:
            setup.execute("CREATE TABLE lazy_cache_items (id INTEGER)")
            setup.execute(query_sql, params)
            setup.execute("DELETE FROM lazy_cache_items")

        traces: list[str] = []
        with cfg.provide_session() as session:
            session.connection.set_trace_callback(traces.append)
            session._auto_begin_on_write = auto_begin
            session.execute(query_sql, params)
            assert sum(sql.startswith("BEGIN") for sql in traces) == int(auto_begin and expects_begin)
            assert session.connection.in_transaction is (auto_begin and expects_begin)
            if auto_begin and expects_begin:
                session.rollback()
    finally:
        cfg.close_pool()


@pytest.mark.parametrize("auto_begin", [False, True], ids=["disabled", "enabled"])
@pytest.mark.parametrize(
    ("query_sql", "params", "expects_begin"),
    [
        ("SELECT ?", (1,), False),
        ("INSERT INTO lazy_cache_items VALUES (?)", (1,), True),
        ("INSERT INTO lazy_cache_items VALUES (:id)", {"id": 2}, True),
    ],
)
async def test_async_statement_cache_respects_auto_begin_on_write(
    tmp_path: Path, auto_begin: bool, query_sql: str, params: Any, expects_begin: bool
) -> None:
    cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "cache_async.sqlite"), "isolation_level": None})
    try:
        async with cfg.provide_session() as setup:
            await setup.execute("CREATE TABLE lazy_cache_items (id INTEGER)")
            await setup.execute(query_sql, params)
            await setup.execute("DELETE FROM lazy_cache_items")

        traces: list[str] = []
        async with cfg.provide_session() as session:
            await session.connection.set_trace_callback(traces.append)
            session._auto_begin_on_write = auto_begin
            await session.execute(query_sql, params)
            assert sum(sql.startswith("BEGIN") for sql in traces) == int(auto_begin and expects_begin)
            assert session.connection.in_transaction is (auto_begin and expects_begin)
            if auto_begin and expects_begin:
                await session.rollback()
    finally:
        await cfg.close_pool()


def test_prepare_statement_cache_respects_statement_config_override(tmp_path: Path) -> None:
    """prepare_statement does not read or populate the default cache under an override StatementConfig."""
    cfg = SqliteConfig(connection_config={"database": str(tmp_path / "override_cache.sqlite")})
    postgres_override = StatementConfig(dialect="postgres")
    unparsed_override = StatementConfig(enable_parsing=False)
    try:
        with cfg.provide_session() as session:
            default_first = session.prepare_statement("SELECT :y AS v", ({"y": 1},))
            assert default_first.statement_config is session.statement_config

            dialect_override = session.prepare_statement(
                "SELECT :y AS v", ({"y": 1},), statement_config=postgres_override
            )
            assert dialect_override.statement_config is postgres_override

            unparsed = session.prepare_statement("SELECT :y AS v", ({"y": 1},), statement_config=unparsed_override)
            assert unparsed.statement_config is unparsed_override
            assert unparsed.statement_config.enable_parsing is False
            assert unparsed.is_read_only() is False

            fresh_sql = "SELECT :z AS v"
            override_first = session.prepare_statement(fresh_sql, ({"z": 1},), statement_config=postgres_override)
            assert override_first.statement_config is postgres_override

            default_after = session.prepare_statement(fresh_sql, ({"z": 2},))
            assert default_after.statement_config is session.statement_config
    finally:
        cfg.close_pool()


def _static_output_transformer(sql: str, parameters: Any, alias: str = "tag") -> tuple[str, Any]:
    return f"SELECT 1 AS {alias}", parameters


def _static_statement_transformer(expr: Any, parameters: Any) -> tuple[Any, Any]:
    return expr, parameters


class _IdentityCallable:
    def __init__(self, marker: str) -> None:
        self.marker = marker

    def __call__(self, sql: str, parameters: Any) -> tuple[str, Any]:
        return f"SELECT '{self.marker}' AS marker", parameters


def test_callable_cache_key_handles_static_vs_dynamic_callables() -> None:
    """Static functions stay cacheable while closures, lambdas, and default-hash instances get dynamic keys."""
    assert _callable_cache_key(None) is None
    assert _callable_cache_key(_static_statement_transformer) is not None

    label = "dyn"

    def local_closure(sql: str, parameters: Any) -> tuple[str, Any]:
        return sql, parameters

    def local_stmt_closure(expr: Any, parameters: Any) -> tuple[Any, Any]:
        return expr, parameters

    def second_closure(sql: str, parameters: Any) -> tuple[str, Any]:
        return sql, parameters

    k1 = _callable_cache_key(local_closure)
    k2 = _callable_cache_key(second_closure)
    k3 = _callable_cache_key(lambda sql, params: (f"{sql} -- {label}", params))
    k4 = _callable_cache_key(_IdentityCallable("a"))
    k5 = _callable_cache_key(partial(_static_output_transformer, alias="x"))

    assert k1 != k2
    assert "dynamic" in k1
    assert "dynamic" in k3
    assert "dynamic" in k4
    assert "dynamic" in k5


def test_statement_and_output_transformer_closures_bypass_cache(tmp_path: Path) -> None:
    """Dynamic closure and stateful callable transformers bypass statement cache safely across GC cycles."""

    def make_output_transform(marker: str) -> Any:
        def transform(sql: str, parameters: Any) -> tuple[str, Any]:
            return f"SELECT '{marker}' AS marker", parameters

        return transform

    cfg = SqliteConfig(connection_config={"database": str(tmp_path / "closure_cache.sqlite")})
    try:
        with cfg.provide_session() as session:
            t1 = make_output_transform("first")
            sc1 = session.statement_config.replace(output_transformer=t1)
            r1 = session.execute("SELECT 'orig' AS marker", statement_config=sc1).get_data()
            assert r1 == [{"marker": "first"}]
            del t1, sc1
            gc.collect()

            t2 = make_output_transform("second")
            sc2 = session.statement_config.replace(output_transformer=t2)
            r2 = session.execute("SELECT 'orig' AS marker", statement_config=sc2).get_data()
            assert r2 == [{"marker": "second"}]

            c1 = _IdentityCallable("obj-1")
            r3 = session.execute(
                "SELECT 'orig' AS marker", statement_config=session.statement_config.replace(output_transformer=c1)
            ).get_data()
            assert r3 == [{"marker": "obj-1"}]
            del c1
            gc.collect()

            c2 = _IdentityCallable("obj-2")
            r4 = session.execute(
                "SELECT 'orig' AS marker", statement_config=session.statement_config.replace(output_transformer=c2)
            ).get_data()
            assert r4 == [{"marker": "obj-2"}]

            def make_stmt_transform(literal_val: int) -> Any:
                def transform(expr: Any, params: Any) -> tuple[Any, Any]:
                    return parse_one(f"SELECT {literal_val} AS v"), params

                return transform

            st1 = make_stmt_transform(101)
            sr1 = session.execute(
                "SELECT 0 AS v", statement_config=session.statement_config.replace(statement_transformers=(st1,))
            ).get_data()
            assert sr1 == [{"v": 101}]
            del st1
            gc.collect()

            st2 = make_stmt_transform(202)
            sr2 = session.execute(
                "SELECT 0 AS v", statement_config=session.statement_config.replace(statement_transformers=(st2,))
            ).get_data()
            assert sr2 == [{"v": 202}]
    finally:
        cfg.close_pool()


def test_ast_transformer_bypasses_statement_cache_with_named_null_pruning(tmp_path: Path) -> None:
    """Drivers with parameter ast_transformer bypass statement caching even when pruned param counts vary."""
    clear_all_caches()
    adbc_cfg = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    base_pc = adbc_cfg.statement_config.parameter_config
    pruning_sc = adbc_cfg.statement_config.replace(
        parameter_config=base_pc.replace(ast_transformer=build_null_pruning_transform(dialect="sqlite"))
    )
    adbc_pruned = AdbcConfig(
        connection_config={"driver_name": "adbc_driver_sqlite", "uri": str(tmp_path / "adbc_null_prune.sqlite")},
        statement_config=pruning_sc,
    )
    sql_text = "SELECT :a AS c0, :p1 AS c1, :c0 AS c2, :a AS c3"
    try:
        with adbc_pruned.provide_session() as session:
            assert session._stmt_cache_enabled is False
            first = session.execute(sql_text, {"a": "A1", "p1": None, "c0": "C1"}).get_data()
            second = session.execute(sql_text, {"a": "A2", "p1": "P2", "c0": "C2"}).get_data()
            third = session.execute(sql_text, {"a": "A3", "p1": None, "c0": "C3"}).get_data()
            assert first == [{"c0": "A1", "c1": None, "c2": "C1", "c3": "A1"}]
            assert second == [{"c0": "A2", "c1": "P2", "c2": "C2", "c3": "A2"}]
            assert third == [{"c0": "A3", "c1": None, "c2": "C3", "c3": "A3"}]
    finally:
        adbc_cfg.close_pool()
        adbc_pruned.close_pool()

    sqlite_base = SqliteConfig(connection_config={"database": str(tmp_path / "sqlite_null_prune.sqlite")})
    sqlite_pc = sqlite_base.statement_config.parameter_config.replace(
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        ast_transformer=build_null_pruning_transform(dialect="sqlite"),
    )
    sqlite_pruned = SqliteConfig(
        connection_config={"database": str(tmp_path / "sqlite_null_prune.sqlite")},
        statement_config=sqlite_base.statement_config.replace(parameter_config=sqlite_pc),
    )
    try:
        with sqlite_pruned.provide_session() as session:
            assert session._stmt_cache_enabled is False
            r1 = session.execute(sql_text, {"a": "A1", "p1": None, "c0": "C1"}).get_data()
            r2 = session.execute(sql_text, {"a": "A2", "p1": "P2", "c0": "C2"}).get_data()
            assert r1 == [{"c0": "A1", "c1": None, "c2": "C1", "c3": "A1"}]
            assert r2 == [{"c0": "A2", "c1": "P2", "c2": "C2", "c3": "A2"}]
    finally:
        sqlite_base.close_pool()
        sqlite_pruned.close_pool()


@pytest.mark.parametrize("query", ["SELECT $2 AS a, $1 AS b, $2 AS c", "SELECT :2 AS a, :1 AS b, :2 AS c"])
def test_numeric_mapping_order_survives_cache_hit(query: str) -> None:
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            for x, y in [(5, 6), (7, 8)]:
                assert session.select(query, {"x": x, "y": y}) == [{"a": y, "b": x, "c": y}]
    finally:
        config.close_pool()


def test_warm_cache_mapping_parameters_with_numeric_and_qmark_styles(tmp_path: Path) -> None:
    """Warm statement cache aligns positional mapping keys identically to cold compilation across DuckDB and SQLite."""
    clear_all_caches()
    duck_cfg = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with duck_cfg.provide_session() as session:
            cold_rev = session.execute("SELECT $1 AS first_col, $2 AS second_col", {"2": "two", "1": "one"}).get_data()
            warm_rev = session.execute(
                "SELECT $1 AS first_col, $2 AS second_col", {"2": "two_w", "1": "one_w"}
            ).get_data()
            assert cold_rev == [{"first_col": "one", "second_col": "two"}]
            assert warm_rev == [{"first_col": "one_w", "second_col": "two_w"}]

            eleven_sql = ", ".join(f"${idx} AS c{idx}" for idx in range(1, 12))
            eleven_query = f"SELECT {eleven_sql}"
            reversed_eleven = {str(idx): f"val_{idx}" for idx in range(11, 0, -1)}
            cold_eleven = session.execute(eleven_query, reversed_eleven).get_data()
            warm_eleven = session.execute(eleven_query, reversed_eleven).get_data()
            expected_eleven = [{f"c{idx}": f"val_{idx}" for idx in range(1, 12)}]
            assert cold_eleven == expected_eleven
            assert warm_eleven == expected_eleven

            dollar_cold = session.execute("SELECT $1 AS a, $2 AS b", {"$2": "second", "$1": "first"}).get_data()
            dollar_warm = session.execute("SELECT $1 AS a, $2 AS b", {"$2": "second_w", "$1": "first_w"}).get_data()
            assert dollar_cold == [{"a": "first", "b": "second"}]
            assert dollar_warm == [{"a": "first_w", "b": "second_w"}]

            param_cold = session.execute(
                "SELECT $1 AS a, $2 AS b", {"param_1": "p_second", "param_0": "p_first"}
            ).get_data()
            param_warm = session.execute(
                "SELECT $1 AS a, $2 AS b", {"param_1": "p_second_w", "param_0": "p_first_w"}
            ).get_data()
            assert param_cold == [{"a": "p_first", "b": "p_second"}]
            assert param_warm == [{"a": "p_first_w", "b": "p_second_w"}]
    finally:
        duck_cfg.close_pool()

    sqlite_cfg = SqliteConfig(connection_config={"database": str(tmp_path / "sqlite_pos_map.sqlite")})
    try:
        with sqlite_cfg.provide_session() as session:
            qmark_tuple = session.execute("SELECT ? AS first_col, ? AS second_col", ("one", "two")).get_data()
            qmark_map = session.execute(
                "SELECT ? AS first_col, ? AS second_col", {"2": "two_w", "1": "one_w"}
            ).get_data()
            assert qmark_tuple == [{"first_col": "one", "second_col": "two"}]
            assert qmark_map == [{"first_col": "one_w", "second_col": "two_w"}]

            clear_all_caches()
            qmark_cold_map = session.execute(
                "SELECT ? AS first_col, ? AS second_col", {"2": "two_cold", "1": "one_cold"}
            ).get_data()
            qmark_warm_map = session.execute(
                "SELECT ? AS first_col, ? AS second_col", {"2": "two_warm", "1": "one_warm"}
            ).get_data()
            assert qmark_cold_map == [{"first_col": "one_cold", "second_col": "two_cold"}]
            assert qmark_warm_map == [{"first_col": "one_warm", "second_col": "two_warm"}]

            direct_num_qmark = SQL(
                "SELECT ?1 AS first_col, ?2 AS second_col",
                {"2": "two_nq", "1": "one_nq"},
                statement_config=sqlite_cfg.statement_config,
            ).compile()
            clear_all_caches()
            prepared_num_qmark = session.prepare_statement(
                "SELECT ?1 AS first_col, ?2 AS second_col", ({"2": "two_nq", "1": "one_nq"},)
            )
            driver_num_qmark = session.prepare_driver_parameters(
                {"2": "two_nq", "1": "one_nq"}, sqlite_cfg.statement_config, prepared_statement=prepared_num_qmark
            )
            assert direct_num_qmark[1] == ["one_nq", "two_nq"]
            assert driver_num_qmark == ["one_nq", "two_nq"]
    finally:
        sqlite_cfg.close_pool()


def test_subclass_cache_hit_override_runs_for_repeated_statements(sqlite_sync_driver: Any) -> None:
    hits: list[str] = []

    class TrackingDriver(SqliteDriver):
        def _execute_cache_hit(self, sql: str, params: Any, cached: CachedQuery) -> Any:
            hits.append(sql)
            return super()._execute_cache_hit(sql, params, cached)

    driver = TrackingDriver(
        connection=sqlite_sync_driver.connection,
        statement_config=sqlite_sync_driver.statement_config,
        driver_features=sqlite_sync_driver.driver_features,
    )
    driver._stmt_cache_enabled = True

    assert driver.execute("SELECT ? AS v", (1,)).get_data() == [{"v": 1}]
    assert driver.execute("SELECT ? AS v", (2,)).get_data() == [{"v": 2}]
    assert hits == ["SELECT ? AS v"]


def test_declined_cache_hit_runs_driver_cache_hit_method(sqlite_sync_driver: Any, monkeypatch: Any) -> None:
    declined: list[str] = []

    def decline(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> None:
        declined.append(sql)

    sqlite_sync_driver._stmt_cache_enabled = True
    assert sqlite_sync_driver.execute("SELECT ? AS v", (1,)).get_data() == [{"v": 1}]
    monkeypatch.setattr(sqlite_sync_driver, "_cache_hit_executor", decline)

    assert sqlite_sync_driver.execute("SELECT ? AS v", (2,)).get_data() == [{"v": 2}]
    assert declined == ["SELECT ? AS v"]


@pytest.mark.anyio
async def test_declined_async_cache_hit_runs_driver_cache_hit_method(
    aiosqlite_async_driver: Any, monkeypatch: Any
) -> None:
    declined: list[str] = []

    async def decline(connection: Any, sql: str, params: Any, cached: CachedQuery, config: Any, state: Any) -> None:
        declined.append(sql)

    aiosqlite_async_driver._stmt_cache_enabled = True
    assert (await aiosqlite_async_driver.execute("SELECT ? AS v", (1,))).get_data() == [{"v": 1}]
    monkeypatch.setattr(aiosqlite_async_driver, "_cache_hit_executor", decline)

    assert (await aiosqlite_async_driver.execute("SELECT ? AS v", (2,))).get_data() == [{"v": 2}]
    assert declined == ["SELECT ? AS v"]


def test_run_cached_execution_hits_fast_path_for_numeric_positional_params(
    sqlite_sync_driver: Any, monkeypatch: Any
) -> None:
    """Contiguous $1 positional cached queries take execute_cache_hit while mapping params still rebind."""
    param_profile = ParameterProfile([
        ParameterInfo(name="1", style=ParameterStyle.NUMERIC, position=7, ordinal=1, placeholder_text="$1")
    ])
    cached = CachedQuery(
        compiled_sql="SELECT $1 AS val",
        parameter_profile=param_profile,
        input_named_parameters=("1",),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=1,
        processed_state=ProcessedState(
            compiled_sql="SELECT $1 AS val", execution_parameters=[1], operation_type="SELECT"
        ),
        simple_wire_fast_path=True,
    )
    sqlite_sync_driver._stmt_cache_enabled = True
    sqlite_sync_driver._stmt_cache.set("SELECT $1 AS val", cached)

    fast_calls: list[Any] = []
    rebind_calls: list[Any] = []

    def fake_executor(_conn: Any, sql: str, params: Any, _cached: Any, _cfg: Any, _state: Any) -> Any:
        fast_calls.append((sql, params))
        return SQLResult.create_cached_select(
            sql=sql,
            config=sqlite_sync_driver.statement_config,
            cached_state=cached.processed_state,
            compiled_sql=cached.compiled_sql,
            params=params,
            data=[(params[0],)],
            column_names=["val"],
            rows_affected=1,
            row_format="tuple",
        )

    def fake_rebind(params: Any, _cached: Any) -> Any:
        rebind_calls.append(params)
        return [params["1"]]

    monkeypatch.setattr(sqlite_sync_driver, "_cache_hit_executor", fake_executor)
    monkeypatch.setattr(sqlite_sync_driver, "stmt_cache_rebind", fake_rebind)

    result_pos = run_cached_execution(sqlite_sync_driver, "SELECT $1 AS val", (7,))
    assert isinstance(result_pos, SQLResult)
    assert result_pos.scalar() == 7
    assert fast_calls == [("SELECT $1 AS val", (7,))]
    assert rebind_calls == []

    monkeypatch.setattr(sqlite_sync_driver, "_cache_hit_executor", None)
    monkeypatch.setattr(
        sqlite_sync_driver,
        "_execute_cached_statement",
        lambda prepared: SQLResult(statement=prepared, data=[{"val": 9}], rows_affected=1),
    )
    result_map = run_cached_execution(sqlite_sync_driver, "SELECT $1 AS val", {"1": 9})
    assert isinstance(result_map, SQLResult)
    assert result_map.scalar() == 9
    assert rebind_calls == [{"1": 9}]


def test_compile_statement_rejects_mismatched_source_guard_on_cache_hit(sqlite_sync_driver: Any) -> None:
    """L2 CachedStatement source guard rejects entries whose raw SQL disagrees with the requested statement."""
    clear_all_caches()
    config = sqlite_sync_driver.statement_config
    stmt = SQL("SELECT 1 AS ok", statement_config=config)
    cache_key = sqlite_sync_driver._compile_cache_key(stmt, config, False)
    poisoned = CachedStatement(
        compiled_sql="SELECT 999 AS ok",
        parameters=(),
        expression=None,
        _source_guard=("SELECT 999 AS ok", False, False, False, config),
    )
    get_cache().put_statement(cache_key, poisoned, None)

    compiled_stmt, _ = sqlite_sync_driver._compiled_statement(stmt, config)
    assert "999" not in compiled_stmt.compiled_sql
    assert "1" in compiled_stmt.compiled_sql
    clear_all_caches()


def test_open_session_cached_statements_see_query_hooks_registered_later() -> None:
    """A query hook registered while a session is open fires for that session's cached statements."""
    spec = SQLSpec()
    config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))
    seen: list[str] = []

    with spec.provide_session(config) as session:
        for _ in range(2):
            session.execute("SELECT ?", (1,))
        config.get_observability_runtime().register_lifecycle_hook("on_query_start", lambda _context: seen.append("q"))
        for _ in range(3):
            session.execute("SELECT ?", (1,))

    assert seen == ["q", "q", "q"]


class _NoopSyncExceptionHandler(BaseSyncExceptionHandler):
    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = (exc_type, exc_val)
        return False


class _NoopAsyncExceptionHandler(BaseAsyncExceptionHandler):
    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = (exc_type, exc_val)
        return False


class _ExternalSyncCursor:
    def __init__(self, rowcount: int, lastrowid: Any, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self._rows = rows or []
        self.executed: list[tuple[str, Any]] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _ExternalAsyncCursor:
    def __init__(self, rowcount: int, lastrowid: Any, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self._rows = rows or []
        self.executed: list[tuple[str, Any]] = []

    async def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _ExternalSyncDriver(SyncDriverAdapterBase):
    """Minimal synchronous external adapter implementing the abstract driver surface."""

    dialect = "sqlite"

    def __init__(
        self,
        connection: Any,
        *,
        cursor: Any | None = None,
        fallback_rowcount: int = 1,
        fallback_last_id: int | str | None = None,
    ) -> None:
        config = StatementConfig(
            dialect="sqlite",
            enable_caching=True,
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.QMARK,
                supported_execution_parameter_styles={ParameterStyle.QMARK},
            ),
        )
        super().__init__(connection=connection, statement_config=config)
        self._cursor = cursor
        self._fallback_rowcount = fallback_rowcount
        self._fallback_last_id = fallback_last_id
        self.cursor_used = 0
        self.dispatch_calls = 0

    @property
    def data_dictionary(self) -> Any:
        return cast("Any", None)

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any, None, None]:
        self.cursor_used += 1
        yield connection if self._cursor is None else self._cursor

    def handle_database_exceptions(self) -> _NoopSyncExceptionHandler:
        return _NoopSyncExceptionHandler()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        _ = cursor
        return fetched, ["v"], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        return int(cursor.rowcount) if isinstance(cursor.rowcount, int) and cursor.rowcount >= 0 else 0

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        self.dispatch_calls += 1
        self._compiled_sql(statement, self.statement_config)
        if statement.returns_rows():
            return self.create_execution_result(
                cursor,
                selected_data=[(1,)],
                column_names=["v"],
                data_row_count=1,
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=self._fallback_rowcount, last_inserted_id=self._fallback_last_id
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        _ = statement
        return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        _ = statement
        return self.create_execution_result(cursor, statement_count=1, successful_statements=1, is_script_result=True)

    def begin(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def _connection_in_transaction(self) -> bool:
        return False


class _ExternalAsyncDriver(AsyncDriverAdapterBase):
    """Minimal asynchronous external adapter implementing the abstract driver surface."""

    dialect = "sqlite"

    def __init__(
        self,
        connection: Any,
        *,
        cursor: Any | None = None,
        fallback_rowcount: int = 1,
        fallback_last_id: int | str | None = None,
    ) -> None:
        config = StatementConfig(
            dialect="sqlite",
            enable_caching=True,
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.QMARK,
                supported_execution_parameter_styles={ParameterStyle.QMARK},
            ),
        )
        super().__init__(connection=connection, statement_config=config)
        self._cursor = cursor
        self._fallback_rowcount = fallback_rowcount
        self._fallback_last_id = fallback_last_id
        self.cursor_used = 0
        self.dispatch_calls = 0

    @property
    def data_dictionary(self) -> Any:
        return cast("Any", None)

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any, None]:
        self.cursor_used += 1
        yield connection if self._cursor is None else self._cursor

    def handle_database_exceptions(self) -> _NoopAsyncExceptionHandler:
        return _NoopAsyncExceptionHandler()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        _ = cursor
        return fetched, ["v"], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        return int(cursor.rowcount) if isinstance(cursor.rowcount, int) and cursor.rowcount >= 0 else 0

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        self.dispatch_calls += 1
        self._compiled_sql(statement, self.statement_config)
        if statement.returns_rows():
            return self.create_execution_result(
                cursor,
                selected_data=[(1,)],
                column_names=["v"],
                data_row_count=1,
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=self._fallback_rowcount, last_inserted_id=self._fallback_last_id
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        _ = statement
        return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        _ = statement
        return self.create_execution_result(cursor, statement_count=1, successful_statements=1, is_script_result=True)

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    def _connection_in_transaction(self) -> bool:
        return False


def test_cached_statement_executor_driver_and_core_exports() -> None:
    """Driver and core modules expose the executor protocols and result builders."""
    assert SyncCachedStatementExecutor is not None
    assert AsyncCachedStatementExecutor is not None
    assert callable(SQLResult.create_cached_select)
    assert DMLResult("INSERT", 1, 7).last_inserted_id == 7
    assert cache_hit_hooks_unchanged(int, str) is False
    assert cache_hit_hooks_unchanged(cast("Any", "not_a_type"), _ExternalSyncDriver) is False
    assert cache_hit_hooks_unchanged(_ExternalSyncDriver, _ExternalSyncDriver) is True


@pytest.mark.parametrize(
    ("operation", "sql", "rowcount", "lastrowid", "expected_last_id"),
    [
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, 42, 42),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "row-9", "row-9"),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "", None),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 0, 42, None),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, True, None),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, object(), None),
        ("UPDATE", "UPDATE items SET name = ?", 2, 42, None),
        ("DELETE", "DELETE FROM items WHERE name = ?", 1, 42, None),
    ],
    ids=[
        "insert-int",
        "insert-str",
        "insert-empty-str",
        "insert-zero-rc",
        "insert-bool",
        "insert-object",
        "update",
        "delete",
    ],
)
def test_sync_cache_hit_direct_cursor_preserves_last_inserted_id(
    operation: OperationType, sql: str, rowcount: int, lastrowid: Any, expected_last_id: int | str | None
) -> None:
    """Generic sync cache-hit direct cursor path preserves last_inserted_id only on successful INSERT."""
    cursor = _ExternalSyncCursor(rowcount=rowcount, lastrowid=lastrowid)
    driver = _ExternalSyncDriver(object(), cursor=cursor)
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type=operation,
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    result = driver._execute_cache_hit_with_cursor(sql, ("alpha",), cached)

    assert isinstance(result, DMLResult)
    assert result.rows_affected == rowcount
    assert result.last_inserted_id == expected_last_id


@pytest.mark.parametrize(
    ("operation", "sql", "rowcount", "last_id", "expected_last_id"),
    [
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, 11, 11),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "abc-1", "abc-1"),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 0, 11, None),
        ("UPDATE", "UPDATE items SET name = ?", 2, 11, None),
    ],
    ids=["insert-int", "insert-str", "insert-zero-rc", "update"],
)
def test_sync_cache_hit_dispatch_fallback_preserves_last_inserted_id(
    operation: OperationType, sql: str, rowcount: int, last_id: int | str | None, expected_last_id: int | str | None
) -> None:
    """Generic sync cache-hit dispatch_execute fallback preserves execution_result.last_inserted_id on INSERT."""
    driver = _ExternalSyncDriver(object(), fallback_rowcount=rowcount, fallback_last_id=last_id)
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type=operation,
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    result = driver._execute_cache_hit_with_cursor(sql, ("alpha",), cached)

    assert isinstance(result, DMLResult)
    assert driver.dispatch_calls == 1
    assert result.rows_affected == rowcount
    assert result.last_inserted_id == expected_last_id


def test_sync_cache_hit_custom_resolve_last_inserted_id_hook() -> None:
    """Overriding resolve_last_inserted_id controls last_inserted_id on the generic sync cache-hit path."""

    class _CustomLastIdDriver(_ExternalSyncDriver):
        def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
            _ = cursor
            return "custom-id"

    cursor = _ExternalSyncCursor(rowcount=1, lastrowid=99)
    driver = _CustomLastIdDriver(object(), cursor=cursor)
    cached = _make_cached(
        compiled_sql="INSERT INTO items (name) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    result = driver._execute_cache_hit_with_cursor("INSERT INTO items (name) VALUES (?)", ("alpha",), cached)

    assert result.last_inserted_id == "custom-id"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "sql", "rowcount", "lastrowid", "expected_last_id"),
    [
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, 42, 42),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "row-9", "row-9"),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "", None),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 0, 42, None),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, True, None),
        ("UPDATE", "UPDATE items SET name = ?", 2, 42, None),
        ("DELETE", "DELETE FROM items WHERE name = ?", 1, 42, None),
    ],
    ids=["insert-int", "insert-str", "insert-empty-str", "insert-zero-rc", "insert-bool", "update", "delete"],
)
async def test_async_cache_hit_direct_cursor_preserves_last_inserted_id(
    operation: OperationType, sql: str, rowcount: int, lastrowid: Any, expected_last_id: int | str | None
) -> None:
    """Generic async cache-hit direct cursor path preserves last_inserted_id only on successful INSERT."""
    cursor = _ExternalAsyncCursor(rowcount=rowcount, lastrowid=lastrowid)
    driver = _ExternalAsyncDriver(object(), cursor=cursor)
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type=operation,
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    result = await driver._execute_cache_hit_with_cursor(sql, ("alpha",), cached)

    assert isinstance(result, DMLResult)
    assert result.rows_affected == rowcount
    assert result.last_inserted_id == expected_last_id


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "sql", "rowcount", "last_id", "expected_last_id"),
    [
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, 19, 19),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 1, "async-id", "async-id"),
        ("INSERT", "INSERT INTO items (name) VALUES (?)", 0, 19, None),
        ("UPDATE", "UPDATE items SET name = ?", 2, 19, None),
    ],
    ids=["insert-int", "insert-str", "insert-zero-rc", "update"],
)
async def test_async_cache_hit_dispatch_fallback_preserves_last_inserted_id(
    operation: OperationType, sql: str, rowcount: int, last_id: int | str | None, expected_last_id: int | str | None
) -> None:
    """Generic async cache-hit dispatch_execute fallback preserves execution_result.last_inserted_id on INSERT."""
    driver = _ExternalAsyncDriver(object(), fallback_rowcount=rowcount, fallback_last_id=last_id)
    cached = _make_cached(
        compiled_sql=sql,
        param_count=1,
        operation_type=operation,
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    result = await driver._execute_cache_hit_with_cursor(sql, ("alpha",), cached)

    assert isinstance(result, DMLResult)
    assert driver.dispatch_calls == 1
    assert result.rows_affected == rowcount
    assert result.last_inserted_id == expected_last_id


def test_sync_end_to_end_cached_insert_matches_uncached_last_inserted_id() -> None:
    """Repeated INSERT executions preserve last_inserted_id on both cache miss and cache hit."""
    cursor = _ExternalSyncCursor(rowcount=1, lastrowid=101)
    driver = _ExternalSyncDriver(object(), cursor=cursor, fallback_rowcount=1, fallback_last_id=101)

    first = driver.execute("INSERT INTO items (name) VALUES (?)", ("first",))
    cursor.lastrowid = 102
    second = driver.execute("INSERT INTO items (name) VALUES (?)", ("second",))

    assert first.last_inserted_id == 101
    assert second.last_inserted_id == 102
    assert isinstance(second, DMLResult)


def test_set_sync_cached_statement_executor() -> None:
    """External sync adapters can register, inspect, run, decline, observe, and clear executors."""
    calls: list[tuple[Any, str, Any, Any]] = []

    def custom_executor(
        conn: Any, raw_sql: str, params: Any, cached_entry: CachedQuery, cfg: StatementConfig, custom_state: Any
    ) -> SQLResult | None:
        calls.append((conn, raw_sql, params, custom_state))
        if params == ("decline",):
            return None
        if not cached_entry.operation_profile.returns_rows:
            return DMLResult(cached_entry.operation_type, 1, 777)
        return SQLResult.create_cached_select(
            raw_sql, cfg, cached_entry.processed_state, cached_entry.compiled_sql, params, [(9,)], ["v"], 1, "tuple"
        )

    connection = object()
    state_marker = {"tag": "sync-state"}
    cursor = _ExternalSyncCursor(rowcount=1, lastrowid=55, rows=[(3,)])
    driver = _ExternalSyncDriver(connection, cursor=cursor)
    registered = driver.set_cached_statement_executor(custom_executor, state=state_marker, owner=_ExternalSyncDriver)

    assert registered is True
    assert driver._cache_hit_executor is custom_executor
    assert driver._cache_hit_state is state_marker

    driver.execute("SELECT ? AS v", ("warm",))
    hit = driver.execute("SELECT ? AS v", ("fast",))
    assert hit.get_data() == [{"v": 9}]
    assert len(calls) == 1
    assert calls[0][0] is connection
    assert calls[0][3] is state_marker

    driver.execute("INSERT INTO items (name) VALUES (?)", ("warm",))
    insert_hit = driver.execute("INSERT INTO items (name) VALUES (?)", ("fast-insert",))
    assert isinstance(insert_hit, DMLResult)
    assert insert_hit.last_inserted_id == 777
    assert len(calls) == 2

    fallback = driver.execute("SELECT ? AS v", ("decline",))
    assert fallback.get_data() == [{"v": 3}]
    assert len(calls) == 3

    observed_events: list[StatementEvent] = []
    driver.attach_observability(
        ObservabilityRuntime(
            config=ObservabilityConfig(statement_observers=(observed_events.append,)), config_name="external"
        )
    )
    observed = driver.execute("SELECT ? AS v", ("obs",))
    assert observed.get_data() == [{"v": 3}]
    assert len(calls) == 3
    assert len(observed_events) == 1

    assert driver.set_cached_statement_executor(None) is True
    assert driver._cache_hit_executor is None
    assert driver._cache_hit_state is None


@pytest.mark.anyio
async def test_set_async_cached_statement_executor() -> None:
    """External async adapters can register single-call executors, handle declines, and route observability."""
    calls: list[tuple[str, Any, Any]] = []

    async def custom_executor(
        conn: Any, raw_sql: str, params: Any, cached_entry: CachedQuery, cfg: StatementConfig, custom_state: Any
    ) -> SQLResult | None:
        _ = conn
        calls.append((raw_sql, params, custom_state))
        if params == ("decline",):
            return None
        return SQLResult.create_cached_select(
            raw_sql, cfg, cached_entry.processed_state, cached_entry.compiled_sql, params, [(8,)], ["v"], 1, "tuple"
        )

    state_marker = ("async-state",)
    cursor = _ExternalAsyncCursor(rowcount=1, lastrowid=1, rows=[(4,)])
    driver = _ExternalAsyncDriver(object(), cursor=cursor)
    registered = driver.set_cached_statement_executor(custom_executor, state=state_marker, owner=_ExternalAsyncDriver)

    assert registered is True
    assert driver._cache_hit_executor is custom_executor
    assert driver._cache_hit_state is state_marker

    await driver.execute("SELECT ? AS v", ("warm",))
    hit = await driver.execute("SELECT ? AS v", ("fast",))
    assert hit.get_data() == [{"v": 8}]
    assert calls == [("SELECT ? AS v", ("fast",), state_marker)]

    fallback = await driver.execute("SELECT ? AS v", ("decline",))
    assert fallback.get_data() == [{"v": 4}]
    assert len(calls) == 2

    observed_events: list[StatementEvent] = []
    driver.attach_observability(
        ObservabilityRuntime(
            config=ObservabilityConfig(statement_observers=(observed_events.append,)), config_name="external-async"
        )
    )
    observed = await driver.execute("SELECT ? AS v", ("obs",))
    assert observed.get_data() == [{"v": 4}]
    assert len(calls) == 2
    assert len(observed_events) == 1


@pytest.mark.parametrize(
    "hook_name",
    [
        "with_cursor",
        "collect_rows",
        "resolve_rowcount",
        "resolve_last_inserted_id",
        "handle_database_exceptions",
        "prepare_driver_parameters",
        "build_cached_select_result",
        "_execute_cache_hit",
        "_execute_cache_hit_with_cursor",
    ],
)
def test_set_cached_statement_executor_respects_subclass_hook_overrides(hook_name: str) -> None:
    """A subclass overriding a watched method keeps its executor and state when the owner check fails."""

    def dummy_executor(*_args: Any) -> SQLResult | None:
        return None

    def dummy_override(self: Any, *args: Any, **kwargs: Any) -> Any:
        return getattr(_ExternalSyncDriver, hook_name)(self, *args, **kwargs)

    sub_cls = type(f"Sub_{hook_name}", (_ExternalSyncDriver,), {hook_name: dummy_override})
    driver = sub_cls(object())

    assert driver.set_cached_statement_executor(dummy_executor, state="ignored", owner=_ExternalSyncDriver) is False
    assert driver._cache_hit_executor is None
    assert driver._cache_hit_state is None

    assert driver.set_cached_statement_executor(dummy_executor, state="own", owner=sub_cls) is True
    assert driver._cache_hit_executor is dummy_executor
    assert driver._cache_hit_state == "own"

    assert driver.set_cached_statement_executor(dummy_executor, state="ignored", owner=_ExternalSyncDriver) is False
    assert driver._cache_hit_executor is dummy_executor
    assert driver._cache_hit_state == "own"

    assert driver.set_cached_statement_executor(None) is True
    assert driver._cache_hit_executor is None
    assert driver._cache_hit_state is None

    assert driver.set_cached_statement_executor(dummy_executor, state="direct") is True
    assert driver._cache_hit_executor is dummy_executor
    assert driver._cache_hit_state == "direct"


def test_set_cached_statement_executor_validates_arguments() -> None:
    """Non-callable executors or mismatched owner classes raise TypeError."""
    driver = _ExternalSyncDriver(object())

    with pytest.raises(TypeError, match="callable"):
        driver.set_cached_statement_executor(cast("Any", "not_callable"))

    def valid_executor(*_args: Any) -> SQLResult | None:
        return None

    with pytest.raises(TypeError, match="owner"):
        driver.set_cached_statement_executor(valid_executor, owner=cast("Any", SqliteDriver))

    with pytest.raises(TypeError, match="owner"):
        driver.set_cached_statement_executor(valid_executor, owner=cast("Any", "not_a_class"))


def test_pymssql_and_sybase_resolve_last_inserted_id_returns_none() -> None:
    """Pymssql and Sybase drivers return None from resolve_last_inserted_id to match dispatch_execute."""
    pytest.importorskip("pymssql")
    from sqlspec.adapters.pymssql.driver import PymssqlDriver
    from sqlspec.adapters.sybase.driver import SybaseDriver

    class _ExplodingLastRowIdCursor:
        @property
        def lastrowid(self) -> int:
            msg = "cursor.lastrowid triggers SELECT SCOPE_IDENTITY() and must not be read"
            raise AssertionError(msg)

    fake_cursor = _ExternalSyncCursor(rowcount=1, lastrowid=99)
    assert PymssqlDriver(cast("Any", object())).resolve_last_inserted_id(fake_cursor) is None
    assert SybaseDriver(cast("Any", object())).resolve_last_inserted_id(fake_cursor) is None
    exploding_cursor = _ExplodingLastRowIdCursor()
    assert PymssqlDriver(cast("Any", object())).resolve_last_inserted_id(exploding_cursor) is None
    assert SybaseDriver(cast("Any", object())).resolve_last_inserted_id(exploding_cursor) is None


@pytest.mark.parametrize(
    ("lastrowid", "expected"),
    [(42, 42), (0, 0), ("row-9", "row-9"), ("", None), (True, None), (False, None), (None, None), (object(), None)],
    ids=["int", "zero", "str", "empty-str", "bool-true", "bool-false", "none", "object"],
)
def test_common_resolve_last_inserted_id_guards(lastrowid: Any, expected: int | str | None) -> None:
    """CommonDriverAttributesMixin.resolve_last_inserted_id rejects bool and empty string values."""
    driver = _ExternalSyncDriver(object())
    cursor = _ExternalSyncCursor(rowcount=1, lastrowid=lastrowid)
    result = driver.resolve_last_inserted_id(cursor)
    assert type(result) is type(expected)
    assert result == expected


def test_common_resolve_last_inserted_id_missing_attribute() -> None:
    """CommonDriverAttributesMixin.resolve_last_inserted_id returns None when cursor lacks lastrowid."""
    driver = _ExternalSyncDriver(object())
    assert driver.resolve_last_inserted_id(object()) is None


@pytest.mark.parametrize(
    ("lastrowid", "operation_type", "rowcount", "expected"),
    [
        (42, "INSERT", 1, 42),
        (0, "INSERT", 1, 0),
        (True, "INSERT", 1, None),
        (False, "INSERT", 1, None),
        ("42", "INSERT", 1, None),
        (None, "INSERT", 1, None),
        (42, "INSERT", 0, None),
        (42, "UPDATE", 1, None),
    ],
    ids=["int", "zero", "bool-true", "bool-false", "str", "none", "zero-rowcount", "update"],
)
def test_sqlite_normalize_lastrowid_guards(
    lastrowid: Any, operation_type: OperationType, rowcount: int, expected: int | None
) -> None:
    """sqlite.core.normalize_lastrowid rejects bool and non-integer lastrowid values."""
    cursor = _ExternalSyncCursor(rowcount=rowcount, lastrowid=lastrowid)
    result = sqlite_normalize_lastrowid(cursor, operation_type, rowcount)
    assert type(result) is type(expected)
    assert result == expected


def test_sqlite_normalize_lastrowid_missing_attribute() -> None:
    """sqlite.core.normalize_lastrowid returns None when cursor lacks lastrowid."""
    assert sqlite_normalize_lastrowid(object(), "INSERT", 1) is None


@pytest.mark.parametrize(
    ("lastrowid", "operation_type", "rowcount", "expected"),
    [
        (42, "INSERT", 1, 42),
        (0, "INSERT", 1, 0),
        (True, "INSERT", 1, None),
        (False, "INSERT", 1, None),
        ("42", "INSERT", 1, None),
        (None, "INSERT", 1, None),
        (42, "INSERT", 0, None),
        (42, "UPDATE", 1, None),
    ],
    ids=["int", "zero", "bool-true", "bool-false", "str", "none", "zero-rowcount", "update"],
)
def test_aiosqlite_normalize_lastrowid_guards(
    lastrowid: Any, operation_type: OperationType, rowcount: int, expected: int | None
) -> None:
    """aiosqlite.core.normalize_lastrowid rejects bool and non-integer lastrowid values."""
    cursor = _ExternalSyncCursor(rowcount=rowcount, lastrowid=lastrowid)
    result = aiosqlite_normalize_lastrowid(cursor, operation_type, rowcount)
    assert type(result) is type(expected)
    assert result == expected


def test_aiosqlite_normalize_lastrowid_missing_attribute() -> None:
    """aiosqlite.core.normalize_lastrowid returns None when cursor lacks lastrowid."""
    assert aiosqlite_normalize_lastrowid(object(), "INSERT", 1) is None


def test_aiosqlite_normalize_lastrowid_reads_lastrowid_once() -> None:
    """aiosqlite.core.normalize_lastrowid reads cursor.lastrowid at most once."""

    class _CountingCursor:
        def __init__(self) -> None:
            self.reads = 0

        @property
        def lastrowid(self) -> int:
            self.reads += 1
            return 7

    cursor = _CountingCursor()
    assert aiosqlite_normalize_lastrowid(cursor, "INSERT", 1) == 7
    assert cursor.reads == 1


def test_driver_common_slots_and_lazy_open_streams(sqlite_sync_driver: SqliteDriver) -> None:
    """CommonDriverAttributesMixin omits redundant slots and allocates _open_streams lazily."""
    if not is_compiled():
        slots = CommonDriverAttributesMixin.__slots__
        for removed in ("_statement_pool", "_processed_state_pool", "_statement_cache", "_stmt_cache_rebind_processor"):
            assert removed not in slots
        assert "_execute_many_hit_executor" in slots
        assert "_raw_select_executor" in slots
    assert sqlite_sync_driver._statement_cache is sqlite_sync_driver._cache_holder._statement_cache
    assert sqlite_sync_driver._stmt_cache_rebind_processor is sqlite_sync_driver._cache_holder.rebind_processor
    assert sqlite_sync_driver._open_streams is None

    class _FakeStream:
        def __init__(self) -> None:
            self._closed = False
            self.session_closed = False

        def _mark_session_closed(self) -> None:
            self.session_closed = True
            self._closed = True

    stream = _FakeStream()
    assert sqlite_sync_driver._register_open_stream(stream) is stream
    assert sqlite_sync_driver._open_streams == [stream]

    sqlite_sync_driver._mark_closed()
    assert stream.session_closed is True
    assert sqlite_sync_driver._open_streams is None


def test_attach_observability_updates_flags_without_refreshing_cache_state(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """attach_observability updates cached observability flags directly without recomputing cache enablement."""
    monkeypatch.setattr(
        sqlite_sync_driver,
        "_refresh_statement_cache_state",
        lambda: pytest.fail("attach_observability should not call _refresh_statement_cache_state"),
    )
    observed: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(observed.append,)))
    sqlite_sync_driver.attach_observability(runtime)
    assert sqlite_sync_driver._observability is runtime
    assert sqlite_sync_driver._has_active_observability is True
    assert sqlite_sync_driver._observability_generation == runtime.hook_generation


def test_set_cached_statement_executor_clears_raw_and_many_executors(sqlite_sync_driver: SqliteDriver) -> None:
    """Clearing or replacing the cached executor clears _raw_select_executor and _execute_many_hit_executor."""

    def _dummy_executor(*_args: Any) -> Any:
        return None

    sqlite_sync_driver._raw_select_executor = _dummy_executor
    sqlite_sync_driver._execute_many_hit_executor = _dummy_executor

    assert sqlite_sync_driver.set_cached_statement_executor(None) is True
    assert sqlite_sync_driver._cache_hit_executor is None
    assert sqlite_sync_driver._cache_hit_state is None
    assert sqlite_sync_driver._raw_select_executor is None
    assert sqlite_sync_driver._execute_many_hit_executor is None

    sqlite_sync_driver._raw_select_executor = _dummy_executor
    sqlite_sync_driver._execute_many_hit_executor = _dummy_executor
    assert sqlite_sync_driver.set_cached_statement_executor(_dummy_executor, state="custom") is True
    assert sqlite_sync_driver._cache_hit_executor is _dummy_executor
    assert sqlite_sync_driver._cache_hit_state == "custom"
    assert sqlite_sync_driver._raw_select_executor is None
    assert sqlite_sync_driver._execute_many_hit_executor is None


def test_cache_statement_isolates_single_and_many_keys_and_skips_duplicate_clone(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_cache_statement computes cache_key before the existing-entry guard for both single and is_many queries."""
    raw_sql = "INSERT INTO items (a, b) VALUES (?, ?)"
    single_stmt = SQL(raw_sql, 1, "x", statement_config=sqlite_sync_driver.statement_config)
    single_stmt.compile()
    sqlite_sync_driver._cache_statement(single_stmt)
    assert sqlite_sync_driver._stmt_cache.get(raw_sql) is not None
    assert sqlite_sync_driver._stmt_cache.get(f"\x00many:{raw_sql}") is None

    many_stmt = SQL(raw_sql, [(1, "a"), (2, "b")], is_many=True, statement_config=sqlite_sync_driver.statement_config)
    many_stmt.compile()
    sqlite_sync_driver._cache_statement(many_stmt)
    assert sqlite_sync_driver._stmt_cache.get(f"\x00many:{raw_sql}") is not None

    monkeypatch.setattr(
        "sqlspec.driver._common._clone_processed_state",
        lambda *_args, **_kwargs: pytest.fail("duplicate is_many store should not clone processed state"),
    )
    sqlite_sync_driver._cache_statement(many_stmt)


def test_cache_statement_skips_is_many_when_preserve_original_params_for_many_enabled() -> None:
    """_cache_statement does not cache is_many statements when preserve_original_params_for_many is True."""
    cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            preserve_original_params_for_many=True,
        ),
    )
    driver = SqliteDriver(connection=sqlite3.connect(":memory:"), statement_config=cfg)
    raw_sql = "INSERT INTO items VALUES (?)"
    many_stmt = SQL(raw_sql, [(1,), (2,)], is_many=True, statement_config=cfg)
    many_stmt.compile()
    driver._cache_statement(many_stmt)
    assert driver._stmt_cache.get(f"\x00many:{raw_sql}") is None


def test_run_cached_execute_many_normalizes_outer_tuple_and_dispatches_executors(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_cached_execute_many normalizes outer tuple batches to list before executor and fallback dispatch."""
    raw_sql = "INSERT INTO items (id, name) VALUES (?, ?)"
    seed = SQL(raw_sql, [(1, "a"), (2, "b")], is_many=True, statement_config=sqlite_sync_driver.statement_config)
    seed.compile()
    sqlite_sync_driver._cache_statement(seed)

    received_by_executor: list[tuple[type, Any]] = []
    sentinel = DMLResult("INSERT", rows_affected=2)

    def _many_executor(
        _conn: Any, _sql: str, param_sets: Any, _cached: CachedQuery, _cfg: StatementConfig, _state: Any
    ) -> SQLResult:
        received_by_executor.append((type(param_sets), param_sets))
        return sentinel

    sqlite_sync_driver._execute_many_hit_executor = _many_executor
    result = run_cached_execute_many(sqlite_sync_driver, raw_sql, ((3, "c"), (4, "d")))
    assert result is sentinel
    assert received_by_executor == [(list, [(3, "c"), (4, "d")])]

    received_by_method: list[tuple[type, Any, str]] = []
    fallback_sentinel = DMLResult("INSERT", rows_affected=2)

    def _declining_executor(*_args: Any) -> None:
        return None

    def _fake_execute_cached_many(sql: str, param_sets: Any, cached: CachedQuery, compiled_sql: str) -> SQLResult:
        received_by_method.append((type(param_sets), param_sets, compiled_sql))
        stmt = sqlite_sync_driver._cached_many_statement(sql, cached, param_sets, compiled_sql=compiled_sql)
        assert stmt.is_many is True
        assert stmt._is_cache_direct is True
        return fallback_sentinel

    sqlite_sync_driver._execute_many_hit_executor = _declining_executor
    monkeypatch.setattr(sqlite_sync_driver, "_execute_cached_many", _fake_execute_cached_many)
    fallback_result = run_cached_execute_many(sqlite_sync_driver, raw_sql, ((5, "e"), (6, "f")))
    assert fallback_result is fallback_sentinel
    assert received_by_method == [(list, [(5, "e"), (6, "f")], raw_sql)]


@pytest.mark.parametrize(
    "bad_batch",
    [
        [],
        (),
        {(1, "a")},
        [(1, "a"), (2,)],
        [(1, "a"), (2, "b"), (3, "c", "extra")],
        [(1, "a"), {"id": 2, "name": "b"}],
        [(1, "a"), (2, "b"), "not-a-row"],
        [(Decimal("1.5"), "a"), (Decimal("2.5"),)],
    ],
    ids=[
        "empty-list",
        "empty-tuple",
        "set-container",
        "short-second-row",
        "long-third-row",
        "dict-in-positional-batch",
        "scalar-in-positional-batch",
        "coerced-first-row-short-second-row",
    ],
)
def test_run_cached_execute_many_rejects_malformed_or_heterogeneous_positional_batches(bad_batch: Any) -> None:
    """run_cached_execute_many validates every row in a single pass and returns None on shape or length mismatch."""
    cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            type_coercion_map={Decimal: str},
        ),
    )
    driver = SqliteDriver(connection=sqlite3.connect(":memory:"), statement_config=cfg)
    raw_sql = "INSERT INTO items (a, b) VALUES (?, ?)"
    seed = SQL(raw_sql, [(1, "a"), (2, "b")], is_many=True, statement_config=cfg)
    seed.compile()
    driver._cache_statement(seed)
    driver._execute_many_hit_executor = lambda *_args: pytest.fail("malformed batch must not invoke executor")

    assert run_cached_execute_many(driver, raw_sql, bad_batch) is None


@pytest.mark.parametrize(
    ("raw_sql", "seed_rows", "batch", "expected_sets"),
    [
        (
            "INSERT INTO items (price, label) VALUES (?, ?)",
            [(Decimal("1.00"), "seed")],
            ((Decimal("10.50"), "a"), (Decimal("20.75"), "b")),
            [("10.50", "a"), ("20.75", "b")],
        ),
        (
            "INSERT INTO items (price, label) VALUES (?, ?)",
            [(1, "seed")],
            [(1, "a"), (Decimal("2.50"), "b")],
            [(1, "a"), ("2.50", "b")],
        ),
        (
            "INSERT INTO items (price, label) VALUES (:price, :label)",
            [{"price": Decimal("1.00"), "label": "seed"}],
            ({"price": Decimal("3.25"), "label": "x"}, {"price": Decimal("4.75"), "label": "y"}),
            [("3.25", "x"), ("4.75", "y")],
        ),
    ],
    ids=["positional-coercion-tuple-batch", "positional-coercion-second-row", "named-mapping-coercion-tuple-batch"],
)
def test_run_cached_execute_many_rebinds_coerced_and_mapping_batches(
    raw_sql: str, seed_rows: list[Any], batch: Any, expected_sets: list[Any]
) -> None:
    """run_cached_execute_many coerces and rebinds positional and mapping batches into a list."""
    cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            type_coercion_map={Decimal: str},
        ),
    )
    driver = SqliteDriver(connection=sqlite3.connect(":memory:"), statement_config=cfg)
    seed = SQL(raw_sql, seed_rows, is_many=True, statement_config=cfg)
    seed.compile()
    driver._cache_statement(seed)

    captured: list[Any] = []
    sentinel = DMLResult("INSERT", rows_affected=2)

    def _capture_executor(
        _conn: Any, _sql: str, param_sets: Any, _cached: CachedQuery, _cfg: StatementConfig, _state: Any
    ) -> SQLResult:
        assert type(param_sets) is list
        captured.append(param_sets)
        return sentinel

    driver._execute_many_hit_executor = _capture_executor
    assert run_cached_execute_many(driver, raw_sql, batch) is sentinel
    assert captured == [expected_sets]


@pytest.mark.parametrize(
    "bad_mapping_batch",
    [[{"a": 1, "b": 2}, (3, 4)], [{"a": 1, "b": 2}, {"a": 3}]],
    ids=["mixed-dict-and-tuple", "missing-named-key-row-2"],
)
def test_run_cached_execute_many_rejects_malformed_mapping_batches(
    sqlite_sync_driver: SqliteDriver, bad_mapping_batch: list[Any]
) -> None:
    """run_cached_execute_many returns None for heterogeneous or missing-key mapping batches."""
    raw_sql = "INSERT INTO items (a, b) VALUES (:a, :b)"
    seed = SQL(raw_sql, [{"a": 1, "b": 2}], is_many=True, statement_config=sqlite_sync_driver.statement_config)
    seed.compile()
    sqlite_sync_driver._cache_statement(seed)
    sqlite_sync_driver._execute_many_hit_executor = lambda *_args: pytest.fail("invalid mapping batch must fall back")

    assert run_cached_execute_many(sqlite_sync_driver, raw_sql, bad_mapping_batch) is None


def test_run_cached_execute_many_falls_back_on_observability_and_custom_prepare_driver_parameters(
    sqlite_sync_driver: SqliteDriver,
) -> None:
    """run_cached_execute_many returns None when observability is active or prepare_driver_parameters is overridden."""
    raw_sql = "INSERT INTO items (id) VALUES (?)"
    seed = SQL(raw_sql, [(1,)], is_many=True, statement_config=sqlite_sync_driver.statement_config)
    seed.compile()
    sqlite_sync_driver._cache_statement(seed)
    sqlite_sync_driver._execute_many_hit_executor = lambda *_args: pytest.fail("fallback path must not run executor")

    events: list[StatementEvent] = []
    sqlite_sync_driver.attach_observability(
        ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    )
    assert run_cached_execute_many(sqlite_sync_driver, raw_sql, [(1,), (2,)]) is None

    class _CustomPrepareDriver(SqliteDriver):
        def prepare_driver_parameters(
            self,
            parameters: Any,
            statement_config: StatementConfig,
            is_many: bool = False,
            prepared_statement: Any | None = None,
        ) -> Any:
            return super().prepare_driver_parameters(
                parameters, statement_config, is_many=is_many, prepared_statement=prepared_statement
            )

    custom_driver = _CustomPrepareDriver(
        connection=sqlite_sync_driver.connection, statement_config=sqlite_sync_driver.statement_config
    )
    assert custom_driver._cache_hit_executor is None
    assert custom_driver._raw_select_executor is None
    assert custom_driver._execute_many_hit_executor is None
    custom_seed = SQL(raw_sql, [(1,)], is_many=True, statement_config=custom_driver.statement_config)
    custom_seed.compile()
    custom_driver._cache_statement(custom_seed)
    assert run_cached_execute_many(custom_driver, raw_sql, [(1,), (2,)]) is None


def test_raise_database_exception_guards_against_self_cause() -> None:
    """_raise_database_exception never sets an exception's __cause__ to itself."""
    err = SQLSpecError("already mapped")

    class _SelfHandler(BaseSyncExceptionHandler):
        def _map_exception(self, exc: Exception) -> Exception | None:
            return exc

    handler = _SelfHandler()
    handler.pending_exception = err
    with pytest.raises(SQLSpecError, match="already mapped") as exc_info:
        _raise_database_exception(handler, err)
    assert exc_info.value is err
    assert exc_info.value.__cause__ is None


def test_run_cached_execution_single_param_passthrough_inlines_check(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_cached_execution skips parameter_values_need_processing for single primitive passthrough params."""
    sqlite_sync_driver.execute("CREATE TABLE t_inline (id INTEGER PRIMARY KEY)")
    sqlite_sync_driver.execute("INSERT INTO t_inline (id) VALUES (?)", (1,))
    sqlite_sync_driver.execute("SELECT id FROM t_inline WHERE id = ?", (1,))

    monkeypatch.setattr(
        "sqlspec.driver._common.parameter_values_need_processing",
        lambda *_args, **_kwargs: pytest.fail(
            "1-param primitive passthrough should not call parameter_values_need_processing"
        ),
    )
    result = run_cached_execution(sqlite_sync_driver, "SELECT id FROM t_inline WHERE id = ?", (1,))
    assert isinstance(result, SQLResult)
    assert result.scalar() == 1


@dataclass
class _RawSelectUserSchema:
    id: int
    name: str


class _RawSelectRecord(dict[str, Any]):
    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _RawSqlSubclass(str):
    __slots__ = ()


class _BaseSyncRawSelectDriver(SqliteDriver):
    _execute_cache_hit = SyncDriverAdapterBase._execute_cache_hit
    _execute_cache_hit_with_cursor = SyncDriverAdapterBase._execute_cache_hit_with_cursor

    def __init__(self, connection: Any, statement_config: StatementConfig) -> None:
        super().__init__(connection=connection, statement_config=statement_config)
        self._cache_hit_executor = None
        self._raw_select_executor = None


class _BaseAsyncRawSelectDriver(AiosqliteDriver):
    _execute_cache_hit = AsyncDriverAdapterBase._execute_cache_hit
    _execute_cache_hit_with_cursor = AsyncDriverAdapterBase._execute_cache_hit_with_cursor

    def __init__(self, connection: Any, statement_config: StatementConfig) -> None:
        super().__init__(connection=connection, statement_config=statement_config)
        self._cache_hit_executor = None
        self._raw_select_executor = None


def _make_raw_sync_driver(base_driver: SqliteDriver) -> _BaseSyncRawSelectDriver:
    driver = _BaseSyncRawSelectDriver(connection=base_driver.connection, statement_config=base_driver.statement_config)
    driver._stmt_cache_enabled = True
    driver.execute("CREATE TABLE raw_items (id INTEGER PRIMARY KEY, name TEXT, score TEXT)")
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", "42"))
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (2, "beta", None))
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (3, "gamma", "99"))
    return driver


async def _make_raw_async_driver(base_driver: AiosqliteDriver) -> _BaseAsyncRawSelectDriver:
    driver = _BaseAsyncRawSelectDriver(connection=base_driver.connection, statement_config=base_driver.statement_config)
    driver._stmt_cache_enabled = True
    await driver.execute("CREATE TABLE raw_items (id INTEGER PRIMARY KEY, name TEXT, score TEXT)")
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", "42"))
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (2, "beta", None))
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (3, "gamma", "99"))
    return driver


@pytest.mark.parametrize(
    ("method_name", "sql", "params", "call_kwargs", "expected"),
    [
        (
            "select",
            "SELECT id, name FROM raw_items WHERE id <= ? ORDER BY id",
            (2,),
            {},
            [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}],
        ),
        (
            "fetch",
            "SELECT id, name FROM raw_items WHERE id <= ? ORDER BY id",
            (2,),
            {},
            [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}],
        ),
        ("select_one", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (999,), {}, None),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (999,), {}, None),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {}, "42"),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {}, "42"),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (2,), {"value_type": int}, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (2,), {"value_type": int}, None),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (999,), {"value_type": int}, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (999,), {"value_type": int}, None),
    ],
)
def test_sync_raw_select_hit_select_and_fetch_parity(
    sqlite_sync_driver: SqliteDriver,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    params: tuple[Any, ...],
    call_kwargs: dict[str, Any],
    expected: Any,
) -> None:
    """Warm sync select*/fetch* calls execute through _try_raw_select_hit without building SQLResult."""
    driver = _make_raw_sync_driver(sqlite_sync_driver)
    driver.execute(sql, params)
    monkeypatch.setattr(
        "sqlspec.driver._sync.run_cached_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass run_cached_execution"),
    )
    monkeypatch.setattr(
        driver,
        "dispatch_statement_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass dispatch_statement_execution"),
    )

    result = getattr(driver, method_name)(sql, params, **call_kwargs)
    assert result == expected


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method_name", "sql", "params", "call_kwargs", "expected"),
    [
        (
            "select",
            "SELECT id, name FROM raw_items WHERE id <= ? ORDER BY id",
            (2,),
            {},
            [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}],
        ),
        (
            "fetch",
            "SELECT id, name FROM raw_items WHERE id <= ? ORDER BY id",
            (2,),
            {},
            [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}],
        ),
        ("select_one", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (1,), {}, {"id": 1, "name": "alpha"}),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (999,), {}, None),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id = ?", (999,), {}, None),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {}, "42"),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {}, "42"),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (1,), {"value_type": int}, 42),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (2,), {"value_type": int}, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (2,), {"value_type": int}, None),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (999,), {"value_type": int}, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id = ?", (999,), {"value_type": int}, None),
    ],
)
async def test_async_raw_select_hit_select_and_fetch_parity(
    aiosqlite_async_driver: AiosqliteDriver,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    params: tuple[Any, ...],
    call_kwargs: dict[str, Any],
    expected: Any,
) -> None:
    """Warm async select*/fetch* calls execute through _try_raw_select_hit without building SQLResult."""
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    await driver.execute(sql, params)
    monkeypatch.setattr(
        "sqlspec.driver._async.run_cached_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass run_cached_execution"),
    )
    monkeypatch.setattr(
        driver,
        "dispatch_statement_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass dispatch_statement_execution"),
    )

    result = await getattr(driver, method_name)(sql, params, **call_kwargs)
    assert result == expected


@pytest.mark.parametrize(
    ("method_name", "sql", "params", "expected_error", "cause_type"),
    [
        ("select_one", "SELECT id, name FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("select_one", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("select_value", "SELECT score FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("fetch_value", "SELECT score FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
    ],
)
def test_sync_raw_select_hit_error_parity(
    sqlite_sync_driver: SqliteDriver,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    params: tuple[Any, ...],
    expected_error: type[Exception],
    cause_type: type[Exception] | None,
) -> None:
    """Warm sync raw select hits preserve exact 0-row and multi-row exception semantics."""
    driver = _make_raw_sync_driver(sqlite_sync_driver)
    driver.execute(sql, params)
    monkeypatch.setattr(
        "sqlspec.driver._sync.run_cached_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass run_cached_execution"),
    )

    with pytest.raises(expected_error) as exc_info:
        getattr(driver, method_name)(sql, params)
    if cause_type is not None:
        assert isinstance(exc_info.value.__cause__, cause_type)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method_name", "sql", "params", "expected_error", "cause_type"),
    [
        ("select_one", "SELECT id, name FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("select_value", "SELECT score FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("fetch_value", "SELECT score FROM raw_items WHERE id = ?", (999,), NotFoundError, ValueError),
        ("select_one", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("fetch_one", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("select_value", "SELECT score FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("fetch_value", "SELECT score FROM raw_items WHERE id <= ?", (2,), ValueError, None),
        ("select_one_or_none", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("fetch_one_or_none", "SELECT id, name FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("select_value_or_none", "SELECT score FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
        ("fetch_value_or_none", "SELECT score FROM raw_items WHERE id <= ?", (2,), MultipleResultsFoundError, None),
    ],
)
async def test_async_raw_select_hit_error_parity(
    aiosqlite_async_driver: AiosqliteDriver,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    params: tuple[Any, ...],
    expected_error: type[Exception],
    cause_type: type[Exception] | None,
) -> None:
    """Warm async raw select hits preserve exact 0-row and multi-row exception semantics."""
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    await driver.execute(sql, params)
    monkeypatch.setattr(
        "sqlspec.driver._async.run_cached_execution",
        lambda *_a, **_kw: pytest.fail("warm raw select hit must bypass run_cached_execution"),
    )

    with pytest.raises(expected_error) as exc_info:
        await getattr(driver, method_name)(sql, params)
    if cause_type is not None:
        assert isinstance(exc_info.value.__cause__, cause_type)


@pytest.mark.parametrize(
    ("row_format", "rows", "columns", "expected_rows", "expected_scalar"),
    [
        ("dict", [{"a": 10, "b": 20}], ["a", "b"], [{"a": 10, "b": 20}], 10),
        ("record", [_RawSelectRecord(a=10, b=20)], ["a", "b"], [{"a": 10, "b": 20}], 10),
        ("tuple", [(10,)], ["a"], [{"a": 10}], 10),
        ("tuple", [(10, 20, 30)], ["a", "b", "c"], [{"a": 10, "b": 20, "c": 30}], 10),
        ("tuple", [(10, 20, 30, 40)], ["a", "b", "c", "d"], [{"a": 10, "b": 20, "c": 30, "d": 40}], 10),
        (
            "tuple",
            [(10, 20, 30, 40, 50)],
            ["a", "b", "c", "d", "e"],
            [{"a": 10, "b": 20, "c": 30, "d": 40, "e": 50}],
            10,
        ),
        (
            "tuple",
            [(10, 20, 30, 40, 50, 60)],
            ["a", "b", "c", "d", "e", "f"],
            [{"a": 10, "b": 20, "c": 30, "d": 40, "e": 50, "f": 60}],
            10,
        ),
    ],
)
def test_raw_select_executor_row_formats_and_column_widths(
    sqlite_sync_driver: SqliteDriver,
    row_format: Any,
    rows: list[Any],
    columns: list[str],
    expected_rows: list[dict[str, Any]],
    expected_scalar: int,
) -> None:
    """_raw_select_executor supports dict, record, and 1..6-column tuple rows cleanly."""
    sqlite_sync_driver._stmt_cache_enabled = True
    sql = "SELECT 1"
    sqlite_sync_driver.execute(sql)
    sqlite_sync_driver._raw_select_executor = lambda *_a: (rows, columns, row_format)

    assert sqlite_sync_driver.select(sql) == expected_rows
    assert sqlite_sync_driver.select_one(sql) == expected_rows[0]
    assert sqlite_sync_driver.select_one_or_none(sql) == expected_rows[0]
    assert sqlite_sync_driver.select_value(sql) == expected_scalar
    assert sqlite_sync_driver.select_value_or_none(sql) == expected_scalar


@pytest.mark.anyio
async def test_async_raw_select_executor_awaits_result_and_falls_back_on_none(
    aiosqlite_async_driver: AiosqliteDriver,
) -> None:
    """Async _raw_select_executor awaits coroutine tuples and falls back to execute() when declining."""
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    sql = "SELECT id, name FROM raw_items WHERE id = ?"
    await driver.execute(sql, (1,))

    async def _hit_executor(*_args: Any) -> tuple[list[Any], list[str], Any]:
        return ([(99, "custom")], ["id", "name"], "tuple")

    driver._raw_select_executor = _hit_executor
    assert await driver.select_one(sql, (1,)) == {"id": 99, "name": "custom"}

    async def _decline_executor(*_args: Any) -> None:
        return None

    driver._raw_select_executor = _decline_executor
    assert await driver.select_one(sql, (1,)) == {"id": 1, "name": "alpha"}


def test_raw_select_tuple_without_columns_matches_empty_semantics(sqlite_sync_driver: SqliteDriver) -> None:
    """Tuple rows with empty column_names match SQLResult empty semantics across all extractors."""
    sqlite_sync_driver._stmt_cache_enabled = True
    sql = "SELECT 1"
    sqlite_sync_driver.execute(sql)
    sqlite_sync_driver._raw_select_executor = lambda *_a: ([(1,), (2,)], [], "tuple")

    assert sqlite_sync_driver.select(sql) == []
    assert sqlite_sync_driver.select_one_or_none(sql) is None
    assert sqlite_sync_driver.select_value_or_none(sql) is None
    with pytest.raises(NotFoundError):
        sqlite_sync_driver.select_one(sql)
    with pytest.raises(NotFoundError):
        sqlite_sync_driver.select_value(sql)


@pytest.mark.parametrize("override_method", ["execute", "_execute_cache_hit", "_execute_cache_hit_with_cursor"])
def test_sync_subclass_override_bypasses_raw_select_hit_without_executor(
    sqlite_sync_driver: SqliteDriver, override_method: str
) -> None:
    """Sync subclasses overriding execute or _execute_cache_hit* bypass _try_raw_select_hit."""
    base = _make_raw_sync_driver(sqlite_sync_driver)
    calls: list[str] = []

    class _ExecSubDriver(_BaseSyncRawSelectDriver):
        def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            calls.append("execute")
            return super().execute(statement, *parameters, **kwargs)

    class _HitSubDriver(_BaseSyncRawSelectDriver):
        def _execute_cache_hit(self, sql: str, params: Any, cached: CachedQuery) -> SQLResult:
            calls.append("_execute_cache_hit")
            return super()._execute_cache_hit(sql, params, cached)

    class _CursorSubDriver(_BaseSyncRawSelectDriver):
        def _execute_cache_hit_with_cursor(self, sql: str, params: Any, cached: CachedQuery) -> SQLResult:
            calls.append("_execute_cache_hit_with_cursor")
            return super()._execute_cache_hit_with_cursor(sql, params, cached)

    sub_map: dict[str, type[_BaseSyncRawSelectDriver]] = {
        "execute": _ExecSubDriver,
        "_execute_cache_hit": _HitSubDriver,
        "_execute_cache_hit_with_cursor": _CursorSubDriver,
    }
    sub = sub_map[override_method](connection=base.connection, statement_config=base.statement_config)
    sub._stmt_cache_enabled = True
    sql = "SELECT id, name FROM raw_items WHERE id = ?"
    sub.execute(sql, (1,))
    calls.clear()

    assert sub._try_raw_select_hit(sql, ((1,),), None, {}) is None
    row = sub.select_one(sql, (1,))
    assert row == {"id": 1, "name": "alpha"}
    assert calls == [override_method]


@pytest.mark.anyio
@pytest.mark.parametrize("override_method", ["execute", "_execute_cache_hit", "_execute_cache_hit_with_cursor"])
async def test_async_subclass_override_bypasses_raw_select_hit_without_executor(
    aiosqlite_async_driver: AiosqliteDriver, override_method: str
) -> None:
    """Async subclasses overriding execute or _execute_cache_hit* bypass _try_raw_select_hit."""
    base = await _make_raw_async_driver(aiosqlite_async_driver)
    calls: list[str] = []

    class _ExecSubAsyncDriver(_BaseAsyncRawSelectDriver):
        async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            calls.append("execute")
            return await super().execute(statement, *parameters, **kwargs)

    class _HitSubAsyncDriver(_BaseAsyncRawSelectDriver):
        async def _execute_cache_hit(self, sql: str, params: Any, cached: CachedQuery) -> SQLResult:
            calls.append("_execute_cache_hit")
            return await super()._execute_cache_hit(sql, params, cached)

    class _CursorSubAsyncDriver(_BaseAsyncRawSelectDriver):
        async def _execute_cache_hit_with_cursor(self, sql: str, params: Any, cached: CachedQuery) -> SQLResult:
            calls.append("_execute_cache_hit_with_cursor")
            return await super()._execute_cache_hit_with_cursor(sql, params, cached)

    sub_map: dict[str, type[_BaseAsyncRawSelectDriver]] = {
        "execute": _ExecSubAsyncDriver,
        "_execute_cache_hit": _HitSubAsyncDriver,
        "_execute_cache_hit_with_cursor": _CursorSubAsyncDriver,
    }
    sub = sub_map[override_method](connection=base.connection, statement_config=base.statement_config)
    sub._stmt_cache_enabled = True
    sql = "SELECT id, name FROM raw_items WHERE id = ?"
    await sub.execute(sql, (1,))
    calls.clear()

    assert await sub._try_raw_select_hit(sql, ((1,),), None, {}) is None
    row = await sub.select_one(sql, (1,))
    assert row == {"id": 1, "name": "alpha"}
    assert calls == [override_method]


def test_sync_raw_select_hit_bypasses_mapping_params_schema_type_str_subclass_observability_and_cache_executor(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mapping params, schema_type, str subclasses, observability, and _cache_hit_executor bypass _try_raw_select_hit."""
    driver = _make_raw_sync_driver(sqlite_sync_driver)
    named_sql = "SELECT id, name FROM raw_items WHERE id = :id"
    pos_sql = "SELECT id, name FROM raw_items WHERE id = ?"
    driver.execute(named_sql, {"id": 1})
    driver.execute(pos_sql, (1,))

    assert driver._try_raw_select_hit(named_sql, ({"id": 1},), None, {}) is None
    assert driver._try_raw_select_hit(named_sql, (), None, {"id": 1}) is None
    assert driver._try_raw_select_hit(_RawSqlSubclass(pos_sql), ((1,),), None, {}) is None

    schema_row = driver.select_one(pos_sql, (1,), schema_type=_RawSelectUserSchema)
    assert schema_row == _RawSelectUserSchema(id=1, name="alpha")

    called_fast_exec = False

    def _fail_run_cached(*_a: Any, **_kw: Any) -> Any:
        nonlocal called_fast_exec
        called_fast_exec = True
        return None

    monkeypatch.setattr("sqlspec.driver._sync.run_cached_execution", _fail_run_cached)
    res = driver.execute(_RawSqlSubclass(pos_sql), (1,))
    assert called_fast_exec is False
    assert res.one() == {"id": 1, "name": "alpha"}
    monkeypatch.setattr("sqlspec.driver._sync.run_cached_execution", run_cached_execution)

    events: list[StatementEvent] = []
    driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))
    assert driver._try_raw_select_hit(pos_sql, ((1,),), None, {}) is None
    assert driver.select_one(pos_sql, (1,)) == {"id": 1, "name": "alpha"}
    assert len(events) == 1
    driver.attach_observability(ObservabilityRuntime())

    executor_calls: list[str] = []

    def _custom_hit_executor(
        _conn: Any, _sql: str, _params: Any, _cached: CachedQuery, _cfg: StatementConfig, _state: Any
    ) -> SQLResult:
        executor_calls.append("hit_executor")
        return SQLResult(
            statement=SQL(pos_sql, (1,), statement_config=driver.statement_config),
            data=[{"id": 1, "name": "from-executor"}],
            rows_affected=1,
            column_names=["id", "name"],
        )

    driver._cache_hit_executor = _custom_hit_executor
    assert driver._try_raw_select_hit(pos_sql, ((1,),), None, {}) is None
    assert driver.select_one(pos_sql, (1,)) == {"id": 1, "name": "from-executor"}
    assert executor_calls == ["hit_executor"]


@pytest.mark.anyio
async def test_async_raw_select_hit_bypasses_mapping_params_and_custom_cache_executor(
    aiosqlite_async_driver: AiosqliteDriver,
) -> None:
    """Async _try_raw_select_hit bypasses mapping params, str subclasses, and custom _cache_hit_executor."""
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    named_sql = "SELECT id, name FROM raw_items WHERE id = :id"
    pos_sql = "SELECT id, name FROM raw_items WHERE id = ?"
    await driver.execute(named_sql, {"id": 1})
    await driver.execute(pos_sql, (1,))

    assert await driver._try_raw_select_hit(named_sql, ({"id": 1},), None, {}) is None
    assert await driver._try_raw_select_hit(named_sql, (), None, {"id": 1}) is None
    assert await driver._try_raw_select_hit(_RawSqlSubclass(pos_sql), ((1,),), None, {}) is None

    async def _custom_async_hit_executor(
        _conn: Any, _sql: str, _params: Any, _cached: CachedQuery, _cfg: StatementConfig, _state: Any
    ) -> SQLResult:
        return SQLResult(
            statement=SQL(pos_sql, (1,), statement_config=driver.statement_config),
            data=[{"id": 1, "name": "from-async-executor"}],
            rows_affected=1,
            column_names=["id", "name"],
        )

    driver._cache_hit_executor = _custom_async_hit_executor
    assert await driver._try_raw_select_hit(pos_sql, ((1,),), None, {}) is None
    assert await driver.select_one(pos_sql, (1,)) == {"id": 1, "name": "from-async-executor"}


@pytest.mark.anyio
@pytest.mark.parametrize("fail_stage", [None, "execute", "fetchall"])
async def test_async_raw_select_dbapi_fallback_awaits_and_always_exits_context(
    aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch, fail_stage: str | None
) -> None:
    """Async DB-API fallback awaits execute/fetchall and always calls exit_async_context."""
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    sql = "SELECT ? AS val"
    await driver.execute(sql, (7,))

    exit_calls: list[BaseException | None] = []
    awaited_stages: list[str] = []

    class _AwaitableCursor:
        description = (("val",),)

        async def execute(self, _sql: str, _params: Any = None) -> None:
            awaited_stages.append("execute")
            if fail_stage == "execute":
                msg = "boom execute"
                raise RuntimeError(msg)

        async def fetchall(self) -> tuple[tuple[int, ...], ...]:
            awaited_stages.append("fetchall")
            if fail_stage == "fetchall":
                msg = "boom fetchall"
                raise RuntimeError(msg)
            return ((7,),)

    class _CursorContext:
        async def __aenter__(self) -> _AwaitableCursor:
            return _AwaitableCursor()

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
            exit_calls.append(exc_val)
            return False

    monkeypatch.setattr(driver, "with_cursor", lambda _conn: _CursorContext())

    if fail_stage is None:
        raw = await driver._try_raw_select_hit(sql, ((7,),), None, {})
        assert raw == ([(7,)], ["val"], "tuple")
        assert awaited_stages == ["execute", "fetchall"]
        assert exit_calls == [None]
    else:
        with pytest.raises(RuntimeError, match=f"boom {fail_stage}"):
            await driver._try_raw_select_hit(sql, ((7,),), None, {})
        assert len(exit_calls) == 1
        assert isinstance(exit_calls[0], RuntimeError)


@pytest.mark.anyio
async def test_raw_select_hit_auto_begin_on_write_for_returning_statement(
    sqlite_sync_driver: SqliteDriver, aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_try_raw_select_hit invokes begin() when _auto_begin_on_write is armed on RETURNING writes."""
    sync_driver = _make_raw_sync_driver(sqlite_sync_driver)
    returning_sql = "INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?) RETURNING id"
    sync_driver.execute(returning_sql, (10, "ten", "10"))

    sync_begins: list[str] = []
    sync_driver._auto_begin_on_write = True
    monkeypatch.setattr(sync_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(sync_driver, "begin", lambda: sync_begins.append("begin"))
    assert sync_driver.select_value(returning_sql, (11, "eleven", "11")) == 11
    assert sync_begins == ["begin"]

    async_driver = await _make_raw_async_driver(aiosqlite_async_driver)
    await async_driver.execute(returning_sql, (10, "ten", "10"))

    async_begins: list[str] = []

    async def _async_begin() -> None:
        async_begins.append("begin")

    async_driver._auto_begin_on_write = True
    monkeypatch.setattr(async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(async_driver, "begin", _async_begin)
    assert await async_driver.select_value(returning_sql, (11, "eleven", "11")) == 11
    assert async_begins == ["begin"]


@pytest.mark.parametrize("has_special_data", [False, True], ids=["dml-result", "special-data-preserved"])
def test_sync_execute_many_auto_begin_and_execute_cached_many_special_data(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch, has_special_data: bool
) -> None:
    """Sync execute_many arms _auto_begin_on_write before L1 cache hit and preserves special_data."""
    sqlite_sync_driver._stmt_cache_enabled = True
    sqlite_sync_driver.execute("CREATE TABLE batch_items (id INTEGER PRIMARY KEY, name TEXT)")
    raw_sql = "INSERT INTO batch_items (id, name) VALUES (?, ?)"
    sqlite_sync_driver.execute_many(raw_sql, [(1, "seed")])

    order: list[str] = []

    def _track_begin() -> None:
        order.append("begin")

    def _track_cached_batch(*_args: Any) -> None:
        order.append("cache_hit")

    def _fake_dispatch_many(cursor: Any, statement: SQL) -> ExecutionResult:
        if has_special_data:
            return sqlite_sync_driver.create_execution_result(
                cursor,
                rowcount_override=2,
                is_many_result=True,
                special_data={"oracle_batch_errors": [{"offset": 1}], "oracle_dml_row_counts": [1, 0]},
            )
        return sqlite_sync_driver.create_execution_result(
            cursor, rowcount_override=2, last_inserted_id=42, is_many_result=True
        )

    sqlite_sync_driver._auto_begin_on_write = True
    monkeypatch.setattr(sqlite_sync_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(sqlite_sync_driver, "begin", _track_begin)
    sqlite_sync_driver._execute_many_hit_executor = _track_cached_batch
    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute_many", _fake_dispatch_many)

    result = sqlite_sync_driver.execute_many(raw_sql, [(2, "a"), (3, "b")])
    assert order == ["begin", "cache_hit"]
    if has_special_data:
        assert type(result) is SQLResult
        assert result.metadata["oracle_batch_errors"] == [{"offset": 1}]
        assert result.metadata["oracle_dml_row_counts"] == [1, 0]
    else:
        assert type(result) is DMLResult
        assert result.rows_affected == 2
        assert result.last_inserted_id == 42


@pytest.mark.anyio
@pytest.mark.parametrize("has_special_data", [False, True], ids=["dml-result", "special-data-preserved"])
async def test_async_execute_many_auto_begin_and_execute_cached_many_special_data(
    aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch, has_special_data: bool
) -> None:
    """Async execute_many arms _auto_begin_on_write before L1 cache hit and preserves special_data."""
    aiosqlite_async_driver._stmt_cache_enabled = True
    await aiosqlite_async_driver.execute("CREATE TABLE batch_items (id INTEGER PRIMARY KEY, name TEXT)")
    raw_sql = "INSERT INTO batch_items (id, name) VALUES (?, ?)"
    await aiosqlite_async_driver.execute_many(raw_sql, [(1, "seed")])

    order: list[str] = []

    async def _track_begin() -> None:
        order.append("begin")

    def _track_cached_batch(*_args: Any) -> None:
        order.append("cache_hit")

    async def _fake_dispatch_many(cursor: Any, statement: SQL) -> ExecutionResult:
        if has_special_data:
            return aiosqlite_async_driver.create_execution_result(
                cursor,
                rowcount_override=2,
                is_many_result=True,
                special_data={"oracle_batch_errors": [{"offset": 0}], "oracle_dml_row_counts": [0, 1]},
            )
        return aiosqlite_async_driver.create_execution_result(
            cursor, rowcount_override=2, last_inserted_id=77, is_many_result=True
        )

    aiosqlite_async_driver._auto_begin_on_write = True
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(aiosqlite_async_driver, "begin", _track_begin)
    aiosqlite_async_driver._execute_many_hit_executor = _track_cached_batch
    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute_many", _fake_dispatch_many)

    result = await aiosqlite_async_driver.execute_many(raw_sql, [(2, "a"), (3, "b")])
    assert order == ["begin", "cache_hit"]
    if has_special_data:
        assert type(result) is SQLResult
        assert result.metadata["oracle_batch_errors"] == [{"offset": 0}]
        assert result.metadata["oracle_dml_row_counts"] == [0, 1]
    else:
        assert type(result) is DMLResult
        assert result.rows_affected == 2
        assert result.last_inserted_id == 77


@pytest.mark.anyio
async def test_execute_cached_many_returns_rows_and_closed_connection(
    sqlite_sync_driver: SqliteDriver, aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_execute_cached_many delegates to build_statement_result when returns_rows is True and rejects closed connections."""
    returning_cached = _make_cached(
        compiled_sql="INSERT INTO items (id) VALUES (?) RETURNING id",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=True),
    )

    def _sync_returning_dispatch(cursor: Any, _statement: SQL) -> ExecutionResult:
        return sqlite_sync_driver.create_execution_result(
            cursor,
            selected_data=[(1,), (2,)],
            column_names=["id"],
            data_row_count=2,
            is_select_result=True,
            row_format="tuple",
        )

    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute_many", _sync_returning_dispatch)
    sync_res = sqlite_sync_driver._execute_cached_many(
        returning_cached.compiled_sql, [(1,), (2,)], returning_cached, returning_cached.compiled_sql
    )
    assert type(sync_res) is SQLResult
    assert sync_res.all() == [{"id": 1}, {"id": 2}]

    async def _async_returning_dispatch(cursor: Any, _statement: SQL) -> ExecutionResult:
        return aiosqlite_async_driver.create_execution_result(
            cursor,
            selected_data=[(3,), (4,)],
            column_names=["id"],
            data_row_count=2,
            is_select_result=True,
            row_format="tuple",
        )

    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute_many", _async_returning_dispatch)
    async_res = await aiosqlite_async_driver._execute_cached_many(
        returning_cached.compiled_sql, [(3,), (4,)], returning_cached, returning_cached.compiled_sql
    )
    assert type(async_res) is SQLResult
    assert async_res.all() == [{"id": 3}, {"id": 4}]

    dml_cached = _make_cached(
        compiled_sql="INSERT INTO items (id) VALUES (?)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )
    sqlite_sync_driver.connection = _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError):
        sqlite_sync_driver._execute_cached_many(dml_cached.compiled_sql, [(1,)], dml_cached, dml_cached.compiled_sql)

    aiosqlite_async_driver.connection = _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError):
        await aiosqlite_async_driver._execute_cached_many(
            dml_cached.compiled_sql, [(1,)], dml_cached, dml_cached.compiled_sql
        )


class _CacheMsgspecUser(msgspec.Struct):
    id: int
    name: str


class _CachePydanticUser(pydantic.BaseModel):
    id: int
    name: str


@dataclass
class _CacheDataclassUser:
    id: int
    name: str


@attrs.define
class _CacheAttrsUser:
    id: int
    name: str


_CACHE_SCHEMA_MAP: dict[str, type[Any]] = {
    "msgspec": _CacheMsgspecUser,
    "pydantic": _CachePydanticUser,
    "dataclass": _CacheDataclassUser,
    "attrs": _CacheAttrsUser,
}


@pytest.mark.parametrize("library", ["msgspec", "pydantic", "dataclass", "attrs"])
def test_sync_raw_select_hit_hydrates_all_schema_libraries_without_sql_result(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch, library: str
) -> None:
    """Warm sync select/fetch methods hydrate tuples without allocating CachedSelectResult."""
    schema_type = _CACHE_SCHEMA_MAP[library]
    driver = _make_raw_sync_driver(sqlite_sync_driver)
    sql_all = "SELECT id, name FROM raw_items ORDER BY id"
    sql_one = "SELECT id, name FROM raw_items WHERE id = ?"
    cold_all = driver.select(sql_all, schema_type=schema_type)
    cold_one = driver.select_one(sql_one, 1, schema_type=schema_type)
    cold_maybe = driver.select_one_or_none(sql_one, 2, schema_type=schema_type)

    def _forbid_cached_select(*args: Any, **kwargs: Any) -> Any:
        msg = "CachedSelectResult should not be constructed on warm raw-select hit"
        raise AssertionError(msg)

    monkeypatch.setattr("sqlspec.driver._sync.run_cached_execution", _forbid_cached_select)
    monkeypatch.setattr(driver, "dispatch_statement_execution", _forbid_cached_select)
    monkeypatch.setattr("sqlspec.core.result._base.CachedSelectResult", _forbid_cached_select)
    monkeypatch.setattr("sqlspec.core.result._base.SQLResult", _forbid_cached_select)
    assert driver.select(sql_all, schema_type=schema_type) == cold_all
    assert driver.fetch(sql_all, schema_type=schema_type) == cold_all
    assert driver.select_one(sql_one, 1, schema_type=schema_type) == cold_one
    assert driver.fetch_one(sql_one, 1, schema_type=schema_type) == cold_one
    assert driver.select_one_or_none(sql_one, 2, schema_type=schema_type) == cold_maybe
    assert driver.fetch_one_or_none(sql_one, 2, schema_type=schema_type) == cold_maybe
    assert driver.select_one_or_none(sql_one, 999, schema_type=schema_type) is None
    assert driver.fetch_one_or_none(sql_one, 999, schema_type=schema_type) is None

    with pytest.raises(NotFoundError):
        driver.select_one(sql_one, 999, schema_type=schema_type)
    with pytest.raises(NotFoundError):
        driver.fetch_one(sql_one, 999, schema_type=schema_type)
    with pytest.raises(ValueError, match="Multiple results found"):
        driver.select_one(sql_all, schema_type=schema_type)
    with pytest.raises(ValueError, match="Multiple results found"):
        driver.fetch_one(sql_all, schema_type=schema_type)
    with pytest.raises(MultipleResultsFoundError):
        driver.select_one_or_none(sql_all, schema_type=schema_type)
    with pytest.raises(MultipleResultsFoundError):
        driver.fetch_one_or_none(sql_all, schema_type=schema_type)


@pytest.mark.anyio
@pytest.mark.parametrize("library", ["msgspec", "pydantic", "dataclass", "attrs"])
async def test_async_raw_select_hit_hydrates_all_schema_libraries_without_sql_result(
    aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch, library: str
) -> None:
    """Warm async select/fetch methods hydrate tuples without allocating CachedSelectResult."""
    schema_type = _CACHE_SCHEMA_MAP[library]
    driver = await _make_raw_async_driver(aiosqlite_async_driver)
    sql_all = "SELECT id, name FROM raw_items ORDER BY id"
    sql_one = "SELECT id, name FROM raw_items WHERE id = ?"
    cold_all = await driver.select(sql_all, schema_type=schema_type)
    cold_one = await driver.select_one(sql_one, 1, schema_type=schema_type)
    cold_maybe = await driver.select_one_or_none(sql_one, 2, schema_type=schema_type)

    def _forbid_cached_select(*args: Any, **kwargs: Any) -> Any:
        msg = "CachedSelectResult should not be constructed on warm raw-select hit"
        raise AssertionError(msg)

    monkeypatch.setattr("sqlspec.driver._async.run_cached_execution", _forbid_cached_select)
    monkeypatch.setattr(driver, "dispatch_statement_execution", _forbid_cached_select)
    monkeypatch.setattr("sqlspec.core.result._base.CachedSelectResult", _forbid_cached_select)
    monkeypatch.setattr("sqlspec.core.result._base.SQLResult", _forbid_cached_select)
    assert await driver.select(sql_all, schema_type=schema_type) == cold_all
    assert await driver.fetch(sql_all, schema_type=schema_type) == cold_all
    assert await driver.select_one(sql_one, 1, schema_type=schema_type) == cold_one
    assert await driver.fetch_one(sql_one, 1, schema_type=schema_type) == cold_one
    assert await driver.select_one_or_none(sql_one, 2, schema_type=schema_type) == cold_maybe
    assert await driver.fetch_one_or_none(sql_one, 2, schema_type=schema_type) == cold_maybe
    assert await driver.select_one_or_none(sql_one, 999, schema_type=schema_type) is None
    assert await driver.fetch_one_or_none(sql_one, 999, schema_type=schema_type) is None

    with pytest.raises(NotFoundError):
        await driver.select_one(sql_one, 999, schema_type=schema_type)
    with pytest.raises(NotFoundError):
        await driver.fetch_one(sql_one, 999, schema_type=schema_type)
    with pytest.raises(ValueError, match="Multiple results found"):
        await driver.select_one(sql_all, schema_type=schema_type)
    with pytest.raises(ValueError, match="Multiple results found"):
        await driver.fetch_one(sql_all, schema_type=schema_type)
    with pytest.raises(MultipleResultsFoundError):
        await driver.select_one_or_none(sql_all, schema_type=schema_type)
    with pytest.raises(MultipleResultsFoundError):
        await driver.fetch_one_or_none(sql_all, schema_type=schema_type)


def test_raw_select_empty_column_names_matches_cold_errors(sqlite_sync_driver: SqliteDriver) -> None:
    """Tuple rows with empty column_names enforce empty-result semantics before schema hydration."""
    sqlite_sync_driver._stmt_cache_enabled = True
    sql = "SELECT 1"
    sqlite_sync_driver.execute(sql)
    raw_rows: tuple[list[Any], list[str], str] = ([(1, "Alice")], [], "tuple")
    sqlite_sync_driver._raw_select_executor = lambda *_args: raw_rows
    assert sqlite_sync_driver.select_one_or_none(sql, schema_type=_CacheMsgspecUser) is None
    with pytest.raises(NotFoundError):
        sqlite_sync_driver.select_one(sql, schema_type=_CacheMsgspecUser)


def test_sqlite_select_one_performs_single_query_cache_hit_per_call(sqlite_sync_driver: SqliteDriver) -> None:
    """100 warm SqliteDriver.select_one calls perform 100 QueryCache hits on both raw and fallback paths."""
    sql = "SELECT ? AS n"
    assert sqlite_sync_driver._can_raw_select is True
    assert sqlite_sync_driver.select_one(sql, (0,)) == {"n": 0}

    sqlite_sync_driver._stmt_cache.reset_stats()
    for idx in range(100):
        assert sqlite_sync_driver.select_one(sql, (idx,)) == {"n": idx}

    stats = sqlite_sync_driver._stmt_cache.get_stats()
    assert stats.hits == 100
    assert stats.misses == 0

    sqlite_sync_driver._raw_select_executor = None
    assert sqlite_sync_driver._can_raw_select is False
    sqlite_sync_driver._stmt_cache.reset_stats()
    for idx in range(100):
        assert sqlite_sync_driver.select_one(sql, (idx,)) == {"n": idx}

    fallback_stats = sqlite_sync_driver._stmt_cache.get_stats()
    assert fallback_stats.hits == 100
    assert fallback_stats.misses == 0


@pytest.mark.anyio
async def test_aiosqlite_select_one_performs_single_query_cache_hit_per_call(
    aiosqlite_async_driver: AiosqliteDriver,
) -> None:
    """100 warm AiosqliteDriver.select_one calls perform 100 QueryCache hits on both raw and fallback paths."""
    sql = "SELECT ? AS n"
    assert aiosqlite_async_driver._can_raw_select is True
    assert await aiosqlite_async_driver.select_one(sql, (0,)) == {"n": 0}

    aiosqlite_async_driver._stmt_cache.reset_stats()
    for idx in range(100):
        assert await aiosqlite_async_driver.select_one(sql, (idx,)) == {"n": idx}

    stats = aiosqlite_async_driver._stmt_cache.get_stats()
    assert stats.hits == 100
    assert stats.misses == 0

    aiosqlite_async_driver._raw_select_executor = None
    assert aiosqlite_async_driver._can_raw_select is False
    aiosqlite_async_driver._stmt_cache.reset_stats()
    for idx in range(100):
        assert await aiosqlite_async_driver.select_one(sql, (idx,)) == {"n": idx}

    fallback_stats = aiosqlite_async_driver._stmt_cache.get_stats()
    assert fallback_stats.hits == 100
    assert fallback_stats.misses == 0


@pytest.mark.anyio
async def test_driver_precomputed_override_flags_and_executor_toggling(
    sqlite_sync_driver: SqliteDriver, aiosqlite_async_driver: AiosqliteDriver
) -> None:
    """Precomputed driver flags detect method overrides and reflect executor toggling."""
    assert sqlite_sync_driver._uses_default_execute is True
    assert sqlite_sync_driver._uses_default_prepare_params is True
    assert sqlite_sync_driver._can_raw_select is True

    base_sync = _make_raw_sync_driver(sqlite_sync_driver)
    assert base_sync._uses_default_execute is True
    assert base_sync._uses_default_prepare_params is True
    assert base_sync._can_raw_select is True

    def _custom_executor(*_args: Any) -> Any:
        return None

    assert base_sync.set_cached_statement_executor(_custom_executor) is True
    assert base_sync._can_raw_select is False
    assert base_sync.set_cached_statement_executor(None) is True
    assert base_sync._can_raw_select is True

    assert sqlite_sync_driver.set_cached_statement_executor(None) is True
    assert sqlite_sync_driver._can_raw_select is False
    sqlite_sync_driver._raw_select_executor = lambda *_args: ([], [], "tuple")
    assert sqlite_sync_driver._can_raw_select is True
    assert sqlite_sync_driver.set_cached_statement_executor(None) is True
    assert sqlite_sync_driver._can_raw_select is False

    execute_calls: list[str] = []
    prepare_calls: list[str] = []

    class _OverrideExecuteDriver(_BaseSyncRawSelectDriver):
        def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            execute_calls.append("sync_execute")
            return super().execute(statement, *parameters, **kwargs)

    class _OverridePrepareDriver(SqliteDriver):
        def prepare_driver_parameters(
            self,
            parameters: Any,
            statement_config: StatementConfig,
            is_many: bool = False,
            prepared_statement: Any | None = None,
        ) -> Any:
            prepare_calls.append("sync_prepare")
            return super().prepare_driver_parameters(
                parameters, statement_config, is_many=is_many, prepared_statement=prepared_statement
            )

    class _OverrideAsyncExecuteDriver(_BaseAsyncRawSelectDriver):
        async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            execute_calls.append("async_execute")
            return await super().execute(statement, *parameters, **kwargs)

    exec_driver = _OverrideExecuteDriver(connection=base_sync.connection, statement_config=base_sync.statement_config)
    exec_driver._raw_select_executor = lambda *_args: pytest.fail("overridden execute must bypass raw select")
    assert exec_driver._uses_default_execute is False
    assert exec_driver._can_raw_select is False
    exec_driver.execute("SELECT id, name FROM raw_items WHERE id = ?", (1,))
    execute_calls.clear()
    assert exec_driver.select_one("SELECT id, name FROM raw_items WHERE id = ?", (1,)) == {"id": 1, "name": "alpha"}
    assert execute_calls == ["sync_execute"]

    prep_driver = _OverridePrepareDriver(
        connection=sqlite_sync_driver.connection, statement_config=sqlite_sync_driver.statement_config
    )
    assert prep_driver._uses_default_prepare_params is False
    assert prep_driver._cache_hit_executor is None
    assert prep_driver._raw_select_executor is None
    assert prep_driver._execute_many_hit_executor is None
    prep_driver.execute("CREATE TABLE prep_override_items (id INTEGER)")
    insert_sql = "INSERT INTO prep_override_items (id) VALUES (?)"
    prep_driver.execute_many(insert_sql, [(1,)])
    prepare_calls.clear()
    prep_driver.execute_many(insert_sql, [(2,), (3,)])
    assert prepare_calls == ["sync_prepare"]

    base_async = await _make_raw_async_driver(aiosqlite_async_driver)
    assert base_async._can_raw_select is True
    async_exec_driver = _OverrideAsyncExecuteDriver(
        connection=base_async.connection, statement_config=base_async.statement_config
    )
    async_exec_driver._raw_select_executor = lambda *_args: pytest.fail("overridden async execute must bypass raw")
    assert async_exec_driver._uses_default_execute is False
    assert async_exec_driver._can_raw_select is False
    await async_exec_driver.execute("SELECT id, name FROM raw_items WHERE id = ?", (1,))
    execute_calls.clear()
    assert await async_exec_driver.select_one("SELECT id, name FROM raw_items WHERE id = ?", (1,)) == {
        "id": 1,
        "name": "alpha",
    }
    assert execute_calls == ["async_execute"]


def test_sqlcommenter_cache_hit_appends_wire_comment_without_cloning_cached_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """enable_sqlcommenter=True appends dynamic comments on cache hits without cloning or mutating CachedQuery."""
    from sqlspec.adapters.sqlite.core import default_statement_config as sqlite_default_config

    conn = sqlite3.connect(":memory:")
    traced_sql: list[str] = []
    conn.set_trace_callback(traced_sql.append)
    try:
        config = sqlite_default_config.replace(
            enable_sqlcommenter=True, sqlcommenter_enable_context=True, sqlcommenter_attributes={"db_driver": "sqlite"}
        )
        driver = SqliteDriver(connection=conn, statement_config=config)
        sql = "SELECT ? AS n"

        with SQLCommenterContext.scope({"route": "/first"}):
            cold = driver.execute(sql, (1,))
        assert cold.one() == {"n": 1}

        cached = driver._stmt_cache.get(sql)
        assert cached is not None
        assert cached.compiled_sql == sql

        if not is_compiled():
            monkeypatch.setattr(
                "sqlspec.driver._common.CachedQuery",
                lambda *_args, **_kwargs: pytest.fail("sqlcommenter cache hit must not clone CachedQuery"),
            )

        traced_sql.clear()
        with SQLCommenterContext.scope({"route": "/second"}):
            warm = driver.execute(sql, (2,))
        assert warm.one() == {"n": 2}
        assert len(traced_sql) == 1
        assert "db_driver='sqlite'" in traced_sql[0]
        assert "route='%2Fsecond'" in traced_sql[0]
        assert "route='%2Ffirst'" not in traced_sql[0]
        assert cached.compiled_sql == sql

        events: list[StatementEvent] = []
        driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))
        traced_sql.clear()
        with SQLCommenterContext.scope({"route": "/third"}):
            observed_warm = driver.execute(sql, (3,))
        assert observed_warm.one() == {"n": 3}
        assert len(traced_sql) == 1
        assert "route='%2Fthird'" in traced_sql[0]
        assert len(events) == 1
        assert "route='%2Fthird'" in events[0].sql
        assert cached.compiled_sql == sql
    finally:
        conn.set_trace_callback(None)
        conn.close()


@pytest.mark.anyio
async def test_auto_begin_on_write_cache_hit_performs_single_query_cache_lookup(
    sqlite_sync_driver: SqliteDriver, aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync and async execute with _auto_begin_on_write=True look up _stmt_cache once per cache hit."""
    sqlite_sync_driver.execute("CREATE TABLE auto_begin_cache (id INTEGER)")
    insert_sql = "INSERT INTO auto_begin_cache (id) VALUES (?)"
    sqlite_sync_driver.execute(insert_sql, (1,))

    sync_begins: list[str] = []
    sqlite_sync_driver._auto_begin_on_write = True
    monkeypatch.setattr(sqlite_sync_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(sqlite_sync_driver, "begin", lambda: sync_begins.append("begin"))
    sqlite_sync_driver._stmt_cache.reset_stats()

    sync_result = sqlite_sync_driver.execute(insert_sql, (2,))
    assert sync_result.rows_affected == 1
    assert sync_begins == ["begin"]
    sync_stats = sqlite_sync_driver._stmt_cache.get_stats()
    assert sync_stats.hits == 1
    assert sync_stats.misses == 0

    await aiosqlite_async_driver.execute("CREATE TABLE auto_begin_cache_async (id INTEGER)")
    async_insert_sql = "INSERT INTO auto_begin_cache_async (id) VALUES (?)"
    await aiosqlite_async_driver.execute(async_insert_sql, (1,))

    async_begins: list[str] = []

    async def _async_begin() -> None:
        async_begins.append("begin")

    aiosqlite_async_driver._auto_begin_on_write = True
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(aiosqlite_async_driver, "begin", _async_begin)
    aiosqlite_async_driver._stmt_cache.reset_stats()

    async_result = await aiosqlite_async_driver.execute(async_insert_sql, (2,))
    assert async_result.rows_affected == 1
    assert async_begins == ["begin"]
    async_stats = aiosqlite_async_driver._stmt_cache.get_stats()
    assert async_stats.hits == 1
    assert async_stats.misses == 0


def test_cache_statement_and_prepare_from_sql_avoid_shared_expression_copies(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_cache_statement and _prepare_from_sql inspect shared expressions and filters without cloning."""
    from sqlglot import exp

    expr_stmt = SQL(
        parse_one("SELECT ? AS val", read="sqlite"), (1,), statement_config=sqlite_sync_driver.statement_config
    )
    expr_stmt._raw_expression_is_shared = True
    expr_stmt.compile()

    rebuilt = sqlite_sync_driver.prepare_statement(expr_stmt, (2,))
    assert rebuilt._raw_expression is expr_stmt._raw_expression
    assert rebuilt._raw_expression_is_shared is True

    monkeypatch.setattr(
        exp.Expr,
        "copy",
        lambda *_args, **_kwargs: pytest.fail("_cache_statement must not clone shared raw expressions"),
    )
    sqlite_sync_driver._cache_statement(expr_stmt)
    assert sqlite_sync_driver._stmt_cache.get(expr_stmt.raw_sql) is None

    filtered_sql = SQL(
        "SELECT 1", LimitOffsetFilter(limit=1, offset=0), statement_config=sqlite_sync_driver.statement_config
    )
    filtered_sql.compile()
    if not is_compiled():
        monkeypatch.setattr(
            SQL,
            "get_filters_view",
            lambda _self: pytest.fail("_cache_statement should check _filters directly without allocating FiltersView"),
        )
    sqlite_sync_driver._cache_statement(filtered_sql)
    assert sqlite_sync_driver._stmt_cache.get("SELECT 1") is None


def test_sqlite_raw_select_and_many_executors_live(
    sqlite_sync_driver: SqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SqliteDriver live raw-select and execute-many executors match cold results and exception mapping."""
    from sqlspec.adapters.sqlite.core import execute_many_cache_hit as sqlite_many_hit
    from sqlspec.adapters.sqlite.core import execute_raw_select_hit as sqlite_raw_hit
    from sqlspec.exceptions import OperationalError, UniqueViolationError

    assert sqlite_sync_driver._raw_select_executor is sqlite_raw_hit
    assert sqlite_sync_driver._execute_many_hit_executor is sqlite_many_hit

    sqlite_sync_driver.execute("CREATE TABLE live_exec_items (id INTEGER PRIMARY KEY, name TEXT)")
    insert_sql = "INSERT INTO live_exec_items (id, name) VALUES (?, ?)"
    select_all_sql = "SELECT id, name FROM live_exec_items WHERE id >= ? ORDER BY id"
    select_one_sql = "SELECT id, name FROM live_exec_items WHERE id = ?"
    select_val_sql = "SELECT name FROM live_exec_items WHERE id = ?"

    raw_calls: list[str] = []
    many_calls: list[str] = []

    def _record_raw(*args: Any) -> Any:
        raw_calls.append(args[1])
        return sqlite_raw_hit(*args)

    def _record_many(*args: Any) -> Any:
        many_calls.append(args[1])
        return sqlite_many_hit(*args)

    monkeypatch.setattr(sqlite_sync_driver, "_raw_select_executor", _record_raw)
    monkeypatch.setattr(sqlite_sync_driver, "_execute_many_hit_executor", _record_many)

    cold_many = sqlite_sync_driver.execute_many(insert_sql, [(1, "alpha"), (2, "beta")])
    warm_many = sqlite_sync_driver.execute_many(insert_sql, [(3, "gamma"), (4, "delta")])
    assert cold_many.rows_affected == 2
    assert warm_many.rows_affected == 2
    assert isinstance(warm_many, DMLResult)
    assert many_calls == [insert_sql]

    cold_select = sqlite_sync_driver.select(select_all_sql, (1,))
    warm_select = sqlite_sync_driver.select(select_all_sql, (3,))
    assert cold_select == [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
        {"id": 3, "name": "gamma"},
        {"id": 4, "name": "delta"},
    ]
    assert warm_select == [{"id": 3, "name": "gamma"}, {"id": 4, "name": "delta"}]

    cold_one = sqlite_sync_driver.select_one(select_one_sql, (1,))
    warm_one = sqlite_sync_driver.select_one(select_one_sql, (2,))
    warm_opt = sqlite_sync_driver.select_one_or_none(select_one_sql, (999,))
    assert cold_one == {"id": 1, "name": "alpha"}
    assert warm_one == {"id": 2, "name": "beta"}
    assert warm_opt is None

    cold_val = sqlite_sync_driver.select_value(select_val_sql, (1,))
    warm_val = sqlite_sync_driver.select_value(select_val_sql, (3,))
    warm_val_opt = sqlite_sync_driver.select_value_or_none(select_val_sql, (999,))
    assert cold_val == "alpha"
    assert warm_val == "gamma"
    assert warm_val_opt is None

    assert raw_calls == [select_all_sql, select_one_sql, select_one_sql, select_val_sql, select_val_sql]

    with pytest.raises(UniqueViolationError):
        sqlite_sync_driver.execute_many(insert_sql, [(1, "duplicate")])

    sqlite_sync_driver.execute("DROP TABLE live_exec_items")
    with pytest.raises(OperationalError):
        sqlite_sync_driver.select_one(select_one_sql, (1,))

    cached_select = sqlite_sync_driver._stmt_cache.get(select_one_sql)
    assert cached_select is not None
    assert (
        sqlite_many_hit(
            sqlite_sync_driver.connection,
            select_one_sql,
            [(1,)],
            cached_select,
            sqlite_sync_driver.statement_config,
            sqlite_sync_driver._rowid_target_cache,
        )
        is None
    )
    cached_many = sqlite_sync_driver._stmt_cache.get(f"\x00many:{insert_sql}")
    assert cached_many is not None
    assert (
        sqlite_raw_hit(
            sqlite_sync_driver.connection,
            insert_sql,
            (1, "x"),
            cached_many,
            sqlite_sync_driver.statement_config,
            sqlite_sync_driver._rowid_target_cache,
        )
        is None
    )
    assert (
        sqlite_many_hit(
            sqlite_sync_driver.connection,
            insert_sql,
            [],
            cached_many,
            sqlite_sync_driver.statement_config,
            sqlite_sync_driver._rowid_target_cache,
        )
        is None
    )


@pytest.mark.anyio
async def test_aiosqlite_raw_select_and_many_executors_live(
    aiosqlite_async_driver: AiosqliteDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AiosqliteDriver live raw-select and execute-many executors match cold results and exception mapping."""
    from sqlspec.adapters.aiosqlite.core import execute_many_cache_hit as aiosqlite_many_hit
    from sqlspec.adapters.aiosqlite.core import execute_raw_select_hit as aiosqlite_raw_hit
    from sqlspec.exceptions import OperationalError, UniqueViolationError

    assert aiosqlite_async_driver._raw_select_executor is aiosqlite_raw_hit
    assert aiosqlite_async_driver._execute_many_hit_executor is aiosqlite_many_hit

    await aiosqlite_async_driver.execute("CREATE TABLE live_async_items (id INTEGER PRIMARY KEY, name TEXT)")
    insert_sql = "INSERT INTO live_async_items (id, name) VALUES (?, ?)"
    select_all_sql = "SELECT id, name FROM live_async_items WHERE id >= ? ORDER BY id"
    select_one_sql = "SELECT id, name FROM live_async_items WHERE id = ?"
    select_val_sql = "SELECT name FROM live_async_items WHERE id = ?"

    raw_calls: list[str] = []
    many_calls: list[str] = []

    async def _record_raw(*args: Any) -> Any:
        raw_calls.append(args[1])
        return await aiosqlite_raw_hit(*args)

    async def _record_many(*args: Any) -> Any:
        many_calls.append(args[1])
        return await aiosqlite_many_hit(*args)

    monkeypatch.setattr(aiosqlite_async_driver, "_raw_select_executor", _record_raw)
    monkeypatch.setattr(aiosqlite_async_driver, "_execute_many_hit_executor", _record_many)

    cold_many = await aiosqlite_async_driver.execute_many(insert_sql, [(1, "alpha"), (2, "beta")])
    warm_many = await aiosqlite_async_driver.execute_many(insert_sql, [(3, "gamma"), (4, "delta")])
    assert cold_many.rows_affected == 2
    assert warm_many.rows_affected == 2
    assert isinstance(warm_many, DMLResult)
    assert many_calls == [insert_sql]

    cold_select = await aiosqlite_async_driver.select(select_all_sql, (1,))
    warm_select = await aiosqlite_async_driver.select(select_all_sql, (3,))
    assert len(cold_select) == 4
    assert warm_select == [{"id": 3, "name": "gamma"}, {"id": 4, "name": "delta"}]

    cold_one = await aiosqlite_async_driver.select_one(select_one_sql, (1,))
    warm_one = await aiosqlite_async_driver.select_one(select_one_sql, (2,))
    warm_opt = await aiosqlite_async_driver.select_one_or_none(select_one_sql, (999,))
    assert cold_one == {"id": 1, "name": "alpha"}
    assert warm_one == {"id": 2, "name": "beta"}
    assert warm_opt is None

    cold_val = await aiosqlite_async_driver.select_value(select_val_sql, (1,))
    warm_val = await aiosqlite_async_driver.select_value(select_val_sql, (4,))
    warm_val_opt = await aiosqlite_async_driver.select_value_or_none(select_val_sql, (999,))
    assert cold_val == "alpha"
    assert warm_val == "delta"
    assert warm_val_opt is None

    assert raw_calls == [select_all_sql, select_one_sql, select_one_sql, select_val_sql, select_val_sql]

    with pytest.raises(UniqueViolationError):
        await aiosqlite_async_driver.execute_many(insert_sql, [(1, "duplicate")])

    await aiosqlite_async_driver.execute("DROP TABLE live_async_items")
    with pytest.raises(OperationalError):
        await aiosqlite_async_driver.select_one(select_one_sql, (1,))

    cached_select = aiosqlite_async_driver._stmt_cache.get(select_one_sql)
    assert cached_select is not None
    assert (
        await aiosqlite_many_hit(
            aiosqlite_async_driver.connection,
            select_one_sql,
            [(1,)],
            cached_select,
            aiosqlite_async_driver.statement_config,
            aiosqlite_async_driver._rowid_target_cache,
        )
        is None
    )
    cached_many = aiosqlite_async_driver._stmt_cache.get(f"\x00many:{insert_sql}")
    assert cached_many is not None
    assert (
        await aiosqlite_raw_hit(
            aiosqlite_async_driver.connection,
            insert_sql,
            (1, "x"),
            cached_many,
            aiosqlite_async_driver.statement_config,
            aiosqlite_async_driver._rowid_target_cache,
        )
        is None
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "driver_cls_name", "raw_fn_name", "many_fn_name", "is_async"),
    [
        ("sqlite", "SqliteDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
        ("aiosqlite", "AiosqliteDriver", "execute_raw_select_hit", "execute_many_cache_hit", True),
        ("asyncpg", "AsyncpgDriver", "execute_raw_select_hit", "execute_many_cache_hit", True),
        ("psycopg", "PsycopgSyncDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
        ("psycopg", "PsycopgAsyncDriver", "execute_raw_select_hit_async", "execute_many_cache_hit_async", True),
        ("psqlpy", "PsqlpyDriver", "execute_raw_select_hit", "execute_many_cache_hit", True),
        ("oracledb", "OracleSyncDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
        ("oracledb", "OracleAsyncDriver", "execute_raw_select_hit_async", "execute_many_cache_hit_async", True),
        ("pymysql", "PyMysqlDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
        ("asyncmy", "AsyncmyDriver", "execute_raw_select_hit", "execute_many_cache_hit", True),
        ("aiomysql", "AiomysqlDriver", "execute_raw_select_hit", "execute_many_cache_hit", True),
        ("mysqlconnector", "MysqlConnectorSyncDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
        (
            "mysqlconnector",
            "MysqlConnectorAsyncDriver",
            "execute_raw_select_hit_async",
            "execute_many_cache_hit_async",
            True,
        ),
        ("adbc", "AdbcDriver", "execute_raw_select_hit", "execute_many_cache_hit", False),
    ],
)
async def test_high_traffic_adapter_raw_select_and_many_executor_registration_and_fallback(
    adapter: str, driver_cls_name: str, raw_fn_name: str, many_fn_name: str, is_async: bool
) -> None:
    """All 11 high-traffic adapters register local raw-select and execute-many executors that decline cleanly."""
    import importlib

    core_mod = importlib.import_module(f"sqlspec.adapters.{adapter}.core")
    driver_mod = importlib.import_module(f"sqlspec.adapters.{adapter}.driver")
    raw_fn = getattr(core_mod, raw_fn_name)
    many_fn = getattr(core_mod, many_fn_name)
    driver_cls = getattr(driver_mod, driver_cls_name)

    assert raw_fn.__module__ == f"sqlspec.adapters.{adapter}.core"
    assert many_fn.__module__ == f"sqlspec.adapters.{adapter}.core"
    assert raw_fn_name in core_mod.__all__
    assert many_fn_name in core_mod.__all__

    driver = driver_cls(object())
    assert driver._can_raw_select is True
    assert driver._raw_select_executor is raw_fn
    assert driver._execute_many_hit_executor is many_fn

    class _HookedSubclass(driver_cls):
        def resolve_rowcount(self, cursor: Any) -> int:
            return super().resolve_rowcount(cursor)

    hooked = _HookedSubclass(object())
    assert hooked._cache_hit_executor is None
    assert hooked._raw_select_executor is None
    assert hooked._execute_many_hit_executor is None

    dml_cached = _make_cached(
        compiled_sql="INSERT INTO t VALUES (1)",
        param_count=0,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )
    select_cached = _make_cached(
        compiled_sql="SELECT 1",
        param_count=0,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )

    raw_declined = raw_fn(
        object(), "INSERT INTO t VALUES (1)", (), dml_cached, driver.statement_config, driver._cache_hit_state
    )
    many_declined_rows = many_fn(
        object(), "SELECT 1", [(1,)], select_cached, driver.statement_config, driver._cache_hit_state
    )
    many_declined_empty = many_fn(
        object(), "INSERT INTO t VALUES (1)", [], dml_cached, driver.statement_config, driver._cache_hit_state
    )
    if is_async:
        assert await raw_declined is None
        assert await many_declined_rows is None
        assert await many_declined_empty is None
    else:
        assert raw_declined is None
        assert many_declined_rows is None
        assert many_declined_empty is None


@pytest.mark.anyio
async def test_high_traffic_adapter_executors_wire_sql_passthrough_and_adapter_declines() -> None:
    """Adapter raw-select and execute-many executors pass compiled wire SQL and decline adapter-specific edge cases."""
    from sqlspec.adapters.adbc.core import execute_many_cache_hit as adbc_many
    from sqlspec.adapters.adbc.core import execute_raw_select_hit as adbc_raw
    from sqlspec.adapters.adbc.driver import AdbcDriver
    from sqlspec.adapters.aiomysql.core import execute_many_cache_hit as aiomysql_many
    from sqlspec.adapters.aiomysql.core import execute_raw_select_hit as aiomysql_raw
    from sqlspec.adapters.aiomysql.driver import AiomysqlDriver
    from sqlspec.adapters.asyncmy.core import execute_many_cache_hit as asyncmy_many
    from sqlspec.adapters.asyncmy.core import execute_raw_select_hit as asyncmy_raw
    from sqlspec.adapters.asyncmy.driver import AsyncmyDriver
    from sqlspec.adapters.asyncpg.core import execute_many_cache_hit as asyncpg_many
    from sqlspec.adapters.asyncpg.core import execute_raw_select_hit as asyncpg_raw
    from sqlspec.adapters.asyncpg.driver import AsyncpgDriver
    from sqlspec.adapters.mysqlconnector.core import execute_many_cache_hit as mysqlc_many
    from sqlspec.adapters.mysqlconnector.core import execute_many_cache_hit_async as mysqlc_many_async
    from sqlspec.adapters.mysqlconnector.core import execute_raw_select_hit as mysqlc_raw
    from sqlspec.adapters.mysqlconnector.core import execute_raw_select_hit_async as mysqlc_raw_async
    from sqlspec.adapters.mysqlconnector.driver import MysqlConnectorAsyncDriver, MysqlConnectorSyncDriver
    from sqlspec.adapters.oracledb.core import execute_many_cache_hit as oracle_many
    from sqlspec.adapters.oracledb.core import execute_many_cache_hit_async as oracle_many_async
    from sqlspec.adapters.oracledb.core import execute_raw_select_hit as oracle_raw
    from sqlspec.adapters.oracledb.core import execute_raw_select_hit_async as oracle_raw_async
    from sqlspec.adapters.oracledb.driver import OracleAsyncDriver, OracleSyncDriver
    from sqlspec.adapters.psqlpy.core import execute_many_cache_hit as psqlpy_many
    from sqlspec.adapters.psqlpy.core import execute_raw_select_hit as psqlpy_raw
    from sqlspec.adapters.psqlpy.driver import PsqlpyDriver
    from sqlspec.adapters.psycopg.core import execute_many_cache_hit as psycopg_many
    from sqlspec.adapters.psycopg.core import execute_many_cache_hit_async as psycopg_many_async
    from sqlspec.adapters.psycopg.core import execute_raw_select_hit as psycopg_raw
    from sqlspec.adapters.psycopg.core import execute_raw_select_hit_async as psycopg_raw_async
    from sqlspec.adapters.psycopg.driver import PsycopgAsyncDriver, PsycopgSyncDriver
    from sqlspec.adapters.pymysql.core import execute_many_cache_hit as pymysql_many
    from sqlspec.adapters.pymysql.core import execute_raw_select_hit as pymysql_raw
    from sqlspec.adapters.pymysql.driver import PyMysqlDriver

    percent_select = _make_cached(
        compiled_sql="SELECT '%s', %s",
        param_count=1,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )
    percent_insert = _make_cached(
        compiled_sql="INSERT INTO items (label, value) VALUES ('100%', %s)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )

    pg_sync = PsycopgSyncDriver(object())
    pg_async = PsycopgAsyncDriver(object())
    assert psycopg_raw(object(), "SELECT", (1,), percent_select, pg_sync.statement_config, None) is None
    assert await psycopg_raw_async(object(), "SELECT", (1,), percent_select, pg_async.statement_config, None) is None
    assert psycopg_many(object(), "INSERT", [(1,)], percent_insert, pg_sync.statement_config, None) is None
    assert await psycopg_many_async(object(), "INSERT", [(1,)], percent_insert, pg_async.statement_config, None) is None

    pymysql_drv = PyMysqlDriver(object())
    asyncmy_drv = AsyncmyDriver(object())
    aiomysql_drv = AiomysqlDriver(object())
    assert (
        pymysql_raw(
            object(), "SELECT", (1,), percent_select, pymysql_drv.statement_config, pymysql_drv._cache_hit_state
        )
        is None
    )
    assert (
        pymysql_many(
            object(), "INSERT", [(1,)], percent_insert, pymysql_drv.statement_config, pymysql_drv._cache_hit_state
        )
        is None
    )
    assert (
        await asyncmy_raw(
            object(), "SELECT", (1,), percent_select, asyncmy_drv.statement_config, asyncmy_drv._cache_hit_state
        )
        is None
    )
    assert (
        await asyncmy_many(
            object(), "INSERT", [(1,)], percent_insert, asyncmy_drv.statement_config, asyncmy_drv._cache_hit_state
        )
        is None
    )
    assert (
        await aiomysql_raw(
            object(), "SELECT", (1,), percent_select, aiomysql_drv.statement_config, aiomysql_drv._cache_hit_state
        )
        is None
    )
    assert (
        await aiomysql_many(
            object(), "INSERT", [(1,)], percent_insert, aiomysql_drv.statement_config, aiomysql_drv._cache_hit_state
        )
        is None
    )

    psqlpy_drv = PsqlpyDriver(object(), driver_features={"enable_cast_detection": False})
    clean_select = _make_cached(
        compiled_sql="SELECT $1 AS val",
        param_count=1,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )
    clean_insert = _make_cached(
        compiled_sql="INSERT INTO items (id) VALUES ($1)",
        param_count=1,
        operation_type="INSERT",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )
    assert (
        await psqlpy_raw(
            object(), "SELECT $1", (1,), clean_select, psqlpy_drv.statement_config, psqlpy_drv._cache_hit_state
        )
        is None
    )
    assert (
        await psqlpy_many(
            object(), "INSERT", [(1,)], clean_insert, psqlpy_drv.statement_config, psqlpy_drv._cache_hit_state
        )
        is None
    )

    oracle_sync = OracleSyncDriver(object())
    oracle_async = OracleAsyncDriver(object())
    suspend_cfg = oracle_sync.statement_config.replace(execution_args={"oracle_suspend_on_success": True})
    batch_err_cfg = oracle_sync.statement_config.replace(execution_args={"oracle_batch_errors": True})
    assert oracle_raw(object(), "SELECT :1", (1,), clean_select, suspend_cfg, oracle_sync._cache_hit_state) is None
    assert (
        await oracle_raw_async(object(), "SELECT :1", (1,), clean_select, suspend_cfg, oracle_async._cache_hit_state)
        is None
    )
    assert oracle_many(object(), "INSERT", [(1,)], clean_insert, batch_err_cfg, oracle_sync._cache_hit_state) is None
    assert (
        await oracle_many_async(object(), "INSERT", [(1,)], clean_insert, batch_err_cfg, oracle_async._cache_hit_state)
        is None
    )

    adbc_drv = AdbcDriver(object(), dialect="duckdb", driver_features={"enable_statement_profiling": True})
    assert (
        adbc_raw(object(), "SELECT 1", (), clean_select, adbc_drv.statement_config, adbc_drv._cache_hit_state) is None
    )
    adbc_pg = AdbcDriver(object(), dialect="postgres")
    assert (
        adbc_many(object(), "INSERT", [(1,)], clean_insert, adbc_pg.statement_config, adbc_pg._cache_hit_state) is None
    )

    asyncpg_drv = AsyncpgDriver(object())
    copy_cached = _make_cached(
        compiled_sql="COPY items FROM STDIN",
        param_count=0,
        operation_type="COPY_FROM",
        operation_profile=OperationProfile(returns_rows=False, modifies_rows=True),
    )
    assert (
        await asyncpg_many(object(), "COPY items FROM STDIN", [(1,)], copy_cached, asyncpg_drv.statement_config, None)
        is None
    )

    mysqlc_sync = MysqlConnectorSyncDriver(object())
    mysqlc_async = MysqlConnectorAsyncDriver(object())
    assert (
        mysqlc_raw(object(), "INSERT", (), copy_cached, mysqlc_sync.statement_config, mysqlc_sync._cache_hit_state)
        is None
    )
    assert (
        await mysqlc_raw_async(
            object(), "INSERT", (), copy_cached, mysqlc_async.statement_config, mysqlc_async._cache_hit_state
        )
        is None
    )
    assert (
        mysqlc_many(object(), "SELECT", [], clean_insert, mysqlc_sync.statement_config, mysqlc_sync._cache_hit_state)
        is None
    )
    assert (
        await mysqlc_many_async(
            object(), "SELECT", [], clean_insert, mysqlc_async.statement_config, mysqlc_async._cache_hit_state
        )
        is None
    )

    wire_calls: list[tuple[str, Any]] = []

    class _WireAsyncpgConn:
        async def fetch(self, query: str, *args: Any, timeout: float | None = None) -> list[dict[str, Any]]:
            wire_calls.append((query, args))
            return [{"val": args[0]}]

        async def executemany(self, query: str, args: list[Any], timeout: float | None = None) -> None:
            wire_calls.append((query, args))

    apg_conn = _WireAsyncpgConn()
    raw_res = await asyncpg_raw(apg_conn, "SELECT :x AS val", (7,), clean_select, asyncpg_drv.statement_config, None)
    assert raw_res == ([{"val": 7}], ["val"], "record")
    many_res = await asyncpg_many(
        apg_conn, "INSERT INTO items VALUES (:x)", [(1,), (2,)], clean_insert, asyncpg_drv.statement_config, None
    )
    assert isinstance(many_res, DMLResult)
    assert many_res.rows_affected == 2
    assert wire_calls == [("SELECT $1 AS val", (7,)), ("INSERT INTO items (id) VALUES ($1)", [(1,), (2,)])]


def test_build_statement_result_marks_trusted_row_format(sqlite_sync_driver: SqliteDriver) -> None:
    """CommonDriverAttributesMixin.build_statement_result passes trusted_row_format=True on all result branches."""
    stmt = SQL("SELECT 1 AS n", statement_config=sqlite_sync_driver.statement_config)
    stmt.compile()

    select_res = sqlite_sync_driver.build_statement_result(
        stmt,
        sqlite_sync_driver.create_execution_result(
            None, selected_data=[(1,)], column_names=["n"], data_row_count=1, is_select_result=True, row_format="tuple"
        ),
    )
    dml_res = sqlite_sync_driver.build_statement_result(
        stmt, sqlite_sync_driver.create_execution_result(None, rowcount_override=1)
    )
    script_res = sqlite_sync_driver.build_statement_result(
        stmt,
        sqlite_sync_driver.create_execution_result(
            None, statement_count=1, successful_statements=1, is_script_result=True
        ),
    )
    manual_res = SQLResult(statement=stmt, data=[(1,)], column_names=["n"], row_format="tuple")

    assert select_res._trusted_row_format is True
    assert dml_res._trusted_row_format is True
    assert script_res._trusted_row_format is True
    assert manual_res._trusted_row_format is False


@pytest.mark.parametrize(
    ("adapter", "driver_cls_name", "driver_tag"),
    [("pymssql", "PymssqlDriver", "pymssql"), ("sybase", "SybaseDriver", "sybase")],
)
def test_pymssql_and_sybase_zero_param_sqlcommenter_warm_cache_hit(
    adapter: str, driver_cls_name: str, driver_tag: str
) -> None:
    """Pymssql and Sybase preserve SQLCommenter wire comments on warm 0-parameter cache hits."""
    import importlib

    core_mod = importlib.import_module(f"sqlspec.adapters.{adapter}.core")
    driver_mod = importlib.import_module(f"sqlspec.adapters.{adapter}.driver")
    driver_cls = getattr(driver_mod, driver_cls_name)

    executed: list[tuple[Any, ...]] = []

    class _RecordingCursor:
        description: list[tuple[Any, ...]] = [("n",)]
        rowcount: int = 1

        def execute(self, *args: Any) -> None:
            executed.append(args)

        def fetchall(self) -> list[tuple[int]]:
            return [(1,)]

        def close(self) -> None:
            return None

    class _RecordingConnection:
        def cursor(self, *_args: Any, **_kwargs: Any) -> _RecordingCursor:
            return _RecordingCursor()

    config = core_mod.default_statement_config.replace(
        enable_sqlcommenter=True, sqlcommenter_enable_context=True, sqlcommenter_attributes={"db_driver": driver_tag}
    )
    driver = driver_cls(cast("Any", _RecordingConnection()), statement_config=config)
    sql = "SELECT 1 AS n"

    with SQLCommenterContext.scope({"app": "cold"}):
        cold = driver.execute(sql)
    assert cold.one() == {"n": 1}
    assert len(executed) == 1
    assert len(executed[0]) == 1
    assert f"db_driver='{driver_tag}'" in executed[0][0]
    assert "app='cold'" in executed[0][0]

    cached = driver._stmt_cache.get(sql)
    assert cached is not None
    assert cached.compiled_sql == sql

    executed.clear()
    with SQLCommenterContext.scope({"app": "warm"}):
        warm = driver.execute(sql)
    assert warm.one() == {"n": 1}
    assert len(executed) == 1
    assert len(executed[0]) == 1
    assert f"db_driver='{driver_tag}'" in executed[0][0]
    assert "app='warm'" in executed[0][0]
    assert "app='cold'" not in executed[0][0]

    executed.clear()
    with SQLCommenterContext.scope({"route": "/items"}):
        warm_encoded = driver.execute(sql)
    assert warm_encoded.one() == {"n": 1}
    assert len(executed) == 1
    assert len(executed[0]) == 1
    assert "route='%2Fitems'" in executed[0][0]


@pytest.mark.anyio
async def test_pyformat_adapter_cache_hit_literal_percent_preserves_sqlcommenter() -> None:
    """Pyformat adapter _execute_cache_hit fallbacks preserve wire SQLCommenter comments."""
    from types import SimpleNamespace

    from sqlspec.adapters.aiomysql.core import default_statement_config as aiomysql_config
    from sqlspec.adapters.aiomysql.driver import AiomysqlDriver
    from sqlspec.adapters.asyncmy.core import default_statement_config as asyncmy_config
    from sqlspec.adapters.asyncmy.driver import AsyncmyDriver
    from sqlspec.adapters.pg8000.core import default_statement_config as pg8000_config
    from sqlspec.adapters.pg8000.driver import Pg8000Driver
    from sqlspec.adapters.psycopg.core import default_statement_config as psycopg_config
    from sqlspec.adapters.psycopg.driver import PsycopgAsyncDriver, PsycopgSyncDriver
    from sqlspec.adapters.pymysql.core import default_statement_config as pymysql_config
    from sqlspec.adapters.pymysql.driver import PyMysqlDriver

    def _make_sync_conn(log: list[str], *, desc_kind: str) -> Any:
        class _SyncCursor:
            description: Any = (
                [SimpleNamespace(name="v", type_code=25)]
                if desc_kind == "psycopg"
                else [("v", 0, None, None, None, None, None)]
            )
            rowcount: int = 1

            def execute(self, sql_text: str, *_args: Any) -> None:
                log.append(sql_text)

            def fetchall(self) -> list[tuple[str]]:
                return [("100%",)]

            def close(self) -> None:
                return None

        class _SyncConn:
            def cursor(self, *_args: Any, **_kwargs: Any) -> _SyncCursor:
                return _SyncCursor()

        return _SyncConn()

    def _make_async_conn(log: list[str], *, async_cursor_factory: bool, desc_kind: str) -> Any:
        class _AsyncCursor:
            description: Any = (
                [SimpleNamespace(name="v", type_code=25)]
                if desc_kind == "psycopg"
                else [("v", 0, None, None, None, None, None)]
            )
            rowcount: int = 1

            async def execute(self, sql_text: str, *_args: Any) -> None:
                log.append(sql_text)

            async def fetchall(self) -> list[tuple[str]]:
                return [("100%",)]

            async def close(self) -> None:
                return None

        class _AsyncConn:
            if async_cursor_factory:

                async def cursor(self, *_args: Any, **_kwargs: Any) -> _AsyncCursor:
                    return _AsyncCursor()

            else:

                def cursor(self, *_args: Any, **_kwargs: Any) -> _AsyncCursor:
                    return _AsyncCursor()

        return _AsyncConn()

    percent_sql = "SELECT '100%' AS v"
    cached = _make_cached(
        compiled_sql=percent_sql,
        param_count=0,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
    )

    sync_cases: list[tuple[type[Any], StatementConfig, str, str]] = [
        (PsycopgSyncDriver, psycopg_config, "psycopg", "psycopg"),
        (Pg8000Driver, pg8000_config, "pg8000", "tuple"),
        (PyMysqlDriver, pymysql_config, "pymysql", "tuple"),
    ]
    for driver_cls, base_config, tag, desc_kind in sync_cases:
        seen_sql: list[str] = []
        cfg = base_config.replace(enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": tag})
        drv = driver_cls(cast("Any", _make_sync_conn(seen_sql, desc_kind=desc_kind)), statement_config=cfg)
        result = drv._execute_cache_hit(percent_sql, (), cached)
        assert result.one() == {"v": "100%"}
        assert len(seen_sql) == 1
        assert f"db_driver='{tag}'" in seen_sql[0]

    async_cases: list[tuple[type[Any], StatementConfig, str, bool, str]] = [
        (PsycopgAsyncDriver, psycopg_config, "psycopg_async", False, "psycopg"),
        (AsyncmyDriver, asyncmy_config, "asyncmy", False, "tuple"),
        (AiomysqlDriver, aiomysql_config, "aiomysql", True, "tuple"),
    ]
    for driver_cls, base_config, tag, async_factory, desc_kind in async_cases:
        seen_sql = []
        cfg = base_config.replace(enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": tag})
        drv = driver_cls(
            cast("Any", _make_async_conn(seen_sql, async_cursor_factory=async_factory, desc_kind=desc_kind)),
            statement_config=cfg,
        )
        result = await drv._execute_cache_hit(percent_sql, (), cached)
        assert result.one() == {"v": "100%"}
        assert len(seen_sql) == 1
        assert f"db_driver='{tag}'" in seen_sql[0]


@pytest.mark.anyio
async def test_oracle_raw_select_flags_dispatch_suspend_bypass_and_subclass_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oracle sync and async drivers enable raw-select, bypass on suspend_on_success, and respect execute overrides."""
    from sqlspec.adapters.oracledb.core import execute_raw_select_hit, execute_raw_select_hit_async
    from sqlspec.adapters.oracledb.driver import OracleAsyncDriver, OracleSyncDriver

    sync_exec_calls: list[tuple[str, Any, dict[str, Any]]] = []

    class _SyncOracleCursor:
        description: list[tuple[str, str]] | None = [("id", "NUMBER")]
        rowcount: int = 1
        arraysize: int = 100
        prefetchrows: int = 2

        def execute(self, sql_text: str, params: Any = None, **kwargs: Any) -> None:
            sync_exec_calls.append((sql_text, params, kwargs))

        def fetchall(self) -> list[tuple[int]]:
            return [(7,)]

        def close(self) -> None:
            return None

    class _SyncOracleConn:
        transaction_in_progress: bool = False

        def cursor(self) -> _SyncOracleCursor:
            return _SyncOracleCursor()

    sync_driver = OracleSyncDriver(cast("Any", _SyncOracleConn()))
    assert sync_driver._uses_default_execute is True
    assert sync_driver._uses_default_prepare_params is True
    assert sync_driver._uses_default_cache_hit is False
    assert sync_driver._can_raw_select is True

    raw_sync_calls: list[str] = []

    def _recording_sync_raw(*args: Any) -> Any:
        raw_sync_calls.append(args[1])
        return execute_raw_select_hit(*args)

    monkeypatch.setattr(sync_driver, "_raw_select_executor", _recording_sync_raw)

    assert sync_driver.select("SELECT id FROM items") == [{"id": 7}]
    assert raw_sync_calls == []

    sync_exec_calls.clear()
    assert sync_driver.select("SELECT id FROM items") == [{"id": 7}]
    assert raw_sync_calls == ["SELECT id FROM items"]
    assert len(sync_exec_calls) == 1

    raw_sync_calls.clear()
    sync_exec_calls.clear()
    assert sync_driver.select("SELECT id FROM items", suspend_on_success=True) == [{"id": 7}]
    assert raw_sync_calls == []
    assert len(sync_exec_calls) == 1
    assert sync_exec_calls[0][2].get("suspend_on_success") is True

    assert sync_driver.set_cached_statement_executor(None) is True
    assert sync_driver._can_raw_select is False

    class _CustomExecuteOracleSyncDriver(OracleSyncDriver):
        def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            return super().execute(statement, *parameters, **kwargs)

    custom_sync = _CustomExecuteOracleSyncDriver(cast("Any", _SyncOracleConn()))
    assert custom_sync._uses_default_execute is False
    assert custom_sync._can_raw_select is False

    async_exec_calls: list[tuple[str, Any, dict[str, Any]]] = []

    class _AsyncOracleCursor:
        description: list[tuple[str, str]] | None = [("id", "NUMBER")]
        rowcount: int = 1
        arraysize: int = 100
        prefetchrows: int = 2

        async def execute(self, sql_text: str, params: Any = None, **kwargs: Any) -> None:
            async_exec_calls.append((sql_text, params, kwargs))

        async def fetchall(self) -> list[tuple[int]]:
            return [(9,)]

        def close(self) -> None:
            return None

    class _AsyncOracleConn:
        transaction_in_progress: bool = False

        def cursor(self) -> _AsyncOracleCursor:
            return _AsyncOracleCursor()

    async_driver = OracleAsyncDriver(cast("Any", _AsyncOracleConn()))
    assert async_driver._uses_default_execute is True
    assert async_driver._uses_default_prepare_params is True
    assert async_driver._uses_default_cache_hit is False
    assert async_driver._can_raw_select is True

    raw_async_calls: list[str] = []

    async def _recording_async_raw(*args: Any) -> Any:
        raw_async_calls.append(args[1])
        return await execute_raw_select_hit_async(*args)

    monkeypatch.setattr(async_driver, "_raw_select_executor", _recording_async_raw)

    assert await async_driver.select("SELECT id FROM items") == [{"id": 9}]
    assert raw_async_calls == []

    async_exec_calls.clear()
    assert await async_driver.select("SELECT id FROM items") == [{"id": 9}]
    assert raw_async_calls == ["SELECT id FROM items"]
    assert len(async_exec_calls) == 1

    raw_async_calls.clear()
    async_exec_calls.clear()
    assert await async_driver.select("SELECT id FROM items", suspend_on_success=True) == [{"id": 9}]
    assert raw_async_calls == []
    assert len(async_exec_calls) == 1
    assert async_exec_calls[0][2].get("suspend_on_success") is True

    assert async_driver.set_cached_statement_executor(None) is True
    assert async_driver._can_raw_select is False

    class _CustomExecuteOracleAsyncDriver(OracleAsyncDriver):
        async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> SQLResult:
            return await super().execute(statement, *parameters, **kwargs)

    custom_async = _CustomExecuteOracleAsyncDriver(cast("Any", _AsyncOracleConn()))
    assert custom_async._uses_default_execute is False
    assert custom_async._can_raw_select is False


@pytest.mark.anyio
async def test_oracle_raw_select_none_description_executes_once() -> None:
    """Oracle raw-select executors return an empty tuple result when cursor.description is None without re-executing."""
    from sqlspec.adapters.oracledb.driver import OracleAsyncDriver, OracleSyncDriver

    sync_cursor_state: dict[str, Any] = {"description": [("id", "NUMBER")], "executions": 0}

    class _SyncCursor:
        rowcount: int = 0
        arraysize: int = 100
        prefetchrows: int = 2

        @property
        def description(self) -> Any:
            return sync_cursor_state["description"]

        def execute(self, _sql_text: str, _params: Any = None, **_kwargs: Any) -> None:
            sync_cursor_state["executions"] += 1

        def fetchall(self) -> list[tuple[int]]:
            return [(1,)]

        def close(self) -> None:
            return None

    class _SyncConn:
        transaction_in_progress: bool = False

        def cursor(self) -> _SyncCursor:
            return _SyncCursor()

    sync_driver = OracleSyncDriver(cast("Any", _SyncConn()))
    assert sync_driver.select("SELECT id FROM items") == [{"id": 1}]

    sync_cursor_state["description"] = None
    sync_cursor_state["executions"] = 0
    assert sync_driver.select("SELECT id FROM items") == []
    assert sync_cursor_state["executions"] == 1

    sync_cursor_state["executions"] = 0
    assert sync_driver.select_one_or_none("SELECT id FROM items") is None
    assert sync_cursor_state["executions"] == 1

    async_cursor_state: dict[str, Any] = {"description": [("id", "NUMBER")], "executions": 0}

    class _AsyncCursor:
        rowcount: int = 0
        arraysize: int = 100
        prefetchrows: int = 2

        @property
        def description(self) -> Any:
            return async_cursor_state["description"]

        async def execute(self, _sql_text: str, _params: Any = None, **_kwargs: Any) -> None:
            async_cursor_state["executions"] += 1

        async def fetchall(self) -> list[tuple[int]]:
            return [(1,)]

        def close(self) -> None:
            return None

    class _AsyncConn:
        transaction_in_progress: bool = False

        def cursor(self) -> _AsyncCursor:
            return _AsyncCursor()

    async_driver = OracleAsyncDriver(cast("Any", _AsyncConn()))
    assert await async_driver.select("SELECT id FROM items") == [{"id": 1}]

    async_cursor_state["description"] = None
    async_cursor_state["executions"] = 0
    assert await async_driver.select("SELECT id FROM items") == []
    assert async_cursor_state["executions"] == 1

    async_cursor_state["executions"] = 0
    assert await async_driver.select_one_or_none("SELECT id FROM items") is None
    assert async_cursor_state["executions"] == 1


@pytest.mark.anyio
async def test_adbc_and_psqlpy_warm_execute_many_dispatches_executor_and_respects_subclass_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AdbcDriver and PsqlpyDriver dispatch warm execute_many to their compiled executors and honor subclass overrides."""
    from sqlspec.adapters.adbc.core import execute_many_cache_hit as adbc_many_executor
    from sqlspec.adapters.adbc.driver import AdbcDriver
    from sqlspec.adapters.psqlpy.core import execute_many_cache_hit as psqlpy_many_executor
    from sqlspec.adapters.psqlpy.driver import PsqlpyDriver

    assert cache_hit_hooks_unchanged(AdbcDriver, AdbcDriver) is True
    assert cache_hit_hooks_unchanged(PsqlpyDriver, PsqlpyDriver) is True

    adbc_many_calls: list[tuple[str, Any]] = []

    class _AdbcCursor:
        description: Any = None
        rowcount: int = 2

        def executemany(self, sql_text: str, params: Any) -> None:
            adbc_many_calls.append((sql_text, params))

        def close(self) -> None:
            return None

    class _AdbcConn:
        def cursor(self, **_kwargs: Any) -> _AdbcCursor:
            return _AdbcCursor()

    adbc_driver = AdbcDriver(cast("Any", _AdbcConn()), dialect="sqlite")
    adbc_executor_hits: list[str] = []

    def _recording_adbc_many(*args: Any) -> Any:
        adbc_executor_hits.append(args[1])
        return adbc_many_executor(*args)

    monkeypatch.setattr(adbc_driver, "_execute_many_hit_executor", _recording_adbc_many)
    adbc_sql = "INSERT INTO items (id) VALUES (?)"

    cold_adbc = adbc_driver.execute_many(adbc_sql, [(1,), (2,)])
    assert cold_adbc.rows_affected == 2
    assert adbc_executor_hits == []

    adbc_many_calls.clear()
    warm_adbc = adbc_driver.execute_many(adbc_sql, [(3,), (4,)])
    assert isinstance(warm_adbc, DMLResult)
    assert warm_adbc.rows_affected == 2
    assert adbc_executor_hits == [adbc_sql]
    assert adbc_many_calls == [(adbc_sql, [(3,), (4,)])]

    adbc_pg = AdbcDriver(cast("Any", _AdbcConn()), dialect="postgres")
    monkeypatch.setattr(
        AdbcDriver,
        "_execute_cached_many",
        lambda *_args, **_kwargs: pytest.fail(
            "declined custom-prepare execute_many must not call _execute_cached_many"
        ),
    )
    adbc_pg_sql = "INSERT INTO items (id) VALUES ($1)"
    assert adbc_pg.execute_many(adbc_pg_sql, [(1,), (2,)]).rows_affected == 2
    assert adbc_pg.execute_many(adbc_pg_sql, [(3,), (4,)]).rows_affected == 2

    adbc_sub_prepare_calls: list[bool] = []

    class _SubAdbcDriver(AdbcDriver):
        def prepare_driver_parameters(
            self,
            parameters: Any,
            statement_config: StatementConfig,
            is_many: bool = False,
            prepared_statement: Any | None = None,
        ) -> Any:
            adbc_sub_prepare_calls.append(is_many)
            return super().prepare_driver_parameters(
                parameters, statement_config, is_many=is_many, prepared_statement=prepared_statement
            )

    assert cache_hit_hooks_unchanged(_SubAdbcDriver, AdbcDriver) is False
    sub_adbc = _SubAdbcDriver(cast("Any", _AdbcConn()), dialect="sqlite")
    assert sub_adbc._cache_hit_executor is None
    assert sub_adbc._raw_select_executor is None
    assert sub_adbc._execute_many_hit_executor is None
    assert sub_adbc.execute_many(adbc_sql, [(1,), (2,)]).rows_affected == 2
    adbc_sub_prepare_calls.clear()
    assert sub_adbc.execute_many(adbc_sql, [(3,), (4,)]).rows_affected == 2
    assert adbc_sub_prepare_calls == [True]

    psqlpy_many_calls: list[tuple[str, Any]] = []

    class _PsqlpyConn:
        async def execute_many(self, sql_text: str, params: Any, **_kwargs: Any) -> None:
            psqlpy_many_calls.append((sql_text, params))

    psqlpy_driver = PsqlpyDriver(cast("Any", _PsqlpyConn()))
    psqlpy_executor_hits: list[str] = []

    async def _recording_psqlpy_many(*args: Any) -> Any:
        psqlpy_executor_hits.append(args[1])
        return await psqlpy_many_executor(*args)

    monkeypatch.setattr(psqlpy_driver, "_execute_many_hit_executor", _recording_psqlpy_many)
    psqlpy_sql = "INSERT INTO items (id) VALUES ($1)"

    cold_psqlpy = await psqlpy_driver.execute_many(psqlpy_sql, [(1,), (2,)])
    assert cold_psqlpy.rows_affected == 2
    assert psqlpy_executor_hits == []

    psqlpy_many_calls.clear()
    warm_psqlpy = await psqlpy_driver.execute_many(psqlpy_sql, [(3,), (4,)])
    assert isinstance(warm_psqlpy, DMLResult)
    assert warm_psqlpy.rows_affected == 2
    assert psqlpy_executor_hits == [psqlpy_sql]
    assert psqlpy_many_calls == [(psqlpy_sql, [[3], [4]])]

    psqlpy_declining = PsqlpyDriver(cast("Any", _PsqlpyConn()), driver_features={"enable_cast_detection": False})
    monkeypatch.setattr(
        PsqlpyDriver,
        "_execute_cached_many",
        lambda *_args, **_kwargs: pytest.fail(
            "declined custom-prepare execute_many must not call _execute_cached_many"
        ),
    )
    assert (await psqlpy_declining.execute_many(psqlpy_sql, [(1,), (2,)])).rows_affected == 2
    assert (await psqlpy_declining.execute_many(psqlpy_sql, [(3,), (4,)])).rows_affected == 2

    psqlpy_sub_prepare_calls: list[bool] = []

    class _SubPsqlpyDriver(PsqlpyDriver):
        def prepare_driver_parameters(
            self,
            parameters: Any,
            statement_config: StatementConfig,
            is_many: bool = False,
            prepared_statement: Any | None = None,
        ) -> Any:
            psqlpy_sub_prepare_calls.append(is_many)
            return super().prepare_driver_parameters(
                parameters, statement_config, is_many=is_many, prepared_statement=prepared_statement
            )

    assert cache_hit_hooks_unchanged(_SubPsqlpyDriver, PsqlpyDriver) is False
    sub_psqlpy = _SubPsqlpyDriver(cast("Any", _PsqlpyConn()))
    assert sub_psqlpy._cache_hit_executor is None
    assert sub_psqlpy._raw_select_executor is None
    assert sub_psqlpy._execute_many_hit_executor is None
    assert (await sub_psqlpy.execute_many(psqlpy_sql, [(1,), (2,)])).rows_affected == 2
    psqlpy_sub_prepare_calls.clear()
    assert (await sub_psqlpy.execute_many(psqlpy_sql, [(3,), (4,)])).rows_affected == 2
    assert psqlpy_sub_prepare_calls == [True]
