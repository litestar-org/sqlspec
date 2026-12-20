"""Tests for SQL query caching functionality."""

import sqlite3
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from decimal import Decimal
from typing import Any, cast

import pytest

from sqlspec import ObservabilityConfig
from sqlspec.adapters.aiosqlite.core import normalize_lastrowid as aiosqlite_normalize_lastrowid
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.adapters.sqlite.core import normalize_lastrowid as sqlite_normalize_lastrowid
from sqlspec.core import SQL, OperationType, ParameterStyle, ParameterStyleConfig, StatementConfig
from sqlspec.core.cache import CachedQuery
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.driver import BaseAsyncExceptionHandler, BaseSyncExceptionHandler, ExecutionResult
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import CommonDriverAttributesMixin, run_cached_execute_many
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.observability import ObservabilityRuntime, StatementEvent
from tests.conftest import is_compiled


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
    assert sqlite_sync_driver._execute_many_cache is not None
    assert sqlite_sync_driver._execute_many_cache.get(raw_sql) is None

    many_stmt = SQL(raw_sql, [(1, "a"), (2, "b")], is_many=True, statement_config=sqlite_sync_driver.statement_config)
    many_stmt.compile()
    sqlite_sync_driver._cache_statement(many_stmt)
    assert sqlite_sync_driver._execute_many_cache.get(raw_sql) is not None
    assert sqlite_sync_driver._stmt_cache.get(f"\x00many:{raw_sql}") is None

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
    assert driver._execute_many_cache is not None
    assert driver._execute_many_cache.get(raw_sql) is None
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
