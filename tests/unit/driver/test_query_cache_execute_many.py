"""Tests for SQL query caching functionality."""

from dataclasses import dataclass
from typing import Any

import pytest

from sqlspec import ObservabilityConfig
from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.core import SQL, StatementConfig
from sqlspec.core.cache import CachedQuery
from sqlspec.core.result import SQLResult
from sqlspec.driver import BaseSyncExceptionHandler
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import _raise_database_exception, run_cached_execution
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import MultipleResultsFoundError, NotFoundError, SQLSpecError
from sqlspec.observability import ObservabilityRuntime, StatementEvent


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


def test_execute_many_uses_isolated_execute_many_cache(sqlite_sync_driver: SqliteDriver) -> None:
    """execute_many entries live in _execute_many_cache without contending with single-statement query_cache."""
    sqlite_sync_driver.execute("CREATE TABLE t_many_iso (id INTEGER PRIMARY KEY, name TEXT)")
    insert_sql = "INSERT INTO t_many_iso (id, name) VALUES (?, ?)"

    sqlite_sync_driver.execute(insert_sql, (1, "one"))
    sqlite_sync_driver.execute_many(insert_sql, [(2, "two"), (3, "three")])

    assert sqlite_sync_driver._stmt_cache.get(insert_sql) is not None
    assert sqlite_sync_driver._stmt_cache.get(f"\x00many:{insert_sql}") is None
    assert sqlite_sync_driver._execute_many_cache.get(insert_sql) is not None
    assert sqlite_sync_driver._cache_holder.get_execute_many(insert_sql) is not None

    warm_result = sqlite_sync_driver.execute_many(insert_sql, [(4, "four"), (5, "five")])
    assert warm_result.rows_affected == 2
    assert sqlite_sync_driver.select_value("SELECT COUNT(*) FROM t_many_iso") == 5
