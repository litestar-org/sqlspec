"""Tests for SQL query caching functionality."""

import sqlite3
from dataclasses import dataclass
from typing import Any

import attrs
import msgspec
import pydantic
import pytest
from sqlglot import exp

from sqlspec import ObservabilityConfig
from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.core import SQL, OperationProfile, OperationType, ParameterProfile, ProcessedState, StatementConfig
from sqlspec.core.cache import CachedQuery
from sqlspec.core.filters import InCollectionFilter
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver import ExecutionResult
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, MultipleResultsFoundError, NotFoundError
from sqlspec.observability import ObservabilityRuntime, StatementEvent
from tests.conftest import is_compiled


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

    async def _async_not_in_tx() -> bool:
        return False

    async_driver._auto_begin_on_write = True
    monkeypatch.setattr(async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(async_driver, "_connection_in_transaction_async", _async_not_in_tx)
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

    async def _async_not_in_tx() -> bool:
        return False

    aiosqlite_async_driver._auto_begin_on_write = True
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction_async", _async_not_in_tx)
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

    async def _async_not_in_tx() -> bool:
        return False

    aiosqlite_async_driver._auto_begin_on_write = True
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction", lambda: False)
    monkeypatch.setattr(aiosqlite_async_driver, "_connection_in_transaction_async", _async_not_in_tx)
    monkeypatch.setattr(aiosqlite_async_driver, "begin", _async_begin)
    aiosqlite_async_driver._stmt_cache.reset_stats()

    async_result = await aiosqlite_async_driver.execute(async_insert_sql, (2,))
    assert async_result.rows_affected == 1
    assert async_begins == ["begin"]
    async_stats = aiosqlite_async_driver._stmt_cache.get_stats()
    assert async_stats.hits == 1
    assert async_stats.misses == 0


def test_execute_many_preserves_sql_and_argument_filters(sqlite_sync_driver: SqliteDriver) -> None:
    """execute_many applies filters attached to SQL objects and passed as positional args."""
    sqlite_sync_driver.execute("CREATE TABLE f_items (id INTEGER PRIMARY KEY, tenant TEXT, val TEXT)")
    sqlite_sync_driver.execute_many(
        "INSERT INTO f_items (id, tenant, val) VALUES (?, ?, ?)", [(1, "a", "old"), (2, "b", "old")]
    )
    stmt = SQL("UPDATE f_items SET val = ?", InCollectionFilter("tenant", ["a"]))
    sqlite_sync_driver.execute_many(stmt, [("new",)])
    rows = sqlite_sync_driver.select("SELECT id, val FROM f_items ORDER BY id")
    assert rows == [{"id": 1, "val": "new"}, {"id": 2, "val": "old"}]


def test_execute_batch_and_single_call_order_independent(sqlite_sync_driver: SqliteDriver) -> None:
    """execute(sql, [row, row]) behaves identically whether preceded by a single-row call or not."""
    sqlite_sync_driver.execute("CREATE TABLE batch_order (a INTEGER, b TEXT)")
    insert_sql = "INSERT INTO batch_order (a, b) VALUES (?, ?)"
    sqlite_sync_driver.execute(insert_sql, (1, "one"))
    sqlite_sync_driver.execute(insert_sql, [(2, "two"), (3, "three")])
    sqlite_sync_driver.execute(insert_sql, (4, "four"))
    rows = sqlite_sync_driver.select("SELECT a, b FROM batch_order ORDER BY a")
    assert rows == [{"a": 1, "b": "one"}, {"a": 2, "b": "two"}, {"a": 3, "b": "three"}, {"a": 4, "b": "four"}]


def test_dynamic_statement_transformer_and_disabled_caching_do_not_leak_tenant(
    sqlite_sync_driver: SqliteDriver,
) -> None:
    """Dynamic statement_transformers and enable_caching=False never reuse another caller's SQL."""
    sqlite_sync_driver.execute("CREATE TABLE t_items (id INTEGER PRIMARY KEY, tenant TEXT)")
    sqlite_sync_driver.execute_many("INSERT INTO t_items (id, tenant) VALUES (?, ?)", [(1, "A"), (2, "B")])

    active_tenant = ["A"]

    def tenant_transformer(expr: Any, params: Any) -> "tuple[Any, Any]":
        if isinstance(expr, exp.Select):
            expr = expr.where(exp.EQ(this=exp.column("tenant"), expression=exp.Literal.string(active_tenant[0])))
        return expr, params

    scoped_cfg = sqlite_sync_driver.statement_config.replace(statement_transformers=(tenant_transformer,))
    sqlite_sync_driver.statement_config = scoped_cfg
    sqlite_sync_driver._refresh_statement_cache_state()

    assert sqlite_sync_driver.select("SELECT id, tenant FROM t_items") == [{"id": 1, "tenant": "A"}]
    active_tenant[0] = "B"
    assert sqlite_sync_driver.select("SELECT id, tenant FROM t_items") == [{"id": 2, "tenant": "B"}]


def test_cached_dml_result_rebuilds_statement_and_metadata_not_shared(sqlite_sync_driver: SqliteDriver) -> None:
    """Warm cached DMLResult exposes real SQL lazily and SQLResult metadata is not shared across calls."""
    sqlite_sync_driver.execute("CREATE TABLE dml_meta (id INTEGER)")
    insert_sql = "INSERT INTO dml_meta (id) VALUES (?)"
    first = sqlite_sync_driver.execute(insert_sql, (1,))
    second = sqlite_sync_driver.execute(insert_sql, (2,))
    assert second.statement.raw_sql == insert_sql

    first.metadata["custom"] = "mutated"
    third = sqlite_sync_driver.execute("INSERT INTO dml_meta (id) VALUES (3)")
    assert "custom" not in third.metadata
