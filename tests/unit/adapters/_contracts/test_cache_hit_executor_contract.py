"""Registry-driven cache-hit, raw-select, and execute_many executor contracts across all 21 adapters."""

import inspect
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.core import OperationProfile, ParameterInfo, ParameterProfile, ParameterStyle, ProcessedState
from sqlspec.core.cache import CachedQuery
from sqlspec.core.result import DMLResult
from sqlspec.exceptions import (
    DatabaseConnectionError,
    DeadlockError,
    OperationalError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLSpecError,
    UniqueViolationError,
)
from sqlspec.utils.serializers import from_json
from tests.unit.adapters._contracts._registry import (
    AdapterVariantSpec,
    cache_hit_variants,
    execute_many_hit_variants,
    load_adapter_attr,
    load_adapter_module,
    raw_select_hit_variants,
)

__all__ = ()

_CACHE_HIT_VARIANTS = cache_hit_variants()
_RAW_SELECT_VARIANTS = raw_select_hit_variants()
_EXECUTE_MANY_VARIANTS = execute_many_hit_variants()

_MYSQL_JSON_TYPE_CODE = 245


def _cached_query(compiled_sql: str, operation_type: Any, *, returns_rows: bool, param_count: int = 0) -> CachedQuery:
    params = tuple(
        ParameterInfo(name=None, style=ParameterStyle.POSITIONAL_PYFORMAT, position=i, ordinal=i, placeholder_text="%s")
        for i in range(param_count)
    )
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=ParameterProfile(params),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
        param_count=param_count,
        processed_state=ProcessedState(
            compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type
        ),
    )


@pytest.mark.parametrize("variant", _CACHE_HIT_VARIANTS, ids=lambda v: v.id)
def test_cache_hit_executor_registered_and_honors_subclass_opt_out(variant: AdapterVariantSpec) -> None:
    """Every cache-hit adapter registers its executor, clears it on set_cached_statement_executor(None), and opts out on dispatch_execute override."""
    assert variant.cache_hit_executor is not None
    core_module = load_adapter_module(variant.adapter, "core")
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    driver_cls = load_adapter_attr(variant.adapter, "driver", variant.driver_class)

    executor = getattr(core_module, variant.cache_hit_executor)
    assert callable(executor)
    assert inspect.iscoroutinefunction(executor) is variant.is_async

    config = config_cls()
    driver = driver_cls(
        connection=SimpleNamespace(),
        statement_config=config.statement_config,
        driver_features=dict(config.driver_features),
    )
    assert driver._cache_hit_executor is executor

    if variant.raw_select_executor is not None:
        raw_executor = getattr(core_module, variant.raw_select_executor)
        assert callable(raw_executor)
        assert inspect.iscoroutinefunction(raw_executor) is variant.is_async
        assert driver._raw_select_executor is raw_executor

    if variant.execute_many_hit_executor is not None:
        many_executor = getattr(core_module, variant.execute_many_hit_executor)
        assert callable(many_executor)
        assert inspect.iscoroutinefunction(many_executor) is variant.is_async
        if variant.adapter not in {"adbc", "aiosqlite"}:
            assert driver._execute_many_hit_executor is many_executor

    driver.set_cached_statement_executor(None)
    assert driver._cache_hit_executor is None
    assert driver._raw_select_executor is None
    assert driver._execute_many_hit_executor is None
    assert driver._cache_hit_state is None

    def custom_with_cursor(self: Any, connection: Any) -> Any:
        return driver_cls.with_cursor(self, connection)

    custom_driver_cls: Any = type("CustomHookDriver", (driver_cls,), {"with_cursor": custom_with_cursor})

    custom_driver = custom_driver_cls(
        connection=SimpleNamespace(),
        statement_config=config.statement_config,
        driver_features=dict(config.driver_features),
    )

    assert custom_driver._cache_hit_executor is None


@pytest.mark.parametrize("variant", _RAW_SELECT_VARIANTS, ids=lambda v: v.id)
def test_raw_select_executor_exported_with_matching_mode(variant: AdapterVariantSpec) -> None:
    """Every raw-select cache-hit adapter exports a callable matching its sync/async mode."""
    assert variant.raw_select_executor is not None
    executor = load_adapter_attr(variant.adapter, "core", variant.raw_select_executor)
    assert callable(executor)
    assert inspect.iscoroutinefunction(executor) is variant.is_async


@pytest.mark.parametrize("variant", _EXECUTE_MANY_VARIANTS, ids=lambda v: v.id)
def test_execute_many_hit_executor_exported_with_matching_mode(variant: AdapterVariantSpec) -> None:
    """Every execute_many cache-hit adapter exports a callable matching its sync/async mode."""
    assert variant.execute_many_hit_executor is not None
    executor = load_adapter_attr(variant.adapter, "core", variant.execute_many_hit_executor)
    assert callable(executor)
    assert inspect.iscoroutinefunction(executor) is variant.is_async


def test_sqlite_real_cache_hit_raw_select_and_execute_many(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLite exercises execute_cache_hit, execute_raw_select_hit, and execute_many_cache_hit against real sqlite3."""
    config_cls = load_adapter_attr("sqlite", "config", "SqliteConfig")
    core_module = load_adapter_module("sqlite", "core")
    config = config_cls(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")

            exec_hits: list[Any] = []
            raw_hits: list[Any] = []
            many_hits: list[Any] = []

            def record_exec(*args: Any) -> Any:
                res = core_module.execute_cache_hit(*args)
                exec_hits.append(res)
                return res

            def record_raw(*args: Any) -> Any:
                res = core_module.execute_raw_select_hit(*args)
                raw_hits.append(res)
                return res

            def record_many(*args: Any) -> Any:
                res = core_module.execute_many_cache_hit(*args)
                many_hits.append(res)
                return res

            monkeypatch.setattr(driver, "_cache_hit_executor", record_exec)
            monkeypatch.setattr(driver, "_raw_select_executor", record_raw)
            monkeypatch.setattr(driver, "_execute_many_hit_executor", record_many)

            insert_sql = "INSERT INTO items (id, name) VALUES (?, ?)"
            first_ins = driver.execute(insert_sql, (1, "alpha"))
            second_ins = driver.execute(insert_sql, (2, "beta"))
            assert first_ins.rows_affected == 1
            assert second_ins.rows_affected == 1
            assert len(exec_hits) == 1
            assert exec_hits[0] is second_ins

            select_sql = "SELECT id, name FROM items WHERE id = ?"
            first_sel = driver.execute(select_sql, (1,))
            second_sel = driver.execute(select_sql, (2,))
            empty_sel = driver.execute(select_sql, (999,))
            assert first_sel.get_data() == [{"id": 1, "name": "alpha"}]
            assert second_sel.get_data() == [{"id": 2, "name": "beta"}]
            assert second_sel.column_names == ["id", "name"]
            assert empty_sel.get_data() == []
            assert empty_sel.column_names == ["id", "name"]
            assert empty_sel.rows_affected == 0

            raw_rows = driver.select(select_sql, (1,))
            assert raw_rows == [{"id": 1, "name": "alpha"}]
            assert len(raw_hits) == 1

            batch_1 = [(10, "x"), (11, "y")]
            batch_2 = [(12, "z"), (13, "w")]
            res_m1 = driver.execute_many(insert_sql, batch_1)
            res_m2 = driver.execute_many(insert_sql, batch_2)
            assert res_m1.rows_affected == 2
            assert res_m2.rows_affected == 2
            assert len(many_hits) == 1
            assert isinstance(many_hits[0], DMLResult)

            with pytest.raises(UniqueViolationError):
                driver.execute(insert_sql, (1, "dup"))

            driver.execute("DROP TABLE items")
            with pytest.raises(OperationalError):
                driver.select(select_sql, (1,))
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_aiosqlite_real_cache_hit_raw_select_and_execute_many(monkeypatch: pytest.MonkeyPatch) -> None:
    """Aiosqlite exercises execute_cache_hit, execute_raw_select_hit, and execute_many_cache_hit against real aiosqlite."""
    config_cls = load_adapter_attr("aiosqlite", "config", "AiosqliteConfig")
    core_module = load_adapter_module("aiosqlite", "core")
    config = config_cls(connection_config={"database": ":memory:"})
    try:
        async with config.provide_session() as driver:
            await driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")

            exec_hits: list[Any] = []
            raw_hits: list[Any] = []
            many_hits: list[Any] = []

            async def record_exec(*args: Any) -> Any:
                res = await core_module.execute_cache_hit(*args)
                exec_hits.append(res)
                return res

            async def record_raw(*args: Any) -> Any:
                res = await core_module.execute_raw_select_hit(*args)
                raw_hits.append(res)
                return res

            async def record_many(*args: Any) -> Any:
                res = await core_module.execute_many_cache_hit(*args)
                many_hits.append(res)
                return res

            monkeypatch.setattr(driver, "_cache_hit_executor", record_exec)
            monkeypatch.setattr(driver, "_raw_select_executor", record_raw)
            monkeypatch.setattr(driver, "_execute_many_hit_executor", record_many)

            insert_sql = "INSERT INTO items (id, name) VALUES (?, ?)"
            first_ins = await driver.execute(insert_sql, (1, "alpha"))
            second_ins = await driver.execute(insert_sql, (2, "beta"))
            assert first_ins.rows_affected == 1
            assert second_ins.rows_affected == 1
            assert len(exec_hits) == 1
            assert exec_hits[0] is second_ins

            select_sql = "SELECT id, name FROM items WHERE id = ?"
            first_sel = await driver.execute(select_sql, (1,))
            second_sel = await driver.execute(select_sql, (2,))
            empty_sel = await driver.execute(select_sql, (999,))
            assert first_sel.get_data() == [{"id": 1, "name": "alpha"}]
            assert second_sel.get_data() == [{"id": 2, "name": "beta"}]
            assert empty_sel.get_data() == []
            assert empty_sel.column_names == ["id", "name"]

            raw_rows = await driver.select(select_sql, (1,))
            assert raw_rows == [{"id": 1, "name": "alpha"}]
            assert len(raw_hits) == 1

            res_m1 = await driver.execute_many(insert_sql, [(10, "x"), (11, "y")])
            res_m2 = await driver.execute_many(insert_sql, [(12, "z"), (13, "w")])
            assert res_m1.rows_affected == 2
            assert res_m2.rows_affected == 2
            assert len(many_hits) >= 1

            with pytest.raises(UniqueViolationError):
                await driver.execute(insert_sql, (1, "dup"))

            await driver.execute("DROP TABLE items")
            with pytest.raises(OperationalError):
                await driver.select(select_sql, (1,))
    finally:
        await config.close_pool()


def test_pg8000_cache_hit_executor_select_dml_decline_and_error_mapping() -> None:
    """pg8000 execute_cache_hit handles SELECT, DML, literal-percent decline, and driver error mapping."""
    pg8000_exceptions = pytest.importorskip("pg8000.exceptions")
    core_module = load_adapter_module("pg8000", "core")
    cursor = MagicMock()
    cursor.description = [("id",), ("name",)]
    cursor.fetchall.return_value = [(1, "alpha")]
    cursor.rowcount = 1
    connection = MagicMock()
    connection.cursor.return_value = cursor

    select_sql = "SELECT id, name FROM items WHERE id = %s"
    cached_select = _cached_query(select_sql, "SELECT", returns_rows=True, param_count=1)
    result = core_module.execute_cache_hit(
        connection, select_sql, (1,), cached_select, core_module.default_statement_config, None
    )
    assert result is not None
    assert result.data == [(1, "alpha")]
    assert result.column_names == ["id", "name"]
    assert result.rows_affected == 1
    cursor.close.assert_called_once()

    cursor.reset_mock()
    cursor.rowcount = 4
    dml_sql = "UPDATE items SET name = %s"
    cached_dml = _cached_query(dml_sql, "UPDATE", returns_rows=False, param_count=1)
    dml_result = core_module.execute_cache_hit(
        connection, dml_sql, ("beta",), cached_dml, core_module.default_statement_config, None
    )
    assert dml_result is not None
    assert dml_result.rows_affected == 4
    cursor.close.assert_called_once()

    literal_sql = "SELECT '100%s', %s"
    cached_literal = _cached_query(literal_sql, "SELECT", returns_rows=True, param_count=1)
    assert (
        core_module.execute_cache_hit(
            connection, literal_sql, (1,), cached_literal, core_module.default_statement_config, None
        )
        is None
    )

    cursor.reset_mock()
    cursor.execute.side_effect = pg8000_exceptions.DatabaseError({"C": "23505", "M": "duplicate key"})
    with pytest.raises(UniqueViolationError):
        core_module.execute_cache_hit(
            connection, select_sql, (1,), cached_select, core_module.default_statement_config, None
        )
    cursor.close.assert_called_once()

    cursor.reset_mock()
    cursor.execute.side_effect = RuntimeError("non-driver boom")
    with pytest.raises(RuntimeError, match="non-driver boom"):
        core_module.execute_cache_hit(
            connection, select_sql, (1,), cached_select, core_module.default_statement_config, None
        )


@pytest.mark.anyio
async def test_pydrda_sync_and_async_cache_hit_executor_contracts() -> None:
    """pyDRDA sync and async cache-hit executors return rows, DML counts, and map errors cleanly."""
    core_module = load_adapter_module("pydrda", "core")
    sync_cursor = MagicMock()
    sync_cursor.description = [("ID",), ("NAME",)]
    sync_cursor.fetchall.return_value = [(1, "alpha")]
    sync_cursor.rowcount = 1
    sync_conn = MagicMock()
    sync_conn.cursor.return_value = sync_cursor

    select_sql = "SELECT ID, NAME FROM ITEMS WHERE ID = ?"
    cached_select = _cached_query(select_sql, "SELECT", returns_rows=True, param_count=1)
    state: tuple[dict[int, tuple[Any, list[str]]], bool, list[bool]] = ({}, True, [True])
    sync_result = core_module.execute_cache_hit(
        sync_conn, select_sql, (1,), cached_select, core_module.default_statement_config, state
    )
    assert sync_result.data == [(1, "alpha")]
    assert sync_result.column_names == ["id", "name"]
    sync_cursor.close.assert_called_once()

    sync_cursor.reset_mock()
    sync_cursor.rowcount = 3
    dml_sql = "UPDATE ITEMS SET NAME = ?"
    cached_dml = _cached_query(dml_sql, "UPDATE", returns_rows=False, param_count=1)
    sync_dml = core_module.execute_cache_hit(
        sync_conn, dml_sql, ("beta",), cached_dml, core_module.default_statement_config, state
    )
    assert sync_dml.rows_affected == 3

    async_cursor = MagicMock()
    async_cursor.description = [("ID",), ("NAME",)]
    async_cursor.fetchall = AsyncMock(return_value=[(2, "gamma")])
    async_cursor.execute = AsyncMock(return_value=None)
    async_cursor.close = AsyncMock(return_value=None)
    async_conn = MagicMock()
    async_conn.cursor.return_value = async_cursor
    async_conn.commit = AsyncMock(return_value=None)

    async_state: tuple[dict[int, tuple[Any, list[str]]], bool, list[bool]] = ({}, False, [True])
    async_result = await core_module.execute_cache_hit_async(
        async_conn, select_sql, (2,), cached_select, core_module.default_statement_config, async_state
    )
    assert async_result.data == [(2, "gamma")]
    assert async_result.column_names == ["ID", "NAME"]
    async_cursor.close.assert_awaited_once()


def test_sqlanywhere_and_sybase_cache_hit_executors() -> None:
    """SQL Anywhere and Sybase cache-hit executors return rows, DML counts, and honor Sybase decline rules."""
    sqla_core = load_adapter_module("sqlanywhere", "core")
    sqla_cursor = MagicMock()
    sqla_cursor.description = [("id",), ("label",)]
    sqla_cursor.fetchall.return_value = [(1, "ok")]
    sqla_cursor.rowcount = 1
    sqla_conn = MagicMock()
    sqla_conn.cursor.return_value = sqla_cursor
    sqla_sql = "SELECT id, label FROM items WHERE id = ?"
    sqla_cached = _cached_query(sqla_sql, "SELECT", returns_rows=True, param_count=1)
    sqla_result = sqla_core.execute_cache_hit(
        sqla_conn, sqla_sql, (1,), sqla_cached, sqla_core.default_statement_config, {}
    )
    assert sqla_result.data == [(1, "ok")]
    assert sqla_result.column_names == ["id", "label"]
    sqla_cursor.close.assert_called_once()

    sqla_cursor.reset_mock()
    sqla_cursor.rowcount = 2
    sqla_dml_sql = "DELETE FROM items WHERE id = ?"
    sqla_dml = sqla_core.execute_cache_hit(
        sqla_conn,
        sqla_dml_sql,
        (1,),
        _cached_query(sqla_dml_sql, "DELETE", returns_rows=False, param_count=1),
        sqla_core.default_statement_config,
        {},
    )
    assert sqla_dml.rows_affected == 2

    sybase_core = load_adapter_module("sybase", "core")
    sybase_cursor = MagicMock()
    sybase_cursor.description = [("ID",), ("NAME",)]
    sybase_cursor.fetchall.return_value = [(7, "ase")]
    sybase_cursor.rowcount = 1
    sybase_conn = MagicMock()
    sybase_conn.cursor.return_value = sybase_cursor

    sybase_no_param = _cached_query("SELECT 1", "SELECT", returns_rows=True, param_count=0)
    assert (
        sybase_core.execute_cache_hit(
            sybase_conn, "SELECT 1", (), sybase_no_param, sybase_core.default_statement_config, ({}, True)
        )
        is None
    )

    sybase_sql = "SELECT ID, NAME FROM items WHERE ID = %s"
    sybase_cached = _cached_query(sybase_sql, "SELECT", returns_rows=True, param_count=1)
    sybase_result = sybase_core.execute_cache_hit(
        sybase_conn, sybase_sql, (7,), sybase_cached, sybase_core.default_statement_config, ({}, True)
    )
    assert sybase_result is not None
    assert sybase_result.data == [(7, "ase")]
    assert sybase_result.column_names == ["id", "name"]
    sybase_cursor.close.assert_called_once()

    sybase_literal_sql = "SELECT '100%s', %s"
    assert (
        sybase_core.execute_cache_hit(
            sybase_conn,
            sybase_literal_sql,
            (1,),
            _cached_query(sybase_literal_sql, "SELECT", returns_rows=True, param_count=1),
            sybase_core.default_statement_config,
            ({}, True),
        )
        is None
    )


def _make_mysql_cursor(*, is_async: bool) -> MagicMock:
    cursor = MagicMock()
    if is_async:
        cursor.execute = AsyncMock(return_value=None)
        cursor.fetchall = AsyncMock(return_value=())
        cursor.close = AsyncMock(return_value=None)
    else:
        cursor.execute.return_value = None
        cursor.fetchall.return_value = ()
        cursor.close.return_value = None
    return cursor


def _make_mysql_connection(adapter: str, cursor: MagicMock, *, is_async: bool) -> MagicMock:
    connection = MagicMock()
    connection.server_status = 0
    if is_async and adapter in {"aiomysql", "mysqlconnector"}:
        connection.cursor = AsyncMock(return_value=cursor)
    else:
        connection.cursor.return_value = cursor
    return connection


def _mysql_deadlock_error(adapter: str) -> Exception:
    if adapter == "mysqlconnector":
        mysql_errors = pytest.importorskip("mysql.connector.errors")
        return cast("Exception", mysql_errors.DatabaseError(msg="Deadlock found", errno=1213))
    if adapter == "asyncmy":
        asyncmy_errors = pytest.importorskip("asyncmy.errors")
        return cast("Exception", asyncmy_errors.OperationalError(1213, "Deadlock found"))
    pymysql = pytest.importorskip("pymysql")
    return cast("Exception", pymysql.err.OperationalError(1213, "Deadlock found"))


def _mysql_cache_state(adapter: str) -> Any:
    if adapter == "mysqlconnector":
        return (from_json, {_MYSQL_JSON_TYPE_CODE}, None)
    return (from_json, {_MYSQL_JSON_TYPE_CODE})


_MYSQL_CACHE_VARIANTS: tuple[tuple[str, bool, str], ...] = (
    ("aiomysql", True, "execute_cache_hit"),
    ("asyncmy", True, "execute_cache_hit"),
    ("pymysql", False, "execute_cache_hit"),
    ("mysqlconnector", False, "execute_cache_hit"),
    ("mysqlconnector", True, "execute_cache_hit_async"),
)


async def _call_mysql_executor(fn: Callable[..., Any], is_async: bool, *args: Any) -> Any:
    result = fn(*args)
    return await result if is_async else result


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "is_async", "fn_name"),
    _MYSQL_CACHE_VARIANTS,
    ids=[f"{a}-{'async' if b else 'sync'}" for a, b, _ in _MYSQL_CACHE_VARIANTS],
)
async def test_mysql_family_cache_hit_select_dml_errors_and_cursor_cleanup(
    adapter: str, is_async: bool, fn_name: str
) -> None:
    """All MySQL adapters share uniform cache-hit SELECT JSON decoding, DML rowcount, and error mapping contracts."""
    core_module = load_adapter_module(adapter, "core")
    executor = getattr(core_module, fn_name)
    state = _mysql_cache_state(adapter)

    cursor = _make_mysql_cursor(is_async=is_async)
    cursor.description = [("id", 3), ("payload", _MYSQL_JSON_TYPE_CODE)]
    if is_async:
        cursor.fetchall = AsyncMock(return_value=((1, '{"name": "alpha"}'), (2, None)))
    else:
        cursor.fetchall.return_value = ((1, '{"name": "alpha"}'), (2, None))
    connection = _make_mysql_connection(adapter, cursor, is_async=is_async)
    select_sql = "SELECT id, payload FROM items WHERE id > %s"
    cached_select = _cached_query(select_sql, "SELECT", returns_rows=True, param_count=1)

    sel_result = await _call_mysql_executor(
        executor, is_async, connection, select_sql, (0,), cached_select, core_module.default_statement_config, state
    )
    assert sel_result is not None
    assert sel_result.data == [(1, {"name": "alpha"}), (2, None)]
    assert sel_result.column_names == ["id", "payload"]
    assert sel_result.rows_affected == 2

    cursor_dml = _make_mysql_cursor(is_async=is_async)
    cursor_dml.rowcount = 3
    conn_dml = _make_mysql_connection(adapter, cursor_dml, is_async=is_async)
    dml_sql = "UPDATE items SET active = 0"
    cached_dml = _cached_query(dml_sql, "UPDATE", returns_rows=False)
    dml_result = await _call_mysql_executor(
        executor, is_async, conn_dml, dml_sql, (), cached_dml, core_module.default_statement_config, state
    )
    assert dml_result is not None
    assert dml_result.rows_affected == 3
    assert dml_result.operation_type == "UPDATE"
    assert dml_result.last_inserted_id is None

    cursor_err = _make_mysql_cursor(is_async=is_async)
    deadlock = _mysql_deadlock_error(adapter)
    cursor_err.execute.side_effect = deadlock
    conn_err = _make_mysql_connection(adapter, cursor_err, is_async=is_async)
    with pytest.raises((DeadlockError, SQLSpecError)) as exc_info:
        await _call_mysql_executor(
            executor, is_async, conn_err, dml_sql, (), cached_dml, core_module.default_statement_config, state
        )
    assert exc_info.value.__cause__ is deadlock

    cursor_boom = _make_mysql_cursor(is_async=is_async)
    cursor_boom.execute.side_effect = RuntimeError("execute boom")
    cursor_boom.close.side_effect = RuntimeError("close boom")
    conn_boom = _make_mysql_connection(adapter, cursor_boom, is_async=is_async)
    with pytest.raises(RuntimeError, match="execute boom"):
        await _call_mysql_executor(
            executor,
            is_async,
            conn_boom,
            "SELECT 1",
            (),
            _cached_query("SELECT 1", "SELECT", returns_rows=True),
            core_module.default_statement_config,
            state,
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "is_async", "fn_name"),
    _MYSQL_CACHE_VARIANTS,
    ids=[f"{a}-{'async' if b else 'sync'}" for a, b, _ in _MYSQL_CACHE_VARIANTS],
)
@pytest.mark.parametrize(
    ("operation", "sql", "rowcount", "lastrowid", "expected_rows_affected", "expected_last_id"),
    [
        ("INSERT", "INSERT INTO items VALUES (%s)", 1, 42, 1, 42),
        ("INSERT", "INSERT INTO items VALUES (%s)", 2, 0, 2, 0),
        ("INSERT", "INSERT INTO items VALUES (%s)", 0, 42, 0, None),
        ("INSERT", "INSERT INTO items VALUES (%s)", 1, True, 1, None),
        ("INSERT", "INSERT INTO items VALUES (%s)", True, 42, 0, None),
        ("UPDATE", "UPDATE items SET active = %s", 1, 42, 1, None),
        ("DELETE", "DELETE FROM items WHERE active = %s", 1, 42, 1, None),
    ],
    ids=["insert-rowid", "insert-zero-id", "insert-no-rows", "insert-bool-id", "insert-bool-rc", "update", "delete"],
)
async def test_mysql_family_cache_hit_preserves_insert_last_inserted_id(
    adapter: str,
    is_async: bool,
    fn_name: str,
    operation: str,
    sql: str,
    rowcount: Any,
    lastrowid: Any,
    expected_rows_affected: int,
    expected_last_id: Any,
) -> None:
    """Cached MySQL DML populates last_inserted_id only for non-bool successful INSERT operations."""
    core_module = load_adapter_module(adapter, "core")
    executor = getattr(core_module, fn_name)
    cursor = _make_mysql_cursor(is_async=is_async)
    cursor.rowcount = rowcount
    cursor.lastrowid = lastrowid
    connection = _make_mysql_connection(adapter, cursor, is_async=is_async)
    cached = _cached_query(sql, operation, returns_rows=False, param_count=1)

    result = await _call_mysql_executor(
        executor,
        is_async,
        connection,
        sql,
        (1,),
        cached,
        core_module.default_statement_config,
        _mysql_cache_state(adapter),
    )

    assert result is not None
    assert type(result.rows_affected) is int
    assert result.rows_affected == expected_rows_affected
    assert (
        result.last_inserted_id is expected_last_id
        if expected_last_id is None
        else result.last_inserted_id == expected_last_id
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "is_async", "fn_name"),
    [
        ("aiomysql", True, "execute_cache_hit"),
        ("asyncmy", True, "execute_cache_hit"),
        ("pymysql", False, "execute_cache_hit"),
    ],
    ids=["aiomysql", "asyncmy", "pymysql"],
)
async def test_mysql_family_cache_hit_declines_literal_percent_with_parameters(
    adapter: str, is_async: bool, fn_name: str
) -> None:
    """Literal percent beside bound parameters declines before opening a cursor on PyMySQL-style drivers."""
    core_module = load_adapter_module(adapter, "core")
    executor = getattr(core_module, fn_name)
    connection = _make_mysql_connection(adapter, _make_mysql_cursor(is_async=is_async), is_async=is_async)
    sql = "SELECT '%s', %s"
    cached = _cached_query(sql, "SELECT", returns_rows=True, param_count=1)

    result = await _call_mysql_executor(
        executor,
        is_async,
        connection,
        sql,
        (1,),
        cached,
        core_module.default_statement_config,
        _mysql_cache_state(adapter),
    )

    assert result is None
    connection.cursor.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "driver_name", "is_async", "fn_name"),
    [
        ("aiomysql", "AiomysqlDriver", True, "execute_cache_hit"),
        ("asyncmy", "AsyncmyDriver", True, "execute_cache_hit"),
        ("pymysql", "PyMysqlDriver", False, "execute_cache_hit"),
        ("mysqlconnector", "MysqlConnectorSyncDriver", False, "execute_cache_hit"),
        ("mysqlconnector", "MysqlConnectorAsyncDriver", True, "execute_cache_hit_async"),
    ],
    ids=["aiomysql", "asyncmy", "pymysql", "mysqlconnector-sync", "mysqlconnector-async"],
)
async def test_mysql_family_driver_repeated_statement_and_parity(
    adapter: str, driver_name: str, is_async: bool, fn_name: str
) -> None:
    """Repeated MySQL driver statements run through the cache-hit executor with exact parity to _execute_cache_hit."""
    core_module = load_adapter_module(adapter, "core")
    driver_cls = load_adapter_attr(adapter, "driver", driver_name)
    executor = getattr(core_module, fn_name)

    cursor = _make_mysql_cursor(is_async=is_async)
    cursor.description = [("value", 3)]
    if is_async:
        cursor.fetchall = AsyncMock(return_value=((1,),))
    else:
        cursor.fetchall.return_value = ((1,),)
    connection = _make_mysql_connection(adapter, cursor, is_async=is_async)
    connection.in_transaction = False
    connection.unread_result = False
    connection._cnx = None
    driver = driver_cls(cast("Any", connection))

    first = await _call_mysql_executor(driver.execute, is_async, "SELECT 1 AS value")
    second = await _call_mysql_executor(driver.execute, is_async, "SELECT 1 AS value")
    assert driver._cache_hit_executor is executor
    assert first.data == [(1,)]
    assert second.data == [(1,)]
    assert second.column_names == ["value"]
    assert cursor.execute.call_count == 2
    assert cursor.close.call_count == 2

    cursor2 = _make_mysql_cursor(is_async=is_async)
    cursor2.description = [("id", 3), ("payload", _MYSQL_JSON_TYPE_CODE)]
    rows = ((1, '{"name": "alpha"}'),)
    if is_async:
        cursor2.fetchall = AsyncMock(side_effect=[rows, rows])
    else:
        cursor2.fetchall.side_effect = [rows, rows]
    connection2 = _make_mysql_connection(adapter, cursor2, is_async=is_async)
    connection2.in_transaction = False
    connection2.unread_result = False
    connection2._cnx = None
    driver2 = driver_cls(cast("Any", connection2))
    sql = "SELECT id, payload FROM items"
    cached = _cached_query(sql, "SELECT", returns_rows=True)

    expected = await _call_mysql_executor(driver2._execute_cache_hit, is_async, sql, (), cached)
    actual = await _call_mysql_executor(
        executor, is_async, connection2, sql, (), cached, driver2.statement_config, driver2._cache_hit_state
    )
    assert actual is not None
    assert actual.data == expected.data == [(1, {"name": "alpha"})]
    assert actual.column_names == expected.column_names
    assert actual.rows_affected == expected.rows_affected
    assert cursor2.execute.call_args_list[0] == cursor2.execute.call_args_list[1]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "state"), [("asyncpg", None), ("cockroach_asyncpg", {})], ids=["asyncpg", "cockroach_asyncpg"]
)
async def test_asyncpg_family_cache_hit_select_dml_timeout_and_errors(adapter: str, state: Any) -> None:
    """Asyncpg and CockroachAsyncpg cache-hit executors return records, parse DML status, forward timeouts, and map errors."""
    asyncpg_mod = pytest.importorskip("asyncpg")
    core_module = load_adapter_module(adapter, "core")
    executor = core_module.execute_cache_hit
    default_cfg = core_module.default_statement_config

    conn = MagicMock()
    conn.fetch = AsyncMock(return_value=[{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}])
    sel_sql = "SELECT id, name FROM items WHERE id > $1"
    sel_res = await executor(
        conn, sel_sql, (0,), _cached_query(sel_sql, "SELECT", returns_rows=True, param_count=1), default_cfg, state
    )
    assert sel_res is not None
    assert sel_res.get_data() == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    assert sel_res.column_names == ["id", "name"]
    assert sel_res.rows_affected == 2
    conn.fetch.assert_awaited_once_with(sel_sql, 0)

    conn_empty = MagicMock()
    conn_empty.fetch = AsyncMock(return_value=[])
    empty_res = await executor(
        conn_empty,
        "SELECT id FROM items",
        (),
        _cached_query("SELECT id FROM items", "SELECT", returns_rows=True),
        default_cfg,
        state,
    )
    assert empty_res is not None
    assert empty_res.get_data() == []
    assert empty_res.column_names == []
    assert empty_res.rows_affected == 0

    for status, expected_rows in (("UPDATE 3", 3), ("INSERT 0 2", 2), ("CREATE TABLE", 0), (None, 0)):
        conn_dml = MagicMock()
        conn_dml.execute = AsyncMock(return_value=status)
        dml_res = await executor(
            conn_dml,
            "UPDATE items SET active = $1",
            [False],
            _cached_query("UPDATE items SET active = $1", "UPDATE", returns_rows=False, param_count=1),
            default_cfg,
            state,
        )
        assert dml_res is not None
        assert dml_res.rows_affected == expected_rows
        assert dml_res.operation_type == "UPDATE"
        conn_dml.execute.assert_awaited_once_with("UPDATE items SET active = $1", False)

    for exec_args, expected_timeout in (({"timeout": 5}, 5.0), ({"command_timeout": "2.5"}, 2.5)):
        conn_to = MagicMock()
        conn_to.fetch = AsyncMock(return_value=[{"value": 1}])
        conn_to.execute = AsyncMock(return_value="DELETE 1")
        cfg_to = default_cfg.replace(execution_args=exec_args)
        await executor(conn_to, "SELECT 1", (), _cached_query("SELECT 1", "SELECT", returns_rows=True), cfg_to, state)
        await executor(
            conn_to, "DELETE FROM t", (), _cached_query("DELETE FROM t", "DELETE", returns_rows=False), cfg_to, state
        )
        conn_to.fetch.assert_awaited_once_with("SELECT 1", timeout=expected_timeout)
        conn_to.execute.assert_awaited_once_with("DELETE FROM t", timeout=expected_timeout)

    err_cases: list[tuple[Exception, type[Exception]]] = [
        (asyncpg_mod.exceptions.UniqueViolationError("duplicate key"), UniqueViolationError),
        (asyncpg_mod.exceptions.SerializationError("restart transaction"), SerializationConflictError),
        (TimeoutError("timed out"), QueryTimeoutError),
        (ConnectionResetError("reset"), DatabaseConnectionError),
        (asyncpg_mod.InterfaceError("closed"), DatabaseConnectionError),
    ]
    for err, expected_exc in err_cases:
        conn_err = MagicMock()
        conn_err.execute = AsyncMock(side_effect=err)
        with pytest.raises(expected_exc) as exc_info:
            await executor(
                conn_err,
                "INSERT INTO items (id) VALUES ($1)",
                (1,),
                _cached_query("INSERT INTO items (id) VALUES ($1)", "INSERT", returns_rows=False, param_count=1),
                default_cfg,
                state,
            )
        assert exc_info.value.__cause__ is err

    conn_unmapped = MagicMock()
    app_err = ValueError("bad argument")
    conn_unmapped.fetch = AsyncMock(side_effect=app_err)
    with pytest.raises(ValueError, match="bad argument") as exc_unmapped:
        await executor(
            conn_unmapped, "SELECT 1", (), _cached_query("SELECT 1", "SELECT", returns_rows=True), default_cfg, state
        )
    assert exc_unmapped.value is app_err


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter", "driver_name", "is_async", "fn_name"),
    [
        ("psycopg", "PsycopgSyncDriver", False, "execute_cache_hit"),
        ("psycopg", "PsycopgAsyncDriver", True, "execute_cache_hit_async"),
        ("cockroach_psycopg", "CockroachPsycopgSyncDriver", False, "execute_cache_hit"),
        ("cockroach_psycopg", "CockroachPsycopgAsyncDriver", True, "execute_cache_hit_async"),
    ],
    ids=["psycopg-sync", "psycopg-async", "cockroach_psycopg-sync", "cockroach_psycopg-async"],
)
async def test_psycopg_family_cache_hit_select_dml_and_errors(
    adapter: str, driver_name: str, is_async: bool, fn_name: str
) -> None:
    """Psycopg and CockroachPsycopg sync/async cache-hit executors return rows, DML counts, and map errors."""
    pg_errors = pytest.importorskip("psycopg.errors")
    core_module = load_adapter_module(adapter, "core")
    driver_cls = load_adapter_attr(adapter, "driver", driver_name)
    executor = getattr(core_module, fn_name)
    default_cfg = core_module.default_statement_config
    state = driver_cls(SimpleNamespace())._cache_hit_state

    def make_cursor() -> MagicMock:
        cur = MagicMock()
        if is_async:
            cur.execute = AsyncMock()
            cur.fetchall = AsyncMock()
            cur.close = AsyncMock()
        return cur

    cur_sel = make_cursor()
    cur_sel.description = [SimpleNamespace(name="id"), SimpleNamespace(name="name")]
    if is_async:
        cur_sel.fetchall = AsyncMock(return_value=[(1, "alpha"), (2, "beta")])
    else:
        cur_sel.fetchall.return_value = [(1, "alpha"), (2, "beta")]
    conn_sel = MagicMock()
    conn_sel.cursor.return_value = cur_sel
    sel_sql = "SELECT id, name FROM items WHERE id > %s"
    sel_res = await _call_mysql_executor(
        executor,
        is_async,
        conn_sel,
        sel_sql,
        (0,),
        _cached_query(sel_sql, "SELECT", returns_rows=True, param_count=1),
        default_cfg,
        state,
    )
    assert sel_res is not None
    assert sel_res.get_data() == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    assert sel_res.column_names == ["id", "name"]
    assert sel_res.rows_affected == 2
    cur_sel.execute.assert_called_once_with(sel_sql, (0,))
    cur_sel.close.assert_called_once_with()

    cur_dml = make_cursor()
    cur_dml.rowcount = 3
    conn_dml = MagicMock()
    conn_dml.cursor.return_value = cur_dml
    dml_sql = "UPDATE items SET active = false"
    dml_res = await _call_mysql_executor(
        executor,
        is_async,
        conn_dml,
        dml_sql,
        (),
        _cached_query(dml_sql, "UPDATE", returns_rows=False),
        default_cfg,
        state,
    )
    assert dml_res is not None
    assert dml_res.rows_affected == 3
    assert dml_res.operation_type == "UPDATE"
    cur_dml.fetchall.assert_not_called()

    cur_err = make_cursor()
    pg_err: Exception = (
        pg_errors.SerializationFailure("restart transaction")
        if adapter == "cockroach_psycopg"
        else pg_errors.UniqueViolation("duplicate key")
    )
    expected_exc: type[Exception] = (
        SerializationConflictError if adapter == "cockroach_psycopg" else UniqueViolationError
    )
    cur_err.execute.side_effect = pg_err
    conn_err = MagicMock()
    conn_err.cursor.return_value = cur_err
    with pytest.raises(expected_exc) as exc_info:
        await _call_mysql_executor(
            executor,
            is_async,
            conn_err,
            "INSERT INTO items (id) VALUES (%s)",
            (1,),
            _cached_query("INSERT INTO items (id) VALUES (%s)", "INSERT", returns_rows=False, param_count=1),
            default_cfg,
            state,
        )
    assert exc_info.value.__cause__ is pg_err
    cur_err.close.assert_called_once_with()

    cur_boom = make_cursor()
    cur_boom.execute.side_effect = RuntimeError("execute boom")
    cur_boom.close.side_effect = RuntimeError("close boom")
    conn_boom = MagicMock()
    conn_boom.cursor.return_value = cur_boom
    with pytest.raises(RuntimeError, match="execute boom"):
        await _call_mysql_executor(
            executor,
            is_async,
            conn_boom,
            "SELECT 1",
            (),
            _cached_query("SELECT 1", "SELECT", returns_rows=True),
            default_cfg,
            state,
        )
