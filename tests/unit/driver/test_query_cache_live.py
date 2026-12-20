"""Tests for SQL query caching functionality."""

from collections.abc import Awaitable
from typing import Any

import pytest
from sqlglot import parse_one

from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.core import SQL, OperationProfile, OperationType, ParameterProfile, ProcessedState
from sqlspec.core.cache import CachedQuery
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.result import DMLResult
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
    assert sqlite_sync_driver._execute_many_cache is not None
    cached_many = sqlite_sync_driver._execute_many_cache.get(insert_sql)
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
    many_declined = aiosqlite_many_hit(
        aiosqlite_async_driver.connection,
        select_one_sql,
        [(1,)],
        cached_select,
        aiosqlite_async_driver.statement_config,
        aiosqlite_async_driver._rowid_target_cache,
    )
    assert isinstance(many_declined, Awaitable)
    assert await many_declined is None
    assert aiosqlite_async_driver._execute_many_cache is not None
    cached_many = aiosqlite_async_driver._execute_many_cache.get(insert_sql)
    assert cached_many is not None
    raw_declined = aiosqlite_raw_hit(
        aiosqlite_async_driver.connection,
        insert_sql,
        (1, "x"),
        cached_many,
        aiosqlite_async_driver.statement_config,
        aiosqlite_async_driver._rowid_target_cache,
    )
    assert isinstance(raw_declined, Awaitable)
    assert await raw_declined is None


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

    def _resolve_rowcount(self: Any, cursor: Any) -> int:
        return int(driver_cls.resolve_rowcount(self, cursor))

    hooked_cls = type("_HookedSubclass", (driver_cls,), {"resolve_rowcount": _resolve_rowcount})
    hooked = hooked_cls(object())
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
