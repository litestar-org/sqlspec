"""Tests for SQL query caching functionality."""

from typing import Any, cast

import pytest

from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.core import SQL, OperationProfile, OperationType, ParameterProfile, ProcessedState, StatementConfig
from sqlspec.core.cache import CachedQuery
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver._common import cache_hit_hooks_unchanged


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

    dummy_conn: Any = object()
    pg_sync = PsycopgSyncDriver(dummy_conn)
    pg_async = PsycopgAsyncDriver(dummy_conn)
    assert psycopg_raw(object(), "SELECT", (1,), percent_select, pg_sync.statement_config, None) is None
    assert await psycopg_raw_async(object(), "SELECT", (1,), percent_select, pg_async.statement_config, None) is None
    assert psycopg_many(object(), "INSERT", [(1,)], percent_insert, pg_sync.statement_config, None) is None
    assert await psycopg_many_async(object(), "INSERT", [(1,)], percent_insert, pg_async.statement_config, None) is None

    pymysql_drv = PyMysqlDriver(dummy_conn)
    asyncmy_drv = AsyncmyDriver(dummy_conn)
    aiomysql_drv = AiomysqlDriver(dummy_conn)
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

    psqlpy_drv = PsqlpyDriver(dummy_conn, driver_features={"enable_cast_detection": False})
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

    oracle_sync = OracleSyncDriver(dummy_conn)
    oracle_async = OracleAsyncDriver(dummy_conn)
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

    adbc_drv = AdbcDriver(dummy_conn, dialect="duckdb", driver_features={"enable_statement_profiling": True})
    assert (
        adbc_raw(object(), "SELECT 1", (), clean_select, adbc_drv.statement_config, adbc_drv._cache_hit_state) is None
    )
    adbc_pg = AdbcDriver(dummy_conn, dialect="postgres")
    assert (
        adbc_many(object(), "INSERT", [(1,)], clean_insert, adbc_pg.statement_config, adbc_pg._cache_hit_state) is None
    )

    asyncpg_drv = AsyncpgDriver(dummy_conn)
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

    mysqlc_sync = MysqlConnectorSyncDriver(dummy_conn)
    mysqlc_async = MysqlConnectorAsyncDriver(dummy_conn)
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

        if async_cursor_factory:

            class _AsyncFactoryConn:
                async def cursor(self, *_args: Any, **_kwargs: Any) -> _AsyncCursor:
                    return _AsyncCursor()

            return _AsyncFactoryConn()

        class _SyncFactoryConn:
            def cursor(self, *_args: Any, **_kwargs: Any) -> _AsyncCursor:
                return _AsyncCursor()

        return _SyncFactoryConn()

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
