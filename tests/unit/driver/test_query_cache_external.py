"""Tests for SQL query caching functionality."""

from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec import ObservabilityConfig
from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.base import SQLSpec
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
    build_null_pruning_transform,
    clear_all_caches,
    get_cache,
)
from sqlspec.core.cache import CachedQuery
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.driver import (
    AsyncCachedStatementExecutor,
    BaseAsyncExceptionHandler,
    BaseSyncExceptionHandler,
    ExecutionResult,
    SyncCachedStatementExecutor,
)
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import cache_hit_hooks_unchanged, run_cached_execution
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.observability import ObservabilityRuntime, StatementEvent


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
