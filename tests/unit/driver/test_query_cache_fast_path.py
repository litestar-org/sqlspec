"""Tests for SQL query caching functionality."""

import gc
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from datetime import date
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlglot import parse_one

from sqlspec import ObservabilityConfig
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.base import SQLSpec
from sqlspec.config import LifecycleConfig
from sqlspec.core import (
    SQL,
    OperationProfile,
    OperationType,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
    TypedParameter,
)
from sqlspec.core.cache import CachedQuery
from sqlspec.core.parameters._declared import ParameterDeclaration
from sqlspec.core.parameters._processor import type_coercion_fallbacks
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import _callable_cache_key, _check_declared_parameters
from sqlspec.driver._sync import SyncDriverAdapterBase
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
