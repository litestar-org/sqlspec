"""Unit tests for the ADBC compiled cache-hit executor."""

import gc
from collections.abc import Generator
from typing import Any, cast

import pytest

import sqlspec.core._pipeline as pipeline_module
import sqlspec.core.cache as cache_module
from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
from sqlspec.adapters.adbc.core import apply_driver_features, execute_cache_hit, get_statement_config
from sqlspec.core.cache import CachedQuery, clear_all_caches
from sqlspec.exceptions import DataError, UniqueViolationError
from sqlspec.utils.correlation import CorrelationContext
from tests.conftest import requires_interpreted


class _Cursor:
    def __init__(self, rows: "list[Any]", error: "BaseException | None" = None) -> None:
        self.rows = rows
        self.error = error
        self.description: list[tuple[str, Any]] = [("ID", None), ("NAME", None)]
        self.rowcount = 4
        self.executed: list[tuple[Any, ...]] = []
        self.closed = False

    def execute(self, *args: Any) -> None:
        self.executed.append(args)
        if self.error is not None:
            raise self.error

    def fetchall(self) -> "list[Any]":
        return self.rows

    def close(self) -> None:
        self.closed = True


class _Connection:
    def __init__(self, cursor: _Cursor) -> None:
        self.cursor_obj = cursor
        self.cursor_kwargs: list[dict[str, Any]] = []

    def cursor(self, **kwargs: Any) -> _Cursor:
        self.cursor_kwargs.append(kwargs)
        return self.cursor_obj


@pytest.fixture
def session() -> "Generator[AdbcDriver, None, None]":
    pytest.importorskip("adbc_driver_sqlite")
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE cache_hit_items (id TEXT PRIMARY KEY, name TEXT)")
        yield driver


def _executor_calls(session: AdbcDriver, monkeypatch: pytest.MonkeyPatch) -> "list[Any]":
    outcomes: list[Any] = []

    def recording_executor(*args: Any) -> Any:
        result = execute_cache_hit(*args)
        outcomes.append(result)
        return result

    monkeypatch.setattr(session, "_cache_hit_executor", recording_executor)
    return outcomes


def _cached(session: AdbcDriver, statement: str) -> CachedQuery:
    cached = session._stmt_cache.get(statement)
    assert isinstance(cached, CachedQuery)
    return cached


def test_cache_hit_select_returns_rows(session: AdbcDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    outcomes = _executor_calls(session, monkeypatch)
    session.execute("INSERT INTO cache_hit_items (id, name) VALUES ('1', 'a'), ('2', 'b')")
    statement = "SELECT id, name FROM cache_hit_items WHERE id >= ? ORDER BY id"

    session.execute(statement, ("1",))
    result = session.execute(statement, ("2",))
    empty = session.execute(statement, ("9",))

    assert result.get_data() == [{"id": "2", "name": "b"}]
    assert result.column_names == ["id", "name"]
    assert result.rows_affected == 1
    assert result.statement.sql == statement
    assert empty.get_data() == []
    assert empty.column_names == ["id", "name"]
    assert outcomes == [result, empty]


def test_cache_hit_dml_returns_cursor_rowcount(session: AdbcDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    outcomes = _executor_calls(session, monkeypatch)
    statement = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"

    session.execute(statement, ("1", "a"))
    result = session.execute(statement, ("2", "b"))

    assert outcomes == [result]
    assert result.operation_type == "INSERT"
    assert result.rows_affected == -1
    assert session.select_value("SELECT count(*) FROM cache_hit_items") == 2


def test_cache_hit_maps_adbc_errors(session: AdbcDriver) -> None:
    statement = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"
    session.execute(statement, ("1", "a"))

    with pytest.raises(UniqueViolationError):
        session.execute(statement, ("1", "b"))


def test_cache_hit_reports_arrow_conversion_failures_as_data_errors(session: AdbcDriver) -> None:
    pa = pytest.importorskip("pyarrow")
    statement = "SELECT id, name FROM cache_hit_items WHERE id = ?"
    session.execute(statement, ("1",))
    cursor = _Cursor([], error=pa.ArrowInvalid("bad value"))

    with pytest.raises(DataError, match="could not convert a parameter or result value: bad value"):
        execute_cache_hit(
            _Connection(cursor),
            statement,
            ("1",),
            _cached(session, statement),
            session.statement_config,
            ("sqlite", {}, {}),
        )
    assert cursor.closed is True


def test_cache_hit_leaves_unmapped_errors_unchanged(session: AdbcDriver) -> None:
    statement = "SELECT id, name FROM cache_hit_items WHERE id = ?"
    session.execute(statement, ("1",))
    cursor = _Cursor([], error=RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        execute_cache_hit(
            _Connection(cursor),
            statement,
            ("1",),
            _cached(session, statement),
            session.statement_config,
            ("sqlite", {}, {}),
        )
    assert cursor.closed is True


def test_cache_hit_declines_parameterized_db2_non_queries(session: AdbcDriver) -> None:
    statement = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"
    session.execute(statement, ("1", "a"))
    connection = _Connection(_Cursor([]))

    result = execute_cache_hit(
        connection, statement, ("2", "b"), _cached(session, statement), session.statement_config, ("db2", {}, {})
    )

    assert result is None
    assert connection.cursor_kwargs == []


def test_cache_hit_normalizes_column_names_from_driver_features(session: AdbcDriver) -> None:
    statement = "SELECT id, name FROM cache_hit_items WHERE id = ?"
    session.execute(statement, ("1",))
    cursor = _Cursor([("1", "a")])

    result = execute_cache_hit(
        _Connection(cursor),
        statement,
        ("1",),
        _cached(session, statement),
        session.statement_config,
        ("db2", {"enable_lowercase_column_names": True}, {}),
    )

    assert result is not None
    assert result.column_names == ["id", "name"]
    assert result.get_data() == [{"id": "1", "name": "a"}]
    assert cursor.executed == [(statement, ("1",))]
    assert cursor.closed is True


def test_cache_hit_tags_snowflake_cursors_with_query_tag_and_correlation(session: AdbcDriver) -> None:
    statement = "SELECT id, name FROM cache_hit_items"
    session.execute(statement)
    connection = _Connection(_Cursor([("1", "a")]))
    state: tuple[str, dict[str, Any], dict[int, Any]] = ("snowflake", {"query_tag": " etl "}, {})

    with CorrelationContext.context("req-1"):
        result = execute_cache_hit(
            connection, statement, (), _cached(session, statement), session.statement_config, state
        )
    execute_cache_hit(connection, statement, (), _cached(session, statement), session.statement_config, state)

    assert result is not None
    assert result.rows_affected == 1
    assert connection.cursor_obj.executed == [(statement,), (statement,)]
    assert connection.cursor_kwargs == [
        {"adbc_stmt_kwargs": {"adbc.snowflake.statement.query_tag": "etl:req-1"}},
        {"adbc_stmt_kwargs": {"adbc.snowflake.statement.query_tag": "etl"}},
    ]


def test_adbc_repeated_sessions_share_cache_holder_and_pipeline() -> None:
    """Repeated AdbcConfig.provide_session calls reuse one StatementCacheHolder and one _StatementPipeline."""
    pytest.importorskip("adbc_driver_sqlite")
    clear_all_caches()
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    expected_holder = config.driver_features["_statement_cache_holder"]

    with config.provide_session() as driver_a:
        assert driver_a.statement_config is config.statement_config
        assert driver_a._cache_holder is expected_holder
        assert driver_a.select_value("SELECT 1") == 1

    with config.provide_session() as driver_b:
        assert driver_b.statement_config is config.statement_config
        assert driver_b._cache_holder is expected_holder
        assert driver_b.select_value("SELECT 1") == 1
        assert driver_b._cache_holder.query_cache.get_stats().hits >= 1

    assert len(pipeline_module._PIPELINE_REGISTRY._pipelines) == 1


def test_adbc_ephemeral_configs_release_holders_and_share_one_pipeline() -> None:
    """Short-lived AdbcConfig instances release cache holders on GC while sharing one pipeline."""
    pytest.importorskip("adbc_driver_sqlite")
    clear_all_caches()
    gc.collect()
    baseline_holders = len(cache_module._statement_cache_holders)

    def _run_ephemeral() -> None:
        cfg = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
        with cfg.provide_session() as driver:
            assert driver.select_value("SELECT 1") == 1

    for _ in range(3):
        _run_ephemeral()

    gc.collect()
    assert len(cache_module._statement_cache_holders) == baseline_holders
    assert len(pipeline_module._PIPELINE_REGISTRY._pipelines) == 1


def test_adbc_derive_pool_refreshes_statement_cache_holder() -> None:
    """AdbcConfig.derive_pool attaches a StatementCacheHolder bound to derived.statement_config."""
    pytest.importorskip("adbc_driver_sqlite")
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    derived = config.derive_pool(connection_config_overrides={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    holder = derived.driver_features.get("_statement_cache_holder")

    assert isinstance(holder, cache_module.StatementCacheHolder)
    assert holder.statement_config is derived.statement_config


class _InfoConnection:
    def __init__(self, vendor_name: str) -> None:
        self._vendor_name = vendor_name

    def adbc_get_info(self) -> "dict[str, str]":
        return {"vendor_name": self._vendor_name}


def test_adbc_driver_preserves_mssql_tsql_holder_and_standalone_defaults() -> None:
    """MSSQL tsql sessions reuse the config holder while standalone drivers still populate defaults."""
    mssql_cfg, mssql_features = apply_driver_features(get_statement_config("mssql"), {})
    mssql_holder = cache_module.StatementCacheHolder(mssql_cfg)
    session_features = {**mssql_features, "_statement_cache_holder": mssql_holder}
    mssql_conn = _InfoConnection("Microsoft SQL Server")

    reused_driver = AdbcDriver(cast("Any", mssql_conn), statement_config=mssql_cfg, driver_features=session_features)
    assert reused_driver.statement_config is mssql_cfg
    assert reused_driver._cache_holder is mssql_holder

    snowflake_conn = _InfoConnection("Snowflake")
    standalone_driver = AdbcDriver(cast("Any", snowflake_conn), dialect="snowflake")
    assert standalone_driver.driver_features["enable_lowercase_column_names"] is True
    assert "json_serializer" in standalone_driver.driver_features


def test_cache_hit_executors_handle_guards_count_streams_and_postgres_rollback(session: AdbcDriver) -> None:
    """Cache-hit executors enforce guards, consume Count streams, and populate column_types."""
    select_sql = "SELECT id, name FROM cache_hit_items WHERE id = ?"
    session.execute(select_sql, ("1",))
    select_cached = _cached(session, select_sql)

    assert (
        execute_cache_hit(
            _Connection(_Cursor([])),
            select_sql,
            ("1",),
            select_cached,
            session.statement_config,
            ("duckdb", {"enable_statement_profiling": True}, {}),
        )
        is None
    )
    assert (
        execute_cache_hit(
            _Connection(_Cursor([])),
            select_sql,
            ("1",),
            select_cached,
            session.statement_config,
            ("sqlite", {"enable_strict_type_coercion": True}, {}),
        )
        is None
    )

    cast_cached = CachedQuery(
        compiled_sql=select_cached.compiled_sql,
        parameter_profile=select_cached.parameter_profile,
        input_named_parameters=select_cached.input_named_parameters,
        applied_wrap_types=select_cached.applied_wrap_types,
        operation_type=select_cached.operation_type,
        operation_profile=select_cached.operation_profile,
        processed_state=select_cached.processed_state,
        param_count=select_cached.param_count,
        parameter_casts={1: "jsonb"},
    )
    assert (
        execute_cache_hit(
            _Connection(_Cursor([])),
            select_sql,
            ('{"a": 1}',),
            cast_cached,
            session.statement_config,
            ("postgres", {"enable_cast_detection": True}, {}),
        )
        is None
    )

    insert_sql = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"
    session.execute(insert_sql, ("10", "x"))
    insert_cached = _cached(session, insert_sql)
    count_cursor = _Cursor([(3,)])
    count_cursor.rowcount = -1
    count_cursor.description = [("Count", None)]
    count_result = execute_cache_hit(
        _Connection(count_cursor), insert_sql, ("11", "y"), insert_cached, session.statement_config, ("duckdb", {}, {})
    )
    assert count_result is not None
    assert count_result.rows_affected == 3

    typed_cursor = _Cursor([("1", "a")])
    typed_cursor.description = [("ID", "int64"), ("NAME", "string")]
    typed_result = execute_cache_hit(
        _Connection(typed_cursor), select_sql, ("1",), select_cached, session.statement_config, ("sqlite", {}, {})
    )
    assert typed_result is not None
    assert typed_result.metadata == {"column_types": {"ID": "int64", "NAME": "string"}}


@pytest.mark.parametrize(
    ("executor_name", "sql", "params"),
    [
        pytest.param("execute_cache_hit", "SELECT id, name FROM cache_hit_items WHERE id = ?", ("1",), id="select"),
        pytest.param("execute_raw_select_hit", "SELECT id, name FROM cache_hit_items WHERE id = ?", ("1",), id="raw"),
        pytest.param(
            "execute_many_cache_hit", "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", [("1", "a")], id="many"
        ),
    ],
)
def test_cache_hit_executors_rollback_postgres_on_error(
    session: AdbcDriver, executor_name: str, sql: str, params: Any
) -> None:
    """Cache-hit executors roll back Postgres connections when statement execution raises."""
    from sqlspec.adapters.adbc import core as adbc_core

    if sql.startswith("SELECT"):
        session.execute(sql, ("1",))
    else:
        session.execute(sql, ("10", "x"))
    cached = _cached(session, sql)
    rolled_back: list[str] = []
    failing_cursor = _Cursor([], error=RuntimeError("boom"))
    setattr(failing_cursor, "connection", type("_Conn", (), {"rollback": lambda _self: rolled_back.append("rb")})())

    executor = getattr(adbc_core, executor_name)
    if executor_name == "execute_many_cache_hit":
        assert (
            executor(_Connection(failing_cursor), sql, params, cached, session.statement_config, ("postgres", {}, {}))
            is None
        )
        assert rolled_back == []
        return

    with pytest.raises(RuntimeError, match="boom"):
        executor(_Connection(failing_cursor), sql, params, cached, session.statement_config, ("postgres", {}, {}))
    assert rolled_back == ["rb"]


@pytest.mark.parametrize(
    ("executor_name", "sql", "params", "dialect"),
    [
        pytest.param(
            "execute_cache_hit", "SELECT id, name FROM cache_hit_items WHERE id = ?", ("1",), "postgres", id="select"
        ),
        pytest.param(
            "execute_raw_select_hit", "SELECT id, name FROM cache_hit_items WHERE id = ?", ("1",), "postgres", id="raw"
        ),
        pytest.param(
            "execute_many_cache_hit",
            "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)",
            [("1", "a")],
            "sqlite",
            id="many",
            marks=requires_interpreted,
        ),
    ],
)
def test_cache_hit_executors_rollback_before_cursor_close(
    session: AdbcDriver, monkeypatch: pytest.MonkeyPatch, executor_name: str, sql: str, params: Any, dialect: str
) -> None:
    """Cache-hit executors call handle_postgres_rollback before closing the cursor on error."""
    from sqlspec.adapters.adbc import core as adbc_core

    if sql.startswith("SELECT"):
        session.execute(sql, ("1",))
    else:
        session.execute(sql, ("20", "y"))
    cached = _cached(session, sql)
    events: list[str] = []

    class _OrderedCursor(_Cursor):
        def executemany(self, *args: Any) -> None:
            self.executed.append(args)
            if self.error is not None:
                raise self.error

        def close(self) -> None:
            events.append("close")
            super().close()

    cursor = _OrderedCursor([], error=RuntimeError("boom"))
    setattr(
        cursor,
        "connection",
        type("_Conn", (), {"rollback": lambda _self: events.append(f"rollback:closed={cursor.closed}")})(),
    )
    if executor_name == "execute_many_cache_hit":
        monkeypatch.setattr(
            adbc_core,
            "handle_postgres_rollback",
            lambda _dialect, cur, _logger=None: events.append(f"rollback:closed={cur.closed}"),
        )
    executor = getattr(adbc_core, executor_name)

    with pytest.raises(RuntimeError, match="boom"):
        executor(_Connection(cursor), sql, params, cached, session.statement_config, (dialect, {}, {}))

    assert events == ["rollback:closed=False", "close"]
