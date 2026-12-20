"""Unit tests for execute_script behavior in driver base classes."""

import asyncio
import inspect
import sqlite3
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncpg.core import default_statement_config as asyncpg_statement_config
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.oracledb.core import default_statement_config as oracle_statement_config
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.adapters.sqlite.core import default_statement_config
from sqlspec.config import LifecycleConfig
from sqlspec.core import SQL
from sqlspec.driver import SyncDriverAdapterBase
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler, BaseSyncExceptionHandler
from sqlspec.exceptions import IntegrityError, SQLSpecError
from sqlspec.observability import (
    ObservabilityConfig,
    ObservabilityRuntime,
    RedactionConfig,
    SamplingConfig,
    StatementEvent,
)
from tests.conftest import requires_patchable_internals
from tests.unit.conftest import FixtureAiosqliteDriver, FixtureSqliteDriver


@pytest.fixture
def real_sqlite_session() -> Generator[SqliteDriver, None, None]:
    """Provide a real in-memory SQLite session seeded with a users table."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            session.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
            session.commit()
            yield session
    finally:
        config.close_pool()


@pytest.fixture
async def real_aiosqlite_session() -> AsyncGenerator[Any, None]:
    """Provide a real in-memory aiosqlite session seeded with a users table."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            await session.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
            await session.commit()
            yield session
    finally:
        await config.close_pool()


def test_as_script_embeds_parameters_statically() -> None:
    """as_script() should force static parameter embedding regardless of the adapter default."""
    assert default_statement_config.parameter_config.needs_static_script_compilation is False

    sql = SQL(
        "INSERT INTO t (a) VALUES (:a); INSERT INTO t (a) VALUES (:a)", a=5, statement_config=default_statement_config
    ).as_script()
    compiled_sql, params = sql.compile()

    assert params is None
    assert ":a" not in compiled_sql
    assert "5" in compiled_sql


def test_as_script_embeds_distinct_qmark_values_across_statements() -> None:
    """A flat script-wide payload embeds each qmark occurrence and leaves no driver parameters."""
    statement = SQL(
        "INSERT INTO t (name, value) VALUES (?, ?); "
        "INSERT INTO t (name, value) VALUES (?, ?); "
        "UPDATE t SET value = ? WHERE name = ?",
        ("embed-one", 10, "embed-two", 20, 99, "embed-two"),
        statement_config=default_statement_config,
    ).as_script()

    compiled_sql, parameters = statement.compile()

    assert parameters is None
    assert "?" not in compiled_sql
    assert "VALUES ('embed-one', 10)" in compiled_sql
    assert "VALUES ('embed-two', 20)" in compiled_sql
    assert "SET value = 99 WHERE name = 'embed-two'" in compiled_sql


def test_sync_execute_script_tracks_all_successful_statements(real_sqlite_session: SqliteDriver) -> None:
    """Sync execute_script should report all statements as successful."""
    result = real_sqlite_session.execute_script("SELECT * FROM users; SELECT * FROM users; SELECT * FROM users;")
    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert result.is_success() is True


def test_sync_execute_script_with_parameters_runs_every_statement(real_sqlite_session: SqliteDriver) -> None:
    """A parameterized multi-statement script embeds its params and lands every row."""
    result = real_sqlite_session.execute_script(
        "INSERT INTO users (name) VALUES (:n); INSERT INTO users (name) VALUES (:n)", n="scripted"
    )
    assert result.successful_statements == 2

    inserted = real_sqlite_session.execute("SELECT COUNT(*) FROM users WHERE name = :n", n="scripted").data
    assert inserted[0][0] == 2


async def test_async_execute_script_with_parameters_runs_every_statement(real_aiosqlite_session: Any) -> None:
    """A parameterized multi-statement script embeds its params and lands every row on async drivers."""
    result = await real_aiosqlite_session.execute_script(
        "INSERT INTO users (name) VALUES (:n); INSERT INTO users (name) VALUES (:n)", n="scripted"
    )
    assert result.successful_statements == 2

    inserted = (await real_aiosqlite_session.execute("SELECT COUNT(*) FROM users WHERE name = :n", n="scripted")).data
    assert inserted[0][0] == 2


async def test_async_execute_script_tracks_all_successful_statements(real_aiosqlite_session: Any) -> None:
    """Async execute_script should report all statements as successful."""
    result = await real_aiosqlite_session.execute_script(
        "SELECT * FROM users; SELECT * FROM users; SELECT * FROM users;"
    )
    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert result.is_success() is True


def test_dispatch_script_no_double_prepare_dispatch_execute_script_prepares_parameters_once(
    sqlite_sync_driver: Any, monkeypatch: Any
) -> None:
    calls = 0
    original_prepare = sqlite_sync_driver.prepare_driver_parameters

    def counted_prepare_driver_parameters(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return original_prepare(*args, **kwargs)

    monkeypatch.setattr(sqlite_sync_driver, "prepare_driver_parameters", counted_prepare_driver_parameters)
    result = sqlite_sync_driver.execute_script("SELECT 1; SELECT 2; SELECT 3;")
    assert calls == 1
    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert result.is_success() is True


def test_dispatch_script_no_double_prepare_sub_statement_returns_processed_cache_direct_sql(
    real_sqlite_session: SqliteDriver,
) -> None:
    sub_statement = real_sqlite_session._sub_statement("SELECT ?", (1,))
    assert isinstance(sub_statement, SQL)
    assert sub_statement.is_processed is True
    assert getattr(sub_statement, "_is_cache_direct") is True
    assert sub_statement.get_processed_state().execution_parameters == (1,)


def test_dispatch_execute_script_releases_sub_statement_when_statement_fails(
    sqlite_sync_driver: Any, monkeypatch: Any
) -> None:
    released: list[SQL] = []
    original_release = sqlite_sync_driver._release_pooled_statement

    def track_release(stmt: SQL) -> None:
        released.append(stmt)
        original_release(stmt)

    def failing_dispatch_execute(self: Any, cursor: Any, statement: SQL) -> Any:
        if "FAIL_HERE" in statement.raw_sql:
            raise RuntimeError("boom")
        return None

    monkeypatch.setattr(sqlite_sync_driver, "_release_pooled_statement", track_release)
    monkeypatch.setattr(type(sqlite_sync_driver), "dispatch_execute", failing_dispatch_execute)
    script_stmt = sqlite_sync_driver.prepare_statement(SQL("SELECT 1; SELECT 'FAIL_HERE';")).as_script()
    try:
        SyncDriverAdapterBase.dispatch_execute_script(sqlite_sync_driver, None, script_stmt)
    except RuntimeError:
        pass
    assert len(released) == 2


def test_sync_execute_script_redacts_literals_when_mask_parameters_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync execute_script redacts embedded parameter literals across spans, lifecycle, and observers."""
    events: list[StatementEvent] = []
    starts: list[dict[str, Any]] = []
    span_sqls: list[str] = []

    orig_start_span = ObservabilityRuntime.start_query_span

    def spy_start_span(self: ObservabilityRuntime, sql: str, *args: Any, **kwargs: Any) -> Any:
        span_sqls.append(sql)
        return orig_start_span(self, sql, *args, **kwargs)

    monkeypatch.setattr(ObservabilityRuntime, "start_query_span", spy_start_span)

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "script_redact_sync.sqlite")},
        observability_config=ObservabilityConfig(
            statement_observers=(events.append,),
            redaction=RedactionConfig(mask_parameters=True, mask_literals=False),
            lifecycle=LifecycleConfig(on_query_start=[starts.append]),
        ),
    )
    secret = "top-secret-token-sync"
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE items (name TEXT)")
            events.clear()
            starts.clear()
            span_sqls.clear()
            session.execute_script(
                "INSERT INTO items (name) VALUES (:secret); SELECT name FROM items WHERE name = :secret", secret=secret
            )
    finally:
        config.close_pool()

    assert events
    assert all(secret not in event.sql for event in events)
    assert starts
    assert all(secret not in str(ctx.get("sql", "")) for ctx in starts)
    assert span_sqls
    assert all(secret not in sql_text for sql_text in span_sqls)


async def test_async_execute_script_redacts_literals_when_mask_parameters_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async execute_script redacts embedded parameter literals across spans, lifecycle, and observers."""
    events: list[StatementEvent] = []
    starts: list[dict[str, Any]] = []
    span_sqls: list[str] = []

    orig_start_span = ObservabilityRuntime.start_query_span

    def spy_start_span(self: ObservabilityRuntime, sql: str, *args: Any, **kwargs: Any) -> Any:
        span_sqls.append(sql)
        return orig_start_span(self, sql, *args, **kwargs)

    monkeypatch.setattr(ObservabilityRuntime, "start_query_span", spy_start_span)

    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "script_redact_async.sqlite")},
        observability_config=ObservabilityConfig(
            statement_observers=(events.append,),
            redaction=RedactionConfig(mask_parameters=True, mask_literals=False),
            lifecycle=LifecycleConfig(on_query_start=[starts.append]),
        ),
    )
    secret = "top-secret-token-async"
    try:
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE items (name TEXT)")
            events.clear()
            starts.clear()
            span_sqls.clear()
            await session.execute_script(
                "INSERT INTO items (name) VALUES (:secret); SELECT name FROM items WHERE name = :secret", secret=secret
            )
    finally:
        await config.close_pool()

    assert events
    assert all(secret not in event.sql for event in events)
    assert starts
    assert all(secret not in str(ctx.get("sql", "")) for ctx in starts)
    assert span_sqls
    assert all(secret not in sql_text for sql_text in span_sqls)


def test_sync_execute_with_observability_emits_error_event_under_zero_sample_rate(tmp_path: Path) -> None:
    """Sync driver emits an error statement event when force_sample_on_error is enabled."""
    events: list[StatementEvent] = []
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "err_obs_sync.sqlite")},
        observability_config=ObservabilityConfig(
            statement_observers=(events.append,), sampling=SamplingConfig(sample_rate=0.0, force_sample_on_error=True)
        ),
    )
    try:
        with config.provide_session() as session, pytest.raises(SQLSpecError):
            session.execute("SELECT * FROM missing_table_sync_err")
    finally:
        config.close_pool()

    assert len(events) == 1
    assert events[0].rows_affected is None
    assert events[0].duration_s >= 0.0
    assert events[0].sql == "SELECT * FROM missing_table_sync_err"


async def test_async_execute_with_observability_emits_error_event_under_zero_sample_rate(tmp_path: Path) -> None:
    """Async driver emits an error statement event when force_sample_on_error is enabled."""
    events: list[StatementEvent] = []
    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "err_obs_async.sqlite")},
        observability_config=ObservabilityConfig(
            statement_observers=(events.append,), sampling=SamplingConfig(sample_rate=0.0, force_sample_on_error=True)
        ),
    )
    try:
        async with config.provide_session() as session:
            with pytest.raises(SQLSpecError):
                await session.execute("SELECT * FROM missing_table_async_err")
    finally:
        await config.close_pool()

    assert len(events) == 1
    assert events[0].rows_affected is None
    assert events[0].duration_s >= 0.0
    assert events[0].sql == "SELECT * FROM missing_table_async_err"


class _Status(StrEnum):
    ACTIVE = "active"


async def _run(result: Any) -> Any:
    return await result if inspect.isawaitable(result) else result


@pytest.fixture(params=["sync", "async"])
async def script_driver(
    request: pytest.FixtureRequest, real_sqlite_session: SqliteDriver, real_aiosqlite_session: Any
) -> Any:
    return real_sqlite_session if request.param == "sync" else real_aiosqlite_session


async def _rows(driver: Any, sql: str, *parameters: Any) -> "list[Any]":
    result = await _run(driver.execute(sql, *parameters))
    return cast("list[Any]", result.get_data())


async def test_script_binds_named_parameters_per_statement(script_driver: Any) -> None:
    first = "x'; DROP TABLE t; --"
    second = "y\\z"
    await _run(
        script_driver.execute_script(
            "CREATE TABLE t(a TEXT, b TEXT); INSERT INTO t VALUES (:a, :b); INSERT INTO t VALUES (:b, :a)",
            a=first,
            b=second,
        )
    )

    assert await _rows(script_driver, "SELECT a, b FROM t ORDER BY rowid") == [
        {"a": first, "b": second},
        {"a": second, "b": first},
    ]


async def test_script_binds_qmark_parameters_in_order(script_driver: Any) -> None:
    result = await _run(
        script_driver.execute_script(
            "CREATE TABLE t(v INT); INSERT INTO t VALUES (?); INSERT INTO t VALUES (?)", (1, 2)
        )
    )

    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert await _rows(script_driver, "SELECT v FROM t ORDER BY rowid") == [{"v": 1}, {"v": 2}]


async def test_script_binds_str_enum_value(script_driver: Any) -> None:
    await _run(script_driver.execute_script("CREATE TABLE t(s TEXT); INSERT INTO t VALUES (:s)", s=_Status.ACTIVE))

    assert await _rows(script_driver, "SELECT s FROM t") == [{"s": "active"}]


async def test_script_inlines_ddl_placeholders(script_driver: Any) -> None:
    await _run(script_driver.execute_script("CREATE TABLE t (a INT DEFAULT :d); INSERT INTO t DEFAULT VALUES", d=5))

    assert await _rows(script_driver, "SELECT a FROM t") == [{"a": 5}]


async def test_script_inlines_pragma_placeholders(script_driver: Any) -> None:
    await _run(script_driver.execute_script("PRAGMA user_version = :v", v=7))

    assert await _rows(script_driver, "PRAGMA user_version") == [{"user_version": 7}]


def test_script_renumbers_numeric_parameters_on_duckdb() -> None:
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.execute_script(
                "CREATE TABLE t(v INT); INSERT INTO t VALUES ($1); INSERT INTO t VALUES ($2)", (10, 20)
            )
            assert session.select("SELECT v FROM t ORDER BY v") == [{"v": 10}, {"v": 20}]
    finally:
        config.close_pool()


def test_script_inlines_set_placeholders_on_duckdb() -> None:
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.execute_script("SET threads = :n", n=2)
            assert session.select_value("SELECT current_setting('threads')") == 2
    finally:
        config.close_pool()


def _asyncpg_script_driver(real_sqlite_session: SqliteDriver) -> SqliteDriver:
    return SqliteDriver(real_sqlite_session.connection, statement_config=asyncpg_statement_config)


@pytest.mark.parametrize(
    ("script", "parameters"),
    [
        ("SET search_path = :s", {"s": "public"}),
        ("DO $$BEGIN PERFORM :x; END$$", {"x": 1}),
        ("NOTIFY chan, :p", {"p": "payload"}),
        ("COPY t FROM :f", {"f": "/tmp/file.csv"}),
        ("VACUUM (ANALYZE) :t", {"t": "users"}),
        ("BEGIN; SELECT :v", {"v": 1}),
    ],
    ids=["set", "do", "notify", "copy", "vacuum", "begin"],
)
def test_script_inlines_non_dml_statements(
    real_sqlite_session: SqliteDriver, script: str, parameters: "dict[str, Any]"
) -> None:
    driver = _asyncpg_script_driver(real_sqlite_session)
    statement = SQL(script, statement_config=asyncpg_statement_config, **parameters).as_script()

    pieces = driver._bound_script_statements(statement) or []

    keywords = [piece.raw_sql.split()[0].upper() for piece in pieces]
    assert keywords
    assert [bool(piece.compile()[1]) for piece in pieces] == [keyword == "SELECT" for keyword in keywords]


def test_script_binds_dml_statements_on_postgres_profile(real_sqlite_session: SqliteDriver) -> None:
    driver = _asyncpg_script_driver(real_sqlite_session)
    statement = SQL(
        "INSERT INTO t VALUES (:v); SET search_path = :s", statement_config=asyncpg_statement_config, v=1, s="public"
    ).as_script()

    pieces = driver._bound_script_statements(statement) or []

    assert [piece.statement_config.parameter_config.needs_static_script_compilation for piece in pieces] == [
        False,
        True,
    ]
    assert list(pieces[0].compile()[1]) == [1]


def test_script_oracle_begin_block_binds(real_sqlite_session: SqliteDriver) -> None:
    driver = SqliteDriver(real_sqlite_session.connection, statement_config=oracle_statement_config)
    statement = SQL("BEGIN INSERT INTO t VALUES (:v); END;", statement_config=oracle_statement_config, v=1).as_script()

    pieces = driver._bound_script_statements(statement) or []

    assert [piece.statement_config.parameter_config.needs_static_script_compilation for piece in pieces] == [False]


def test_script_missing_named_parameter_raises(real_sqlite_session: SqliteDriver) -> None:
    with pytest.raises(SQLSpecError, match="which was not supplied"):
        real_sqlite_session.execute_script(
            "CREATE TABLE t(a); INSERT INTO t VALUES (:a); INSERT INTO t VALUES (:b)", a=1
        )


def test_script_extra_positional_parameters_raise(real_sqlite_session: SqliteDriver) -> None:
    with pytest.raises(SQLSpecError, match="more parameters"):
        real_sqlite_session.execute_script("CREATE TABLE t(a); INSERT INTO t VALUES (?)", (1, 2))


def test_script_without_parameters_uses_existing_path(real_sqlite_session: SqliteDriver) -> None:
    statement = SQL("SELECT 1; SELECT 2", statement_config=real_sqlite_session.statement_config).as_script()

    assert real_sqlite_session._bound_script_statements(statement) is None
    assert real_sqlite_session.execute_script("SELECT 1; SELECT 2").total_statements == 2


def test_script_dml_events_carry_bound_parameters(tmp_path: Path) -> None:
    """DML statements in a script reach observers with placeholders and bound values, not inlined text."""
    events: list[StatementEvent] = []
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "script_bound.sqlite")},
        observability_config=ObservabilityConfig(statement_observers=(events.append,)),
    )
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE t (v TEXT)")
            events.clear()
            session.execute_script("INSERT INTO t VALUES (:v); CREATE INDEX i ON t (v)", v="needle")
    finally:
        config.close_pool()

    insert_events = [event for event in events if event.sql.startswith("INSERT") and "CREATE" not in event.sql]
    assert len(insert_events) == 1
    assert "needle" not in insert_events[0].sql
    assert insert_events[0].parameters == {"v": "needle"}


@asynccontextmanager
async def _open_driver_session(
    mode: str, database: str, *, observability_config: ObservabilityConfig | None = None
) -> "AsyncGenerator[Any, None]":
    if mode == "sync":
        config = SqliteConfig(connection_config={"database": database}, observability_config=observability_config)
        try:
            with config.provide_session() as session:
                yield session
        finally:
            config.close_pool()
    else:
        async_config = AiosqliteConfig(
            connection_config={"database": database}, observability_config=observability_config
        )
        try:
            async with async_config.provide_session() as session:
                yield session
        finally:
            await async_config.close_pool()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("bound", [False, True], ids=["unbound", "bound"])
async def test_script_bound_and_unbound_emit_ordinals_and_counts(tmp_path: Path, mode: str, bound: bool) -> None:
    """Bound and unbound multi-statement scripts execute through the unified helper and emit ordinals."""
    events: list[StatementEvent] = []
    db_path = str(tmp_path / f"script_unified_{mode}_{bound}.sqlite")
    obs = ObservabilityConfig(statement_observers=(events.append,))
    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        await _run(session.execute("CREATE TABLE items (name TEXT)"))
        events.clear()
        if bound:
            result = await _run(
                session.execute_script(
                    "INSERT INTO items (name) VALUES (:a); "
                    "INSERT INTO items (name) VALUES (:b); "
                    "UPDATE items SET name = :c WHERE name = :a",
                    a="alpha",
                    b="beta",
                    c="gamma",
                )
            )
        else:
            result = await _run(
                session.execute_script(
                    "INSERT INTO items (name) VALUES ('alpha'); "
                    "INSERT INTO items (name) VALUES ('beta'); "
                    "UPDATE items SET name = 'gamma' WHERE name = 'alpha'"
                )
            )
        rows = await _rows(session, "SELECT name FROM items ORDER BY rowid")

    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert rows == [{"name": "gamma"}, {"name": "beta"}]
    sub_events = [event for event in events if event.script_ordinal is not None]
    assert [(event.script_ordinal, event.script_statement_count) for event in sub_events] == [(0, 3), (1, 3), (2, 3)]
    if bound:
        assert sub_events[0].parameters == {"a": "alpha"}
        assert "alpha" not in sub_events[0].sql
        assert sub_events[1].parameters == {"b": "beta"}
        assert sub_events[2].parameters == {"c": "gamma", "a": "alpha"}
    else:
        assert all(not event.parameters for event in sub_events)
        assert "alpha" in sub_events[0].sql


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
async def test_driver_happy_path_skips_exception_handler_allocation(
    tmp_path: Path, mode: str, observed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Happy-path uncached and cached execution avoids handle_database_exceptions allocation."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,)) if observed else None
    db_path = str(tmp_path / f"zero_alloc_happy_{mode}_{observed}.sqlite")
    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        handler_calls = 0
        driver_cls = type(session)
        original_handler = driver_cls.handle_database_exceptions

        def counting_handler(self: Any) -> Any:
            nonlocal handler_calls
            handler_calls += 1
            return original_handler(self)

        monkeypatch.setattr(driver_cls, "handle_database_exceptions", counting_handler)
        first = await _run(session.execute("SELECT 1"))
        second = await _run(session.execute("SELECT 1"))
        third = await _run(session.execute("SELECT ?", (42,)))
        fourth = await _run(session.execute("SELECT ?", (43,)))
        fifth = await _run(session.execute("SELECT :v", v=99))
        sixth = await _run(session.execute("SELECT :v", v=100))

    assert first.scalar() == 1
    assert second.scalar() == 1
    assert third.scalar() == 42
    assert fourth.scalar() == 43
    assert fifth.scalar() == 99
    assert sixth.scalar() == 100
    assert handler_calls == 0
    if observed:
        assert len(events) == 6


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
async def test_driver_failure_maps_dbapi_exception_and_chains_cause(
    tmp_path: Path, mode: str, observed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Failing queries allocate the exception handler on demand and chain the DBAPI cause."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,)) if observed else None
    db_path = str(tmp_path / f"err_map_{mode}_{observed}.sqlite")
    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        await _run(session.execute("CREATE TABLE uniq_items (id INT PRIMARY KEY)"))
        await _run(session.execute("INSERT INTO uniq_items (id) VALUES (:id)", id=1))
        handler_calls = 0
        driver_cls = type(session)
        original_handler = driver_cls.handle_database_exceptions

        def counting_handler(self: Any) -> Any:
            nonlocal handler_calls
            handler_calls += 1
            return original_handler(self)

        monkeypatch.setattr(driver_cls, "handle_database_exceptions", counting_handler)
        with pytest.raises(SQLSpecError) as missing_exc:
            await _run(session.execute("SELECT * FROM missing_table_for_handler_test"))
        assert isinstance(missing_exc.value.__cause__, sqlite3.OperationalError)
        assert handler_calls == 1

        with pytest.raises(IntegrityError) as dup_exc:
            await _run(session.execute("INSERT INTO uniq_items (id) VALUES (:id)", id=1))
        assert isinstance(dup_exc.value.__cause__, sqlite3.IntegrityError)
        assert handler_calls == 2


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_cache_hit_zero_alloc_and_error_mapping(
    tmp_path: Path, mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Base _execute_cache_hit skips handler allocation on success and maps errors on failure."""
    if mode == "sync":
        config = DuckDBConfig(connection_config={"database": ":memory:"})
        try:
            with config.provide_session() as session:
                session._cache_hit_executor = None
                session.execute("CREATE TABLE uniq_cache_items (id INT PRIMARY KEY)")
                session.execute("INSERT INTO uniq_cache_items VALUES (?)", (1,))
                handler_calls = 0
                driver_cls = type(session)
                original_handler = driver_cls.handle_database_exceptions

                def counting_sync_handler(self: Any) -> Any:
                    nonlocal handler_calls
                    handler_calls += 1
                    return original_handler(self)

                monkeypatch.setattr(driver_cls, "handle_database_exceptions", counting_sync_handler)
                session.execute("INSERT INTO uniq_cache_items VALUES (?)", (2,))
                assert handler_calls == 0

                with pytest.raises(IntegrityError):
                    session.execute("INSERT INTO uniq_cache_items VALUES (?)", (1,))
                assert handler_calls == 1
        finally:
            config.close_pool()
    else:
        db_path = str(tmp_path / "cache_hit_async.sqlite")
        async_config = AiosqliteConfig(connection_config={"database": db_path})
        try:
            async with async_config.provide_session() as async_session:
                async_session._cache_hit_executor = None
                await async_session.execute("CREATE TABLE uniq_cache_items (id INT PRIMARY KEY)")
                await async_session.execute("INSERT INTO uniq_cache_items VALUES (?)", (1,))
                handler_calls = 0
                async_driver_cls = type(async_session)
                async_original_handler = async_driver_cls.handle_database_exceptions

                def counting_async_handler(self: Any) -> Any:
                    nonlocal handler_calls
                    handler_calls += 1
                    return async_original_handler(self)

                monkeypatch.setattr(async_driver_cls, "handle_database_exceptions", counting_async_handler)
                await async_session.execute("INSERT INTO uniq_cache_items VALUES (?)", (2,))
                assert handler_calls == 0

                with pytest.raises(IntegrityError) as dup_exc:
                    await async_session.execute("INSERT INTO uniq_cache_items VALUES (?)", (1,))
                assert isinstance(dup_exc.value.__cause__, sqlite3.IntegrityError)
                assert handler_calls == 1
        finally:
            await async_config.close_pool()


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
async def test_driver_ambient_exception_isolates_handler_inside_except_block(
    tmp_path: Path, mode: str, observed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Driver execution inside an active except block routes through the isolated exception runner."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,)) if observed else None
    db_path = str(tmp_path / f"ambient_{mode}_{observed}.sqlite")
    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        isolated_calls = 0
        driver_cls = type(session)
        original_runner = driver_cls._run_with_exception_handler

        def tracking_runner(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal isolated_calls
            isolated_calls += 1
            return original_runner(self, *args, **kwargs)

        monkeypatch.setattr(driver_cls, "_run_with_exception_handler", tracking_runner)

        try:
            msg = "ambient caller failure"
            raise RuntimeError(msg)
        except RuntimeError:
            ok_result = await _run(session.execute("SELECT 7"))
            assert ok_result.scalar() == 7
            assert isolated_calls >= 1
            with pytest.raises(SQLSpecError) as mapped_exc:
                await _run(session.execute("SELECT * FROM missing_ambient_table"))
            assert isinstance(mapped_exc.value.__cause__, sqlite3.OperationalError)
            assert isolated_calls >= 2


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
@pytest.mark.parametrize("error_kind", ["sqlspec", "unmapped", "cancelled", "keyboard_interrupt"])
async def test_driver_passthrough_for_sqlspec_unmapped_and_base_exceptions(
    tmp_path: Path, mode: str, observed: bool, error_kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLSpecError, unmapped exceptions, CancelledError, and KeyboardInterrupt propagate unchanged."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,)) if observed else None
    db_path = str(tmp_path / f"passthrough_{mode}_{observed}_{error_kind}.sqlite")
    original_cause = RuntimeError("inner cause")
    expected_error: BaseException
    if error_kind == "sqlspec":
        expected_error = SQLSpecError("already mapped")
        expected_error.__cause__ = original_cause
    elif error_kind == "unmapped":
        expected_error = ValueError("unmapped driver error")
    elif error_kind == "cancelled":
        expected_error = asyncio.CancelledError("cancelled")
    else:
        expected_error = KeyboardInterrupt("interrupted")

    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        driver_cls = type(session)
        if mode == "sync":

            def failing_sync(self: Any, cursor: Any, statement: SQL) -> Any:
                raise expected_error

            monkeypatch.setattr(driver_cls, "dispatch_execute", failing_sync)
        else:

            async def failing_async(self: Any, cursor: Any, statement: SQL) -> Any:
                raise expected_error

            monkeypatch.setattr(driver_cls, "dispatch_execute", failing_async)

        with pytest.raises(type(expected_error)) as exc_info:
            await _run(session.execute("SELECT 1"))

    assert exc_info.value is expected_error
    if error_kind == "sqlspec":
        assert exc_info.value.__cause__ is original_cause


class _SuppressWithoutPendingSyncHandler(BaseSyncExceptionHandler):
    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: BaseException) -> bool:
        return True


class _SuppressWithoutPendingAsyncHandler(BaseAsyncExceptionHandler):
    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: BaseException) -> bool:
        return True


class _SelfCycleSyncHandler(BaseSyncExceptionHandler):
    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: BaseException) -> bool:
        if isinstance(exc_val, Exception):
            self.pending_exception = exc_val
        return False


class _SelfCycleAsyncHandler(BaseAsyncExceptionHandler):
    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: BaseException) -> bool:
        if isinstance(exc_val, Exception):
            self.pending_exception = exc_val
        return False


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
@pytest.mark.parametrize("handler_kind", ["suppress_empty", "self_cycle"])
async def test_driver_custom_handler_edge_cases_never_return_or_self_cycle(
    tmp_path: Path, mode: str, observed: bool, handler_kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Custom handlers that suppress without pending_exception or return self still raise safely."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,)) if observed else None
    db_path = str(tmp_path / f"custom_handler_{mode}_{observed}_{handler_kind}.sqlite")
    injected = RuntimeError("custom handler failure")

    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        driver_cls = type(session)
        if mode == "sync":
            handler_cls: type[Any] = (
                _SuppressWithoutPendingSyncHandler if handler_kind == "suppress_empty" else _SelfCycleSyncHandler
            )

            def failing_sync(self: Any, cursor: Any, statement: SQL) -> Any:
                raise injected

            monkeypatch.setattr(driver_cls, "dispatch_execute", failing_sync)
        else:
            handler_cls = (
                _SuppressWithoutPendingAsyncHandler if handler_kind == "suppress_empty" else _SelfCycleAsyncHandler
            )

            async def failing_async(self: Any, cursor: Any, statement: SQL) -> Any:
                raise injected

            monkeypatch.setattr(driver_cls, "dispatch_execute", failing_async)

        monkeypatch.setattr(driver_cls, "handle_database_exceptions", lambda self: handler_cls())

        with pytest.raises(RuntimeError) as exc_info:
            await _run(session.execute("SELECT 1"))

    assert exc_info.value is injected
    assert exc_info.value.__cause__ is not injected


@requires_patchable_internals
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("with_lifecycle", [False, True], ids=["no_lifecycle", "with_lifecycle"])
async def test_observability_guards_lifecycle_context_and_preserves_error_metrics(
    tmp_path: Path, mode: str, with_lifecycle: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Observability skips lifecycle hooks when disabled while preserving error metric increments."""
    events: list[StatementEvent] = []
    starts: list[dict[str, Any]] = []
    completes: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    lifecycle_config = (
        LifecycleConfig(on_query_start=[starts.append], on_query_complete=[completes.append], on_error=[errors.append])
        if with_lifecycle
        else None
    )
    obs = ObservabilityConfig(statement_observers=(events.append,), lifecycle=lifecycle_config)
    db_path = str(tmp_path / f"obs_lifecycle_{mode}_{with_lifecycle}.sqlite")
    start_emit_calls = 0
    complete_emit_calls = 0

    start_attr = "emit_query_start_sync" if mode == "sync" else "emit_query_start_async"
    complete_attr = "emit_query_complete_sync" if mode == "sync" else "emit_query_complete_async"
    orig_start = getattr(ObservabilityRuntime, start_attr)
    orig_complete = getattr(ObservabilityRuntime, complete_attr)

    def spy_start(self: ObservabilityRuntime, **kwargs: Any) -> Any:
        nonlocal start_emit_calls
        start_emit_calls += 1
        return orig_start(self, **kwargs)

    def spy_complete(self: ObservabilityRuntime, **kwargs: Any) -> Any:
        nonlocal complete_emit_calls
        complete_emit_calls += 1
        return orig_complete(self, **kwargs)

    monkeypatch.setattr(ObservabilityRuntime, start_attr, spy_start)
    monkeypatch.setattr(ObservabilityRuntime, complete_attr, spy_complete)

    async with _open_driver_session(mode, db_path, observability_config=obs) as session:
        await _run(session.execute("SELECT 1"))
        with pytest.raises(SQLSpecError):
            await _run(session.execute("SELECT * FROM missing_obs_lifecycle_table"))
        runtime = session._observability
        assert runtime is not None
        metrics = runtime.metrics_snapshot()

    assert len(events) == 2
    assert any(key.endswith(".errors") and value == 1.0 for key, value in metrics.items())
    if with_lifecycle:
        assert start_emit_calls == 2
        assert complete_emit_calls == 1
        assert len(starts) == 2
        assert len(completes) == 1
        assert "rows_affected" in completes[0]
        assert len(errors) == 1
    else:
        assert start_emit_calls == 0
        assert complete_emit_calls == 0


def test_sync_empty_execute_many_is_noop_zero(sqlite_sync_driver: FixtureSqliteDriver) -> None:
    """Empty execute_many should be a silent no-op returning rows_affected=0."""
    result = sqlite_sync_driver.execute_many("INSERT INTO users (name) VALUES (?)", [])
    assert result.rows_affected == 0

    remaining = sqlite_sync_driver.execute("SELECT COUNT(*) AS c FROM users").data
    assert remaining[0][0] == 2


@pytest.mark.anyio
async def test_async_empty_execute_many_is_noop_zero(aiosqlite_async_driver: FixtureAiosqliteDriver) -> None:
    """Empty execute_many should be a silent no-op returning rows_affected=0 on async drivers."""
    result = await aiosqlite_async_driver.execute_many("INSERT INTO users (name) VALUES (?)", [])
    assert result.rows_affected == 0

    remaining = (await aiosqlite_async_driver.execute("SELECT COUNT(*) AS c FROM users")).data
    assert remaining[0][0] == 2
