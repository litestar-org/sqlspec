"""Cross-adapter session reset, stream teardown, transaction ownership, and suspending context exit contracts."""

import asyncio
import importlib
import inspect
import sqlite3
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Self, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

import sqlspec.adapters.mysqlconnector.driver as mysqlconnector_driver
from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.aiomysql import AiomysqlConfig
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncmy import AsyncmyConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.asyncpg.core import AsyncpgStreamSource
from sqlspec.adapters.asyncpg.driver import AsyncpgDriver
from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgConfig
from sqlspec.adapters.cockroach_asyncpg.driver import CockroachAsyncpgStreamSource
from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgAsyncConfig, CockroachPsycopgSyncConfig
from sqlspec.adapters.cockroach_psycopg.driver import (
    CockroachPsycopgAsyncStreamSource,
    CockroachPsycopgSyncStreamSource,
)
from sqlspec.adapters.db2.driver import Db2AsyncDriver
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.mysqlconnector._typing import MysqlConnectorError
from sqlspec.adapters.mysqlconnector.driver import MysqlConnectorAsyncDriver
from sqlspec.adapters.oracledb.driver import OracleAsyncDriver
from sqlspec.adapters.psqlpy.core import PsqlpyStreamSource
from sqlspec.adapters.psycopg import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.psycopg.core import TRANSACTION_STATUS_INTRANS, PsycopgAsyncStreamSource, PsycopgSyncStreamSource
from sqlspec.adapters.pymysql.pool import PyMysqlConnectionPool
from sqlspec.adapters.spanner.driver import SpannerAsyncDriver
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import StatementConfig, StatementStack
from sqlspec.driver._common import _CLOSED_CONNECTION, _DEFAULT_DML_METADATA
from sqlspec.driver._stream import AsyncRowStream, SyncRowStream
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError, StackExecutionError

__all__ = ()

_EMBEDDED_RESET_KINDS = ("sqlite", "aiosqlite", "duckdb")
_SQLITE_RESET_KINDS = ("sqlite", "aiosqlite")

_ASYNCPG_FAMILY = (
    (AsyncpgConfig, "sqlspec.adapters.asyncpg.config"),
    (CockroachAsyncpgConfig, "sqlspec.adapters.cockroach_asyncpg.config"),
)
_PSYCOPG_FAMILY = (
    (PsycopgSyncConfig, "sqlspec.adapters.psycopg.config", "ConnectionPool", False),
    (PsycopgAsyncConfig, "sqlspec.adapters.psycopg.config", "AsyncConnectionPool", True),
    (CockroachPsycopgSyncConfig, "sqlspec.adapters.cockroach_psycopg.config", "ConnectionPool", False),
    (CockroachPsycopgAsyncConfig, "sqlspec.adapters.cockroach_psycopg.config", "AsyncConnectionPool", True),
)

_EMBEDDED_STREAM_CONFIGS: dict[str, tuple[type[Any], str]] = {
    "sqlite": (SqliteConfig, "database"),
    "aiosqlite": (AiosqliteConfig, "database"),
    "duckdb": (DuckDBConfig, "database"),
    "adbc": (AdbcConfig, "uri"),
}

_CONTEXT_ROLLBACK_ADAPTERS = frozenset({"psycopg", "mssql_python"})
_FAKE_SERVER_FAMILIES = (
    ("psycopg", "PsycopgSyncSessionContext", "PsycopgSyncConfig", False),
    ("psycopg", "PsycopgAsyncSessionContext", "PsycopgAsyncConfig", True),
    ("asyncpg", "AsyncpgSessionContext", "AsyncpgConfig", True),
    ("oracledb", "OracleSyncSessionContext", "OracleSyncConfig", False),
    ("oracledb", "OracleAsyncSessionContext", "OracleAsyncConfig", True),
    ("mssql_python", "MssqlPythonSessionContext", "MssqlPythonConfig", False),
)

_ALL_SESSION_CONTEXTS = (
    ("adbc._typing", "AdbcSessionContext", False),
    ("aiomysql._typing", "AiomysqlSessionContext", True),
    ("aiosqlite._typing", "AiosqliteSessionContext", True),
    ("arrow_odbc._typing", "ArrowOdbcSessionContext", False),
    ("asyncmy.config", "AsyncmySessionContext", True),
    ("asyncpg._typing", "AsyncpgSessionContext", True),
    ("bigquery._typing", "BigQuerySessionContext", False),
    ("cockroach_asyncpg._typing", "CockroachAsyncpgSessionContext", True),
    ("cockroach_psycopg._typing", "CockroachPsycopgSyncSessionContext", False),
    ("cockroach_psycopg._typing", "CockroachPsycopgAsyncSessionContext", True),
    ("databricks._typing", "DatabricksSessionContext", False),
    ("db2._typing", "Db2SyncSessionContext", False),
    ("db2._typing", "Db2AsyncSessionContext", True),
    ("duckdb._typing", "DuckDBSessionContext", False),
    ("mssql_python._typing", "MssqlPythonSessionContext", False),
    ("mysqlconnector._typing", "MysqlConnectorSyncSessionContext", False),
    ("mysqlconnector._typing", "MysqlConnectorAsyncSessionContext", True),
    ("oracledb._typing", "OracleSyncSessionContext", False),
    ("oracledb._typing", "OracleAsyncSessionContext", True),
    ("pg8000._typing", "Pg8000SessionContext", False),
    ("psqlpy._typing", "PsqlpySessionContext", True),
    ("psycopg._typing", "PsycopgSyncSessionContext", False),
    ("psycopg._typing", "PsycopgAsyncSessionContext", True),
    ("pydrda._typing", "PydrdaSyncSessionContext", False),
    ("pydrda._typing", "PydrdaAsyncSessionContext", True),
    ("pymssql._typing", "PymssqlSessionContext", False),
    ("pymysql._typing", "PyMysqlSessionContext", False),
    ("snowflake._typing", "SnowflakeSessionContext", False),
    ("spanner._typing", "SpannerSyncSessionContext", False),
    ("spanner._typing", "SpannerAsyncSessionContext", True),
    ("sqlanywhere._typing", "SqlanywhereSessionContext", False),
    ("sqlite._typing", "SqliteSessionContext", False),
    ("sybase._typing", "SybaseSessionContext", False),
    ("teradata._typing", "TeradataSessionContext", False),
)

_OUTCOMES = ("succeeds", "raises", "cancelled")
_SUSPEND_STORAGE_CAPABILITIES: dict[str, Any] = {
    "arrow_export_enabled": True,
    "arrow_import_enabled": True,
    "parquet_export_enabled": True,
    "parquet_import_enabled": True,
    "partition_strategies": [],
}


class _StreamAbort(BaseException):
    """Non-Exception interrupt raised while a stream closes."""


_ABORTS: tuple[type[BaseException], ...] = (asyncio.CancelledError, _StreamAbort)


async def _resolve(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


@asynccontextmanager
async def _session_scope(config: Any) -> AsyncGenerator[Any, None]:
    context = config.provide_session()
    if hasattr(context, "__aenter__"):
        async with context as session:
            yield session
    else:
        with context as session:
            yield session


def _build_embedded_reset_config(kind: str, tmp_path: Path, *, reset: bool, **features: Any) -> Any:
    database = str(tmp_path / f"{kind}.db")
    driver_features = {**features, **({"reset_session_on_release": True} if reset else {})}
    if kind == "sqlite":
        return SqliteConfig(connection_config={"database": database}, driver_features=driver_features)
    if kind == "aiosqlite":
        return AiosqliteConfig(
            connection_config={"database": database, "pool_size": 1}, driver_features=driver_features
        )
    return DuckDBConfig(connection_config={"database": database}, driver_features=driver_features)


async def _create_temp_table(kind: str, session: Any) -> None:
    await _resolve(session.execute("CREATE TEMP TABLE scratch (x INTEGER)"))
    await _resolve(session.execute("INSERT INTO scratch VALUES (1)"))
    if kind == "duckdb":
        await _resolve(session.commit())


async def _temp_table_names(kind: str, session: Any) -> list[str]:
    if kind == "duckdb":
        found = list(await _resolve(session.select("SELECT table_name FROM duckdb_tables() WHERE temporary")))
        return [row["table_name"] for row in found]
    found = list(await _resolve(session.select("SELECT name FROM temp.sqlite_master WHERE type = 'table'")))
    return [row["name"] for row in found]


@pytest.mark.parametrize("kind", _EMBEDDED_RESET_KINDS)
async def test_embedded_temp_table_dropped_when_reset_enabled_and_kept_when_disabled(kind: str, tmp_path: Path) -> None:
    """Embedded session reset drops temp tables when enabled and preserves them when disabled."""
    enabled_cfg = _build_embedded_reset_config(kind, tmp_path / "enabled", reset=True)
    (tmp_path / "enabled").mkdir()
    try:
        async with _session_scope(enabled_cfg) as session:
            await _create_temp_table(kind, session)
            assert await _temp_table_names(kind, session) == ["scratch"]
        async with _session_scope(enabled_cfg) as session:
            assert await _temp_table_names(kind, session) == []
    finally:
        await _resolve(enabled_cfg.close_pool())

    disabled_cfg = _build_embedded_reset_config(kind, tmp_path / "disabled", reset=False)
    (tmp_path / "disabled").mkdir()
    try:
        async with _session_scope(disabled_cfg) as session:
            await _create_temp_table(kind, session)
        async with _session_scope(disabled_cfg) as session:
            assert await _temp_table_names(kind, session) == ["scratch"]
    finally:
        await _resolve(disabled_cfg.close_pool())


@pytest.mark.parametrize("kind", _SQLITE_RESET_KINDS)
async def test_embedded_sqlite_pragma_baseline_restored(kind: str, tmp_path: Path) -> None:
    """SQLite and Aiosqlite restore modified PRAGMA settings on release when reset is enabled."""
    config = _build_embedded_reset_config(kind, tmp_path, reset=True)
    try:
        async with _session_scope(config) as session:
            await _resolve(session.execute("PRAGMA foreign_keys = ON"))
            await _resolve(session.execute("PRAGMA query_only = ON"))
            await _resolve(session.execute("PRAGMA trusted_schema = OFF"))
            await _resolve(session.execute("PRAGMA recursive_triggers = ON"))
        async with _session_scope(config) as session:
            for pragma, expected in (
                ("foreign_keys", 0),
                ("query_only", 0),
                ("trusted_schema", 1),
                ("recursive_triggers", 0),
            ):
                found = list(await _resolve(session.select(f"PRAGMA {pragma}")))
                assert list(found[0].values()) == [expected], pragma
    finally:
        await _resolve(config.close_pool())


@pytest.mark.parametrize("kind", _EMBEDDED_RESET_KINDS)
async def test_embedded_attached_database_detached_and_reset_failure_retires(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Embedded reset detaches ATTACHed databases and retires connections when reset raises."""
    attach_dir = tmp_path / "attach"
    attach_dir.mkdir()
    config = _build_embedded_reset_config(kind, attach_dir, reset=True)
    other = str(attach_dir / "other.db")
    try:
        async with _session_scope(config) as session:
            await _resolve(session.execute(f"ATTACH DATABASE '{other}' AS other"))
        async with _session_scope(config) as session:
            if kind == "duckdb":
                found = list(
                    await _resolve(session.select("SELECT database_name FROM duckdb_databases() WHERE NOT internal"))
                )
                assert "other" not in [row["database_name"] for row in found]
            else:
                found = list(await _resolve(session.select("PRAGMA database_list")))
                assert sorted(row["name"] for row in found) == ["main", "temp"]
    finally:
        await _resolve(config.close_pool())

    fail_dir = tmp_path / "fail"
    fail_dir.mkdir()
    fail_cfg = _build_embedded_reset_config(kind, fail_dir, reset=True)
    pool_mod_name = {
        "sqlite": "sqlspec.adapters.sqlite.pool",
        "aiosqlite": "sqlspec.adapters.aiosqlite.pool",
        "duckdb": "sqlspec.adapters.duckdb.pool",
    }[kind]
    pool_module = importlib.import_module(pool_mod_name)
    original = pool_module._reset_session_state
    failures = {"remaining": 1}

    async def failing_async(*args: Any, **kwargs: Any) -> None:
        if failures["remaining"]:
            failures["remaining"] -= 1
            msg = "reset failed"
            raise RuntimeError(msg)
        await original(*args, **kwargs)

    def failing_sync(*args: Any, **kwargs: Any) -> None:
        if failures["remaining"]:
            failures["remaining"] -= 1
            msg = "reset failed"
            raise RuntimeError(msg)
        original(*args, **kwargs)

    monkeypatch.setattr(
        pool_module, "_reset_session_state", failing_async if inspect.iscoroutinefunction(original) else failing_sync
    )
    try:
        async with _session_scope(fail_cfg) as session:
            await _create_temp_table(kind, session)
        async with _session_scope(fail_cfg) as session:
            assert await _temp_table_names(kind, session) == []
        assert failures["remaining"] == 0
    finally:
        await _resolve(fail_cfg.close_pool())


def test_sqlite_reset_runs_for_connection_contexts(tmp_path: Path) -> None:
    """SqliteConfig.provide_connection runs session reset when reset_session_on_release is enabled."""
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "ctx.db")}, driver_features={"reset_session_on_release": True}
    )
    try:
        with config.provide_connection() as connection:
            connection.execute("CREATE TEMP TABLE scratch (x INTEGER)")
        with config.provide_connection() as connection:
            assert connection.execute("SELECT name FROM temp.sqlite_master").fetchall() == []
    finally:
        config.close_pool()


class _ServerRecordingConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.autocommit = False
        self.closed = False

    def execute(self, statement: str, *args: Any) -> Any:
        self.statements.append(statement)

    async def set_autocommit(self, value: bool) -> None:
        self.autocommit = value


class _AsyncServerRecordingConnection(_ServerRecordingConnection):
    async def execute(self, statement: str, *args: Any) -> Any:
        self.statements.append(statement)


class _CapturedPool:
    captured: dict[str, Any] = {}

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        type(self).captured = kwargs

    async def open(self) -> None:
        return None


@pytest.mark.parametrize(("config_cls", "module_name", "pool_name", "is_async"), _PSYCOPG_FAMILY)
async def test_psycopg_family_session_reset_enabled_and_disabled(
    config_cls: Any, module_name: str, pool_name: str, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Psycopg family runs DISCARD ALL then user reset callback when enabled, and omits reset by default."""
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, pool_name, _CapturedPool)

    default_cfg = config_cls(connection_config={"conninfo": "postgresql://localhost/db"})
    await _resolve(default_cfg._create_pool())
    assert "reset" not in _CapturedPool.captured

    events: list[str] = []
    connection = _AsyncServerRecordingConnection() if is_async else _ServerRecordingConnection()

    def user_reset(conn: Any) -> None:
        events.append(f"user:{conn.statements[-1]}")

    async def async_user_reset(conn: Any) -> None:
        events.append(f"user:{conn.statements[-1]}")

    reset_cfg = config_cls(
        connection_config={
            "conninfo": "postgresql://localhost/db",
            "reset": async_user_reset if is_async else user_reset,
        },
        driver_features={"reset_session_on_release": True},
    )
    await _resolve(reset_cfg._create_pool())
    await _resolve(_CapturedPool.captured["reset"](connection))
    assert connection.statements == ["DISCARD ALL"]
    assert connection.autocommit is False
    assert events == ["user:DISCARD ALL"]


@pytest.mark.parametrize(("config_cls", "module_name"), _ASYNCPG_FAMILY)
async def test_asyncpg_family_session_reset_keeps_statement_cache(
    config_cls: Any, module_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Asyncpg family resets session without DEALLOCATE, runs user callback after built-in, and defaults off."""
    module = importlib.import_module(module_name)
    captured: dict[str, Any] = {}

    async def fake_create_pool(**kwargs: Any) -> object:
        captured.clear()
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(module, "asyncpg_create_pool", fake_create_pool)
    await config_cls(connection_config={"dsn": "postgresql://localhost/db"})._create_pool()
    assert "reset" not in captured

    seen: list[int] = []

    async def user_reset(conn: Any) -> None:
        seen.append(len(conn.statements))

    reset_cfg = config_cls(
        connection_config={"dsn": "postgresql://localhost/db", "reset": user_reset},
        driver_features={"reset_session_on_release": True},
    )
    await reset_cfg._create_pool()
    connection = _AsyncServerRecordingConnection()
    await captured["reset"](connection)
    joined = " ".join(connection.statements).upper()
    assert "DEALLOCATE" not in joined
    assert "RESET ALL" in joined
    assert "CLOSE ALL" in joined
    assert seen == [1]


class _FakeResetMysqlConnection:
    def __init__(self, *, command_path: bool = True, fail_reset: bool = False) -> None:
        self.events: list[str] = []
        self.closed = False
        self.autocommit_mode = True
        if command_path:
            self._execute_command: Any = self._record_command
            self._read_ok_packet: Any = self._record_ok
        self.fail_reset = fail_reset

    def _record_command(self, command: int, payload: bytes) -> None:
        if self.fail_reset:
            msg = "reset failed"
            raise RuntimeError(msg)
        self.events.append(f"command:{command}")

    def _record_ok(self) -> None:
        self.events.append("ok")

    def close(self) -> None:
        self.closed = True

    def rollback(self) -> None:
        self.events.append("rollback")

    def ping(self, reconnect: bool = False) -> None:
        return None

    def get_autocommit(self) -> bool:
        return True

    def cursor(self) -> Self:
        return self

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, statement: str) -> None:
        self.events.append(statement)


class _AsyncFakeResetMysqlConnection(_FakeResetMysqlConnection):
    def __init__(self, *, command_path: bool = True, fail_reset: bool = False) -> None:
        super().__init__(command_path=False, fail_reset=fail_reset)
        if command_path:
            self._execute_command = self._record_async_command
            self._read_ok_packet = self._record_async_ok

    async def _record_async_command(self, command: int, payload: bytes) -> None:
        self._record_command(command, payload)

    async def _record_async_ok(self) -> None:
        self._record_ok()


def test_pymysql_session_reset_reinit_fallback_and_failure() -> None:
    """PyMySQL resets via COM_RESET_CONNECTION + reinit, falls back to reconnect, and retires on failure."""

    def make_pool(conns: list[_FakeResetMysqlConnection], hooks: list[Any], **opts: Any) -> PyMysqlConnectionPool:
        def factory() -> Any:
            conn = _FakeResetMysqlConnection(**opts)
            conns.append(conn)
            return conn

        return PyMysqlConnectionPool(
            {},
            connection_factory=factory,
            read_only=True,
            on_connection_create=hooks.append,
            reset_session_on_release=True,
        )

    conns1: list[_FakeResetMysqlConnection] = []
    hooks1: list[Any] = []
    pool1 = make_pool(conns1, hooks1)
    try:
        conn = cast("Any", pool1.acquire())
        pool1.release(conn)
        read_only = "SET SESSION TRANSACTION READ ONLY"
        assert conn.events == [read_only, "command:31", "ok", read_only]
        assert len(hooks1) == 2
        assert pool1.acquire() is conn
    finally:
        pool1.close()

    conns2: list[_FakeResetMysqlConnection] = []
    pool2 = make_pool(conns2, [], command_path=False)
    try:
        first = cast("Any", pool2.acquire())
        pool2.release(first)
        assert first.closed
        assert pool2.acquire() is not first
    finally:
        pool2.close()

    conns3: list[_FakeResetMysqlConnection] = []
    pool3 = make_pool(conns3, [], fail_reset=True)
    try:
        first3 = cast("Any", pool3.acquire())
        pool3.release(first3)
        assert first3.closed
        assert pool3.acquire() is not first3
    finally:
        pool3.close()


@pytest.mark.parametrize(
    ("config_cls", "module_name"),
    [(AiomysqlConfig, "sqlspec.adapters.aiomysql.config"), (AsyncmyConfig, "sqlspec.adapters.asyncmy.config")],
)
async def test_async_mysql_session_reset_reinit_and_failure(config_cls: Any, module_name: str) -> None:
    """Async MySQL adapters send COM_RESET_CONNECTION + reinit and close connections on missing path or error."""
    module = importlib.import_module(module_name)
    hook_calls: list[Any] = []

    async def hook(connection: Any) -> None:
        hook_calls.append(connection)

    config = config_cls(driver_features={"on_connection_create": hook, "reset_session_on_release": True})
    connection = _AsyncFakeResetMysqlConnection()
    await config._ensure_connection(connection)
    await module._reset_session(config, connection)
    assert connection.events == ["command:31", "ok"]
    assert not connection.closed
    assert hook_calls == [connection, connection]

    for failure in ("no_command_path", "reset_error"):
        bad_conn = _AsyncFakeResetMysqlConnection(
            command_path=failure == "reset_error", fail_reset=failure == "reset_error"
        )
        await module._reset_session(config, bad_conn)
        assert bad_conn.closed


async def test_psqlpy_session_reset_and_backend_termination_on_failure() -> None:
    """Psqlpy resets without DEALLOCATE and terminates backend when reset raises."""
    from sqlspec.adapters.psqlpy.config import _reset_or_terminate

    class _PsqlpyConn:
        def __init__(self, fail_on: str | None = None) -> None:
            self.statements: list[str] = []
            self.fail_on = fail_on

        async def execute(self, statement: str, *args: Any) -> Any:
            self.statements.append(statement)
            if statement == self.fail_on:
                msg = "reset failed"
                raise RuntimeError(msg)

    ok_conn = _PsqlpyConn()
    await _reset_or_terminate(ok_conn)
    assert ok_conn.statements[0] == "CLOSE ALL"
    assert not any("DEALLOCATE" in stmt.upper() for stmt in ok_conn.statements)
    assert "DISCARD TEMP" in ok_conn.statements

    bad_conn = _PsqlpyConn(fail_on="RESET ALL")
    with pytest.raises(RuntimeError, match="reset failed"):
        await _reset_or_terminate(bad_conn)
    assert bad_conn.statements[-1] == "SELECT pg_terminate_backend(pg_backend_pid())"


class _RecordingStreamSource:
    def __init__(
        self,
        events: list[str],
        *,
        is_async: bool,
        fail_on_close: bool = False,
        close_error: BaseException | None = None,
    ) -> None:
        self._events = events
        self._fail_on_close = fail_on_close
        self._close_error = close_error
        self._is_async = is_async
        self.closed = False

    def start(self) -> Any:
        return self._noop()

    def fetch_chunk(self) -> Any:
        return self._rows()

    def close(self, error: bool = False) -> Any:
        return self._close()

    async def _noop(self) -> None:
        return None

    async def _rows(self) -> list[dict[str, Any]]:
        return []

    async def _close(self) -> None:
        self._record_close()

    def _record_close(self) -> None:
        self.closed = True
        self._events.append("stream-close")
        if self._close_error is not None:
            raise self._close_error
        if self._fail_on_close:
            msg = "close failed"
            raise RuntimeError(msg)


class _SyncRecordingStreamSource(_RecordingStreamSource):
    def start(self) -> None:
        return None

    def fetch_chunk(self) -> list[dict[str, Any]]:
        return []

    def close(self, error: bool = False) -> None:
        self._record_close()


def _make_stream(
    events: list[str], *, is_async: bool, fail_on_close: bool = False, close_error: BaseException | None = None
) -> Any:
    if is_async:
        return AsyncRowStream(
            _RecordingStreamSource(events, is_async=True, fail_on_close=fail_on_close, close_error=close_error)
        )
    return SyncRowStream(
        _SyncRecordingStreamSource(events, is_async=False, fail_on_close=fail_on_close, close_error=close_error)
    )


def _spy_on_release(monkeypatch: pytest.MonkeyPatch, config: Any, events: list[str]) -> None:
    factory = config._session_factory_class
    original = factory.release_connection
    if config.is_async:

        async def async_release(self: Any, *args: Any, **kwargs: Any) -> Any:
            events.append("release")
            return await original(self, *args, **kwargs)

        monkeypatch.setattr(factory, "release_connection", async_release)
    else:

        def release(self: Any, *args: Any, **kwargs: Any) -> Any:
            events.append("release")
            return original(self, *args, **kwargs)

        monkeypatch.setattr(factory, "release_connection", release)


@pytest.fixture(params=sorted(_EMBEDDED_STREAM_CONFIGS))
def embedded_stream_target(request: pytest.FixtureRequest, tmp_path: Path) -> tuple[str, Any, str]:
    name = str(request.param)
    path = str(tmp_path / f"{name}.db")
    if name in {"sqlite", "aiosqlite", "adbc"}:
        with sqlite3.connect(path) as connection:
            connection.execute("create table t (x text)")
            connection.executemany("insert into t values (?)", [("A0",), ("A1",), ("A2",)])
    config_cls, key = _EMBEDDED_STREAM_CONFIGS[name]
    connection_config: dict[str, Any] = {key: path}
    if name == "aiosqlite":
        connection_config.update(pool_size=1, connect_timeout=2.0)
    if name == "adbc":
        connection_config["driver_name"] = "adbc_driver_sqlite"
    return name, config_cls(connection_config=connection_config), path


async def test_embedded_stream_teardown_ordering_errors_and_locks(
    embedded_stream_target: tuple[str, Any, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Embedded session contexts close open streams before release even on close errors and avoid stale cursor locks."""
    name, config, _ = embedded_stream_target
    events: list[str] = []
    _spy_on_release(monkeypatch, config, events)
    try:
        async with _session_scope(config) as session:
            session._register_open_stream(_make_stream(events, is_async=config.is_async))
        assert events == ["stream-close", "release"]
        assert session.connection is _CLOSED_CONNECTION

        events.clear()
        async with _session_scope(config) as session:
            session._register_open_stream(_make_stream(events, is_async=config.is_async, fail_on_close=True))
        assert events == ["stream-close", "release"]

        for abort in _ABORTS:
            events.clear()
            sessions: list[Any] = []
            with pytest.raises(abort):
                async with _session_scope(config) as session:
                    sessions.append(session)
                    session._register_open_stream(_make_stream(events, is_async=config.is_async, close_error=abort()))
            assert events == ["stream-close", "release"]
            assert sessions[0].connection is _CLOSED_CONNECTION
            async with _session_scope(config) as second:
                assert await _resolve(second.select_value("select 1")) == 1

        if name in {"sqlite", "aiosqlite"}:
            async with _session_scope(config) as first:
                stream = first.select_stream("select x from t order by x", chunk_size=1)
                if config.is_async:
                    await stream.__anext__()
                else:
                    next(stream)
            async with _session_scope(config) as second:
                await _resolve(second.begin())
                await _resolve(second.execute("drop table t"))
                await _resolve(second.commit())
    finally:
        await _resolve(config.close_pool())


def _open_transaction_connection(adapter: str, is_async: bool, events: list[str]) -> MagicMock:
    connection = MagicMock()

    def record_rollback(*_args: Any, **_kwargs: Any) -> None:
        events.append("rollback")

    if adapter == "psycopg":
        connection.info.transaction_status = TRANSACTION_STATUS_INTRANS
    elif adapter == "oracledb":
        connection.transaction_in_progress = True
    if adapter == "asyncpg":
        connection.is_in_transaction.return_value = True

        async def execute(sql: str, *_args: Any, **_kwargs: Any) -> None:
            if sql == "ROLLBACK":
                record_rollback()

        connection.execute = execute
    elif is_async:
        connection.rollback = AsyncMock(side_effect=record_rollback)
    else:
        connection.rollback.side_effect = record_rollback
    return connection


@pytest.mark.parametrize(
    ("adapter", "context_name", "config_name", "is_async"),
    _FAKE_SERVER_FAMILIES,
    ids=[f"{adapter}-{context}" for adapter, context, _, _ in _FAKE_SERVER_FAMILIES],
)
async def test_server_context_orders_stream_close_rollback_release_close(
    adapter: str, context_name: str, config_name: str, is_async: bool
) -> None:
    """Server session contexts order stream close -> rollback (when owned) -> release -> detach."""
    typing_module = importlib.import_module(f"sqlspec.adapters.{adapter}._typing")
    config_module = importlib.import_module(f"sqlspec.adapters.{adapter}")
    context_cls = getattr(typing_module, context_name)
    config = getattr(config_module, config_name)()
    events: list[str] = []
    connection = _open_transaction_connection(adapter, is_async, events)

    def acquire() -> Any:
        return connection

    async def acquire_async() -> Any:
        return connection

    def release(*_args: Any, **_kwargs: Any) -> None:
        events.append("release")

    async def release_async(*_args: Any, **_kwargs: Any) -> None:
        events.append("release")

    def prepare(driver: Any) -> Any:
        if not is_async:
            driver.begin()
        driver._register_open_stream(_make_stream(events, is_async=is_async))
        return driver

    context = context_cls(
        acquire_connection=acquire_async if is_async else acquire,
        release_connection=release_async if is_async else release,
        statement_config=config.statement_config,
        driver_features={},
        prepare_driver=prepare,
    )
    if is_async:
        driver = await context.__aenter__()
        await context.__aexit__(None, None, None)
    else:
        driver = context.__enter__()
        context.__exit__(None, None, None)
    expected_rollback = ["rollback"] if adapter in _CONTEXT_ROLLBACK_ADAPTERS else []
    assert events == ["stream-close", *expected_rollback, "release"]
    assert driver.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError):
        driver.connection.cursor()


@pytest.mark.parametrize("abort", _ABORTS, ids=lambda abort: abort.__name__)
@pytest.mark.parametrize(
    ("module_name", "context_name", "is_async"),
    _ALL_SESSION_CONTEXTS,
    ids=[context for _, context, _ in _ALL_SESSION_CONTEXTS],
)
async def test_session_context_releases_when_stream_close_is_interrupted(
    monkeypatch: pytest.MonkeyPatch, module_name: str, context_name: str, is_async: bool, abort: type[BaseException]
) -> None:
    """All 34 session contexts still release and detach when stream close raises CancelledError or BaseException."""
    try:
        typing_module = importlib.import_module(f"sqlspec.adapters.{module_name}")
    except (ImportError, OSError) as exc:
        pytest.skip(f"optional driver dependency unavailable on this host: {exc}")
    context_cls = getattr(typing_module, context_name)
    events: list[str] = []
    released: list[dict[str, Any]] = []
    connection = MagicMock()

    def acquire() -> Any:
        return connection

    async def acquire_async() -> Any:
        return connection

    def release(*_args: Any, **kwargs: Any) -> None:
        events.append("release")
        released.append(kwargs)

    async def release_async(*_args: Any, **kwargs: Any) -> None:
        events.append("release")
        released.append(kwargs)

    def prepare(driver: Any) -> Any:
        monkeypatch.setattr(type(driver), "_connection_in_transaction", lambda self: False)
        driver._register_open_stream(_make_stream(events, is_async=is_async, close_error=abort()))
        return driver

    context = context_cls(
        acquire_async if is_async else acquire, release_async if is_async else release, StatementConfig(), {}, prepare
    )
    drivers: list[Any] = []
    with pytest.raises(abort):
        if is_async:
            async with context as driver:
                drivers.append(driver)
        else:
            with context as driver:
                drivers.append(driver)
    assert events == ["stream-close", "release"]
    assert released[0]["exc_type"] is abort
    assert drivers[0].connection is _CLOSED_CONNECTION


class _FakeStreamTransaction:
    def __init__(self, calls: list[str], label: str) -> None:
        self.calls = calls
        self.label = label

    def __exit__(self, *args: Any) -> None:
        self.calls.append(f"{self.label}:tx_exit")

    async def __aexit__(self, *args: Any) -> None:
        self.calls.append(f"{self.label}:tx_exit")

    def __enter__(self) -> Self:
        return self

    async def __aenter__(self) -> Self:
        return self

    async def start(self) -> None:
        return None

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return _FakeStreamCursor(self.calls, self.label)

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        self.calls.append(f"{self.label}:commit")

    async def rollback(self) -> None:
        self.calls.append(f"{self.label}:rollback")


class _NullHandler:
    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None


class _DoneAwaitable:
    def __await__(self) -> Any:
        return iter(())


class _FakeStreamCursor:
    description: tuple[Any, ...] = ()
    _portal_name: str | None = None

    def __init__(self, calls: list[str], label: str) -> None:
        self.calls = calls
        self.label = label
        self.itersize = 0

    async def start(self) -> None:
        return None

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        return _DoneAwaitable()

    def close(self) -> Any:
        self.calls.append(f"{self.label}:cursor_close")
        return _DoneAwaitable()

    async def _close_portal(self, timeout: Any) -> None:
        self.calls.append(f"{self.label}:portal_close")

    def __await__(self) -> Any:
        return _DoneAwaitable().__await__()


class _FakeStreamConnection:
    def __init__(self, label: str, calls: list[str], fail_commit: bool = False, in_transaction: bool = False) -> None:
        self.label = label
        self.calls = calls
        self.fail_commit = fail_commit
        self.in_transaction = in_transaction

    def transaction(self) -> _FakeStreamTransaction:
        return _FakeStreamTransaction(self.calls, self.label)

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return _FakeStreamCursor(self.calls, self.label)

    async def close(self) -> None:
        self.calls.append(f"{self.label}:connection_close")


class _FailingCommitTransaction(_FakeStreamTransaction):
    async def commit(self) -> None:
        msg = "commit failed"
        raise RuntimeError(msg)


class _AsyncFakeStreamDriver:
    def __init__(self, connection: _FakeStreamConnection, calls: list[str]) -> None:
        self.connection = connection
        self.calls = calls

    def handle_database_exceptions(self) -> Any:
        return _NullHandler()

    async def _run_with_exception_handler(self, handler: Any, func: Any, *args: Any, **kwargs: Any) -> Any:
        result = func(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result

    def _check_pending_exception(self, handler: Any) -> None:
        return None

    def _connection_in_transaction(self) -> bool:
        return bool(self.connection.in_transaction)

    async def commit(self) -> None:
        self.calls.append(f"{self.connection.label}:commit")

    async def rollback(self) -> None:
        self.calls.append(f"{self.connection.label}:rollback")

    async def _begin_follower_read_transaction(self) -> bool:
        self.connection.in_transaction = True
        return True

    def _wants_follower_read(self, statement: Any) -> bool:
        return True


class _SyncFakeStreamDriver:
    def __init__(self, connection: _FakeStreamConnection, calls: list[str]) -> None:
        self.connection = connection
        self.calls = calls

    def handle_database_exceptions(self) -> Any:
        return _NullHandler()

    def _run_with_exception_handler(self, handler: Any, func: Any, *args: Any, **kwargs: Any) -> Any:
        return func(*args, **kwargs)

    def _check_pending_exception(self, handler: Any) -> None:
        return None

    def _connection_in_transaction(self) -> bool:
        return bool(self.connection.in_transaction)

    def commit(self) -> None:
        self.calls.append(f"{self.connection.label}:commit")

    def rollback(self) -> None:
        self.calls.append(f"{self.connection.label}:rollback")

    def _begin_follower_read_transaction(self) -> bool:
        self.connection.in_transaction = True
        return True

    def _wants_follower_read(self, statement: Any) -> bool:
        return True


class _StubUnderlying:
    column_types: Any = None

    def __init__(self) -> None:
        self.closed = 0

    def start(self) -> Any:
        return None

    def fetch_chunk(self) -> Any:
        return []

    def close(self, error: bool = False) -> Any:
        self.closed += 1


class _AsyncStubUnderlying(_StubUnderlying):
    async def start(self) -> None:
        return None

    async def fetch_chunk(self) -> Any:
        return []

    async def close(self, error: bool = False) -> None:
        self.closed += 1


def _swap_stream_owner(driver: Any, calls: list[str]) -> _FakeStreamConnection:
    successor = _FakeStreamConnection("B", calls, in_transaction=True)
    driver.connection = successor
    return successor


def _foreign_calls(calls: list[str]) -> list[str]:
    return [call for call in calls if call.startswith("B:")]


async def test_stream_transaction_ownership_across_postgres_and_cockroach() -> None:
    """Stream sources finalize transactions only on the connection that opened them."""
    calls: list[str] = []
    sync_driver = _SyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    sync_src = PsycopgSyncStreamSource(sync_driver, "select 1", None, 10)
    sync_src.start()
    _swap_stream_owner(sync_driver, calls)
    sync_src.close()
    assert _foreign_calls(calls) == []
    assert "A:tx_exit" not in calls

    calls.clear()
    owned_sync = PsycopgSyncStreamSource(
        _SyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls), "select 1", None, 10
    )
    owned_sync.start()
    owned_sync.close()
    owned_sync.close()
    assert calls.count("A:tx_exit") == 1

    calls.clear()
    async_driver = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    async_src = PsycopgAsyncStreamSource(async_driver, "select 1", None, 10)
    await async_src.start()
    _swap_stream_owner(async_driver, calls)
    await async_src.close()
    assert _foreign_calls(calls) == []
    assert "A:tx_exit" not in calls

    calls.clear()
    apg_driver = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    apg_src = AsyncpgStreamSource(apg_driver, "select 1", (), 10)
    await apg_src.start()
    apg_src._transaction = _FailingCommitTransaction(calls, "A")
    with pytest.raises(RuntimeError):
        await apg_src.close()
    assert "A:connection_close" in calls
    assert _foreign_calls(calls) == []

    calls.clear()
    apg_late = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    apg_late_src = AsyncpgStreamSource(apg_late, "select 1", (), 10)
    await apg_late_src.start()
    _swap_stream_owner(apg_late, calls)
    await apg_late_src.close()
    assert calls == []

    calls.clear()
    psqlpy_late = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    psqlpy_src = PsqlpyStreamSource(psqlpy_late, "select 1", None, 10)
    await psqlpy_src.start()
    _swap_stream_owner(psqlpy_late, calls)
    await psqlpy_src.close()
    assert _foreign_calls(calls) == []
    assert "A:commit" not in calls

    for err in (False, True):
        calls.clear()
        expected = "A:rollback" if err else "A:commit"
        s1 = AsyncpgStreamSource(_AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls), "select 1", (), 10)
        await s1.start()
        await s1.close(error=err)
        s2 = PsqlpyStreamSource(_AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls), "select 1", None, 10)
        await s2.start()
        await s2.close(error=err)
        assert calls.count(expected) == 2

    calls.clear()
    crdb_sync_driver = _SyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
    crdb_sync_src = CockroachPsycopgSyncStreamSource(
        cast("Any", crdb_sync_driver), cast("Any", "select 1"), cast("Any", _StubUnderlying())
    )
    crdb_sync_src.start()
    _swap_stream_owner(crdb_sync_driver, calls)
    crdb_sync_src.close()
    assert _foreign_calls(calls) == []

    for source_type in (CockroachPsycopgAsyncStreamSource, CockroachAsyncpgStreamSource):
        calls.clear()
        drv = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
        underlying = _AsyncStubUnderlying()
        src: Any = source_type(cast("Any", drv), cast("Any", "select 1"), cast("Any", underlying))
        await src.start()
        _swap_stream_owner(drv, calls)
        await src.close()
        assert _foreign_calls(calls) == []
        assert underlying.closed == 1

    for err in (False, True):
        expected = "A:rollback" if err else "A:commit"
        calls.clear()
        crdb_sync = _SyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
        crdb_sync_src = CockroachPsycopgSyncStreamSource(
            cast("Any", crdb_sync), cast("Any", "select 1"), cast("Any", _StubUnderlying())
        )
        crdb_sync_src.start()
        crdb_sync_src.close(error=err)
        assert calls == [expected]
        for source_type in (CockroachPsycopgAsyncStreamSource, CockroachAsyncpgStreamSource):
            calls.clear()
            drv = _AsyncFakeStreamDriver(_FakeStreamConnection("A", calls), calls)
            src = source_type(cast("Any", drv), cast("Any", "select 1"), cast("Any", _AsyncStubUnderlying()))
            await src.start()
            await src.close(error=err)
            assert calls == [expected]


class _SuspendingContext:
    def __init__(self) -> None:
        self.value: Any = None
        self.entered = 0
        self.exits: list[tuple[type[BaseException] | None, BaseException | None]] = []

    async def __aenter__(self) -> Any:
        self.entered += 1
        return self.value

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
    ) -> None:
        await asyncio.sleep(0)
        self.exits.append((exc_type, exc_val))


class _ManagedBody:
    def __init__(self, outcome: str, result: Any = None) -> None:
        self.outcome = outcome
        self.result = result
        self.error: BaseException = RuntimeError("managed block failed")
        self.started = asyncio.Event()

    async def run(self, *_args: Any, **_kwargs: Any) -> Any:
        self.started.set()
        await asyncio.sleep(0)
        if self.outcome == "raises":
            raise self.error
        if self.outcome == "cancelled":
            await asyncio.Event().wait()
        return self.result


class _SuspendingCursor:
    def __init__(self, body: _ManagedBody) -> None:
        self.execute = body.run
        self.executemany = body.run

    async def fetchone(self) -> tuple[str]:
        return ("APP",)


async def _no_responses() -> AsyncIterator[Any]:
    responses: tuple[Any, ...] = ()
    for response in responses:
        yield response


class _MutationGroups:
    def __init__(self, body: _ManagedBody) -> None:
        self._body = body
        self.rows: list[Any] = []

    def group(self) -> Self:
        return self

    def insert_or_update(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
        self.rows.extend(values)

    async def batch_write(self) -> AsyncIterator[Any]:
        await self._body.run()
        return _no_responses()


class _MutationGroupsDatabase:
    def __init__(self, context: _SuspendingContext) -> None:
        self._context = context

    def mutation_groups(self) -> _SuspendingContext:
        return self._context


class _AsyncpgSuspendingConnection:
    def __init__(self, body: _ManagedBody, transaction: _SuspendingContext | None, *, in_transaction: bool) -> None:
        self._body = body
        self._transaction = transaction
        self._in_transaction = in_transaction
        self.commands: list[str] = []

    def is_in_transaction(self) -> bool:
        return self._in_transaction

    def transaction(self) -> _SuspendingContext | None:
        return self._transaction

    async def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> str:
        self.commands.append(sql.split()[0])
        if sql.startswith("UPDATE"):
            return cast("str", await self._body.run())
        await asyncio.sleep(0)
        return sql.split()[0]


def _db2_suspend_driver(body: _ManagedBody, context: _SuspendingContext) -> Db2AsyncDriver:
    class _Driver(Db2AsyncDriver):
        def with_cursor(self, connection: Any) -> Any:
            return context

    context.value = _SuspendingCursor(body)
    return _Driver(connection=object())


def _db2_set_schema(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _db2_suspend_driver(body, context)
    return lambda: driver.set_migration_session_schema("tenant"), None


def _db2_reset_schema(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _db2_suspend_driver(body, context)
    driver._migration_schema_restore = "APP"
    return driver.reset_migration_session_schema, None


def _db2_has_schema(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _db2_suspend_driver(body, context)
    return lambda: driver.has_schema("tenant"), True


def _oracle_load_without_indexes(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    class _Driver(OracleAsyncDriver):
        def without_indexes(self, table: str, *, schema: str | None = None, concurrent: bool = False) -> Any:
            return context

        async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> Any:
            if kwargs.get("drop_indexes"):
                return await super().load_from_arrow(table, source, **kwargs)
            return await body.run()

    body.result = object()
    driver = _Driver(cast("Any", object()), driver_features={"storage_capabilities": _SUSPEND_STORAGE_CAPABILITIES})
    return lambda: driver.load_from_arrow("t", object(), drop_indexes=True), body.result


def _spanner_load_without_indexes(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    class _Driver(SpannerAsyncDriver):
        def without_indexes(self, table: str, *, schema: str | None = None, concurrent: bool = False) -> Any:
            return context

        async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> Any:
            if kwargs.get("drop_indexes"):
                return await super().load_from_arrow(table, source, **kwargs)
            return await body.run()

    body.result = object()
    driver = _Driver(cast("Any", object()), driver_features={"storage_capabilities": _SUSPEND_STORAGE_CAPABILITIES})
    return lambda: driver.load_from_arrow("t", object(), drop_indexes=True), body.result


def _spanner_batch_write(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    class _Driver(SpannerAsyncDriver):
        def _resolve_database(self) -> Any:
            return _MutationGroupsDatabase(context)

    context.value = _MutationGroups(body)
    driver = _Driver(cast("Any", object()))
    return lambda: driver._batch_write_mutations("t", ["id"], [[[1]], [[2]]]), None


def _mysqlconnector_suspend_driver(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> MysqlConnectorAsyncDriver:
    context.value = _SuspendingCursor(body)
    monkeypatch.setattr(mysqlconnector_driver, "MysqlConnectorAsyncCursor", lambda *_args: context)
    return MysqlConnectorAsyncDriver(cast("Any", object()))


def _mysqlconnector_begin(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    return _mysqlconnector_suspend_driver(body, context, monkeypatch).begin, None


def _mysqlconnector_execute(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _mysqlconnector_suspend_driver(body, context, monkeypatch)
    return lambda: driver._execute_cursor_statement("DELETE FROM t"), None


def _mysqlconnector_execute_unprepared(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _mysqlconnector_suspend_driver(body, context, monkeypatch)
    return lambda: driver._execute_cursor_statement_unprepared("TRUNCATE TABLE t", ("x",)), None


def _mysqlconnector_executemany(
    body: _ManagedBody, context: _SuspendingContext, monkeypatch: pytest.MonkeyPatch
) -> tuple[Callable[[], Awaitable[Any]], Any]:
    driver = _mysqlconnector_suspend_driver(body, context, monkeypatch)
    return lambda: driver._executemany_cursor_statement("INSERT INTO t VALUES (%s)", [(1,)]), None


_SUSPEND_SCENARIOS = (
    _db2_set_schema,
    _db2_reset_schema,
    _db2_has_schema,
    _oracle_load_without_indexes,
    _spanner_load_without_indexes,
    _spanner_batch_write,
    _mysqlconnector_begin,
    _mysqlconnector_execute,
    _mysqlconnector_execute_unprepared,
    _mysqlconnector_executemany,
)


async def _cancel_once_started(task: asyncio.Future[Any], body: _ManagedBody) -> None:
    await asyncio.wait_for(body.started.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("outcome", _OUTCOMES)
@pytest.mark.parametrize("scenario", _SUSPEND_SCENARIOS, ids=lambda scenario: scenario.__name__.lstrip("_"))
async def test_suspending_context_exits_once_with_the_block_outcome(
    scenario: Callable[..., tuple[Callable[[], Awaitable[Any]], Any]], outcome: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async driver suspending contexts exit exactly once with the managed block's outcome."""
    body = _ManagedBody(outcome)
    context = _SuspendingContext()
    call, expected = scenario(body, context, monkeypatch)
    task = asyncio.ensure_future(call())

    if outcome == "succeeds":
        assert await task is expected
        assert context.exits == [(None, None)]
    elif outcome == "raises":
        with pytest.raises(RuntimeError) as caught:
            await task
        assert caught.value is body.error
        assert context.exits == [(RuntimeError, body.error)]
    else:
        await _cancel_once_started(task, body)
        assert [exc_type for exc_type, _ in context.exits] == [asyncio.CancelledError]
    assert context.entered == 1


async def test_mysqlconnector_begin_maps_driver_error_after_closing_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    """MysqlConnectorAsyncDriver.begin maps driver errors only after closing the cursor context."""
    body = _ManagedBody("raises")
    driver_error = MysqlConnectorError("server has gone away")
    body.error = driver_error
    context = _SuspendingContext()
    driver = _mysqlconnector_suspend_driver(body, context, monkeypatch)

    with pytest.raises(SQLSpecError) as caught:
        await driver.begin()

    assert caught.value.__cause__ is driver_error
    assert context.exits == [(type(driver_error), driver_error)]


@pytest.mark.parametrize("outcome", _OUTCOMES)
async def test_asyncpg_stack_transaction_and_savepoint_suspending_exits(outcome: str) -> None:
    """Asyncpg execute_stack exits its transaction or savepoint once with the exact block outcome."""
    body = _ManagedBody(outcome, result="UPDATE 1")
    transaction = _SuspendingContext()
    connection = _AsyncpgSuspendingConnection(body, transaction, in_transaction=False)
    driver = AsyncpgDriver(cast("Any", connection))
    stack = StatementStack().push_execute("UPDATE t SET x = 1")
    task = asyncio.ensure_future(driver.execute_stack(stack))

    if outcome == "succeeds":
        results = await task
        assert [result.rows_affected for result in results] == [1]
        assert results[0].metadata is not None
        assert results[0].metadata.get("prepared_statement") is True
        assert "prepared_statement" not in _DEFAULT_DML_METADATA
        assert transaction.exits == [(None, None)]
    elif outcome == "raises":
        with pytest.raises(StackExecutionError) as caught:
            await task
        assert caught.value.__cause__ is body.error
        assert transaction.exits == [(StackExecutionError, caught.value)]
    else:
        await _cancel_once_started(task, body)
        assert [exc_type for exc_type, _ in transaction.exits] == [asyncio.CancelledError]
    assert transaction.entered == 1

    body2 = _ManagedBody(outcome, result="UPDATE 1")
    sp_conn = _AsyncpgSuspendingConnection(body2, None, in_transaction=True)
    sp_driver = AsyncpgDriver(cast("Any", sp_conn))
    sp_task = asyncio.ensure_future(sp_driver.execute_stack(stack, continue_on_error=True))
    if outcome == "succeeds":
        results = await sp_task
        assert [result.rows_affected for result in results] == [1]
        assert results[0].metadata is not None
        assert results[0].metadata.get("prepared_statement") is True
        assert "prepared_statement" not in _DEFAULT_DML_METADATA
        assert sp_conn.commands == ["SAVEPOINT", "UPDATE", "RELEASE"]
        return
    if outcome == "raises":
        results = await sp_task
        error = results[0].error
        assert isinstance(error, StackExecutionError)
        assert error.original_error is body2.error
    else:
        await _cancel_once_started(sp_task, body2)
    assert "prepared_statement" not in _DEFAULT_DML_METADATA
    assert sp_conn.commands == ["SAVEPOINT", "UPDATE", "ROLLBACK", "RELEASE"]
