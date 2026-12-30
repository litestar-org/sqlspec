"""Registry-driven connection pool contracts across all 15 pooled adapters."""

import asyncio
import logging
import threading
import time
from collections.abc import Callable
from typing import Any, Self

import pytest

from sqlspec.exceptions import ImproperConfigurationError, OperationalError
from sqlspec.utils.logging import POOL_LOGGER_NAME
from tests.unit.adapters._contracts._registry import (
    ADAPTER_SPECS,
    AdapterSpec,
    AdapterVariantSpec,
    load_adapter_attr,
    load_adapter_module,
    pool_specs,
)

__all__ = ()

_POOL_VARIANTS = pool_specs()
_LOGGING_POOL_SPECS = tuple(spec for spec in ADAPTER_SPECS if spec.pool_adapter_name is not None)

_TASK_KEYED_POOL_SPECS: dict[str, tuple[str, str, dict[str, Any]]] = {
    "pymysql": ("pymysql", "PyMysqlConnectionPool", {"host": "localhost"}),
    "pymssql": ("pymssql", "PymssqlConnectionPool", {"server": "localhost"}),
    "sybase": (
        "sybase",
        "SybaseConnectionPool",
        {"host": "localhost", "port": 5000, "user": "user", "password": "secret", "database": "db"},
    ),
    "sqlanywhere": ("sqlanywhere", "SqlanywhereConnectionPool", {"eng": "demo"}),
    "db2": (
        "db2",
        "Db2SyncConnectionPool",
        {
            "database": "db",
            "hostname": "localhost",
            "port": 50000,
            "username": "user",
            "password": "secret",
            "autocommit": False,
        },
    ),
    "pg8000": (
        "pg8000",
        "Pg8000ConnectionPool",
        {
            "host": "localhost",
            "port": 5432,
            "user": "user",
            "password": "secret",
            "database": "db",
            "autocommit": False,
        },
    ),
    "pydrda": (
        "pydrda",
        "PydrdaSyncConnectionPool",
        {
            "database": "db",
            "host": "localhost",
            "port": 50000,
            "user": "user",
            "password": "secret",
            "autocommit": False,
        },
    ),
}


class _FakeTaskPoolConnection:
    """Connection double recording closes, rollbacks, and transaction state."""

    autocommit_state: bool = True
    conn_handler: object = object()
    server_status: int = 0

    def __init__(self) -> None:
        self.closed = False
        self.in_transaction = False
        self.rollbacks = 0
        self._usock: object | None = object()

    @property
    def autocommit(self) -> bool:
        return self.autocommit_state

    @property
    def _in_transaction(self) -> bool:
        return self.in_transaction

    def close(self) -> None:
        self.closed = True
        self._usock = None

    def rollback(self) -> None:
        if self.closed:
            msg = "rollback on a closed connection"
            raise RuntimeError(msg)
        self.rollbacks += 1
        self.in_transaction = False

    def ping(self, reconnect: bool = False) -> None:
        return None

    def get_autocommit(self) -> bool:
        return self.autocommit_state


class _FakePyMysqlCursor:
    def __init__(self, executed: list[str]) -> None:
        self._executed = executed

    def execute(self, sql: str) -> None:
        self._executed.append(sql)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _FakePyMysqlConnection:
    def __init__(self, *, autocommit: bool = True) -> None:
        self.autocommit = autocommit
        self.closed = False
        self.open = True
        self.rollbacks = 0
        self.pings = 0
        self.executed: list[str] = []
        self.commands: list[tuple[int, bytes]] = []
        self.read_ok_calls = 0
        self.ping_error: Exception | None = None
        self.reset_error: Exception | None = None
        self.unbuffered_active = False

    def get_autocommit(self) -> bool:
        return self.autocommit

    def cursor(self) -> _FakePyMysqlCursor:
        return _FakePyMysqlCursor(self.executed)

    def ping(self, reconnect: bool = False) -> None:
        self.pings += 1
        if self.ping_error is not None:
            raise self.ping_error

    def rollback(self) -> None:
        self.rollbacks += 1

    def _execute_command(self, command: int, payload: bytes) -> None:
        if self.reset_error is not None:
            raise self.reset_error
        self.commands.append((command, payload))

    def _read_ok_packet(self) -> None:
        self.read_ok_calls += 1

    def close(self) -> None:
        self.closed = True
        self.open = False


class _FakeMssqlConnection:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("variant", _POOL_VARIANTS, ids=lambda v: v.id)
def test_pool_class_lives_in_pool_module_and_exposes_close(variant: AdapterVariantSpec) -> None:
    """Every pooled adapter defines its pool class inside sqlspec.adapters.<name>.pool."""
    assert variant.pool_class is not None
    pool_cls = load_adapter_attr(variant.adapter, "pool", variant.pool_class)
    assert pool_cls.__module__ == f"sqlspec.adapters.{variant.adapter}.pool"
    assert hasattr(pool_cls, "close")


@pytest.mark.parametrize("spec", _LOGGING_POOL_SPECS, ids=lambda s: s.name)
def test_pool_module_uses_canonical_pool_logger_and_adapter_name(spec: AdapterSpec) -> None:
    """Every adapter pool declaring _ADAPTER_NAME binds to sqlspec.pool logger when it defines a logger."""
    pool_module = load_adapter_module(spec.name, "pool")
    if hasattr(pool_module, "logger"):
        assert pool_module.POOL_LOGGER_NAME == POOL_LOGGER_NAME == "sqlspec.pool"
    assert pool_module._ADAPTER_NAME == spec.pool_adapter_name


def test_pool_logger_independent_configuration() -> None:
    """The sqlspec.pool logger can be configured independently from the sqlspec root logger."""
    root_logger = logging.getLogger("sqlspec")
    pool_logger = logging.getLogger(POOL_LOGGER_NAME)
    original_root_level = root_logger.level
    original_pool_level = pool_logger.level
    try:
        root_logger.setLevel(logging.WARNING)
        pool_logger.setLevel(logging.DEBUG)
        assert pool_logger.isEnabledFor(logging.DEBUG)
        assert not root_logger.isEnabledFor(logging.INFO)
    finally:
        root_logger.setLevel(original_root_level)
        pool_logger.setLevel(original_pool_level)


def test_sqlite_duckdb_pymysql_aiosqlite_pool_ids_and_database_names() -> None:
    """Embedded and PyMySQL pools expose 8-char _pool_id and sanitized _database_name."""
    sqlite_pool_cls = load_adapter_attr("sqlite", "pool", "SqliteConnectionPool")
    duckdb_pool_cls = load_adapter_attr("duckdb", "pool", "DuckDBConnectionPool")
    pymysql_pool_cls = load_adapter_attr("pymysql", "pool", "PyMysqlConnectionPool")
    aiosqlite_pool_cls = load_adapter_attr("aiosqlite", "pool", "AiosqliteConnectionPool")

    sqlite_mem = sqlite_pool_cls({"database": ":memory:"})
    sqlite_file = sqlite_pool_cls({"database": "/tmp/test.db"})
    assert len(sqlite_mem._pool_id) == 8
    assert sqlite_mem._database_name == ":memory:"
    assert sqlite_file._database_name == "/tmp/test.db"

    duck_default = duckdb_pool_cls({})
    duck_mem = duckdb_pool_cls({"database": ":memory:"})
    duck_file = duckdb_pool_cls({"database": "/tmp/test.duckdb"})
    assert len(duck_mem._pool_id) == 8
    assert duck_default._database_name == ":memory:"
    assert duck_mem._database_name == ":memory:"
    assert duck_file._database_name == "/tmp/test.duckdb"

    pymysql_named = pymysql_pool_cls({"database": "production_db"})
    pymysql_empty = pymysql_pool_cls({})
    assert len(pymysql_named._pool_id) == 8
    assert pymysql_named._database_name == "production_db"
    assert pymysql_empty._database_name == "unknown"

    aio_mem = aiosqlite_pool_cls({"database": ":memory:"})
    aio_file = aiosqlite_pool_cls({"database": "/tmp/test.db"})
    assert len(aio_mem._pool_id) == 8
    assert aio_mem._database_name == ":memory:"
    assert aio_file._database_name == "test.db"


def test_sqlite_pool_recycle_message_format(caplog: pytest.LogCaptureFixture) -> None:
    """Pool recycle logs emit structured extra_fields including adapter, pool_id, database, and reason."""
    sqlite_pool_cls = load_adapter_attr("sqlite", "pool", "SqliteConnectionPool")
    caplog.set_level(logging.DEBUG, logger="sqlspec.pool")
    pool = sqlite_pool_cls({"database": ":memory:"}, recycle_seconds=1)
    try:
        with pool.get_connection():
            pass
        pool._thread_local.created_at = time.time() - 2
        with pool.get_connection():
            pass
        recycle_records = [r for r in caplog.records if "pool.connection.recycle" in r.getMessage()]
        assert len(recycle_records) >= 1
        extra = recycle_records[0].__dict__.get("extra_fields", {})
        assert extra.get("adapter") == "sqlite"
        assert "pool_id" in extra
        assert "database" in extra
        assert extra.get("reason") == "exceeded_recycle_time"
    finally:
        pool.close()


def test_mssql_python_pool_lifecycle_hooks_unpooled_guard_and_error_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    """MssqlPythonConnectionPool manages global pooling state, unpooled guards, hooks, and error mapping."""
    pool_module = load_adapter_module("mssql_python", "pool")
    mssql_mod = pytest.importorskip("mssql_python")
    pool_cls = pool_module.MssqlPythonConnectionPool

    pooling_calls: list[dict[str, Any]] = []
    connect_calls: list[tuple[str, dict[str, Any]]] = []
    created: list[_FakeMssqlConnection] = []
    pooling_state = {"enabled": False}

    class FakeModule:
        def pooling(self, **kwargs: Any) -> None:
            pooling_calls.append(kwargs)
            pooling_state["enabled"] = bool(kwargs.get("enabled", False))

        def connect(self, connection_string: str, **kwargs: Any) -> _FakeMssqlConnection:
            connect_calls.append((connection_string, kwargs))
            conn = _FakeMssqlConnection()
            created.append(conn)
            return conn

    class FakePoolingManager:
        @staticmethod
        def is_enabled() -> bool:
            return pooling_state["enabled"]

    monkeypatch.setattr(pool_module, "MSSQL_PYTHON_MODULE", FakeModule())
    monkeypatch.setattr(pool_module, "MssqlPythonPoolingManager", FakePoolingManager)
    monkeypatch.setattr(pool_module, "_POOLING_PARAMS", None)
    pool_module._ACTIVE_ENABLED_POOLS.clear()
    pool_module._ACTIVE_DISABLED_POOLS.clear()

    hook_seen: list[_FakeMssqlConnection] = []
    pool = pool_cls(
        connection_string="Server=localhost;Database=app",
        connect_kwargs={"timeout": 15},
        max_size=12,
        idle_timeout=120,
        enabled=True,
        on_connection_create=hook_seen.append,
    )
    assert pooling_calls == [{"max_size": 12, "idle_timeout": 120, "enabled": True}]

    with pytest.raises(ImproperConfigurationError, match="pool_enabled=False"):
        pool_cls(connection_string="Server=localhost", enabled=False, require_unpooled=True)

    conn = pool.acquire()
    assert conn is created[0]
    assert connect_calls == [("Server=localhost;Database=app", {"timeout": 15})]
    assert hook_seen == [conn]

    pool.release(conn)
    assert conn.closed is True

    pool.close()
    pool.close()
    assert pooling_calls[-1] == {"enabled": False}
    with pytest.raises(RuntimeError, match="closed mssql-python pool"):
        pool.acquire()

    unpooled = pool_cls(connection_string="Server=localhost", enabled=False, require_unpooled=True)
    with pytest.raises(ImproperConfigurationError, match="pool_enabled=False"):
        pool_cls(connection_string="Server=localhost", enabled=True)
    unpooled.close()

    def failing_hook(_conn: Any) -> None:
        msg = "hook boom"
        raise ValueError(msg)

    hook_fail_pool = pool_cls(connection_string="Server=localhost", enabled=False, on_connection_create=failing_hook)
    with pytest.raises(ValueError, match="hook boom"):
        hook_fail_pool.acquire()
    assert created[-1].closed is True
    hook_fail_pool.close()

    class FailingConnectModule(FakeModule):
        def connect(self, connection_string: str, **kwargs: Any) -> _FakeMssqlConnection:
            raise mssql_mod.OperationalError("connection refused", "")

    monkeypatch.setattr(pool_module, "MSSQL_PYTHON_MODULE", FailingConnectModule())
    err_pool = pool_cls(connection_string="Server=localhost", enabled=False)
    with pytest.raises(OperationalError):
        err_pool.acquire()
    err_pool.close()


def test_pymysql_pool_lifecycle_read_only_health_check_and_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    """PyMysqlConnectionPool manages hooks, read-only setup, rollback, reset_session_on_release, and health checks."""
    pool_cls = load_adapter_attr("pymysql", "pool", "PyMysqlConnectionPool")
    created: list[_FakePyMysqlConnection] = []
    hook_calls: list[_FakePyMysqlConnection] = []

    def factory() -> _FakePyMysqlConnection:
        conn = _FakePyMysqlConnection(autocommit=False)
        created.append(conn)
        return conn

    clock = [1000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    pool = pool_cls(
        {"host": "localhost", "database": "app"},
        recycle_seconds=100,
        health_check_interval=10.0,
        on_connection_create=hook_calls.append,
        connection_factory=factory,
        read_only=True,
        reset_session_on_release=True,
    )
    assert pool.size() == 0
    assert pool.checked_out() == 0

    with pool.get_connection() as conn:
        assert conn is created[0]
        assert conn.executed == ["SET SESSION TRANSACTION READ ONLY"]
        assert hook_calls == [conn]
        assert pool.checked_out() == 1
        assert pool.size() == 1

    assert pool.checked_out() == 0
    assert created[0].rollbacks == 1
    assert created[0].commands == [(0x1F, b"")]
    assert created[0].read_ok_calls == 1
    assert len(hook_calls) == 2

    created[0].ping_error = RuntimeError("stale socket")
    clock[0] = 1020.0
    with pool.get_connection() as conn2:
        assert conn2 is not created[0]
        assert created[0].closed is True
        assert conn2 is created[1]

    created[1].reset_error = RuntimeError("reset failed")
    with pool.get_connection() as conn3:
        assert conn3 is created[1]
    assert created[1].closed is True

    pool.close()
    assert pool.size() == 0
    assert pool.checked_out() == 0


@pytest.mark.parametrize("pool_key", sorted(_TASK_KEYED_POOL_SPECS))
async def test_task_keyed_sync_pool_concurrent_nested_parking_and_cap(
    pool_key: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Task-keyed sync pools isolate concurrent tasks, reuse nested handles, and cap parked handles at 8."""
    adapter_name, class_name, parameters = _TASK_KEYED_POOL_SPECS[pool_key]
    pool_cls = load_adapter_attr(adapter_name, "pool", class_name)
    created: list[_FakeTaskPoolConnection] = []

    def new_connection(self: Any) -> _FakeTaskPoolConnection:
        connection = _FakeTaskPoolConnection()
        created.append(connection)
        return connection

    monkeypatch.setattr(pool_cls, "new_connection", new_connection)
    monkeypatch.setenv("TDSVER", "5.0")
    pool = pool_cls(parameters, health_check_interval=3600.0)
    try:
        with pool.get_connection() as outer, pool.get_connection() as inner:
            assert inner is outer
        assert len(created) == 1

        first_acquired = asyncio.Event()
        second_acquired = asyncio.Event()
        seen: dict[str, Any] = {}

        async def task_a() -> None:
            with pool.get_connection() as connection:
                seen["a"] = connection
                first_acquired.set()
                await second_acquired.wait()

        async def task_b() -> None:
            await first_acquired.wait()
            with pool.get_connection() as connection:
                seen["b"] = connection
                second_acquired.set()

        await asyncio.gather(task_a(), task_b())
        assert seen["a"] is not seen["b"]
    finally:
        pool.close()

    created.clear()
    pool2 = pool_cls(parameters, health_check_interval=3600.0)
    try:
        handles: list[Any] = []

        async def use_once() -> None:
            with pool2.get_connection() as connection:
                handles.append(connection)

        await asyncio.create_task(use_once())
        await asyncio.sleep(0)
        await asyncio.create_task(use_once())
        assert handles[0] is handles[1]
        assert len(created) == 1
        assert not created[0].closed
    finally:
        pool2.close()

    created.clear()
    pool3 = pool_cls(parameters, health_check_interval=3600.0)
    try:
        barrier_ready = asyncio.Event()
        arrived = 0

        async def park_worker() -> None:
            nonlocal arrived
            with pool3.get_connection():
                arrived += 1
                if arrived == 10:
                    barrier_ready.set()
                await barrier_ready.wait()

        await asyncio.gather(*(asyncio.create_task(park_worker()) for _ in range(10)))
        await asyncio.sleep(0)
        assert len(created) == 10
        assert sum(not connection.closed for connection in created) == 8
        assert sum(connection.closed for connection in created) == 2
    finally:
        pool3.close()


@pytest.mark.parametrize("pool_key", sorted(_TASK_KEYED_POOL_SPECS))
async def test_task_keyed_sync_pool_cross_task_release_loop_thread_and_sync_threads(
    pool_key: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Task-keyed sync pools support child-to-parent release, post-loop reuse, and sync thread-local reuse."""
    adapter_name, class_name, parameters = _TASK_KEYED_POOL_SPECS[pool_key]
    pool_cls = load_adapter_attr(adapter_name, "pool", class_name)
    created: list[_FakeTaskPoolConnection] = []

    def new_connection(self: Any) -> _FakeTaskPoolConnection:
        connection = _FakeTaskPoolConnection()
        created.append(connection)
        return connection

    monkeypatch.setattr(pool_cls, "new_connection", new_connection)
    monkeypatch.setenv("TDSVER", "5.0")

    monkeypatch.setattr(_FakeTaskPoolConnection, "autocommit_state", False)
    pool = pool_cls(parameters, health_check_interval=3600.0)
    try:

        async def open_in_child() -> tuple[Any, Any]:
            lease = pool.get_connection()
            return lease, lease.__enter__()

        lease, connection = await asyncio.create_task(open_in_child())
        await asyncio.sleep(0)
        assert not connection.closed
        lease.__exit__(None, None, None)
        assert connection.rollbacks == 1
        assert not connection.closed

        async def reuse() -> Any:
            with pool.get_connection() as reused:
                return reused

        assert await asyncio.create_task(reuse()) is connection
        assert len(created) == 1

        with pool.get_connection() as parent_connection:
            child_lease, child_connection = await asyncio.create_task(open_in_child())
            await asyncio.sleep(0)
            assert child_connection is not parent_connection
            failure = RuntimeError("request failed")
            assert not child_lease.__exit__(RuntimeError, failure, None)
            assert not parent_connection.closed
        assert len(created) == 2
    finally:
        pool.close()

    monkeypatch.setattr(_FakeTaskPoolConnection, "autocommit_state", True)
    created.clear()
    pool2 = pool_cls(parameters, health_check_interval=3600.0)
    try:

        async def use() -> None:
            with pool2.get_connection():
                pass

        def run_loop() -> None:
            async def main() -> None:
                await asyncio.create_task(use())
                await asyncio.sleep(0)

            asyncio.run(main())

        thread = threading.Thread(target=run_loop)
        thread.start()
        thread.join()
        assert len(created) == 1
        pool2.size()
        assert not created[0].closed

        async def reuse_after_thread() -> Any:
            with pool2.get_connection() as reused:
                return reused

        assert await asyncio.create_task(reuse_after_thread()) is created[0]
        assert not created[0].closed
    finally:
        pool2.close()

    created.clear()
    pool3 = pool_cls(parameters, health_check_interval=3600.0)
    try:
        results: list[Any] = []

        def work() -> None:
            with pool3.get_connection() as first:
                results.append(first)
            with pool3.get_connection() as second:
                results.append(second)

        sync_thread = threading.Thread(target=work)
        sync_thread.start()
        sync_thread.join()
        assert results[0] is results[1]
        assert len(created) == 1
    finally:
        pool3.close()


async def test_pymysql_handle_left_in_server_transaction_is_retired(monkeypatch: pytest.MonkeyPatch) -> None:
    """PyMySQL retires parked task handles left with SERVER_STATUS_IN_TRANS set."""
    pool_cls = load_adapter_attr("pymysql", "pool", "PyMysqlConnectionPool")
    created: list[_FakeTaskPoolConnection] = []

    def new_connection(self: Any) -> _FakeTaskPoolConnection:
        connection = _FakeTaskPoolConnection()
        created.append(connection)
        return connection

    monkeypatch.setattr(pool_cls, "new_connection", new_connection)
    pool = pool_cls({"host": "localhost"}, health_check_interval=3600.0)
    try:

        async def finish_in_transaction() -> None:
            with pool.get_connection():
                pass
            created[0].server_status = 1

        await asyncio.create_task(finish_in_transaction())
        await asyncio.sleep(0)
        assert created[0].closed
    finally:
        pool.close()


def _make_run_tasks_helper() -> Callable[..., Any]:
    async def run_tasks(*bodies: Callable[[], Any]) -> list[Any]:
        async def wrap(body: Callable[[], Any]) -> Any:
            return body()

        return list(await asyncio.gather(*(asyncio.create_task(wrap(body)) for body in bodies)))

    return run_tasks
