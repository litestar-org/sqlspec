"""Tests for IBM Db2 DRDA (pydrda) synchronous connection pool."""

import asyncio
import threading
import time
from typing import Any, cast

import pytest

from sqlspec.adapters.pydrda.pool import PydrdaSyncConnectionPool, _is_sync_connection_open
from sqlspec.exceptions import DatabaseConnectionError, SQLSpecError
from tests.unit.adapters.test_pydrda._fakes import (
    FakeDrdaAioModule,
    FakeDrdaModule,
    FakePydrdaConnection,
    FakePydrdaCursor,
    FakePydrdaDisconnectByPeer,
    FakeSocket,
    pydrda_error,
)

FakeModules = tuple[FakeDrdaModule, FakeDrdaAioModule]

_BASE_CONFIG: dict[str, Any] = {
    "host": "db2.local",
    "port": 50000,
    "database": "TESTDB",
    "user": "db2inst1",
    "password": "test-token-placeholder",
}


class _ErrorFilenoSocket:
    """Fake socket whose ``fileno()`` raises a configured exception."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    def fileno(self) -> int:
        """Raise the configured socket inspection error."""
        raise self._error


class _StubConnection:
    """Minimal connection stand-in for socket and ``is_connect`` liveness checks."""

    def __init__(self, *, sock: Any = None, has_sock: bool = True, is_connect_value: bool | None = True) -> None:
        if has_sock:
            self.sock = sock
        self._is_connect_value = is_connect_value

    def is_connect(self) -> bool:
        """Return the configured liveness flag."""
        return bool(self._is_connect_value)


@pytest.mark.parametrize(
    ("autocommit", "schema", "expected_sql", "expected_commits"),
    [
        (True, "app", 'SET CURRENT SCHEMA "APP"', 1),
        (False, "app", 'SET CURRENT SCHEMA "APP"', 0),
        (True, '"MixedCase"', 'SET CURRENT SCHEMA "MixedCase"', 1),
    ],
)
def test_sync_pool_lazy_connect_schema_and_hook(
    fake_drda: FakeModules, autocommit: bool, schema: str, expected_sql: str, expected_commits: int
) -> None:
    """Pool connects lazily, sets schema before running hook, and commits setup when autocommit is enabled."""
    fake_module, _ = fake_drda
    connection = FakePydrdaConnection()
    fake_module._scripted.append(connection)
    hook_snapshots: list[tuple[object, list[tuple[str, Any]], int]] = []

    def on_create(conn: Any) -> None:
        hook_snapshots.append((conn, list(conn.executed), conn.commits))

    pool = PydrdaSyncConnectionPool(
        {**_BASE_CONFIG, "current_schema": schema, "autocommit": autocommit, "timeout": 15.0},
        recycle_seconds=0,
        health_check_interval=999.0,
        on_connection_create=on_create,
    )

    assert fake_module.connect_calls == []
    assert pool.size() == 0
    assert pool.checked_out() == 0

    acquired = pool.acquire()

    assert cast("object", acquired) is connection
    assert fake_module.connect_calls == [
        {
            "host": "db2.local",
            "database": "TESTDB",
            "port": 50000,
            "use_ssl": False,
            "user": "db2inst1",
            "password": "test-token-placeholder",
            "timeout": 15.0,
        }
    ]
    assert hook_snapshots == [(connection, [(expected_sql, None)], expected_commits)]
    assert len(connection.cursors) == 1
    assert connection.cursors[0].closed is True
    assert pool.size() == 1
    assert pool.checked_out() == 1


@pytest.mark.parametrize(
    ("setup_error", "expected_error_type", "fail_in_hook", "fail_in_commit"),
    [
        (pydrda_error(-204, "42704", "schema not found"), SQLSpecError, False, False),
        (FakePydrdaDisconnectByPeer("peer closed during commit"), DatabaseConnectionError, False, True),
        (pydrda_error(-30081, "08001", "hook comm failure"), DatabaseConnectionError, True, False),
        (RuntimeError("hook rejected connection"), RuntimeError, True, False),
    ],
)
def test_sync_pool_new_connection_closes_on_setup_error(
    fake_drda: FakeModules,
    setup_error: BaseException,
    expected_error_type: type[BaseException],
    fail_in_hook: bool,
    fail_in_commit: bool,
) -> None:
    """Any schema, commit, or hook error closes the physical connection and maps driver errors."""
    fake_module, _ = fake_drda
    cursors = [FakePydrdaCursor(error=setup_error)] if not fail_in_hook and not fail_in_commit else None
    connection = FakePydrdaConnection(cursors=cursors, commit_error=setup_error if fail_in_commit else None)
    fake_module._scripted.append(connection)

    def failing_hook(_conn: Any) -> None:
        if fail_in_hook:
            raise setup_error

    pool = PydrdaSyncConnectionPool(
        {**_BASE_CONFIG, "current_schema": "app", "autocommit": True}, on_connection_create=failing_hook
    )

    with pytest.raises(expected_error_type) as exc_info:
        pool.new_connection()

    assert connection.closed is True
    assert pool.size() == 0
    if expected_error_type is not RuntimeError:
        assert exc_info.value.__cause__ is setup_error


@pytest.mark.parametrize(
    ("connection", "expected_open"),
    [
        (_StubConnection(sock=FakeSocket(fd=7), is_connect_value=True), True),
        (_StubConnection(sock=None, is_connect_value=True), False),
        (_StubConnection(sock=_ErrorFilenoSocket(OSError("bad fd")), is_connect_value=True), False),
        (_StubConnection(sock=_ErrorFilenoSocket(ValueError("closed fd")), is_connect_value=True), False),
        (_StubConnection(sock=FakeSocket(fd=7), is_connect_value=False), False),
        (_StubConnection(has_sock=False, is_connect_value=False), False),
        (_StubConnection(has_sock=False, is_connect_value=True), True),
    ],
)
def test_is_sync_connection_open_variants(connection: Any, expected_open: bool) -> None:
    """Socket liveness helper validates both socket file descriptor state and ``is_connect()``."""
    assert _is_sync_connection_open(connection) is expected_open


def test_sync_pool_detects_closed_socket_despite_true_is_connect_on_acquire(fake_drda: FakeModules) -> None:
    """Externally closed pydrda connection with ``is_connect() == True`` is replaced on ``acquire()``."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)

    acquired_first = pool.acquire()
    assert cast("object", acquired_first) is first
    pool.release(acquired_first)

    first.close()
    assert first.sock.fileno() == -1
    assert first.is_connect() is True
    assert _is_sync_connection_open(first) is False

    acquired_second = pool.acquire()
    assert cast("object", acquired_second) is second
    assert len(fake_module.connect_calls) == 2
    assert pool.size() == 1


def test_sync_pool_detects_closed_socket_despite_true_is_connect_on_release(fake_drda: FakeModules) -> None:
    """Externally closed connection is retired without rollback on ``release()`` and replaced on next acquire."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)

    acquired_first = pool.acquire()
    assert cast("object", acquired_first) is first

    first.close()
    assert first.sock.fileno() == -1
    assert first.is_connect() is True

    pool.release(acquired_first)
    assert first.rollbacks == 0
    assert pool.size() == 0
    assert pool.checked_out() == 0

    acquired_second = pool.acquire()
    assert cast("object", acquired_second) is second
    assert len(fake_module.connect_calls) == 2
    assert pool.size() == 1


@pytest.mark.parametrize(
    "ping_error",
    [
        pydrda_error(-900, "08003", "connection severed"),
        FakePydrdaDisconnectByPeer("peer reset"),
        RuntimeError("connection lost"),
    ],
)
def test_sync_pool_recycles_failed_health_check(fake_drda: FakeModules, ping_error: BaseException) -> None:
    """Failed ``SYSIBM.SYSDUMMY1`` ping closes the cursor, retires the dead connection, and opens a fresh one."""
    fake_module, _ = fake_drda
    failing_cursor = FakePydrdaCursor(error=ping_error)
    first = FakePydrdaConnection(cursors=[failing_cursor])
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=-1.0)

    conn1 = pool.acquire()
    assert cast("object", conn1) is first
    pool.release(conn1)
    assert cast("object", pool.acquire()) is second
    assert first.closed is True
    assert failing_cursor.executed == [("SELECT 1 FROM SYSIBM.SYSDUMMY1", None)]
    assert failing_cursor.closed is True
    assert len(fake_module.connect_calls) == 2
    assert pool.size() == 1


def test_sync_pool_healthy_ping_rolls_back_implicit_uow(fake_drda: FakeModules) -> None:
    """Successful idle health ping closes its cursor and rolls back so no open UOW remains."""
    fake_module, _ = fake_drda
    ping_cursor = FakePydrdaCursor(rows=[(1,)])
    first = FakePydrdaConnection(cursors=[ping_cursor])
    fake_module._scripted.append(first)

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=-1.0)

    conn1 = pool.acquire()
    assert cast("object", conn1) is first
    pool.release(conn1)
    assert first.rollbacks == 1
    assert cast("object", pool.acquire()) is first
    assert ping_cursor.executed == [("SELECT 1 FROM SYSIBM.SYSDUMMY1", None)]
    assert ping_cursor.closed is True
    assert first.rollbacks == 2
    assert first.in_transaction is False
    assert len(fake_module.connect_calls) == 1


def test_sync_pool_health_ping_rollback_failure_replaces_connection(fake_drda: FakeModules) -> None:
    """A ping whose trailing rollback fails retires the unhealthy connection and opens a replacement."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection(cursors=[FakePydrdaCursor(rows=[(1,)])])
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=-1.0)

    conn1 = pool.acquire()
    assert cast("object", conn1) is first
    pool.release(conn1)
    first.rollback_error = FakePydrdaDisconnectByPeer("lost on rollback")
    assert cast("object", pool.acquire()) is second
    assert first.closed is True
    assert pool.size() == 1


def test_sync_pool_recycles_exceeded_recycle_time(fake_drda: FakeModules) -> None:
    """Connection exceeding ``recycle_seconds`` is closed and replaced on next acquire."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=10, health_check_interval=999.0)

    conn1 = pool.acquire()
    assert cast("object", conn1) is first
    pool.release(conn1)

    pool._current_holder().created_at = time.time() - 20

    conn2 = pool.acquire()
    assert cast("object", conn2) is second
    assert first.closed is True
    assert pool.size() == 1


@pytest.mark.parametrize("trigger", ["health_check", "recycle"])
def test_sync_pool_nested_acquire_skips_health_check_and_recycle(fake_drda: FakeModules, trigger: str) -> None:
    """Nested ``acquire()`` with ``holder.depth > 0`` does not ping, roll back, or recycle the outer connection."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(
        _BASE_CONFIG,
        recycle_seconds=10 if trigger == "recycle" else 0,
        health_check_interval=0.0 if trigger == "health_check" else 999.0,
    )

    outer = pool.acquire()
    assert cast("object", outer) is first
    holder = pool._current_holder()
    assert holder.depth == 1

    cursor = first.cursor()
    cursor.execute("INSERT INTO ITEMS VALUES (1)")
    cursor.close()
    if trigger == "recycle":
        holder.created_at = time.time() - 20
    else:
        holder.last_used = time.time() - 5

    inner = pool.acquire()

    assert cast("object", inner) is first
    assert holder.depth == 2
    assert first.closed is False
    assert first.rollbacks == 0
    assert first.in_transaction is True
    assert first.executed == [("INSERT INTO ITEMS VALUES (1)", None)]
    assert len(fake_module.connect_calls) == 1

    pool.release(inner)
    assert first.rollbacks == 0
    pool.release(outer)
    assert first.rollbacks == 1
    pool.close()


@pytest.mark.parametrize("autocommit", [True, False])
def test_sync_pool_release_unconditionally_rolls_back_outermost_uow(fake_drda: FakeModules, autocommit: bool) -> None:
    """Outermost release always rolls back DRDA's manual-commit UOW regardless of autocommit setting."""
    fake_module, _ = fake_drda
    connection = FakePydrdaConnection()
    fake_module._scripted.append(connection)

    pool = PydrdaSyncConnectionPool(
        {**_BASE_CONFIG, "autocommit": autocommit}, recycle_seconds=0, health_check_interval=999.0
    )

    outer = pool.acquire()
    inner = pool.acquire()
    assert cast("object", outer) is connection
    assert cast("object", inner) is connection

    cursor = connection.cursor()
    cursor.execute("INSERT INTO ITEMS VALUES (1)")
    cursor.close()
    assert connection.in_transaction is True

    pool.release(inner)
    assert connection.rollbacks == 0
    assert connection.in_transaction is True

    pool.release(outer)
    assert connection.rollbacks == 1
    assert connection.in_transaction is False
    assert connection.closed is False
    assert pool.size() == 1


@pytest.mark.parametrize(
    "rollback_error",
    [FakePydrdaDisconnectByPeer("peer reset on rollback"), pydrda_error(-30081, "08001", "comm failure on rollback")],
)
def test_sync_pool_release_rollback_failure_retires_and_propagates(
    fake_drda: FakeModules, rollback_error: BaseException
) -> None:
    """Failed rollback on checkin retires and closes the connection before re-raising."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection(rollback_error=rollback_error)
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)
    acquired = pool.acquire()
    assert cast("object", acquired) is first

    with pytest.raises(type(rollback_error)) as exc_info:
        pool.release(acquired)

    assert exc_info.value is rollback_error
    assert first.closed is True
    assert pool.size() == 0
    assert pool.checked_out() == 0
    assert cast("object", pool.acquire()) is second


@pytest.mark.parametrize(
    "connect_error",
    [
        pydrda_error(-30081, "08001", "communication error"),
        FakePydrdaDisconnectByPeer("disconnected during handshake"),
        OSError("connection refused"),
    ],
)
@pytest.mark.parametrize("method_name", ["new_connection", "acquire"])
def test_sync_pool_connect_error_mapping(
    fake_drda: FakeModules, connect_error: BaseException, method_name: str
) -> None:
    """Connection errors from ``drda.connect`` map to ``DatabaseConnectionError`` with original cause chained."""
    fake_module, _ = fake_drda
    fake_module.connect_error = connect_error

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG)

    with pytest.raises(DatabaseConnectionError) as exc_info:
        getattr(pool, method_name)()

    assert exc_info.value.__cause__ is connect_error
    assert pool.size() == 0


def test_sync_pool_get_connection_context_manager_success_and_error(fake_drda: FakeModules) -> None:
    """``get_connection()`` rolls back on normal exit and retires the connection on outermost error."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)

    with pool.get_connection() as conn:
        assert cast("object", conn) is first
        assert pool.checked_out() == 1

    assert first.rollbacks == 1
    assert first.closed is False

    with pytest.raises(ValueError, match="boom"), pool.get_connection() as conn:
        assert cast("object", conn) is first
        raise ValueError("boom")

    assert first.closed is True
    assert pool.size() == 0
    assert pool.checked_out() == 0

    with pool.get_connection() as conn:
        assert cast("object", conn) is second


def test_sync_pool_retire_connection_marks_holder_closed(fake_drda: FakeModules) -> None:
    """``_retire_connection()`` marks the owning holder closed, removes from registry, and closes connection."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)
    acquired = pool.acquire()
    holder = pool._current_holder()
    assert cast("object", acquired) is first
    assert holder.closed is False

    pool._retire_connection(acquired)

    assert holder.closed is True
    assert first.closed is True
    assert pool.size() == 0
    assert cast("object", pool.acquire()) is second
    assert holder.closed is False


def test_sync_pool_close_clears_all_threads_and_reopens_fresh(fake_drda: FakeModules) -> None:
    """``close()`` closes connections across all threads and invalidates existing holders."""
    fake_module, _ = fake_drda
    main_conn = FakePydrdaConnection()
    worker_conn = FakePydrdaConnection()
    replacement_conn = FakePydrdaConnection()
    fake_module._scripted.extend([main_conn, worker_conn, replacement_conn])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)
    assert cast("object", pool.acquire()) is main_conn

    worker_seen: list[object] = []

    def worker() -> None:
        worker_seen.append(pool.acquire())

    thread = threading.Thread(target=worker)
    thread.start()
    thread.join()

    assert worker_seen == [worker_conn]
    assert pool.size() == 2

    pool.close()

    assert main_conn.closed is True
    assert worker_conn.closed is True
    assert pool.size() == 0
    assert pool.checked_out() == 0
    assert cast("object", pool.acquire()) is replacement_conn
    assert pool.size() == 1


def test_sync_pool_task_isolation_and_idle_parking(fake_drda: FakeModules) -> None:
    """Async tasks own distinct sync connections and park released open connections when tasks finish."""
    fake_module, _ = fake_drda
    first = FakePydrdaConnection()
    second = FakePydrdaConnection()
    fake_module._scripted.extend([first, second])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)

    async def exercise() -> tuple[object, object, object]:
        ready = asyncio.Event()
        proceed = asyncio.Event()

        async def first_task() -> object:
            conn = pool.acquire()
            ready.set()
            await proceed.wait()
            pool.release(conn)
            return cast("object", conn)

        async def second_task() -> object:
            await ready.wait()
            conn = pool.acquire()
            proceed.set()
            pool.release(conn)
            return cast("object", conn)

        task_a = asyncio.create_task(first_task())
        task_b = asyncio.create_task(second_task())
        conn_a, conn_b = await asyncio.gather(task_a, task_b)

        async def third_task() -> object:
            conn = pool.acquire()
            pool.release(conn)
            return cast("object", conn)

        conn_c = await asyncio.create_task(third_task())
        return conn_a, conn_b, conn_c

    conn_a, conn_b, conn_c = asyncio.run(exercise())

    assert conn_a is first
    assert conn_b is second
    assert conn_c in (first, second)
    assert len(fake_module.connect_calls) == 2
    pool.close()


def test_sync_pool_teardown_forces_socket_close_when_protocol_close_raises(fake_drda: FakeModules) -> None:
    """Pool teardown closes ``connection.sock`` even when ``Connection.close()`` raises before closing it."""

    class _EarlyRaisingSyncConn(FakePydrdaConnection):
        def close(self) -> None:
            msg = "RDBRLLBCK send failed"
            raise BrokenPipeError(msg)

    fake_module, _ = fake_drda
    retired_conn = _EarlyRaisingSyncConn()
    setup_fail_conn = _EarlyRaisingSyncConn()
    fake_module._scripted.extend([retired_conn, setup_fail_conn])

    pool = PydrdaSyncConnectionPool(_BASE_CONFIG, recycle_seconds=0, health_check_interval=999.0)
    acquired = pool.acquire()
    assert cast("object", acquired) is retired_conn
    assert _is_sync_connection_open(retired_conn) is True

    pool.close()
    assert retired_conn.sock.closed is True
    assert _is_sync_connection_open(retired_conn) is False

    def _fail_hook(_conn: Any) -> None:
        msg = "hook boom"
        raise RuntimeError(msg)

    failing_pool = PydrdaSyncConnectionPool(_BASE_CONFIG, on_connection_create=_fail_hook)
    with pytest.raises(RuntimeError, match="hook boom"):
        failing_pool.new_connection()
    assert setup_fail_conn.sock.closed is True
    assert _is_sync_connection_open(setup_fail_conn) is False
