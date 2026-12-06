"""Unit tests for the native asyncio pyDRDA connection pool."""

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

import drda
import pytest

from sqlspec.adapters.pydrda import _typing as typing_module
from sqlspec.adapters.pydrda import pool as pool_module
from sqlspec.adapters.pydrda.pool import (
    PydrdaAsyncConnectionPool,
    PydrdaAsyncPoolConnectionContext,
    _is_async_connection_open,
)
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError, SQLSpecError

pytestmark = pytest.mark.anyio


class FakeClock:
    """Controllable monotonic clock for deterministic recycle and ping tests."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeTransport:
    """Minimal asyncio transport double exposing ``is_closing``."""

    def __init__(self, *, closing: bool = False) -> None:
        self.closing = closing

    def is_closing(self) -> bool:
        return self.closing


class FakeWriter:
    """Minimal asyncio ``StreamWriter`` double exposing ``is_closing`` and ``transport``."""

    def __init__(self, *, closing: bool = False, transport_closing: bool = False) -> None:
        self.closing = closing
        self.transport = FakeTransport(closing=transport_closing)

    def is_closing(self) -> bool:
        return self.closing


class FakeAsyncSocketStream:
    """Minimal double for ``drda.aio.connection.AsyncSocketStream``."""

    def __init__(self, *, writer: FakeWriter | None = None, fd: int | None = None) -> None:
        self._writer = writer if writer is not None else FakeWriter()
        self._fd = fd

    def fileno(self) -> int:
        if self._fd is None:
            return 10
        return self._fd


class FakeAsyncCursor:
    """Async cursor double recording executed SQL and close lifecycle."""

    def __init__(
        self,
        connection: "FakePydrdaAsyncConnection",
        *,
        execute_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self.connection = connection
        self.execute_error = execute_error
        self.close_error = close_error
        self.closed = False

    async def execute(self, sql: str, params: Any = None) -> None:
        self.connection.executed_sql.append(sql)
        if self.execute_error is not None:
            raise self.execute_error

    async def fetchone(self) -> tuple[int]:
        return (1,)

    async def close(self) -> None:
        self.closed = True
        self.connection.closed_cursors += 1
        if self.close_error is not None:
            raise self.close_error


class FakePydrdaAsyncConnection:
    """Double for ``drda.aio.AsyncConnection`` modeling the stale ``is_connect`` quirk."""

    def __init__(
        self,
        *,
        async_cursor_factory: bool = False,
        execute_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
        close_error: BaseException | None = None,
        is_connect_value: bool = True,
    ) -> None:
        self.async_cursor_factory = async_cursor_factory
        self.execute_error = execute_error
        self.rollback_error = rollback_error
        self.close_error = close_error
        self.is_connect_value = is_connect_value
        self.writer: FakeWriter | None = FakeWriter()
        self.sock: Any = FakeAsyncSocketStream()
        self.executed_sql: list[str] = []
        self.cursors: list[FakeAsyncCursor] = []
        self.closed_cursors = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0
        self.closed = False

    def is_connect(self) -> bool:
        return self.is_connect_value

    def cursor(self) -> Any:
        if self.async_cursor_factory:
            return self._async_cursor()
        return self._build_cursor()

    async def _async_cursor(self) -> FakeAsyncCursor:
        return self._build_cursor()

    def _build_cursor(self) -> FakeAsyncCursor:
        cursor = FakeAsyncCursor(self, execute_error=self.execute_error)
        self.cursors.append(cursor)
        return cursor

    async def commit(self) -> None:
        self.commit_count += 1

    async def rollback(self) -> None:
        self.rollback_count += 1
        if self.rollback_error is not None:
            raise self.rollback_error

    async def close(self) -> None:
        self.close_count += 1
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


class FakeDrdaAioModule:
    """Controllable replacement for ``drda.aio`` capturing native connect calls."""

    def __init__(self, factory: Callable[[], FakePydrdaAsyncConnection] | None = None) -> None:
        self.factory = factory or FakePydrdaAsyncConnection
        self.connect_calls: list[dict[str, Any]] = []
        self.connections: list[FakePydrdaAsyncConnection] = []
        self.connect_error: BaseException | None = None
        self.connect_hook: Callable[[dict[str, Any]], Awaitable[None]] | None = None

    async def connect(self, **kwargs: Any) -> FakePydrdaAsyncConnection:
        self.connect_calls.append(dict(kwargs))
        if self.connect_hook is not None:
            await self.connect_hook(kwargs)
        if self.connect_error is not None:
            raise self.connect_error
        conn = self.factory()
        self.connections.append(conn)
        return conn


def _install_fake_drda_aio(
    monkeypatch: pytest.MonkeyPatch, factory: Callable[[], FakePydrdaAsyncConnection] | None = None
) -> FakeDrdaAioModule:
    fake_aio = FakeDrdaAioModule(factory=factory)
    fake_drda = SimpleNamespace(aio=fake_aio, connect=typing_module.drda.connect)
    monkeypatch.setattr(typing_module, "drda", fake_drda)
    return fake_aio


async def test_acquire_connects_natively_reuses_lifo_and_ignores_unknown_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pool calls ``drda.aio.connect`` without thread offload, reuses LIFO, and ignores unknown connections."""
    fake_aio = _install_fake_drda_aio(monkeypatch)

    async def _forbid_to_thread(*args: Any, **kwargs: Any) -> Any:
        msg = "asyncio.to_thread must not be called by PydrdaAsyncConnectionPool"
        raise AssertionError(msg)

    monkeypatch.setattr(asyncio, "to_thread", _forbid_to_thread)

    pool = PydrdaAsyncConnectionPool({
        "host": "db2.internal",
        "database": "TESTDB",
        "user": "app",
        "password": "test-token-placeholder",
    })
    try:
        first = await pool.acquire()
        await pool.release(first)
        assert await pool.acquire() is first
        assert pool.size() == 1

        second = await pool.acquire()
        await pool.release(first)
        await pool.release(second)
        assert await pool.acquire() is second
        assert await pool.acquire() is first
        assert (pool.size(), pool.checked_out(), len(fake_aio.connect_calls)) == (2, 2, 2)
        assert fake_aio.connect_calls[0]["host"] == "db2.internal"
        assert fake_aio.connect_calls[0]["database"] == "TESTDB"

        unknown = FakePydrdaAsyncConnection()
        await pool.release(unknown)
        assert (pool.size(), pool.checked_out(), unknown.close_count, unknown.rollback_count) == (2, 2, 0, 0)
    finally:
        await pool.close()


async def test_get_connection_context_manager_releases_on_normal_and_error_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``get_connection()`` yields a connection and releases it on both normal exit and exceptions."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"})
    try:
        ctx = pool.get_connection()
        assert isinstance(ctx, PydrdaAsyncPoolConnectionContext)
        async with ctx as conn:
            assert pool.checked_out() == 1
        assert pool.checked_out() == 0
        assert await pool.acquire() is conn
        await pool.release(conn)

        with pytest.raises(RuntimeError, match="boom"):
            async with pool.get_connection() as err_conn:
                err_conn.rollback_error = OSError("broken during rollback")
                assert pool.checked_out() == 1
                msg = "boom"
                raise RuntimeError(msg)
        assert pool.checked_out() == 0
        assert pool.size() == 0
    finally:
        await pool.close()


async def test_max_size_bounds_connections_and_raises_connection_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Second waiter times out while single permit is held, then acquires after release."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=1, acquire_timeout=0.05)
    try:
        held = await pool.acquire()
        with pytest.raises(ConnectionTimeoutError, match=r"Timed out after 0\.05s"):
            await pool.acquire()
        assert (pool.size(), pool.checked_out()) == (1, 1)
        await pool.release(held)
        assert await pool.acquire() is held
    finally:
        await pool.close()


async def test_concurrent_acquires_never_exceed_max_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """Six concurrent tasks sharing ``max_size=2`` never open more than two physical connections."""
    fake_aio = _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=2, acquire_timeout=2.0)
    peak = 0

    async def worker() -> None:
        nonlocal peak
        conn = await pool.acquire()
        peak = max(peak, pool.size())
        await asyncio.sleep(0.01)
        await pool.release(conn)

    try:
        await asyncio.gather(*(worker() for _ in range(6)))
        assert (peak, len(fake_aio.connect_calls), pool.checked_out(), pool.size()) == (2, 2, 0, 2)
    finally:
        await pool.close()


async def test_cancelled_waiter_does_not_leak_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancelling a blocked waiter leaves the capacity permit available for subsequent callers."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=1, acquire_timeout=5.0)
    try:
        held = await pool.acquire()
        waiter = asyncio.create_task(pool.acquire())
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        await pool.release(held)
        reacquired = await pool.acquire()
        assert reacquired is held
        await pool.release(reacquired)
    finally:
        await pool.close()


def _break_writer_is_closing(conn: FakePydrdaAsyncConnection) -> None:
    assert conn.writer is not None
    conn.writer.closing = True


def _break_transport_is_closing(conn: FakePydrdaAsyncConnection) -> None:
    assert conn.writer is not None
    conn.writer.transport.closing = True


def _break_sock_writer_is_closing(conn: FakePydrdaAsyncConnection) -> None:
    conn.sock._writer.closing = True


def _break_sock_writer_none(conn: FakePydrdaAsyncConnection) -> None:
    conn.sock._writer = None


def _break_sock_fd_negative(conn: FakePydrdaAsyncConnection) -> None:
    conn.sock._fd = -1


def _break_sock_none(conn: FakePydrdaAsyncConnection) -> None:
    conn.sock = None


@pytest.mark.parametrize(
    "corrupt_transport",
    [
        pytest.param(_break_writer_is_closing, id="writer-is-closing"),
        pytest.param(_break_transport_is_closing, id="transport-is-closing"),
        pytest.param(_break_sock_writer_is_closing, id="sock-private-writer-closing"),
        pytest.param(_break_sock_writer_none, id="sock-private-writer-none"),
        pytest.param(_break_sock_fd_negative, id="sock-fd-negative"),
        pytest.param(_break_sock_none, id="sock-none"),
    ],
)
async def test_closed_transport_quirk_detected_on_checkout_and_release(
    monkeypatch: pytest.MonkeyPatch, corrupt_transport: Callable[[FakePydrdaAsyncConnection], None]
) -> None:
    """Closed transports are rejected on checkout and release even while ``is_connect()`` returns ``True``."""
    fake_aio = _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB"}, max_size=1, health_check_interval=600.0
    )
    try:
        first = await pool.acquire()
        await pool.release(first)
        corrupt_transport(first)
        assert first.is_connect() is True
        assert _is_async_connection_open(first) is False

        second = await pool.acquire()
        assert second is not first
        assert first.close_count == 1
        assert len(fake_aio.connect_calls) == 2

        corrupt_transport(second)
        second.close_error = OSError("transport already closed")
        assert second.is_connect() is True
        await pool.release(second)
        assert second.rollback_count == 0
        assert second.close_count == 1
        assert (pool.size(), pool.checked_out()) == (0, 0)

        third = await pool.acquire()
        assert third is not second
        assert len(fake_aio.connect_calls) == 3
        await pool.release(third)
    finally:
        await pool.close()


@pytest.mark.parametrize(
    ("conn_factory", "expected_open"),
    [
        pytest.param(lambda: SimpleNamespace(is_connect=lambda: True), True, id="minimal-open"),
        pytest.param(lambda: SimpleNamespace(is_connect=lambda: False), False, id="is-connect-false"),
        pytest.param(
            lambda: SimpleNamespace(sock=SimpleNamespace(fileno=lambda: (_ for _ in ()).throw(OSError("bad fd")))),
            False,
            id="fileno-raises-oserror",
        ),
        pytest.param(
            lambda: SimpleNamespace(sock=SimpleNamespace(writer=FakeWriter(closing=True))),
            False,
            id="sock-public-writer-closing",
        ),
        pytest.param(lambda: SimpleNamespace(sock=SimpleNamespace(writer=None)), False, id="sock-public-writer-none"),
    ],
)
async def test_is_async_connection_open_edge_cases(conn_factory: Callable[[], Any], expected_open: bool) -> None:
    """``_is_async_connection_open`` handles minimal doubles, false ``is_connect``, and fd errors."""
    assert _is_async_connection_open(conn_factory()) is expected_open


async def test_idle_health_ping_reuses_healthy_and_replaces_failing_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Health ping executes ``SYSIBM.SYSDUMMY1``, closes cursor outside ``except``, and rolls back UOW."""
    clock = FakeClock()
    monkeypatch.setattr(pool_module.time, "monotonic", clock.monotonic)
    fake_aio = _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB"}, health_check_interval=10.0, recycle_seconds=0
    )
    try:
        conn = await pool.acquire()
        await pool.release(conn)
        assert conn.rollback_count == 1

        clock.advance(11.0)
        reused = await pool.acquire()
        assert reused is conn
        assert conn.executed_sql == ["SELECT 1 FROM SYSIBM.SYSDUMMY1"]
        assert conn.closed_cursors == 1
        assert conn.rollback_count == 2
        await pool.release(reused)

        conn.execute_error = drda.OperationalError("08003:Lost connection")
        clock.advance(11.0)
        replacement = await pool.acquire()
        assert replacement is not conn
        assert conn.closed_cursors == 2
        assert conn.close_count == 1
        assert len(fake_aio.connect_calls) == 2
        await pool.release(replacement)
    finally:
        await pool.close()


async def test_recycle_seconds_replaces_expired_connection_via_monotonic_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connections older than ``recycle_seconds`` are closed and replaced on checkout."""
    clock = FakeClock()
    monkeypatch.setattr(pool_module.time, "monotonic", clock.monotonic)
    fake_aio = _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB"}, recycle_seconds=60, health_check_interval=600.0
    )
    try:
        conn = await pool.acquire()
        await pool.release(conn)
        clock.advance(61.0)

        fresh = await pool.acquire()
        assert fresh is not conn
        assert conn.close_count == 1
        assert len(fake_aio.connect_calls) == 2
        await pool.release(fresh)
    finally:
        await pool.close()


@pytest.mark.parametrize(
    "autocommit", [pytest.param(True, id="autocommit-true"), pytest.param(False, id="autocommit-false")]
)
async def test_release_unconditionally_rolls_back_and_failed_rollback_discards_and_propagates(
    monkeypatch: pytest.MonkeyPatch, autocommit: bool
) -> None:
    """Normal release always awaits ``rollback()``; failed rollback discards, frees permit, and propagates error."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB", "autocommit": autocommit}, max_size=1)
    try:
        conn = await pool.acquire()
        await pool.release(conn)
        assert conn.rollback_count == 1
        assert (pool.size(), pool.checked_out()) == (1, 0)

        reacquired = await pool.acquire()
        assert reacquired is conn
        reacquired.rollback_error = OSError("connection reset by peer")
        reacquired.close_error = OSError("already dead")
        with pytest.raises(OSError, match="connection reset by peer"):
            await pool.release(reacquired)

        assert reacquired.close_count == 1
        assert (pool.size(), pool.checked_out()) == (0, 0)

        fresh = await pool.acquire()
        assert fresh is not reacquired
        await pool.release(fresh)
    finally:
        await pool.close()


async def test_discard_frees_capacity_even_when_close_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """``discard()`` closes the connection and releases capacity in ``finally`` even on close errors."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=1)
    try:
        conn = await pool.acquire()
        conn.close_error = OSError("socket close failure")
        with pytest.raises(OSError, match="socket close failure"):
            await pool.discard(conn)

        assert (pool.size(), pool.checked_out()) == (0, 0)
        fresh = await pool.acquire()
        assert fresh is not conn
        await pool.release(fresh)
    finally:
        await pool.close()


async def test_pool_close_closes_idle_immediately_and_checked_out_on_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Closing a pool closes idle connections immediately and checked-out connections upon release."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=2)
    idle_conn = await pool.acquire()
    active_conn = await pool.acquire()
    await pool.release(idle_conn)
    assert (pool.size(), pool.checked_out()) == (2, 1)

    await pool.close()
    assert idle_conn.close_count == 1
    assert active_conn.close_count == 0
    assert (pool.size(), pool.checked_out()) == (1, 1)

    with pytest.raises(DatabaseConnectionError, match="closed"):
        await pool.acquire()

    await pool.release(active_conn)
    assert active_conn.close_count == 1
    assert (pool.size(), pool.checked_out()) == (0, 0)


async def test_pool_close_while_connect_in_flight_closes_new_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Closing the pool while a connection is opening closes the new connection and raises."""
    connect_started = asyncio.Event()
    allow_connect = asyncio.Event()
    fake_aio = _install_fake_drda_aio(monkeypatch)

    async def _slow_connect(_kwargs: dict[str, Any]) -> None:
        connect_started.set()
        await allow_connect.wait()

    fake_aio.connect_hook = _slow_connect
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=1)

    task = asyncio.create_task(pool.acquire())
    await connect_started.wait()
    await pool.close()
    allow_connect.set()

    with pytest.raises(DatabaseConnectionError, match="closed"):
        await task
    assert len(fake_aio.connections) == 1
    assert fake_aio.connections[0].close_count == 1
    assert (pool.size(), pool.checked_out()) == (0, 0)


@pytest.mark.parametrize(
    ("async_cursor_factory", "autocommit", "expected_commits", "async_hook"),
    [
        pytest.param(False, True, 1, True, id="sync-cursor-autocommit-async-hook"),
        pytest.param(False, False, 0, False, id="sync-cursor-manual-sync-hook"),
        pytest.param(True, True, 1, False, id="async-cursor-autocommit-sync-hook"),
        pytest.param(True, False, 0, True, id="async-cursor-manual-async-hook"),
    ],
)
async def test_new_connection_sets_schema_and_runs_callbacks(
    monkeypatch: pytest.MonkeyPatch,
    async_cursor_factory: bool,
    autocommit: bool,
    expected_commits: int,
    async_hook: bool,
) -> None:
    """``new_connection()`` executes ``SET CURRENT SCHEMA``, commits when autocommit is enabled, and runs hooks."""
    _install_fake_drda_aio(
        monkeypatch, factory=lambda: FakePydrdaAsyncConnection(async_cursor_factory=async_cursor_factory)
    )
    hook_calls: list[Any] = []

    async def _async_callback(conn: Any) -> None:
        hook_calls.append(conn)

    def _sync_callback(conn: Any) -> None:
        hook_calls.append(conn)

    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB", "current_schema": "APP_SCHEMA", "autocommit": autocommit},
        on_connection_create=_async_callback if async_hook else _sync_callback,
    )
    conn = await pool.new_connection()
    assert conn.executed_sql == ['SET CURRENT SCHEMA "APP_SCHEMA"']
    assert conn.closed_cursors == 1
    assert conn.commit_count == expected_commits
    assert hook_calls == [conn]


async def test_health_ping_cancellation_closes_cursor_and_frees_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancellation during an idle health ping closes cursor and connection and frees pool capacity."""
    clock = FakeClock()
    monkeypatch.setattr(pool_module.time, "monotonic", clock.monotonic)
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB"}, max_size=1, health_check_interval=10.0
    )
    try:
        conn = await pool.acquire()
        await pool.release(conn)
        conn.execute_error = asyncio.CancelledError()
        clock.advance(11.0)

        with pytest.raises(asyncio.CancelledError):
            await pool.acquire()

        assert conn.closed_cursors == 1
        assert conn.close_count == 1
        assert (pool.size(), pool.checked_out()) == (0, 0)

        fresh = await pool.acquire()
        assert fresh is not conn
        await pool.release(fresh)
    finally:
        await pool.close()


async def test_close_while_waiter_blocked_raises_database_connection_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Waiters unblocked after ``close()`` raise ``DatabaseConnectionError`` and free their permit."""
    _install_fake_drda_aio(monkeypatch)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=1, acquire_timeout=5.0)
    held = await pool.acquire()
    waiter = asyncio.create_task(pool.acquire())
    await asyncio.sleep(0.01)

    await pool.close()
    await pool.release(held)

    with pytest.raises(DatabaseConnectionError, match="closed"):
        await waiter
    assert (pool.size(), pool.checked_out()) == (0, 0)


@pytest.mark.parametrize(
    ("fail_stage", "expected_exc"),
    [
        pytest.param("connect", SQLSpecError, id="connect-driver-error"),
        pytest.param("schema", SQLSpecError, id="schema-driver-error"),
        pytest.param("hook", RuntimeError, id="hook-runtime-error"),
    ],
)
async def test_new_connection_closes_on_setup_failure_and_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, fail_stage: str, expected_exc: type[BaseException]
) -> None:
    """Driver errors are mapped to ``SQLSpecError`` and partially set-up connections are always closed."""
    fake_aio = _install_fake_drda_aio(
        monkeypatch,
        factory=lambda: FakePydrdaAsyncConnection(
            execute_error=drda.OperationalError("SQLCODE=-204") if fail_stage == "schema" else None
        ),
    )
    if fail_stage == "connect":
        fake_aio.connect_error = OSError("connection refused")

    def failing_hook(_conn: Any) -> None:
        if fail_stage == "hook":
            msg = "hook failed"
            raise RuntimeError(msg)

    pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB", "current_schema": "APP_SCHEMA"}, on_connection_create=failing_hook
    )
    with pytest.raises(expected_exc):
        await pool.new_connection()
    if fail_stage != "connect":
        assert len(fake_aio.connections) == 1
        assert fake_aio.connections[0].close_count == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_size": 0},
        {"max_size": -1},
        {"max_size": True},
        {"max_size": "4"},
        {"acquire_timeout": 0},
        {"acquire_timeout": -1.0},
        {"acquire_timeout": float("nan")},
        {"acquire_timeout": float("inf")},
        {"acquire_timeout": False},
    ],
)
async def test_async_pool_rejects_invalid_max_size_and_acquire_timeout(kwargs: dict[str, Any]) -> None:
    """Invalid ``max_size`` and ``acquire_timeout`` values raise ``ImproperConfigurationError``."""
    with pytest.raises(ImproperConfigurationError):
        PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, **kwargs)


async def test_async_pool_teardown_forces_socket_close_when_protocol_close_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async pool teardown closes ``sock`` and its writer even when ``AsyncConnection.close()`` raises first."""

    class _ClosableFakeWriter(FakeWriter):
        def close(self) -> None:
            self.closing = True

    class _ClosableAsyncSocketStream(FakeAsyncSocketStream):
        def __init__(self) -> None:
            writer = _ClosableFakeWriter()
            super().__init__(writer=writer)
            self._closable_writer = writer
            self.close_calls = 0

        async def close(self) -> None:
            self.close_calls += 1
            self._closable_writer.close()

    class _EarlyRaisingAsyncConn(FakePydrdaAsyncConnection):
        def __init__(self) -> None:
            super().__init__()
            self.writer = None
            self.sock = _ClosableAsyncSocketStream()

        async def close(self) -> None:
            self.close_count += 1
            msg = "RDBRLLBCK send failed"
            raise BrokenPipeError(msg)

    fake_aio = _install_fake_drda_aio(monkeypatch, factory=_EarlyRaisingAsyncConn)
    pool = PydrdaAsyncConnectionPool({"host": "localhost", "database": "TESTDB"}, max_size=2)
    try:
        discard_conn = await pool.acquire()
        assert _is_async_connection_open(discard_conn) is True
        with pytest.raises(BrokenPipeError, match="RDBRLLBCK"):
            await pool.discard(discard_conn)
        assert discard_conn.sock.close_calls == 1
        assert _is_async_connection_open(discard_conn) is False

        idle_conn = await pool.acquire()
        await pool.release(idle_conn)
        assert _is_async_connection_open(idle_conn) is True
        await pool.close()
        assert idle_conn.sock.close_calls == 1
        assert _is_async_connection_open(idle_conn) is False
    finally:
        await pool.close()

    def _fail_hook(_conn: Any) -> None:
        msg = "setup hook failed"
        raise RuntimeError(msg)

    failing_pool = PydrdaAsyncConnectionPool(
        {"host": "localhost", "database": "TESTDB"}, on_connection_create=_fail_hook
    )
    with pytest.raises(RuntimeError, match="setup hook failed"):
        await failing_pool.new_connection()
    setup_conn = fake_aio.connections[-1]
    assert setup_conn.sock.close_calls == 1
    assert _is_async_connection_open(setup_conn) is False
