"""Unit tests for SyncDriverSessionContext and AsyncDriverSessionContext lifecycle handling."""

import sqlite3
from typing import Any

import aiosqlite
import pytest

from sqlspec.adapters.aiosqlite.config import default_statement_config as aiosqlite_statement_config
from sqlspec.adapters.aiosqlite.driver import AiosqliteDriver
from sqlspec.adapters.sqlite.config import default_statement_config as sqlite_statement_config
from sqlspec.adapters.sqlite.driver import SqliteDriver
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._session import AsyncDriverSessionContext, SyncDriverSessionContext


class _ResolvingSyncSessionContext(SyncDriverSessionContext):
    """Subclass exercising _resolve_driver_class for sync sessions."""

    def _resolve_driver_class(self) -> type[Any]:
        return SqliteDriver


class _FailingCleanupSyncSessionContext(SyncDriverSessionContext):
    """Subclass injecting a cleanup failure during sync __exit__."""

    def _cleanup_driver(self, driver: Any, *, error: bool) -> None:
        _ = driver, error
        msg = "sync stream cleanup failed"
        raise RuntimeError(msg)


class _ResolvingAsyncSessionContext(AsyncDriverSessionContext):
    """Subclass exercising _resolve_driver_class for async sessions."""

    def _resolve_driver_class(self) -> type[Any]:
        return AiosqliteDriver


def test_sync_session_context_normal_and_callable_statement_config() -> None:
    """SyncDriverSessionContext acquires, prepares, queries, cleans up, and releases a real SQLite connection."""
    released: list[tuple[Any, Any]] = []
    conn = sqlite3.connect(":memory:")
    config_calls = 0

    def config_factory() -> Any:
        nonlocal config_calls
        config_calls += 1
        return sqlite_statement_config

    def release(connection: Any, **kwargs: Any) -> None:
        released.append((connection, kwargs["exc_type"]))
        connection.close()

    ctx = SyncDriverSessionContext(
        acquire_connection=lambda: conn,
        release_connection=release,
        statement_config=config_factory,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )

    with ctx as driver:
        assert driver.select_value("SELECT 42") == 42

    assert config_calls == 1
    assert released == [(conn, None)]
    assert driver.connection is _CLOSED_CONNECTION


def test_sync_session_context_resolves_driver_class_and_requires_override() -> None:
    """SyncDriverSessionContext uses _resolve_driver_class when driver_class is omitted."""
    base_ctx = SyncDriverSessionContext(
        acquire_connection=lambda: sqlite3.connect(":memory:"),
        release_connection=lambda conn, **_kwargs: conn.close(),
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    with pytest.raises(NotImplementedError, match="_resolve_driver_class"):
        with base_ctx:
            pass

    conn = sqlite3.connect(":memory:")
    resolved_ctx = _ResolvingSyncSessionContext(
        acquire_connection=lambda: conn,
        release_connection=lambda c, **_kwargs: c.close(),
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    with resolved_ctx as driver:
        assert isinstance(driver, SqliteDriver)
        assert driver.select_value("SELECT 1") == 1


def test_sync_session_context_body_exception_and_enter_failure_cleanup() -> None:
    """SyncDriverSessionContext forwards body exceptions and releases connection when __enter__ fails."""
    released_exc: list[type[BaseException] | None] = []
    conn1 = sqlite3.connect(":memory:")

    def release1(connection: Any, **kwargs: Any) -> None:
        released_exc.append(kwargs["exc_type"])
        connection.close()

    ctx1 = SyncDriverSessionContext(
        acquire_connection=lambda: conn1,
        release_connection=release1,
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    driver1: Any = None
    with pytest.raises(ValueError, match="body boom"):
        with ctx1 as driver1:
            msg = "body boom"
            raise ValueError(msg)

    assert released_exc == [ValueError]
    assert driver1 is not None
    assert driver1.connection is _CLOSED_CONNECTION

    enter_released: list[type[BaseException] | None] = []
    conn2 = sqlite3.connect(":memory:")

    def failing_prepare(_driver: Any) -> Any:
        msg = "prepare failed"
        raise RuntimeError(msg)

    def failing_release(connection: Any, **kwargs: Any) -> None:
        enter_released.append(kwargs["exc_type"])
        connection.close()
        msg = "release boom suppressed during enter"
        raise OSError(msg)

    ctx2 = SyncDriverSessionContext(
        acquire_connection=lambda: conn2,
        release_connection=failing_release,
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=failing_prepare,
        driver_class=SqliteDriver,
    )
    with pytest.raises(RuntimeError, match="prepare failed"):
        with ctx2:
            pass

    assert enter_released == [RuntimeError]


def test_sync_session_context_cleanup_error_and_empty_exit() -> None:
    """SyncDriverSessionContext handles stream cleanup errors with and without prior body errors."""
    seen_exc_types: list[type[BaseException] | None] = []

    def _release(connection: Any, **kwargs: Any) -> None:
        seen_exc_types.append(kwargs["exc_type"])
        connection.close()

    conn1 = sqlite3.connect(":memory:")
    ctx1 = _FailingCleanupSyncSessionContext(
        acquire_connection=lambda: conn1,
        release_connection=_release,
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    driver1: Any = None
    with pytest.raises(RuntimeError, match="sync stream cleanup failed"):
        with ctx1 as driver1:
            assert driver1.select_value("SELECT 1") == 1
    assert seen_exc_types == [RuntimeError]
    assert driver1 is not None
    assert driver1.connection is _CLOSED_CONNECTION

    conn2 = sqlite3.connect(":memory:")
    ctx2 = _FailingCleanupSyncSessionContext(
        acquire_connection=lambda: conn2,
        release_connection=_release,
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    driver2: Any = None
    with pytest.raises(RuntimeError, match="sync stream cleanup failed"):
        with ctx2 as driver2:
            msg = "primary body failure"
            raise KeyError(msg)
    assert seen_exc_types == [RuntimeError, KeyError]
    assert driver2 is not None
    assert driver2.connection is _CLOSED_CONNECTION

    empty_ctx = SyncDriverSessionContext(
        acquire_connection=lambda: sqlite3.connect(":memory:"),
        release_connection=lambda c, **_kw: c.close(),
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    assert empty_ctx.__exit__(None, None, None) is None


async def test_async_session_context_normal_and_callable_statement_config() -> None:
    """AsyncDriverSessionContext acquires, prepares, queries, cleans up, and releases a real aiosqlite connection."""
    released: list[type[BaseException] | None] = []
    config_calls = 0

    async def acquire() -> aiosqlite.Connection:
        return await aiosqlite.connect(":memory:")

    async def release(connection: aiosqlite.Connection, **kwargs: Any) -> None:
        released.append(kwargs["exc_type"])
        await connection.close()

    def config_factory() -> Any:
        nonlocal config_calls
        config_calls += 1
        return aiosqlite_statement_config

    ctx = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=config_factory,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=AiosqliteDriver,
    )

    async with ctx as driver:
        assert await driver.select_value("SELECT 99") == 99

    assert config_calls == 1
    assert released == [None]
    assert driver.connection is _CLOSED_CONNECTION


async def test_async_session_context_resolves_driver_class_and_requires_override() -> None:
    """AsyncDriverSessionContext uses _resolve_driver_class when driver_class is omitted."""

    async def acquire() -> aiosqlite.Connection:
        return await aiosqlite.connect(":memory:")

    async def release(connection: aiosqlite.Connection, **_kwargs: Any) -> None:
        await connection.close()

    base_ctx = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    with pytest.raises(NotImplementedError, match="_resolve_driver_class"):
        async with base_ctx:
            pass

    resolved_ctx = _ResolvingAsyncSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    async with resolved_ctx as driver:
        assert isinstance(driver, AiosqliteDriver)
        assert await driver.select_value("SELECT 7") == 7


async def test_async_session_context_enter_failure_body_error_close_error_and_release_error() -> None:
    """AsyncDriverSessionContext prioritizes close_error over release_error and cleans up on __aenter__ failure."""
    enter_released: list[type[BaseException] | None] = []

    async def acquire() -> aiosqlite.Connection:
        return await aiosqlite.connect(":memory:")

    async def enter_release(connection: aiosqlite.Connection, **kwargs: Any) -> None:
        enter_released.append(kwargs["exc_type"])
        await connection.close()
        msg = "suppressed enter release failure"
        raise OSError(msg)

    ctx_enter_fail = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=enter_release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda _d: (_ for _ in ()).throw(RuntimeError("async prepare boom")),
        driver_class=AiosqliteDriver,
    )
    with pytest.raises(RuntimeError, match="async prepare boom"):
        async with ctx_enter_fail:
            pass
    assert enter_released == [RuntimeError]

    async def failing_release(connection: aiosqlite.Connection, **_kwargs: Any) -> None:
        await connection.close()
        msg = "release failed"
        raise OSError(msg)

    ctx_release_fail = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=failing_release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=AiosqliteDriver,
    )
    driver_rel: Any = None
    with pytest.raises(OSError, match="release failed"):
        async with ctx_release_fail as driver_rel:
            assert await driver_rel.select_value("SELECT 1") == 1
    assert driver_rel is not None
    assert driver_rel.connection is _CLOSED_CONNECTION

    class _CloseFailDriver(AiosqliteDriver):
        async def _close_open_streams(self, *, error: bool = False) -> None:
            _ = error
            msg = "close streams boom"
            raise RuntimeError(msg)

    close_exc_seen: list[type[BaseException] | None] = []

    async def capture_and_fail_release(connection: aiosqlite.Connection, **kwargs: Any) -> None:
        close_exc_seen.append(kwargs["exc_type"])
        await connection.close()
        msg = "secondary release boom"
        raise OSError(msg)

    ctx_close_fail_normal = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=capture_and_fail_release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=_CloseFailDriver,
    )
    driver_close: Any = None
    with pytest.raises(RuntimeError, match="close streams boom"):
        async with ctx_close_fail_normal as driver_close:
            assert await driver_close.select_value("SELECT 1") == 1
    assert close_exc_seen == [RuntimeError]
    assert driver_close is not None
    assert driver_close.connection is _CLOSED_CONNECTION

    ctx_close_fail_body = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=capture_and_fail_release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=_CloseFailDriver,
    )
    with pytest.raises(RuntimeError, match="close streams boom"):
        async with ctx_close_fail_body:
            msg = "body error"
            raise ValueError(msg)
    assert close_exc_seen == [RuntimeError, ValueError]

    empty_ctx = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=enter_release,
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=AiosqliteDriver,
    )
    assert await empty_ctx.__aexit__(None, None, None) is None


async def test_async_session_context_preserves_release_error_note_and_prioritizes_cancellation() -> None:
    """Dual close/release errors preserve the secondary error via __notes__ and prioritize critical errors."""
    import asyncio

    from sqlspec.exceptions import TenantCleanupError

    class _CloseErrorDriver(AiosqliteDriver):
        close_exc: BaseException

        async def _close_open_streams(self, *, error: bool = False) -> None:
            _ = error
            raise self.close_exc

    async def acquire() -> aiosqlite.Connection:
        return await aiosqlite.connect(":memory:")

    async def release_with(error: BaseException, connection: aiosqlite.Connection, **_kwargs: Any) -> None:
        await connection.close()
        raise error

    _CloseErrorDriver.close_exc = RuntimeError("stream boom")
    ctx_note = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=lambda conn, **kw: release_with(OSError("release boom"), conn, **kw),
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=_CloseErrorDriver,
    )
    with pytest.raises(RuntimeError, match="stream boom") as exc_note:
        async with ctx_note:
            pass
    assert any("release boom" in note for note in exc_note.value.__notes__)

    _CloseErrorDriver.close_exc = RuntimeError("stream boom")
    ctx_tenant = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=lambda conn, **kw: release_with(TenantCleanupError("tenant boom"), conn, **kw),
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=_CloseErrorDriver,
    )
    with pytest.raises(TenantCleanupError, match="tenant boom") as exc_tenant:
        async with ctx_tenant:
            pass
    assert any("stream boom" in note for note in exc_tenant.value.__notes__)

    _CloseErrorDriver.close_exc = TenantCleanupError("tenant close boom")
    ctx_cancel = AsyncDriverSessionContext(
        acquire_connection=acquire,
        release_connection=lambda conn, **kw: release_with(asyncio.CancelledError("cancelled"), conn, **kw),
        statement_config=aiosqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=_CloseErrorDriver,
    )
    with pytest.raises(asyncio.CancelledError, match="cancelled") as exc_cancel:
        async with ctx_cancel:
            pass
    assert any("tenant close boom" in note for note in exc_cancel.value.__notes__)


def test_sync_session_context_clears_connection_before_release_and_preserves_notes() -> None:
    """SyncDriverSessionContext clears _connection before releasing and attaches secondary release error notes."""
    conn = sqlite3.connect(":memory:")
    observed_connection: list[Any] = []
    ctx_ref: list[SyncDriverSessionContext] = []

    def _release(connection: Any, **_kwargs: Any) -> None:
        observed_connection.append(ctx_ref[0]._connection)
        connection.close()
        msg = "sync release boom"
        raise OSError(msg)

    ctx = _FailingCleanupSyncSessionContext(
        acquire_connection=lambda: conn,
        release_connection=_release,
        statement_config=sqlite_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    ctx_ref.append(ctx)
    with pytest.raises(RuntimeError, match="sync stream cleanup failed") as exc_info:
        with ctx:
            pass
    assert observed_connection == [None]
    assert any("sync release boom" in note for note in exc_info.value.__notes__)


async def test_async_exception_handler_cancels_and_drains_task_on_outer_cancel() -> None:
    """Outer cancellation interrupts, cancels, and awaits the inner task under ambient exception state."""
    import asyncio

    from sqlspec.driver._exception_handler import _run_with_async_exception_handler

    class _NoOpAsyncHandler:
        pending_exception: Exception | None = None

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any
        ) -> bool:
            return False

    started = asyncio.Event()
    cancelled = asyncio.Event()
    drained = asyncio.Event()

    async def _slow_operation() -> str:
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            await asyncio.sleep(0.01)
            drained.set()
            raise
        return "done"

    async def _run_with_ambient_exception() -> None:
        try:
            raise ValueError("ambient")
        except ValueError:
            await _run_with_async_exception_handler(_NoOpAsyncHandler(), _slow_operation)

    task = asyncio.create_task(_run_with_ambient_exception())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled.is_set()
    assert drained.is_set()
