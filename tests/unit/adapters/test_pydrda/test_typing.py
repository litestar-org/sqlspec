"""Unit tests for the pydrda typing facade, cursors, and session contexts."""

from typing import Any

import drda
import pytest
from drda import DisconnectByPeer as VendorDisconnectByPeer
from drda import Error as VendorError
from drda.aio.connection import AsyncConnection as VendorAsyncConnection
from drda.aio.cursor import AsyncCursor as VendorAsyncCursor
from drda.connection import Connection as VendorSyncConnection
from drda.cursor import Cursor as VendorSyncCursor

from sqlspec.core import StatementConfig


class _SyncFakeCursor:
    """Minimal sync cursor double recording close calls."""

    def __init__(self, *, fail_close: bool = False) -> None:
        self.fail_close = fail_close
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1
        if self.fail_close:
            raise RuntimeError("cursor close failed")


class _SyncFakeConnection:
    """Minimal sync connection double recording cursor openings."""

    def __init__(self, cursor: _SyncFakeCursor) -> None:
        self.cursor_obj = cursor
        self.cursor_calls = 0

    def cursor(self) -> _SyncFakeCursor:
        self.cursor_calls += 1
        return self.cursor_obj


class _AsyncFakeCursor:
    """Minimal async cursor double supporting sync or async close."""

    def __init__(self, *, async_close: bool = True, fail_close: bool = False) -> None:
        self.async_close = async_close
        self.fail_close = fail_close
        self.close_calls = 0
        self.awaited_close = False

    def close(self) -> Any:
        if self.async_close:
            return self._async_close()
        self.close_calls += 1
        if self.fail_close:
            raise RuntimeError("sync close failed")
        return None

    async def _async_close(self) -> None:
        self.close_calls += 1
        self.awaited_close = True
        if self.fail_close:
            raise RuntimeError("async close failed")


class _AsyncFakeConnection:
    """Minimal async connection double supporting sync or async cursor factory."""

    def __init__(self, cursor: _AsyncFakeCursor, *, async_factory: bool = False) -> None:
        self.cursor_obj = cursor
        self.async_factory = async_factory
        self.cursor_calls = 0

    def cursor(self) -> Any:
        if self.async_factory:
            return self._async_cursor()
        self.cursor_calls += 1
        return self.cursor_obj

    async def _async_cursor(self) -> _AsyncFakeCursor:
        self.cursor_calls += 1
        return self.cursor_obj


class _SyncFakeDriver:
    """Sync driver double recording lifecycle calls and arguments."""

    def __init__(
        self,
        *,
        connection: Any,
        statement_config: StatementConfig,
        driver_features: dict[str, Any],
        autocommit: bool,
        events: list[tuple[str, Any]],
        fail_on: str | None = None,
    ) -> None:
        self.connection = connection
        self.statement_config = statement_config
        self.driver_features = driver_features
        self.autocommit = autocommit
        self.events = events
        self.fail_on = fail_on
        self.events.append(("init", autocommit))

    def begin(self) -> None:
        self.events.append(("begin", None))
        if self.fail_on == "begin":
            raise RuntimeError("begin failed")

    def _close_open_streams(self, *, error: bool) -> None:
        self.events.append(("close_open_streams", error))
        if self.fail_on == "close_open_streams":
            raise RuntimeError("close_open_streams failed")

    def _release_open_work(self, *, autocommit_baseline: bool) -> None:
        self.events.append(("release_open_work", autocommit_baseline))
        if self.fail_on == "release_open_work":
            raise RuntimeError("release_open_work failed")

    def _mark_closed(self) -> None:
        self.events.append(("mark_closed", None))


class _AsyncFakeDriver:
    """Async driver double recording awaited lifecycle calls and arguments."""

    def __init__(
        self,
        *,
        connection: Any,
        statement_config: StatementConfig,
        driver_features: dict[str, Any],
        autocommit: bool,
        events: list[tuple[str, Any]],
        fail_on: str | None = None,
    ) -> None:
        self.connection = connection
        self.statement_config = statement_config
        self.driver_features = driver_features
        self.autocommit = autocommit
        self.events = events
        self.fail_on = fail_on
        self.events.append(("init", autocommit))

    async def begin(self) -> None:
        self.events.append(("begin", None))
        if self.fail_on == "begin":
            raise RuntimeError("async begin failed")

    async def _close_open_streams(self, *, error: bool) -> None:
        self.events.append(("close_open_streams", error))
        if self.fail_on == "close_open_streams":
            raise RuntimeError("async close_open_streams failed")

    async def _release_open_work(self, *, autocommit_baseline: bool) -> None:
        self.events.append(("release_open_work", autocommit_baseline))
        if self.fail_on == "release_open_work":
            raise RuntimeError("async release_open_work failed")

    def _mark_closed(self) -> None:
        self.events.append(("mark_closed", None))


@pytest.mark.parametrize(
    ("export_name", "expected_symbol"),
    [
        ("drda", drda),
        ("PydrdaError", VendorError),
        ("PydrdaDisconnectByPeer", VendorDisconnectByPeer),
        ("PydrdaSyncConnection", VendorSyncConnection),
        ("PydrdaRawCursor", VendorSyncCursor),
        ("PydrdaAsyncConnection", VendorAsyncConnection),
        ("PydrdaAsyncRawCursor", VendorAsyncCursor),
    ],
)
def test_eager_vendor_aliases(export_name: str, expected_symbol: Any) -> None:
    """Eagerly imported vendor symbols match the installed drda package directly."""
    from sqlspec.adapters.pydrda import _typing

    assert export_name in _typing.__all__
    assert getattr(_typing, export_name) is expected_symbol
    assert hasattr(drda, "aio")


def test_pydrda_driver_errors_and_exports() -> None:
    """Driver error tuple contains drda.Error, drda.DisconnectByPeer, and OSError."""
    from sqlspec.adapters.pydrda import _typing

    assert _typing.PYDRDA_DRIVER_ERRORS == (VendorError, VendorDisconnectByPeer, OSError)
    assert set(_typing.__all__) == {
        "PYDRDA_DRIVER_ERRORS",
        "PydrdaAsyncConnection",
        "PydrdaAsyncCursor",
        "PydrdaAsyncRawCursor",
        "PydrdaAsyncSessionContext",
        "PydrdaDisconnectByPeer",
        "PydrdaError",
        "PydrdaRawCursor",
        "PydrdaSyncConnection",
        "PydrdaSyncCursor",
        "PydrdaSyncSessionContext",
        "drda",
    }


@pytest.mark.parametrize(("raise_in_body", "fail_close"), [(False, False), (True, False), (False, True), (True, True)])
def test_sync_cursor_lifecycle(raise_in_body: bool, fail_close: bool) -> None:
    """Sync cursor context opens once and suppresses close errors across exit paths."""
    from sqlspec.adapters.pydrda._typing import PydrdaSyncCursor

    fake_cursor = _SyncFakeCursor(fail_close=fail_close)
    fake_conn = _SyncFakeConnection(fake_cursor)

    if raise_in_body:
        with pytest.raises(ValueError, match="body boom"), PydrdaSyncCursor(fake_conn) as cur:
            assert cur is fake_cursor
            raise ValueError("body boom")
    else:
        with PydrdaSyncCursor(fake_conn) as cur:
            assert cur is fake_cursor

    assert fake_conn.cursor_calls == 1
    assert fake_cursor.close_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("async_factory", "async_close", "raise_in_body", "fail_close"),
    [
        (False, True, False, False),
        (False, True, True, False),
        (False, True, False, True),
        (False, True, True, True),
        (True, True, False, False),
        (False, False, False, False),
        (True, False, False, True),
    ],
)
async def test_async_cursor_lifecycle(
    async_factory: bool, async_close: bool, raise_in_body: bool, fail_close: bool
) -> None:
    """Async cursor context handles both sync and awaitable cursor/close methods."""
    from sqlspec.adapters.pydrda._typing import PydrdaAsyncCursor

    fake_cursor = _AsyncFakeCursor(async_close=async_close, fail_close=fail_close)
    fake_conn = _AsyncFakeConnection(fake_cursor, async_factory=async_factory)

    if raise_in_body:
        with pytest.raises(ValueError, match="async body boom"):
            async with PydrdaAsyncCursor(fake_conn) as cur:
                assert cur is fake_cursor
                raise ValueError("async body boom")
    else:
        async with PydrdaAsyncCursor(fake_conn) as cur:
            assert cur is fake_cursor

    assert fake_conn.cursor_calls == 1
    assert fake_cursor.close_calls == 1
    assert fake_cursor.awaited_close is async_close


@pytest.mark.parametrize(
    ("autocommit_baseline", "begin_transaction", "raise_in_body"),
    [(True, False, False), (False, False, False), (True, True, False), (False, True, True)],
)
def test_sync_session_context_lifecycle(
    autocommit_baseline: bool, begin_transaction: bool, raise_in_body: bool
) -> None:
    """Sync session context forwards autocommit_baseline and runs cleanup in strict order."""
    from sqlspec.adapters.pydrda._typing import PydrdaSyncSessionContext

    events: list[tuple[str, Any]] = []
    connection = object()
    statement_config = StatementConfig()
    driver_features: dict[str, Any] = {"feature": True}

    def acquire() -> Any:
        events.append(("acquire", None))
        return connection

    def release(conn: Any, *, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        events.append(("release", (conn is connection, exc_type)))

    def driver_factory(**kwargs: Any) -> _SyncFakeDriver:
        return _SyncFakeDriver(**kwargs, events=events)

    def prepare(driver: _SyncFakeDriver) -> _SyncFakeDriver:
        events.append(("prepare", None))
        return driver

    ctx = PydrdaSyncSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=statement_config,
        driver_features=driver_features,
        prepare_driver=prepare,
        driver_type=driver_factory,
        autocommit_baseline=autocommit_baseline,
        begin_transaction=begin_transaction,
    )

    if raise_in_body:
        with pytest.raises(ValueError, match="sync session boom"), ctx as driver:
            assert driver.autocommit is autocommit_baseline
            assert driver.statement_config is statement_config
            assert driver.driver_features is driver_features
            raise ValueError("sync session boom")
    else:
        with ctx as driver:
            assert driver.autocommit is autocommit_baseline
            assert driver.statement_config is statement_config
            assert driver.driver_features is driver_features

    expected: list[tuple[str, Any]] = [("acquire", None), ("init", autocommit_baseline)]
    if begin_transaction:
        expected.append(("begin", None))
    expected.extend([
        ("prepare", None),
        ("close_open_streams", raise_in_body),
        ("release_open_work", autocommit_baseline),
        ("release", (True, ValueError if raise_in_body else None)),
        ("mark_closed", None),
    ])
    assert events == expected


@pytest.mark.parametrize("fail_on", ["begin", "close_open_streams", "release_open_work", "release"])
def test_sync_session_context_marks_closed_on_cleanup_errors(fail_on: str) -> None:
    """Sync session context always releases connection and marks driver closed on errors."""
    from sqlspec.adapters.pydrda._typing import PydrdaSyncSessionContext

    events: list[tuple[str, Any]] = []
    connection = object()

    def acquire() -> Any:
        return connection

    def release(conn: Any, *, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        events.append(("release", (conn is connection, exc_type)))
        if fail_on == "release":
            raise RuntimeError("release failed")

    def driver_factory(**kwargs: Any) -> _SyncFakeDriver:
        return _SyncFakeDriver(**kwargs, events=events, fail_on=fail_on)

    ctx = PydrdaSyncSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=StatementConfig(),
        driver_features={},
        prepare_driver=lambda d: d,
        driver_type=driver_factory,
        autocommit_baseline=False,
        begin_transaction=fail_on == "begin",
    )

    with pytest.raises(RuntimeError), ctx:
        pass

    assert events[-1] == ("mark_closed", None)
    assert any(name == "release" for name, _ in events)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("autocommit_baseline", "begin_transaction", "raise_in_body"),
    [(True, False, False), (False, False, False), (True, True, False), (False, True, True)],
)
async def test_async_session_context_lifecycle(
    autocommit_baseline: bool, begin_transaction: bool, raise_in_body: bool
) -> None:
    """Async session context forwards autocommit_baseline and awaits cleanup in strict order."""
    from sqlspec.adapters.pydrda._typing import PydrdaAsyncSessionContext

    events: list[tuple[str, Any]] = []
    connection = object()
    statement_config = StatementConfig()
    driver_features: dict[str, Any] = {"feature": True}

    async def acquire() -> Any:
        events.append(("acquire", None))
        return connection

    async def release(conn: Any, *, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        events.append(("release", (conn is connection, exc_type)))

    def driver_factory(**kwargs: Any) -> _AsyncFakeDriver:
        return _AsyncFakeDriver(**kwargs, events=events)

    def prepare(driver: _AsyncFakeDriver) -> _AsyncFakeDriver:
        events.append(("prepare", None))
        return driver

    ctx = PydrdaAsyncSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=statement_config,
        driver_features=driver_features,
        prepare_driver=prepare,
        driver_type=driver_factory,
        autocommit_baseline=autocommit_baseline,
        begin_transaction=begin_transaction,
    )

    if raise_in_body:
        with pytest.raises(ValueError, match="async session boom"):
            async with ctx as driver:
                assert driver.autocommit is autocommit_baseline
                assert driver.statement_config is statement_config
                assert driver.driver_features is driver_features
                raise ValueError("async session boom")
    else:
        async with ctx as driver:
            assert driver.autocommit is autocommit_baseline
            assert driver.statement_config is statement_config
            assert driver.driver_features is driver_features

    expected: list[tuple[str, Any]] = [("acquire", None), ("init", autocommit_baseline)]
    if begin_transaction:
        expected.append(("begin", None))
    expected.extend([
        ("prepare", None),
        ("close_open_streams", raise_in_body),
        ("release_open_work", autocommit_baseline),
        ("release", (True, ValueError if raise_in_body else None)),
        ("mark_closed", None),
    ])
    assert events == expected


@pytest.mark.anyio
@pytest.mark.parametrize("fail_on", ["begin", "close_open_streams", "release_open_work", "release"])
async def test_async_session_context_marks_closed_on_cleanup_errors(fail_on: str) -> None:
    """Async session context always releases connection and marks driver closed on errors."""
    from sqlspec.adapters.pydrda._typing import PydrdaAsyncSessionContext

    events: list[tuple[str, Any]] = []
    connection = object()

    async def acquire() -> Any:
        return connection

    async def release(conn: Any, *, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        events.append(("release", (conn is connection, exc_type)))
        if fail_on == "release":
            raise RuntimeError("async release failed")

    def driver_factory(**kwargs: Any) -> _AsyncFakeDriver:
        return _AsyncFakeDriver(**kwargs, events=events, fail_on=fail_on)

    ctx = PydrdaAsyncSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=StatementConfig(),
        driver_features={},
        prepare_driver=lambda d: d,
        driver_type=driver_factory,
        autocommit_baseline=False,
        begin_transaction=fail_on == "begin",
    )

    with pytest.raises(RuntimeError):
        async with ctx:
            pass

    assert events[-1] == ("mark_closed", None)
    assert any(name == "release" for name, _ in events)
