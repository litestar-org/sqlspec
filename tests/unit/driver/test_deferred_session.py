"""Unit tests for DeferredAsyncSession lifecycle, attribute resolution, and call protocols."""

import inspect
from collections.abc import AsyncIterator, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite.driver import AiosqliteDriver
from sqlspec.driver import DeferredAsyncSession
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._deferred import raise_async_connection_required
from sqlspec.exceptions import ImproperConfigurationError


@pytest.mark.parametrize("opened", [False, True])
async def test_deferred_async_session_close_blocks_reuse_and_closes_driver(opened: bool, tmp_path: Path) -> None:
    """Marking a deferred session closed prevents further access and marks any open driver closed."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "deferred_close.db")})
    session_ctx = config.provide_session()
    active_session: Any = None
    open_calls = 0

    async def open_session() -> Any:
        nonlocal active_session, open_calls
        open_calls += 1
        active_session = await session_ctx.__aenter__()
        return active_session

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
    )
    try:
        if opened:
            assert await deferred.select_value("SELECT 1") == 1
            assert active_session.connection is not _CLOSED_CONNECTION

        deferred._mark_closed()

        if opened:
            assert active_session.connection is _CLOSED_CONNECTION

        with pytest.raises(ImproperConfigurationError, match="already closed"):
            await deferred.resolve()

        with pytest.raises(ImproperConfigurationError, match="already closed"):
            await deferred.select_value("SELECT 1")

        with pytest.raises(ImproperConfigurationError, match="already closed"):
            _ = deferred.dialect

        assert open_calls == (1 if opened else 0)
    finally:
        if active_session is not None:
            await session_ctx.__aexit__(None, None, None)
        await config.close_pool()


class _InstanceDialectAiosqliteDriver(AiosqliteDriver):
    """Aiosqlite driver that stores its dialect on the instance instead of the class."""

    __slots__ = ("dialect",)

    def __init__(self, connection: Any) -> None:
        super().__init__(connection)
        self.dialect = "sqlite"


class _HelperFacadeAiosqliteDriver(AiosqliteDriver):
    """Aiosqlite driver subclass exposing static, class, sync, and async context manager helpers."""

    plain_marker = "marker-value"

    @staticmethod
    def static_helper(value: int) -> int:
        return value * 2

    @classmethod
    def class_helper(cls) -> str:
        return cls.__name__

    def sync_helper(self, value: int) -> int:
        return value + 10

    @asynccontextmanager
    async def scoped_marker(self, label: str) -> AsyncIterator[str]:
        yield f"entered:{label}"


@pytest.mark.parametrize("target_type", [None, _InstanceDialectAiosqliteDriver], ids=["class", "instance"])
async def test_deferred_async_session_serves_dialect_before_connection_opens(target_type: Any) -> None:
    """``dialect`` is available before checkout wherever the driver stores it."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    opened = False

    async def open_session() -> Any:
        nonlocal opened
        opened = True
        return None

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: None,
        accessor="await plugin.get_session_async(request)",
        target_type=target_type,
    )
    try:
        assert deferred.dialect == "sqlite"
        assert opened is False
    finally:
        await config.close_pool()


async def test_deferred_call_preserves_coroutine_protocol_without_dict() -> None:
    """Deferred calls satisfy Coroutine and awaitable checks without inheriting ABCMeta or __dict__."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})

    async def open_session() -> Any:
        return None

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: None,
        accessor="await plugin.get_session_async(request)",
    )
    call = deferred.select_value("SELECT 1")
    try:
        assert isinstance(call, Coroutine)
        assert inspect.isawaitable(call)
        assert not hasattr(call, "__dict__")
    finally:
        call.close()
        await config.close_pool()


async def test_deferred_async_session_attribute_resolution_and_errors(tmp_path: Path) -> None:
    """DeferredAsyncSession resolves config attributes, helpers, repr, and errors before opening."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "attrs.db")})
    session_ctx = config.provide_session()
    active_session: Any = None
    open_calls = 0

    async def open_session() -> Any:
        nonlocal active_session, open_calls
        open_calls += 1
        active_session = await session_ctx.__aenter__()
        return active_session

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
        target_type=_HelperFacadeAiosqliteDriver,
    )
    try:
        assert repr(deferred) == "<DeferredAsyncSession AiosqliteDriver>"
        assert deferred.statement_config is config.statement_config
        assert deferred.driver_features == config.driver_features
        assert deferred.static_helper(4) == 8
        assert deferred.class_helper() == "_HelperFacadeAiosqliteDriver"
        assert deferred.plain_marker == "marker-value"
        assert repr(deferred.select_value) == "<deferred method select_value>"
        assert open_calls == 0

        with pytest.raises(AttributeError, match="has no attribute 'does_not_exist'"):
            _ = deferred.does_not_exist

        with pytest.raises(ImproperConfigurationError, match=r"await plugin\.get_session_async\(request\)"):
            _ = deferred.connection

        resolved_first = await deferred.resolve()
        resolved_second = await deferred.resolve()
        assert resolved_first is resolved_second
        assert open_calls == 1
        assert deferred.connection is active_session.connection
    finally:
        if active_session is not None:
            await session_ctx.__aexit__(None, None, None)
        await config.close_pool()


async def test_deferred_async_session_missing_config_attributes_raise_not_open() -> None:
    """Missing statement_config or driver_features on config raises ImproperConfigurationError before open."""

    class _MinimalConfig:
        driver_type = _InstanceDialectAiosqliteDriver
        statement_config = None
        driver_features = None

    async def open_session() -> Any:
        return None

    deferred = DeferredAsyncSession(
        config=_MinimalConfig(),
        open_session=open_session,
        current_session=lambda: None,
        accessor="await app.get_session()",
    )

    with pytest.raises(ImproperConfigurationError, match=r"await app\.get_session\(\)"):
        _ = deferred.driver_features

    with pytest.raises(ImproperConfigurationError, match=r"await app\.get_session\(\)"):
        _ = deferred.dialect


async def test_deferred_call_async_iter_async_with_sync_result_and_stream_cleanup(tmp_path: Path) -> None:
    """Deferred calls support async iteration, async context managers, sync return values, and stream cleanup."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "protocols.db")})
    session_ctx = config.provide_session()
    active_session: Any = None

    async def open_session() -> Any:
        nonlocal active_session
        if active_session is None:
            raw_session = await session_ctx.__aenter__()
            active_session = _HelperFacadeAiosqliteDriver(
                connection=raw_session.connection,
                statement_config=raw_session.statement_config,
                driver_features=raw_session.driver_features,
            )
        return active_session

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
        target_type=_HelperFacadeAiosqliteDriver,
    )
    try:
        await deferred._close_open_streams(error=False)
        assert active_session is None

        assert await deferred.sync_helper(5) == 15
        assert active_session is not None

        await deferred.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        await deferred.execute("INSERT INTO items (id, name) VALUES (?, ?)", (1, "alpha"))
        await deferred.execute("INSERT INTO items (id, name) VALUES (?, ?)", (2, "beta"))
        await deferred.commit()
    finally:
        if active_session is not None:
            await session_ctx.__aexit__(None, None, None)

    active_session = None
    ctx_manager_session = config.provide_session()

    async def open_for_ctx_manager() -> Any:
        nonlocal active_session
        raw_session = await ctx_manager_session.__aenter__()
        active_session = _HelperFacadeAiosqliteDriver(
            connection=raw_session.connection,
            statement_config=raw_session.statement_config,
            driver_features=raw_session.driver_features,
        )
        return active_session

    deferred_ctx = DeferredAsyncSession(
        config=config,
        open_session=open_for_ctx_manager,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
        target_type=_HelperFacadeAiosqliteDriver,
    )
    try:
        async with deferred_ctx.scoped_marker("tx") as entered:
            assert entered == "entered:tx"
        assert active_session is not None
    finally:
        if active_session is not None:
            await ctx_manager_session.__aexit__(None, None, None)

    active_session = None
    stream_ctx = config.provide_session()

    async def reopen_session() -> Any:
        nonlocal active_session
        active_session = await stream_ctx.__aenter__()
        return active_session

    deferred_stream = DeferredAsyncSession(
        config=config,
        open_session=reopen_session,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
    )
    try:
        rows = [row async for row in deferred_stream.select_stream("SELECT id, name FROM items ORDER BY id")]
        assert rows == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
        await deferred_stream._close_open_streams(error=True)
    finally:
        if active_session is not None:
            await stream_ctx.__aexit__(None, None, None)
        await config.close_pool()


async def test_deferred_call_coroutine_send_throw_and_close(tmp_path: Path) -> None:
    """_DeferredCall forwards send, 1-arg throw, 3-arg throw, and close cleanly."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "coro.db")})
    session_ctx = config.provide_session()
    active_session: Any = None

    async def open_session() -> Any:
        nonlocal active_session
        active_session = await session_ctx.__aenter__()
        return active_session

    deferred = DeferredAsyncSession(
        config=config,
        open_session=open_session,
        current_session=lambda: active_session,
        accessor="await plugin.get_session_async(request)",
    )
    try:
        unstarted = deferred.select_value("SELECT 1")
        unstarted.close()

        throw_single = deferred.select_value("SELECT 1")
        with pytest.raises(RuntimeError, match="single-arg"):
            throw_single.throw(RuntimeError("single-arg"))

        throw_triple = deferred.select_value("SELECT 1")
        with pytest.raises(ValueError, match="triple-arg"):
            throw_triple.throw(ValueError, ValueError("triple-arg"), None)

        send_call = deferred.select_value("SELECT 1")
        try:
            send_call.send(None)
            with pytest.raises(RuntimeError, match="second-step"):
                send_call.throw(RuntimeError("second-step"))
        finally:
            send_call.close()
    finally:
        if active_session is not None:
            await session_ctx.__aexit__(None, None, None)
        await config.close_pool()


def test_raise_async_connection_required_includes_accessor() -> None:
    """raise_async_connection_required raises ImproperConfigurationError naming the accessor."""
    with pytest.raises(ImproperConfigurationError, match=r"await plugin\.get_connection_async\(request\)"):
        raise_async_connection_required("await plugin.get_connection_async(request)")
