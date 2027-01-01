"""Test handlers for SQLSpec Litestar extension."""

import logging
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from litestar.constants import HTTP_RESPONSE_START
from litestar.datastructures import State

from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.duckdb.config import DuckDBConfig
from sqlspec.adapters.sqlite.config import SqliteConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import get_sqlspec_scope_state, set_sqlspec_scope_state
from sqlspec.extensions.litestar._utils import is_response_started, mark_response_started
from sqlspec.extensions.litestar.handlers import (
    _open_request_resource_async,
    autocommit_handler_maker,
    build_db_session,
    db_connection_provider_maker,
    db_pool_provider_maker,
    db_session_provider_maker,
    lifespan_handler_maker,
    manual_handler_maker,
)
from sqlspec.observability import ObservabilityConfig
from tests.unit.extensions.test_litestar._request import within_tenant_request

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

    from litestar.types import Message, Scope

    from sqlspec.config import DatabaseConfigProtocol, LifecycleConfig


class _AsyncContextManagerFake:
    """Fake async context manager tracking exit arguments."""

    def __init__(self, connection: Any, suppress: bool = False, raise_on_exit: Exception | None = None) -> None:
        self.connection = connection
        self.suppress = suppress
        self.raise_on_exit = raise_on_exit
        self.exit_args: tuple[Any, ...] | None = None

    async def __aenter__(self) -> Any:
        return self.connection

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.exit_args = (exc_type, exc_val, exc_tb)
        if self.raise_on_exit is not None:
            raise self.raise_on_exit
        return self.suppress


class _SyncContextManagerFake:
    """Fake sync context manager tracking exit arguments."""

    def __init__(self, connection: Any) -> None:
        self.connection = connection
        self.exit_args: tuple[Any, ...] | None = None

    def __enter__(self) -> Any:
        return self.connection

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.exit_args = (exc_type, exc_val, exc_tb)


async def test_async_manual_handler_closes_connection() -> None:
    """Test async manual handler closes connection on terminal body event."""
    connection_key = "test_connection"
    handler = manual_handler_maker(connection_key)

    mock_connection = AsyncMock()
    mock_connection.close = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
    mock_connection.close.assert_not_awaited()
    assert get_sqlspec_scope_state(scope, connection_key) is mock_connection

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    mock_connection.close.assert_awaited_once()
    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_async_manual_handler_ignores_non_terminus_events() -> None:
    """Test async manual handler ignores non-terminus events."""
    connection_key = "test_connection"
    handler = manual_handler_maker(connection_key)

    mock_connection = AsyncMock()
    mock_connection.close = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    message = cast("Message", {"type": "http.request"})

    await handler(message, scope)

    mock_connection.close.assert_not_awaited()
    assert get_sqlspec_scope_state(scope, connection_key) is mock_connection


async def test_async_autocommit_handler_commits_on_success() -> None:
    """Test async autocommit handler commits on 2xx start and closes on terminal body."""
    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    mock_connection = AsyncMock()
    mock_connection.commit = AsyncMock()
    mock_connection.rollback = AsyncMock()
    mock_connection.close = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)

    mock_connection.commit.assert_awaited_once()
    mock_connection.rollback.assert_not_awaited()
    mock_connection.close.assert_not_awaited()

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)
    mock_connection.close.assert_awaited_once()


async def test_async_autocommit_handler_rolls_back_on_error() -> None:
    """Test async autocommit handler rolls back on 4xx/5xx start and closes on terminal body."""
    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    mock_connection = AsyncMock()
    mock_connection.commit = AsyncMock()
    mock_connection.rollback = AsyncMock()
    mock_connection.close = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 500}), scope)

    mock_connection.commit.assert_not_awaited()
    mock_connection.rollback.assert_awaited_once()
    mock_connection.close.assert_not_awaited()

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)
    mock_connection.close.assert_awaited_once()


async def test_async_autocommit_handler_with_redirect_commit() -> None:
    """Test async autocommit handler commits on 3xx when enabled."""
    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key, commit_on_redirect=True)

    mock_connection = AsyncMock()
    mock_connection.commit = AsyncMock()
    mock_connection.rollback = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    message = cast("Message", {"type": HTTP_RESPONSE_START, "status": 301})

    await handler(message, scope)

    mock_connection.commit.assert_awaited_once()
    mock_connection.rollback.assert_not_awaited()


async def test_async_autocommit_handler_extra_commit_statuses() -> None:
    """Test async autocommit handler uses extra commit statuses."""
    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key, extra_commit_statuses={418})

    mock_connection = AsyncMock()
    mock_connection.commit = AsyncMock()
    mock_connection.rollback = AsyncMock()

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    message = cast("Message", {"type": HTTP_RESPONSE_START, "status": 418})

    await handler(message, scope)

    mock_connection.commit.assert_awaited_once()
    mock_connection.rollback.assert_not_awaited()


async def test_async_autocommit_handler_raises_on_conflicting_statuses() -> None:
    """Test async autocommit handler raises error when status sets overlap."""
    with pytest.raises(ImproperConfigurationError) as exc_info:
        autocommit_handler_maker("test", extra_commit_statuses={418}, extra_rollback_statuses={418})

    assert "must not share" in str(exc_info.value)


async def test_async_lifespan_handler_creates_and_closes_pool() -> None:
    """Test async lifespan handler manages pool lifecycle."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"

    handler = lifespan_handler_maker(config, pool_key)

    mock_app = MagicMock()
    mock_app.state = {}
    mock_app.logger = None

    async with handler(mock_app):
        assert pool_key in mock_app.state
        pool = mock_app.state[pool_key]
        assert pool is not None

    assert pool_key not in mock_app.state


async def test_async_pool_provider_returns_pool() -> None:
    """Test async pool provider returns pool from state."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"

    provider = db_pool_provider_maker(config, pool_key)

    mock_pool = MagicMock()
    state = MagicMock()
    state.get.return_value = mock_pool
    scope = cast("Scope", {})

    result: Any = await provider(state, scope)

    assert result is mock_pool
    state.get.assert_called_once_with(pool_key)


async def test_async_pool_provider_raises_when_pool_missing() -> None:
    """Test async pool provider raises error when pool not in state."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"

    provider = db_pool_provider_maker(config, pool_key)

    state = MagicMock()
    state.get.return_value = None
    scope = cast("Scope", {})

    with pytest.raises(ImproperConfigurationError) as exc_info:
        await provider(state, scope)

    assert pool_key in str(exc_info.value)
    assert "not found in application state" in str(exc_info.value)


async def test_async_connection_provider_creates_connection() -> None:
    """Test async connection provider creates connection from pool."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"
    connection_key = "test_connection"

    provider = db_connection_provider_maker(config, pool_key, connection_key)

    try:
        pool = await config.create_pool()
        state = MagicMock()
        state.get.return_value = pool
        scope = cast("Scope", {})

        connection: Any
        async for connection in provider(state, scope):
            assert connection is not None
            assert get_sqlspec_scope_state(scope, connection_key) is connection
    finally:
        await config.close_pool()


async def test_async_connection_provider_raises_when_pool_missing() -> None:
    """Test async connection provider raises error when pool missing."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"
    connection_key = "test_connection"

    provider = db_connection_provider_maker(config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = None
    scope = cast("Scope", {})

    with pytest.raises(ImproperConfigurationError) as exc_info:
        async for _ in provider(state, scope):
            pass

    assert pool_key in str(exc_info.value)


async def test_sync_connection_provider_supports_context_manager() -> None:
    """Test sync connection provider wraps sync context managers."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"
    connection_key = "test_connection"

    provider = db_connection_provider_maker(config, pool_key, connection_key)

    pool = config.create_pool()
    state = MagicMock()
    state.get.return_value = pool
    scope = cast("Scope", {})

    try:
        async for connection in provider(state, scope):
            assert connection is not None
            assert get_sqlspec_scope_state(scope, connection_key) is connection
    finally:
        pool.close()

    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_async_session_provider_creates_session() -> None:
    """Test async session provider creates driver session."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    connection_key = "test_connection"

    provider = db_session_provider_maker(config, connection_key)

    mock_connection = AsyncMock()

    session: Any
    async for session in provider(mock_connection):
        assert session is not None
        assert session.connection is mock_connection


async def test_sync_manual_handler_closes_connection() -> None:
    """Test manual handler closes sync connections through ensure_async_ on terminal body."""
    connection_key = "test_connection"
    handler = manual_handler_maker(connection_key)

    mock_connection = MagicMock()
    mock_connection.close = MagicMock(return_value=None)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
    mock_connection.close.assert_not_called()

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    mock_connection.close.assert_called_once()
    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_sync_autocommit_handler_commits_on_success() -> None:
    """Test autocommit handler commits sync connections on start and closes on terminal body."""
    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    mock_connection = MagicMock()
    mock_connection.commit = MagicMock(return_value=None)
    mock_connection.rollback = MagicMock(return_value=None)
    mock_connection.close = MagicMock(return_value=None)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_connection)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)

    mock_connection.commit.assert_called_once()
    mock_connection.rollback.assert_not_called()
    mock_connection.close.assert_not_called()

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)
    mock_connection.close.assert_called_once()


async def test_sync_lifespan_handler_creates_and_closes_pool() -> None:
    """Test lifespan handler manages a sync config's pool lifecycle."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    pool_key = "test_pool"

    handler = lifespan_handler_maker(config, pool_key)

    mock_app = MagicMock()
    mock_app.state = {}
    mock_app.logger = None

    async with handler(mock_app):
        assert pool_key in mock_app.state
        assert mock_app.state[pool_key] is not None

    assert pool_key not in mock_app.state


async def test_connection_provider_handover_on_http() -> None:
    """Connection provider hands over context manager when response has not started."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    conn = await anext(gen)

    assert conn is mock_conn
    assert get_sqlspec_scope_state(scope, f"{connection_key}_provider_owned") is True
    assert get_sqlspec_scope_state(scope, connection_key) is mock_conn

    with pytest.raises(StopAsyncIteration):
        await anext(gen)

    assert cm_fake.exit_args is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is cm_fake
    assert get_sqlspec_scope_state(scope, connection_key) is mock_conn
    assert get_sqlspec_scope_state(scope, f"{connection_key}_provider_owned") is None


async def test_manual_handler_terminus_after_handover() -> None:
    """Manual before-send handler completes context manager exit after handover."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    await anext(gen)
    with pytest.raises(StopAsyncIteration):
        await anext(gen)

    handler = manual_handler_maker(connection_key)
    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
    assert cm_fake.exit_args is None

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    assert cm_fake.exit_args == (None, None, None)
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None
    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_connection_provider_websocket_clean_exit() -> None:
    """Websocket connection provider exits clean immediately upon generator end."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "websocket"})

    gen = provider(state, scope)
    await anext(gen)
    with pytest.raises(StopAsyncIteration):
        await anext(gen)

    assert cm_fake.exit_args == (None, None, None)
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None
    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_connection_provider_response_already_started() -> None:
    """Connection provider exits immediately if response has already started."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})
    mark_response_started(scope, create=True)

    gen = provider(state, scope)
    await anext(gen)
    with pytest.raises(StopAsyncIteration):
        await anext(gen)

    assert cm_fake.exit_args == (None, None, None)
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None
    assert get_sqlspec_scope_state(scope, connection_key) is None


async def test_before_send_marks_response_started_only_when_sqlspec_state_present() -> None:
    """before_send marks response started for active SQLSpec scopes and leaves non-DB scopes untouched."""
    handler = autocommit_handler_maker("db_connection")
    empty_scope = cast("Scope", {"type": "http", "state": {}})
    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), empty_scope)
    assert empty_scope["state"] == {}
    assert is_response_started(empty_scope) is False

    db_scope = cast("Scope", {"type": "http", "state": {}})
    set_sqlspec_scope_state(db_scope, "db_connection", MagicMock())
    set_sqlspec_scope_state(db_scope, "db_connection_provider_owned", True)
    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), db_scope)
    assert is_response_started(db_scope) is True


async def test_connection_provider_body_error_forwards_exception() -> None:
    """Exceptions thrown into connection provider are forwarded to context exit."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    await anext(gen)

    err = ValueError("boom")
    with pytest.raises(ValueError) as exc_info:
        await gen.athrow(err)

    assert exc_info.value is err
    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is ValueError
    assert cm_fake.exit_args[1] is err
    assert cm_fake.exit_args[2] is not None
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_provider_owned") is None


async def test_connection_provider_suppressing_context_propagates_exception() -> None:
    """Connection provider propagates exceptions even if context manager attempts suppression."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn, suppress=True)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    await anext(gen)

    err = ValueError("cannot suppress")
    with pytest.raises(ValueError) as exc_info:
        await gen.athrow(err)

    assert exc_info.value is err
    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[1] is err


async def test_connection_provider_sync_manager_receives_exception() -> None:
    """Sync context manager receives thrown exception wrapped via with_ensure_async_."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _SyncContextManagerFake(mock_conn)

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    await anext(gen)

    err = ValueError("sync boom")
    with pytest.raises(ValueError) as exc_info:
        await gen.athrow(err)

    assert exc_info.value is err
    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is ValueError
    assert cm_fake.exit_args[1] is err
    assert cm_fake.exit_args[2] is not None


async def test_connection_provider_exit_failure_propagates_after_cleanup() -> None:
    """Context manager exit failure propagates and scope keys are cleaned up."""
    connection_key = "test_connection"
    pool_key = "test_pool"
    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn, raise_on_exit=RuntimeError("exit crashed"))

    mock_config = MagicMock()
    mock_config.provide_connection.return_value = cm_fake

    provider: Any = db_connection_provider_maker(mock_config, pool_key, connection_key)

    state = MagicMock()
    state.get.return_value = MagicMock()
    scope = cast("Scope", {"type": "http"})

    gen = provider(state, scope)
    await anext(gen)

    with pytest.raises(RuntimeError) as exc_info:
        await gen.athrow(ValueError("original"))

    assert "exit crashed" in str(exc_info.value)
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_provider_owned") is None


async def test_manual_handler_forwards_on_demand_exception() -> None:
    """Manual handler forwards recorded request exception to context exit."""
    from sqlspec.extensions.litestar.handlers import record_request_exception

    connection_key = "test_connection"
    handler = manual_handler_maker(connection_key)

    mock_conn = MagicMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    exc = RuntimeError("handler exploded")
    await record_request_exception(exc, scope)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 500}), scope)
    assert cm_fake.exit_args is None

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is RuntimeError
    assert cm_fake.exit_args[1] is exc
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None


async def test_autocommit_handler_forwards_exception_after_rollback() -> None:
    """Autocommit handler rolls back on 500 start and forwards recorded exception on terminal body."""
    from sqlspec.extensions.litestar.handlers import record_request_exception

    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    mock_conn = AsyncMock()
    mock_conn.commit = AsyncMock()
    mock_conn.rollback = AsyncMock()
    mock_conn.close = AsyncMock()

    cm_fake = _AsyncContextManagerFake(mock_conn)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    exc = ValueError("bad request state")
    await record_request_exception(exc, scope)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 500}), scope)
    mock_conn.commit.assert_not_awaited()
    mock_conn.rollback.assert_awaited_once()
    assert cm_fake.exit_args is None

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is ValueError
    assert cm_fake.exit_args[1] is exc
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None


async def test_autocommit_handler_rolls_back_when_exception_recorded_despite_200_status() -> None:
    """Autocommit handler must roll back rather than commit when an exception is mapped to HTTP 200."""
    from sqlspec.extensions.litestar.handlers import record_request_exception

    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key, extra_commit_statuses={418})

    mock_conn = AsyncMock()
    mock_conn.commit = AsyncMock()
    mock_conn.rollback = AsyncMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    exc = RuntimeError("mapped to 200 fallback")
    await record_request_exception(exc, scope)

    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
    mock_conn.commit.assert_not_awaited()
    mock_conn.rollback.assert_awaited_once()
    assert cm_fake.exit_args is None

    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is RuntimeError
    assert cm_fake.exit_args[1] is exc


async def test_connection_cleanup_middleware_handles_aborts_and_post_start_sessions() -> None:
    """ConnectionCleanupMiddleware exits residual handed-over and post-start connections safely."""
    import asyncio

    from sqlspec.extensions.litestar.plugin import ConnectionCleanupMiddleware, _ConnectionCleanupTarget

    target = _ConnectionCleanupTarget(
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )

    conn_cancel = AsyncMock()
    cm_cancel = _AsyncContextManagerFake(conn_cancel)

    async def cancelling_app(scope: Any, _receive: Any, _send: Any) -> None:
        set_sqlspec_scope_state(scope, "db_connection", conn_cancel)
        set_sqlspec_scope_state(scope, "db_connection_ctx", cm_cancel)
        raise asyncio.CancelledError()

    middleware_cancel = ConnectionCleanupMiddleware(targets=(target,))
    scope_cancel = cast("Scope", {"type": "http", "state": {}})
    with pytest.raises(asyncio.CancelledError):
        await middleware_cancel(cancelling_app)(scope_cancel, AsyncMock(), AsyncMock())

    conn_cancel.rollback.assert_awaited_once()
    assert cm_cancel.exit_args is not None
    assert cm_cancel.exit_args[0] is asyncio.CancelledError
    assert get_sqlspec_scope_state(scope_cancel, "db_connection") is None

    conn_silent = AsyncMock()
    cm_silent = _AsyncContextManagerFake(conn_silent)

    async def silent_abort_app(scope: Any, _receive: Any, _send: Any) -> None:
        set_sqlspec_scope_state(scope, "db_connection", conn_silent)
        set_sqlspec_scope_state(scope, "db_connection_ctx", cm_silent)

    middleware_silent = ConnectionCleanupMiddleware(targets=(target,))
    scope_silent = cast("Scope", {"type": "http", "state": {}})
    await middleware_silent(silent_abort_app)(scope_silent, AsyncMock(), AsyncMock())

    conn_silent.rollback.assert_awaited_once()
    assert cm_silent.exit_args is not None
    assert cm_silent.exit_args[0] is asyncio.CancelledError
    assert get_sqlspec_scope_state(scope_silent, "db_connection") is None

    conn_stream = AsyncMock()
    cm_stream = _AsyncContextManagerFake(conn_stream)

    async def streaming_app(scope: Any, _receive: Any, send: Any) -> None:
        await send({"type": HTTP_RESPONSE_START, "status": 200, "headers": []})
        set_sqlspec_scope_state(scope, "db_connection", conn_stream)
        set_sqlspec_scope_state(scope, "db_connection_ctx", cm_stream)
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    middleware_stream = ConnectionCleanupMiddleware(targets=(target,))
    scope_stream = cast("Scope", {"type": "http", "state": {}})
    await middleware_stream(streaming_app)(scope_stream, AsyncMock(), AsyncMock())

    conn_stream.commit.assert_awaited_once()
    conn_stream.rollback.assert_not_awaited()
    assert cm_stream.exit_args == (None, None, None)
    assert get_sqlspec_scope_state(scope_stream, "db_connection") is None


async def test_autocommit_handler_commit_failure_rolls_back_and_forwards_exception_to_exit() -> None:
    """Autocommit handler rolls back and forwards commit failure to context exit instead of None."""
    import sqlite3

    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    commit_err = sqlite3.IntegrityError("FOREIGN KEY constraint failed")
    mock_conn = AsyncMock()
    mock_conn.commit = AsyncMock(side_effect=commit_err)
    mock_conn.rollback = AsyncMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    message = cast("Message", {"type": HTTP_RESPONSE_START, "status": 200})
    with pytest.raises(sqlite3.IntegrityError) as exc_info:
        await handler(message, scope)

    assert exc_info.value is commit_err
    mock_conn.commit.assert_awaited_once()
    mock_conn.rollback.assert_awaited_once()
    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is sqlite3.IntegrityError
    assert cm_fake.exit_args[1] is commit_err
    assert cm_fake.exit_args[2] is not None
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None


async def test_autocommit_handler_rollback_failure_forwards_exception_to_exit() -> None:
    """Autocommit handler forwards rollback cancellation or failure to context exit instead of None."""
    import asyncio

    connection_key = "test_connection"
    handler = autocommit_handler_maker(connection_key)

    cancel_err = asyncio.CancelledError("cancelled during rollback")
    mock_conn = AsyncMock()
    mock_conn.commit = AsyncMock()
    mock_conn.rollback = AsyncMock(side_effect=cancel_err)
    cm_fake = _AsyncContextManagerFake(mock_conn)

    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    message = cast("Message", {"type": HTTP_RESPONSE_START, "status": 500})
    with pytest.raises(asyncio.CancelledError) as exc_info:
        await handler(message, scope)

    assert exc_info.value is cancel_err
    mock_conn.commit.assert_not_awaited()
    mock_conn.rollback.assert_awaited_once()
    assert cm_fake.exit_args is not None
    assert cm_fake.exit_args[0] is asyncio.CancelledError
    assert cm_fake.exit_args[1] is cancel_err
    assert get_sqlspec_scope_state(scope, connection_key) is None
    assert get_sqlspec_scope_state(scope, f"{connection_key}_ctx") is None


async def test_connection_cleanup_middleware_commit_failure_rolls_back_and_forwards_exception() -> None:
    """ConnectionCleanupMiddleware rolls back and passes commit exception to context exit."""
    from sqlspec.extensions.litestar.plugin import ConnectionCleanupMiddleware, _ConnectionCleanupTarget

    target = _ConnectionCleanupTarget(
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )

    commit_err = RuntimeError("post-start commit failed")
    conn_stream = AsyncMock()
    conn_stream.commit = AsyncMock(side_effect=commit_err)
    conn_stream.rollback = AsyncMock()
    cm_stream = _AsyncContextManagerFake(conn_stream)

    async def streaming_app(scope: Any, _receive: Any, send: Any) -> None:
        await send({"type": HTTP_RESPONSE_START, "status": 200, "headers": []})
        set_sqlspec_scope_state(scope, "db_connection", conn_stream)
        set_sqlspec_scope_state(scope, "db_connection_ctx", cm_stream)
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    middleware = ConnectionCleanupMiddleware(targets=(target,))
    scope = cast("Scope", {"type": "http", "state": {}})

    with pytest.raises(RuntimeError) as exc_info:
        await middleware(streaming_app)(scope, AsyncMock(), AsyncMock())

    assert exc_info.value is commit_err
    conn_stream.commit.assert_awaited_once()
    conn_stream.rollback.assert_awaited_once()
    assert cm_stream.exit_args is not None
    assert cm_stream.exit_args[0] is RuntimeError
    assert cm_stream.exit_args[1] is commit_err
    assert get_sqlspec_scope_state(scope, "db_connection") is None


async def test_connection_cleanup_middleware_isolates_multi_db_teardown() -> None:
    """ConnectionCleanupMiddleware releases all configured targets even when an earlier target fails."""
    import asyncio

    from sqlspec.extensions.litestar.plugin import ConnectionCleanupMiddleware, _ConnectionCleanupTarget

    target1 = _ConnectionCleanupTarget(
        connection_key="db1_connection",
        session_key="db1_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )
    target2 = _ConnectionCleanupTarget(
        connection_key="db2_connection",
        session_key="db2_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )

    conn1 = AsyncMock()
    cm1 = _AsyncContextManagerFake(conn1, raise_on_exit=RuntimeError("db1 exit boom"))
    conn2 = AsyncMock()
    cm2 = _AsyncContextManagerFake(conn2)

    async def two_db_app(scope: Any, _receive: Any, send: Any) -> None:
        await send({"type": HTTP_RESPONSE_START, "status": 200, "headers": []})
        set_sqlspec_scope_state(scope, "db1_connection", conn1)
        set_sqlspec_scope_state(scope, "db1_connection_ctx", cm1)
        set_sqlspec_scope_state(scope, "db2_connection", conn2)
        set_sqlspec_scope_state(scope, "db2_connection_ctx", cm2)
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    middleware = ConnectionCleanupMiddleware(targets=(target1, target2))
    scope = cast("Scope", {"type": "http", "state": {}})

    with pytest.raises(RuntimeError, match="db1 exit boom"):
        await middleware(two_db_app)(scope, AsyncMock(), AsyncMock())

    conn1.commit.assert_awaited_once()
    conn2.commit.assert_awaited_once()
    assert cm2.exit_args == (None, None, None)
    assert get_sqlspec_scope_state(scope, "db1_connection") is None
    assert get_sqlspec_scope_state(scope, "db2_connection") is None

    conn1_b = AsyncMock()
    cm1_b = _AsyncContextManagerFake(conn1_b, raise_on_exit=RuntimeError("db1 regular error"))
    conn2_b = AsyncMock()
    conn2_b.commit = AsyncMock(side_effect=asyncio.CancelledError("db2 cancelled"))
    cm2_b = _AsyncContextManagerFake(conn2_b)

    async def cancel_second_app(scope: Any, _receive: Any, send: Any) -> None:
        await send({"type": HTTP_RESPONSE_START, "status": 200, "headers": []})
        set_sqlspec_scope_state(scope, "db1_connection", conn1_b)
        set_sqlspec_scope_state(scope, "db1_connection_ctx", cm1_b)
        set_sqlspec_scope_state(scope, "db2_connection", conn2_b)
        set_sqlspec_scope_state(scope, "db2_connection_ctx", cm2_b)
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    middleware_b = ConnectionCleanupMiddleware(targets=(target1, target2))
    scope_b = cast("Scope", {"type": "http", "state": {}})

    with pytest.raises(asyncio.CancelledError):
        await middleware_b(cancel_second_app)(scope_b, AsyncMock(), AsyncMock())

    assert cm2_b.exit_args is not None
    assert cm2_b.exit_args[0] is asyncio.CancelledError
    assert get_sqlspec_scope_state(scope_b, "db1_connection") is None
    assert get_sqlspec_scope_state(scope_b, "db2_connection") is None


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("failure", [None, "enter", "exit", "body"])
async def test_tenant_provider_captures_payload_for_acquisition_and_checkin(
    is_async: bool, failure: str | None
) -> None:
    from contextlib import asynccontextmanager, contextmanager
    from types import SimpleNamespace

    from sqlspec.extensions.litestar.plugin import _TenantResolutionTarget
    from sqlspec.extensions.litestar.tenant import TenantResolutionSettings
    from sqlspec.utils.tenant import TenantContext

    events: list[tuple[str, str | None]] = []
    connection = SimpleNamespace()

    @contextmanager
    def sync_connection(pool: object) -> "Generator[Any, None, None]":
        events.append(("enter", TenantContext.get_tenant_id()))
        if failure == "enter":
            raise RuntimeError("entry")
        try:
            yield connection
        finally:
            events.append(("exit", TenantContext.get_tenant_id()))
            if failure == "exit":
                raise RuntimeError("checkin")

    @asynccontextmanager
    async def async_connection(pool: object) -> "AsyncGenerator[Any, None]":
        with sync_connection(pool) as conn:
            yield conn

    async def extractor(scope: object) -> str:
        return "acme"

    config = SimpleNamespace(
        supports_tenant_strategy=True,
        driver_features={"tenant_strategy": object()},
        provide_connection=async_connection if is_async else sync_connection,
    )
    scope = cast("Scope", {"type": "http"})
    provider = db_connection_provider_maker(
        cast("DatabaseConfigProtocol[Any, Any, Any]", config), "pool", "tenant_conn"
    )
    targets = (_TenantResolutionTarget(config, TenantResolutionSettings(tenant_extractor=extractor), ()),)

    async def run_request() -> None:
        iterator = provider(State({"pool": object()}), scope)
        if failure == "enter":
            with pytest.raises(RuntimeError, match="entry"):
                await anext(iterator)
            return
        assert await anext(iterator) is connection
        if failure == "body":
            error = ValueError("body")
            with pytest.raises(ValueError) as raised:
                await iterator.athrow(error)
            assert raised.value is error
            return
        with pytest.raises(StopAsyncIteration):
            await anext(iterator)
        handler = manual_handler_maker("tenant_conn")
        await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
        body_msg = cast("Message", {"type": "http.response.body", "body": b"", "more_body": False})
        if failure == "exit":
            with pytest.raises(RuntimeError, match="checkin"):
                await handler(body_msg, scope)
        else:
            await handler(body_msg, scope)

    await within_tenant_request(targets, scope, run_request)
    assert events == ([("enter", "acme")] if failure == "enter" else [("enter", "acme"), ("exit", "acme")])
    assert TenantContext.current_binding() is None
    assert get_sqlspec_scope_state(scope, "tenant_conn_tenant_payload") is None


@pytest.mark.parametrize("is_async", [False, True])
async def test_tenant_plugin_on_demand_connection(is_async: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.base import SQLSpec
    from sqlspec.extensions.litestar import SQLSpecPlugin
    from sqlspec.utils.tenant import TenantContext

    async def async_checkout(connection: object, payload: object) -> None:
        pass

    async def async_checkin(connection: object, state: object) -> None:
        pass

    from types import SimpleNamespace

    strategy = (
        SimpleNamespace(checkout=async_checkout, checkin=async_checkin)
        if is_async
        else SimpleNamespace(checkout=lambda connection, payload: None, checkin=lambda connection, state: None)
    )
    config_type = AiosqliteConfig if is_async else SqliteConfig
    monkeypatch.setattr(config_type, "supports_tenant_strategy", True)
    monkeypatch.setattr(config_type, "_create_tenant_lease", lambda self: None)
    config = config_type(
        driver_features={"tenant_strategy": strategy},
        extension_config={"litestar": {"tenant_extractor": lambda scope: "acme"}},
    )
    spec = SQLSpec()
    spec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=spec)
    pool = await config.create_pool() if isinstance(config, AiosqliteConfig) else config.create_pool()
    scope = cast("Scope", {"type": "http"})
    state = State({"db_pool": pool})

    async def run_request() -> None:
        if is_async:
            connection = await plugin.provide_db_connection_async("db_connection", state, scope)
        else:
            connection = plugin.provide_db_connection_sync("db_connection", state, scope)
        assert get_sqlspec_scope_state(scope, "db_connection") is connection
        handler = manual_handler_maker("db_connection")
        await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
        await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    try:
        await within_tenant_request(plugin._tenant_targets(), scope, run_request)
        assert TenantContext.get() is None
    finally:
        if isinstance(config, AiosqliteConfig):
            await config.close_pool()
        else:
            config.close_pool()


async def test_tenant_sync_on_demand_closes_rejected_extractor_coroutine(monkeypatch: pytest.MonkeyPatch) -> None:
    import inspect
    from types import SimpleNamespace

    from sqlspec.base import SQLSpec
    from sqlspec.extensions.litestar import SQLSpecPlugin
    from sqlspec.utils.tenant import TenantContext

    async def extract() -> str:
        return "acme"

    coroutine = extract()
    monkeypatch.setattr(SqliteConfig, "supports_tenant_strategy", True)
    strategy = SimpleNamespace(checkout=lambda connection, payload: None, checkin=lambda connection, state: None)
    config = SqliteConfig(
        driver_features={"tenant_strategy": strategy},
        extension_config={"litestar": {"tenant_extractor": lambda scope: coroutine}},
    )
    spec = SQLSpec()
    spec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=spec)
    pool = config.create_pool()
    scope = cast("Scope", {"type": "http"})

    async def run_request() -> None:
        plugin.provide_db_connection_sync("db_connection", State({"db_pool": pool}), scope)

    try:
        with pytest.raises(ImproperConfigurationError, match="synchronous tenant_extractor"):
            await within_tenant_request(plugin._tenant_targets(), scope, run_request)
        assert inspect.getcoroutinestate(coroutine) == inspect.CORO_CLOSED
        assert TenantContext.get() is None
    finally:
        coroutine.close()
        config.close_pool()


@pytest.mark.parametrize("tenant_enabled", [False, True])
async def test_tenant_provider_handoff_rebinds_payload_in_each_owning_context(tenant_enabled: bool) -> None:
    import asyncio
    from contextlib import asynccontextmanager
    from contextvars import copy_context
    from types import SimpleNamespace

    from sqlspec.extensions.litestar.plugin import _TenantResolutionTarget
    from sqlspec.extensions.litestar.tenant import TenantResolutionSettings
    from sqlspec.utils.tenant import TenantContext

    events: list[tuple[str, str | None]] = []
    connection = object()

    @asynccontextmanager
    async def connection_context(pool: object) -> "AsyncGenerator[object, None]":
        events.append(("acquire", TenantContext.get_tenant_id()))
        try:
            yield connection
        finally:
            events.append(("checkin", TenantContext.get_tenant_id()))

    config = SimpleNamespace(
        supports_tenant_strategy=tenant_enabled,
        driver_features={"tenant_strategy": object()} if tenant_enabled else {},
        provide_connection=connection_context,
    )
    scope = cast("Scope", {"type": "http"})
    provider = db_connection_provider_maker(
        cast("DatabaseConfigProtocol[Any, Any, Any]", config), "pool", "db_connection"
    )
    targets = (_TenantResolutionTarget(config, TenantResolutionSettings(tenant_extractor=lambda scope: "acme"), ()),)
    iterator = provider(State({"pool": object()}), scope)

    async def enter() -> object:
        if tenant_enabled:
            return await anext(iterator)
        with TenantContext.scope("child"):
            result = await anext(iterator)
            assert TenantContext.get_tenant_id() == "child"
            return result

    async def run_request() -> None:
        assert await asyncio.create_task(enter(), context=copy_context()) is connection
        with pytest.raises(StopAsyncIteration):
            await anext(iterator)
        with TenantContext.scope("cleanup"):
            handler = manual_handler_maker("db_connection")
            await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": 200}), scope)
            await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)
            assert TenantContext.get_tenant_id() == "cleanup"

    with TenantContext.scope("parent"):
        await within_tenant_request(targets, scope, run_request)
        assert TenantContext.get_tenant_id() == "parent"
    expected = "acme" if tenant_enabled else None
    assert events == [("acquire", expected), ("checkin", expected)]


@pytest.mark.parametrize("mode", ["manual", "autocommit"])
@pytest.mark.parametrize(
    ("messages", "expect_released", "expect_deferred"),
    [
        (
            [
                {"type": HTTP_RESPONSE_START, "status": 200},
                {"type": "http.response.body", "body": b"done", "more_body": False},
            ],
            True,
            False,
        ),
        (
            [
                {"type": HTTP_RESPONSE_START, "status": 200},
                {"type": "http.response.body", "body": b"chunk", "more_body": True},
                {"type": "http.response.body", "body": b"", "more_body": False},
            ],
            False,
            True,
        ),
        ([{"type": "websocket.close", "code": 1000}], True, False),
        ([{"type": "websocket.disconnect", "code": 1000}], True, False),
    ],
    ids=["single_body", "streaming_body", "websocket_close", "websocket_disconnect"],
)
async def test_before_send_handlers_release_and_stream_deferral(
    mode: str, messages: "list[dict[str, Any]]", expect_released: bool, expect_deferred: bool
) -> None:
    """Before-send handlers release on terminal body or websocket close and defer streaming responses."""
    connection_key = "db_connection"
    session_scope_key = "db_session_instance"
    mock_conn = AsyncMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)
    handler = (
        manual_handler_maker(connection_key, session_scope_key=session_scope_key)
        if mode == "manual"
        else autocommit_handler_maker(connection_key, session_scope_key=session_scope_key)
    )
    scope = cast("Scope", {"type": "http" if messages[0]["type"].startswith("http.") else "websocket"})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    for msg in messages:
        await handler(cast("Message", msg), scope)

    if expect_released:
        assert cm_fake.exit_args == (None, None, None)
        assert get_sqlspec_scope_state(scope, connection_key) is None
        assert get_sqlspec_scope_state(scope, f"{connection_key}_stream_deferred") is None
    else:
        assert cm_fake.exit_args is None
        assert get_sqlspec_scope_state(scope, connection_key) is mock_conn
        assert get_sqlspec_scope_state(scope, f"{connection_key}_stream_deferred") is expect_deferred


@pytest.mark.parametrize(
    ("has_session", "auto_begin", "in_tx", "status", "expected_session_op", "expected_conn_op"),
    [
        (True, False, True, 200, "commit", None),
        (True, False, True, 500, "rollback", None),
        (True, True, False, 200, None, None),
        (True, True, False, 500, None, None),
        (True, True, True, 200, "commit", None),
        (False, False, False, 200, None, "commit"),
        (False, False, False, 500, None, "rollback"),
    ],
    ids=[
        "session_commit",
        "session_rollback",
        "armed_idle_200_skips",
        "armed_idle_500_skips",
        "armed_active_tx_commits",
        "fallback_conn_commit",
        "fallback_conn_rollback",
    ],
)
async def test_autocommit_handler_finalizes_through_session_and_detaches_on_release(
    has_session: bool,
    auto_begin: bool,
    in_tx: bool,
    status: int,
    expected_session_op: str | None,
    expected_conn_op: str | None,
) -> None:
    """Autocommit handler finalizes via Driver session, honors armed idle state, emits session end, and detaches."""
    connection_key = "db_connection"
    session_scope_key = "db_session_instance"
    ended_sessions: list[Any] = []
    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/db"},
        observability_config=ObservabilityConfig(
            lifecycle=cast("LifecycleConfig", {"on_session_end": [lambda ctx: ended_sessions.append(ctx["session"])]})
        ),
    )
    mock_conn = AsyncMock()
    mock_conn.is_in_transaction = MagicMock(return_value=in_tx)
    tx = AsyncMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)
    scope = cast("Scope", {"type": "http"})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    session: Any = None
    if has_session:
        session = build_db_session(config, mock_conn, "autocommit")
        session._auto_begin_on_write = auto_begin
        session._transaction = tx
        set_sqlspec_scope_state(scope, session_scope_key, session)

    handler = autocommit_handler_maker(connection_key, session_scope_key=session_scope_key)
    await handler(cast("Message", {"type": HTTP_RESPONSE_START, "status": status}), scope)
    await handler(cast("Message", {"type": "http.response.body", "body": b"", "more_body": False}), scope)

    if expected_session_op == "commit":
        tx.commit.assert_awaited_once()
        tx.rollback.assert_not_awaited()
    elif expected_session_op == "rollback":
        tx.rollback.assert_awaited_once()
        tx.commit.assert_not_awaited()
    else:
        tx.commit.assert_not_awaited()
        tx.rollback.assert_not_awaited()

    if expected_conn_op == "commit":
        mock_conn.commit.assert_awaited_once()
        mock_conn.rollback.assert_not_awaited()
    elif expected_conn_op == "rollback":
        mock_conn.rollback.assert_awaited_once()
        mock_conn.commit.assert_not_awaited()
    else:
        mock_conn.commit.assert_not_awaited()
        mock_conn.rollback.assert_not_awaited()

    if session is not None:
        assert ended_sessions == [session]
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            _ = session.connection.cursor


@pytest.mark.parametrize(
    ("adapter_kind", "commit_mode", "expect_auto_begin"),
    [
        ("asyncpg", "autocommit", True),
        ("asyncpg", "autocommit_include_redirect", True),
        ("asyncpg", "manual", True),
        ("duckdb", "autocommit", True),
        ("aiosqlite", "autocommit", False),
    ],
)
async def test_session_provider_prepares_arms_and_emits_session_start(
    adapter_kind: str, commit_mode: str, expect_auto_begin: bool
) -> None:
    """db_session_provider_maker prepares the driver, arms lazy begin on target adapters, caches in scope, and accepts positional calls."""
    started: list[Any] = []

    async def _on_start(ctx: dict[str, Any]) -> None:
        started.append(ctx["session"])

    obs = ObservabilityConfig(lifecycle=cast("LifecycleConfig", {"on_session_start": [_on_start]}))
    if adapter_kind == "asyncpg":
        config: Any = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/db"}, observability_config=obs)
    elif adapter_kind == "duckdb":
        config = DuckDBConfig(connection_config={"database": ":memory:litestar_arm_test"}, observability_config=obs)
    else:
        config = AiosqliteConfig(connection_config={"database": ":memory:"}, observability_config=obs)

    prepared: list[Any] = []
    original_prepare = config._prepare_driver

    def _tracking_prepare(driver: Any) -> Any:
        prepared.append(driver)
        return original_prepare(driver)

    config._prepare_driver = _tracking_prepare
    provider = db_session_provider_maker(
        config, "db_connection", session_scope_key="db_session_instance", commit_mode=cast("Any", commit_mode)
    )
    mock_conn = MagicMock()
    scope = cast("Scope", {"type": "http"})

    sessions: list[Any] = [sess async for sess in provider(db_connection=mock_conn, scope=scope)]
    sessions.extend([sess async for sess in provider(db_connection=mock_conn, scope=scope)])

    assert len(sessions) == 2
    assert sessions[0] is sessions[1]
    assert len(prepared) == 1
    assert started == [sessions[0]]
    assert sessions[0]._auto_begin_on_write is expect_auto_begin
    assert get_sqlspec_scope_state(scope, "db_session_instance") is sessions[0]

    positional_sessions: list[Any] = [sess async for sess in provider(MagicMock())]
    assert len(positional_sessions) == 1
    assert positional_sessions[0] is not sessions[0]


@pytest.mark.parametrize("exit_mode", ["exception", "response_started", "websocket"])
async def test_connection_provider_direct_exit_emits_session_end_and_detaches_session(
    tmp_path: Path, exit_mode: str
) -> None:
    """Direct exit from db_connection_provider_maker emits on_session_end once and detaches the driver session."""
    ended_sessions: list[Any] = []

    async def _on_end(ctx: dict[str, Any]) -> None:
        ended_sessions.append(ctx["session"])

    obs = ObservabilityConfig(lifecycle=cast("LifecycleConfig", {"on_session_end": [_on_end]}))
    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / f"direct_{exit_mode}.db")}, observability_config=obs
    )
    conn_provider = db_connection_provider_maker(config, "db_pool", "db_connection")
    sess_provider = db_session_provider_maker(config, "db_connection", session_scope_key="db_session_instance")

    state = State({"db_pool": await config.create_pool()})
    scope_type = "websocket" if exit_mode == "websocket" else "http"
    scope = cast("Scope", {"type": scope_type})
    if exit_mode == "response_started":
        mark_response_started(scope, create=True)

    conn_gen = conn_provider(state, scope)
    try:
        conn = await anext(conn_gen)
        sess_gen = sess_provider(db_connection=conn, scope=scope)
        session = await anext(sess_gen)
        await sess_gen.aclose()
        if exit_mode == "exception":
            with pytest.raises(RuntimeError, match="route failure"):
                await conn_gen.athrow(RuntimeError("route failure"))
        else:
            with pytest.raises(StopAsyncIteration):
                await anext(conn_gen)

        assert ended_sessions == [session]
        assert session.connection is _CLOSED_CONNECTION
        assert get_sqlspec_scope_state(scope, "db_connection_session") is None
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            _ = session.connection.cursor
    finally:
        await config.close_pool()


@pytest.mark.parametrize(
    ("commit_mode", "status_code", "explicit_commit", "extra_commit", "expect_persisted"),
    [
        (None, 200, False, None, True),
        (None, 303, False, None, False),
        ("autocommit_include_redirect", 302, False, None, True),
        ("autocommit_include_redirect", 303, False, None, True),
        ("autocommit_include_redirect", 400, False, None, False),
        ("manual", 200, False, {200}, False),
        ("manual", 200, True, None, True),
    ],
)
def test_litestar_commit_mode_redirect_and_manual_rollback_behavior(
    tmp_path: Path,
    commit_mode: str | None,
    status_code: int,
    explicit_commit: bool,
    extra_commit: "set[int] | None",
    expect_persisted: bool,
) -> None:
    """Verify Litestar default autocommit, Inertia 302/303 redirect commit, and manual rollback."""
    import sqlite3

    from litestar import Litestar, Response, post
    from litestar.di import NamedDependency
    from litestar.testing import TestClient

    from sqlspec import SQLSpec
    from sqlspec.extensions.litestar import SQLSpecPlugin

    database = str(tmp_path / "litestar_modes.db")
    conn = sqlite3.connect(database)
    conn.execute("CREATE TABLE items (value TEXT)")
    conn.commit()
    conn.close()

    litestar_cfg: dict[str, Any] = {}
    if commit_mode is not None:
        litestar_cfg["commit_mode"] = commit_mode
    if extra_commit is not None:
        litestar_cfg["extra_commit_statuses"] = extra_commit

    config = AiosqliteConfig(
        connection_config={"database": database}, extension_config={"litestar": litestar_cfg} if litestar_cfg else {}
    )
    spec = SQLSpec()
    spec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=spec)

    @post("/write")
    async def write_route(db_session: NamedDependency[Any]) -> Response[dict[str, Any]]:
        await db_session.execute("INSERT INTO items VALUES (:val)", {"val": "written"})
        if explicit_commit:
            await db_session.commit()
        return Response({"status": status_code}, status_code=status_code)

    app = Litestar(route_handlers=[write_route], plugins=[plugin])
    with TestClient(app) as client:
        resp = client.post("/write")
        assert resp.status_code == status_code

    reader = sqlite3.connect(database)
    try:
        rows = reader.execute("SELECT value FROM items").fetchall()
    finally:
        reader.close()
    assert rows == ([("written",)] if expect_persisted else [])


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("commit", [True, False])
async def test_finalize_request_transaction_handles_sync_and_async_sessions(
    tmp_path: Path, is_async: bool, commit: bool
) -> None:
    """_finalize_request_transaction commits or rolls back real sync and async driver sessions."""
    from sqlspec.extensions.litestar.handlers import _finalize_request_transaction

    db_path = str(tmp_path / f"finalize_{is_async}_{commit}.db")
    if is_async:
        async_cfg = AiosqliteConfig(connection_config={"database": db_path})
        pool = await async_cfg.create_pool()
        try:
            async with async_cfg.provide_connection(pool) as conn:
                session = build_db_session(async_cfg, conn, "autocommit")
                await session.execute("CREATE TABLE t (v TEXT)")
                await _finalize_request_transaction(session, conn, commit=commit)
        finally:
            await async_cfg.close_pool()
        return

    sync_cfg = SqliteConfig(connection_config={"database": db_path})
    sync_pool = sync_cfg.create_pool()
    try:
        with sync_cfg.provide_connection(sync_pool) as conn:
            session = build_db_session(sync_cfg, conn, "autocommit")
            session.execute("CREATE TABLE t (v TEXT)")
            await _finalize_request_transaction(session, conn, commit=commit)
    finally:
        sync_cfg.close_pool()


@pytest.mark.parametrize("failing_step", ["observer", "streams"])
async def test_release_connection_exits_cm_when_observer_or_streams_raise(failing_step: str) -> None:
    """_release_connection always exits connection_cm even when observers or stream cleanup raise."""
    from contextlib import AbstractAsyncContextManager
    from types import SimpleNamespace

    from sqlspec.extensions.litestar.handlers import _release_connection

    exited = False

    class _TrackingCM(AbstractAsyncContextManager[Any]):
        async def __aenter__(self) -> Any:
            return object()

        async def __aexit__(self, *exc_info: Any) -> bool:
            nonlocal exited
            exited = True
            return False

    async def _fail_end(_session: Any) -> None:
        msg = "observer failed"
        raise RuntimeError(msg)

    async def _ok_end(_session: Any) -> None:
        return None

    async def _fail_streams(*, error: bool = False) -> None:
        _ = error
        msg = "stream close failed"
        raise RuntimeError(msg)

    async def _ok_streams(*, error: bool = False) -> None:
        _ = error

    session = SimpleNamespace(
        is_async=True,
        observability=SimpleNamespace(
            is_idle=False, emit_session_end_async=_fail_end if failing_step == "observer" else _ok_end
        ),
        _close_open_streams=_fail_streams if failing_step == "streams" else _ok_streams,
        _mark_closed=lambda: None,
    )
    scope = cast("Scope", {})
    set_sqlspec_scope_state(scope, "db_conn_session", session)
    cm = _TrackingCM()
    with pytest.raises(RuntimeError, match="observer failed" if failing_step == "observer" else "stream close failed"):
        await _release_connection(cm, object(), scope, connection_key="db_conn")
    assert exited is True


async def test_no_pool_configs_work_in_di_and_ensure_connection() -> None:
    """NoPoolSyncConfig and NoPoolAsyncConfig check out connections without requiring a pool in app state."""
    from contextlib import asynccontextmanager, contextmanager
    from types import SimpleNamespace

    from sqlspec.config import NoPoolAsyncConfig, NoPoolSyncConfig
    from sqlspec.extensions.litestar import SQLSpecPlugin
    from sqlspec.extensions.litestar.handlers import db_connection_provider_maker

    sync_conn = object()
    async_conn = object()

    class _NoPoolSync(NoPoolSyncConfig[Any, Any]):
        connection_type = object
        driver_type = object

        @contextmanager
        def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
            assert args == ()
            yield sync_conn

    class _NoPoolAsync(NoPoolAsyncConfig[Any, Any]):
        connection_type = object
        driver_type = object

        @asynccontextmanager
        async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
            assert args == ()
            yield async_conn

    sync_cfg = _NoPoolSync()
    async_cfg = _NoPoolAsync()
    plugin = SQLSpecPlugin([sync_cfg, async_cfg])
    sync_state = plugin._plugin_configs[0]
    async_state = plugin._plugin_configs[1]
    app_state = cast("Any", SimpleNamespace(get=lambda _key, default=None: default))

    sync_scope = cast("Scope", {"type": "http"})
    assert plugin._ensure_connection_sync(sync_state, app_state, sync_scope) is sync_conn

    async_scope = cast("Scope", {"type": "http"})
    assert await plugin._ensure_connection_async(async_state, app_state, async_scope) is async_conn

    provider = db_connection_provider_maker(async_cfg, "missing_pool", "async_conn")
    di_scope = cast("Scope", {"type": "http"})
    gen = provider(app_state, di_scope)
    assert await anext(gen) is async_conn
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


async def test_ensure_connection_async_serializes_concurrent_checkouts() -> None:
    """Concurrent _ensure_connection_async calls on one scope check out only a single connection."""
    import asyncio
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from sqlspec.config import NoPoolAsyncConfig
    from sqlspec.extensions.litestar import SQLSpecPlugin

    checkouts = 0
    conn = object()

    class _SlowNoPoolAsync(NoPoolAsyncConfig[Any, Any]):
        connection_type = object
        driver_type = object

        @asynccontextmanager
        async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
            nonlocal checkouts
            checkouts += 1
            await asyncio.sleep(0.01)
            yield conn

    cfg = _SlowNoPoolAsync()
    plugin = SQLSpecPlugin(cfg)
    pstate = plugin._plugin_configs[0]
    app_state = cast("Any", SimpleNamespace(get=lambda _key, default=None: default))
    scope = cast("Scope", {"type": "http"})

    first, second = await asyncio.gather(
        plugin._ensure_connection_async(pstate, app_state, scope),
        plugin._ensure_connection_async(pstate, app_state, scope),
    )
    assert first is conn
    assert second is conn
    assert checkouts == 1


@pytest.mark.parametrize("commit_mode", ["manual", "autocommit", "autocommit_include_redirect"])
@pytest.mark.parametrize("event_type", ["websocket.close", "websocket.disconnect"])
async def test_websocket_rolls_back_uncommitted_tx_across_commit_modes(commit_mode: str, event_type: str) -> None:
    """WebSocket close and disconnect roll back uncommitted transactions in every commit mode."""
    connection_key = "ws_conn"
    handler = (
        manual_handler_maker(connection_key)
        if commit_mode == "manual"
        else autocommit_handler_maker(connection_key, commit_on_redirect=commit_mode == "autocommit_include_redirect")
    )
    mock_conn = AsyncMock()
    cm_fake = _AsyncContextManagerFake(mock_conn)
    scope = cast("Scope", {"type": "websocket"})
    set_sqlspec_scope_state(scope, connection_key, mock_conn)
    set_sqlspec_scope_state(scope, f"{connection_key}_ctx", cm_fake)

    await handler(cast("Message", {"type": event_type}), scope)

    mock_conn.commit.assert_not_awaited()
    mock_conn.rollback.assert_awaited_once()
    assert cm_fake.exit_args == (None, None, None)


async def test_db_connection_provider_maker_rolls_back_on_normal_websocket_exit() -> None:
    """db_connection_provider_maker rolls back uncommitted WebSocket transactions on normal exit."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from sqlspec.config import NoPoolAsyncConfig
    from sqlspec.extensions.litestar.handlers import db_connection_provider_maker

    mock_conn = AsyncMock()

    class _NoPoolWsAsync(NoPoolAsyncConfig[Any, Any]):
        @asynccontextmanager
        async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
            yield mock_conn

    provider = db_connection_provider_maker(_NoPoolWsAsync(), "unused_pool", "ws_conn")
    app_state = cast("Any", SimpleNamespace(get=lambda _key, default=None: default))
    scope = cast("Scope", {"type": "websocket"})
    gen = provider(app_state, scope)
    assert await anext(gen) is mock_conn
    with pytest.raises(StopAsyncIteration):
        await anext(gen)

    mock_conn.commit.assert_not_awaited()
    mock_conn.rollback.assert_awaited_once()


async def test_lifespan_logs_pool_close_error_when_app_logger_is_none(caplog: pytest.LogCaptureFixture) -> None:
    """lifespan_handler_maker falls back to the SQLSpec module logger when app.logger is None."""
    mock_config = MagicMock()
    mock_config.is_async = True
    mock_config.has_replicas = False
    mock_config.create_pool = AsyncMock(return_value="pool-handle")
    mock_config.close_pool = AsyncMock(side_effect=RuntimeError("pool shutdown boom"))

    lifespan = lifespan_handler_maker(mock_config, "db_pool")
    app = MagicMock()
    app.state = {}
    app.logger = None

    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        async with lifespan(app):
            assert app.state["db_pool"] == "pool-handle"

    assert any("Error closing database pool for db_pool" in rec.getMessage() for rec in caplog.records)


async def test_open_request_resource_async_preserves_sync_context_thread_affinity() -> None:
    """_open_request_resource_async enters and exits sync context managers on the same thread."""
    enter_thread_ids: list[int] = []
    exit_thread_ids: list[int] = []
    lock = threading.RLock()
    resource = object()

    @contextmanager
    def sync_cm() -> "Generator[Any, None, None]":
        lock.acquire()
        enter_thread_ids.append(threading.get_ident())
        try:
            yield resource
        finally:
            exit_thread_ids.append(threading.get_ident())
            lock.release()

    mock_config = MagicMock()
    mock_config.driver_features = {}
    mock_config.provide_replica_connection.return_value = sync_cm()

    scope = cast("Scope", {"type": "http", "state": {}})
    acquired = await _open_request_resource_async(mock_config, scope, "db_replica_connection", "connection")
    assert acquired is resource

    ctx = get_sqlspec_scope_state(scope, "db_replica_connection_ctx")
    await ctx.__aexit__(None, None, None)
    assert enter_thread_ids == exit_thread_ids
    assert lock.acquire(blocking=False) is True
    lock.release()


def test_db_session_provider_annotations_are_runtime_unquoted_types() -> None:
    """DI provider functions expose runtime unquoted annotations compatible with Litestar 3."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    provider = db_session_provider_maker(config, "db_connection")
    assert all(not isinstance(ann, str) for ann in provider.__annotations__.values())
