"""Tests for Litestar correlation middleware behavior."""

from collections.abc import Awaitable, Callable
from typing import Any, cast

import pytest

from sqlspec.extensions.litestar.plugin import CORRELATION_STATE_KEY, CorrelationMiddleware, get_sqlspec_scope_state
from sqlspec.utils.correlation import CorrelationContext


async def _noop_receive() -> dict[str, str]:
    return {"type": "http.request"}


async def _noop_send(_message: Any) -> None:
    return None


async def _call_middleware(
    scope: dict[str, Any],
    app: Callable[[Any, Any, Any], Awaitable[None]],
    *,
    headers: tuple[str, ...] = ("x-request-id",),
) -> None:
    middleware = CorrelationMiddleware(headers=headers)
    await middleware(cast("Any", app))(cast("Any", scope), cast("Any", _noop_receive), cast("Any", _noop_send))


async def test_litestar_correlation_middleware_restores_previous_correlation_id() -> None:
    CorrelationContext.set("outer")
    seen: dict[str, Any] = {}

    async def app(_scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()

    scope = {"type": "http", "headers": [(b"x-request-id", b"inner")]}

    try:
        await _call_middleware(scope, app)
        assert seen["cid"] == "inner"
        assert CorrelationContext.get() == "outer"
    finally:
        CorrelationContext.clear()


async def test_litestar_correlation_middleware_sanitizes_header_value() -> None:
    seen: dict[str, Any] = {}
    raw_value = f"  {'x' * 200}  "

    async def app(scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()
        seen["scope_cid"] = get_sqlspec_scope_state(scope, CORRELATION_STATE_KEY)

    scope = {"type": "http", "headers": [(b"x-request-id", raw_value.encode())]}

    await _call_middleware(scope, app)

    assert seen["cid"] == "x" * 128
    assert seen["scope_cid"] == "x" * 128
    assert get_sqlspec_scope_state(cast("Any", scope), CORRELATION_STATE_KEY) is None


async def test_litestar_correlation_middleware_uses_additional_header() -> None:
    seen: dict[str, Any] = {}

    async def app(_scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()

    scope = {"type": "http", "headers": [(b"x-correlation-id", b"secondary")]}

    await _call_middleware(scope, app, headers=("x-request-id", "x-correlation-id"))

    assert seen["cid"] == "secondary"


async def test_litestar_correlation_middleware_generates_id_when_headers_missing() -> None:
    seen: dict[str, Any] = {}

    async def app(_scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()

    scope = {"type": "http", "headers": []}

    await _call_middleware(scope, app)

    assert isinstance(seen["cid"], str)
    assert seen["cid"]


async def test_litestar_correlation_middleware_skips_non_http_scope() -> None:
    CorrelationContext.set("outer")
    seen: dict[str, Any] = {}

    async def app(_scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()

    try:
        await _call_middleware({"type": "websocket", "headers": [(b"x-request-id", b"inner")]}, app)
        assert seen["cid"] == "outer"
        assert CorrelationContext.get() == "outer"
    finally:
        CorrelationContext.clear()


async def test_litestar_correlation_middleware_ignores_binary_unrelated_headers_and_invalid_trace_bytes() -> None:
    """Raw latin-1 bytes in unrelated headers or grpc-trace-bin never raise UnicodeDecodeError."""
    seen: dict[str, Any] = {}

    async def app(_scope: Any, _receive: Any, _send: Any) -> None:
        seen["cid"] = CorrelationContext.get()

    scope = {
        "type": "http",
        "headers": [
            (b"x-binary", b"\x80\xff"),
            (b"grpc-trace-bin", b"\x00\x80\xff"),
            (b"x-correlation-id", b"first-valid"),
            (b"x-correlation-id", b"second-duplicate"),
        ],
    }

    await _call_middleware(scope, app, headers=("grpc-trace-bin", "x-correlation-id"))
    assert seen["cid"] == "first-valid"


async def test_litestar_correlation_middleware_cleanup_tolerates_missing_key() -> None:
    """Deleting a correlation key already popped downstream never raises KeyError."""
    from sqlspec.extensions.litestar._utils import delete_sqlspec_scope_state

    async def popping_app(scope: Any, _receive: Any, _send: Any) -> None:
        delete_sqlspec_scope_state(scope, CORRELATION_STATE_KEY)

    scope: dict[str, Any] = {"type": "http", "headers": [(b"x-request-id", b"cid-missing")]}
    await _call_middleware(scope, popping_app)
    assert get_sqlspec_scope_state(cast("Any", scope), CORRELATION_STATE_KEY) is None


@pytest.mark.parametrize("enable_sqlcommenter", [False, True])
def test_litestar_correlation_and_cleanup_middleware_ordering(enable_sqlcommenter: bool) -> None:
    """CorrelationMiddleware runs outer to ConnectionCleanupMiddleware on app init."""
    from litestar import Litestar, get
    from litestar.middleware import ASGIMiddleware, DefineMiddleware
    from litestar.testing import TestClient

    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite.config import SqliteConfig
    from sqlspec.core import StatementConfig
    from sqlspec.extensions.litestar.plugin import ConnectionCleanupMiddleware, SQLCommenterMiddleware, SQLSpecPlugin

    @get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    spec = SQLSpec()
    spec.add_config(
        SqliteConfig(
            connection_config={"database": ":memory:"},
            statement_config=StatementConfig(enable_sqlcommenter=enable_sqlcommenter),
        )
    )
    plugin = SQLSpecPlugin(sqlspec=spec)
    app = Litestar(route_handlers=[health], plugins=[plugin])

    middleware_classes = [
        type(entry)
        if isinstance(entry, ASGIMiddleware)
        else (entry.middleware if isinstance(entry, DefineMiddleware) else entry)
        for entry in app.middleware
    ]
    assert middleware_classes.index(CorrelationMiddleware) < middleware_classes.index(ConnectionCleanupMiddleware)
    if enable_sqlcommenter:
        assert middleware_classes.index(SQLCommenterMiddleware) < middleware_classes.index(ConnectionCleanupMiddleware)
    else:
        assert SQLCommenterMiddleware not in middleware_classes

    with TestClient(app) as client:
        response = client.get("/health", headers={"x-request-id": "req-123"})
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
