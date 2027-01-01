"""Verified tenant resolution and guards for the Litestar integration."""

import asyncio
import importlib.util
import sys
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager
from inspect import isawaitable
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import pytest

pytest.importorskip("litestar")

from collections.abc import AsyncGenerator, Generator

from litestar import Controller, Litestar, Request, WebSocket, get, websocket
from litestar.connection import ASGIConnection
from litestar.di import NamedDependency
from litestar.enums import ScopeType
from litestar.exceptions import (
    NotAuthorizedException,
    PermissionDeniedException,
    WebSocketDisconnect,
    WebSocketException,
)
from litestar.middleware import ASGIMiddleware, DefineMiddleware
from litestar.params import FromPath
from litestar.testing import TestClient
from litestar.types import ASGIApp, Empty, Guard, Receive, Scope, Send

from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import ImproperConfigurationError, TenantContextError
from sqlspec.extensions.litestar import (
    SQLSpecPlugin,
    SQLSpecTenantMiddleware,
    TenantResolutionSettings,
    is_scope_authenticated,
    require_tenant,
    resolve_litestar_tenant,
    set_request_tenant,
)
from sqlspec.extensions.litestar._tenant_resolution import _DEFAULT_ROUTE_PLAN_CACHE, clear_route_tenant_plans
from sqlspec.extensions.litestar.plugin import SQLSpecTenantRequestMiddleware, _TenantResolutionTarget
from sqlspec.extensions.litestar.tenant import resolve_route_tenant
from sqlspec.utils.tenant import TenantContext, TenantContextPayload
from tests.unit.extensions._tenant_configs import AsyncRecordingStrategy, TenantAiosqliteConfig
from tests.unit.extensions.test_litestar._request import within_tenant_request

if TYPE_CHECKING:
    from litestar.handlers import BaseRouteHandler


async def _resolve(scope: dict[str, Any], **settings: Any) -> TenantContextPayload | None:
    value = resolve_litestar_tenant(scope, TenantResolutionSettings(**settings))
    return await value if isinstance(value, Awaitable) else value


async def _invoke_guard(
    guard: Guard, scope: dict[str, Any], *, app: Any = None, opt: dict[str, Any] | None = None
) -> None:
    connection = cast("ASGIConnection[Any, Any, Any, Any]", SimpleNamespace(scope=scope, app=app))
    route_handler = cast("BaseRouteHandler", SimpleNamespace(opt=opt or {}))
    result = guard(connection, route_handler)
    if isawaitable(result):
        await result


async def test_tenant_bypass_precedes_extractor() -> None:
    def extractor(scope: object) -> None:
        raise AssertionError("bypass must skip extractor")

    result = await _resolve({"route_handler": SimpleNamespace(opt={"tenant_bypass": True})}, tenant_extractor=extractor)
    assert result == TenantContextPayload.bypass()


@pytest.mark.parametrize("as_connection", [False, True])
async def test_tenant_explicit_scope_receipt(as_connection: bool) -> None:
    scope: dict[str, Any] = {}
    target = SimpleNamespace(scope=scope) if as_connection else scope
    payload = set_request_tenant(target, UUID("12345678-1234-5678-1234-567812345678"), variables={"region": "eu"})

    assert await _resolve(scope) == payload
    assert payload.tenant_id == "12345678-1234-5678-1234-567812345678"
    assert dict(payload.variables) == {"region": "eu"}


@pytest.mark.parametrize(
    "value", ["acme", UUID("12345678-1234-5678-1234-567812345678"), None, TenantContextPayload.bypass()]
)
@pytest.mark.parametrize("is_async", [False, True])
async def test_tenant_custom_extractor(value: TenantContextPayload | str | UUID | None, is_async: bool) -> None:
    async def async_extractor(scope: object) -> object:
        return value

    def sync_extractor(scope: object) -> object:
        return value

    result = await _resolve({}, tenant_extractor=async_extractor if is_async else sync_extractor)
    expected = value if isinstance(value, TenantContextPayload) or value is None else TenantContextPayload(value)
    assert result == expected


@pytest.mark.parametrize("scope", [{}, {"user": SimpleNamespace(is_authenticated=False, user={"tenant_id": "acme"})}])
async def test_tenant_no_verified_authentication(scope: dict[str, Any]) -> None:
    assert await _resolve(scope) is None


@pytest.mark.parametrize(
    "scope",
    [
        {"user": {"tenant_id": "acme"}},
        {"user": SimpleNamespace(tenant_id="acme")},
        {"auth": SimpleNamespace(authorization=SimpleNamespace(attributes={"tenant_id": "acme"}))},
        {"auth": SimpleNamespace(extras={"tenant_id": "acme"})},
        {"auth": {"tenant_id": "acme"}},
        {"user": SimpleNamespace(is_authenticated=True, user={"tenant_id": "acme"})},
    ],
)
async def test_tenant_direct_verified_identity(scope: dict[str, Any]) -> None:
    assert await _resolve(scope) == TenantContextPayload("acme")


@pytest.mark.parametrize("membership_source", ["snapshot_ids", "snapshot_roles", "user", "auth_extras"])
async def test_tenant_single_membership_sources(membership_source: str) -> None:
    scope: dict[str, Any]
    if membership_source == "snapshot_ids":
        scope = {"auth": SimpleNamespace(authorization=SimpleNamespace(tenant_ids=frozenset({"acme"})))}
    elif membership_source == "snapshot_roles":
        scope = {"auth": SimpleNamespace(authorization=SimpleNamespace(tenant_roles={"acme": frozenset({"reader"})}))}
    elif membership_source == "user":
        scope = {"user": {"tenant_ids": ["acme"]}}
    else:
        scope = {"auth": SimpleNamespace(extras={"tenant_ids": ["acme"]})}
    assert await _resolve(scope) == TenantContextPayload("acme")


async def test_tenant_multiple_memberships_need_selection() -> None:
    assert await _resolve({"user": {"tenant_ids": ["acme", "globex"]}}) is None


@pytest.mark.parametrize("selected", ["acme", "evil"])
@pytest.mark.parametrize("selector", ["path", "session", "header", "guard", "wrapped_guard"])
async def test_tenant_selectors_require_verified_membership(selected: str, selector: str) -> None:
    scope: dict[str, Any] = {"user": {"tenant_id": "acme"}}
    if selector == "path":
        scope["path_params"] = {"tenant_id": selected}
    elif selector == "session":
        scope["session"] = {"tenant_id": selected}
    elif selector == "header":
        scope["headers"] = [(b"x-tenant-id", selected.encode())]
    else:
        tenant_guard = SimpleNamespace(tenant_parameter="org_id")
        composite = SimpleNamespace(children=[SimpleNamespace(role="reader"), tenant_guard])

        def wrapped_guard() -> None:
            pass

        setattr(wrapped_guard, "children", composite.children)
        route_guard = SimpleNamespace(func=wrapped_guard) if selector == "wrapped_guard" else composite
        scope["route_handler"] = SimpleNamespace(opt={}, resolve_guards=lambda: [route_guard])
        scope["path_params"] = {"org_id": selected}
    result = await _resolve(scope, header="x-tenant-id" if selector == "header" else None)
    assert result == (TenantContextPayload("acme") if selected == "acme" else None)


async def test_tenant_session_selector_precedes_header() -> None:
    result = await _resolve(
        {
            "user": {"tenant_ids": ["acme", "globex"]},
            "session": {"tenant_id": "globex"},
            "headers": [(b"x-tenant-id", b"acme")],
        },
        header="x-tenant-id",
    )
    assert result == TenantContextPayload("globex")


async def test_tenant_header_disabled_and_variables_preserved() -> None:
    result = await _resolve({
        "user": {"tenant_id": "acme", "tenant_variables": {"region": "eu"}},
        "headers": [(b"x-tenant-id", b"evil")],
    })
    assert result == TenantContextPayload("acme", variables={"region": "eu"})


async def test_tenant_snapshot_variables_and_membership_union() -> None:
    result = await _resolve({
        "user": {"tenant_ids": ["globex"]},
        "auth": SimpleNamespace(
            authorization=SimpleNamespace(tenant_ids={"acme"}, attributes={"tenant_variables": {"region": "eu"}})
        ),
        "path_params": {"tenant_id": "acme"},
    })
    assert result == TenantContextPayload("acme", variables={"region": "eu"})


@pytest.mark.parametrize("scope_type", ["http", "websocket"])
@pytest.mark.parametrize("failure", ["unauthenticated", "unauthorized"])
async def test_tenant_guard_rejects_unverified_selection(scope_type: str, failure: str) -> None:
    scope: dict[str, Any] = {"type": scope_type}
    if failure == "unauthorized":
        scope.update(user={"tenant_ids": ["acme"]}, path_params={"org_id": "evil"})
    guard = require_tenant(path_parameter="org_id")
    exception_type = (
        WebSocketException
        if scope_type == "websocket"
        else (NotAuthorizedException if failure == "unauthenticated" else PermissionDeniedException)
    )
    with pytest.raises(exception_type) as raised:
        await _invoke_guard(guard, scope)
    if isinstance(raised.value, WebSocketException):
        assert raised.value.code == (4001 if failure == "unauthenticated" else 4003)
    else:
        assert raised.value.status_code == (401 if failure == "unauthenticated" else 403)


async def test_tenant_guard_authorizes_configured_membership_and_binds_receipt() -> None:
    scope: dict[str, Any] = {
        "type": "http",
        "user": {"org_ids": ["acme", "globex"], "variables": {"region": "eu"}},
        "headers": [(b"x-org-id", b"globex")],
    }
    guard = require_tenant(header="x-org-id", memberships_attr="org_ids", variables_attr="variables")
    await _invoke_guard(guard, scope)
    assert await _resolve(scope) == TenantContextPayload("globex", variables={"region": "eu"})


@pytest.mark.parametrize("trusted_tenant", ["acme", None])
def test_tenant_middleware_native_litestar_registration(trusted_tenant: str | None) -> None:
    @get("/")
    async def handler() -> dict[str, str | None]:
        return {"tenant": TenantContext.get_tenant_id()}

    app = Litestar(
        [handler],
        openapi_config=None,
        middleware=[
            DefineMiddleware(
                cast("Callable[..., ASGIApp]", SQLSpecTenantMiddleware), extractor=lambda scope: trusted_tenant
            )
        ],
    )
    with TestClient(app) as client:
        assert client.get("/", headers={"x-tenant-id": "evil"}).json() == {"tenant": trusted_tenant}


def test_sqlspec_plugin_direct_configs_get_config_and_immediate_app_state() -> None:
    auth_cfg = AiosqliteConfig(
        bind_key="auth",
        connection_config={"database": ":memory:"},
        extension_config={
            "litestar": {"session_key": "auth_session", "connection_key": "auth_conn", "pool_key": "auth_pool"}
        },
    )
    tenant_cfg = AsyncpgConfig(
        bind_key="tenant",
        connection_config={"dsn": "postgresql://localhost/tenant"},
        driver_features={"tenant_strategy": True},
        extension_config={"litestar": {"tenant_header": "x-org-id", "tenant_path_parameter": "org_id"}},
    )

    single = SQLSpecPlugin(auth_cfg)
    assert isinstance(single.sqlspec, SQLSpec)
    assert single.get_config() is auth_cfg
    assert single.get_config(AiosqliteConfig) is auth_cfg
    assert single.get_config(auth_cfg) is auth_cfg
    assert single.get_config("auth") is auth_cfg

    app = Litestar([], openapi_config=None, plugins=[single])
    assert app.state.sqlspec is single
    assert single.get_config("auth_session") is auth_cfg

    multi = SQLSpecPlugin([auth_cfg, tenant_cfg])
    assert multi.get_config(AiosqliteConfig) is auth_cfg
    assert multi.get_config(AsyncpgConfig) is tenant_cfg
    assert multi.get_config("tenant") is tenant_cfg
    assert multi.resolve_tenant_settings() == TenantResolutionSettings(path_parameter="org_id", header="x-org-id")
    with pytest.raises(KeyError, match="Multiple database configurations"):
        multi.get_config()

    empty = SQLSpecPlugin(SQLSpec())
    with pytest.raises(KeyError, match="No database configurations"):
        empty.get_config()


async def test_require_tenant_inherits_litestar_config_supports_overrides_and_bypass() -> None:
    auth_cfg = AiosqliteConfig(
        bind_key="auth",
        connection_config={"database": ":memory:"},
        extension_config={
            "litestar": {"session_key": "auth_session", "connection_key": "auth_conn", "pool_key": "auth_pool"}
        },
    )
    tenant_cfg = AsyncpgConfig(
        bind_key="primary_tenant",
        connection_config={"dsn": "postgresql://localhost/t1"},
        driver_features={"tenant_strategy": True},
        extension_config={
            "litestar": {
                "tenant_path_parameter": "org_id",
                "tenant_header": "x-org-id",
                "tenant_session_key": "active_org",
                "tenant_user_attr": "default_org",
                "tenant_memberships_attr": "org_ids",
                "tenant_variables_attr": "org_vars",
                "tenant_jwt_claim": "org_claim",
            }
        },
    )
    plugin = SQLSpecPlugin([auth_cfg, tenant_cfg])
    app = Litestar([], openapi_config=None, plugins=[plugin])

    path_scope: dict[str, Any] = {
        "type": "http",
        "user": {"org_ids": ("acme", "globex"), "org_vars": {"region": "us"}},
        "path_params": {"org_id": "globex"},
    }
    await _invoke_guard(require_tenant(), path_scope, app=app)
    assert await _resolve(path_scope) == TenantContextPayload("globex", variables={"region": "us"})

    claim_scope: dict[str, Any] = {"type": "http", "auth": SimpleNamespace(extras={"org_claim": "acme"})}
    await _invoke_guard(require_tenant(), claim_scope, app=app)
    assert await _resolve(claim_scope) == TenantContextPayload("acme")

    override_scope: dict[str, Any] = {
        "type": "http",
        "user": {"org_ids": ("acme", "globex")},
        "headers": [(b"x-custom-org", b"acme")],
    }
    await _invoke_guard(require_tenant(header="x-custom-org"), override_scope, app=app)
    assert await _resolve(override_scope) == TenantContextPayload("acme")

    bypass_scope: dict[str, Any] = {"type": "http"}
    await _invoke_guard(require_tenant(), bypass_scope, app=app, opt={"tenant_bypass": True})
    assert await _resolve(bypass_scope) == TenantContextPayload.bypass()


async def test_require_tenant_multi_tenant_config_disambiguation() -> None:
    first = AsyncpgConfig(
        bind_key="db_one",
        connection_config={"dsn": "postgresql://localhost/one"},
        driver_features={"tenant_strategy": True},
        extension_config={
            "litestar": {"session_key": "s1", "connection_key": "c1", "pool_key": "p1", "tenant_header": "x-one"}
        },
    )
    second = AsyncpgConfig(
        bind_key="db_two",
        connection_config={"dsn": "postgresql://localhost/two"},
        driver_features={"tenant_strategy": True},
        extension_config={
            "litestar": {"session_key": "s2", "connection_key": "c2", "pool_key": "p2", "tenant_header": "x-two"}
        },
    )
    app = Litestar([], openapi_config=None, plugins=[SQLSpecPlugin([first, second])])
    scope: dict[str, Any] = {
        "type": "http",
        "user": {"tenant_ids": ("acme", "globex")},
        "headers": [(b"x-two", b"globex")],
    }
    with pytest.raises(ImproperConfigurationError, match="config_key"):
        await _invoke_guard(require_tenant(), scope, app=app)

    await _invoke_guard(require_tenant(config_key="db_two"), scope, app=app)
    resolved_two = resolve_litestar_tenant(scope, TenantResolutionSettings(), receipt_keys=("db_two",))
    assert (await resolved_two if isawaitable(resolved_two) else resolved_two) == TenantContextPayload("globex")
    assert resolve_litestar_tenant(scope, TenantResolutionSettings(), receipt_keys=("db_one",)) is None

    with pytest.raises(KeyError):
        await _invoke_guard(
            require_tenant(config_key="missing"), {"type": "http", "user": {"tenant_id": "acme"}}, app=app
        )


@pytest.mark.parametrize(
    ("scope", "expected"),
    [
        ({}, False),
        ({"user": Empty, "auth": Empty}, False),
        ({"user": None, "auth": None}, False),
        ({"user": SimpleNamespace(is_authenticated=False, user=None)}, False),
        (
            {
                "auth": SimpleNamespace(
                    evidence=(),
                    session=SimpleNamespace(is_available=False),
                    authorization=SimpleNamespace(
                        roles=frozenset(),
                        permissions=frozenset(),
                        scopes=frozenset(),
                        capabilities=frozenset(),
                        resources=frozenset(),
                        tenant_ids=frozenset(),
                        tenant_roles={"stale": frozenset()},
                        attributes={},
                    ),
                )
            },
            False,
        ),
        ({"user": SimpleNamespace(is_authenticated=True, user=None)}, True),
        (
            {
                "auth": SimpleNamespace(
                    evidence=(object(),),
                    session=SimpleNamespace(is_available=False),
                    authorization=SimpleNamespace(
                        roles=frozenset(), tenant_ids=frozenset(), tenant_roles={}, attributes={}
                    ),
                )
            },
            True,
        ),
        (
            {
                "auth": SimpleNamespace(
                    evidence=(),
                    session=SimpleNamespace(is_available=False),
                    authorization=SimpleNamespace(tenant_roles={"acme": frozenset({"reader"})}),
                )
            },
            True,
        ),
    ],
)
def test_is_scope_authenticated_handles_litestar_and_security_shapes(scope: dict[str, Any], expected: bool) -> None:
    assert is_scope_authenticated(scope) is expected


async def test_litestar_security_snapshot_restrictions_sessions_claims_and_predicates() -> None:
    empty_roles_scope: dict[str, Any] = {
        "user": SimpleNamespace(is_authenticated=True, user=SimpleNamespace(tenant_id="revoked")),
        "auth": SimpleNamespace(
            evidence=(object(),),
            session=SimpleNamespace(is_available=False),
            authorization=SimpleNamespace(
                tenant_ids=frozenset({"acme"}), tenant_roles={"revoked": frozenset(), "globex": frozenset({"editor"})}
            ),
        ),
    }
    assert await _resolve(empty_roles_scope) is None

    clamped_single_scope: dict[str, Any] = {
        "user": SimpleNamespace(is_authenticated=True, user=SimpleNamespace(tenant_id="acme")),
        "auth": SimpleNamespace(
            evidence=(object(),),
            session=SimpleNamespace(is_available=False),
            authorization=SimpleNamespace(tenant_ids=frozenset({"acme", "globex"})),
            restrictions=(
                SimpleNamespace(tenant_ids=frozenset({"globex", "initech"})),
                SimpleNamespace(tenant_ids=frozenset({"globex"})),
            ),
        ),
    }
    assert await _resolve(clamped_single_scope) == TenantContextPayload("globex")

    clamped_denied_path = {**clamped_single_scope, "path_params": {"tenant_id": "acme"}}
    assert await _resolve(clamped_denied_path) is None

    clamped_empty_scope: dict[str, Any] = {
        "user": SimpleNamespace(is_authenticated=True, user=SimpleNamespace(tenant_id="acme")),
        "auth": SimpleNamespace(
            evidence=(object(),),
            session=SimpleNamespace(is_available=False),
            authorization=SimpleNamespace(tenant_ids=frozenset({"acme"})),
            restrictions=(SimpleNamespace(tenant_ids=frozenset()),),
        ),
    }
    assert await _resolve(clamped_empty_scope) is None

    session_data = {"tenant_id": "globex"}
    available_handle = SimpleNamespace(is_available=True, get=lambda key, default=None: session_data.get(key, default))
    unavailable_handle = SimpleNamespace(
        is_available=False, get=lambda _key, _default=None: pytest.fail("unavailable session accessed")
    )
    handle_scope: dict[str, Any] = {
        "user": SimpleNamespace(is_authenticated=True, user=SimpleNamespace(tenant_ids=("acme", "globex"))),
        "session": unavailable_handle,
        "auth": SimpleNamespace(
            evidence=(object(),),
            session=available_handle,
            authorization=SimpleNamespace(tenant_ids=frozenset({"acme", "globex"})),
        ),
    }
    assert await _resolve(handle_scope) == TenantContextPayload("globex")

    claims_scope: dict[str, Any] = {
        "user": SimpleNamespace(
            is_authenticated=True,
            user=None,
            claims=SimpleNamespace(raw={"org": "acme", "tenant_variables": {"shard": "1"}}),
            extras={"tenant_ids": ("acme", "globex")},
        )
    }
    assert await _resolve(claims_scope, jwt_claim="org") == TenantContextPayload("acme", variables={"shard": "1"})

    nested_guard = SimpleNamespace(
        predicates=(
            SimpleNamespace(role="editor"),
            SimpleNamespace(predicate=SimpleNamespace(tenant_parameter="workspace_id")),
        )
    )
    predicate_scope: dict[str, Any] = {
        "user": SimpleNamespace(is_authenticated=True, user=None),
        "auth": SimpleNamespace(
            evidence=(object(),),
            session=unavailable_handle,
            authorization=SimpleNamespace(tenant_roles={"globex": frozenset({"editor"})}),
        ),
        "route_handler": SimpleNamespace(opt={}, resolve_guards=lambda: (nested_guard,)),
        "path_params": {"workspace_id": "globex"},
    }
    assert await _resolve(predicate_scope) == TenantContextPayload("globex")


def test_litestar_unguarded_routes_controller_bypass_and_websockets_translate_tenant_errors() -> None:
    seen_tenants: list[tuple[str | None, bool]] = []

    def last_seen() -> tuple[str | None, bool]:
        return seen_tenants[-1]

    class _TenantSqliteConfig(SqliteConfig):
        @contextmanager
        def provide_connection(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
            payload = TenantContext.get()
            if payload is None:
                raise TenantContextError("Tenant context required")
            seen_tenants.append((TenantContext.get_tenant_id(), payload.is_bypass))
            saved = self.driver_features.pop("tenant_strategy", None)
            try:
                conn = self.create_connection()
            finally:
                if saved is not None:
                    self.driver_features["tenant_strategy"] = saved  # type: ignore[typeddict-unknown-key]
            try:
                yield conn
            finally:
                conn.close()

    config = _TenantSqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"tenant_path_parameter": "org_id", "tenant_header": "x-org-id"}},
    )
    object.__setattr__(config, "driver_features", {**config.driver_features, "tenant_strategy": object()})

    class Auth(ASGIMiddleware):
        scopes = (ScopeType.HTTP, ScopeType.WEBSOCKET)

        async def handle(self, scope: Scope, receive: Receive, send: Send, next_app: ASGIApp) -> None:
            connection: ASGIConnection[Any, Any, Any, Any] = ASGIConnection(scope)
            user_header = connection.headers.get("x-user")
            if not user_header:
                scope["user"] = None
                scope["auth"] = None
            elif user_header == "multi":
                scope["user"] = {"tenant_ids": ("acme", "globex")}
                scope["auth"] = {"authenticated": True}
            else:
                scope["user"] = {"tenant_id": user_header}
                scope["auth"] = {"authenticated": True}
            await next_app(scope, receive, send)

    class OrgController(Controller):
        path = "/orgs"
        guards = [require_tenant()]

        @get("/health", opt={"tenant_bypass": True})
        async def health(self, db_session: NamedDependency[Any]) -> dict[str, int]:
            return {"ok": int(db_session.select_value("SELECT 1"))}

        @get("/{org_id:str}/items")
        async def by_path(self, org_id: FromPath[str], db_session: NamedDependency[Any]) -> dict[str, Any]:
            return {"org": org_id, "value": int(db_session.select_value("SELECT 1"))}

    @get("/unguarded")
    async def unguarded(db_session: NamedDependency[Any]) -> dict[str, int]:
        return {"ok": int(db_session.select_value("SELECT 1"))}

    @websocket("/ws")
    async def ws_route(socket: WebSocket[Any, Any, Any], db_session: NamedDependency[Any]) -> None:
        await socket.accept()
        await socket.send_json({"ok": int(db_session.select_value("SELECT 1"))})
        await socket.close()

    plugin = SQLSpecPlugin(config)
    app = Litestar([OrgController, unguarded, ws_route], openapi_config=None, plugins=[plugin], middleware=[Auth()])

    with TestClient(app=app, raise_server_exceptions=False) as client:
        assert client.get("/orgs/health").json() == {"ok": 1}
        assert last_seen() == (None, True)

        assert client.get("/unguarded").status_code == 401
        assert client.get("/unguarded", headers={"x-user": "multi"}).status_code == 403
        assert client.get("/unguarded", headers={"x-user": "multi", "x-org-id": "evil"}).status_code == 403
        ok_header = client.get("/unguarded", headers={"x-user": "multi", "x-org-id": "globex"})
        assert ok_header.status_code == 200
        assert last_seen() == ("globex", False)

        ok_path = client.get("/orgs/acme/items", headers={"x-user": "multi"})
        assert ok_path.status_code == 200
        assert ok_path.json() == {"org": "acme", "value": 1}
        assert last_seen() == ("acme", False)
        assert client.get("/orgs/evil/items", headers={"x-user": "multi"}).status_code == 403

        with pytest.raises((WebSocketDisconnect, ExceptionGroup)) as ws_unauth, client.websocket_connect("/ws"):
            pass
        unauth_exc = ws_unauth.value.exceptions[0] if isinstance(ws_unauth.value, ExceptionGroup) else ws_unauth.value
        assert isinstance(unauth_exc, WebSocketDisconnect)
        assert unauth_exc.code == 4001

        with (
            pytest.raises((WebSocketDisconnect, ExceptionGroup)) as ws_forbidden,
            client.websocket_connect("/ws", headers={"x-user": "multi", "x-org-id": "evil"}),
        ):
            pass
        forbidden_exc = (
            ws_forbidden.value.exceptions[0] if isinstance(ws_forbidden.value, ExceptionGroup) else ws_forbidden.value
        )
        assert isinstance(forbidden_exc, WebSocketDisconnect)
        assert forbidden_exc.code == 4003

        with client.websocket_connect("/ws", headers={"x-user": "acme"}) as ws:
            assert ws.receive_json() == {"ok": 1}
        assert last_seen() == ("acme", False)

        for scope, error in (
            ({"type": "http"}, NotAuthorizedException),
            ({"type": "http", "user": {"tenant_ids": ("acme", "globex")}}, PermissionDeniedException),
        ):

            async def provide(request_scope: Any = scope) -> Any:
                return plugin.provide_db_session_sync("db_connection", app.state, request_scope)

            with pytest.raises(error):
                asyncio.run(within_tenant_request(plugin._tenant_targets(), scope, provide))


async def test_provide_request_session_async_translates_missing_tenant() -> None:
    @asynccontextmanager
    async def never_called(_pool: Any) -> AsyncGenerator[Any, None]:
        pytest.fail("provide_connection should not run without an authorized tenant")
        yield None

    cfg = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/db"}, driver_features={"tenant_strategy": True}
    )
    object.__setattr__(cfg, "provide_connection", never_called)
    plugin = SQLSpecPlugin(cfg)
    app = Litestar([], openapi_config=None, plugins=[plugin])
    app.state.db_pool = object()

    async def provide(scope: Any) -> Any:
        return await within_tenant_request(
            plugin._tenant_targets(), scope, lambda: plugin.provide_db_session_async("db_connection", app.state, scope)
        )

    with pytest.raises(NotAuthorizedException):
        await provide({"type": "http"})
    with pytest.raises(PermissionDeniedException):
        await provide({"type": "http", "user": {"tenant_ids": ("acme", "globex")}})
    with pytest.raises(WebSocketException) as ws_err:
        await provide({"type": "websocket"})
    assert ws_err.value.code == 4001


def test_set_connection_tenant_key_scopes_receipts_to_one_configuration() -> None:
    from tests.unit.extensions._tenant_configs import AsyncRecordingStrategy, TenantAiosqliteConfig

    strategies = {name: AsyncRecordingStrategy() for name in ("alpha", "beta")}
    configs = {
        name: TenantAiosqliteConfig(
            connection_config={"database": ":memory:"},
            driver_features={"tenant_strategy": strategy},
            extension_config={
                "litestar": {"session_key": f"{name}_db", "connection_key": f"{name}_conn", "pool_key": f"{name}_pool"}
            },
        )
        for name, strategy in strategies.items()
    }

    async def open_both() -> None:
        for config in configs.values():
            async with config.provide_session() as session:
                await session.select_value("SELECT 1")

    @get("/keyed")
    async def keyed(request: Request[Any, Any, Any]) -> dict[str, bool]:
        set_request_tenant(request, "shared")
        set_request_tenant(request, "alpha-tenant", key="alpha_db")
        await open_both()
        return {"ok": True}

    @get("/shared")
    async def shared(request: Request[Any, Any, Any]) -> dict[str, bool]:
        set_request_tenant(request, "shared")
        await open_both()
        return {"ok": True}

    app = Litestar([keyed, shared], openapi_config=None, plugins=[SQLSpecPlugin(list(configs.values()))])
    with TestClient(app=app) as client:
        assert client.get("/keyed").status_code == 200
        assert client.get("/shared").status_code == 200
    assert strategies["alpha"].checkouts == ["alpha-tenant", "shared"]
    assert strategies["beta"].checkouts == ["shared", "shared"]


def test_route_tenant_plan_is_computed_once_per_handler() -> None:
    from sqlspec.extensions.litestar._tenant_resolution import route_tenant_plan
    from sqlspec.utils.tenant import tenant_bypass

    calls: list[int] = []

    def guard(connection: Any, handler: Any) -> None:
        return None

    guard.tenant_parameter = "org_id"  # type: ignore[attr-defined]

    @get("/orgs/{org_id:str}", guards=[guard])
    async def guarded() -> None:
        return None

    @get("/public", opt={"tenant_bypass": True})
    async def public_opt() -> None:
        return None

    @get("/health")
    @tenant_bypass
    async def public_marker() -> None:
        return None

    original = type(guarded).resolve_guards

    def counted(self: Any) -> Any:
        calls.append(1)
        return original(self)

    class _SlottedHandler:
        __slots__ = ("fn", "guards", "opt")

        def __init__(self) -> None:
            self.fn = lambda: None
            self.guards = (guard,)
            self.opt: dict[str, Any] = {}

        def resolve_guards(self) -> tuple[Any, ...]:
            return self.guards

    plan = route_tenant_plan(guarded)
    assert plan.guard_parameters == ("org_id",)
    assert not plan.bypass
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(type(guarded), "resolve_guards", counted)
        assert route_tenant_plan(guarded) is plan
    assert calls == []
    slotted = _SlottedHandler()
    slotted_plan = route_tenant_plan(slotted)
    assert slotted_plan.guard_parameters == ("org_id",)
    assert route_tenant_plan(slotted) is slotted_plan
    assert route_tenant_plan(public_opt).bypass
    assert route_tenant_plan(public_marker).bypass
    assert not route_tenant_plan(None).bypass


def test_tenant_resolution_example_enforces_auth_and_membership(monkeypatch: pytest.MonkeyPatch) -> None:
    """The tenant_resolution docs example authenticates via ASGIMiddleware and enforces tenant membership."""
    module_name = "sqlspec_test_tenant_resolution_example"
    example_path = (
        Path(__file__).resolve().parents[4] / "docs" / "examples" / "extensions" / "litestar" / "tenant_resolution.py"
    )
    spec = importlib.util.spec_from_file_location(module_name, example_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module_name, module)
    spec.loader.exec_module(module)

    with TestClient(app=module.app, raise_server_exceptions=False) as client:
        assert client.get("/orgs/health").json() == {"status": "ok"}
        assert client.get("/orgs/acme/status").status_code == 401
        assert client.get("/orgs/acme/status", headers={"x-user": "alice"}).json() == {"org": "acme"}
        assert client.get("/orgs/globex/status", headers={"x-user": "bob"}).json() == {"org": "globex"}
        assert client.get("/orgs/evil/status", headers={"x-user": "alice"}).status_code == 403


async def test_require_tenant_stacked_selector_overrides_evaluate_independently() -> None:
    """Stacked require_tenant guards re-evaluate inner selector overrides instead of reusing outer guard receipts."""
    outer = require_tenant(header="x-org-id")
    inner = require_tenant(path_parameter="org_id")
    allowed_scope: dict[str, Any] = {
        "type": "http",
        "user": {"tenant_ids": ("acme", "globex")},
        "headers": [(b"x-org-id", b"acme")],
        "path_params": {"org_id": "globex"},
    }
    await _invoke_guard(outer, allowed_scope)
    await _invoke_guard(inner, allowed_scope)
    assert await _resolve(allowed_scope) == TenantContextPayload("globex")

    denied_scope: dict[str, Any] = {
        "type": "http",
        "user": {"tenant_ids": ("acme", "globex")},
        "headers": [(b"x-org-id", b"acme")],
        "path_params": {"org_id": "evil"},
    }
    await _invoke_guard(outer, denied_scope)
    with pytest.raises(PermissionDeniedException):
        await _invoke_guard(inner, denied_scope)


async def test_require_tenant_initializes_frozenset_and_pool_key_writes_visible_receipt() -> None:
    """First require_tenant call initializes a frozenset and pool_key writes a session-key receipt."""
    from sqlspec.extensions.litestar._utils import get_sqlspec_scope_state
    from sqlspec.extensions.litestar.tenant import (
        _GUARD_RECEIPT_KEYS_SCOPE_KEY,
        resolve_route_tenant,
        tenant_receipt_key,
    )
    from tests.unit.extensions._tenant_configs import AsyncRecordingStrategy, TenantAiosqliteConfig

    config = TenantAiosqliteConfig(
        connection_config={"database": ":memory:"},
        driver_features={"tenant_strategy": AsyncRecordingStrategy()},
        extension_config={
            "litestar": {"session_key": "alpha_db", "connection_key": "alpha_conn", "pool_key": "alpha_pool"}
        },
    )
    plugin = SQLSpecPlugin(config)
    app = Litestar([], openapi_config=None, plugins=[plugin])
    cfg_state = plugin._dependency_state("alpha_pool")
    assert cfg_state is not None
    guard = require_tenant(config_key="alpha_pool")
    scope: dict[str, Any] = {
        "type": "http",
        "app": app,
        "user": {"tenant_ids": ("acme",)},
        "headers": [],
        "path_params": {},
    }

    await _invoke_guard(guard, scope)

    guard_keys = get_sqlspec_scope_state(cast("Scope", scope), _GUARD_RECEIPT_KEYS_SCOPE_KEY)
    assert isinstance(guard_keys, frozenset)
    assert guard_keys == frozenset({tenant_receipt_key("alpha_db")})
    assert tenant_receipt_key("alpha_db") in cfg_state.tenant_receipt_keys
    assert tenant_receipt_key("alpha_pool") not in cfg_state.tenant_receipt_keys
    resolved = resolve_route_tenant(scope, cfg_state.tenant_settings, cfg_state.tenant_receipt_keys)
    assert resolved == TenantContextPayload("acme")


async def test_require_tenant_prefers_mounted_litestar_app_over_outer_scope_app() -> None:
    """Mounted ASGI scopes resolve SQLSpec plugin config from scope['litestar_app'] before scope['app']."""
    config = TenantAiosqliteConfig(
        connection_config={"database": ":memory:"},
        driver_features={"tenant_strategy": AsyncRecordingStrategy()},
        extension_config={
            "litestar": {"session_key": "mounted_db", "connection_key": "mounted_conn", "pool_key": "mounted_pool"}
        },
    )
    plugin = SQLSpecPlugin(config)
    mounted_app = Litestar([], openapi_config=None, plugins=[plugin])
    outer_app = Litestar([], openapi_config=None)
    guard = require_tenant(config_key="mounted_pool")
    scope: dict[str, Any] = {
        "type": "http",
        "app": outer_app,
        "litestar_app": mounted_app,
        "user": {"tenant_ids": ("acme",)},
        "headers": [],
        "path_params": {},
    }

    await _invoke_guard(guard, scope, app=outer_app)

    cfg_state = plugin._dependency_state("mounted_pool")
    assert cfg_state is not None
    assert resolve_route_tenant(
        scope, cfg_state.tenant_settings, cfg_state.tenant_receipt_keys
    ) == TenantContextPayload("acme")


def test_tenant_request_middleware_isolates_route_plan_cache_per_instance() -> None:
    """Each SQLSpecTenantRequestMiddleware owns an isolated route-plan cache even for slotted handlers."""

    class _SlottedHandler:
        __slots__ = ("opt",)

        def __init__(self, *, bypass: bool) -> None:
            self.opt = {"tenant_bypass": bypass}

    clear_route_tenant_plans()
    config_a = AiosqliteConfig(connection_config={"database": ":memory:"})
    config_b = AiosqliteConfig(connection_config={"database": ":memory:"})
    mw_a = SQLSpecTenantRequestMiddleware(
        targets=(_TenantResolutionTarget(config=config_a, settings=TenantResolutionSettings(), receipt_state_keys=()),)
    )
    mw_b = SQLSpecTenantRequestMiddleware(
        targets=(_TenantResolutionTarget(config=config_b, settings=TenantResolutionSettings(), receipt_state_keys=()),)
    )

    slotted_handler = _SlottedHandler(bypass=True)
    scope = cast("Scope", {"type": "http", "route_handler": slotted_handler})
    resolved = mw_a._resolve(scope, config_a)
    assert resolved == TenantContextPayload.bypass()
    assert id(slotted_handler) in mw_a._plan_cache._fallback
    assert id(slotted_handler) not in mw_b._plan_cache._fallback
    assert id(slotted_handler) not in _DEFAULT_ROUTE_PLAN_CACHE._fallback
