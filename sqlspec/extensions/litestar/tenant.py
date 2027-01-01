"""Resolve tenants from verified Litestar authentication and scope receipts."""

import inspect
from collections.abc import Mapping, MutableMapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final, NoReturn, cast
from uuid import UUID

from litestar.exceptions import NotAuthorizedException, PermissionDeniedException, WebSocketException

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar._tenant_resolution import (
    RouteTenantPlanCache,
    TenantResolutionSettings,
    is_scope_authenticated,
    resolve_tenant_from_auth,
    route_tenant_plan,
)
from sqlspec.extensions.litestar._utils import get_sqlspec_scope_state, set_sqlspec_scope_state
from sqlspec.utils.tenant._context import TenantContextPayload, coerce_tenant_payload

if TYPE_CHECKING:
    from collections.abc import Awaitable, Generator

    from litestar.connection import ASGIConnection
    from litestar.handlers import BaseRouteHandler
    from litestar.types import Guard, Scope

__all__ = (
    "TenantResolutionSettings",
    "is_scope_authenticated",
    "raise_missing_tenant_http_exception",
    "require_tenant",
    "resolve_litestar_tenant",
    "resolve_route_tenant",
    "set_request_tenant",
    "tenant_receipt_key",
)


class _UnsetType:
    """Sentinel type for omitted optional ``require_tenant`` keyword arguments."""

    __slots__ = ()


_GUARD_RECEIPT_KEYS_SCOPE_KEY: Final = "_sqlspec_guard_tenant_keys"
_TENANT_SCOPE_KEY: Final = "_sqlspec_tenant_context"
_UNSET: Final[_UnsetType] = _UnsetType()


def tenant_receipt_key(key: str | None) -> str:
    """Return the scope state key holding a tenant receipt for ``key``, or the shared receipt."""
    return _TENANT_SCOPE_KEY if key is None else f"{_TENANT_SCOPE_KEY}_{key}"


def set_request_tenant(
    connection_or_scope: Any,
    tenant_id: str | UUID | TenantContextPayload,
    *,
    variables: Mapping[str, str] | None = None,
    key: str | None = None,
) -> TenantContextPayload:
    """Store a tenant receipt after trusted application code authorizes access.

    Args:
        connection_or_scope: A Litestar connection or its raw ASGI scope.
        tenant_id: The authorized tenant identity or an existing payload.
        variables: Extra session variables merged with an existing payload.
        key: Session key, connection key, or bind key of one database configuration; None stores
            a receipt shared by every configuration without a keyed receipt.

    Returns:
        The immutable payload stored on the connection scope.
    """
    scope = connection_or_scope if isinstance(connection_or_scope, MutableMapping) else connection_or_scope.scope
    payload = tenant_id if isinstance(tenant_id, TenantContextPayload) else TenantContextPayload(tenant_id)
    if variables is not None:
        payload = TenantContextPayload(
            payload.tenant_id, variables={**payload.variables, **variables}, is_bypass=payload.is_bypass
        )
    set_sqlspec_scope_state(cast("Scope", scope), tenant_receipt_key(key), payload)
    return payload


def resolve_litestar_tenant(
    scope: MutableMapping[str, Any], settings: TenantResolutionSettings, *, receipt_keys: Sequence[str] = ()
) -> "Awaitable[TenantContextPayload | None] | TenantContextPayload | None":
    """Resolve an authorized tenant without changing the ambient context.

    Route bypass and explicit trusted receipts precede an application extractor.
    Automatic selection checks path, session and optional header values against
    authenticated memberships; route guard declarations only name selectors.

    Args:
        scope: The ASGI connection scope.
        settings: Tenant resolution settings for the database configuration.
        receipt_keys: Configuration keys whose keyed receipts precede the shared receipt.

    Returns:
        The resolved payload, None, or an awaitable resolving to either.
    """
    return resolve_route_tenant(scope, settings, tuple(tenant_receipt_key(key) for key in receipt_keys))


def resolve_route_tenant(
    scope: MutableMapping[str, Any],
    settings: TenantResolutionSettings,
    receipt_state_keys: Sequence[str],
    *,
    plan_cache: RouteTenantPlanCache | None = None,
) -> "Awaitable[TenantContextPayload | None] | TenantContextPayload | None":
    """Resolve the route tenant using precomputed receipt scope keys and the cached route plan.

    Args:
        scope: The ASGI connection scope.
        settings: Tenant resolution settings for the database configuration.
        receipt_state_keys: Scope state keys of keyed receipts, checked before the shared receipt.
        plan_cache: Optional instance-scoped ``RouteTenantPlanCache`` owned by middleware.

    Returns:
        The resolved payload, None, or an awaitable resolving to either.
    """
    plan = route_tenant_plan(scope.get("route_handler"), cache=plan_cache)
    if plan.bypass:
        return TenantContextPayload.bypass()
    state = cast("Scope", scope)
    receipt = None
    for key in receipt_state_keys:
        receipt = get_sqlspec_scope_state(state, key)
        if receipt is not None:
            break
    if receipt is None:
        receipt = get_sqlspec_scope_state(state, _TENANT_SCOPE_KEY)
    if receipt is not None:
        return coerce_tenant_payload(receipt)
    if settings.tenant_extractor is not None:
        result = settings.tenant_extractor(scope)
        if inspect.isawaitable(result):
            return _TenantPayloadAwaitable(result)
        return coerce_tenant_payload(result)
    return resolve_tenant_from_auth(scope, settings, guard_parameters=plan.guard_parameters)


def raise_missing_tenant_http_exception(scope: Mapping[str, Any]) -> NoReturn:
    """Raise a 401/4001 or 403/4003 Litestar exception when tenant resolution yields None."""
    is_websocket = str(scope.get("type")) == "websocket"
    if not is_scope_authenticated(scope):
        if is_websocket:
            raise WebSocketException(code=4001, detail="Authentication required")
        raise NotAuthorizedException(detail="Authentication required")
    if is_websocket:
        raise WebSocketException(code=4003, detail="An authorized tenant is required")
    raise PermissionDeniedException(detail="An authorized tenant is required")


def require_tenant(
    *,
    path_parameter: str | _UnsetType | None = _UNSET,
    header: str | _UnsetType | None = _UNSET,
    session_key: str | _UnsetType | None = _UNSET,
    user_attr: str | _UnsetType = _UNSET,
    memberships_attr: str | _UnsetType = _UNSET,
    variables_attr: str | _UnsetType | None = _UNSET,
    jwt_claim: str | _UnsetType = _UNSET,
    config_key: Any = None,
) -> "Guard":
    """Require authentication and an authorized tenant before route execution.

    Defaults inherit from the active ``SQLSpecPlugin`` configuration on
    ``app.state.sqlspec``, falling back to ``TenantResolutionSettings()`` when
    no plugin is registered. Explicit keyword arguments override inherited fields.

    Args:
        path_parameter: Optional route parameter containing a tenant selector.
        header: Optional request header containing a tenant selector.
        session_key: Session key containing a tenant selector.
        user_attr: Verified direct tenant attribute or mapping key.
        memberships_attr: Verified membership attribute or mapping key.
        variables_attr: Extra tenant session variables attribute or mapping key.
        jwt_claim: Verified token claim containing a direct tenant identity.
        config_key: Optional database config key, type, or instance used to
            select base settings when multiple tenant databases are registered.

    Returns:
        An asynchronous Litestar authorization guard.
    """
    overrides: dict[str, Any] = {}
    if path_parameter is not _UNSET:
        overrides["path_parameter"] = path_parameter
    if header is not _UNSET:
        overrides["header"] = header
    if session_key is not _UNSET:
        overrides["session_key"] = session_key
    if user_attr is not _UNSET:
        overrides["user_attr"] = user_attr
    if memberships_attr is not _UNSET:
        overrides["memberships_attr"] = memberships_attr
    if variables_attr is not _UNSET:
        overrides["variables_attr"] = variables_attr
    if jwt_claim is not _UNSET:
        overrides["jwt_claim"] = jwt_claim

    async def guard(connection: "ASGIConnection[Any, Any, Any, Any]", route_handler: "BaseRouteHandler") -> None:
        scope = cast("MutableMapping[str, Any]", connection.scope)
        scope.setdefault("route_handler", route_handler)
        settings, receipt_key, receipt_keys = _resolve_guard_context(connection, overrides, config_key)
        target_state_key = tenant_receipt_key(receipt_key)
        if route_tenant_plan(route_handler).bypass:
            set_request_tenant(connection, TenantContextPayload.bypass(), key=receipt_key)
            _record_guard_receipt_key(scope, target_state_key)
            return
        payload = _resolve_guard_tenant(
            scope, settings, route_handler=route_handler, overrides=overrides, receipt_keys=receipt_keys
        )
        if inspect.isawaitable(payload):
            payload = await payload
        if payload is None:
            raise_missing_tenant_http_exception(scope)
        set_request_tenant(connection, payload, key=receipt_key)
        _record_guard_receipt_key(scope, target_state_key)

    if isinstance(path_parameter, str):
        guard.tenant_parameter = path_parameter  # type: ignore[attr-defined]
    return guard


class _TenantPayloadAwaitable:
    """Normalize asynchronous extraction while allowing unused coroutines to close."""

    __slots__ = ("_result",)

    def __init__(self, result: "Awaitable[Any]") -> None:
        self._result = result

    def __await__(self) -> "Generator[Any, None, TenantContextPayload | None]":
        return self._resolve().__await__()

    def close(self) -> None:
        close = getattr(self._result, "close", None)
        if callable(close):
            close()

    async def _resolve(self) -> TenantContextPayload | None:
        return coerce_tenant_payload(await self._result)


def _resolve_guard_context(
    connection: "ASGIConnection[Any, Any, Any, Any]", overrides: dict[str, Any], config_key: Any
) -> tuple[TenantResolutionSettings, str | None, tuple[str, ...]]:
    base, receipt_key, receipt_keys = _plugin_tenant_context(connection, config_key)
    settings = replace(base, **overrides) if overrides else base
    return settings, receipt_key, receipt_keys


def _record_guard_receipt_key(scope: MutableMapping[str, Any], state_key: str) -> None:
    state = cast("Scope", scope)
    existing = cast("frozenset[str] | None", get_sqlspec_scope_state(state, _GUARD_RECEIPT_KEYS_SCOPE_KEY))
    updated = existing | {state_key} if existing is not None else frozenset({state_key})
    set_sqlspec_scope_state(state, _GUARD_RECEIPT_KEYS_SCOPE_KEY, updated)


def _resolve_guard_tenant(
    scope: MutableMapping[str, Any],
    settings: TenantResolutionSettings,
    *,
    route_handler: "BaseRouteHandler",
    overrides: dict[str, Any],
    receipt_keys: Sequence[str],
) -> "Awaitable[TenantContextPayload | None] | TenantContextPayload | None":
    plan = route_tenant_plan(route_handler)
    if plan.bypass:
        return TenantContextPayload.bypass()
    state = cast("Scope", scope)
    guard_written_keys = cast(
        "frozenset[str]", get_sqlspec_scope_state(state, _GUARD_RECEIPT_KEYS_SCOPE_KEY) or frozenset()
    )
    candidate_state_keys = tuple(tenant_receipt_key(key) for key in receipt_keys)
    receipt = None
    for state_key in candidate_state_keys:
        if overrides and state_key in guard_written_keys:
            continue
        receipt = get_sqlspec_scope_state(state, state_key)
        if receipt is not None:
            break
    if receipt is None and _TENANT_SCOPE_KEY not in guard_written_keys:
        receipt = get_sqlspec_scope_state(state, _TENANT_SCOPE_KEY)
    if receipt is not None:
        return coerce_tenant_payload(receipt)
    if settings.tenant_extractor is not None:
        result = settings.tenant_extractor(scope)
        if inspect.isawaitable(result):
            return _TenantPayloadAwaitable(result)
        return coerce_tenant_payload(result)
    if "path_parameter" in overrides:
        override_param = overrides["path_parameter"]
        guard_parameters: tuple[str, ...] = (override_param,) if isinstance(override_param, str) else ()
    else:
        guard_parameters = plan.guard_parameters
    return resolve_tenant_from_auth(scope, settings, guard_parameters=guard_parameters)


def _plugin_tenant_context(
    connection: "ASGIConnection[Any, Any, Any, Any]", config_key: Any
) -> tuple[TenantResolutionSettings, str | None, tuple[str, ...]]:
    app = connection.scope.get("litestar_app") or getattr(connection, "app", None) or connection.scope.get("app")
    state = getattr(app, "state", None) if app is not None else None
    if state is None:
        fallback_key = config_key if isinstance(config_key, str) else None
        return TenantResolutionSettings(), fallback_key, ((fallback_key,) if fallback_key is not None else ())
    plugins: tuple[Any, ...] = getattr(state, "_sqlspec_plugins", ())
    if not plugins:
        single = getattr(state, "sqlspec", None)
        plugins = (single,) if single is not None else ()
    if not plugins:
        fallback_key = config_key if isinstance(config_key, str) else None
        return TenantResolutionSettings(), fallback_key, ((fallback_key,) if fallback_key is not None else ())
    if config_key is not None:
        for plugin in plugins:
            cfg_state = _lookup_plugin_config_state(plugin, config_key)
            if cfg_state is not None:
                settings = cast("TenantResolutionSettings", cfg_state.tenant_settings)
                canonical_keys = (
                    cfg_state.session_key,
                    cfg_state.connection_key,
                    getattr(cfg_state.config, "bind_key", None),
                )
                receipt_key = (
                    config_key
                    if isinstance(config_key, str) and config_key and config_key in canonical_keys
                    else cfg_state.session_key
                )
                keys = [
                    key
                    for key in (config_key if isinstance(config_key, str) else None, *canonical_keys)
                    if isinstance(key, str) and key
                ]
                return settings, receipt_key, tuple(dict.fromkeys(keys))
            resolver = getattr(plugin, "resolve_tenant_settings", None)
            if not callable(resolver):
                continue
            try:
                resolved = cast("TenantResolutionSettings", resolver(config_key))
            except KeyError:
                continue
            fallback_key = config_key if isinstance(config_key, str) else None
            return resolved, fallback_key, ((fallback_key,) if fallback_key is not None else ())
        raise KeyError(config_key)
    return _plugin_tenant_settings(connection, None), None, ()


def _lookup_plugin_config_state(plugin: Any, config_key: Any) -> Any:
    registry_state = getattr(plugin, "_registry_state", None)
    if callable(registry_state):
        try:
            matched = registry_state(config_key)
        except KeyError:
            return None
        if matched is not None:
            return matched
    dependency_state = getattr(plugin, "_dependency_state", None)
    if callable(dependency_state):
        try:
            return dependency_state(config_key)
        except (KeyError, ImproperConfigurationError):
            return None
    return None


def _plugin_tenant_settings(
    connection: "ASGIConnection[Any, Any, Any, Any]", config_key: Any
) -> TenantResolutionSettings:
    app = connection.scope.get("litestar_app") or getattr(connection, "app", None) or connection.scope.get("app")
    state = getattr(app, "state", None) if app is not None else None
    if state is None:
        return TenantResolutionSettings()
    plugins: tuple[Any, ...] = getattr(state, "_sqlspec_plugins", ())
    if not plugins:
        single = getattr(state, "sqlspec", None)
        plugins = (single,) if single is not None else ()
    if not plugins:
        return TenantResolutionSettings()
    if config_key is not None:
        for plugin in plugins:
            resolver = getattr(plugin, "resolve_tenant_settings", None)
            if not callable(resolver):
                continue
            try:
                return cast("TenantResolutionSettings", resolver(config_key))
            except KeyError:
                continue
        raise KeyError(config_key)
    if len(plugins) == 1:
        resolver = getattr(plugins[0], "resolve_tenant_settings", None)
        if callable(resolver):
            return cast("TenantResolutionSettings", resolver(None))
        return TenantResolutionSettings()

    tenant_settings: list[TenantResolutionSettings] = []
    fallback_settings: list[TenantResolutionSettings] = []
    for plugin in plugins:
        for cfg_state in getattr(plugin, "_plugin_configs", ()):
            cfg = getattr(cfg_state, "config", None)
            features = getattr(cfg, "driver_features", None)
            settings = getattr(cfg_state, "tenant_settings", None)
            if not isinstance(settings, TenantResolutionSettings):
                continue
            if isinstance(features, Mapping) and features.get("tenant_strategy") not in (None, False):
                tenant_settings.append(settings)
            else:
                fallback_settings.append(settings)
    candidates = tenant_settings or fallback_settings
    if not candidates:
        return TenantResolutionSettings()
    first = candidates[0]
    if tenant_settings and any(item != first for item in tenant_settings[1:]):
        msg = (
            "Multiple tenant-scoped Litestar configurations have distinct tenant resolution settings; "
            "pass config_key=... to require_tenant()."
        )
        raise ImproperConfigurationError(msg)
    return first
