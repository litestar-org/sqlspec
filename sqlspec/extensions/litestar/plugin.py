"""Litestar plugin for SQLSpec database configuration, lifecycle, and dependency injection."""

import asyncio
import copy
import datetime as dt
import logging
import types
from collections import Counter
from collections.abc import Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from threading import Lock as _Lock
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    ForwardRef,
    Literal,
    NoReturn,
    TypeAlias,
    TypeGuard,
    Union,
    cast,
    get_args,
    get_origin,
    overload,
)

from litestar.constants import HTTP_RESPONSE_START
from litestar.enums import ScopeType
from litestar.exceptions import ClientException, HTTPException, NotFoundException
from litestar.exceptions.responses import create_exception_response
from litestar.middleware import ASGIMiddleware, DefineMiddleware
from litestar.plugins import CLIPlugin, InitPlugin, OpenAPISchemaPlugin
from litestar.status_codes import HTTP_409_CONFLICT, HTTP_500_INTERNAL_SERVER_ERROR

from sqlspec.base import SQLSpec, coerce_sqlspec
from sqlspec.config import (
    AsyncConfigT,
    AsyncDatabaseConfig,
    DatabaseConfigProtocol,
    DriverT,
    NoPoolAsyncConfig,
    NoPoolSyncConfig,
    SyncConfigT,
    SyncDatabaseConfig,
)
from sqlspec.core import OffsetPagination
from sqlspec.core._cursor import resolve_plugin_cursor_settings
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver import DeferredAsyncSession, raise_async_connection_required
from sqlspec.driver._routing import AsyncRoutingSession
from sqlspec.exceptions import ImproperConfigurationError, IntegrityError, NotFoundError
from sqlspec.extensions._web_common import (
    derive_replica_keys,
    prepare_config_state_metadata,
    select_teardown_exception,
    should_auto_begin_on_write,
    should_commit_status,
    uses_request_routing,
)
from sqlspec.extensions.litestar._compat import (
    HAS_V3_DI,
    app_from_scope,
    build_di_provider,
    get_registered_store,
    make_middleware_constraints,
    resolve_exception_handlers,
    resolve_handler_controller,
)
from sqlspec.extensions.litestar._tenant_resolution import RouteTenantPlanCache
from sqlspec.extensions.litestar._utils import (
    delete_sqlspec_scope_state,
    get_sqlspec_scope_namespace,
    get_sqlspec_scope_state,
    is_response_started,
    mark_response_started,
    publish_request_session,
    request_session_scope,
    set_sqlspec_scope_state,
)
from sqlspec.extensions.litestar.handlers import (
    _REQUEST_EXCEPTION_KEY,
    _build_sync_pool_provider,
    _build_sync_replica_pool_provider,
    _build_type_alias_provider,
    _finalize_request_transaction,
    _open_request_resource_async,
    _open_request_resource_sync,
    _release_request_connection,
    _resolve_connection_tenant_async,
    _resolve_connection_tenant_sync,
    _wrap_scope_agen_for_v3,
    _wrap_session_provider_for_v3,
    autocommit_handler_maker,
    build_db_session,
    db_connection_provider_maker,
    db_pool_provider_maker,
    db_replica_connection_provider_maker,
    db_replica_pool_provider_maker,
    db_replica_session_provider_maker,
    db_routing_session_provider_maker,
    db_session_provider_maker,
    lifespan_handler_maker,
    manual_handler_maker,
    record_request_exception,
    tenant_payload_key,
)
from sqlspec.extensions.litestar.tenant import (
    TenantResolutionSettings,
    raise_missing_tenant_http_exception,
    resolve_route_tenant,
)
from sqlspec.typing import NUMPY_INSTALLED, ConnectionT, PoolT, SchemaT, import_optional_attr
from sqlspec.utils.config_tools import normalize_extension_status_codes, resolve_extension_commit_mode
from sqlspec.utils.correlation import CorrelationContext, CorrelationExtractor
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.routing import (
    RoutingContext,
    RoutingContextPayload,
    RoutingEntry,
    apply_request_routing_hints,
    extract_asgi_routing_headers,
    validate_routing_middleware_settings,
)
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS, numpy_array_dec_hook
from sqlspec.utils.tenant import TenantContext, TenantRequestBinding

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from click import Group
    from litestar import Litestar, Request, Response
    from litestar.config.app import AppConfig
    from litestar.datastructures.state import State
    from litestar.openapi.spec import Schema
    from litestar.types import (
        ASGIApp,
        BeforeMessageSendHookHandler,
        ExceptionHandlersMap,
        Message,
        Middleware,
        Receive,
        Scope,
        Send,
    )
    from litestar.typing import FieldDefinition

    from sqlspec.config import LitestarConfig
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
    from sqlspec.extensions.litestar._compat import OpenAPISchemaCreator
    from sqlspec.loader import SQLFileLoader

    AnyDatabaseConfig: TypeAlias = (
        SyncDatabaseConfig[Any, Any, Any]
        | NoPoolSyncConfig[Any, Any]
        | AsyncDatabaseConfig[Any, Any, Any]
        | NoPoolAsyncConfig[Any, Any]
    )

__all__ = (
    "CORRELATION_STATE_KEY",
    "DEFAULT_COMMIT_MODE",
    "DEFAULT_CONNECTION_KEY",
    "DEFAULT_CORRELATION_HEADER",
    "DEFAULT_POOL_KEY",
    "DEFAULT_SESSION_KEY",
    "TRACE_CONTEXT_FALLBACK_HEADERS",
    "CommitMode",
    "ConnectionCleanupMiddleware",
    "CorrelationMiddleware",
    "PluginConfigState",
    "SQLSpecPlugin",
    "integrity_error_handler",
    "not_found_error_handler",
)

logger: Final = get_logger("sqlspec.extensions.litestar")

CommitMode = Literal["manual", "autocommit", "autocommit_include_redirect"]
DEFAULT_COMMIT_MODE: Final[CommitMode] = "autocommit"
DEFAULT_CONNECTION_KEY: Final = "db_connection"
DEFAULT_POOL_KEY: Final = "db_pool"
DEFAULT_SESSION_KEY: Final = "db_session"
DEFAULT_CORRELATION_HEADER: Final = "x-request-id"
TRACE_CONTEXT_FALLBACK_HEADERS: Final[tuple[str, ...]] = (
    DEFAULT_CORRELATION_HEADER,
    "x-correlation-id",
    "traceparent",
    "x-cloud-trace-context",
    "grpc-trace-bin",
    "x-amzn-trace-id",
    "x-b3-traceid",
    "x-client-trace-id",
)
CORRELATION_STATE_KEY: Final = "sqlspec_correlation_id"
_ASGI_SCOPE_TYPES: Final[frozenset[Any]] = frozenset({ScopeType.HTTP, ScopeType.WEBSOCKET})
_NONE_TYPE: Final[type[None]] = type(None)
_POOL_TYPE_ARG_INDEX: Final[int] = 1
_LITESTAR_NUMPY_ARRAY_LOCK: Final[_Lock] = _Lock()
_LITESTAR_NUMPY_ARRAY_TYPE: type[Any] | None = None


def not_found_error_handler(request: "Request[Any, Any, Any]", exc: NotFoundError) -> "Response[Any]":
    """Return a 404 response with the static detail ``"Not Found"``.

    A handler for status 404 or for the HTTP exception type renders it, otherwise Litestar's
    default exception response. Handlers for :class:`~sqlspec.exceptions.NotFoundError` or a
    subclass take precedence; handlers for its base classes or status 500 do not.
    """
    http_exc = NotFoundException(detail="Not Found")
    http_exc.__cause__ = exc
    return _render_http_exception(request, http_exc, resolve_exception_handlers(request))


def integrity_error_handler(request: "Request[Any, Any, Any]", exc: IntegrityError) -> "Response[Any]":
    """Return a 409 response with the generic detail ``"Conflict"``.

    A handler for status 409 or for the HTTP exception type renders it, otherwise Litestar's
    default exception response. Handlers for :class:`~sqlspec.exceptions.IntegrityError` or a
    subclass take precedence, and handlers for a later class in the error's MRO or for status
    500 receive the original exception.
    """
    handlers = resolve_exception_handlers(request)
    exc_mro = type(exc).__mro__
    broader_handler = next(
        (handlers[cls] for cls in exc_mro[exc_mro.index(IntegrityError) + 1 :] if cls in handlers),
        handlers.get(HTTP_500_INTERNAL_SERVER_ERROR),
    )
    if broader_handler is not None:
        return broader_handler(request, exc)
    http_exc = ClientException(status_code=HTTP_409_CONFLICT, detail="Conflict")
    http_exc.__cause__ = exc
    return _render_http_exception(request, http_exc, handlers)


class SQLSpecTenantRequestMiddleware(ASGIMiddleware):
    """Bind one lazy tenant resolver for each HTTP or WebSocket request.

    Installed only when a registered configuration enables ``tenant_strategy``. Request start
    costs one context variable assignment; route bypass, connection receipts, the extractor, and
    verified auth resolution run when a lease, session, or ``TenantContext`` first needs the
    tenant. Pending resolutions finish before the final response message, and the binding is
    reset when the ASGI call returns.
    """

    scopes = (ScopeType.HTTP, ScopeType.WEBSOCKET)

    def __init__(self, *, targets: "tuple[_TenantResolutionTarget, ...]") -> None:
        self._targets = {id(target.config): target for target in targets}
        self._keys = tuple(target.config for target in targets)
        self._default = targets[0] if targets else None
        self._plan_cache = RouteTenantPlanCache()

    async def handle(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        """Bind the lazy resolver for the downstream call and restore the caller afterwards."""
        if scope.get("type") not in _ASGI_SCOPE_TYPES or self._default is None:
            await next_app(scope, receive, send)
            return
        binding = TenantRequestBinding(
            lambda key: self._resolve(scope, key),
            keys=self._keys,
            ambient=TenantContext.current_binding(),
            missing=lambda _key: raise_missing_tenant_http_exception(cast("Mapping[str, Any]", scope)),
        )
        token = TenantContext.bind_request(binding)
        try:
            if scope.get("type") == ScopeType.HTTP:

                async def frozen_send(message: "Message") -> None:
                    message_type = cast("str", message["type"])
                    if message_type == "http.response.pathsend" or (
                        message_type == "http.response.body" and not message.get("more_body", False)
                    ):
                        await binding.freeze_async()
                    await send(message)

                await next_app(scope, receive, frozen_send)
            else:
                await next_app(scope, receive, send)
        finally:
            TenantContext.reset(token)

    def _resolve(self, scope: "Scope", key: Any) -> Any:
        target = self._targets.get(id(key), self._default)
        if target is None:
            return None
        return resolve_route_tenant(
            cast("MutableMapping[str, Any]", scope),
            target.settings,
            target.receipt_state_keys,
            plan_cache=self._plan_cache,
        )


class CorrelationMiddleware(ASGIMiddleware):
    """ASGI middleware that binds a correlation ID to each HTTP request.

    Only headers matching the configured ``headers`` allowlist are decoded from
    the ASGI header list (using ``latin-1`` over precomputed lowercase ``bytes``
    names). Checked in priority order, the first header whose bounded, single-line
    ASCII trace value passes validation becomes the correlation ID; invalid values
    fall through to subsequent headers, or to a newly generated ID when none
    qualify. Non-HTTP scopes, and instances created with an empty ``headers``
    tuple, pass through unchanged.

    Args:
        headers: Request header names to check, in priority order.
    """

    scopes = (ScopeType.HTTP,)
    constraints = make_middleware_constraints(before=(SQLSpecTenantRequestMiddleware,))

    def __init__(self, *, headers: tuple[str, ...]) -> None:
        self._headers = headers
        self._extractor = (
            CorrelationExtractor(
                primary_header=headers[0],
                additional_headers=headers[1:] if len(headers) > 1 else None,
                auto_trace_headers=False,
            )
            if headers
            else None
        )
        self._header_bytes: dict[bytes, str] = (
            {header.lower().encode("latin-1"): header.lower() for header in self._extractor.headers}
            if self._extractor is not None
            else {}
        )
        self._header_lengths: frozenset[int] = frozenset(len(raw_header) for raw_header in self._header_bytes)

    @property
    def headers(self) -> tuple[str, ...]:
        """Return configured correlation header names in priority order."""
        return self._headers

    async def handle(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        if scope.get("type") != ScopeType.HTTP or self._extractor is None:
            await next_app(scope, receive, send)
            return

        raw_headers = scope.get("headers")
        matched_headers: dict[str, str] = {}
        if raw_headers:
            header_bytes = self._header_bytes
            header_lengths = self._header_lengths
            for raw_name, raw_value in raw_headers:
                if len(raw_name) not in header_lengths:
                    continue
                header_name = header_bytes.get(raw_name)
                if header_name is None:
                    header_name = header_bytes.get(raw_name.lower())
                if header_name is not None and header_name not in matched_headers:
                    matched_headers[header_name] = raw_value.decode("latin-1")
        header_value = (
            self._extractor.extract(matched_headers.get) if matched_headers else CorrelationContext.generate()
        )

        previous_correlation_id = CorrelationContext.get()
        CorrelationContext.set(header_value)
        set_sqlspec_scope_state(scope, CORRELATION_STATE_KEY, header_value)
        try:
            await next_app(scope, receive, send)
        finally:
            delete_sqlspec_scope_state(scope, CORRELATION_STATE_KEY)
            CorrelationContext.set(previous_correlation_id)


class SQLCommenterMiddleware(ASGIMiddleware):
    """ASGI middleware that populates SQLCommenterContext with Litestar request attributes.

    Extracts route, controller, and action from the Litestar scope and sets them
    in :class:`~sqlspec.core.sqlcommenter.SQLCommenterContext` for the
    duration of the request.
    """

    scopes = (ScopeType.HTTP,)
    constraints = make_middleware_constraints(before=(SQLSpecTenantRequestMiddleware,), unique=True)

    async def handle(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        if scope.get("type") != ScopeType.HTTP:
            await next_app(scope, receive, send)
            return

        attrs: dict[str, str] = {"route": scope.get("path", ""), "framework": "litestar"}
        handler = scope.get("route_handler")
        if handler is not None:
            fn = getattr(handler, "fn", None)
            if fn is not None:
                fn_name = getattr(fn, "__name__", None)
                if isinstance(fn_name, str):
                    attrs["action"] = fn_name
            controller_name = resolve_handler_controller(handler)
            if controller_name is not None:
                attrs["controller"] = controller_name

        previous = SQLCommenterContext.get()
        SQLCommenterContext.set(attrs)
        try:
            await next_app(scope, receive, send)
        finally:
            SQLCommenterContext.set(previous)


class ConnectionCleanupMiddleware(ASGIMiddleware):
    """ASGI middleware guaranteeing residual HTTP request connections are finalized and released.

    Installs the request session holder that dependency providers fill and session stores
    borrow from, and cleans up handed-over injected connections when a request aborts before
    ``http.response.start`` as well as on-demand connections acquired after
    ``http.response.start`` during streaming responses or ``after_response`` hooks.
    """

    scopes = (ScopeType.HTTP, ScopeType.WEBSOCKET)
    constraints = make_middleware_constraints(
        before=(("litestar.middleware.compression.CompressionMiddleware", True), SQLSpecTenantRequestMiddleware),
        unique=True,
    )

    def __init__(self, *, targets: "tuple[_ConnectionCleanupTarget, ...]") -> None:
        self._targets = targets
        self._routing_targets = tuple(target for target in targets if target.enable_routing_middleware)
        target_keys: set[str] = set()
        for target in targets:
            target_keys.add(target.connection_key)
            target_keys.add(target.ctx_scope_key)
            target_keys.add(target.session_scope_key)
            target_keys.add(target.deferred_scope_key)
            target_keys.add(target.lock_scope_key)
            target_keys.add(target.stream_deferred_scope_key)
        self._all_target_keys: frozenset[str] = frozenset(target_keys)

    @property
    def targets(self) -> "tuple[_ConnectionCleanupTarget, ...]":
        """Return cleanup targets managed by this middleware instance."""
        return self._targets

    async def handle(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        if scope.get("type") not in _ASGI_SCOPE_TYPES or not self._targets:
            await next_app(scope, receive, send)
            return
        with request_session_scope():
            await self._route_request(scope, receive, send, next_app)

    async def _route_request(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        if not self._routing_targets:
            await self._run_request(scope, receive, send, next_app)
            return
        payload = RoutingContext.current() or RoutingContextPayload()
        for target in self._routing_targets:
            if target.default_routing_mode == "primary" and payload.get(target.bind_key) is None:
                payload = payload.with_entry(target.bind_key, RoutingEntry("primary"))
            cookie_header, routing_header_value = extract_asgi_routing_headers(
                scope, target.routing_header_bytes, include_cookies=target.primary_pin_cookie is not None
            )
            payload = apply_request_routing_hints(
                payload,
                bind_key=target.bind_key,
                routing_header_value=routing_header_value,
                cookie_header=cookie_header,
                primary_pin_cookie=target.primary_pin_cookie,
                primary_pin_secret=target.primary_pin_secret,
            )
        async with RoutingContext.scope(payload):
            await self._run_request(scope, receive, send, next_app)

    async def _run_request(self, scope: "Scope", receive: "Receive", send: "Send", next_app: "ASGIApp") -> None:
        response_started = False
        response_complete = False
        response_status: int | None = None

        async def send_wrapper(message: "Message") -> None:
            nonlocal response_complete, response_started, response_status
            if message["type"] == HTTP_RESPONSE_START:
                response_started = True
                response_status = message["status"]
                mark_response_started(scope)
            elif message["type"] == "http.response.body":
                if not message.get("more_body", False):
                    response_complete = True
            elif cast("str", message["type"]) == "http.response.pathsend":
                response_complete = True
            await send(message)

        caught_exc: BaseException | None = None
        try:
            await next_app(scope, receive, send_wrapper)
        except BaseException as exc:
            caught_exc = exc
            raise
        finally:
            namespace = get_sqlspec_scope_namespace(scope)
            if namespace and not self._all_target_keys.isdisjoint(namespace):
                started = response_started or is_response_started(scope)
                try:
                    await self._cleanup_scope(
                        scope,
                        caught_exc=caught_exc,
                        response_started=started,
                        response_complete=response_complete,
                        response_status=response_status,
                    )
                except Exception:
                    if caught_exc is None or isinstance(caught_exc, Exception):
                        raise
                    logger.debug(
                        "Cleanup error suppressed while propagating %s", type(caught_exc).__name__, exc_info=True
                    )

    async def _cleanup_scope(
        self,
        scope: "Scope",
        *,
        caught_exc: BaseException | None,
        response_started: bool,
        response_complete: bool,
        response_status: int | None,
    ) -> None:
        namespace = get_sqlspec_scope_namespace(scope)
        if not namespace or self._all_target_keys.isdisjoint(namespace):
            return
        recorded_exc = namespace.get(_REQUEST_EXCEPTION_KEY)
        if caught_exc is not None:
            effective_exc: BaseException | None = caught_exc
        elif recorded_exc is not None:
            effective_exc = recorded_exc
        elif not response_started or not response_complete:
            effective_exc = asyncio.CancelledError()
        else:
            effective_exc = None

        primary_exc: BaseException | None = None
        for target in self._targets:
            try:
                connection = namespace.get(target.connection_key)
                connection_cm = namespace.get(target.ctx_scope_key)

                if connection is None and connection_cm is None:
                    namespace.pop(target.session_scope_key, None)
                    deferred: DeferredAsyncSession | None = namespace.pop(target.deferred_scope_key, None)
                    if deferred is not None:
                        deferred._mark_closed()
                    namespace.pop(target.lock_scope_key, None)
                    namespace.pop(target.stream_deferred_scope_key, None)
                    continue

                if effective_exc is not None and namespace.get(_REQUEST_EXCEPTION_KEY) is None:
                    namespace[_REQUEST_EXCEPTION_KEY] = effective_exc

                session = namespace.get(target.session_scope_key)
                transaction_target = session if session is not None else namespace.get(target.connection_session_key)
                exc_override: BaseException | None = None
                try:
                    if connection is not None and getattr(transaction_target or connection, "pinned_to_primary", True):
                        if effective_exc is not None:
                            try:
                                await _finalize_request_transaction(transaction_target, connection, commit=False)
                            except Exception:
                                logger.debug(
                                    "Rollback failed during error teardown for %s", target.connection_key, exc_info=True
                                )
                        elif target.commit_mode == "manual":
                            await _finalize_request_transaction(transaction_target, connection, commit=False)
                        else:
                            await _finalize_request_transaction(
                                transaction_target, connection, commit=target.should_commit(response_status)
                            )
                except BaseException as finalization_exc:
                    exc_override = finalization_exc
                    raise
                finally:
                    try:
                        await _release_request_connection(
                            scope,
                            target.connection_key,
                            target.session_scope_key,
                            connection,
                            exc_override=exc_override,
                            ctx_scope_key=target.ctx_scope_key,
                            connection_session_key=target.connection_session_key,
                            deferred_scope_key=target.deferred_scope_key,
                            provider_owned_key=target.provider_owned_key,
                            stream_deferred_key=target.stream_deferred_scope_key,
                            tenant_key=target.tenant_payload_key,
                        )
                    finally:
                        deferred = namespace.pop(target.deferred_scope_key, None)
                        if deferred is not None:
                            deferred._mark_closed()
                        namespace.pop(target.stream_deferred_scope_key, None)
                        namespace.pop(target.lock_scope_key, None)
            except BaseException as exc:
                primary_exc = select_teardown_exception(primary_exc, exc)

        if primary_exc is not None:
            raise primary_exc


@dataclass(slots=True)
class PluginConfigState:
    """Internal state for each database configuration."""

    config: "DatabaseConfigProtocol[Any, Any, Any]"
    connection_key: str
    pool_key: str
    session_key: str
    commit_mode: CommitMode
    extra_commit_statuses: "set[int] | None"
    extra_rollback_statuses: "set[int] | None"
    enable_correlation_middleware: bool
    correlation_header: str
    enable_sqlcommenter_middleware: bool
    correlation_headers: tuple[str, ...] = field(init=False)
    disable_di: bool
    manage_lifespan: bool
    tenant_settings: TenantResolutionSettings = field(default_factory=TenantResolutionSettings)
    replica_connection_key: str = "db_replica_connection"
    replica_pool_key: str = "db_replica_pool"
    replica_session_key: str = "db_replica_session"
    routing_session_key: str | None = None
    default_routing_mode: str = "auto"
    enable_routing_middleware: bool = True
    routing_header: str | None = None
    primary_pin_cookie: str | None = None
    primary_pin_secret: bytes | None = field(default=None, repr=False)
    connection_provider: "Callable[[State, Scope], AsyncGenerator[Any, None]] | None" = field(default=None, init=False)
    pool_provider: "Callable[[State, Scope], Any] | None" = field(default=None, init=False)
    session_provider: "Callable[..., AsyncGenerator[Any, None]] | None" = field(default=None, init=False)
    before_send_handler: "BeforeMessageSendHookHandler | None" = field(default=None, init=False)
    lifespan_handler: "Callable[[Litestar], AbstractAsyncContextManager[None]] | None" = field(default=None, init=False)
    annotation: "type[DatabaseConfigProtocol[Any, Any, Any]] | None" = field(default=None, init=False)
    is_async: bool = field(default=False, init=False, repr=False, compare=False)
    auto_begin_on_write: bool = field(default=False, init=False, repr=False, compare=False)
    has_tenant_strategy: bool = field(default=False, init=False, repr=False, compare=False)
    uses_request_routing: bool = field(default=False, init=False, repr=False, compare=False)
    routing_header_bytes: bytes | None = field(default=None, init=False, repr=False, compare=False)
    connection_ctx_key: str = field(default="", init=False, repr=False, compare=False)
    connection_session_key: str = field(default="", init=False, repr=False, compare=False)
    session_instance_key: str = field(default="", init=False, repr=False, compare=False)
    deferred_session_key: str = field(default="", init=False, repr=False, compare=False)
    tenant_payload_key: str = field(default="", init=False, repr=False, compare=False)
    resolved_tenant_key: str = field(default="", init=False, repr=False, compare=False)
    replica_connection_lock_key: str = field(default="", init=False, repr=False, compare=False)
    replica_connection_ctx_key: str = field(default="", init=False, repr=False, compare=False)
    replica_connection_tenant_key: str = field(default="", init=False, repr=False, compare=False)
    replica_session_lock_key: str = field(default="", init=False, repr=False, compare=False)
    replica_session_ctx_key: str = field(default="", init=False, repr=False, compare=False)
    replica_session_tenant_key: str = field(default="", init=False, repr=False, compare=False)
    replica_session_deferred_key: str = field(default="", init=False, repr=False, compare=False)
    routing_session_lock_key: str | None = field(default=None, init=False, repr=False, compare=False)
    routing_session_ctx_key: str | None = field(default=None, init=False, repr=False, compare=False)
    routing_session_tenant_key: str | None = field(default=None, init=False, repr=False, compare=False)
    routing_session_deferred_key: str | None = field(default=None, init=False, repr=False, compare=False)
    tenant_receipt_keys: tuple[str, ...] = field(default=(), init=False, repr=False, compare=False)
    dependency_keys: tuple[str | None, ...] = field(default=(), init=False, repr=False, compare=False)
    resource_cleanup_modes: tuple[tuple[str | None, CommitMode], ...] = field(
        default=(), init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        self.extra_commit_statuses = normalize_extension_status_codes(self.extra_commit_statuses)
        self.extra_rollback_statuses = normalize_extension_status_codes(self.extra_rollback_statuses)
        self.tenant_receipt_keys, self.is_async, self.auto_begin_on_write, self.has_tenant_strategy = (
            prepare_config_state_metadata(
                self.config,
                session_key=self.session_key,
                connection_key=self.connection_key,
                commit_mode=self.commit_mode,
                extra_commit_statuses=self.extra_commit_statuses,
                extra_rollback_statuses=self.extra_rollback_statuses,
                include_shared_fallback=False,
            )
        )
        self.uses_request_routing = uses_request_routing(self)
        self.routing_header_bytes = (
            self.routing_header.lower().encode("ascii") if self.routing_header is not None else None
        )
        self.connection_ctx_key = f"{self.connection_key}_ctx"
        self.connection_session_key = f"{self.connection_key}_session"
        self.session_instance_key = f"{self.session_key}_instance"
        self.deferred_session_key = f"{self.session_key}_deferred"
        self.tenant_payload_key = tenant_payload_key(self.connection_key)
        self.resolved_tenant_key = f"_sqlspec_resolved_tenant_{id(self.config)}"
        self.replica_connection_lock_key = f"{self.replica_connection_key}_lock"
        self.replica_connection_ctx_key = f"{self.replica_connection_key}_ctx"
        self.replica_connection_tenant_key = tenant_payload_key(self.replica_connection_key)
        self.replica_session_lock_key = f"{self.replica_session_key}_lock"
        self.replica_session_ctx_key = f"{self.replica_session_key}_ctx"
        self.replica_session_tenant_key = tenant_payload_key(self.replica_session_key)
        self.replica_session_deferred_key = f"{self.replica_session_key}_deferred"
        if self.routing_session_key is not None:
            self.routing_session_lock_key = f"{self.routing_session_key}_lock"
            self.routing_session_ctx_key = f"{self.routing_session_key}_ctx"
            self.routing_session_tenant_key = tenant_payload_key(self.routing_session_key)
            self.routing_session_deferred_key = f"{self.routing_session_key}_deferred"
        self.dependency_keys = (
            self.connection_key,
            self.pool_key,
            self.session_key,
            self.replica_connection_key,
            self.replica_pool_key,
            self.replica_session_key,
            self.routing_session_key,
        )
        self.resource_cleanup_modes = (
            (self.replica_connection_key, "manual"),
            (self.replica_session_key, "manual"),
            (self.routing_session_key, self.commit_mode),
        )


class SQLSpecPlugin(InitPlugin, CLIPlugin):
    """Litestar plugin for SQLSpec database integration.

    Automatically configures NumPy array serialization when NumPy is installed,
    enabling seamless bidirectional conversion between NumPy arrays and JSON
    for vector embedding workflows.

    Middleware and Plugin Ordering:
        Litestar executes ``InitPlugin.on_app_init`` hooks in registration order.
        ``SQLSpecPlugin`` prepends ``CorrelationMiddleware``, ``SQLCommenterMiddleware``,
        and ``ConnectionCleanupMiddleware`` outer to existing middleware, and appends
        ``SQLSpecTenantRequestMiddleware`` inner to existing middleware. When pairing
        ``ServerSideSessionConfig`` backed by a :class:`BaseSQLSpecStore` with
        ``SQLSpecPlugin``, register the session middleware via
        ``Litestar(middleware=[session_config.middleware], plugins=[SQLSpecPlugin(...)])``
        or list ``SQLSpecPlugin`` after any plugin that registers ``SessionMiddleware`` so
        ``ConnectionCleanupMiddleware`` wraps session middleware. Multiple ``SQLSpecPlugin``
        instances merge their cleanup targets into a fresh ``ConnectionCleanupMiddleware``
        instance without mutating earlier entries and deduplicate ``SQLCommenterMiddleware``.

    Session Table Migrations:
        The Litestar extension includes migrations for creating session storage tables.
        To include these migrations in your database migration workflow, add 'litestar'
        to the include_extensions list in your migration configuration.
    """

    def __init__(
        self,
        sqlspec: "SQLSpec | AnyDatabaseConfig | Sequence[DatabaseConfigProtocol[Any, Any, Any]]",
        *,
        loader: "SQLFileLoader | None" = None,
        pagination_cursor_secret: str | bytes | None = None,
        pagination_cursor_ttl: float | dt.timedelta | None = None,
        pagination_cursor_encrypted: bool | None = None,
    ) -> None:
        """Initialize SQLSpec plugin.

        Args:
            sqlspec: Pre-configured SQLSpec registry, a single database
                configuration, or a sequence of database configurations.
            loader: Optional SQL file loader instance attached to the registry.
            pagination_cursor_secret: Optional application-wide cursor signing secret.
            pagination_cursor_ttl: Optional default cursor expiration window.
            pagination_cursor_encrypted: Optional default cursor encryption flag.
        """
        self._sqlspec = coerce_sqlspec(sqlspec, loader=loader)

        self._plugin_configs: list[PluginConfigState] = []
        extracted_settings: list[dict[str, Any]] = []
        for cfg in self._sqlspec.configs.values():
            config_union = cast("AnyDatabaseConfig", cfg)
            settings = self._extract_extension_settings(config_union)
            extracted_settings.append(settings)
            state = self._config_state(config_union, settings)
            self._plugin_configs.append(state)

        self._pagination_cursor_secret, self._pagination_cursor_ttl, self._pagination_cursor_encrypted = (
            resolve_plugin_cursor_settings(
                extracted_settings,
                pagination_cursor_secret=pagination_cursor_secret,
                pagination_cursor_ttl=pagination_cursor_ttl,
                pagination_cursor_encrypted=pagination_cursor_encrypted,
            )
        )

        correlation_headers: list[str] = []
        enable_sqlcommenter = False
        for state in self._plugin_configs:
            if state.enable_sqlcommenter_middleware and state.config.statement_config.enable_sqlcommenter:
                enable_sqlcommenter = True
            if not state.enable_correlation_middleware:
                continue
            for header in state.correlation_headers:
                if header not in correlation_headers:
                    correlation_headers.append(header)
        self._correlation_headers = tuple(correlation_headers)
        self._enable_sqlcommenter_middleware = enable_sqlcommenter
        log_with_context(
            logger,
            logging.DEBUG,
            "extension.init",
            framework="litestar",
            stage="init",
            config_count=len(self._plugin_configs),
            correlation_headers=len(self._correlation_headers),
        )

    @property
    def pagination_cursor_secret(self) -> str | bytes | None:
        """Return resolved application-wide cursor secret."""
        return self._pagination_cursor_secret

    @property
    def pagination_cursor_ttl(self) -> int | float | dt.timedelta | None:
        """Return resolved application-wide cursor TTL."""
        return self._pagination_cursor_ttl

    @property
    def pagination_cursor_encrypted(self) -> bool | None:
        """Return resolved application-wide cursor encryption setting."""
        return self._pagination_cursor_encrypted

    @property
    def sqlspec(self) -> SQLSpec:
        """Return the underlying SQLSpec registry."""
        return self._sqlspec

    @property
    def config(self) -> "list[AnyDatabaseConfig]":
        """Return the plugin configurations.

        Returns:
            List of database configurations.
        """
        return [cast("AnyDatabaseConfig", state.config) for state in self._plugin_configs]

    def on_cli_init(self, cli: "Group") -> None:
        """Configure CLI commands for SQLSpec database operations.

        Args:
            cli: The Click command group to add commands to.
        """
        from sqlspec.extensions.litestar.cli import add_sessions_delete_expired_command, database_group

        cli.add_command(database_group)
        if "database" not in cli.commands:
            database_alias = copy.copy(database_group)
            database_alias.name = "database"
            database_alias.hidden = True
            cli.add_command(database_alias, name="database")
        add_sessions_delete_expired_command(cli)

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Configure Litestar application with SQLSpec database integration.

        Automatically registers NumPy array serialization when NumPy is installed.

        Args:
            app_config: The Litestar application configuration instance.

        Returns:
            The updated application configuration instance.
        """
        self._ensure_dependency_keys()
        existing_plugins = cast("tuple[SQLSpecPlugin, ...]", getattr(app_config.state, "_sqlspec_plugins", ()))
        self._ensure_cross_plugin_dependency_keys(existing_plugins)
        app_config.state.sqlspec = self
        if self not in existing_plugins:
            app_config.state._sqlspec_plugins = (*existing_plugins, self)
        signature_namespace = {"ConnectionT": ConnectionT, "PoolT": PoolT, "DriverT": DriverT, "SchemaT": SchemaT}
        app_scope = _resolve_v3_app_scope(app_config)
        handler_scope = _resolve_v3_handler_scope(app_config)

        for state in self._plugin_configs:
            state.annotation = type(state.config)
            signature_namespace.update(state.config.get_signature_namespace())

            if state.manage_lifespan:
                if state.lifespan_handler is None:
                    self._raise_lifespan_handler_not_initialized(state.session_key)
                app_config.lifespan.append(state.lifespan_handler)

            if not state.disable_di:
                if (
                    state.connection_provider is None
                    or state.pool_provider is None
                    or state.session_provider is None
                    or state.before_send_handler is None
                ):
                    self._raise_di_handlers_not_initialized(state.session_key)
                app_config.before_send.append(state.before_send_handler)
                self._register_state_dependencies(app_config, state, app_scope, handler_scope)

        self._register_v3_type_dependencies(app_config, handler_scope)
        self._configure_signatures(app_config, signature_namespace)

        if self._plugin_configs:
            if app_config.after_exception is None:
                app_config.after_exception = []
            if record_request_exception not in app_config.after_exception:
                app_config.after_exception.append(record_request_exception)

        if not any(isinstance(p, _OffsetPaginationSchemaPlugin) for p in app_config.plugins):
            app_config.plugins.append(_OffsetPaginationSchemaPlugin())

        if app_config.exception_handlers is None:
            app_config.exception_handlers = {}
        app_config.exception_handlers.setdefault(NotFoundError, not_found_error_handler)
        app_config.exception_handlers.setdefault(IntegrityError, integrity_error_handler)

        app_config.type_encoders = {**DEFAULT_TYPE_ENCODERS, **(app_config.type_encoders or {})}
        sqlspec_decoders = _build_litestar_type_decoders()
        if sqlspec_decoders:
            app_config.type_decoders = [*(app_config.type_decoders or []), *sqlspec_decoders]

        self._configure_middleware(app_config)

        log_with_context(
            logger,
            logging.DEBUG,
            "extension.init",
            framework="litestar",
            stage="configured",
            config_count=len(self._plugin_configs),
            correlation_headers=len(self._correlation_headers),
            numpy_enabled=bool(NUMPY_INSTALLED),
        )
        return app_config

    def get_annotations(self) -> "list[type[AnyDatabaseConfig]]":
        """Return the list of annotations.

        Returns:
            List of annotations.
        """
        annotations: list[type[AnyDatabaseConfig]] = []
        for state in self._plugin_configs:
            if state.annotation is None:
                self._raise_plugin_not_registered()
            annotations.append(cast("type[AnyDatabaseConfig]", state.annotation))
        return annotations

    def get_annotation(self, key: "str | AnyDatabaseConfig | type[AnyDatabaseConfig]") -> "type[AnyDatabaseConfig]":
        """Return the annotation for the given configuration.

        Args:
            key: The configuration instance or key to lookup.

        Raises:
            KeyError: If no configuration is found for the given key.

        Returns:
            The annotation for the configuration.
        """
        state = self._get_plugin_state(cast("Any", key))
        if state.annotation is None:
            self._raise_plugin_not_registered()
        return cast("type[AnyDatabaseConfig]", state.annotation)

    @overload
    def get_config(self, name: None = None) -> "AnyDatabaseConfig": ...
    @overload
    def get_config(
        self, name: "type[SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]]"
    ) -> "SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]": ...
    @overload
    def get_config(
        self, name: "type[AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]]"
    ) -> "AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]": ...
    @overload
    def get_config(self, name: "SyncConfigT") -> "SyncConfigT": ...
    @overload
    def get_config(self, name: "AsyncConfigT") -> "AsyncConfigT": ...
    @overload
    def get_config(self, name: str) -> "AnyDatabaseConfig": ...
    def get_config(
        self, name: "type[DatabaseConfigProtocol[Any, Any, Any]] | str | Any" = None
    ) -> "DatabaseConfigProtocol[Any, Any, Any]":
        """Get a configuration instance by name, or the sole configuration when omitted.

        Registry identifiers are available as soon as the plugin is constructed: a
        config instance, its concrete config type when exactly one configuration has
        that type, or a non-null ``bind_key``. A ``bind_key`` wins over a dependency
        key of the same value. The generated Litestar dependency keys
        (``session_key``, ``connection_key``, ``pool_key``) resolve only after the
        plugin is registered with a Litestar application.

        Args:
            name: Optional configuration identifier. Defaults to the sole registered
                configuration when ``None``.

        Raises:
            KeyError: If no configuration is found for ``name``, if ``name`` is
                ``None`` when zero or multiple configurations are registered, or if
                several configurations share the requested concrete type.

        Returns:
            The configuration instance for the specified identifier.
        """
        if name is None:
            if len(self._plugin_configs) == 1:
                return self._plugin_configs[0].config
            if not self._plugin_configs:
                msg = "No database configurations are registered on SQLSpecPlugin."
                raise KeyError(msg)
            msg = (
                "Multiple database configurations are registered on SQLSpecPlugin; "
                f"pass a configuration key, type, or instance. Available keys: {self._get_available_keys()}"
            )
            raise KeyError(msg)
        state = self._registry_state(name) or self._dependency_state(name)
        return cast("DatabaseConfigProtocol[Any, Any, Any]", state.config)  # type: ignore[redundant-cast]

    def resolve_tenant_settings(
        self, key: "str | AnyDatabaseConfig | type[AnyDatabaseConfig] | None" = None
    ) -> TenantResolutionSettings:
        """Resolve tenant extraction settings for a registered Litestar configuration.

        Args:
            key: Optional configuration key, concrete type, or instance. When
                omitted, prefers the sole tenant-enforced configuration, then the
                sole configuration, or raises when multiple tenant databases define
                distinct settings.

        Returns:
            The active ``TenantResolutionSettings`` for ``key``.

        Raises:
            KeyError: ``key`` does not match any registered configuration.
            ImproperConfigurationError: ``key`` is omitted and multiple tenant
                databases configure distinct ``TenantResolutionSettings``.
        """
        if key is not None:
            state = self._registry_state(key) or self._dependency_state(key)
            return state.tenant_settings
        tenant_states = [state for state in self._plugin_configs if state.has_tenant_strategy]
        if len(tenant_states) == 1:
            return tenant_states[0].tenant_settings
        if tenant_states:
            first = tenant_states[0].tenant_settings
            if any(state.tenant_settings != first for state in tenant_states[1:]):
                msg = (
                    "Multiple tenant-scoped Litestar configurations have distinct tenant resolution settings; "
                    "pass config_key=... to require_tenant()."
                )
                raise ImproperConfigurationError(msg)
            return first
        if len(self._plugin_configs) == 1:
            return self._plugin_configs[0].tenant_settings
        if self._plugin_configs and all(
            state.tenant_settings == self._plugin_configs[0].tenant_settings for state in self._plugin_configs[1:]
        ):
            return self._plugin_configs[0].tenant_settings
        return TenantResolutionSettings()

    def get_db_replica_session(self, request: Any, key: Any = None) -> Any:
        """Return the request's lazy replica session view."""
        selected, state, scope = self._read_request_parts(request, key)
        return self._request_resource(selected.config, state, scope, "session")

    def provide_db_replica_session(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the request-owned replica session without eager async checkout."""
        return self._request_resource(key, state, scope, "session")

    def provide_db_replica_session_sync(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the synchronous request replica session view."""
        return self._request_resource(key, state, scope, "session")

    async def provide_db_replica_session_async(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Open and return the request-owned replica session."""
        selected = self._plugin_configs[0] if key is None else self._registry_state(key)
        if selected is None:
            selected = self._get_plugin_state(cast("Any", key))
        resource_key = selected.replica_session_key
        if resource_key is None or scope is None:
            msg = "A request scope and configured resource key are required"
            raise ImproperConfigurationError(msg)
        return await _open_request_resource_async(
            selected.config,
            scope,
            resource_key,
            "session",
            lock_key=selected.replica_session_lock_key,
            ctx_key=selected.replica_session_ctx_key,
            tenant_key=selected.replica_session_tenant_key,
            tenant_cache_key=selected.resolved_tenant_key,
        )

    def get_db_replica_connection(self, request: Any, key: Any = None) -> Any:
        """Return the request's lazy replica connection view."""
        selected, state, scope = self._read_request_parts(request, key)
        return self._request_resource(selected.config, state, scope, "connection")

    def provide_db_replica_connection(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the request-owned replica connection without eager async checkout."""
        return self._request_resource(key, state, scope, "connection")

    def provide_db_replica_connection_sync(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the synchronous request replica connection view."""
        return self._request_resource(key, state, scope, "connection")

    async def provide_db_replica_connection_async(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Open and return the request-owned replica connection."""
        selected = self._plugin_configs[0] if key is None else self._registry_state(key)
        if selected is None:
            selected = self._get_plugin_state(cast("Any", key))
        resource_key = selected.replica_connection_key
        if resource_key is None or scope is None:
            msg = "A request scope and configured resource key are required"
            raise ImproperConfigurationError(msg)
        return await _open_request_resource_async(
            selected.config,
            scope,
            resource_key,
            "connection",
            lock_key=selected.replica_connection_lock_key,
            ctx_key=selected.replica_connection_ctx_key,
            tenant_key=selected.replica_connection_tenant_key,
            tenant_cache_key=selected.resolved_tenant_key,
        )

    def get_db_routing_session(self, request: Any, key: Any = None) -> Any:
        """Return the request's lazy routing session view."""
        selected, state, scope = self._read_request_parts(request, key)
        return self._request_resource(selected.config, state, scope, "routing")

    def provide_db_routing_session(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the request-owned routing session without eager async checkout."""
        return self._request_resource(key, state, scope, "routing")

    def provide_db_routing_session_sync(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Return the synchronous request routing session view."""
        return self._request_resource(key, state, scope, "routing")

    async def provide_db_routing_session_async(self, key: Any = None, state: Any = None, scope: Any = None) -> Any:
        """Open and return the request-owned routing session."""
        selected = self._plugin_configs[0] if key is None else self._registry_state(key)
        if selected is None:
            selected = self._get_plugin_state(cast("Any", key))
        resource_key = selected.routing_session_key
        if resource_key is None or scope is None:
            msg = "A request scope and configured resource key are required"
            raise ImproperConfigurationError(msg)
        return await _open_request_resource_async(
            selected.config,
            scope,
            resource_key,
            "routing",
            lock_key=selected.routing_session_lock_key,
            ctx_key=selected.routing_session_ctx_key,
            tenant_key=selected.routing_session_tenant_key,
            tenant_cache_key=selected.resolved_tenant_key,
        )

    @overload
    def provide_db_session(
        self,
        key: "SyncDatabaseConfig[Any, Any, DriverT] | NoPoolSyncConfig[Any, DriverT] | type[SyncDatabaseConfig[Any, Any, DriverT] | NoPoolSyncConfig[Any, DriverT]]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    def provide_db_session(
        self,
        key: "AsyncDatabaseConfig[Any, Any, DriverT] | NoPoolAsyncConfig[Any, DriverT] | type[AsyncDatabaseConfig[Any, Any, DriverT] | NoPoolAsyncConfig[Any, DriverT]]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    def provide_db_session(
        self, key: str, state: "State", scope: "Scope"
    ) -> "SyncDriverAdapterBase | AsyncDriverAdapterBase": ...
    def provide_db_session(
        self, key: "str | AnyDatabaseConfig | type[AnyDatabaseConfig]", state: "State", scope: "Scope"
    ) -> "SyncDriverAdapterBase | AsyncDriverAdapterBase":
        """Provide a database session for the specified configuration key from request scope.

        For a synchronous configuration the connection must already exist in scope; use
        ``provide_db_session_sync`` to check one out on demand. For an asynchronous
        configuration whose connection is not open yet, the session opens it on the first
        awaited call, with the same tenant resolution and commit or rollback handling as
        ``provide_db_session_async``.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Returns:
            A driver session instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        deferred_key = plugin_state.deferred_session_key
        deferred = get_sqlspec_scope_state(scope, deferred_key)
        if deferred is not None:
            return cast("AsyncDriverAdapterBase", deferred)
        connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
        if connection is None:
            if plugin_state.is_async:
                deferred = self._create_deferred_session(plugin_state, state, scope)
                set_sqlspec_scope_state(scope, deferred_key, deferred)
                return cast("AsyncDriverAdapterBase", deferred)
            self._raise_missing_connection(plugin_state.connection_key)
        return self._get_or_create_db_session(plugin_state, connection, scope)

    @overload
    def provide_db_session_sync(
        self,
        key: "SyncDatabaseConfig[Any, Any, DriverT] | NoPoolSyncConfig[Any, DriverT]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    def provide_db_session_sync(
        self,
        key: "type[SyncDatabaseConfig[Any, Any, DriverT] | NoPoolSyncConfig[Any, DriverT]]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    def provide_db_session_sync(self, key: str, state: "State", scope: "Scope") -> "SyncDriverAdapterBase": ...
    def provide_db_session_sync(
        self,
        key: "str | SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any] | type[SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]]",
        state: "State",
        scope: "Scope",
    ) -> "SyncDriverAdapterBase | Any":
        """Provide a sync database session for the specified configuration key from request scope.

        If no connection exists in scope, one will be created from the pool and stored
        in scope for reuse. The connection will be cleaned up by the before_send handler.
        An asynchronous configuration returns the same deferred session as
        ``provide_db_session``.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Returns:
            A sync driver session instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        if plugin_state.is_async:
            return self.provide_db_session(plugin_state.session_key, state, scope)
        connection = self._ensure_connection_sync(plugin_state, state, scope)
        return cast("SyncDriverAdapterBase", self._get_or_create_db_session(plugin_state, connection, scope))

    @overload
    async def provide_db_session_async(
        self,
        key: "AsyncDatabaseConfig[Any, Any, DriverT] | NoPoolAsyncConfig[Any, DriverT]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    async def provide_db_session_async(
        self,
        key: "type[AsyncDatabaseConfig[Any, Any, DriverT] | NoPoolAsyncConfig[Any, DriverT]]",
        state: "State",
        scope: "Scope",
    ) -> "DriverT": ...
    @overload
    async def provide_db_session_async(self, key: str, state: "State", scope: "Scope") -> "AsyncDriverAdapterBase": ...
    async def provide_db_session_async(
        self,
        key: "str | AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any] | type[AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]]",
        state: "State",
        scope: "Scope",
    ) -> "AsyncDriverAdapterBase | Any":
        """Provide an async database session for the specified configuration key from request scope.

        If no connection exists in scope, one will be created from the pool and stored
        in scope for reuse. The connection will be cleaned up by the before_send handler.

        For sync configurations, use ``provide_db_session`` instead.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Returns:
            An async driver session instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        connection = await self._ensure_connection_async(plugin_state, state, scope)
        return cast(
            "AsyncDriverAdapterBase", await self._get_or_create_db_session_async(plugin_state, connection, scope)
        )

    @overload
    def provide_db_connection(
        self,
        key: "SyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolSyncConfig[ConnectionT, Any] | AsyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolAsyncConfig[ConnectionT, Any]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    def provide_db_connection(
        self,
        key: "type[SyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolSyncConfig[ConnectionT, Any] | AsyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolAsyncConfig[ConnectionT, Any]]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    def provide_db_connection(self, key: str, state: "State", scope: "Scope") -> Any: ...
    def provide_db_connection(
        self, key: "str | AnyDatabaseConfig | type[AnyDatabaseConfig]", state: "State", scope: "Scope"
    ) -> Any:
        """Provide a database connection for the specified configuration key from request scope.

        This method requires the connection to already exist in scope.
        For on-demand connection creation, use ``provide_db_connection_sync`` or
        ``provide_db_connection_async`` instead.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Raises:
            ImproperConfigurationError: The connection is not open yet.

        Returns:
            A database connection instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
        if connection is None:
            if plugin_state.is_async:
                raise_async_connection_required("await plugin.provide_db_connection_async(key, state, scope)")
            self._raise_missing_connection(plugin_state.connection_key)
        return connection

    @overload
    def provide_db_connection_sync(
        self,
        key: "SyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolSyncConfig[ConnectionT, Any]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    def provide_db_connection_sync(
        self,
        key: "type[SyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolSyncConfig[ConnectionT, Any]]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    def provide_db_connection_sync(self, key: str, state: "State", scope: "Scope") -> Any: ...
    def provide_db_connection_sync(
        self,
        key: "str | SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any] | type[SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]]",
        state: "State",
        scope: "Scope",
    ) -> Any:
        """Provide a sync database connection for the specified configuration key from request scope.

        If no connection exists in scope, one will be created from the pool and stored
        in scope for reuse. The connection will be cleaned up by the before_send handler.

        For async configurations, use ``provide_db_connection_async`` instead.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Raises:
            ImproperConfigurationError: The configuration is asynchronous and its connection is not open yet.

        Returns:
            A database connection instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        if plugin_state.is_async:
            return self.provide_db_connection(plugin_state.connection_key, state, scope)
        return self._ensure_connection_sync(plugin_state, state, scope)

    @overload
    async def provide_db_connection_async(
        self,
        key: "AsyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolAsyncConfig[ConnectionT, Any]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    async def provide_db_connection_async(
        self,
        key: "type[AsyncDatabaseConfig[ConnectionT, Any, Any] | NoPoolAsyncConfig[ConnectionT, Any]]",
        state: "State",
        scope: "Scope",
    ) -> "ConnectionT": ...
    @overload
    async def provide_db_connection_async(self, key: str, state: "State", scope: "Scope") -> Any: ...
    async def provide_db_connection_async(
        self,
        key: "str | AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any] | type[AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]]",
        state: "State",
        scope: "Scope",
    ) -> Any:
        """Provide an async database connection for the specified configuration key from request scope.

        If no connection exists in scope, one will be created from the pool and stored
        in scope for reuse. The connection will be cleaned up by the before_send handler.

        For sync configurations, use ``provide_db_connection`` instead.

        Args:
            key: The configuration identifier (same as get_config).
            state: The Litestar application State object.
            scope: The ASGI scope containing the request context.

        Returns:
            A database connection instance for the specified database configuration.
        """
        plugin_state = self._get_plugin_state(cast("Any", key))
        return await self._ensure_connection_async(plugin_state, state, scope)

    @staticmethod
    def _normalize_header_list(headers: Any) -> list[str]:
        if headers is None:
            return []
        if isinstance(headers, str):
            return [headers.lower()]
        if isinstance(headers, Iterable):
            normalized: list[str] = []
            for header in headers:
                if not isinstance(header, str):
                    msg = "litestar correlation headers must be strings"
                    raise ImproperConfigurationError(msg)
                normalized.append(header.lower())
            return normalized
        msg = "litestar correlation_headers must be a string or iterable of strings"
        raise ImproperConfigurationError(msg)

    @staticmethod
    def _build_correlation_headers(*, primary: str, configured: list[str], auto_trace_headers: bool) -> tuple[str, ...]:
        header_order: list[str] = [primary.lower()]
        header_order.extend(configured)
        if auto_trace_headers:
            header_order.extend(TRACE_CONTEXT_FALLBACK_HEADERS)
        return tuple(dict.fromkeys(header.lower() for header in header_order if header))

    @staticmethod
    def _find_middleware_with_index(
        middleware: "Iterable[Middleware] | None", middleware_type: type[Any]
    ) -> "tuple[int | None, Middleware | None]":
        """Return the index and entry of the first middleware installing ``middleware_type``."""
        for index, entry in enumerate(middleware or ()):
            candidate = entry.middleware if isinstance(entry, DefineMiddleware) else entry
            if isinstance(candidate, middleware_type) or (
                isinstance(candidate, type) and issubclass(candidate, middleware_type)
            ):
                return index, entry
        return None, None

    @classmethod
    def _find_middleware(
        cls, middleware: "Iterable[Middleware] | None", middleware_type: type[Any]
    ) -> "Middleware | None":
        """Return the first entry in the middleware stack that installs ``middleware_type``."""
        _, entry = cls._find_middleware_with_index(middleware, middleware_type)
        return entry

    def _configure_signatures(self, app_config: "AppConfig", signature_namespace: "dict[str, Any]") -> None:
        """Register SQLSpec signature types and preserve user-supplied signature namespace entries."""
        sig_types: list[Any] = [SQLSpec, DatabaseConfigProtocol, SyncConfigT, AsyncConfigT]
        for state in self._plugin_configs:
            if state.annotation is not None:
                sig_types.append(state.annotation)
            sig_types.extend((state.config.connection_type, state.config.driver_type))
        for sig_type in sig_types:
            if sig_type not in app_config.signature_types:
                app_config.signature_types.append(sig_type)
        for name, value in signature_namespace.items():
            app_config.signature_namespace.setdefault(name, value)
        if NUMPY_INSTALLED and (ndarray_type := _get_litestar_numpy_array_type()) is not None:
            import numpy as np

            numpy_namespace = _NumpySignatureNamespace(np, ndarray_type)
            for name, value in (("np", numpy_namespace), ("numpy", numpy_namespace), ("ndarray", ndarray_type)):
                app_config.signature_namespace.setdefault(name, value)

    def _configure_middleware(self, app_config: "AppConfig") -> None:
        """Register SQLSpec ASGI middleware, merge cleanup targets immutably, and validate ordering."""
        existing_middleware: list[Middleware] = list(app_config.middleware or [])
        middleware_changed = False
        new_middlewares: list[Middleware] = []
        tenant_targets = self._tenant_targets()
        if self._correlation_headers:
            existing_correlation = self._find_middleware(existing_middleware, CorrelationMiddleware)
            if existing_correlation is not None:
                existing_headers = (
                    existing_correlation.headers
                    if isinstance(existing_correlation, CorrelationMiddleware)
                    else (
                        tuple(existing_correlation.kwargs.get("headers", ()))
                        if isinstance(existing_correlation, DefineMiddleware)
                        else ()
                    )
                )
                headers_honored = self._correlation_headers in (TRACE_CONTEXT_FALLBACK_HEADERS, existing_headers)
                log_with_context(
                    logger,
                    logging.DEBUG if headers_honored else logging.WARNING,
                    "extension.init",
                    framework="litestar",
                    stage="correlation_middleware_skipped",
                    reason="already_installed",
                    unapplied_correlation_headers=None if headers_honored else list(self._correlation_headers),
                )
            else:
                new_middlewares.append(CorrelationMiddleware(headers=self._correlation_headers))
        if (
            self._enable_sqlcommenter_middleware
            and self._find_middleware(existing_middleware, SQLCommenterMiddleware) is None
        ):
            new_middlewares.append(SQLCommenterMiddleware())
        cleanup_targets = tuple(
            _ConnectionCleanupTarget(
                connection_key=state.connection_key,
                session_key=state.session_key,
                commit_mode=state.commit_mode,
                bind_key=state.config.bind_key,
                default_routing_mode=state.default_routing_mode,
                enable_routing_middleware=state.uses_request_routing,
                routing_header_bytes=state.routing_header_bytes,
                primary_pin_cookie=state.primary_pin_cookie,
                primary_pin_secret=state.primary_pin_secret,
                extra_commit_statuses=frozenset(state.extra_commit_statuses or ()),
                extra_rollback_statuses=frozenset(state.extra_rollback_statuses or ()),
                is_async=state.is_async,
                auto_begin_on_write=state.auto_begin_on_write,
            )
            for state in self._plugin_configs
        ) + tuple(
            _ConnectionCleanupTarget(
                connection_key=key,
                session_key=key,
                commit_mode=mode,
                extra_commit_statuses=frozenset(state.extra_commit_statuses or ()),
                extra_rollback_statuses=frozenset(state.extra_rollback_statuses or ()),
                is_async=state.is_async,
                auto_begin_on_write=should_auto_begin_on_write(state.config, mode),
            )
            for state in self._plugin_configs
            for key, mode in state.resource_cleanup_modes
            if key is not None
        )
        if cleanup_targets:
            existing_cleanup_idx, existing_cleanup = self._find_middleware_with_index(
                existing_middleware, ConnectionCleanupMiddleware
            )
            if existing_cleanup is not None and existing_cleanup_idx is not None:
                prior_targets = (
                    existing_cleanup.targets
                    if isinstance(existing_cleanup, ConnectionCleanupMiddleware)
                    else (
                        tuple(existing_cleanup.kwargs.get("targets", ()))
                        if isinstance(existing_cleanup, DefineMiddleware)
                        else ()
                    )
                )
                seen_keys = {item.connection_key for item in prior_targets}
                merged_targets = prior_targets + tuple(
                    item for item in cleanup_targets if item.connection_key not in seen_keys
                )
                existing_middleware[existing_cleanup_idx] = ConnectionCleanupMiddleware(targets=merged_targets)
                middleware_changed = True
            else:
                new_middlewares.append(ConnectionCleanupMiddleware(targets=cleanup_targets))
        if new_middlewares:
            existing_middleware = [*new_middlewares, *existing_middleware]
            middleware_changed = True
        if tenant_targets:
            existing_middleware = [*existing_middleware, SQLSpecTenantRequestMiddleware(targets=tenant_targets)]
            middleware_changed = True
        if middleware_changed:
            app_config.middleware = existing_middleware
        _validate_middleware_order(app_config.middleware or ())
        if cleanup_targets and _validate_session_middleware_order not in app_config.on_startup:
            app_config.on_startup.append(_validate_session_middleware_order)

    def _tenant_configs(self) -> "tuple[Any, ...]":
        """Return the tenant-enabled configurations in registration order."""
        return tuple(state.config for state in self._plugin_configs if state.has_tenant_strategy)

    def _tenant_targets(self) -> "tuple[_TenantResolutionTarget, ...]":
        """Return the resolution inputs of every tenant-enabled configuration."""
        return tuple(
            _TenantResolutionTarget(
                config=state.config, settings=state.tenant_settings, receipt_state_keys=state.tenant_receipt_keys
            )
            for state in self._plugin_configs
            if state.has_tenant_strategy
        )

    def _read_request_parts(self, request: Any, key: Any = None) -> tuple[PluginConfigState, Any, Any]:
        scope = request if isinstance(request, dict) else request.scope
        app = app_from_scope(scope)
        state = app.state if app is not None else None
        selected = self._plugin_configs[0] if key is None else self._registry_state(key)
        if selected is None:
            selected = self._get_plugin_state(cast("Any", key))
        return selected, state, scope

    def _request_resource(self, key: Any, state: Any, scope: Any, kind: str) -> Any:
        selected = self._plugin_configs[0] if key is None else self._registry_state(key)
        if selected is None:
            selected = self._get_plugin_state(cast("Any", key))
        if scope is None:
            msg = "A request scope is required"
            raise ImproperConfigurationError(msg)
        if kind == "session":
            resource_key: str | None = selected.replica_session_key
            lock_key: str | None = selected.replica_session_lock_key
            ctx_key: str | None = selected.replica_session_ctx_key
            tenant_key: str | None = selected.replica_session_tenant_key
            deferred_key: str | None = selected.replica_session_deferred_key
        elif kind == "connection":
            resource_key = selected.replica_connection_key
            lock_key = selected.replica_connection_lock_key
            ctx_key = selected.replica_connection_ctx_key
            tenant_key = selected.replica_connection_tenant_key
            deferred_key = None
        else:
            resource_key = selected.routing_session_key
            lock_key = selected.routing_session_lock_key
            ctx_key = selected.routing_session_ctx_key
            tenant_key = selected.routing_session_tenant_key
            deferred_key = selected.routing_session_deferred_key
        if resource_key is None:
            msg = "routing_session_key must be configured to use request routing sessions"
            raise ImproperConfigurationError(msg)
        current = get_sqlspec_scope_state(scope, resource_key)
        if current is not None:
            return current
        if selected.is_async:
            if kind == "connection":
                raise_async_connection_required("await plugin.provide_db_replica_connection_async(key, state, scope)")
            if deferred_key is None:
                msg = f"Deferred session key is missing for request resource {resource_key!r}"
                raise ImproperConfigurationError(msg)
            deferred = get_sqlspec_scope_state(scope, deferred_key)
            if deferred is None:
                accessor = (
                    "await plugin.provide_db_routing_session_async(key, state, scope)"
                    if kind == "routing"
                    else "await plugin.provide_db_replica_session_async(key, state, scope)"
                )
                deferred = DeferredAsyncSession(
                    selected.config,
                    lambda: _open_request_resource_async(
                        selected.config,
                        scope,
                        resource_key,
                        kind,
                        lock_key=lock_key,
                        ctx_key=ctx_key,
                        tenant_key=tenant_key,
                        tenant_cache_key=selected.resolved_tenant_key,
                    ),
                    lambda: get_sqlspec_scope_state(scope, resource_key),
                    accessor,
                    target_type=AsyncRoutingSession if kind == "routing" else None,
                )
                set_sqlspec_scope_state(scope, deferred_key, deferred)
            return deferred
        return _open_request_resource_sync(
            selected.config,
            scope,
            resource_key,
            kind,
            ctx_key=ctx_key,
            tenant_key=tenant_key,
            tenant_cache_key=selected.resolved_tenant_key,
        )

    def _extract_extension_settings(self, config: "AnyDatabaseConfig") -> "dict[str, Any]":
        """Extract Litestar settings from config.extension_config."""
        litestar_config = cast("LitestarConfig", config.extension_config.get("litestar", {}))

        connection_key = litestar_config.get("connection_key", DEFAULT_CONNECTION_KEY)
        pool_key = litestar_config.get("pool_key", DEFAULT_POOL_KEY)
        session_key = litestar_config.get("session_key", DEFAULT_SESSION_KEY)
        commit_mode = resolve_extension_commit_mode(config, litestar_config, DEFAULT_COMMIT_MODE)

        if not config.supports_connection_pooling and pool_key == DEFAULT_POOL_KEY:
            pool_key = f"_{DEFAULT_POOL_KEY}_{id(config)}"

        correlation_header = str(litestar_config.get("correlation_header", DEFAULT_CORRELATION_HEADER)).lower()
        configured_headers = self._normalize_header_list(litestar_config.get("correlation_headers"))
        auto_trace_headers = bool(litestar_config.get("auto_trace_headers", True))

        disable_di = litestar_config.get("disable_di", False)

        enable_routing, routing_header, primary_pin_cookie, primary_pin_secret = validate_routing_middleware_settings(
            enable_routing_middleware=litestar_config.get("enable_routing_middleware", True),
            routing_header=litestar_config.get("routing_header"),
            primary_pin_cookie=litestar_config.get("primary_pin_cookie"),
            primary_pin_secret=litestar_config.get("primary_pin_secret"),
        )

        replica_connection_key, replica_pool_key, replica_session_key = derive_replica_keys(
            litestar_config,
            connection_key=connection_key,
            pool_key=pool_key,
            session_key=session_key,
            default_connection_key=DEFAULT_CONNECTION_KEY,
            default_pool_key=DEFAULT_POOL_KEY,
            default_session_key=DEFAULT_SESSION_KEY,
        )

        return {
            "tenant_settings": TenantResolutionSettings.from_extension_config(litestar_config),
            "connection_key": connection_key,
            "pool_key": pool_key,
            "session_key": session_key,
            "replica_connection_key": replica_connection_key,
            "replica_pool_key": replica_pool_key,
            "replica_session_key": replica_session_key,
            "routing_session_key": litestar_config.get("routing_session_key"),
            "default_routing_mode": litestar_config.get("default_routing_mode", "auto"),
            "enable_routing_middleware": enable_routing,
            "routing_header": routing_header,
            "primary_pin_cookie": primary_pin_cookie,
            "primary_pin_secret": primary_pin_secret,
            "commit_mode": commit_mode,
            "extra_commit_statuses": litestar_config.get("extra_commit_statuses"),
            "extra_rollback_statuses": litestar_config.get("extra_rollback_statuses"),
            "enable_correlation_middleware": litestar_config.get("enable_correlation_middleware", True),
            "correlation_header": correlation_header,
            "correlation_headers": self._build_correlation_headers(
                primary=correlation_header, configured=configured_headers, auto_trace_headers=auto_trace_headers
            ),
            "disable_di": disable_di,
            "manage_lifespan": litestar_config.get("manage_lifespan", not disable_di),
            "enable_sqlcommenter_middleware": litestar_config.get("enable_sqlcommenter_middleware", True),
            "pagination_cursor_secret": litestar_config.get("pagination_cursor_secret"),
            "pagination_cursor_ttl": litestar_config.get("pagination_cursor_ttl"),
            "pagination_cursor_encrypted": litestar_config.get("pagination_cursor_encrypted"),
        }

    def _config_state(self, config: "AnyDatabaseConfig", settings: "dict[str, Any]") -> PluginConfigState:
        """Create plugin state with handlers for the given configuration."""
        state = PluginConfigState(
            config=config,
            connection_key=settings["connection_key"],
            pool_key=settings["pool_key"],
            session_key=settings["session_key"],
            commit_mode=settings["commit_mode"],
            extra_commit_statuses=settings.get("extra_commit_statuses"),
            extra_rollback_statuses=settings.get("extra_rollback_statuses"),
            enable_correlation_middleware=settings["enable_correlation_middleware"],
            correlation_header=settings["correlation_header"],
            enable_sqlcommenter_middleware=settings["enable_sqlcommenter_middleware"],
            disable_di=settings["disable_di"],
            manage_lifespan=settings["manage_lifespan"],
            tenant_settings=settings["tenant_settings"],
            replica_connection_key=settings["replica_connection_key"],
            replica_pool_key=settings["replica_pool_key"],
            replica_session_key=settings["replica_session_key"],
            routing_session_key=settings["routing_session_key"],
            default_routing_mode=settings["default_routing_mode"],
            enable_routing_middleware=settings["enable_routing_middleware"],
            routing_header=settings["routing_header"],
            primary_pin_cookie=settings["primary_pin_cookie"],
            primary_pin_secret=settings["primary_pin_secret"],
        )
        state.correlation_headers = tuple(settings["correlation_headers"])

        if state.manage_lifespan:
            state.lifespan_handler = lifespan_handler_maker(
                config, state.pool_key, replica_pool_key=state.replica_pool_key
            )
        if not state.disable_di:
            self._setup_di_handlers(state)
        return state

    @staticmethod
    def _register_state_dependencies(
        app_config: "AppConfig", state: PluginConfigState, app_scope: str, handler_scope: str
    ) -> None:
        """Register named Litestar dependency providers for one configuration state."""
        connection_provider = state.connection_provider
        pool_provider = state.pool_provider
        session_provider = state.session_provider
        if connection_provider is None or pool_provider is None or session_provider is None:
            return
        replica_conn_provider = db_replica_connection_provider_maker(state.config, state.replica_connection_key)
        replica_session_provider = db_replica_session_provider_maker(state.config, state.replica_session_key)
        if HAS_V3_DI:
            pool_type = _resolve_config_pool_type(state.config)
            pool_return_type: Any = pool_type if pool_type is not None else Any
            dependencies = cast("MutableMapping[Any, Any]", app_config.dependencies)
            v3_providers: dict[str, Any] = {
                state.connection_key: build_di_provider(
                    _wrap_scope_agen_for_v3(connection_provider, state.config.connection_type),
                    key=state.connection_key,
                    kind="named",
                    scope=handler_scope,
                ),
                state.pool_key: build_di_provider(
                    _build_sync_pool_provider(state.pool_key, pool_return_type),
                    key=state.pool_key,
                    kind="named",
                    scope=app_scope,
                    sync_to_thread=False,
                ),
                state.session_key: build_di_provider(
                    _wrap_session_provider_for_v3(
                        session_provider, state.connection_key, state.config.connection_type, state.config.driver_type
                    ),
                    key=state.session_key,
                    kind="named",
                    scope=handler_scope,
                ),
                state.replica_connection_key: build_di_provider(
                    _wrap_scope_agen_for_v3(replica_conn_provider, state.config.connection_type),
                    key=state.replica_connection_key,
                    kind="named",
                    scope=handler_scope,
                ),
                state.replica_pool_key: build_di_provider(
                    _build_sync_replica_pool_provider(state.pool_key, state.replica_pool_key),
                    key=state.replica_pool_key,
                    kind="named",
                    scope=app_scope,
                    sync_to_thread=False,
                ),
                state.replica_session_key: build_di_provider(
                    _wrap_scope_agen_for_v3(replica_session_provider, state.config.driver_type),
                    key=state.replica_session_key,
                    kind="named",
                    scope=handler_scope,
                ),
            }
            if state.routing_session_key is not None:
                routing_provider = db_routing_session_provider_maker(state.config, state.routing_session_key)
                routing_return_type: Any = AsyncRoutingSession if state.is_async else Any
                v3_providers[state.routing_session_key] = build_di_provider(
                    _wrap_scope_agen_for_v3(routing_provider, routing_return_type),
                    key=state.routing_session_key,
                    kind="named",
                    scope=handler_scope,
                )
            for dep_key, provider in v3_providers.items():
                dependencies.setdefault(dep_key, provider)
            return

        v2_providers: dict[str, Any] = {
            state.connection_key: build_di_provider(connection_provider),
            state.pool_key: build_di_provider(pool_provider),
            state.session_key: build_di_provider(session_provider),
            state.replica_connection_key: build_di_provider(replica_conn_provider),
            state.replica_pool_key: build_di_provider(
                db_replica_pool_provider_maker(state.pool_key, state.replica_pool_key)
            ),
            state.replica_session_key: build_di_provider(replica_session_provider),
        }
        if state.routing_session_key is not None:
            v2_providers[state.routing_session_key] = build_di_provider(
                db_routing_session_provider_maker(state.config, state.routing_session_key)
            )
        for dep_key, provider in v2_providers.items():
            app_config.dependencies.setdefault(dep_key, provider)

    def _register_v3_type_dependencies(self, app_config: "AppConfig", handler_scope: str) -> None:
        """Auto-register typed Litestar 3 providers for unique concrete pool, connection, and driver types.

        Counts enabled configurations across every registered :class:`SQLSpecPlugin` on the
        application and removes earlier auto-registered aliases when a second plugin makes a
        concrete type ambiguous, without ever overwriting user-supplied typed providers.
        Forwarding aliases register on ``handler_scope`` so app- or route-level handler-scoped
        overrides of named pool keys never trigger ``CaptiveDependencyError``.
        """
        if not HAS_V3_DI:
            return
        registered_plugins = cast("tuple[SQLSpecPlugin, ...]", getattr(app_config.state, "_sqlspec_plugins", (self,)))
        all_candidates: list[tuple[type[Any], str]] = []
        own_candidates: list[tuple[type[Any], str]] = []
        for plugin in registered_plugins:
            for state in plugin._plugin_configs:
                if state.disable_di:
                    continue
                entries: list[tuple[type[Any], str]] = []
                pool_type = _resolve_config_pool_type(state.config)
                if pool_type is not None:
                    entries.append((pool_type, state.pool_key))
                connection_type = getattr(state.config, "connection_type", None)
                if _is_injectable_concrete_type(connection_type):
                    entries.append((connection_type, state.connection_key))
                driver_type = getattr(state.config, "driver_type", None)
                if _is_injectable_concrete_type(driver_type):
                    entries.append((driver_type, state.session_key))
                all_candidates.extend(entries)
                if plugin is self:
                    own_candidates.extend(entries)

        counts = Counter(target_type for target_type, _ in all_candidates)
        dependencies = cast("MutableMapping[Any, Any]", app_config.dependencies)
        auto_type_keys = cast("set[type[Any]] | None", getattr(app_config.state, "_sqlspec_auto_type_keys", None))
        if auto_type_keys is None:
            auto_type_keys = set()
            app_config.state._sqlspec_auto_type_keys = auto_type_keys

        for target_type, count in counts.items():
            if count > 1 and target_type in auto_type_keys:
                dependencies.pop(target_type, None)
                auto_type_keys.discard(target_type)

        for target_type, named_key in own_candidates:
            if counts[target_type] == 1 and target_type not in dependencies:
                dependencies[target_type] = _build_type_alias_provider(named_key, target_type, scope=handler_scope)
                auto_type_keys.add(target_type)

    def _setup_di_handlers(self, state: PluginConfigState) -> None:
        """Build the dependency providers and before-send handler for the plugin state."""
        connection_key = state.connection_key
        pool_key = state.pool_key
        session_scope_key = state.session_instance_key
        commit_mode = state.commit_mode
        config = state.config

        state.connection_provider = db_connection_provider_maker(config, pool_key, connection_key)
        state.pool_provider = db_pool_provider_maker(config, pool_key)
        state.session_provider = db_session_provider_maker(
            config, connection_key, session_scope_key=session_scope_key, commit_mode=commit_mode
        )

        if commit_mode == "manual":
            state.before_send_handler = manual_handler_maker(connection_key, session_scope_key=session_scope_key)
        else:
            commit_on_redirect = commit_mode == "autocommit_include_redirect"
            state.before_send_handler = autocommit_handler_maker(
                connection_key,
                commit_on_redirect,
                state.extra_commit_statuses,
                state.extra_rollback_statuses,
                session_scope_key=session_scope_key,
            )

    def _ensure_connection_sync(self, plugin_state: PluginConfigState, state: "State", scope: "Scope") -> Any:
        """Ensure a connection exists in scope, creating one from the pool if needed (sync)."""
        connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
        if connection is not None:
            return connection

        supports_pooling = getattr(plugin_state.config, "supports_connection_pooling", True)
        pool = state.get(plugin_state.pool_key)
        if supports_pooling and pool is None:
            self._raise_missing_connection(plugin_state.connection_key)

        payload = _resolve_connection_tenant_sync(
            plugin_state.config,
            scope,
            plugin_state.connection_key,
            cache_key=plugin_state.resolved_tenant_key,
            payload_key=plugin_state.tenant_payload_key,
        )
        payload_key = plugin_state.tenant_payload_key
        set_sqlspec_scope_state(scope, payload_key, payload)
        try:
            with TenantContext.bind(payload):
                cm = cast(
                    "AbstractContextManager[Any]",
                    plugin_state.config.provide_connection(pool)
                    if supports_pooling
                    else plugin_state.config.provide_connection(),
                )
                connection = cm.__enter__()
        except BaseException:
            delete_sqlspec_scope_state(scope, payload_key)
            raise
        set_sqlspec_scope_state(scope, plugin_state.connection_ctx_key, cm)
        set_sqlspec_scope_state(scope, plugin_state.connection_key, connection)
        return connection

    async def _ensure_connection_async(self, plugin_state: PluginConfigState, state: "State", scope: "Scope") -> Any:
        """Ensure a connection exists in scope, creating one from the pool if needed (async)."""
        connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
        if connection is not None:
            return connection

        lock_key = f"{plugin_state.connection_key}_lock"
        lock = get_sqlspec_scope_state(scope, lock_key)
        if lock is None:
            lock = asyncio.Lock()
            set_sqlspec_scope_state(scope, lock_key, lock)

        async with lock:
            connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
            if connection is not None:
                return connection

            supports_pooling = getattr(plugin_state.config, "supports_connection_pooling", True)
            pool = state.get(plugin_state.pool_key)
            if supports_pooling and pool is None:
                self._raise_missing_connection(plugin_state.connection_key)

            payload = await _resolve_connection_tenant_async(
                plugin_state.config,
                scope,
                plugin_state.connection_key,
                cache_key=plugin_state.resolved_tenant_key,
                payload_key=plugin_state.tenant_payload_key,
            )
            try:
                with TenantContext.bind(payload):
                    cm = cast(
                        "AbstractAsyncContextManager[Any]",
                        plugin_state.config.provide_connection(pool)
                        if supports_pooling
                        else plugin_state.config.provide_connection(),
                    )
                    connection = await cm.__aenter__()
            except BaseException:
                delete_sqlspec_scope_state(scope, plugin_state.tenant_payload_key)
                raise
            set_sqlspec_scope_state(scope, plugin_state.connection_ctx_key, cm)
            set_sqlspec_scope_state(scope, plugin_state.connection_key, connection)
            return connection

    def _create_deferred_session(self, plugin_state: PluginConfigState, state: "State", scope: "Scope") -> Any:
        """Return a session that opens the asynchronous request connection on its first awaited call."""

        def current_session() -> Any:
            connection = get_sqlspec_scope_state(scope, plugin_state.connection_key)
            return None if connection is None else self._get_or_create_db_session(plugin_state, connection, scope)

        return DeferredAsyncSession(
            plugin_state.config,
            lambda: self.provide_db_session_async(plugin_state.session_key, state, scope),
            current_session,
            "await plugin.provide_db_session_async(key, state, scope)",
        )

    def _resolve_or_build_db_session(
        self, plugin_state: PluginConfigState, connection: Any, scope: "Scope"
    ) -> "tuple[SyncDriverAdapterBase | AsyncDriverAdapterBase, bool]":
        """Return the cached request session for this connection or build and cache a fresh one."""
        session_scope_key = plugin_state.session_instance_key
        session = get_sqlspec_scope_state(scope, session_scope_key)
        if session is not None and getattr(session, "connection", None) is connection:
            set_sqlspec_scope_state(scope, plugin_state.connection_session_key, session)
            publish_request_session(plugin_state.config, session, manual=plugin_state.commit_mode == "manual")
            return cast("SyncDriverAdapterBase | AsyncDriverAdapterBase", session), False

        session = build_db_session(
            plugin_state.config,
            connection,
            plugin_state.commit_mode,
            auto_begin_on_write=plugin_state.auto_begin_on_write,
        )
        set_sqlspec_scope_state(scope, session_scope_key, session)
        set_sqlspec_scope_state(scope, plugin_state.connection_session_key, session)
        publish_request_session(plugin_state.config, session, manual=plugin_state.commit_mode == "manual")
        return cast("SyncDriverAdapterBase | AsyncDriverAdapterBase", session), True

    def _get_or_create_db_session(
        self, plugin_state: PluginConfigState, connection: Any, scope: "Scope"
    ) -> "SyncDriverAdapterBase | AsyncDriverAdapterBase":
        """Create a session from a connection and store it in scope."""
        session, created = self._resolve_or_build_db_session(plugin_state, connection, scope)
        if created:
            runtime = session.observability
            if not runtime.is_idle:
                runtime.emit_session_start_sync(session)
        return session

    async def _get_or_create_db_session_async(
        self, plugin_state: PluginConfigState, connection: Any, scope: "Scope"
    ) -> "SyncDriverAdapterBase | AsyncDriverAdapterBase":
        """Create a session from a connection, await async start hooks, and store it in scope."""
        session, created = self._resolve_or_build_db_session(plugin_state, connection, scope)
        if created:
            runtime = session.observability
            if not runtime.is_idle:
                await runtime.emit_session_start_async(session)
        return session

    def _registry_state(self, name: Any) -> "PluginConfigState | None":
        """Resolve plugin state from registry identity, independent of Litestar registration.

        Args:
            name: A ``bind_key``, a config instance, or a concrete config type.

        Raises:
            KeyError: If several configurations share the requested concrete type.

        Returns:
            The matching plugin state, or ``None`` when the identifier is not a
            registry identity.
        """
        if isinstance(name, str):
            for state in self._plugin_configs:
                if state.config.bind_key == name:
                    return state
            return None

        if isinstance(name, type):
            matches = [state for state in self._plugin_configs if type(state.config) is name]
            if len(matches) > 1:
                self._raise_ambiguous_config_type(name, matches)
            return matches[0] if matches else None

        for state in self._plugin_configs:
            if state.config is name:
                return state
        return None

    def _dependency_state(self, name: Any) -> PluginConfigState:
        """Resolve plugin state from a Litestar dependency key, which exists only after registration.

        Args:
            name: A ``session_key``, ``connection_key``, or ``pool_key``.

        Raises:
            KeyError: If ``name`` is not a known dependency key.

        Returns:
            The matching plugin state.
        """
        if isinstance(name, str):
            for state in self._plugin_configs:
                if name in state.dependency_keys:
                    if any(candidate.annotation is None for candidate in self._plugin_configs):
                        self._raise_plugin_not_registered()
                    return state
        self._raise_config_not_found(name)
        msg = "unreachable"
        raise AssertionError(msg)

    def _get_plugin_state(
        self, key: "str | DatabaseConfigProtocol[Any, Any, Any] | type[DatabaseConfigProtocol[Any, Any, Any]]"
    ) -> PluginConfigState:
        """Get plugin state for a configuration by Litestar dependency key, instance, or annotation."""
        if isinstance(key, str):
            for state in self._plugin_configs:
                if key in state.dependency_keys:
                    return state

        matches: list[PluginConfigState] = []
        for state in self._plugin_configs:
            if state.annotation is None:
                self._raise_plugin_not_registered()
            if key in {state.config, state.annotation}:
                matches.append(state)

        if len(matches) > 1 and isinstance(key, type):
            self._raise_ambiguous_config_type(key, matches)
        if matches:
            return matches[0]

        self._raise_config_not_found(key)
        msg = "unreachable"
        raise AssertionError(msg)

    def _get_available_keys(self) -> "list[str]":
        """Get a list of all available configuration keys for error messages."""
        keys: list[str] = []
        for state in self._plugin_configs:
            for key in (state.config.bind_key, state.connection_key, state.pool_key, state.session_key):
                if key is not None and key not in keys:
                    keys.append(key)
        return keys

    def _ensure_dependency_keys(self) -> None:
        """Validate that connection and pool keys are unique across configurations."""
        seen: set[str] = set()
        for state in self._plugin_configs:
            for key in state.dependency_keys:
                if key is None:
                    continue
                if key in seen:
                    msg = f"Database dependency key {key!r} must be unique across connection_key, pool_key, session_key, read and routing keys"
                    raise ImproperConfigurationError(msg)
                seen.add(key)

    def _ensure_cross_plugin_dependency_keys(self, existing_plugins: "tuple[SQLSpecPlugin, ...]") -> None:
        """Validate that separate SQLSpecPlugin instances do not collide on active DI or lifespan keys."""
        existing_keys: set[str] = set()
        for plugin in existing_plugins:
            if plugin is self:
                continue
            for state in plugin._plugin_configs:
                if not state.disable_di:
                    existing_keys.update(key for key in state.dependency_keys if key is not None)
                elif state.manage_lifespan:
                    existing_keys.add(state.pool_key)
                    existing_keys.add(state.replica_pool_key)
        if not existing_keys:
            return
        for state in self._plugin_configs:
            candidate_keys: Iterable[str | None] = (
                state.dependency_keys
                if not state.disable_di
                else (state.pool_key, state.replica_pool_key)
                if state.manage_lifespan
                else ()
            )
            for key in candidate_keys:
                if key is not None and key in existing_keys:
                    msg = (
                        f"Database dependency key {key!r} collides with another SQLSpecPlugin registered on "
                        "the same Litestar application. Configure unique session_key, connection_key, and pool_key values."
                    )
                    raise ImproperConfigurationError(msg)

    def _raise_missing_connection(self, connection_key: str) -> NoReturn:
        """Raise error when connection is not found in scope."""
        msg = f"No database connection found in scope for key '{connection_key}'. "
        msg += "Ensure the connection dependency is properly configured and available."
        raise ImproperConfigurationError(detail=msg)

    def _raise_plugin_not_registered(self) -> NoReturn:
        """Raise error when plugin state is accessed before app registration."""
        msg = (
            "SQLSpec plugin has not been registered with a Litestar application. "
            "Register the plugin via Litestar(plugins=[...]) so on_app_init runs before accessing annotations."
        )
        raise ImproperConfigurationError(msg)

    def _raise_di_handlers_not_initialized(self, session_key: str) -> NoReturn:
        """Raise error when DI handlers are missing for a DI-enabled configuration."""
        msg = (
            f"Dependency injection handlers were not initialized for configuration '{session_key}'. "
            "Handlers are created during plugin construction for configurations with dependency injection enabled."
        )
        raise ImproperConfigurationError(msg)

    def _raise_lifespan_handler_not_initialized(self, session_key: str) -> NoReturn:
        """Raise error when the lifespan handler is missing for a lifespan-managed configuration."""
        msg = (
            f"Lifespan handler was not initialized for configuration '{session_key}'. "
            "Handlers are created during plugin construction for configurations with lifespan management enabled."
        )
        raise ImproperConfigurationError(msg)

    def _raise_config_not_found(self, key: Any) -> NoReturn:
        """Raise error when configuration is not found."""
        msg = f"No database configuration found for name '{key}'. Available keys: {self._get_available_keys()}"
        raise KeyError(msg)

    def _raise_ambiguous_config_type(self, config_type: type, candidates: "list[PluginConfigState]") -> NoReturn:
        """Raise error when several configurations share one concrete config type."""
        bind_keys = [state.config.bind_key or "<unbound>" for state in candidates]
        msg = (
            f"Multiple database configurations use the type '{config_type.__name__}'. "
            f"Pass the configuration instance instead. Candidate bind keys: {bind_keys}"
        )
        raise KeyError(msg)


class _OffsetPaginationSchemaPlugin(OpenAPISchemaPlugin):
    """OpenAPI schema plugin expanding OffsetPagination[T] into a concrete schema.

    Expands the dataclass container into an object schema with items, limit,
    offset, and total, independently of Litestar's dataclass introspection.
    """

    @staticmethod
    def is_plugin_supported_type(value: Any) -> bool:
        origin = getattr(value, "__origin__", value)
        return isinstance(origin, type) and issubclass(origin, OffsetPagination)

    def to_openapi_schema(
        self, field_definition: "FieldDefinition", schema_creator: "OpenAPISchemaCreator"
    ) -> "Schema":
        from litestar.openapi.spec import OpenAPIType, Schema
        from litestar.typing import FieldDefinition

        inner_type: Any = Any
        inner_args = getattr(field_definition, "inner_types", ())
        if inner_args:
            inner_type = inner_args[0].annotation

        item_schema = schema_creator.for_field_definition(FieldDefinition.from_annotation(inner_type))

        return Schema(
            type=OpenAPIType.OBJECT,
            properties={
                "items": Schema(type=OpenAPIType.ARRAY, items=item_schema),
                "limit": Schema(type=OpenAPIType.INTEGER),
                "offset": Schema(type=OpenAPIType.INTEGER),
                "total": Schema(type=OpenAPIType.INTEGER),
            },
            required=["items", "limit", "offset", "total"],
        )


@dataclass(frozen=True)
class _TenantResolutionTarget:
    """Resolution inputs for one tenant-enabled configuration."""

    config: Any
    settings: TenantResolutionSettings
    receipt_state_keys: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _ConnectionCleanupTarget:
    """Configuration descriptor for ASGI residual connection cleanup."""

    connection_key: str
    session_key: str
    commit_mode: CommitMode
    extra_commit_statuses: frozenset[int]
    extra_rollback_statuses: frozenset[int]
    bind_key: str | None = None
    default_routing_mode: str = "auto"
    enable_routing_middleware: bool = False
    routing_header_bytes: bytes | None = None
    primary_pin_cookie: str | None = None
    primary_pin_secret: bytes | None = field(default=None, repr=False)
    is_async: bool = False
    auto_begin_on_write: bool = False
    ctx_scope_key: str = field(default="", init=False)
    connection_session_key: str = field(default="", init=False)
    session_scope_key: str = field(default="", init=False)
    deferred_scope_key: str = field(default="", init=False)
    stream_deferred_scope_key: str = field(default="", init=False)
    lock_scope_key: str = field(default="", init=False)
    provider_owned_key: str = field(default="", init=False)
    tenant_payload_key: str = field(default="", init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "ctx_scope_key", f"{self.connection_key}_ctx")
        object.__setattr__(self, "connection_session_key", f"{self.connection_key}_session")
        object.__setattr__(self, "session_scope_key", f"{self.session_key}_instance")
        object.__setattr__(self, "deferred_scope_key", f"{self.session_key}_deferred")
        object.__setattr__(self, "stream_deferred_scope_key", f"{self.connection_key}_stream_deferred")
        object.__setattr__(self, "lock_scope_key", f"{self.connection_key}_lock")
        object.__setattr__(self, "provider_owned_key", f"{self.connection_key}_provider_owned")
        object.__setattr__(self, "tenant_payload_key", tenant_payload_key(self.connection_key))

    def should_commit(self, status_code: int | None) -> bool:
        """Return whether an HTTP status code should trigger transaction commit."""
        if status_code is None:
            return False
        return should_commit_status(
            status_code,
            self.commit_mode,
            cast("set[int] | None", self.extra_commit_statuses),
            cast("set[int] | None", self.extra_rollback_statuses),
        )


class _NumpySignatureNamespace:
    """Proxy ``numpy`` module namespace that maps ``ndarray`` to SQLSpec's decoder-safe subclass."""

    __slots__ = ("_numpy", "ndarray")

    def __init__(self, numpy_module: Any, ndarray_type: type[Any]) -> None:
        self._numpy = numpy_module
        self.ndarray = ndarray_type

    def __getattr__(self, name: str) -> Any:
        return getattr(self._numpy, name)


def _is_injectable_concrete_type(value: Any) -> TypeGuard[type[Any]]:
    """Return whether ``value`` is a concrete class suitable for typed dependency registration."""
    return isinstance(value, type) and value not in (object, Any, _NONE_TYPE, types.UnionType)


def _resolve_v3_app_scope(app_config: "AppConfig") -> str:
    """Return the Litestar 3 app-lifetime DI scope, preferring ``"app"`` when present."""
    if not HAS_V3_DI:
        return "handler"
    configured_scopes = getattr(app_config, "dependency_scopes", None)
    if not configured_scopes:
        return "app"
    return "app" if "app" in configured_scopes else configured_scopes[0]


def _resolve_v3_handler_scope(app_config: "AppConfig") -> str:
    """Return the Litestar 3 per-handler DI scope, preferring ``"handler"`` when present."""
    if not HAS_V3_DI:
        return "handler"
    configured_scopes = getattr(app_config, "dependency_scopes", None)
    if not configured_scopes:
        return "handler"
    return "handler" if "handler" in configured_scopes else configured_scopes[-1]


def _resolve_config_pool_type(config: "DatabaseConfigProtocol[Any, Any, Any]") -> type[Any] | None:
    """Resolve the concrete pool class for a pooled configuration without evaluating expressions."""
    if not config.supports_connection_pooling or config.driver_features.get("enable_pooling", True) is False:
        return None
    explicit = getattr(config, "pool_type", None)
    if _is_injectable_concrete_type(explicit):
        return explicit
    namespace: Mapping[str, Any] | None = None
    for cls in type(config).__mro__:
        for base in getattr(cls, "__orig_bases__", ()):
            if get_origin(base) not in (SyncDatabaseConfig, AsyncDatabaseConfig):
                continue
            args = get_args(base)
            if len(args) <= _POOL_TYPE_ARG_INDEX:
                continue
            candidate: Any = args[_POOL_TYPE_ARG_INDEX]
            if isinstance(candidate, ForwardRef):
                if namespace is None:
                    namespace = config.get_signature_namespace()
                candidate = namespace.get(candidate.__forward_arg__.split("[", 1)[0].strip())
            origin = get_origin(candidate)
            if origin is Union or origin is types.UnionType:
                continue
            resolved = origin if origin is not None else candidate
            if _is_injectable_concrete_type(resolved):
                return resolved
    return None


def _render_http_exception(
    request: "Request[Any, Any, Any]", http_exc: HTTPException, handlers: "ExceptionHandlersMap"
) -> "Response[Any]":
    """Render an HTTP exception with the handler Litestar would select for it.

    A handler for the status code wins, then a handler for the first class in the exception's
    MRO; Litestar's default exception response is used when no handler matches.
    """
    handler = handlers.get(http_exc.status_code) or next(
        (handlers[cls] for cls in type(http_exc).__mro__ if cls in handlers), None
    )
    if handler is None:
        return create_exception_response(request=request, exc=http_exc)
    return handler(request, http_exc)


def _get_litestar_numpy_array_type() -> type[Any] | None:
    """Return a mutable ndarray subclass Litestar can attach a decoder to."""
    if not NUMPY_INSTALLED:
        return None

    global _LITESTAR_NUMPY_ARRAY_TYPE
    if _LITESTAR_NUMPY_ARRAY_TYPE is None:
        with _LITESTAR_NUMPY_ARRAY_LOCK:
            if _LITESTAR_NUMPY_ARRAY_TYPE is None:
                import numpy as np

                class SQLSpecNumpyArray(np.ndarray):
                    pass

                _LITESTAR_NUMPY_ARRAY_TYPE = SQLSpecNumpyArray
    return _LITESTAR_NUMPY_ARRAY_TYPE


def _litestar_numpy_array_predicate(target_type: Any) -> bool:
    ndarray_type = _get_litestar_numpy_array_type()
    return ndarray_type is not None and target_type is ndarray_type


def _litestar_numpy_array_dec_hook(target_type: type[Any], value: Any) -> Any:
    decoded = numpy_array_dec_hook(target_type, value)
    if NUMPY_INSTALLED:
        import numpy as np

        if isinstance(decoded, np.ndarray) and isinstance(target_type, type) and not isinstance(decoded, target_type):
            return decoded.view(target_type)
    return decoded


def _build_litestar_type_decoders() -> "list[tuple[Callable[[Any], bool], Callable[[type, Any], Any]]]":
    """Build the Litestar-specific ``type_decoders`` list.

    Decoders are predicate-tuples consumed by Litestar's request-body parsing,
    not part of sqlspec's serializer registry — so they live here rather than
    in :data:`sqlspec.utils.serializers.DEFAULT_TYPE_ENCODERS`.
    """
    decoders: list[tuple[Callable[[Any], bool], Callable[[type, Any], Any]]] = []
    if NUMPY_INSTALLED:
        decoders.append((_litestar_numpy_array_predicate, _litestar_numpy_array_dec_hook))
    uuid_utils_uuid = import_optional_attr("uuid_utils", "UUID")
    if uuid_utils_uuid is not None:
        decoders.append((lambda t: t is uuid_utils_uuid, lambda t, v: t(str(v))))
    return decoders


def _validate_middleware_order(middleware: "Sequence[Middleware]") -> None:
    """Validate SQLSpec middleware ordering across Litestar 2.25 and 3."""
    cleanup_indices: list[int] = []
    tenant_indices: list[int] = []
    for index, entry in enumerate(middleware):
        candidate = entry.middleware if isinstance(entry, DefineMiddleware) else entry
        if isinstance(candidate, ConnectionCleanupMiddleware) or (
            isinstance(candidate, type) and issubclass(candidate, ConnectionCleanupMiddleware)
        ):
            cleanup_indices.append(index)
        elif isinstance(candidate, SQLSpecTenantRequestMiddleware) or (
            isinstance(candidate, type) and issubclass(candidate, SQLSpecTenantRequestMiddleware)
        ):
            tenant_indices.append(index)
    if cleanup_indices and tenant_indices and max(cleanup_indices) >= min(tenant_indices):
        msg = "ConnectionCleanupMiddleware must precede SQLSpecTenantRequestMiddleware in the middleware stack."
        raise ImproperConfigurationError(msg)


def _validate_session_middleware_order(app: "Litestar") -> None:
    """Warn at startup if SessionMiddleware backed by BaseSQLSpecStore runs outside ConnectionCleanupMiddleware.

    Only inspects stores already registered on ``app.stores`` so startup
    validation never triggers ``StoreRegistry.default_factory`` or blocks
    downstream ``on_startup`` hooks from registering session stores.
    """
    middleware = getattr(app, "middleware", None)
    if not middleware:
        return
    cleanup_index: int | None = None
    for index, entry in enumerate(middleware):
        candidate = entry.middleware if isinstance(entry, DefineMiddleware) else entry
        if isinstance(candidate, ConnectionCleanupMiddleware) or (
            isinstance(candidate, type) and issubclass(candidate, ConnectionCleanupMiddleware)
        ):
            cleanup_index = index
            break
    if cleanup_index is None:
        return
    from litestar.middleware.session.base import SessionMiddleware

    from sqlspec.extensions.litestar.store import BaseSQLSpecStore

    for index, entry in enumerate(middleware):
        if index >= cleanup_index:
            break
        candidate = entry.middleware if isinstance(entry, DefineMiddleware) else entry
        if not (
            isinstance(candidate, SessionMiddleware)
            or (isinstance(candidate, type) and issubclass(candidate, SessionMiddleware))
        ):
            continue
        backend = (
            entry.kwargs.get("backend") if isinstance(entry, DefineMiddleware) else getattr(candidate, "backend", None)
        )
        backend_config = getattr(backend, "config", None)
        get_store_from_app = getattr(backend_config, "get_store_from_app", None)
        if not callable(get_store_from_app):
            continue
        store_name = getattr(backend_config, "store", None)
        store = get_registered_store(app, store_name) if isinstance(store_name, str) else get_store_from_app(app)
        if isinstance(store, BaseSQLSpecStore):
            log_with_context(
                logger,
                logging.WARNING,
                "extension.startup",
                framework="litestar",
                stage="middleware_order_warning",
                reason="session_middleware_before_connection_cleanup",
                session_middleware_index=index,
                cleanup_middleware_index=cleanup_index,
                store_name=store_name,
            )
