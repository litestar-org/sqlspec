"""HTTP middleware classes for the Starlette SQLSpec extension."""

import asyncio
import inspect
import sys
from collections.abc import Mapping
from contextlib import AbstractContextManager, AsyncExitStack, ExitStack, asynccontextmanager, contextmanager, suppress
from typing import TYPE_CHECKING, Any, Final, NoReturn, cast

from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver import DeferredAsyncSession, raise_async_connection_required
from sqlspec.driver._routing import AsyncRoutingSession
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import has_tenant_strategy
from sqlspec.extensions.starlette._utils import (
    _get_connected_db_session,
    get_or_create_db_session_async,
    get_scope_tenant,
    get_state_value,
    has_state_value,
    pop_state_value,
    set_state_value,
)
from sqlspec.utils.concurrency import shield_cleanup
from sqlspec.utils.correlation import CorrelationContext, CorrelationExtractor
from sqlspec.utils.routing import (
    RoutingContext,
    RoutingContextPayload,
    RoutingEntry,
    apply_request_routing_hints,
    extract_asgi_routing_headers,
)
from sqlspec.utils.tenant import TenantContext, TenantContextPayload, TenantRequestBinding, is_tenant_bypass_route
from sqlspec.utils.type_guards import has_name

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Iterator, Sequence

    from starlette.requests import Request
    from starlette.responses import Response
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

    from sqlspec.extensions.starlette._state import SQLSpecConfigState

__all__ = (
    "CorrelationMiddleware",
    "SQLCommenterMiddleware",
    "SQLSpecTenantRequestMiddleware",
    "SQLSpecTransactionMiddleware",
    "create_deferred_request_session",
    "ensure_request_connection_async",
    "ensure_request_connection_sync",
    "get_request_resource",
    "get_request_resource_async",
    "has_tenant_strategy",
)


_ASGI_SCOPE_TYPES: Final[frozenset[str]] = frozenset({"http", "websocket"})
_CORRELATION_HEADER_BYTES: Final[bytes] = b"x-correlation-id"
_CORRELATION_HEADER_LEN: Final[int] = len(_CORRELATION_HEADER_BYTES)
_REQUEST_LEASE_KEY: Final[str] = "_sqlspec_request_lease"


class SQLSpecTransactionMiddleware:
    """Own each request's database connection and transaction through response streaming and background tasks."""

    __slots__ = ("_routing_states", "_state_entries", "app", "config_states")

    def __init__(self, app: "ASGIApp", config_states: "Sequence[SQLSpecConfigState]") -> None:
        """Bind the downstream application and its active database configurations."""
        self.app = app
        self.config_states = tuple(config_states)
        self._routing_states = tuple(state for state in self.config_states if state.uses_request_routing)
        self._state_entries = tuple(
            (
                state,
                tuple(
                    (resource_key, f"{resource_key}_deferred")
                    for resource_key in (
                        state.replica_connection_key,
                        state.replica_session_key,
                        state.routing_session_key,
                    )
                    if resource_key is not None
                ),
            )
            for state in self.config_states
        )

    @staticmethod
    def _has_active_transaction(scope_state: dict[str, Any], state: "SQLSpecConfigState") -> bool:
        if scope_state.get(state.connection_key) is not None:
            return True
        if state.routing_session_key is not None:
            facade = scope_state.get(state.routing_session_key)
            return bool(facade is not None and facade.pinned_to_primary)
        return False

    @staticmethod
    async def _close_deferred_session(deferred: DeferredAsyncSession, *, error: bool) -> None:
        try:
            await deferred._close_open_streams(error=error)
        finally:
            deferred._mark_closed()

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] not in _ASGI_SCOPE_TYPES:
            await self.app(scope, receive, send)
            return
        if self._routing_states:
            payload = RoutingContext.current() or RoutingContextPayload()
            for state in self._routing_states:
                bind_key = getattr(state.config, "bind_key", None)
                if state.default_routing_mode == "primary" and payload.get(bind_key) is None:
                    payload = payload.with_entry(bind_key, RoutingEntry("primary"))
                cookie_header, routing_header_value = extract_asgi_routing_headers(
                    scope, state.routing_header_bytes, include_cookies=state.primary_pin_cookie is not None
                )
                payload = apply_request_routing_hints(
                    payload,
                    bind_key=bind_key,
                    routing_header_value=routing_header_value,
                    cookie_header=cookie_header,
                    primary_pin_cookie=state.primary_pin_cookie,
                    primary_pin_secret=state.primary_pin_secret,
                )
            async with RoutingContext.scope(payload):
                await self._run_request(scope, receive, send)
            return
        await self._run_request(scope, receive, send)

    async def _run_request(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        scope_state = _scope_state_dict(scope)
        status_code = 500
        response_complete = False
        completion = _ResponseCompletion()

        async def tracked_send(message: "Message") -> None:
            nonlocal status_code, response_complete
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)
            if _completes_response(message):
                response_complete = True
                completion.complete = True

        scope_state[_REQUEST_LEASE_KEY] = None
        for state in self.config_states:
            scope_state[state.response_completion_key] = completion

        request_error: BaseException | None = None
        active_error: BaseException | None = None
        holder: _RequestResourceHolder | None = None
        try:
            try:
                await self.app(scope, receive, tracked_send)
            except BaseException as body_error:
                request_error = body_error
                for state in self.config_states:
                    if self._has_active_transaction(scope_state, state):
                        try:
                            await shield_cleanup(self._finalize(scope_state, state, False))
                        except BaseException as cleanup_error:
                            body_error.add_note(f"Request transaction rollback failed ({type(cleanup_error).__name__})")
                raise
            else:
                finalize_error: BaseException | None = None
                for state in self.config_states:
                    if self._has_active_transaction(scope_state, state):
                        try:
                            should_commit = (
                                finalize_error is None and response_complete and state.should_commit(status_code)
                            )
                            await self._finalize(scope_state, state, should_commit)
                        except BaseException as exc:
                            if finalize_error is None or (
                                isinstance(finalize_error, Exception) and not isinstance(exc, Exception)
                            ):
                                finalize_error = exc
                if finalize_error is not None:
                    request_error = finalize_error
                    raise finalize_error
            finally:
                holder = cast("_RequestResourceHolder | None", scope_state.pop(_REQUEST_LEASE_KEY, None))
                state_cleanup_error = await self._cleanup_request_state(
                    scope_state, has_holder=holder is not None, has_error=request_error is not None
                )
                if state_cleanup_error is not None:
                    if request_error is None:
                        active_error = state_cleanup_error
                    elif isinstance(request_error, Exception) and not isinstance(state_cleanup_error, Exception):
                        active_error = state_cleanup_error
                        raise state_cleanup_error
        except BaseException as exc:
            active_error = exc

        if holder is not None and holder.has_resources:
            await shield_cleanup(holder.aclose(active_error))
        elif active_error is not None:
            raise active_error

    async def _cleanup_request_state(
        self, scope_state: dict[str, Any], *, has_holder: bool, has_error: bool
    ) -> BaseException | None:
        cleanup_error: BaseException | None = None
        for state, resource_keys in self._state_entries:
            scope_state.pop(state.response_completion_key, None)
            if not has_holder:
                continue
            deferred = scope_state.get(state.deferred_session_key)
            if deferred is not None:
                try:
                    await self._close_deferred_session(deferred, error=has_error)
                except BaseException as exc:
                    cleanup_error = self._select_cleanup_error(cleanup_error, exc)
                finally:
                    scope_state.pop(state.deferred_session_key, None)
            for resource_key, deferred_key in resource_keys:
                deferred_resource = scope_state.get(deferred_key)
                if deferred_resource is not None:
                    try:
                        await self._close_deferred_session(deferred_resource, error=has_error)
                    except BaseException as exc:
                        cleanup_error = self._select_cleanup_error(cleanup_error, exc)
                scope_state.pop(resource_key, None)
                scope_state.pop(deferred_key, None)
        return cleanup_error

    @staticmethod
    def _select_cleanup_error(current: BaseException | None, candidate: BaseException) -> BaseException:
        if current is None or (isinstance(current, Exception) and not isinstance(candidate, Exception)):
            return candidate
        return current

    async def _finalize(self, scope_state: dict[str, Any], state: "SQLSpecConfigState", commit: bool) -> None:
        should_commit = commit and state.commit_mode != "manual"
        primary_error: BaseException | None = None
        connection = scope_state.get(state.connection_key)
        try:
            if connection is not None:
                if should_commit:
                    try:
                        await _finalize_request_transaction(scope_state, state, connection, commit=True)
                    except BaseException:
                        with suppress(Exception):
                            await _finalize_request_transaction(scope_state, state, connection, commit=False)
                        raise
                else:
                    await _finalize_request_transaction(scope_state, state, connection, commit=False)
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            if state.routing_session_key is not None:
                facade = scope_state.get(state.routing_session_key)
                if facade is not None and facade.pinned_to_primary:
                    if should_commit and primary_error is None:
                        try:
                            if state.is_async:
                                await facade.commit()
                            else:
                                facade.commit()
                        except BaseException:
                            with suppress(Exception):
                                if state.is_async:
                                    await facade.rollback()
                                else:
                                    facade.rollback()
                            raise
                    else:
                        try:
                            if state.is_async:
                                await facade.rollback()
                            else:
                                facade.rollback()
                        except BaseException:
                            if primary_error is None:
                                raise


class CorrelationMiddleware:
    """Middleware for correlation ID extraction and propagation.

    Extracts correlation IDs from request headers (or generates new ones)
    and propagates them through the request lifecycle via CorrelationContext.

    The middleware:
        1. Extracts correlation ID from configurable headers
        2. Sets it in the CorrelationContext for async/sync access
        3. Stores it in request.state.correlation_id
        4. Adds X-Correlation-ID header to the response
        5. Cleans up the context on request completion
    """

    __slots__ = ("_extractor", "_header_bytes", "_header_lengths", "app")

    def __init__(
        self,
        app: Any,
        *,
        primary_header: str = "x-request-id",
        additional_headers: tuple[str, ...] | None = None,
        auto_trace_headers: bool = True,
        max_length: int = 128,
    ) -> None:
        """Initialize correlation middleware.

        Args:
            app: Starlette application instance.
            primary_header: The primary header to check first. Defaults to "x-request-id".
            additional_headers: Additional headers to check after the primary header.
            auto_trace_headers: If True, include standard trace context headers as fallbacks.
            max_length: Maximum length for correlation IDs. Defaults to 128.
        """
        self.app = app
        self._extractor = CorrelationExtractor(
            primary_header=primary_header,
            additional_headers=additional_headers,
            auto_trace_headers=auto_trace_headers,
            max_length=max_length,
        )
        self._header_bytes: dict[bytes, str] = {header.encode("latin-1"): header for header in self._extractor.headers}
        self._header_lengths: frozenset[int] = frozenset(len(raw_header) for raw_header in self._header_bytes)

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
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
        correlation_id = (
            self._extractor.extract(matched_headers.get) if matched_headers else CorrelationContext.generate()
        )
        previous = CorrelationContext.get()
        CorrelationContext.set(correlation_id)
        scope_state = _scope_state_dict(scope)
        scope_state["correlation_id"] = correlation_id
        encoded_correlation_id = correlation_id.encode("latin-1")

        async def tracked_send(message: "Message") -> None:
            if message["type"] == "http.response.start":
                raw_resp_headers = message.get("headers")
                if raw_resp_headers is None:
                    message["headers"] = [(_CORRELATION_HEADER_BYTES, encoded_correlation_id)]
                else:
                    headers_list = raw_resp_headers if isinstance(raw_resp_headers, list) else list(raw_resp_headers)
                    replaced = False
                    write_idx = 0
                    for idx, (header_key, header_val) in enumerate(headers_list):
                        if len(header_key) == _CORRELATION_HEADER_LEN and (
                            header_key == _CORRELATION_HEADER_BYTES or header_key.lower() == _CORRELATION_HEADER_BYTES
                        ):
                            if not replaced:
                                headers_list[write_idx] = (_CORRELATION_HEADER_BYTES, encoded_correlation_id)
                                write_idx += 1
                                replaced = True
                        else:
                            if write_idx != idx:
                                headers_list[write_idx] = (header_key, header_val)
                            write_idx += 1
                    if replaced:
                        del headers_list[write_idx:]
                    else:
                        headers_list.append((_CORRELATION_HEADER_BYTES, encoded_correlation_id))
                    if headers_list is not raw_resp_headers:
                        message["headers"] = headers_list
            await send(message)

        try:
            await self.app(scope, receive, tracked_send)
        finally:
            CorrelationContext.set(previous)
            scope_state.pop("correlation_id", None)

    async def dispatch(self, request: "Request", call_next: Any) -> "Response":
        """Extract correlation ID and propagate through request lifecycle.

        Args:
            request: Incoming HTTP request.
            call_next: Next middleware or route handler.

        Returns:
            HTTP response with X-Correlation-ID header.
        """
        correlation_id = self._extractor.extract(request.headers.get)
        previous_id = CorrelationContext.get()

        CorrelationContext.set(correlation_id)
        set_state_value(request.state, "correlation_id", correlation_id)

        try:
            response: Response = await call_next(request)
            response.headers["X-Correlation-ID"] = correlation_id
            return response
        finally:
            CorrelationContext.set(previous_id)
            pop_state_value(request.state, "correlation_id")


class SQLCommenterMiddleware:
    """Middleware that populates SQLCommenterContext with request attributes.

    Extracts route and endpoint information from the Starlette/FastAPI request
    and sets them in :class:`~sqlspec.core.sqlcommenter.SQLCommenterContext`
    for the duration of the request.
    """

    __slots__ = ("_framework", "app")

    def __init__(self, app: Any, *, framework: str = "starlette") -> None:
        """Initialize SQLCommenter middleware.

        Args:
            app: Starlette application instance.
            framework: Framework name to include in attributes.
        """
        self.app = app
        self._framework = framework

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        attrs = _DynamicSQLCommenterAttrs(scope, scope.get("path", ""), self._framework)
        previous = SQLCommenterContext.get()
        SQLCommenterContext.set(attrs)
        try:
            await self.app(scope, receive, send)
        finally:
            SQLCommenterContext.set(previous)

    async def dispatch(self, request: "Request", call_next: Any) -> "Response":
        """Extract request context and set SQLCommenter attributes.

        Args:
            request: Incoming HTTP request.
            call_next: Next middleware or route handler.

        Returns:
            HTTP response.
        """
        attrs = _DynamicSQLCommenterAttrs(request.scope, request.url.path, self._framework)
        previous = SQLCommenterContext.get()
        SQLCommenterContext.set(attrs)
        try:
            response: Response = await call_next(request)
            return response
        finally:
            SQLCommenterContext.set(previous)


class SQLSpecTenantRequestMiddleware:
    """Bind one lazy tenant resolver for each HTTP or WebSocket request.

    The plugin installs this middleware only when a configuration enables ``tenant_strategy``.
    Request start costs one context variable assignment; the route bypass marker, the request
    receipt, and the configuration's ``tenant_extractor`` run only when a lease, session, or
    ``TenantContext`` first needs the tenant. Pending resolutions finish before the final response
    message, and the binding is reset when the ASGI call returns.
    """

    __slots__ = ("_default_state", "_keys", "_states", "app")

    def __init__(self, app: "ASGIApp", config_states: "Sequence[SQLSpecConfigState]") -> None:
        """Configure the tenant-enabled configuration states.

        Args:
            app: Downstream ASGI application.
            config_states: Registered configuration states.
        """
        self.app = app
        tenant_states = [state for state in config_states if state.has_tenant_strategy]
        self._states = {id(state.config): state for state in tenant_states}
        self._keys = tuple(state.config for state in tenant_states)
        self._default_state = tenant_states[0] if tenant_states else None

    @staticmethod
    def _reject_missing_tenant(scope: "Scope") -> NoReturn:
        """Raise the Starlette response for a request without an authorized tenant."""
        from starlette.exceptions import HTTPException, WebSocketException

        user = scope.get("user")
        authenticated = user is not None and bool(getattr(user, "is_authenticated", True))
        if scope.get("type") == "websocket":
            if authenticated:
                raise WebSocketException(code=4003, reason="An authorized tenant is required")
            raise WebSocketException(code=4001, reason="Authentication required")
        if authenticated:
            raise HTTPException(status_code=403, detail="An authorized tenant is required")
        raise HTTPException(status_code=401, detail="Authentication required")

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        """Bind the lazy resolver for the downstream call and restore the caller afterwards."""
        if scope["type"] not in _ASGI_SCOPE_TYPES or self._default_state is None:
            await self.app(scope, receive, send)
            return
        binding = TenantRequestBinding(
            lambda key: self._resolve(scope, key),
            keys=self._keys,
            ambient=TenantContext.current_binding(),
            missing=lambda _key: self._reject_missing_tenant(scope),
        )
        token = TenantContext.bind_request(binding)
        try:
            if scope["type"] == "http":

                async def frozen_send(message: "Message") -> None:
                    if _completes_response(message):
                        await binding.freeze_async()
                    await send(message)

                await self.app(scope, receive, frozen_send)
            else:
                await self.app(scope, receive, send)
        finally:
            TenantContext.reset(token)

    def _resolve(self, scope: "Scope", key: Any) -> Any:
        state = self._states.get(id(key), self._default_state)
        if is_tenant_bypass_route(scope.get("endpoint")) or is_tenant_bypass_route(scope.get("route")):
            return TenantContextPayload.bypass()
        if state is None:
            return None
        receipt = get_scope_tenant(scope, state)
        if receipt is not None:
            return receipt
        if state.tenant_extractor is not None:
            return state.tenant_extractor(scope)
        return None


async def ensure_request_connection_async(request: "Request", config_state: "SQLSpecConfigState") -> Any:
    """Acquire the deferred request connection asynchronously if not yet checked out."""
    state_data = _request_state_dict(request.state)
    if config_state.connection_key in state_data:
        return state_data[config_state.connection_key]
    holder = _ensure_request_holder(state_data)
    if holder is None:
        return get_state_value(request.state, config_state.connection_key)
    return await holder.get_connection_slot(request, config_state).acquire_async()


def ensure_request_connection_sync(request: "Request", config_state: "SQLSpecConfigState") -> Any:
    """Acquire the deferred request connection synchronously on first access.

    Raises:
        ImproperConfigurationError: The configuration is asynchronous and its connection is not open.
    """
    state_data = _request_state_dict(request.state)
    if config_state.connection_key in state_data:
        return state_data[config_state.connection_key]
    holder = _ensure_request_holder(state_data)
    if holder is None:
        return get_state_value(request.state, config_state.connection_key)
    return holder.get_connection_slot(request, config_state).acquire_sync()


def create_deferred_request_session(request: "Request", config_state: "SQLSpecConfigState") -> DeferredAsyncSession:
    """Return a session that opens the asynchronous request connection on its first awaited call.

    Args:
        request: Starlette request instance.
        config_state: Configuration state for an asynchronous configuration.

    Returns:
        A deferred session bound to the request's pending connection.
    """
    state_data = _request_state_dict(request.state)
    holder = _ensure_request_holder(state_data)
    if holder is None:
        get_state_value(request.state, config_state.connection_key)

    async def open_session() -> Any:
        await ensure_request_connection_async(request, config_state)
        return await get_or_create_db_session_async(request, config_state)

    def current_session() -> Any:
        if has_state_value(request.state, config_state.connection_key):
            return _get_connected_db_session(request, config_state)
        return None

    return DeferredAsyncSession(
        config_state.config, open_session, current_session, "await plugin.get_session_async(request)"
    )


def get_request_resource(request: "Request", config_state: "SQLSpecConfigState", key: str, kind: str) -> Any:
    """Return a lazy read or routing resource owned by the request lease stack."""
    state_data = _request_state_dict(request.state)
    current = state_data.get(key)
    if current is not None:
        return current
    holder = _ensure_request_holder(state_data)
    if holder is None:
        msg = "Request lease middleware is required before accessing database resources"
        raise ImproperConfigurationError(msg)
    if config_state.is_async:
        if kind == "connection":
            raise_async_connection_required("await plugin.get_replica_connection_async(request)")
        deferred_key = f"{key}_deferred"
        current = state_data.get(deferred_key)
        if current is None:
            accessor = (
                "await plugin.get_db_routing_session_async(request)"
                if kind == "routing"
                else "await plugin.get_db_replica_session_async(request)"
            )
            current = DeferredAsyncSession(
                config_state.config,
                lambda: get_request_resource_async(request, config_state, key, kind),
                lambda: get_state_value(request.state, key, None),
                accessor,
                target_type=AsyncRoutingSession if kind == "routing" else None,
            )
            state_data[deferred_key] = current
        return current
    slot = holder.get_resource_slot(config_state, key, kind)
    current = slot.acquire_sync()
    state_data[key] = current
    return current


async def get_request_resource_async(
    request: "Request", config_state: "SQLSpecConfigState", key: str, kind: str
) -> Any:
    """Acquire one request-owned resource under its per-slot asynchronous lock."""
    state_data = _request_state_dict(request.state)
    current = state_data.get(key)
    if current is not None:
        return current
    holder = _ensure_request_holder(state_data)
    if holder is None:
        msg = "Request lease middleware is required before accessing database resources"
        raise ImproperConfigurationError(msg)
    return await holder.get_resource_slot(config_state, key, kind).acquire_async(request)


class _RequestResourceHolder:
    """Lazy per-request owner for async and sync exit stacks and resource slots."""

    __slots__ = ("_connection_slots", "_exit_stack", "_resource_slots", "_sync_stack")

    def __init__(self) -> None:
        self._exit_stack: AsyncExitStack | None = None
        self._sync_stack: ExitStack | None = None
        self._connection_slots: dict[str, _DeferredConnectionSlot] | None = None
        self._resource_slots: dict[str, _RequestResourceSlot] | None = None

    @property
    def has_resources(self) -> bool:
        return self._exit_stack is not None or self._sync_stack is not None

    def get_connection_slot(self, request: "Request", config_state: "SQLSpecConfigState") -> "_DeferredConnectionSlot":
        slots = self._connection_slots
        if slots is None:
            slots = {}
            self._connection_slots = slots
        slot = slots.get(config_state.connection_key)
        if slot is None:
            slot = _DeferredConnectionSlot(self, request, config_state)
            slots[config_state.connection_key] = slot
        return slot

    def get_resource_slot(self, config_state: "SQLSpecConfigState", key: str, kind: str) -> "_RequestResourceSlot":
        slots = self._resource_slots
        if slots is None:
            slots = {}
            self._resource_slots = slots
        slot = slots.get(key)
        if slot is None:
            slot = _RequestResourceSlot(self, config_state, key, kind)
            slots[key] = slot
        return slot

    def ensure_async_stack(self) -> AsyncExitStack:
        if self._exit_stack is None:
            self._exit_stack = AsyncExitStack()
        return self._exit_stack

    def ensure_sync_stack(self) -> ExitStack:
        if self._sync_stack is None:
            self._sync_stack = ExitStack()
        return self._sync_stack

    async def aclose(self, error: BaseException | None) -> None:
        if self._sync_stack is not None:
            try:
                if error is None:
                    self._sync_stack.__exit__(None, None, None)
                elif self._sync_stack.__exit__(type(error), error, error.__traceback__):
                    error = None
            except BaseException as sync_error:
                error = sync_error
        if self._exit_stack is not None:
            if error is None:
                await self._exit_stack.__aexit__(None, None, None)
                return
            if not await self._exit_stack.__aexit__(type(error), error, error.__traceback__):
                raise error
            return
        if error is not None:
            raise error


class _DeferredConnectionSlot:
    """Deferred request-scoped connection slot checked out on first access."""

    __slots__ = ("_holder", "_lock", "config_state", "request")

    def __init__(self, holder: _RequestResourceHolder, request: "Request", config_state: "SQLSpecConfigState") -> None:
        self._holder = holder
        self._lock: asyncio.Lock | None = None
        self.request = request
        self.config_state = config_state

    async def acquire_async(self) -> Any:
        async with self._get_lock():
            if has_state_value(self.request.state, self.config_state.connection_key):
                return get_state_value(self.request.state, self.config_state.connection_key)
            return await self._holder.ensure_async_stack().enter_async_context(self._open_config_connection())

    def acquire_sync(self) -> Any:
        config_state = self.config_state
        config = config_state.config
        if config_state.is_async:
            raise_async_connection_required("await plugin.get_connection_async(request)")

        request = self.request
        captured_payload = TenantContext.require(config) if config_state.has_tenant_strategy else None
        provided: Any = None
        if config.supports_connection_pooling:
            provided = config.provide_connection(get_state_value(request.app.state, config_state.pool_key))
        elif config_state.has_tenant_strategy:
            provided = config.provide_connection()
        if provided is not None:
            cm = cast("AbstractContextManager[Any]", provided)
            with TenantContext.bind(captured_payload):
                connection: Any = cm.__enter__()
            set_state_value(request.state, config_state.connection_key, connection)

            async def _exit_sync_cm(exc_type: Any, exc: Any, tb: Any) -> bool:
                try:
                    await self._clear_published_connection(error=exc is not None)
                except BaseException:
                    with TenantContext.bind(captured_payload):
                        cm.__exit__(exc_type, exc, tb)
                    raise
                with TenantContext.bind(captured_payload):
                    return bool(cm.__exit__(exc_type, exc, tb))

            self._holder.ensure_async_stack().push_async_exit(_exit_sync_cm)
        else:
            with TenantContext.bind(captured_payload):
                connection = config.create_connection()
            set_state_value(request.state, config_state.connection_key, connection)

            async def _close_sync_conn(_exc_type: Any, _exc: Any, _tb: Any) -> bool:
                try:
                    await self._clear_published_connection(error=_exc is not None)
                finally:
                    with TenantContext.bind(captured_payload):
                        connection.close()
                return False

            self._holder.ensure_async_stack().push_async_exit(_close_sync_conn)

        return connection

    def _get_lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    async def _clear_published_connection(self, *, error: bool | None = None) -> None:
        request = self.request
        config_state = self.config_state
        session = get_state_value(request.state, config_state.session_instance_key, None)
        stream_owner = (
            session if session is not None else get_state_value(request.state, config_state.deferred_session_key, None)
        )
        has_error = sys.exc_info()[1] is not None if error is None else error
        try:
            try:
                if session is not None:
                    runtime = getattr(session, "observability", None)
                    if runtime is not None and not runtime.is_idle:
                        await runtime.emit_session_end_async(session)
            finally:
                try:
                    if stream_owner is not None:
                        close_streams = getattr(stream_owner, "_close_open_streams", None)
                        if close_streams is not None:
                            if config_state.is_async or isinstance(stream_owner, DeferredAsyncSession):
                                await close_streams(error=has_error)
                            else:
                                close_streams(error=has_error)
                finally:
                    if session is not None:
                        session._mark_closed()
        finally:
            pop_state_value(request.state, config_state.session_instance_key)
            deferred: DeferredAsyncSession | None = pop_state_value(request.state, config_state.deferred_session_key)
            pop_state_value(request.state, config_state.connection_key)
            if deferred is not None:
                deferred._mark_closed()

    @asynccontextmanager
    async def _published_connection(self, connection: Any) -> "AsyncGenerator[None]":
        set_state_value(self.request.state, self.config_state.connection_key, connection)
        try:
            yield
        finally:
            await self._clear_published_connection()

    @asynccontextmanager
    async def _open_config_connection(self) -> "AsyncGenerator[Any]":
        config_state = self.config_state
        config = config_state.config
        request = self.request
        captured_payload = await TenantContext.require_async(config) if config_state.has_tenant_strategy else None
        provided: Any = None
        if config.supports_connection_pooling:
            provided = config.provide_connection(get_state_value(request.app.state, config_state.pool_key))
        elif config_state.has_tenant_strategy:
            provided = config.provide_connection()

        if provided is not None:
            is_sync_cm = not config_state.is_async and isinstance(provided, AbstractContextManager)
            cm = cast("Any", provided)
            with TenantContext.bind(captured_payload):
                connection = cm.__enter__() if is_sync_cm else await cm.__aenter__()
            try:
                async with self._published_connection(connection):
                    yield connection
            except BaseException as exc:
                with TenantContext.bind(captured_payload):
                    if is_sync_cm:
                        suppressed = cm.__exit__(type(exc), exc, exc.__traceback__)
                    else:
                        suppressed = await cm.__aexit__(type(exc), exc, exc.__traceback__)
                if not suppressed:
                    raise
            else:
                with TenantContext.bind(captured_payload):
                    if is_sync_cm:
                        cm.__exit__(None, None, None)
                    else:
                        await cm.__aexit__(None, None, None)
            return

        if config_state.is_async:
            connection = await cast("Any", config.create_connection())
        else:
            connection = cast("Any", config.create_connection())
        try:
            async with self._published_connection(connection):
                yield connection
        finally:
            if config_state.is_async:
                await connection.close()
            else:
                connection.close()


class _ResponseCompletion:
    """Downstream response completion flag shared through request state."""

    __slots__ = ("complete",)

    def __init__(self) -> None:
        self.complete = False


class _RequestResourceSlot:
    """Lazy per-request slot for replica or routing database resources."""

    __slots__ = ("_holder", "_lock", "config_state", "key", "kind")

    def __init__(self, holder: _RequestResourceHolder, config_state: "SQLSpecConfigState", key: str, kind: str) -> None:
        self._holder = holder
        self._lock: asyncio.Lock | None = None
        self.config_state = config_state
        self.key = key
        self.kind = kind

    @staticmethod
    def slot_key(resource_key: str) -> str:
        return f"_sqlspec_resource_{resource_key}"

    def acquire_sync(self) -> Any:
        return self._holder.ensure_sync_stack().enter_context(self._captured_sync_resource())

    async def acquire_async(self, request: "Request") -> Any:
        async with self._get_lock():
            current = get_state_value(request.state, self.key, None)
            if current is None:
                current = await self._holder.ensure_async_stack().enter_async_context(self._captured_async_resource())
                set_state_value(request.state, self.key, current)
            return current

    def _get_lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    def _resource_context(self) -> Any:
        config = self.config_state.config
        if self.kind == "routing":
            return config.provide_routing_session()
        if self.kind == "session":
            return config.provide_replica_session()
        return config.provide_replica_connection()

    @contextmanager
    def _captured_sync_resource(self) -> "Generator[Any]":
        config = self.config_state.config
        captured_payload = TenantContext.require(config) if self.config_state.has_tenant_strategy else None
        with TenantContext.bind(captured_payload):
            context = self._resource_context()
            value = context.__enter__()
        try:
            yield value
        except BaseException as error:
            with TenantContext.bind(captured_payload):
                suppressed = context.__exit__(type(error), error, error.__traceback__)
            if not suppressed:
                raise
        else:
            with TenantContext.bind(captured_payload):
                context.__exit__(None, None, None)

    @asynccontextmanager
    async def _captured_async_resource(self) -> "AsyncGenerator[Any]":
        config_state = self.config_state
        config = config_state.config
        captured_payload = await TenantContext.require_async(config) if config_state.has_tenant_strategy else None
        with TenantContext.bind(captured_payload):
            raw_context = self._resource_context()
            is_sync_cm = not config_state.is_async and isinstance(raw_context, AbstractContextManager)
            context = cast("Any", raw_context)
            value = context.__enter__() if is_sync_cm else await context.__aenter__()
        try:
            yield value
        except BaseException as error:
            with TenantContext.bind(captured_payload):
                if is_sync_cm:
                    suppressed = context.__exit__(type(error), error, error.__traceback__)
                else:
                    suppressed = await context.__aexit__(type(error), error, error.__traceback__)
            if not suppressed:
                raise
        else:
            with TenantContext.bind(captured_payload):
                if is_sync_cm:
                    context.__exit__(None, None, None)
                else:
                    await context.__aexit__(None, None, None)


def _response_completion_key(connection_key: str) -> str:
    return f"sqlspec_response_owner_{connection_key}"


def _completes_response(message: "Message") -> bool:
    return message["type"] == "http.response.pathsend" or (
        message["type"] == "http.response.body" and not message.get("more_body", False)
    )


async def _finalize_request_transaction(
    request_or_state: Any, config_state: "SQLSpecConfigState", connection: Any, *, commit: bool
) -> None:
    """Finalize the injected driver transaction, falling back to the connection."""
    session = (
        request_or_state.get(config_state.session_instance_key)
        if isinstance(request_or_state, dict)
        else get_state_value(request_or_state.state, config_state.session_instance_key, None)
    )
    if (
        config_state.auto_begin_on_write
        and session is not None
        and getattr(session, "_auto_begin_on_write", False) is True
        and not session._connection_in_transaction()
    ):
        return
    operation = "commit" if commit else "rollback"
    target = session if session is not None and hasattr(session, operation) else connection
    callback = getattr(target, operation, None)
    if callback is not None:
        if config_state.is_async:
            await callback()
        else:
            result = callback()
            if inspect.isawaitable(result):
                await result


class _DynamicSQLCommenterAttrs(Mapping[str, str]):
    """Mapping view that resolves ``scope['endpoint']`` dynamically after routing completes."""

    __slots__ = ("_framework", "_route", "_scope")

    def __init__(self, scope: "Scope", route: str, framework: str) -> None:
        self._scope = scope
        self._route = route
        self._framework = framework

    def __getitem__(self, key: str) -> str:
        return self._snapshot()[key]

    def __iter__(self) -> "Iterator[str]":
        return iter(self._snapshot())

    def __len__(self) -> int:
        return len(self._snapshot())

    def keys(self) -> Any:
        return self._snapshot().keys()

    def items(self) -> Any:
        return self._snapshot().items()

    def values(self) -> Any:
        return self._snapshot().values()

    def get(self, key: str, default: Any = None) -> Any:
        return self._snapshot().get(key, default)

    def _snapshot(self) -> dict[str, str]:
        attrs: dict[str, str] = {"route": self._route, "framework": self._framework}
        endpoint = self._scope.get("endpoint")
        if has_name(endpoint):
            attrs["action"] = endpoint.__name__
        return attrs


def _scope_state_dict(scope: "Scope") -> dict[str, Any]:
    """Return the mutable backing dictionary for an ASGI scope's Starlette state."""
    raw_state = scope.get("state")
    if raw_state is None:
        state_data: dict[str, Any] = {}
        scope["state"] = state_data
        return state_data
    if isinstance(raw_state, dict):
        return raw_state
    try:
        return cast("dict[str, Any]", object.__getattribute__(raw_state, "_state"))
    except AttributeError:
        return cast("dict[str, Any]", raw_state.__dict__)


def _request_state_dict(state: Any) -> dict[str, Any]:
    """Return the underlying dictionary for a Starlette ``request.state`` instance."""
    try:
        return cast("dict[str, Any]", object.__getattribute__(state, "_state"))
    except AttributeError:
        return cast("dict[str, Any]", state.__dict__)


def _ensure_request_holder(state_data: dict[str, Any]) -> "_RequestResourceHolder | None":
    """Lazily instantiate the per-request resource holder when transaction middleware is active."""
    if _REQUEST_LEASE_KEY not in state_data:
        return None
    holder = cast("_RequestResourceHolder | None", state_data[_REQUEST_LEASE_KEY])
    if holder is None:
        holder = _RequestResourceHolder()
        state_data[_REQUEST_LEASE_KEY] = holder
    return holder
