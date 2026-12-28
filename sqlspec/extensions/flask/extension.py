"""Flask extension for SQLSpec database integration."""

import atexit
import inspect
import logging
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, cast, overload

from sqlspec.base import SQLSpec, coerce_sqlspec
from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import has_tenant_strategy, resolve_plugin_config, resolve_plugin_state
from sqlspec.extensions.flask._portal import PortalSession, call_portal_with_context
from sqlspec.extensions.flask._state import FlaskConfigState
from sqlspec.extensions.flask._utils import get_or_create_db_session, get_request_tenant, set_request_tenant
from sqlspec.utils.config_tools import normalize_extension_status_codes, resolve_extension_commit_mode
from sqlspec.utils.correlation import CorrelationContext, CorrelationExtractor
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.portal import PortalProvider
from sqlspec.utils.routing import RoutingContext, RoutingContextPayload, RoutingEntry, apply_request_routing_hints
from sqlspec.utils.tenant import (
    TenantContext,
    TenantContextPayload,
    TenantRequestBinding,
    coerce_tenant_payload,
    is_tenant_bypass_route,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping, Sequence
    from uuid import UUID

    from flask import Flask, Response

    from sqlspec.config import AsyncConfigT, DatabaseConfigProtocol, NoPoolSyncConfig, SyncConfigT, SyncDatabaseConfig
    from sqlspec.loader import SQLFileLoader
    from sqlspec.protocols import DictProtocol

__all__ = ("SQLSpecPlugin",)

logger = get_logger("sqlspec.extensions.flask")

DEFAULT_COMMIT_MODE: Literal["autocommit"] = "autocommit"
DEFAULT_SESSION_KEY = "db_session"
_ROUTING_SCOPE_KEY: Final = "sqlspec_routing_token"
_RESOURCE_CONTEXTS_KEY: Final = "sqlspec_read_routing_contexts"
_TENANT_SCOPE_KEY: Final = "sqlspec_tenant_token"
_TENANT_BINDING_KEY: Final = "sqlspec_tenant_binding"
_PREV_CORRELATION_KEY: Final = "_sqlspec_previous_correlation_id"
_PREV_SQLCOMMENTER_KEY: Final = "_sqlspec_previous_sqlcommenter"
_STREAM_FINALIZER_KEY: Final = "_sqlspec_stream_finalizer"
_FLASK_PROXIES: tuple[Any, Any, Any] | None = None


class SQLSpecPlugin:
    """Flask extension for SQLSpec database integration.

    Provides request-scoped session management, automatic transaction handling,
    and async adapter support via portal pattern.
    """

    def __init__(
        self,
        sqlspec: "SQLSpec | DatabaseConfigProtocol[Any, Any, Any] | Sequence[DatabaseConfigProtocol[Any, Any, Any]]",
        app: "Flask | None" = None,
        *,
        loader: "SQLFileLoader | None" = None,
    ) -> None:
        """Initialize Flask extension with a SQLSpec registry or database configuration(s).

        Args:
            sqlspec: SQLSpec registry, a single database configuration, or a
                sequence of database configurations.
            app: Optional Flask application to initialize immediately.
            loader: Optional SQL file loader attached to the registry.
        """
        self._sqlspec = coerce_sqlspec(sqlspec, loader=loader)
        self._config_states: list[FlaskConfigState] = []
        self._tenant_states: dict[int, FlaskConfigState] | None = None
        self._portal: PortalProvider | None = None
        self._has_async_configs = False
        self._cleanup_registered = False
        self._shutdown_complete = False
        self._enable_correlation = False
        self._enable_sqlcommenter = False
        self._extractor: CorrelationExtractor | None = None

        for cfg in self._sqlspec.configs.values():
            state = self._config_state(cfg)
            self._config_states.append(state)

            if state.is_async:
                self._has_async_configs = True

            if state.enable_correlation_middleware and not self._enable_correlation:
                self._enable_correlation = True
                self._extractor = CorrelationExtractor(
                    primary_header=state.correlation_header,
                    additional_headers=state.correlation_headers,
                    auto_trace_headers=state.auto_trace_headers,
                )
            if (
                state.enable_sqlcommenter_middleware
                and state.config.statement_config.enable_sqlcommenter
                and not self._enable_sqlcommenter
            ):
                self._enable_sqlcommenter = True

        self._routing_states: tuple[FlaskConfigState, ...] = ()
        self._tenant_configs: tuple[DatabaseConfigProtocol[Any, Any, Any], ...] = ()
        self._di_states: tuple[FlaskConfigState, ...] = ()
        self._routing_session_states: tuple[FlaskConfigState, ...] = ()
        self._db_g_keys: frozenset[str] = frozenset()
        self._refresh_precomputed_states()

        if app is not None:
            self.init_app(app)

    @property
    def sqlspec(self) -> SQLSpec:
        """Return the underlying SQLSpec registry."""
        return self._sqlspec

    @property
    def config(self) -> "list[DatabaseConfigProtocol[Any, Any, Any]]":
        """Return the registered database configurations."""
        return [state.config for state in self._config_states]

    def init_app(self, app: "Flask") -> None:
        """Initialize Flask application with SQLSpec.

        Validates configuration, creates portal if needed, creates pools,
        and registers hooks.

        Args:
            app: Flask application to initialize.

        Raises:
            ImproperConfigurationError: If extension already registered or keys not unique.
        """
        if "sqlspec" in app.extensions:
            msg = "SQLSpec extension already registered on this Flask application"
            raise ImproperConfigurationError(msg)

        self._ensure_unique_keys()
        self._refresh_precomputed_states()

        if self._has_async_configs:
            self._portal = PortalProvider()
            self._portal.start()
            log_with_context(logger, logging.DEBUG, "extension.init", framework="flask", stage="portal_started")

        opened_states: list[FlaskConfigState] = []
        pools: dict[str, Any] = {}
        try:
            for config_state in self._config_states:
                if config_state.config.supports_connection_pooling:
                    if config_state.is_async:
                        pool = self._call_portal(config_state, config_state.config.create_pool)
                    else:
                        pool = config_state.config.create_pool()
                    opened_states.append(config_state)
                    pools[config_state.session_key] = pool
                    log_with_context(
                        logger, logging.DEBUG, "session.create", framework="flask", session_key=config_state.session_key
                    )
        except BaseException:
            for opened in reversed(opened_states):
                self._close_pool_state(opened)
            if self._portal is not None:
                try:
                    self._portal.stop()
                finally:
                    self._portal = None
            raise

        app.extensions["sqlspec"] = {"plugin": self, "pools": pools}

        if (
            self._routing_states
            or self._di_states
            or self._tenant_configs
            or self._enable_correlation
            or self._enable_sqlcommenter
        ):
            app.before_request(self._before_request_handler)
            app.after_request(self._after_request_handler)
            app.teardown_appcontext(self._teardown_appcontext_handler)
            if self._tenant_configs:
                from flask import appcontext_pushed

                appcontext_pushed.connect(self._rebind_streamed_tenant, app, weak=False)

        self._register_shutdown_hook()

        log_with_context(
            logger,
            logging.DEBUG,
            "extension.init",
            framework="flask",
            stage="configured",
            config_count=len(self._config_states),
            async_enabled=self._has_async_configs,
        )

    @overload
    def get_config(self, name: None = None) -> "DatabaseConfigProtocol[Any, Any, Any]": ...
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
    def get_config(self, name: str) -> "DatabaseConfigProtocol[Any, Any, Any]": ...
    def get_config(
        self,
        name: "str | type[DatabaseConfigProtocol[Any, Any, Any]] | DatabaseConfigProtocol[Any, Any, Any] | None" = None,
    ) -> "DatabaseConfigProtocol[Any, Any, Any]":
        """Return a registered database configuration by identifier, or the sole configuration when omitted."""
        return cast("DatabaseConfigProtocol[Any, Any, Any]", resolve_plugin_config(self._config_states, name))

    @staticmethod
    def set_request_tenant(
        tenant_id: "str | UUID | TenantContextPayload",
        *,
        variables: "Mapping[str, str] | None" = None,
        key: str | None = None,
    ) -> TenantContextPayload:
        """Store an authorized tenant receipt on ``flask.g`` for the active request."""
        return set_request_tenant(tenant_id, variables=variables, key=key)

    def get_session(self, key: Any = None) -> Any:
        """Get or create database session for current request.

        Sessions are cached per request for consistency, and the request connection
        is checked out on first access. An asynchronous configuration returns a
        blocking session whose calls run on the plugin's portal event loop, so a
        synchronous view calls ``session.select(...)`` without ``await``.

        Args:
            key: Optional session key, bind key, config type, or config instance.

        Returns:
            Database session (driver instance).
        """
        config_state = self._config_states[0] if key is None else self._config_state_by_key(key)
        self._ensure_request_connection(config_state)
        session = get_or_create_db_session(config_state, self._portal.portal if self._portal else None)
        if isinstance(session, PortalSession):
            session._routing_bind_key = config_state.config.bind_key
        return session

    def get_connection(self, key: Any = None) -> Any:
        """Get database connection for current request, acquiring deferred tenant leases on demand.

        Args:
            key: Optional session key, bind key, config type, or config instance.

        Returns:
            Raw database connection.
        """
        config_state = self._config_states[0] if key is None else self._config_state_by_key(key)
        return self._ensure_request_connection(config_state)

    def get_db_replica_session(self, key: Any = None) -> Any:
        """Return the request's replica session, bridging async drivers through the portal."""
        return self._get_read_routing_resource(key, "session")

    def get_replica_connection(self, key: Any = None) -> Any:
        """Return the request-owned raw replica connection."""
        return self._get_read_routing_resource(key, "connection")

    def get_db_routing_session(self, key: Any = None) -> Any:
        """Return the request's lazy automatic routing facade."""
        return self._get_read_routing_resource(key, "routing")

    def shutdown(self) -> None:
        """Dispose connection pools and stop async portal."""

        if self._shutdown_complete:
            return

        self._shutdown_complete = True

        for config_state in self._config_states:
            if config_state.config.supports_connection_pooling:
                self._close_pool_state(config_state)

        if self._portal is not None:
            try:
                self._portal.stop()
            except Exception as exc:
                log_with_context(
                    logger,
                    logging.ERROR,
                    "extension.init",
                    framework="flask",
                    stage="shutdown",
                    status="failed",
                    error_type=type(exc).__name__,
                )
            finally:
                self._portal = None

    def _call_portal(
        self,
        state: FlaskConfigState,
        callback: Any,
        *args: Any,
        tenant_override: TenantContextPayload | Literal["ambient"] | None = "ambient",
        **kwargs: Any,
    ) -> Any:
        if self._portal is None:
            msg = "Async database configuration requires a running portal"
            raise ImproperConfigurationError(msg)
        timeout = kwargs.pop("timeout", 300.0)

        async def invoke() -> Any:
            result = callback(*args, **kwargs)
            return await result if inspect.isawaitable(result) else result

        return call_portal_with_context(
            self._portal.portal,
            invoke,
            tenant_override=tenant_override,
            routing_bind_key=state.config.bind_key,
            timeout=timeout,
        )

    def _get_read_routing_resource(self, key: Any, kind: str) -> Any:
        g_proxy, _, _ = _get_flask_proxies()

        state = self._config_states[0] if key is None else self._config_state_by_key(key)
        resource_key = (
            state.replica_session_key
            if kind == "session"
            else state.replica_connection_key
            if kind == "connection"
            else state.routing_session_key
        )
        if resource_key is None:
            msg = "routing_session_key must be configured to use routing sessions"
            raise ImproperConfigurationError(msg)
        g_data = cast("DictProtocol", g_proxy).__dict__
        current = g_data.get(resource_key)
        if current is not None:
            return current
        captured_payload = (
            TenantContext.require(state.config) if state.has_tenant_strategy else self._current_tenant_payload()
        )
        context: Any
        with TenantContext.bind(captured_payload):
            if kind == "routing":
                context = state.config.provide_routing_session()
            elif kind == "session":
                context = state.config.provide_replica_session()
            else:
                context = state.config.provide_replica_connection()
            if state.is_async:
                if self._portal is None:
                    msg = "Async database configuration requires a running portal"
                    raise ImproperConfigurationError(msg)
                current = self._call_portal(state, context.__aenter__, tenant_override=captured_payload)
                if kind != "connection":
                    current = PortalSession(current, self._portal.portal, routing_bind_key=state.config.bind_key)
            else:
                current = context.__enter__()
        contexts = g_data.get(_RESOURCE_CONTEXTS_KEY)
        if contexts is None:
            contexts = []
            g_data[_RESOURCE_CONTEXTS_KEY] = contexts
        contexts.append((state, resource_key, context, current, captured_payload))
        g_data[resource_key] = current
        return current

    def _config_state(self, config: Any) -> FlaskConfigState:
        """Create configuration state from database config.

        Args:
            config: Database configuration instance.

        Returns:
            FlaskConfigState instance.
        """
        flask_config = config.extension_config.get("flask", {})

        session_key = flask_config.get("session_key", DEFAULT_SESSION_KEY)
        connection_key = flask_config.get("connection_key", f"sqlspec_connection_{session_key}")
        commit_mode = resolve_extension_commit_mode(config, flask_config, DEFAULT_COMMIT_MODE)
        extra_commit_statuses = normalize_extension_status_codes(flask_config.get("extra_commit_statuses"))
        extra_rollback_statuses = normalize_extension_status_codes(flask_config.get("extra_rollback_statuses"))
        disable_di = bool(flask_config.get("disable_di", False))

        enable_correlation = bool(flask_config.get("enable_correlation_middleware", True))
        correlation_header = flask_config.get("correlation_header", "x-request-id")
        correlation_headers = flask_config.get("correlation_headers")
        if correlation_headers is not None:
            correlation_headers = tuple(correlation_headers)
        auto_trace_headers = bool(flask_config.get("auto_trace_headers", True))
        enable_sqlcommenter = bool(flask_config.get("enable_sqlcommenter_middleware", True))

        is_async = isinstance(config, (AsyncDatabaseConfig, NoPoolAsyncConfig))
        if flask_config.get("tenant_extractor") is not None and not has_tenant_strategy(config):
            msg = "tenant_extractor requires driver_features['tenant_strategy'] on the same configuration"
            raise ImproperConfigurationError(msg)

        return FlaskConfigState(
            config=config,
            connection_key=connection_key,
            session_key=session_key,
            commit_mode=commit_mode,
            extra_commit_statuses=extra_commit_statuses,
            extra_rollback_statuses=extra_rollback_statuses,
            is_async=is_async,
            tenant_extractor=flask_config.get("tenant_extractor"),
            disable_di=disable_di,
            enable_correlation_middleware=enable_correlation,
            correlation_header=correlation_header,
            correlation_headers=correlation_headers,
            auto_trace_headers=auto_trace_headers,
            enable_sqlcommenter_middleware=enable_sqlcommenter,
            replica_session_key=flask_config.get(
                "replica_session_key",
                "db_replica_session" if session_key == DEFAULT_SESSION_KEY else f"{session_key}_replica",
            ),
            replica_connection_key=flask_config.get(
                "replica_connection_key",
                "db_replica_connection"
                if connection_key == f"sqlspec_connection_{DEFAULT_SESSION_KEY}"
                else f"{connection_key}_replica",
            ),
            routing_session_key=flask_config.get("routing_session_key"),
            default_routing_mode=flask_config.get("default_routing_mode", "auto"),
            enable_routing_middleware=flask_config.get("enable_routing_middleware", True),
            routing_header=flask_config.get("routing_header"),
            primary_pin_cookie=flask_config.get("primary_pin_cookie"),
            primary_pin_secret=flask_config.get("primary_pin_secret"),
        )

    def _refresh_precomputed_states(self) -> None:
        self._routing_states = tuple(state for state in self._config_states if state.uses_request_routing)
        self._tenant_configs = tuple(state.config for state in self._config_states if state.has_tenant_strategy)
        self._di_states = tuple(state for state in self._config_states if not state.disable_di)
        self._routing_session_states = tuple(
            state for state in self._config_states if state.routing_session_key is not None
        )
        db_keys: list[str] = [_RESOURCE_CONTEXTS_KEY]
        for state in self._di_states:
            db_keys.extend((
                state.connection_key,
                state.session_cache_key,
                state.connection_ctx_key,
                state.tenant_payload_key,
                state.portal_session_key,
            ))
        db_keys.extend(
            state.routing_session_key for state in self._routing_session_states if state.routing_session_key is not None
        )
        self._db_g_keys = frozenset(db_keys)

    def _ensure_unique_keys(self) -> None:
        """Validate that all state keys are unique across configs.

        Raises:
            ImproperConfigurationError: If duplicate keys found.
        """
        all_keys: set[str] = set()
        for state in self._config_states:
            keys = [
                key
                for key in (
                    state.connection_key,
                    state.session_key,
                    state.replica_connection_key,
                    state.replica_session_key,
                    state.routing_session_key,
                )
                if key is not None
            ]
            duplicates = all_keys.intersection(keys)
            if duplicates or len(keys) != len(set(keys)):
                msg = f"Duplicate state keys found: {duplicates}. Use unique session_key values."
                raise ImproperConfigurationError(msg)
            all_keys.update(keys)

    def _register_shutdown_hook(self) -> None:
        """Register shutdown hook for pool and portal cleanup."""

        if self._cleanup_registered:
            return

        atexit.register(self.shutdown)
        self._cleanup_registered = True

    def _before_request_handler(self) -> None:
        """Prepare request-scoped state before the view runs.

        Binds the lazy tenant resolver and the correlation and SQLCommenter contexts. Database
        connections are checked out on first session or connection access, not here.

        Note:
            Imports flask components dynamically at runtime to avoid hard dependency.
        """
        g_proxy, request_proxy, _ = _get_flask_proxies()

        g_data = cast("DictProtocol", g_proxy).__dict__
        req_headers: Any = None

        if self._routing_states and _ROUTING_SCOPE_KEY not in g_data:
            req_headers = request_proxy.headers
            req_cookies = request_proxy.cookies
            payload = RoutingContext.current() or RoutingContextPayload()
            for state in self._routing_states:
                if state.default_routing_mode == "primary" and payload.get(state.config.bind_key) is None:
                    payload = payload.with_entry(state.config.bind_key, RoutingEntry("primary"))
                payload = apply_request_routing_hints(
                    payload,
                    bind_key=state.config.bind_key,
                    routing_header_value=req_headers.get(state.routing_header)
                    if state.routing_header is not None
                    else None,
                    cookie_value=req_cookies.get(state.primary_pin_cookie)
                    if state.primary_pin_cookie is not None
                    else None,
                    primary_pin_cookie=state.primary_pin_cookie,
                    primary_pin_secret=state.primary_pin_secret,
                )
            g_data[_ROUTING_SCOPE_KEY] = RoutingContext.set(payload)

        if self._enable_correlation and self._extractor is not None:
            if req_headers is None:
                req_headers = request_proxy.headers
            correlation_id = self._extractor.extract(req_headers.get)
            if _PREV_CORRELATION_KEY not in g_data:
                g_data[_PREV_CORRELATION_KEY] = CorrelationContext.get()
            g_data["correlation_id"] = correlation_id
            CorrelationContext.set(correlation_id)

        if self._enable_sqlcommenter:
            attrs: dict[str, str] = {"route": request_proxy.path, "framework": "flask"}
            endpoint = request_proxy.endpoint
            if endpoint is not None:
                attrs["action"] = endpoint
            if _PREV_SQLCOMMENTER_KEY not in g_data:
                g_data[_PREV_SQLCOMMENTER_KEY] = SQLCommenterContext.get()
            SQLCommenterContext.set(attrs)

        if self._tenant_configs and _TENANT_SCOPE_KEY not in g_data:
            binding = TenantRequestBinding(
                self._resolve_route_tenant,
                keys=self._tenant_configs,
                ambient=TenantContext.current_binding(),
                missing=self._reject_missing_tenant,
            )
            g_data[_TENANT_BINDING_KEY] = binding
            g_data[_TENANT_SCOPE_KEY] = TenantContext.bind_request(binding)

    def _after_request_handler(self, response: "Response") -> "Response":
        """Handle transaction after request based on response status.

        Note:
            Imports flask components dynamically at runtime to avoid hard dependency.

        Args:
            response: Flask response object.

        Returns:
            Response object with correlation ID header if enabled.
        """
        g_proxy, _, _ = _get_flask_proxies()

        g_data = cast("DictProtocol", g_proxy).__dict__

        if _TENANT_SCOPE_KEY in g_data:
            binding = TenantContext.current_binding()
            if isinstance(binding, TenantRequestBinding):
                binding.freeze()

        if self._enable_correlation:
            correlation_id = g_data.get("correlation_id")
            if correlation_id:
                response.headers["X-Correlation-ID"] = correlation_id

        if response.is_streamed:
            if self._di_states or self._routing_session_states:
                entries, resource_contexts = self._pop_streamed_resources(g_data)
                release = _StreamedResponseFinalizer(
                    self, response.status_code, entries, resource_contexts=resource_contexts, g_data=g_data
                )
                g_data[_STREAM_FINALIZER_KEY] = release
                response.response = release.wrap_body(response.response)
                response.call_on_close(release)
            return response

        if self._db_g_keys.isdisjoint(g_data):
            return response

        primary_exc: BaseException | None = None
        for config_state in self._di_states:
            session = g_data.get(config_state.session_cache_key)
            connection = g_data.get(config_state.connection_key)

            if session is None and connection is None:
                continue

            try:
                if primary_exc is None and config_state.should_commit(response.status_code):
                    self._execute_commit(session, config_state, connection=connection)
                else:
                    self._execute_rollback(session, config_state, connection=connection)
            except BaseException as exc:
                if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                    primary_exc = exc

        for config_state in self._routing_session_states:
            routing_key = config_state.routing_session_key
            if routing_key is None:
                continue
            facade = g_data.get(routing_key)
            if facade is not None and facade.pinned_to_primary:
                try:
                    if primary_exc is None and config_state.should_commit(response.status_code):
                        self._execute_commit(facade, config_state)
                    else:
                        self._execute_rollback(facade, config_state)
                except BaseException as exc:
                    if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                        primary_exc = exc
        if primary_exc is not None:
            raise primary_exc
        return response

    def _teardown_appcontext_handler(self, _exc: "BaseException | None" = None) -> None:
        """Release request connections and always restore the caller's tenant context."""
        g_proxy, _, _ = _get_flask_proxies()

        g_data = cast("DictProtocol", g_proxy).__dict__
        try:
            self._close_request_connections(_exc, g_data)
        finally:
            if g_data:
                token = g_data.pop(_TENANT_SCOPE_KEY, None)
                if token is not None:
                    TenantContext.reset(token)
                routing_token = g_data.pop(_ROUTING_SCOPE_KEY, None)
                if routing_token is not None:
                    RoutingContext.reset(routing_token)

    def _close_request_connections(
        self, _exc: "BaseException | None" = None, g_data: "dict[str, Any] | None" = None
    ) -> None:
        """Clean up connections when request context ends.

        Rolls back uncommitted transactions when an unhandled exception occurred,
        closes all connections, cleans up g object, and clears correlation context.

        Note:
            Imports flask components dynamically at runtime to avoid hard dependency.

        Args:
            _exc: Exception that occurred (if any).
            g_data: Pre-resolved ``flask.g`` dictionary when available.
        """
        if g_data is None:
            g_proxy, _, _ = _get_flask_proxies()

            g_data = cast("DictProtocol", g_proxy).__dict__

        if self._enable_correlation:
            if _PREV_CORRELATION_KEY in g_data:
                CorrelationContext.set(g_data.pop(_PREV_CORRELATION_KEY))
            g_data.pop("correlation_id", None)

        if self._enable_sqlcommenter and _PREV_SQLCOMMENTER_KEY in g_data:
            SQLCommenterContext.set(g_data.pop(_PREV_SQLCOMMENTER_KEY))

        finalizer = g_data.get(_STREAM_FINALIZER_KEY)
        if isinstance(finalizer, _StreamedResponseFinalizer):
            if _exc is not None:
                finalizer.record_exception(_exc)
            late_entries, late_resources = self._pop_streamed_resources(g_data)
            if late_entries or late_resources:
                finalizer.attach_resources(late_entries, late_resources)
            return

        if self._db_g_keys.isdisjoint(g_data):
            return

        exc_info = (type(_exc), _exc, _exc.__traceback__) if _exc is not None else (None, None, None)

        contexts = g_data.pop(_RESOURCE_CONTEXTS_KEY, None) or []
        resource_errors: list[BaseException] = []
        for config_state, resource_key, context, resource, captured_payload in reversed(contexts):
            try:
                if resource_key == config_state.routing_session_key and _exc is not None and resource.pinned_to_primary:
                    self._execute_rollback(resource, config_state)
                if config_state.is_async:
                    self._call_portal(config_state, context.__aexit__, *exc_info, tenant_override=captured_payload)
                else:
                    with TenantContext.bind(captured_payload):
                        context.__exit__(*exc_info)
            except BaseException as error:
                resource_errors.append(error)
            finally:
                g_data.pop(resource_key, None)

        for config_state in self._di_states:
            cache_key = config_state.session_cache_key
            blocking_key = config_state.portal_session_key
            ctx_key = config_state.connection_ctx_key
            payload_key = config_state.tenant_payload_key

            session = g_data.get(cache_key)
            connection = g_data.get(config_state.connection_key)
            conn_ctx = g_data.get(ctx_key)
            has_captured_payload = payload_key in g_data
            captured_payload = g_data.pop(payload_key, None)

            if session is None and connection is None and conn_ctx is None:
                g_data.pop(blocking_key, None)
                continue

            try:
                if _exc is not None and (session is not None or connection is not None):
                    self._execute_rollback(session, config_state, connection=connection)
            finally:
                try:
                    self._release_request_connection(
                        config_state, session, connection, conn_ctx, captured_payload, has_captured_payload, exc_info
                    )
                finally:
                    g_data.pop(config_state.connection_key, None)
                    g_data.pop(ctx_key, None)
                    g_data.pop(cache_key, None)
                    g_data.pop(blocking_key, None)

        if resource_errors:
            raise resource_errors[0]

    def _close_session_streams(
        self,
        config_state: FlaskConfigState,
        session: Any,
        *,
        error: bool,
        tenant_override: "TenantContextPayload | Literal['ambient'] | None",
    ) -> None:
        """Close a request session's open row streams, on the portal loop for asynchronous sessions."""
        if config_state.is_async and not isinstance(session, PortalSession):
            self._call_portal(config_state, session._close_open_streams, error=error, tenant_override=tenant_override)
        else:
            session._close_open_streams(error=error)

    def _release_request_connection(
        self,
        config_state: FlaskConfigState,
        session: Any,
        connection: Any,
        conn_ctx: Any,
        captured_payload: "TenantContextPayload | None",
        has_captured_payload: bool,
        exc_info: "tuple[Any, Any, Any]",
    ) -> None:
        """Emit session end, close the session, and exit the request connection context."""
        try:
            if session is not None:
                try:
                    runtime = getattr(session, "observability", None)
                    if runtime is not None and not runtime.is_idle:
                        if config_state.is_async and self._portal is not None:
                            self._call_portal(
                                config_state,
                                runtime.emit_session_end_async,
                                session,
                                tenant_override=captured_payload if has_captured_payload else "ambient",
                            )
                        else:
                            runtime.emit_session_end_sync(session)
                finally:
                    try:
                        self._close_session_streams(
                            config_state,
                            session,
                            error=exc_info[1] is not None,
                            tenant_override=captured_payload if has_captured_payload else "ambient",
                        )
                    finally:
                        session._mark_closed()
        finally:
            if connection is not None or conn_ctx is not None:
                try:
                    if conn_ctx is not None:
                        if config_state.is_async:
                            self._call_portal(
                                config_state,
                                conn_ctx.__aexit__,
                                *exc_info,
                                tenant_override=captured_payload if has_captured_payload else "ambient",
                            )
                        elif has_captured_payload:
                            with TenantContext.bind(captured_payload):
                                conn_ctx.__exit__(*exc_info)
                        else:
                            conn_ctx.__exit__(*exc_info)
                    elif connection is not None:
                        if config_state.is_async:
                            self._call_portal(config_state, connection.close)
                        else:
                            connection.close()
                except Exception as exc:
                    log_with_context(
                        logger,
                        logging.ERROR,
                        "session.close",
                        framework="flask",
                        session_key=config_state.session_key,
                        operation="connection",
                        status="failed",
                        error_type=type(exc).__name__,
                    )

    def _invoke_extractor(self, config_state: FlaskConfigState, request: Any) -> TenantContextPayload | None:
        extractor = config_state.tenant_extractor
        if extractor is None:
            return None
        raw = extractor(request) if config_state.extractor_takes_request else extractor()
        if inspect.isawaitable(raw):
            close = getattr(raw, "close", None)
            if callable(close):
                close()
            msg = "Flask tenant_extractor must be a synchronous callable"
            raise ImproperConfigurationError(msg)
        return coerce_tenant_payload(raw)

    def _tenant_state_for(self, key: Any) -> Any:
        """Return the tenant-enabled state for a configuration key, built once per plugin."""
        states = self._tenant_states
        if states is None:
            tenant_states = [state for state in self._config_states if state.has_tenant_strategy]
            states = {id(state.config): state for state in tenant_states}
            states[0] = tenant_states[0]
            self._tenant_states = states
        return states.get(id(key), states[0])

    def _resolve_route_tenant(self, key: Any) -> TenantContextPayload | None:
        """Resolve the route bypass marker, request receipt, or extractor for a configuration."""
        _, request_proxy, current_app_proxy = _get_flask_proxies()

        config_state = self._tenant_state_for(key)
        endpoint = request_proxy.endpoint
        if endpoint is not None and is_tenant_bypass_route(current_app_proxy.view_functions.get(endpoint)):
            return TenantContextPayload.bypass()
        receipt = get_request_tenant(config_state)
        if receipt is not None:
            return coerce_tenant_payload(receipt)
        if config_state.tenant_extractor is not None:
            return self._invoke_extractor(config_state, request_proxy)
        return None

    def _ensure_request_connection(self, config_state: FlaskConfigState) -> Any:
        g_proxy, _, current_app_proxy = _get_flask_proxies()

        g_data = cast("DictProtocol", g_proxy).__dict__
        if config_state.disable_di or config_state.connection_key in g_data:
            return g_data.get(config_state.connection_key)
        if not config_state.has_tenant_strategy:
            return self._acquire_config_connection(current_app_proxy, g_data, config_state, None, bind_payload=False)
        payload = TenantContext.require(config_state.config)
        return self._acquire_config_connection(current_app_proxy, g_data, config_state, payload, bind_payload=True)

    def _acquire_config_connection(
        self,
        app: "Flask",
        g_data: dict[str, Any],
        config_state: FlaskConfigState,
        payload: TenantContextPayload | None,
        *,
        bind_payload: bool,
    ) -> Any:
        payload_key = config_state.tenant_payload_key
        g_data[payload_key] = payload if bind_payload else self._current_tenant_payload()
        try:
            conn_ctx: Any = None
            if config_state.config.supports_connection_pooling:
                pool = app.extensions["sqlspec"]["pools"][config_state.session_key]
                with TenantContext.bind(payload) if bind_payload else nullcontext():
                    conn_ctx = config_state.config.provide_connection(pool)
            elif config_state.has_tenant_strategy:
                with TenantContext.bind(payload) if bind_payload else nullcontext():
                    conn_ctx = config_state.config.provide_connection()

            if conn_ctx is not None:
                if config_state.is_async:
                    connection = self._call_portal(
                        config_state, conn_ctx.__aenter__, tenant_override=payload if bind_payload else "ambient"
                    )
                elif bind_payload:
                    with TenantContext.bind(payload):
                        connection = conn_ctx.__enter__()
                else:
                    connection = conn_ctx.__enter__()
                g_data[config_state.connection_ctx_key] = conn_ctx
            elif config_state.is_async:
                connection = self._call_portal(config_state, config_state.config.create_connection)
            else:
                connection = config_state.config.create_connection()
        except BaseException:
            g_data.pop(payload_key, None)
            raise

        g_data[config_state.connection_key] = connection
        return connection

    def _pop_streamed_resources(self, g_data: dict[str, Any]) -> "tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]":
        """Detach open connections, sessions, and routing contexts from ``flask.g`` for stream finalization."""
        entries: list[tuple[Any, ...]] = []
        for config_state in self._di_states:
            connection = g_data.get(config_state.connection_key)
            if connection is None:
                continue
            payload_key = config_state.tenant_payload_key
            session = g_data.pop(config_state.session_cache_key, None)
            g_data.pop(config_state.portal_session_key, None)
            g_data.pop(config_state.connection_key, None)
            conn_ctx = g_data.pop(config_state.connection_ctx_key, None)
            has_captured_payload = payload_key in g_data
            captured_payload = g_data.pop(payload_key, None)
            entries.append((config_state, session, connection, conn_ctx, captured_payload, has_captured_payload))
        raw_contexts = g_data.pop(_RESOURCE_CONTEXTS_KEY, None) or []
        resource_contexts = list(reversed(raw_contexts))
        for _, resource_key, _, _, _ in resource_contexts:
            g_data.pop(resource_key, None)
        return entries, resource_contexts

    def _config_state_by_key(self, key: Any) -> FlaskConfigState:
        """Get config state by session/connection/bind key, unique type, or instance.

        Args:
            key: Configuration identifier to look up.

        Returns:
            FlaskConfigState for the identifier.

        Raises:
            ImproperConfigurationError: If identifier is not found or ambiguous.
        """
        return cast(
            "FlaskConfigState",
            resolve_plugin_state(
                self._config_states,
                key,
                error_type=ImproperConfigurationError,
                missing_key_template="No configuration found for key: {key}",
                missing_type_template="No configuration found for type: {type_name}",
                missing_object_template="No configuration found for key: {key!r}",
            ),
        )

    def _close_pool_state(self, config_state: FlaskConfigState) -> None:
        """Close pool associated with configuration state."""

        try:
            if config_state.is_async:
                if self._portal is None:
                    log_with_context(
                        logger,
                        logging.DEBUG,
                        "session.close",
                        framework="flask",
                        session_key=config_state.session_key,
                        operation="pool",
                        status="skipped",
                        reason="portal_not_initialized",
                    )
                    return
                _ = self._call_portal(config_state, config_state.config.close_pool)
            else:
                config_state.config.close_pool()
            log_with_context(
                logger,
                logging.DEBUG,
                "session.close",
                framework="flask",
                session_key=config_state.session_key,
                operation="pool",
                status="complete",
            )
        except Exception as exc:
            log_with_context(
                logger,
                logging.ERROR,
                "session.close",
                framework="flask",
                session_key=config_state.session_key,
                operation="pool",
                status="failed",
                error_type=type(exc).__name__,
            )

    def _execute_commit(self, session: Any, config_state: FlaskConfigState, connection: Any = None) -> None:
        """Execute commit on session or connection.

        Args:
            session: Database session.
            config_state: Configuration state.
            connection: Optional raw connection when request context has already exited.
        """
        if (
            session is not None
            and getattr(session, "_auto_begin_on_write", False) is True
            and not session._connection_in_transaction()
        ):
            return
        try:
            target: Any = None
            if session is not None and hasattr(session, "commit"):
                target = session
            elif connection is not None:
                target = connection
            else:
                target = self.get_connection(config_state.session_key)
            if target is None or not hasattr(target, "commit"):
                return
            if config_state.is_async:
                self._call_portal(config_state, target.commit)
            else:
                target.commit()
        except BaseException as exc:
            log_with_context(
                logger,
                logging.ERROR,
                "session.close",
                framework="flask",
                session_key=config_state.session_key,
                operation="commit",
                status="failed",
                error_type=type(exc).__name__,
            )
            self._execute_rollback(session, config_state, connection=connection)
            raise

    def _execute_rollback(self, session: Any, config_state: FlaskConfigState, connection: Any = None) -> None:
        """Execute rollback on session or connection.

        Args:
            session: Database session.
            config_state: Configuration state.
            connection: Optional raw connection when request context has already exited.
        """
        if (
            session is not None
            and getattr(session, "_auto_begin_on_write", False) is True
            and not session._connection_in_transaction()
        ):
            return
        try:
            target: Any = None
            if session is not None and hasattr(session, "rollback"):
                target = session
            elif connection is not None:
                target = connection
            else:
                target = self.get_connection(config_state.session_key)
            if target is None or not hasattr(target, "rollback"):
                return
            if config_state.is_async:
                self._call_portal(config_state, target.rollback)
            else:
                target.rollback()
        except Exception as exc:
            log_with_context(
                logger,
                logging.DEBUG,
                "session.close",
                framework="flask",
                session_key=config_state.session_key,
                operation="rollback",
                status="failed",
                error_type=type(exc).__name__,
            )

    @staticmethod
    def _rebind_streamed_tenant(_app: Any, **_: Any) -> None:
        """Rebind the frozen request binding when ``stream_with_context`` pushes the context again."""
        g_proxy, _, _ = _get_flask_proxies()

        g_data = cast("DictProtocol", g_proxy).__dict__
        binding = g_data.get(_TENANT_BINDING_KEY)
        if isinstance(binding, TenantRequestBinding) and _TENANT_SCOPE_KEY not in g_data:
            g_data[_TENANT_SCOPE_KEY] = TenantContext.bind_request(binding)

    @staticmethod
    def _reject_missing_tenant(_key: Any) -> NoReturn:
        """Raise the Flask response for a request without an authorized tenant."""
        from werkzeug.exceptions import Forbidden, Unauthorized

        g_proxy, _, _ = _get_flask_proxies()
        user = g_proxy.get("user", None) or g_proxy.get("_login_user", None)
        if user is None or not bool(getattr(user, "is_authenticated", True)):
            raise Unauthorized(description="Authentication required")
        raise Forbidden(description="An authorized tenant is required")

    @staticmethod
    def _current_tenant_payload() -> TenantContextPayload | None:
        binding = TenantContext.current_binding()
        return binding if isinstance(binding, TenantContextPayload) else None


class _StreamedResponseFinalizer:
    """Finalize and release request connections when a streamed response closes."""

    __slots__ = ("_completed", "_entries", "_exc_info", "_g_data", "_plugin", "_resource_contexts", "_status_code")

    def __init__(
        self,
        plugin: SQLSpecPlugin,
        status_code: int,
        entries: "list[tuple[Any, ...]]",
        *,
        resource_contexts: "list[tuple[Any, ...]] | None" = None,
        g_data: "dict[str, Any] | None" = None,
    ) -> None:
        self._plugin = plugin
        self._status_code = status_code
        self._entries = entries
        self._resource_contexts = resource_contexts or []
        self._g_data = g_data
        self._completed = False
        self._exc_info: tuple[Any, Any, Any] = (None, None, None)

    def wrap_body(self, iterable: "Iterable[Any]") -> "Iterator[Any]":
        """Yield every item from the streamed response body and record completion or failure."""
        close = getattr(iterable, "close", None)
        try:
            yield from iterable
            self._completed = True
        except BaseException as exc:
            self._exc_info = (type(exc), exc, exc.__traceback__)
            raise
        finally:
            if callable(close):
                close()

    def __call__(self) -> None:
        """Finalize transactions and release connections once when the response closes."""
        g_data = self._g_data
        self._g_data = None
        if g_data is not None:
            g_data.pop(_STREAM_FINALIZER_KEY, None)
            late_entries, late_resources = self._plugin._pop_streamed_resources(g_data)
            self.attach_resources(late_entries, late_resources)
        if not self._entries and not self._resource_contexts:
            return
        entries = list(self._entries)
        self._entries.clear()
        resource_contexts = list(self._resource_contexts)
        self._resource_contexts.clear()
        exc_info = self._exc_info
        primary_exc: BaseException | None = None
        for config_state, resource_key, context, resource, captured_payload in resource_contexts:
            try:
                try:
                    if resource_key == config_state.routing_session_key and resource.pinned_to_primary:
                        if (
                            self._completed
                            and exc_info[1] is None
                            and primary_exc is None
                            and config_state.should_commit(self._status_code)
                        ):
                            self._plugin._execute_commit(resource, config_state)
                        else:
                            self._plugin._execute_rollback(resource, config_state)
                except BaseException as exc:
                    if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                        primary_exc = exc
                finally:
                    exit_info = (
                        exc_info
                        if exc_info[1] is not None
                        else (
                            (type(primary_exc), primary_exc, primary_exc.__traceback__)
                            if primary_exc is not None
                            else (None, None, None)
                        )
                    )
                    if config_state.is_async:
                        self._plugin._call_portal(
                            config_state, context.__aexit__, *exit_info, tenant_override=captured_payload
                        )
                    else:
                        with TenantContext.bind(captured_payload):
                            context.__exit__(*exit_info)
            except BaseException as exc:
                if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                    primary_exc = exc
        for config_state, session, connection, conn_ctx, captured_payload, has_captured_payload in entries:
            try:
                try:
                    if session is not None or connection is not None:
                        if (
                            self._completed
                            and exc_info[1] is None
                            and primary_exc is None
                            and config_state.should_commit(self._status_code)
                        ):
                            self._plugin._execute_commit(session, config_state, connection=connection)
                        else:
                            self._plugin._execute_rollback(session, config_state, connection=connection)
                except BaseException as exc:
                    if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                        primary_exc = exc
                finally:
                    exit_info = (
                        exc_info
                        if exc_info[1] is not None
                        else (
                            (type(primary_exc), primary_exc, primary_exc.__traceback__)
                            if primary_exc is not None
                            else (None, None, None)
                        )
                    )
                    self._plugin._release_request_connection(
                        config_state, session, connection, conn_ctx, captured_payload, has_captured_payload, exit_info
                    )
            except BaseException as exc:
                if primary_exc is None or (isinstance(primary_exc, Exception) and not isinstance(exc, Exception)):
                    primary_exc = exc
        if primary_exc is not None:
            raise primary_exc

    def attach_resources(self, entries: "list[tuple[Any, ...]]", resource_contexts: "list[tuple[Any, ...]]") -> None:
        """Attach resources opened after ``after_request`` so finalization runs on response close."""
        if entries:
            self._entries.extend(entries)
        if resource_contexts:
            self._resource_contexts = [*resource_contexts, *self._resource_contexts]

    def record_exception(self, exc: BaseException) -> None:
        """Record a teardown exception so finalization rolls back instead of committing."""
        current = self._exc_info[1]
        if current is None or (isinstance(current, Exception) and not isinstance(exc, Exception)):
            self._exc_info = (type(exc), exc, exc.__traceback__)


def _get_flask_proxies() -> tuple[Any, Any, Any]:
    """Lazily import and cache Flask's ``(g, request, current_app)`` context proxies."""
    global _FLASK_PROXIES
    proxies = _FLASK_PROXIES
    if proxies is None:
        from flask import current_app, g, request

        proxies = (g, request, current_app)
        _FLASK_PROXIES = proxies
    return proxies
