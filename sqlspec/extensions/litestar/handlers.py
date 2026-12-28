"""Litestar ASGI lifecycle and dependency injection providers for SQLSpec.

This module stays uncompiled under mypyc because session providers combine
*args/**kwargs with yield in async def, participate in Litestar's
@contextlib.asynccontextmanager dependency wrapping, and mutate
__signature__/__annotations__ at runtime for dependency injection.
"""

import asyncio
import contextlib
import copy
import functools
import inspect
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

from litestar import di as _litestar_di
from litestar.connection import ASGIConnection
from litestar.constants import HTTP_RESPONSE_START, WEBSOCKET_CLOSE, WEBSOCKET_DISCONNECT
from litestar.datastructures import State
from litestar.di import Dependency, NamedDependency, Provide
from litestar.enums import ScopeType
from litestar.params import SkipValidation
from litestar.types import Scope
from litestar.utils.scope.state import ScopeState

from sqlspec.driver import DeferredAsyncSession
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import (
    LAZY_BEGIN_ADAPTERS,
    has_tenant_strategy,
    should_auto_begin_on_write,
    should_commit_status,
    validate_commit_rollback_overlap,
)
from sqlspec.extensions.litestar._utils import (
    clear_request_session,
    delete_sqlspec_scope_state,
    get_sqlspec_scope_state,
    publish_request_session,
    set_sqlspec_scope_state,
)
from sqlspec.utils.config_tools import normalize_extension_status_codes
from sqlspec.utils.deprecation import deprecated
from sqlspec.utils.sync_tools import ensure_async_, with_ensure_async_
from sqlspec.utils.tenant import TenantContext, TenantContextPayload

if TYPE_CHECKING:
    from collections.abc import Awaitable, Coroutine

    from litestar import Litestar
    from litestar.types import Message

    from sqlspec.config import DatabaseConfigProtocol, DriverT
    from sqlspec.extensions.litestar.plugin import CommitMode
    from sqlspec.typing import ConnectionT, PoolT

__all__ = (
    "SESSION_TERMINUS_ASGI_EVENTS",
    "autocommit_handler_maker",
    "build_db_session",
    "connection_provider_maker",
    "db_connection_provider_maker",
    "db_pool_provider_maker",
    "db_replica_connection_provider_maker",
    "db_replica_pool_provider_maker",
    "db_replica_session_provider_maker",
    "db_routing_session_provider_maker",
    "db_session_provider_maker",
    "has_tenant_strategy",
    "lifespan_handler_maker",
    "manual_handler_maker",
    "pool_provider_maker",
    "record_request_exception",
    "session_provider_maker",
    "tenant_payload_key",
)

_REQUEST_EXCEPTION_KEY: Final = "request_exception"
SESSION_TERMINUS_ASGI_EVENTS = {HTTP_RESPONSE_START, WEBSOCKET_CLOSE, WEBSOCKET_DISCONNECT}
_LAZY_BEGIN_ADAPTERS: Final[frozenset[str]] = LAZY_BEGIN_ADAPTERS
_PROVIDER_CLS: Any = getattr(_litestar_di, "Provider", None)
_HAS_V3_DI: Final[bool] = _PROVIDER_CLS is not None
_COPYABLE_PROVIDER_CLS: Any = None


async def record_request_exception(exc: BaseException, scope: "Scope") -> None:
    """Record an unhandled exception in the ASGI scope state for connection cleanup.

    Args:
        exc: The unhandled exception.
        scope: The ASGI connection scope.
    """
    set_sqlspec_scope_state(scope, _REQUEST_EXCEPTION_KEY, exc)


def tenant_payload_key(connection_key: str) -> str:
    """Return the scope-state key holding a connection's captured tenant payload."""
    return f"{connection_key}_tenant_payload"


def build_db_session(
    config: "DatabaseConfigProtocol[Any, Any, Any]",
    connection: Any,
    commit_mode: "CommitMode",
    *,
    auto_begin_on_write: bool | None = None,
) -> Any:
    """Construct and arm a request-scoped database session for a Litestar connection.

    Args:
        config: Database configuration supplying the driver class and runtime settings.
        connection: Active request database connection.
        commit_mode: Configured Litestar transaction commit mode.
        auto_begin_on_write: Optional precomputed lazy-begin flag.

    Returns:
        Prepared database session bound to ``connection``.
    """
    driver = config._prepare_driver(
        config.driver_type(
            connection=connection, statement_config=config.statement_config, driver_features=config.driver_features
        )
    )
    if auto_begin_on_write is None:
        auto_begin_on_write = should_auto_begin_on_write(config, commit_mode)
    if auto_begin_on_write:
        driver._auto_begin_on_write = True
    return driver


def manual_handler_maker(
    connection_scope_key: str, *, session_scope_key: str | None = None
) -> "Callable[[Message, Scope], Coroutine[Any, Any, None]]":
    """Create handler for manual connection management with automatic uncommitted rollback.

    Args:
        connection_scope_key: The key used to store the connection in the ASGI scope.
        session_scope_key: Optional key used to store the database session in the ASGI scope.

    Returns:
        The handler callable.
    """
    return _request_lifecycle_handler_maker(connection_scope_key, session_scope_key=session_scope_key, commit_mode=None)


def autocommit_handler_maker(
    connection_scope_key: str,
    commit_on_redirect: bool = False,
    extra_commit_statuses: "set[int] | None" = None,
    extra_rollback_statuses: "set[int] | None" = None,
    *,
    session_scope_key: str | None = None,
) -> "Callable[[Message, Scope], Coroutine[Any, Any, None]]":
    """Create handler for automatic transaction commit/rollback based on response status.

    Args:
        connection_scope_key: The key used to store the connection in the ASGI scope.
        commit_on_redirect: Issue a commit when the response status is a redirect (3XX).
        extra_commit_statuses: A set of additional status codes that trigger a commit.
        extra_rollback_statuses: A set of additional status codes that trigger a rollback.
        session_scope_key: Optional key used to store the database session in the ASGI scope.

    Raises:
        ImproperConfigurationError: If extra_commit_statuses and extra_rollback_statuses share status codes.

    Returns:
        The handler callable.
    """
    normalized_commit = normalize_extension_status_codes(extra_commit_statuses)
    normalized_rollback = normalize_extension_status_codes(extra_rollback_statuses)
    validate_commit_rollback_overlap(normalized_commit, normalized_rollback)
    commit_mode: CommitMode = "autocommit_include_redirect" if commit_on_redirect else "autocommit"
    return _request_lifecycle_handler_maker(
        connection_scope_key,
        session_scope_key=session_scope_key,
        commit_mode=commit_mode,
        extra_commit_statuses=normalized_commit,
        extra_rollback_statuses=normalized_rollback,
    )


def lifespan_handler_maker(
    config: "DatabaseConfigProtocol[Any, Any, Any]", pool_key: str, *, replica_pool_key: str | None = None
) -> "Callable[[Litestar], AbstractAsyncContextManager[None]]":
    """Create lifespan handler for managing database connection pool lifecycle.

    Args:
        config: The database configuration object.
        pool_key: The key under which the connection pool will be stored in `app.state`.
        replica_pool_key: Optional application state key for replica groups.

    Returns:
        The lifespan handler function.
    """
    config_is_async = getattr(config, "is_async", None) is True

    @contextlib.asynccontextmanager
    async def lifespan_handler(app: "Litestar") -> "AsyncGenerator[None, None]":
        """Manage database pool lifecycle for the application.

        Args:
            app: The Litestar application instance.

        Yields:
            Control to application during pool lifetime.
        """
        db_pool: Any = (
            await cast("Awaitable[Any]", config.create_pool())
            if config_is_async
            else await ensure_async_(cast("Callable[[], Any]", config.create_pool))()
        )
        app.state.update({pool_key: db_pool})
        if replica_pool_key is not None and config.has_replicas:
            app.state.update({replica_pool_key: config.replica_groups.get("default", config.replica_groups)})
        try:
            yield
        finally:
            app.state.pop(pool_key, None)
            if replica_pool_key is not None:
                app.state.pop(replica_pool_key, None)
            try:
                if config_is_async:
                    await cast("Awaitable[None]", config.close_pool())
                else:
                    await ensure_async_(config.close_pool)()
            except Exception as e:
                if app.logger:
                    app.logger.warning("Error closing database pool for %s. Error: %s", pool_key, e)

    return lifespan_handler


def db_pool_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]", pool_key: str
) -> "Callable[[State, Scope], Awaitable[PoolT]]":
    """Create provider for injecting the application-level database pool.

    Args:
        config: The database configuration object.
        pool_key: The key used to store the connection pool in `app.state`.

    Returns:
        The pool provider function.
    """

    async def provide_pool(state: State, scope: Scope) -> Any:
        """Provide the database pool from application state.

        Args:
            state: The Litestar application State object.
            scope: The ASGI scope (unused for app-level pool).

        Returns:
            The database connection pool.

        Raises:
            ImproperConfigurationError: If the pool is not found in `app.state`.
        """
        if (db_pool := state.get(pool_key)) is None:
            msg = (
                f"Database pool with key '{pool_key}' not found in application state. "
                "Ensure the SQLSpec lifespan handler is correctly configured and has run."
            )
            raise ImproperConfigurationError(msg)
        return cast("PoolT", db_pool)

    pool_type = getattr(config, "pool_type", None)
    if isinstance(pool_type, type):
        provide_pool.__annotations__["return"] = pool_type
    return provide_pool


def db_connection_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]", pool_key: str, connection_key: str
) -> "Callable[[State, Scope], AsyncGenerator[ConnectionT, None]]":
    """Create provider for database connections with proper lifecycle management.

    Args:
        config: The database configuration object.
        pool_key: The key used to retrieve the connection pool from `app.state`.
        connection_key: The key used to store the connection in the ASGI scope.

    Returns:
        The connection provider function.
    """
    provider_owned_key = f"{connection_key}_provider_owned"
    ctx_scope_key = f"{connection_key}_ctx"
    connection_session_key = f"{connection_key}_session"
    tenant_key = tenant_payload_key(connection_key)
    tenant_cache_key = f"_sqlspec_resolved_tenant_{id(config)}"

    async def provide_connection(state: State, scope: Scope) -> AsyncGenerator[Any, None]:
        supports_pooling = getattr(config, "supports_connection_pooling", True)
        db_pool = state.get(pool_key)
        if supports_pooling and db_pool is None:
            msg = f"Database pool with key '{pool_key}' not found. Cannot create a connection."
            raise ImproperConfigurationError(msg)

        payload = await _resolve_connection_tenant_async(
            config, scope, connection_key, cache_key=tenant_cache_key, payload_key=tenant_key
        )
        try:
            context_manager: AbstractAsyncContextManager[ConnectionT] | None = None
            with TenantContext.bind(payload):
                connection_cm: Any = (
                    config.provide_connection(db_pool) if supports_pooling else config.provide_connection()
                )
                if isinstance(connection_cm, AbstractAsyncContextManager):
                    context_manager = connection_cm
                elif isinstance(connection_cm, AbstractContextManager):
                    context_manager = with_ensure_async_(connection_cm)
                conn_instance: ConnectionT
                if context_manager is not None:
                    conn_instance = await context_manager.__aenter__()
                elif inspect.isawaitable(connection_cm):
                    conn_instance = await cast("Awaitable[ConnectionT]", connection_cm)
                else:
                    conn_instance = cast("ConnectionT", connection_cm)

            set_sqlspec_scope_state(scope, connection_key, conn_instance)
            if context_manager is None:
                try:
                    yield conn_instance
                except BaseException as exc:
                    delete_sqlspec_scope_state(scope, connection_key)
                    await _release_connection(
                        None,
                        conn_instance,
                        scope,
                        exc_override=exc,
                        connection_key=connection_key,
                        payload_key=tenant_key,
                        connection_session_key=connection_session_key,
                    )
                    raise
                return

            try:
                set_sqlspec_scope_state(scope, provider_owned_key, True)
                yield conn_instance
            except BaseException as exc:
                delete_sqlspec_scope_state(scope, provider_owned_key)
                delete_sqlspec_scope_state(scope, connection_key)
                await _release_connection(
                    context_manager,
                    conn_instance,
                    scope,
                    exc_override=exc,
                    connection_key=connection_key,
                    payload_key=tenant_key,
                    connection_session_key=connection_session_key,
                )
                raise
            delete_sqlspec_scope_state(scope, provider_owned_key)
            if scope.get("type") == ScopeType.HTTP and not ScopeState.from_scope(scope).response_started:
                set_sqlspec_scope_state(scope, ctx_scope_key, context_manager)
                return
            delete_sqlspec_scope_state(scope, connection_key)
            finalization_error: BaseException | None = None
            try:
                if scope.get("type") == ScopeType.WEBSOCKET:
                    ws_session = get_sqlspec_scope_state(scope, connection_session_key)
                    if getattr(ws_session or conn_instance, "pinned_to_primary", True):
                        await _finalize_request_transaction(ws_session, conn_instance, commit=False)
            except BaseException as exc:
                finalization_error = exc
                raise
            finally:
                await _release_connection(
                    context_manager,
                    conn_instance,
                    scope,
                    exc_override=finalization_error,
                    connection_key=connection_key,
                    payload_key=tenant_key,
                    connection_session_key=connection_session_key,
                )
        except BaseException:
            delete_sqlspec_scope_state(scope, tenant_key)
            raise

    conn_type: Any = getattr(config, "connection_type", None)
    if isinstance(conn_type, type):
        provide_connection.__annotations__["return"] = AsyncGenerator[conn_type, None]
    return provide_connection


def db_session_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]",
    connection_dependency_key: str,
    *,
    session_scope_key: str | None = None,
    commit_mode: "CommitMode" = "autocommit",
) -> "Callable[..., AsyncGenerator[DriverT, None]]":
    """Create a Litestar dependency provider yielding a configured SQLSpec database session.

    Args:
        config: Database configuration supplying the driver class and statement settings.
        connection_dependency_key: Dependency key used to inject the active connection.
        session_scope_key: Optional key used to cache the database session in the ASGI scope.
        commit_mode: Configured Litestar transaction commit mode.

    Returns:
        Async generator dependency yielding a driver session bound to the request connection.
    """
    connection_session_key = f"{connection_dependency_key}_session"
    auto_begin = should_auto_begin_on_write(config, commit_mode)
    is_manual = commit_mode == "manual"

    async def provide_session(*args: Any, **kwargs: Any) -> "AsyncGenerator[DriverT, None]":
        connection_obj = args[0] if args else kwargs.get(connection_dependency_key)
        scope = cast("Scope | None", args[1] if len(args) > 1 else kwargs.get("scope"))
        if scope is not None and session_scope_key is not None:
            existing = get_sqlspec_scope_state(scope, session_scope_key)
            if existing is not None and getattr(existing, "connection", None) is connection_obj:
                set_sqlspec_scope_state(scope, connection_session_key, existing)
                publish_request_session(config, existing, manual=is_manual)
                yield cast("DriverT", existing)  # pyright: ignore
                return
        session = build_db_session(config, connection_obj, commit_mode, auto_begin_on_write=auto_begin)
        if scope is not None:
            if session_scope_key is not None:
                set_sqlspec_scope_state(scope, session_scope_key, session)
            set_sqlspec_scope_state(scope, connection_session_key, session)
        publish_request_session(config, session, manual=is_manual)
        runtime = session.observability
        if not runtime.is_idle:
            await runtime.emit_session_start_async(session)
        yield cast("DriverT", session)  # pyright: ignore

    conn_type_annotation = config.connection_type
    injected_conn_annotation = SkipValidation[NamedDependency[conn_type_annotation]]  # type: ignore[valid-type]

    db_conn_param = inspect.Parameter(
        name=connection_dependency_key,
        kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
        annotation=injected_conn_annotation,
    )
    scope_param = inspect.Parameter(name="scope", kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=Scope)

    provider_signature = inspect.Signature(
        parameters=[db_conn_param, scope_param],
        return_annotation=AsyncGenerator[config.driver_type, None],  # type: ignore[name-defined]
    )

    provide_session.__signature__ = provider_signature  # type: ignore[attr-defined]

    provide_session.__annotations__["scope"] = Scope
    provide_session.__annotations__[connection_dependency_key] = injected_conn_annotation
    provide_session.__annotations__["return"] = AsyncGenerator[config.driver_type, None]  # type: ignore[name-defined]

    return provide_session


def db_replica_pool_provider_maker(pool_key: str, replica_pool_key: str) -> "Callable[[State, Scope], Awaitable[Any]]":
    """Build an explicitly typed DI provider for replica groups or the primary pool."""

    async def provide_replica_pool(state: State, scope: Scope) -> Any:
        return state.get(replica_pool_key, state.get(pool_key))

    return provide_replica_pool


def db_replica_connection_provider_maker(
    config: Any, replica_connection_key: str
) -> "Callable[[State, Scope], AsyncGenerator[Any, None]]":
    """Build a request-owned replica connection provider with manual finalization."""
    return _request_resource_provider_maker(config, replica_connection_key, "connection")


def db_replica_session_provider_maker(
    config: Any, replica_session_key: str
) -> "Callable[[State, Scope], AsyncGenerator[Any, None]]":
    """Build a request-owned replica session provider using the adapter's read seam."""
    return _request_resource_provider_maker(config, replica_session_key, "session")


def db_routing_session_provider_maker(
    config: Any, routing_session_key: str
) -> "Callable[[State, Scope], AsyncGenerator[Any, None]]":
    """Build an opt-in lazy routing facade provider with explicit DI parameters."""
    return _request_resource_provider_maker(config, routing_session_key, "routing")


@deprecated("0.72.0", removal_in="0.74.0", alternative="db_pool_provider_maker")
def pool_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]", pool_key: str
) -> "Callable[[State, Scope], Awaitable[PoolT]]":
    """Create provider for injecting the application-level database pool.

    Deprecated alias of :func:`db_pool_provider_maker`.
    """
    return db_pool_provider_maker(config, pool_key)


@deprecated("0.72.0", removal_in="0.74.0", alternative="db_connection_provider_maker")
def connection_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]", pool_key: str, connection_key: str
) -> "Callable[[State, Scope], AsyncGenerator[ConnectionT, None]]":
    """Create provider for database connections with proper lifecycle management.

    Deprecated alias of :func:`db_connection_provider_maker`.
    """
    return db_connection_provider_maker(config, pool_key, connection_key)


@deprecated("0.72.0", removal_in="0.74.0", alternative="db_session_provider_maker")
def session_provider_maker(
    config: "DatabaseConfigProtocol[ConnectionT, PoolT, DriverT]",
    connection_dependency_key: str,
    *,
    session_scope_key: str | None = None,
    commit_mode: "CommitMode" = "autocommit",
) -> "Callable[..., AsyncGenerator[DriverT, None]]":
    """Create a Litestar dependency provider yielding a configured SQLSpec database session.

    Deprecated alias of :func:`db_session_provider_maker`.
    """
    return db_session_provider_maker(
        config, connection_dependency_key, session_scope_key=session_scope_key, commit_mode=commit_mode
    )


def _derive_deferred_scope_key(session_scope_key: str | None) -> str | None:
    if session_scope_key is not None and session_scope_key.endswith("_instance"):
        return f"{session_scope_key.removesuffix('_instance')}_deferred"
    return None


def _resolve_scope_session(scope: "Scope", session_scope_key: str | None, connection_session_key: str) -> Any:
    session = get_sqlspec_scope_state(scope, session_scope_key) if session_scope_key is not None else None
    if session is None:
        return get_sqlspec_scope_state(scope, connection_session_key)
    return session


def _request_lifecycle_handler_maker(
    connection_scope_key: str,
    *,
    session_scope_key: str | None,
    commit_mode: "CommitMode | None",
    extra_commit_statuses: "set[int] | None" = None,
    extra_rollback_statuses: "set[int] | None" = None,
) -> "Callable[[Message, Scope], Coroutine[Any, Any, None]]":
    provider_owned_key = f"{connection_scope_key}_provider_owned"
    stream_deferred_key = f"{connection_scope_key}_stream_deferred"
    connection_session_key = f"{connection_scope_key}_session"
    ctx_scope_key = f"{connection_scope_key}_ctx"
    deferred_scope_key = _derive_deferred_scope_key(session_scope_key)
    tenant_key = tenant_payload_key(connection_scope_key)

    async def release(scope: "Scope", connection: Any, exc_override: BaseException | None = None) -> None:
        await _release_request_connection(
            scope,
            connection_scope_key,
            session_scope_key,
            connection,
            exc_override=exc_override,
            ctx_scope_key=ctx_scope_key,
            connection_session_key=connection_session_key,
            deferred_scope_key=deferred_scope_key,
            provider_owned_key=provider_owned_key,
            stream_deferred_key=stream_deferred_key,
            tenant_key=tenant_key,
        )

    async def handler(message: "Message", scope: "Scope") -> None:
        connection = get_sqlspec_scope_state(scope, connection_scope_key)
        if connection is None or get_sqlspec_scope_state(scope, provider_owned_key):
            return
        if message["type"] == HTTP_RESPONSE_START:
            session = _resolve_scope_session(scope, session_scope_key, connection_session_key)
            transaction_target = session or connection
            if getattr(transaction_target, "pinned_to_primary", True):
                if commit_mode is None:
                    should_commit = False
                else:
                    has_exception = get_sqlspec_scope_state(scope, _REQUEST_EXCEPTION_KEY) is not None
                    should_commit = not has_exception and should_commit_status(
                        message["status"], commit_mode, extra_commit_statuses, extra_rollback_statuses
                    )
                finalization_error: BaseException | None = None
                try:
                    await _finalize_request_transaction(session, connection, commit=should_commit)
                except BaseException as exc:
                    finalization_error = exc
                    raise
                finally:
                    if finalization_error is not None:
                        await release(scope, connection, exc_override=finalization_error)
            return
        if message["type"] == "http.response.body":
            if get_sqlspec_scope_state(scope, stream_deferred_key):
                return
            if message.get("more_body", False):
                set_sqlspec_scope_state(scope, stream_deferred_key, True)
                return
            await release(scope, connection)
        elif message["type"] in {WEBSOCKET_CLOSE, WEBSOCKET_DISCONNECT}:
            session = _resolve_scope_session(scope, session_scope_key, connection_session_key)
            transaction_target = session or connection
            finalization_error = None
            try:
                if getattr(transaction_target, "pinned_to_primary", True):
                    await _finalize_request_transaction(session, connection, commit=False)
            except BaseException as exc:
                finalization_error = exc
                raise
            finally:
                await release(scope, connection, exc_override=finalization_error)

    return handler


def _request_resource_provider_maker(
    config: Any, resource_key: str, kind: str
) -> "Callable[[State, Scope], AsyncGenerator[Any, None]]":
    lock_key = f"{resource_key}_lock"
    ctx_key = f"{resource_key}_ctx"
    tenant_key = tenant_payload_key(resource_key)
    tenant_cache_key = f"_sqlspec_resolved_tenant_{id(config)}"

    async def provide_resource(state: State, scope: Scope) -> AsyncGenerator[Any, None]:
        yield await _open_request_resource_async(
            config,
            scope,
            resource_key,
            kind,
            lock_key=lock_key,
            ctx_key=ctx_key,
            tenant_key=tenant_key,
            tenant_cache_key=tenant_cache_key,
        )

    return provide_resource


async def _finalize_request_transaction(session: Any, connection: Any, *, commit: bool) -> None:
    """Finalize a request transaction through the database session or raw connection."""
    if (
        session is not None
        and getattr(session, "_auto_begin_on_write", False) is True
        and not session._connection_in_transaction()
    ):
        return
    session_is_async = getattr(session, "is_async", None) is True if session is not None else False
    if commit:
        commit_target = session if session is not None and hasattr(session, "commit") else connection
        if not hasattr(commit_target, "commit"):
            return
        try:
            if commit_target is session and session_is_async:
                await commit_target.commit()
            else:
                await ensure_async_(commit_target.commit)()
        except BaseException:
            rollback_target = session if session is not None and hasattr(session, "rollback") else connection
            if hasattr(rollback_target, "rollback"):
                with contextlib.suppress(Exception):
                    if rollback_target is session and session_is_async:
                        await rollback_target.rollback()
                    else:
                        await ensure_async_(rollback_target.rollback)()
            raise
        return
    rollback_target = session if session is not None and hasattr(session, "rollback") else connection
    if hasattr(rollback_target, "rollback"):
        if rollback_target is session and session_is_async:
            await rollback_target.rollback()
        else:
            await ensure_async_(rollback_target.rollback)()


async def _release_request_connection(
    scope: "Scope",
    connection_scope_key: str,
    session_scope_key: str | None,
    connection: Any,
    exc_override: BaseException | None = None,
    *,
    ctx_scope_key: str | None = None,
    connection_session_key: str | None = None,
    deferred_scope_key: str | None = None,
    provider_owned_key: str | None = None,
    stream_deferred_key: str | None = None,
    tenant_key: str | None = None,
) -> None:
    """Emit session end, close the session, exit the connection context, and clear scope state."""
    resolved_ctx_key = ctx_scope_key or f"{connection_scope_key}_ctx"
    resolved_session_key = connection_session_key or f"{connection_scope_key}_session"
    resolved_provider_owned_key = provider_owned_key or f"{connection_scope_key}_provider_owned"
    resolved_stream_deferred_key = stream_deferred_key or f"{connection_scope_key}_stream_deferred"
    resolved_tenant_key = tenant_key or tenant_payload_key(connection_scope_key)
    resolved_deferred_key = (
        deferred_scope_key if deferred_scope_key is not None else _derive_deferred_scope_key(session_scope_key)
    )
    connection_cm = get_sqlspec_scope_state(scope, resolved_ctx_key, pop=True)
    session = _resolve_scope_session(scope, session_scope_key, resolved_session_key)
    delete_sqlspec_scope_state(scope, resolved_session_key)
    request_exc = exc_override if exc_override is not None else get_sqlspec_scope_state(scope, _REQUEST_EXCEPTION_KEY)
    try:
        try:
            if session is not None:
                runtime = getattr(session, "observability", None)
                if runtime is not None and not runtime.is_idle:
                    await runtime.emit_session_end_async(session)
        finally:
            if session is not None:
                clear_request_session(session, failed=request_exc is not None)
            stream_owner = session
            if stream_owner is None and resolved_deferred_key is not None:
                stream_owner = get_sqlspec_scope_state(scope, resolved_deferred_key)
            try:
                if stream_owner is not None:
                    if (
                        isinstance(stream_owner, DeferredAsyncSession)
                        or getattr(stream_owner, "is_async", None) is True
                    ):
                        await stream_owner._close_open_streams(error=request_exc is not None)
                    else:
                        await ensure_async_(stream_owner._close_open_streams)(error=request_exc is not None)
            finally:
                if session is not None:
                    session._mark_closed()
    finally:
        try:
            await _release_connection(
                connection_cm,
                connection,
                scope,
                exc_override=exc_override,
                connection_key=connection_scope_key,
                payload_key=resolved_tenant_key,
                connection_session_key=resolved_session_key,
            )
        finally:
            delete_sqlspec_scope_state(scope, connection_scope_key)
            delete_sqlspec_scope_state(scope, resolved_provider_owned_key)
            delete_sqlspec_scope_state(scope, resolved_stream_deferred_key)
            if session_scope_key is not None:
                delete_sqlspec_scope_state(scope, session_scope_key)
                if resolved_deferred_key is not None:
                    deferred: DeferredAsyncSession | None = get_sqlspec_scope_state(
                        scope, resolved_deferred_key, pop=True
                    )
                    if deferred is not None:
                        deferred._mark_closed()


async def _resolve_connection_tenant_async(
    config: "DatabaseConfigProtocol[Any, Any, Any]",
    scope: "Scope",
    connection_key: str,
    *,
    cache_key: str | None = None,
    payload_key: str | None = None,
) -> TenantContextPayload | None:
    """Resolve and record the tenant for one request connection.

    Returns:
        The request tenant for a tenant-enabled configuration, otherwise None.
    """
    resolved_cache_key = cache_key or f"_sqlspec_resolved_tenant_{id(config)}"
    cached = get_sqlspec_scope_state(scope, resolved_cache_key)
    if cached is None:
        payload = await TenantContext.require_async(config) if has_tenant_strategy(config) else None
        set_sqlspec_scope_state(scope, resolved_cache_key, (payload,))
    else:
        payload = cached[0]
    set_sqlspec_scope_state(scope, payload_key or tenant_payload_key(connection_key), payload)
    return payload


async def _release_connection(
    connection_cm: Any,
    connection: Any,
    scope: "Scope",
    exc_override: BaseException | None = None,
    *,
    connection_key: str | None = None,
    payload_key: str | None = None,
    connection_session_key: str | None = None,
) -> None:
    """Exit connection context manager forwarding recorded or override exception if any.

    Args:
        connection_cm: The context manager or None.
        connection: The database connection instance.
        scope: The ASGI connection scope.
        exc_override: Optional exception overriding any scope-recorded exception.
        connection_key: Connection scope key holding its captured immutable tenant payload.
        payload_key: Optional precomputed scope key for the captured tenant payload.
        connection_session_key: Optional precomputed scope key for the bound session.
    """
    exc = exc_override if exc_override is not None else get_sqlspec_scope_state(scope, _REQUEST_EXCEPTION_KEY)
    exit_args = (type(exc), exc, exc.__traceback__) if exc is not None else (None, None, None)
    resolved_payload_key = (
        payload_key
        if payload_key is not None
        else (tenant_payload_key(connection_key) if connection_key is not None else None)
    )
    resolved_session_key = (
        connection_session_key
        if connection_session_key is not None
        else (f"{connection_key}_session" if connection_key is not None else None)
    )
    payload = (
        get_sqlspec_scope_state(scope, resolved_payload_key, pop=True) if resolved_payload_key is not None else None
    )
    session = (
        get_sqlspec_scope_state(scope, resolved_session_key, pop=True) if resolved_session_key is not None else None
    )
    try:
        if session is not None:
            try:
                runtime = getattr(session, "observability", None)
                if runtime is not None and not runtime.is_idle:
                    await runtime.emit_session_end_async(session)
            finally:
                clear_request_session(session, failed=exc is not None)
                try:
                    if getattr(session, "is_async", None) is True:
                        await session._close_open_streams(error=exc is not None)
                    else:
                        await ensure_async_(session._close_open_streams)(error=exc is not None)
                finally:
                    session._mark_closed()
    finally:
        with TenantContext.bind(payload):
            if isinstance(connection_cm, AbstractAsyncContextManager):
                await connection_cm.__aexit__(*exit_args)
            elif isinstance(connection_cm, AbstractContextManager):
                await with_ensure_async_(connection_cm).__aexit__(*exit_args)
            elif connection is not None:
                await ensure_async_(connection.close)()


def _resolve_connection_tenant_sync(
    config: Any, scope: "Scope", connection_key: str, *, cache_key: str | None = None, payload_key: str | None = None
) -> TenantContextPayload | None:
    resolved_cache_key = cache_key or f"_sqlspec_resolved_tenant_{id(config)}"
    cached = get_sqlspec_scope_state(scope, resolved_cache_key)
    if cached is None:
        payload = TenantContext.require(config) if has_tenant_strategy(config) else None
        set_sqlspec_scope_state(scope, resolved_cache_key, (payload,))
    else:
        payload = cached[0]
    set_sqlspec_scope_state(scope, payload_key or tenant_payload_key(connection_key), payload)
    return payload


def _select_request_resource_context(config: Any, kind: str) -> Any:
    if kind == "routing":
        return config.provide_routing_session()
    if kind == "session":
        return config.provide_replica_session()
    return config.provide_replica_connection()


def _open_request_resource_sync(
    config: Any,
    scope: "Scope",
    resource_key: str,
    kind: str,
    *,
    ctx_key: str | None = None,
    tenant_key: str | None = None,
    tenant_cache_key: str | None = None,
) -> Any:
    current = get_sqlspec_scope_state(scope, resource_key)
    if current is not None:
        return current
    payload = _resolve_connection_tenant_sync(
        config, scope, resource_key, cache_key=tenant_cache_key, payload_key=tenant_key
    )
    with TenantContext.bind(payload):
        context = _select_request_resource_context(config, kind)
        value = context.__enter__()
    set_sqlspec_scope_state(scope, ctx_key or f"{resource_key}_ctx", context)
    set_sqlspec_scope_state(scope, resource_key, value)
    return value


async def _open_request_resource_async(
    config: Any,
    scope: "Scope",
    resource_key: str,
    kind: str,
    *,
    lock_key: str | None = None,
    ctx_key: str | None = None,
    tenant_key: str | None = None,
    tenant_cache_key: str | None = None,
) -> Any:
    current = get_sqlspec_scope_state(scope, resource_key)
    if current is not None:
        return current
    resolved_lock_key = lock_key or f"{resource_key}_lock"
    lock = get_sqlspec_scope_state(scope, resolved_lock_key)
    if lock is None:
        lock = asyncio.Lock()
        set_sqlspec_scope_state(scope, resolved_lock_key, lock)
    async with lock:
        current = get_sqlspec_scope_state(scope, resource_key)
        if current is not None:
            return current
        payload = await _resolve_connection_tenant_async(
            config, scope, resource_key, cache_key=tenant_cache_key, payload_key=tenant_key
        )
        with TenantContext.bind(payload):
            context = _select_request_resource_context(config, kind)
            if isinstance(context, AbstractAsyncContextManager):
                value = await context.__aenter__()
            else:
                value = context.__enter__()
        set_sqlspec_scope_state(scope, ctx_key or f"{resource_key}_ctx", context)
        set_sqlspec_scope_state(scope, resource_key, value)
        return value


def _build_copyable_provider_cls() -> Any:
    """Create a Litestar 3 ``Provider`` subclass whose deepcopy reuses immutable parsed signatures."""
    if _PROVIDER_CLS is None:
        return None

    class _CopyableProvider(_PROVIDER_CLS):  # type: ignore[misc]
        def __deepcopy__(self, memo: dict[int, Any]) -> Any:
            sync_flag = self.sync_to_thread if self._form.name == "SYNC" else None
            copied = type(self)(
                copy.deepcopy(self.fn, memo),
                kind=self.kind,
                scope=self.scope,
                key=self._explicit_key,
                sync_to_thread=sync_flag,
                signature=self._signature,
            )
            memo[id(self)] = copied
            return copied

    return _CopyableProvider


def _is_sync_provider_callable(fn: Callable[..., Any]) -> bool:
    """Return whether ``fn`` (unwrapping ``functools.partial``) is a plain synchronous callable."""
    target: Any = fn
    while isinstance(target, functools.partial):
        target = target.func
    return not (
        inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target) or inspect.isgeneratorfunction(target)
    )


def _build_di_provider(
    fn: Callable[..., Any],
    *,
    key: Any = None,
    kind: str | None = None,
    scope: str = "handler",
    sync_to_thread: bool | None = None,
    signature: Any = None,
    copyable: bool = False,
) -> Any:
    """Build a Litestar 3 ``Provider`` or Litestar 2 ``Provide`` for ``fn``."""
    global _COPYABLE_PROVIDER_CLS
    if _HAS_V3_DI:
        if copyable and _COPYABLE_PROVIDER_CLS is None:
            _COPYABLE_PROVIDER_CLS = _build_copyable_provider_cls()
        resolved_sync = sync_to_thread if (sync_to_thread is not None and _is_sync_provider_callable(fn)) else None
        provider_cls = _COPYABLE_PROVIDER_CLS if copyable and _COPYABLE_PROVIDER_CLS is not None else _PROVIDER_CLS
        return provider_cls(fn, kind=kind, scope=scope, key=key, sync_to_thread=resolved_sync, signature=signature)
    if sync_to_thread is not None:
        return Provide(fn, sync_to_thread=sync_to_thread)
    return Provide(fn)


def _build_sync_pool_provider(pool_key: str, return_type: Any = Any) -> Callable[[State], Any]:
    """Create a synchronous Litestar 3 pool provider reading ``pool_key`` from app state."""

    def provide_pool_sync(state: State) -> Any:
        if (db_pool := state.get(pool_key)) is None:
            msg = (
                f"Database pool with key '{pool_key}' not found in application state. "
                "Ensure the SQLSpec lifespan handler is correctly configured and has run."
            )
            raise ImproperConfigurationError(msg)
        return db_pool

    if return_type is not Any:
        provide_pool_sync.__annotations__["return"] = return_type
    return provide_pool_sync


def _build_sync_replica_pool_provider(pool_key: str, replica_pool_key: str) -> Callable[[State], Any]:
    """Create a synchronous Litestar 3 replica-pool provider reading app state."""

    def provide_replica_pool_sync(state: State) -> Any:
        return state.get(replica_pool_key, state.get(pool_key))

    return provide_replica_pool_sync


def _wrap_scope_agen_for_v3(fn: Callable[..., Any], return_type: Any = Any) -> Callable[..., AsyncGenerator[Any, None]]:
    """Wrap a ``(state, scope)`` async-generator provider to receive ``ASGIConnection`` on Litestar 3."""
    cm_factory = contextlib.asynccontextmanager(fn)

    async def provide_with_connection(
        state: State, connection: ASGIConnection[Any, Any, Any, Any]
    ) -> AsyncGenerator[Any, None]:
        async with cm_factory(state, connection.scope) as resource:
            yield resource  # noqa: ASYNC119

    if return_type is not Any:
        provide_with_connection.__annotations__["return"] = AsyncGenerator[return_type, None]
    return provide_with_connection


def _wrap_session_provider_for_v3(
    fn: Callable[..., Any], connection_key: str, connection_type: Any, driver_type: Any
) -> Callable[..., AsyncGenerator[Any, None]]:
    """Wrap a session async-generator provider to inject named connection and ``ASGIConnection`` on Litestar 3."""
    cm_factory = contextlib.asynccontextmanager(fn)
    dependency_fn: Any = Dependency
    conn_annotation = SkipValidation[Annotated[connection_type, dependency_fn(key=connection_key, kind="named")]]
    asgi_annotation = ASGIConnection[Any, Any, Any, Any]
    return_annotation = AsyncGenerator[driver_type, None]

    async def provide_session_v3(
        _sqlspec_conn: Any, *, _sqlspec_asgi_connection: ASGIConnection[Any, Any, Any, Any]
    ) -> AsyncGenerator[Any, None]:
        async with cm_factory(_sqlspec_conn, scope=_sqlspec_asgi_connection.scope) as session:
            yield session  # noqa: ASYNC119

    provide_session_v3.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        parameters=[
            inspect.Parameter("_sqlspec_conn", inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=conn_annotation),
            inspect.Parameter("_sqlspec_asgi_connection", inspect.Parameter.KEYWORD_ONLY, annotation=asgi_annotation),
        ],
        return_annotation=return_annotation,
    )
    provide_session_v3.__annotations__ = {
        "_sqlspec_conn": conn_annotation,
        "_sqlspec_asgi_connection": asgi_annotation,
        "return": return_annotation,
    }
    return provide_session_v3


def _build_type_alias_provider(named_key: str, target_type: type[Any], *, scope: str) -> Any:
    """Create a Litestar 3 typed ``Provider`` delegating to an existing named dependency key."""
    dependency_fn: Any = Dependency
    target_any: Any = target_type
    value_annotation = SkipValidation[Annotated[target_any, dependency_fn(key=named_key, kind="named")]]

    def provide_by_type(value: Any) -> Any:
        return value

    provide_by_type.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        parameters=[inspect.Parameter("value", inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=value_annotation)],
        return_annotation=target_type,
    )
    provide_by_type.__annotations__ = {"value": value_annotation, "return": target_type}
    return _build_di_provider(provide_by_type, key=target_type, kind="type", scope=scope, sync_to_thread=False)
