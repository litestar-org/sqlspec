"""Compiled helpers for shared configuration runtime behavior."""

import inspect
import threading
from typing import TYPE_CHECKING, Any, TypeVar, final

from mypy_extensions import mypyc_attr

from sqlspec.core.cache import StatementCacheHolder, resolve_statement_cache_size
from sqlspec.core.parameters._types import ParameterStyle, ParameterStyleConfig
from sqlspec.core.statement import StatementConfig
from sqlspec.exceptions import ImproperConfigurationError, RoutingContextError
from sqlspec.utils.routing import RoutingContext, RoutingEntry
from sqlspec.utils.tenant._context import TenantContext, TenantScope

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Awaitable, Callable, Mapping
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from types import TracebackType
    from uuid import UUID

    from sqlspec.storage.pipeline import StorageCapabilities
    from sqlspec.utils.tenant._context import TenantContextPayload


__all__ = (
    "AsyncTenantSessionContext",
    "DriverFeatureHookWrapper",
    "PrimaryReadAsyncContext",
    "PrimaryReadSyncContext",
    "ReadAsyncContext",
    "ReadSelectionReceipt",
    "ReadSyncContext",
    "SyncTenantSessionContext",
    "build_default_statement_config",
    "build_postgres_extension_probe_names",
    "close_async_pool",
    "close_sync_pool",
    "create_async_pool",
    "create_sync_pool",
    "get_reusable_primary_session",
    "is_postgres_extension_active",
    "resolve_postgres_extension_state",
    "resolve_replica_group",
    "resolve_runtime_statement_config",
    "seed_runtime_driver_features",
)

PoolT = TypeVar("PoolT")


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ReadSelectionReceipt:
    """Mutable receipt capturing which configuration served a read checkout."""

    __slots__ = ("config",)

    def __init__(self) -> None:
        self.config: Any = None


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ReadSyncContext:
    """Compiled sync context wrapper pairing a read checkout with its selection receipt."""

    __slots__ = ("_context", "_selection_receipt")

    def __init__(self, context: "AbstractContextManager[Any]", receipt: ReadSelectionReceipt) -> None:
        self._context = context
        self._selection_receipt = receipt

    def __enter__(self) -> Any:
        return self._context.__enter__()

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        return self._context.__exit__(exc_type, exc_val, exc_tb)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ReadAsyncContext:
    """Compiled async context wrapper pairing a read checkout with its selection receipt."""

    __slots__ = ("_context", "_selection_receipt")

    def __init__(self, context: "AbstractAsyncContextManager[Any]", receipt: ReadSelectionReceipt) -> None:
        self._context = context
        self._selection_receipt = receipt

    async def __aenter__(self) -> Any:
        return await self._context.__aenter__()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        return await self._context.__aexit__(exc_type, exc_val, exc_tb)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PrimaryReadSyncContext:
    """Compiled sync context manager recording primary config selection on enter."""

    __slots__ = ("_config", "_context", "_receipt")

    def __init__(self, config: Any, context: "AbstractContextManager[Any]", receipt: ReadSelectionReceipt) -> None:
        self._config = config
        self._context = context
        self._receipt = receipt

    def __enter__(self) -> Any:
        value = self._context.__enter__()
        self._receipt.config = self._config
        return value

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        return self._context.__exit__(exc_type, exc_val, exc_tb)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PrimaryReadAsyncContext:
    """Compiled async context manager recording primary config selection on enter."""

    __slots__ = ("_config", "_context", "_receipt")

    def __init__(self, config: Any, context: "AbstractAsyncContextManager[Any]", receipt: ReadSelectionReceipt) -> None:
        self._config = config
        self._context = context
        self._receipt = receipt

    async def __aenter__(self) -> Any:
        value = await self._context.__aenter__()
        self._receipt.config = self._config
        return value

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        return await self._context.__aexit__(exc_type, exc_val, exc_tb)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SyncTenantSessionContext:
    """Compiled sync context manager keeping an explicit tenant bound through session cleanup."""

    __slots__ = ("_args", "_config", "_kwargs", "_scope", "_session_ctx", "_tenant")

    def __init__(
        self,
        config: Any,
        tenant: "str | UUID | TenantContextPayload",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
    ) -> None:
        self._config = config
        self._tenant = tenant
        self._args = args
        self._kwargs = kwargs
        self._scope: TenantScope | None = None
        self._session_ctx: Any = None

    def __enter__(self) -> Any:
        if self._config.driver_features.get("tenant_strategy") is None:
            msg = "provide_session(tenant=...) requires a configured tenant_strategy"
            raise ImproperConfigurationError(msg)
        scope = TenantContext.scope(self._tenant)
        scope.__enter__()
        self._scope = scope
        try:
            session_ctx = self._config.provide_session(*self._args, **self._kwargs)
            session = session_ctx.__enter__()
        except BaseException as exc:
            self._scope = None
            self._session_ctx = None
            scope.__exit__(type(exc), exc, exc.__traceback__)
            raise
        self._session_ctx = session_ctx
        return session

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        session_ctx = self._session_ctx
        scope = self._scope
        self._session_ctx = None
        self._scope = None
        suppress: Any = False
        try:
            if session_ctx is not None:
                suppress = session_ctx.__exit__(exc_type, exc_val, exc_tb)
        except BaseException as exit_exc:
            if scope is not None:
                scope.__exit__(type(exit_exc), exit_exc, exit_exc.__traceback__)
            raise
        if scope is not None:
            if suppress:
                scope.__exit__(None, None, None)
            else:
                scope.__exit__(exc_type, exc_val, exc_tb)
        return suppress


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class AsyncTenantSessionContext:
    """Compiled async context manager keeping an explicit tenant bound through session cleanup."""

    __slots__ = ("_args", "_config", "_kwargs", "_scope", "_session_ctx", "_tenant")

    def __init__(
        self,
        config: Any,
        tenant: "str | UUID | TenantContextPayload",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
    ) -> None:
        self._config = config
        self._tenant = tenant
        self._args = args
        self._kwargs = kwargs
        self._scope: TenantScope | None = None
        self._session_ctx: Any = None

    async def __aenter__(self) -> Any:
        if self._config.driver_features.get("tenant_strategy") is None:
            msg = "provide_session(tenant=...) requires a configured tenant_strategy"
            raise ImproperConfigurationError(msg)
        scope = TenantContext.scope(self._tenant)
        scope.__enter__()
        self._scope = scope
        try:
            session_ctx = self._config.provide_session(*self._args, **self._kwargs)
            session = await session_ctx.__aenter__()
        except BaseException as exc:
            self._scope = None
            self._session_ctx = None
            scope.__exit__(type(exc), exc, exc.__traceback__)
            raise
        self._session_ctx = session_ctx
        return session

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Any:
        session_ctx = self._session_ctx
        scope = self._scope
        self._session_ctx = None
        self._scope = None
        suppress: Any = False
        try:
            if session_ctx is not None:
                suppress = await session_ctx.__aexit__(exc_type, exc_val, exc_tb)
        except BaseException as exit_exc:
            if scope is not None:
                scope.__exit__(type(exit_exc), exit_exc, exit_exc.__traceback__)
            raise
        if scope is not None:
            if suppress:
                scope.__exit__(None, None, None)
            else:
                scope.__exit__(exc_type, exc_val, exc_tb)
        return suppress


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DriverFeatureHookWrapper:
    """Compiled wrapper adapting driver_features lifecycle callbacks."""

    __slots__ = ("_context_key", "_expects_argument", "_hook_fn")

    def __init__(self, callback: "Callable[..., Any]", context_key: "str | None", expects_argument: bool) -> None:
        self._hook_fn = callback
        self._context_key = context_key
        self._expects_argument = expects_argument

    def __call__(self, context: "dict[str, Any]") -> None:
        if not self._expects_argument:
            self._hook_fn()
            return
        if self._context_key is None:
            self._hook_fn(context)
            return
        self._hook_fn(context.get(self._context_key))


def build_default_statement_config(default_dialect: str) -> StatementConfig:
    """Build the default statement config for a base config class."""
    return StatementConfig(
        dialect=default_dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
        ),
    )


def seed_runtime_driver_features(
    driver_features: "dict[str, Any] | None", storage_capabilities: "dict[str, Any] | StorageCapabilities | None"
) -> "dict[str, Any]":
    """Clone and seed driver feature state used on the runtime hot path."""
    seeded_features = dict(driver_features) if driver_features else {}
    if storage_capabilities is not None:
        seeded_features.setdefault("storage_capabilities", storage_capabilities)
    return seeded_features


def build_postgres_extension_probe_names(driver_features: "dict[str, Any] | None") -> "list[str]":
    """Return enabled PostgreSQL extension names to probe on first connection."""
    if driver_features is None:
        return []

    extensions: list[str] = []
    if driver_features.get("enable_pgvector", False):
        extensions.append("vector")
    if driver_features.get("enable_paradedb", False):
        extensions.append("pg_search")
    if driver_features.get("enable_pg_textsearch", False):
        extensions.append("pg_textsearch")
    return extensions


def resolve_postgres_extension_state(
    statement_config: StatementConfig,
    driver_features: "dict[str, Any] | None",
    detected_extensions: "set[str] | None" = None,
) -> "tuple[StatementConfig, bool, bool]":
    """Resolve detected PostgreSQL extension flags and promoted dialect."""
    detected = detected_extensions or set()
    active_extensions = {name for name in build_postgres_extension_probe_names(driver_features) if name in detected}
    pgvector_available = "vector" in active_extensions
    paradedb_available = "pg_search" in active_extensions
    pg_textsearch_available = "pg_textsearch" in active_extensions

    if driver_features is not None:
        driver_features["active_extensions"] = active_extensions

    original_statement_config = statement_config
    if statement_config.dialect == "postgres":
        if paradedb_available:
            statement_config = statement_config.replace(dialect="paradedb")
        elif pg_textsearch_available:
            statement_config = statement_config.replace(dialect="pg_textsearch")
        elif pgvector_available:
            statement_config = statement_config.replace(dialect="pgvector")

    if statement_config is not original_statement_config and driver_features is not None:
        existing_holder = driver_features.get("_statement_cache_holder")
        if isinstance(existing_holder, StatementCacheHolder):
            driver_features["_statement_cache_holder"] = StatementCacheHolder(
                statement_config, resolve_statement_cache_size(driver_features)
            )

    return statement_config, pgvector_available, paradedb_available


def is_postgres_extension_active(driver_features: "dict[str, Any] | None", extension: str) -> bool:
    """Return True if the named PostgreSQL extension is active in driver_features."""
    if driver_features is None:
        return False
    active = driver_features.get("active_extensions")
    if isinstance(active, (set, frozenset, list, tuple)):
        return extension in active
    return False


def resolve_runtime_statement_config(
    statement_config: StatementConfig | None,
    configured_statement_config: StatementConfig | None,
    default_config: StatementConfig,
) -> StatementConfig:
    """Resolve the effective runtime statement config for a session."""
    if statement_config is not None:
        return statement_config
    if configured_statement_config is not None:
        return configured_statement_config
    return default_config


def create_sync_pool(
    connection_instance: "PoolT | None",
    lock: threading.Lock,
    get_connection_instance: "Callable[[], PoolT | None]",
    create_pool: "Callable[[], PoolT]",
    emit_pool_create_sync: "Callable[[PoolT], None]",
    set_connection_instance: "Callable[[PoolT], None] | None" = None,
    after_create: "Callable[[], None] | None" = None,
) -> PoolT:
    """Create a sync pool once, using the existing lock/emit hooks."""
    if connection_instance is not None:
        return connection_instance

    with lock:
        existing_pool = get_connection_instance()
        if existing_pool is not None:
            if after_create is not None:
                after_create()
            return existing_pool
        pool = create_pool()
        if set_connection_instance is not None:
            set_connection_instance(pool)
        emit_pool_create_sync(pool)
        if after_create is not None:
            after_create()
        return pool


def close_sync_pool(
    connection_instance: "PoolT | None",
    close_pool: "Callable[[], None]",
    emit_pool_destroy_sync: "Callable[[PoolT], None]",
    emit_pool_destroying_sync: "Callable[[PoolT], None] | None" = None,
) -> None:
    """Close a sync pool and emit teardown hooks.

    ``emit_pool_destroying_sync`` fires *before* ``close_pool`` so registered hooks can clear
    pool-checked-out resources that would otherwise block the close.
    """
    if connection_instance is not None and emit_pool_destroying_sync is not None:
        emit_pool_destroying_sync(connection_instance)
    close_pool()
    if connection_instance is not None:
        emit_pool_destroy_sync(connection_instance)


async def create_async_pool(
    connection_instance: "PoolT | None",
    lock: "asyncio.Lock",
    get_connection_instance: "Callable[[], PoolT | None]",
    create_pool: "Callable[[], Awaitable[PoolT]]",
    emit_pool_create_async: "Callable[[PoolT], Awaitable[None] | None]",
    set_connection_instance: "Callable[[PoolT], None] | None" = None,
    after_create: "Callable[[], Awaitable[None] | None] | None" = None,
) -> PoolT:
    """Create an async pool once, using the existing lock/emit hooks."""
    if connection_instance is not None:
        return connection_instance

    async with lock:
        existing_pool = get_connection_instance()
        if existing_pool is not None:
            if after_create is not None:
                after_result = after_create()
                if inspect.isawaitable(after_result):
                    await after_result
            return existing_pool
        pool = await create_pool()
        if set_connection_instance is not None:
            set_connection_instance(pool)
        result = emit_pool_create_async(pool)
        if inspect.isawaitable(result):
            await result
        if after_create is not None:
            after_result = after_create()
            if inspect.isawaitable(after_result):
                await after_result
        return pool


async def close_async_pool(
    connection_instance: "PoolT | None",
    close_pool: "Callable[[], Awaitable[None]]",
    emit_pool_destroy_async: "Callable[[PoolT], Awaitable[None] | None]",
    emit_pool_destroying_async: "Callable[[PoolT], Awaitable[None] | None] | None" = None,
) -> None:
    """Close an async pool and emit teardown hooks.

    ``emit_pool_destroying_async`` fires *before* ``close_pool`` so async lifecycle
    hooks can complete
    teardown before the pool drains its sessions.
    """
    if connection_instance is not None and emit_pool_destroying_async is not None:
        result = emit_pool_destroying_async(connection_instance)
        if inspect.isawaitable(result):
            await result
    await close_pool()
    if connection_instance is not None:
        result = emit_pool_destroy_async(connection_instance)
        if inspect.isawaitable(result):
            await result


def get_reusable_primary_session(primary: Any, *, session: bool, kwargs: "Mapping[str, Any]") -> Any:
    """Return an active reusable primary session when the read call can share it."""
    if (
        not session
        or kwargs.get("read_only_session")
        or kwargs.get("follower_reads")
        or primary.driver_features.get("read_only_session")
        or primary.driver_features.get("enable_follower_reads")
    ):
        return None
    return RoutingContext._current_reusable_primary_session(primary)


def resolve_replica_group(
    bind_key: "str | None", replica_groups: "Mapping[str, Any]", replica_group: "str | None"
) -> "tuple[Any | None, RoutingEntry | None]":
    """Resolve the active replica group and routing entry for a read checkout."""
    entry = RoutingContext.get_entry(bind_key)
    if replica_group is None and entry is not None and (entry.mode == "primary" or entry.pinned_by_write):
        return None, entry
    effective_group = replica_group if replica_group is not None else entry.replica_group if entry is not None else None
    if not replica_groups and effective_group is None:
        return None, entry
    group_key = effective_group if effective_group is not None else "default"
    if group_key in replica_groups:
        return replica_groups[group_key], entry
    if effective_group is None and (entry is None or entry.mode != "replica"):
        return None, entry
    msg = f"Unknown replica group {group_key!r}; available groups: {sorted(replica_groups)}"
    raise RoutingContextError(msg)
