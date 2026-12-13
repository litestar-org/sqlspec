"""Core SQLSpec registry and session management entry point."""

import asyncio
import atexit
import sys
import weakref
from collections.abc import Awaitable, Coroutine, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Self, TypeGuard, cast, overload

from mypy_extensions import mypyc_attr
from typing_extensions import TypeVar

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
from sqlspec.core.cache import (
    CacheConfig,
    get_cache_config,
    get_cache_statistics,
    log_cache_stats,
    reset_stats_only,
    update_cache_config,
)
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events._channel import AsyncEventChannel, SyncEventChannel
from sqlspec.observability._runtime import ObservabilityRuntime
from sqlspec.typing import ConnectionT
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from pathlib import Path
    from types import TracebackType
    from uuid import UUID

    from sqlspec.core.parameters._declared import ParameterDeclaration
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver._routing import AsyncDriverT, AsyncRoutingSession, SyncDriverT, SyncRoutingSession
    from sqlspec.loader import SQLFileLoader
    from sqlspec.observability._config import ObservabilityConfig
    from sqlspec.observability._diagnostics import TelemetryDiagnostics
    from sqlspec.typing import PoolT
    from sqlspec.utils.tenant._context import TenantContextPayload


__all__ = ("SQLSpec", "coerce_sqlspec")

logger = get_logger()
ContextValueT = TypeVar("ContextValueT")


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class SQLSpec:
    """Configuration manager and registry for database connections and pools."""

    __slots__ = ("__weakref__", "_configs", "_loader", "_loader_runtime", "_observability_config")

    _live_instances: "ClassVar[weakref.WeakSet[SQLSpec]]" = weakref.WeakSet()
    _atexit_registered: ClassVar[bool] = False

    def __init__(
        self, *, loader: "SQLFileLoader | None" = None, observability_config: "ObservabilityConfig | None" = None
    ) -> None:
        self._configs: dict[int, DatabaseConfigProtocol[Any, Any, Any]] = {}
        SQLSpec._live_instances.add(self)
        if not SQLSpec._atexit_registered:
            atexit.register(SQLSpec._cleanup_all_sync_pools)
            SQLSpec._atexit_registered = True
        self._observability_config = observability_config
        self._loader_runtime: ObservabilityRuntime | None = None
        self._loader = loader
        if self._loader is not None:
            self._loader.set_observability_runtime(self._ensure_loader_runtime())

    async def __aenter__(self) -> Self:
        """Async context manager entry."""
        return self

    async def __aexit__(
        self, _exc_type: "type[BaseException] | None", _exc_val: "BaseException | None", _exc_tb: "TracebackType | None"
    ) -> None:
        """Async context manager exit with automatic cleanup."""
        await self.close_all_pools()

    @property
    def configs(self) -> "dict[int, DatabaseConfigProtocol[Any, Any, Any]]":
        """Access the registry of database configurations.

        Returns:
            Dictionary mapping config instance IDs to config instances.
        """
        return self._configs

    @property
    def loader(self) -> "SQLFileLoader":
        """Access the SQL file loader.

        Returns:
            The configured or lazily initialized SQL file loader.
        """
        return self._ensure_loader()

    @overload
    def add_config(self, config: "SyncConfigT") -> "SyncConfigT": ...
    @overload
    def add_config(self, config: "AsyncConfigT") -> "AsyncConfigT": ...
    def add_config(self, config: "SyncConfigT | AsyncConfigT") -> "SyncConfigT | AsyncConfigT":
        """Add a configuration instance to the registry.

        Args:
            config: The configuration instance to add.

        Returns:
            The same configuration instance (it IS the handle).
        """
        config_id = id(config)
        if config_id in self._configs:
            logger.debug("Configuration for %s already exists. Overwriting.", config.__class__.__name__)
        config.attach_observability(self._observability_config)
        self._configs[config_id] = config
        return config

    @overload
    def get_connection(
        self, config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> "ConnectionT": ...
    @overload
    def get_connection(
        self, config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> "Awaitable[ConnectionT]": ...
    def get_connection(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
    ) -> "ConnectionT | Awaitable[ConnectionT]":
        """Get a database connection for the specified configuration.

        Args:
            config: The configuration instance.

        Returns:
            A database connection or an awaitable yielding a connection.
        """
        self._ensure_registered(config)

        return config.create_connection()

    @overload
    def get_session(
        self, config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> "DriverT": ...
    @overload
    def get_session(
        self, config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> "Awaitable[DriverT]": ...
    def get_session(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
    ) -> "DriverT | Awaitable[DriverT]":
        """Get a database session (driver adapter) for the specified configuration.

        Args:
            config: The configuration instance.

        Returns:
            A driver adapter instance or an awaitable yielding one.
        """
        self._ensure_registered(config)

        connection_obj = self.get_connection(config)

        if isinstance(connection_obj, Awaitable):
            async_config = cast(
                "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]", config
            )
            return self._driver_from_async_connection(async_config, connection_obj)  # pyright: ignore

        driver = config.driver_type(  # pyright: ignore
            connection=connection_obj, statement_config=config.statement_config, driver_features=config.driver_features
        )
        return config._prepare_driver(driver)  # pyright: ignore

    @overload
    def provide_connection(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        **kwargs: Any,
    ) -> "AbstractContextManager[ConnectionT]": ...
    @overload
    def provide_connection(
        self,
        config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[ConnectionT]": ...
    def provide_connection(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        **kwargs: Any,
    ) -> "AbstractContextManager[ConnectionT] | AbstractAsyncContextManager[ConnectionT]":
        """Create and provide a database connection from the specified configuration.

        Args:
            config: The configuration instance.
            *args: Positional arguments to pass to the config's provide_connection.
            **kwargs: Keyword arguments to pass to the config's provide_connection.

        Returns:
            A sync or async context manager yielding a connection.
        """
        self._ensure_registered(config)

        connection_context = config.provide_connection(*args, **kwargs)
        runtime = config.get_observability_runtime()
        if not runtime.has_session_lifecycle:
            return connection_context

        config_is_async = getattr(config, "is_async", None)
        is_async = (
            config_is_async if type(config_is_async) is bool else self._is_async_context_manager(connection_context)
        )
        if is_async:
            return _RuntimeAsyncContext(cast("AbstractAsyncContextManager[Any]", connection_context), runtime)

        return _RuntimeSyncContext(cast("AbstractContextManager[Any]", connection_context), runtime)

    @overload
    def provide_session(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[DriverT]": ...
    @overload
    def provide_session(
        self,
        config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[DriverT]": ...
    def provide_session(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[DriverT] | AbstractAsyncContextManager[DriverT]":
        """Create and provide a database session from the specified configuration.

        Args:
            config: The configuration instance.
            *args: Positional arguments to pass to the config's provide_session.
            statement_config: Statement configuration override.
            tenant: Tenant identity or payload; None inherits the current scope.
            bypass_tenant: Explicitly bypass tenant setup for this session.
            **kwargs: Keyword arguments to pass to the config's provide_session.

        Returns:
            A sync or async context manager yielding a driver adapter instance.
        """
        self._ensure_registered(config)

        if statement_config is not None or tenant is not None or bypass_tenant:
            call_kwargs = dict(kwargs) if kwargs else {}
            if statement_config is not None:
                call_kwargs["statement_config"] = statement_config
            if tenant is not None:
                call_kwargs["tenant"] = tenant
            if bypass_tenant:
                call_kwargs["bypass_tenant"] = True
            session_context = config.provide_session(*args, **call_kwargs)
        elif kwargs:
            session_context = config.provide_session(*args, **kwargs)
        else:
            session_context = config.provide_session(*args)
        runtime = config.get_observability_runtime()
        if not runtime.has_session_lifecycle and isinstance(
            config, (SyncDatabaseConfig, AsyncDatabaseConfig, NoPoolSyncConfig, NoPoolAsyncConfig)
        ):
            return session_context

        config_is_async = getattr(config, "is_async", None)
        is_async = config_is_async if type(config_is_async) is bool else self._is_async_context_manager(session_context)
        if is_async:
            return _RuntimeAsyncContext(cast("AbstractAsyncContextManager[Any]", session_context), runtime, config)

        return _RuntimeSyncContext(cast("AbstractContextManager[Any]", session_context), runtime, config)

    @overload
    def provide_replica_connection(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> "AbstractContextManager[ConnectionT]": ...
    @overload
    def provide_replica_connection(
        self,
        config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[ConnectionT]": ...
    def provide_replica_connection(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> "AbstractContextManager[ConnectionT] | AbstractAsyncContextManager[ConnectionT]":
        """Provide a replica connection with lifecycle events owned by the selected configuration.

        Args:
            config: Configuration instance owning the replica topology.
            *args: Positional arguments forwarded to the read provider.
            replica_group: Named replica group, or the default group.
            **kwargs: Additional read provider arguments.

        Returns:
            A context manager yielding the selected connection.
        """
        self._ensure_registered(config)
        context = config.provide_replica_connection(*args, replica_group=replica_group, **kwargs)
        if self._is_async_context_manager(context):
            return _RuntimeReadAsyncContext[ConnectionT](context, session=False)
        return _RuntimeReadSyncContext[ConnectionT](cast("AbstractContextManager[ConnectionT]", context), session=False)

    @overload
    def provide_replica_session(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[DriverT]": ...
    @overload
    def provide_replica_session(
        self,
        config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[DriverT]": ...
    def provide_replica_session(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        *args: Any,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[DriverT] | AbstractAsyncContextManager[DriverT]":
        """Provide a replica session with lifecycle events owned by the selected configuration.

        Args:
            config: Configuration instance owning the replica topology.
            *args: Positional arguments forwarded to the read provider.
            replica_group: Named replica group, or the default group.
            statement_config: Statement configuration override.
            tenant: Tenant identity or payload for the selected session.
            bypass_tenant: Explicitly bypass tenant setup.
            **kwargs: Additional read provider arguments.

        Returns:
            A context manager yielding the selected session.
        """
        self._ensure_registered(config)
        context = config.provide_replica_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )
        if self._is_async_context_manager(context):
            return _RuntimeReadAsyncContext[DriverT](context, session=True)
        return _RuntimeReadSyncContext[DriverT](cast("AbstractContextManager[DriverT]", context), session=True)

    @overload
    def provide_routing_session(
        self,
        config: "SyncDatabaseConfig[ConnectionT, PoolT, SyncDriverT] | NoPoolSyncConfig[ConnectionT, SyncDriverT]",
        *,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
    ) -> "SyncRoutingSession[SyncDriverT]": ...
    @overload
    def provide_routing_session(
        self,
        config: "AsyncDatabaseConfig[ConnectionT, PoolT, AsyncDriverT] | NoPoolAsyncConfig[ConnectionT, AsyncDriverT]",
        *,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
    ) -> "AsyncRoutingSession[AsyncDriverT]": ...
    def provide_routing_session(
        self,
        config: "SyncDatabaseConfig[ConnectionT, PoolT, SyncDriverT] | NoPoolSyncConfig[ConnectionT, SyncDriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, AsyncDriverT] | NoPoolAsyncConfig[ConnectionT, AsyncDriverT]",
        *,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
    ) -> "SyncRoutingSession[SyncDriverT] | AsyncRoutingSession[AsyncDriverT]":
        """Create a lazy routing session managed by this registry.

        Args:
            config: Configuration instance owning the replica topology.
            replica_group: Replica group used for eligible reads.
            statement_config: Statement configuration override.
            tenant: Tenant identity or payload for physical checkouts.
            bypass_tenant: Explicitly bypass tenant setup.

        Returns:
            A lazy routing facade preserving the configured driver type.
        """
        self._ensure_registered(config)
        session = config.provide_routing_session(
            replica_group=replica_group, statement_config=statement_config, tenant=tenant, bypass_tenant=bypass_tenant
        )
        session._registry_lifecycle = True
        return session

    @overload
    def get_pool(
        self, config: "NoPoolSyncConfig[ConnectionT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT]"
    ) -> None: ...
    @overload
    def get_pool(self, config: "SyncDatabaseConfig[ConnectionT, PoolT, DriverT]") -> "type[PoolT]": ...
    @overload
    def get_pool(self, config: "AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]") -> "Awaitable[type[PoolT]]": ...
    def get_pool(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
    ) -> "type[PoolT] | Awaitable[type[PoolT]] | None":
        """Get the connection pool for the specified configuration.

        Args:
            config: The configuration instance.

        Returns:
            The connection pool, an awaitable yielding the pool, or None if not supported.
        """
        self._ensure_registered(config)

        if config.supports_connection_pooling:
            return cast("type[PoolT] | Awaitable[type[PoolT]]", config.create_pool())
        return None

    @overload
    def close_pool(
        self, config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> None: ...
    @overload
    def close_pool(
        self, config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]"
    ) -> "Awaitable[None]": ...
    def close_pool(
        self,
        config: "NoPoolSyncConfig[ConnectionT, DriverT] | SyncDatabaseConfig[ConnectionT, PoolT, DriverT] | NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
    ) -> "Awaitable[None] | None":
        """Close the connection pool for the specified configuration.

        Args:
            config: The configuration instance.

        Returns:
            None, or an awaitable if closing an async pool.
        """
        self._ensure_registered(config)

        if config.supports_connection_pooling:
            return config.close_pool()
        return None

    async def close_all_pools(self) -> None:
        """Explicitly close all connection pools (async and sync).

        This method should be called before application shutdown for proper cleanup.
        """
        cleanup_tasks = []
        sync_configs: list[DatabaseConfigProtocol[Any, Any, Any]] = []

        for config in tuple(self._configs.values()):
            if config.supports_connection_pooling:
                try:
                    if config.is_async:
                        close_pool_awaitable = config.close_pool()
                        if close_pool_awaitable is not None:
                            cleanup_tasks.append(cast("Coroutine[Any, Any, None]", close_pool_awaitable))  # pyright: ignore
                    else:
                        sync_configs.append(config)  # pyright: ignore
                except Exception as e:
                    logger.debug("Failed to prepare cleanup for config %s: %s", config.__class__.__name__, e)

        async_failures: list[str] = []
        if cleanup_tasks:
            try:
                await asyncio.gather(*cleanup_tasks, return_exceptions=True)  # pyright: ignore
            except Exception as e:
                async_failures.append(str(e))

        for config in sync_configs:  # pyright: ignore
            failure = self._safe_close_pool(config)
            if failure is not None:
                async_failures.append(failure)

        if cleanup_tasks or sync_configs or async_failures:
            summary: dict[str, object] = {
                "async_pools": len(cleanup_tasks),
                "sync_pools": len(sync_configs),
                "failures": async_failures,
            }
            logger.debug("Pool cleanup completed.", extra=summary)

    @overload
    def event_channel(self, config: "type[SyncConfigT]") -> "SyncEventChannel": ...
    @overload
    def event_channel(self, config: "type[AsyncConfigT]") -> "AsyncEventChannel": ...
    @overload
    def event_channel(
        self, config: "SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]"
    ) -> "SyncEventChannel": ...
    @overload
    def event_channel(
        self, config: "AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]"
    ) -> "AsyncEventChannel": ...
    def event_channel(
        self,
        config: "type[SyncConfigT | AsyncConfigT] | SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any] | AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]",
    ) -> "SyncEventChannel | AsyncEventChannel":
        """Create an event channel for the provided configuration.

        Returns SyncEventChannel for sync configs, AsyncEventChannel for async configs.

        Args:
            config: A registered database configuration instance or type.

        Returns:
            The appropriate event channel type for the configuration.
        """
        if isinstance(config, type):
            config_obj: DatabaseConfigProtocol[Any, Any, Any] | None = None
            for registered_config in tuple(self._configs.values()):
                if isinstance(registered_config, config):
                    config_obj = registered_config
                    break
            if config_obj is None:
                msg = f"Configuration {config.__name__} is not registered"
                raise ImproperConfigurationError(msg)
            if config_obj.is_async:
                return AsyncEventChannel(config_obj)  # type: ignore[arg-type]
            return SyncEventChannel(config_obj)  # type: ignore[arg-type]
        if config.is_async:
            return AsyncEventChannel(config)  # type: ignore[arg-type]
        return SyncEventChannel(config)  # type: ignore[arg-type]

    def telemetry_snapshot(self) -> "dict[str, Any]":
        """Return aggregated diagnostics across all registered configurations."""
        from sqlspec.observability._diagnostics import TelemetryDiagnostics

        diagnostics = TelemetryDiagnostics()
        if self._loader_runtime is not None:
            loader_metrics = self._loader_runtime.metrics_snapshot()
            if loader_metrics:
                diagnostics.add_metric_snapshot(loader_metrics)
        seen: set[int] = set()
        configurations = tuple(self._configs.values())
        for config in sorted(configurations, key=lambda item: not bool(item.replica_groups)):
            self._collect_replica_telemetry(config, diagnostics, seen)
        return diagnostics.snapshot()

    @staticmethod
    def get_cache_config() -> CacheConfig:
        """Get the current global cache configuration.

        Returns:
            The current cache configuration.
        """
        return get_cache_config()

    @staticmethod
    def update_cache_config(config: CacheConfig) -> None:
        """Update the global cache configuration.

        Args:
            config: The new cache configuration to apply.
        """
        update_cache_config(config)

    @staticmethod
    def get_cache_stats() -> "dict[str, Any]":
        """Get current cache statistics.

        Returns:
            Cache statistics object with detailed metrics.
        """
        return get_cache_statistics()

    @staticmethod
    def reset_stats_only() -> None:
        """Reset cache statistics without clearing cached data."""
        reset_stats_only()

    @staticmethod
    def log_cache_stats() -> None:
        """Log current cache statistics using the configured logger."""
        log_cache_stats()

    @staticmethod
    def configure_cache(
        *,
        sql_cache_size: int | None = None,
        fragment_cache_size: int | None = None,
        optimized_cache_size: int | None = None,
        compiled_cache_enabled: bool | None = None,
        sql_cache_enabled: bool | None = None,
        fragment_cache_enabled: bool | None = None,
        optimized_cache_enabled: bool | None = None,
    ) -> None:
        """Update cache configuration with partial values.

        Args:
            sql_cache_size: Size of the statement/builder cache.
            fragment_cache_size: Size of the expression/parameter/file cache.
            optimized_cache_size: Size of the optimized expression cache.
            compiled_cache_enabled: Master switch for namespaced and compiled SQL caches.
            sql_cache_enabled: Enable/disable statement and builder cache.
            fragment_cache_enabled: Enable/disable expression/parameter/file cache.
            optimized_cache_enabled: Enable/disable optimized expression cache.
        """
        current_config = get_cache_config()
        update_cache_config(
            CacheConfig(
                compiled_cache_enabled=compiled_cache_enabled
                if compiled_cache_enabled is not None
                else current_config.compiled_cache_enabled,
                sql_cache_size=sql_cache_size if sql_cache_size is not None else current_config.sql_cache_size,
                fragment_cache_size=fragment_cache_size
                if fragment_cache_size is not None
                else current_config.fragment_cache_size,
                optimized_cache_size=optimized_cache_size
                if optimized_cache_size is not None
                else current_config.optimized_cache_size,
                sql_cache_enabled=sql_cache_enabled
                if sql_cache_enabled is not None
                else current_config.sql_cache_enabled,
                fragment_cache_enabled=fragment_cache_enabled
                if fragment_cache_enabled is not None
                else current_config.fragment_cache_enabled,
                optimized_cache_enabled=optimized_cache_enabled
                if optimized_cache_enabled is not None
                else current_config.optimized_cache_enabled,
            )
        )

    def load_sql_files(self, *paths: "str | Path") -> None:
        """Load SQL files from paths or directories.

        Args:
            *paths: One or more file paths or directory paths to load.
        """
        loader = self._ensure_loader()
        loader.load_sql(*paths)
        logger.debug("Loaded SQL files: %s", paths)

    def add_named_sql(
        self,
        name: str,
        sql: str,
        dialect: "str | None" = None,
        parameters: "Sequence[ParameterDeclaration] | None" = None,
    ) -> None:
        """Add a named SQL query directly.

        Args:
            name: Name for the SQL query.
            sql: Raw SQL content.
            dialect: Optional dialect for the SQL statement.
            parameters: Optional declared parameter metadata for the query.
        """
        loader = self._ensure_loader()
        loader.add_named_sql(name, sql, dialect, parameters)
        logger.debug("Added named SQL: %s", name)

    def get_sql(self, name: str, **slots: Any) -> "SQL":
        """Get a SQL object by name, filling its slots.

        Args:
            name: Name of the statement from SQL file comments.
                Hyphens in names are converted to underscores.
            **slots: Values for the statement's ``/* slot: name */`` markers: a ``str``,
                a sqlglot expression, or a ``SQL`` object whose named parameters are bound.

        Returns:
            SQL object ready for execution.
        """
        return self._ensure_loader().get_sql(name, **slots)

    def get_query_parameters(self, name: str) -> "tuple[ParameterDeclaration, ...]":
        """Get declared parameter metadata for a query.

        Args:
            name: Name of the statement from SQL file comments.
                Hyphens in names are converted to underscores.

        Returns:
            Tuple of declared parameters; empty if the query declares none.
        """
        return self._ensure_loader().get_query_parameters(name)

    def list_sql_queries(self) -> "list[str]":
        """List all available query names.

        Returns:
            Sorted list of query names.
        """
        if self._loader is None:
            return []
        return self._loader.list_queries()

    def has_sql_query(self, name: str) -> bool:
        """Check if a SQL query exists.

        Args:
            name: Query name to check.

        Returns:
            True if the query exists in the loader.
        """
        if self._loader is None:
            return False
        return self._loader.has_query(name)

    def clear_sql_cache(self) -> None:
        """Clear the SQL file cache."""
        if self._loader is not None:
            self._loader.clear_cache()
            logger.debug("Cleared SQL cache")

    def reload_sql_files(self, *, reload: bool = False) -> None:
        """Reload all SQL files.

        Args:
            reload: Reload currently tracked files after clearing the cache.
        """
        if self._loader is None:
            return
        if reload:
            changed_files = self._loader._reload_changed_files()
            logger.debug("Reloaded %d changed SQL files", len(changed_files))
            return
        self._loader.clear_cache()
        logger.debug("Cleared SQL cache for reload")

    def get_sql_files(self) -> "list[str]":
        """Get list of loaded SQL files.

        Returns:
            Sorted list of file paths.
        """
        if self._loader is None:
            return []
        return self._loader.list_files()

    @staticmethod
    def _collect_replica_telemetry(
        config: "DatabaseConfigProtocol[Any, Any, Any]", diagnostics: "TelemetryDiagnostics", seen: set[int]
    ) -> None:
        runtime = config.get_observability_runtime()
        base_key = runtime.diagnostics_key
        if id(config) not in seen:
            seen.add(id(config))
            diagnostics.add_lifecycle_snapshot(base_key, runtime.lifecycle_snapshot())
            diagnostics.add_metric_snapshot(runtime.metrics_snapshot())
        for group_name, group in config.replica_groups.items():
            for index, replica in enumerate(group.configs):
                if id(replica) in seen:
                    continue
                seen.add(id(replica))
                replica_runtime = replica.get_observability_runtime()
                prefix = (
                    f"{base_key}:replica:{index}"
                    if group_name == "default"
                    else f"{base_key}:replica:{group_name}:{index}"
                )
                original_prefix = f"{replica_runtime.diagnostics_key}."
                lifecycle = {
                    f"{prefix}.{key.removeprefix(original_prefix)}": value
                    for key, value in replica_runtime.lifecycle_snapshot().items()
                }
                metrics = {
                    f"{prefix}.{key.removeprefix(original_prefix)}": value
                    for key, value in replica_runtime.metrics_snapshot().items()
                }
                diagnostics.add_lifecycle_snapshot(prefix, lifecycle)
                diagnostics.add_metric_snapshot(metrics)

    def _ensure_registered(
        self,
        config: "NoPoolSyncConfig[Any, Any] | SyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any] | AsyncDatabaseConfig[Any, Any, Any]",
    ) -> None:
        """Register the configuration when it is not already tracked."""
        if id(config) not in self._configs:
            self.add_config(config)

    def _ensure_loader_runtime(self) -> ObservabilityRuntime:
        if self._loader_runtime is None:
            self._loader_runtime = ObservabilityRuntime(self._observability_config, config_name="SQLFileLoader")
        return self._loader_runtime

    def _ensure_loader(self) -> "SQLFileLoader":
        if self._loader is None:
            from sqlspec.loader import SQLFileLoader

            self._loader = SQLFileLoader(runtime=self._ensure_loader_runtime())
        return self._loader

    async def _driver_from_async_connection(
        self,
        config: "NoPoolAsyncConfig[ConnectionT, DriverT] | AsyncDatabaseConfig[ConnectionT, PoolT, DriverT]",
        connection_obj: "Awaitable[ConnectionT]",
    ) -> "DriverT":
        resolved_connection = await connection_obj
        driver = config.driver_type(  # pyright: ignore
            connection=resolved_connection,
            statement_config=config.statement_config,
            driver_features=config.driver_features,
        )
        return config._prepare_driver(driver)  # pyright: ignore

    @classmethod
    def _cleanup_all_sync_pools(cls) -> None:
        """Walk every live SQLSpec and drain its sync pools at process exit."""
        for instance in list(cls._live_instances):
            instance._cleanup_sync_pools()  # pyright: ignore[reportPrivateUsage]

        duckdb_types = sys.modules.get("sqlspec.adapters.duckdb._typing")
        if duckdb_types is not None:
            duckdb_types.detach_connection_methods()

    def _cleanup_sync_pools(self) -> None:
        """Clean up only synchronous connection pools at exit."""
        cleaned_count = 0
        failed_configs: list[str] = []

        for config in tuple(self._configs.values()):
            if config.supports_connection_pooling and not config.is_async:
                failure = self._safe_close_pool(config)
                if failure is None:
                    cleaned_count += 1
                else:
                    failed_configs.append(failure)

        if cleaned_count or failed_configs:
            summary: dict[str, object] = {"cleaned_pools": cleaned_count, "failed_pools": len(failed_configs)}
            if failed_configs:
                summary["failures"] = failed_configs
            logger.debug("Sync pool cleanup completed.", extra=summary)

    @staticmethod
    def _safe_close_pool(config: "DatabaseConfigProtocol[Any, Any, Any]") -> "str | None":
        """Close a pool, returning an error string when it fails."""
        try:
            config.close_pool()
        except Exception as exc:  # pragma: no cover
            return f"{config.__class__.__name__}: {exc}"
        return None

    @staticmethod
    def _is_async_context_manager(obj: Any) -> TypeGuard[AbstractAsyncContextManager[Any]]:
        return isinstance(obj, AbstractAsyncContextManager)


def coerce_sqlspec(
    sqlspec: "SQLSpec | DatabaseConfigProtocol[Any, Any, Any] | Sequence[DatabaseConfigProtocol[Any, Any, Any]]",
    *,
    loader: "SQLFileLoader | None" = None,
) -> SQLSpec:
    """Normalize a SQLSpec registry, single config, or config sequence into SQLSpec.

    Args:
        sqlspec: Existing SQLSpec registry, a single database configuration, or a
            sequence of database configurations.
        loader: Optional SQL file loader attached when creating a registry or when
            an existing registry has not initialized a loader yet.

    Returns:
        Normalized SQLSpec registry containing the provided configurations.

    Raises:
        ImproperConfigurationError: ``sqlspec`` is not a SQLSpec registry, database
            configuration, or sequence of database configurations.
    """
    if isinstance(sqlspec, SQLSpec):
        if loader is not None and sqlspec._loader is None:
            loader.set_observability_runtime(sqlspec._ensure_loader_runtime())
            sqlspec._loader = loader
        return sqlspec
    if isinstance(sqlspec, DatabaseConfigProtocol):
        registry = SQLSpec(loader=loader)
        registry.add_config(cast("Any", sqlspec))
        return registry
    if isinstance(sqlspec, Sequence) and not isinstance(sqlspec, (str, bytes, bytearray)):
        registry = SQLSpec(loader=loader)
        for item in sqlspec:
            if not isinstance(item, DatabaseConfigProtocol):
                msg = (
                    "SQLSpecPlugin expects a SQLSpec instance, a database configuration, "
                    "or a sequence of database configurations"
                )
                raise ImproperConfigurationError(msg)
            registry.add_config(cast("Any", item))
        return registry
    msg = "SQLSpecPlugin expects a SQLSpec instance, a database configuration, or a sequence of database configurations"
    raise ImproperConfigurationError(msg)


@mypyc_attr(allow_interpreted_subclasses=False)
class _RuntimeSyncContext(Generic[ContextValueT]):
    __slots__ = ("_config", "_context", "_runtime", "_value")

    def __init__(
        self,
        context: "AbstractContextManager[Any]",
        runtime: "ObservabilityRuntime",
        config: "DatabaseConfigProtocol[Any, Any, Any] | None" = None,
    ) -> None:
        self._context = context
        self._runtime = runtime
        self._config = config
        self._value: Any | None = None

    def __enter__(self) -> ContextValueT:
        value = self._context.__enter__()
        config = self._config
        if config is not None:
            driver: Any = None
            raw_connection: Any | None = None
            connection_created = False
            try:
                prepared: Any = (
                    value
                    if getattr(value, "_observability", None) is self._runtime
                    else cast("Any", config)._prepare_driver(value)
                )
                driver = prepared
                raw_connection = prepared.connection
                if raw_connection is not None and raw_connection is not _CLOSED_CONNECTION:
                    self._runtime.emit_connection_create_sync(raw_connection)
                    connection_created = True
                self._runtime.emit_session_start_sync(prepared)
            except BaseException as exc:
                self._value = None
                try:
                    try:
                        self._context.__exit__(type(exc), exc, exc.__traceback__)
                    finally:
                        if (
                            connection_created
                            and raw_connection is not None
                            and raw_connection is not _CLOSED_CONNECTION
                        ):
                            self._runtime.emit_connection_destroy_sync(raw_connection)
                finally:
                    if driver is not None:
                        driver._mark_closed()
                raise
            self._value = prepared
            return cast("ContextValueT", prepared)

        try:
            self._runtime.emit_connection_create_sync(value)
        except BaseException as exc:
            self._value = None
            self._context.__exit__(type(exc), exc, exc.__traceback__)
            raise
        self._value = value
        return cast("ContextValueT", value)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        value = self._value
        raw_connection = value.connection if value is not None and self._config is not None else None
        try:
            return self._context.__exit__(exc_type, exc_val, exc_tb)
        finally:
            self._value = None
            if value is not None:
                if self._config is None:
                    if value is not _CLOSED_CONNECTION:
                        self._runtime.emit_connection_destroy_sync(value)
                else:
                    try:
                        try:
                            self._runtime.emit_session_end_sync(value)
                        finally:
                            if raw_connection is not None and raw_connection is not _CLOSED_CONNECTION:
                                self._runtime.emit_connection_destroy_sync(raw_connection)
                    finally:
                        if value.connection is not _CLOSED_CONNECTION:
                            value._mark_closed()


@mypyc_attr(allow_interpreted_subclasses=False)
class _RuntimeAsyncContext(Generic[ContextValueT]):
    __slots__ = ("_config", "_context", "_runtime", "_value")

    def __init__(
        self,
        context: "AbstractAsyncContextManager[Any]",
        runtime: "ObservabilityRuntime",
        config: "DatabaseConfigProtocol[Any, Any, Any] | None" = None,
    ) -> None:
        self._context = context
        self._runtime = runtime
        self._config = config
        self._value: Any | None = None

    async def __aenter__(self) -> ContextValueT:
        value = await self._context.__aenter__()
        config = self._config
        if config is not None:
            driver: Any = None
            raw_connection: Any | None = None
            connection_created = False
            enter_error: BaseException | None = None
            prepared: Any = None
            try:
                prepared = (
                    value
                    if getattr(value, "_observability", None) is self._runtime
                    else cast("Any", config)._prepare_driver(value)
                )
                driver = prepared
                raw_connection = prepared.connection
                if raw_connection is not None and raw_connection is not _CLOSED_CONNECTION:
                    await self._runtime.emit_connection_create_async(raw_connection)
                    connection_created = True
                await self._runtime.emit_session_start_async(prepared)
            except BaseException as exc:
                enter_error = exc
            if enter_error is not None:
                self._value = None
                try:
                    await self._context.__aexit__(type(enter_error), enter_error, enter_error.__traceback__)
                except BaseException as exc:
                    enter_error = exc
                if connection_created and raw_connection is not None and raw_connection is not _CLOSED_CONNECTION:
                    try:
                        await self._runtime.emit_connection_destroy_async(raw_connection)
                    except BaseException as exc:
                        enter_error = exc
                if driver is not None:
                    driver._mark_closed()
                raise enter_error
            self._value = prepared
            return cast("ContextValueT", prepared)

        create_error: BaseException | None = None
        try:
            await self._runtime.emit_connection_create_async(value)
        except BaseException as exc:
            create_error = exc
        if create_error is not None:
            self._value = None
            await self._context.__aexit__(type(create_error), create_error, create_error.__traceback__)
            raise create_error
        self._value = value
        return cast("ContextValueT", value)

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        value = self._value
        raw_connection = value.connection if value is not None and self._config is not None else None
        exit_error: BaseException | None = None
        suppressed: bool | None = None
        try:
            suppressed = await self._context.__aexit__(exc_type, exc_val, exc_tb)
        except BaseException as exc:
            exit_error = exc
        self._value = None
        if value is not None:
            if self._config is None:
                if value is not _CLOSED_CONNECTION:
                    await self._runtime.emit_connection_destroy_async(value)
            else:
                try:
                    await self._runtime.emit_session_end_async(value)
                except BaseException as exc:
                    exit_error = exc
                if raw_connection is not None and raw_connection is not _CLOSED_CONNECTION:
                    try:
                        await self._runtime.emit_connection_destroy_async(raw_connection)
                    except BaseException as exc:
                        exit_error = exc
                if value.connection is not _CLOSED_CONNECTION:
                    value._mark_closed()
        if exit_error is not None:
            raise exit_error
        return suppressed


@mypyc_attr(allow_interpreted_subclasses=False)
class _RuntimeReadSyncContext(Generic[ContextValueT]):
    __slots__ = ("_context", "_runtime", "_session", "_value")

    def __init__(self, context: "AbstractContextManager[Any]", *, session: bool = False) -> None:
        self._context = context
        self._session = session
        self._runtime: ObservabilityRuntime | None = None
        self._value: Any = None

    def __enter__(self) -> ContextValueT:
        value = self._context.__enter__()
        receipt = getattr(self._context, "_selection_receipt", None)
        selected = getattr(receipt, "config", None)
        if selected is None:
            error = ImproperConfigurationError("Read provider did not publish the selected configuration")
            self._context.__exit__(type(error), error, error.__traceback__)
            raise error
        runtime = selected.get_observability_runtime()
        connection = value.connection if self._session else value
        connection_created = False
        try:
            if connection is not None and connection is not _CLOSED_CONNECTION:
                runtime.emit_connection_create_sync(connection)
                connection_created = True
            if self._session:
                runtime.emit_session_start_sync(value)
        except BaseException as exc:
            self._value = None
            self._runtime = None
            try:
                try:
                    self._context.__exit__(type(exc), exc, exc.__traceback__)
                finally:
                    if connection_created and connection is not None and connection is not _CLOSED_CONNECTION:
                        runtime.emit_connection_destroy_sync(connection)
            finally:
                if self._session and value.connection is not _CLOSED_CONNECTION:
                    value._mark_closed()
            raise
        self._runtime = runtime
        self._value = value
        return cast("ContextValueT", value)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        value = self._value
        runtime = self._runtime
        connection = value.connection if self._session and value is not None else value
        try:
            return self._context.__exit__(exc_type, exc_val, exc_tb)
        finally:
            self._value = None
            self._runtime = None
            try:
                if runtime is not None:
                    try:
                        if self._session and value is not None:
                            runtime.emit_session_end_sync(value)
                    finally:
                        if connection is not None and connection is not _CLOSED_CONNECTION:
                            runtime.emit_connection_destroy_sync(connection)
            finally:
                if self._session and value is not None and value.connection is not _CLOSED_CONNECTION:
                    value._mark_closed()


@mypyc_attr(allow_interpreted_subclasses=False)
class _RuntimeReadAsyncContext(Generic[ContextValueT]):
    __slots__ = ("_context", "_runtime", "_session", "_value")

    def __init__(self, context: "AbstractAsyncContextManager[Any]", *, session: bool = False) -> None:
        self._context = context
        self._session = session
        self._runtime: ObservabilityRuntime | None = None
        self._value: Any = None

    async def __aenter__(self) -> ContextValueT:
        value = await self._context.__aenter__()
        receipt = getattr(self._context, "_selection_receipt", None)
        selected = getattr(receipt, "config", None)
        if selected is None:
            error = ImproperConfigurationError("Read provider did not publish the selected configuration")
            await self._context.__aexit__(type(error), error, error.__traceback__)
            raise error
        runtime = selected.get_observability_runtime()
        connection = value.connection if self._session else value
        connection_created = False
        enter_error: BaseException | None = None
        try:
            if connection is not None and connection is not _CLOSED_CONNECTION:
                await runtime.emit_connection_create_async(connection)
                connection_created = True
            if self._session:
                await runtime.emit_session_start_async(value)
        except BaseException as exc:
            enter_error = exc
        if enter_error is not None:
            self._value = None
            self._runtime = None
            try:
                await self._context.__aexit__(type(enter_error), enter_error, enter_error.__traceback__)
            except BaseException as exc:
                enter_error = exc
            if connection_created and connection is not None and connection is not _CLOSED_CONNECTION:
                try:
                    await runtime.emit_connection_destroy_async(connection)
                except BaseException as exc:
                    enter_error = exc
            if self._session and value.connection is not _CLOSED_CONNECTION:
                value._mark_closed()
            raise enter_error
        self._runtime = runtime
        self._value = value
        return cast("ContextValueT", value)

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        value = self._value
        runtime = self._runtime
        connection = value.connection if self._session and value is not None else value
        exit_error: BaseException | None = None
        suppressed: bool | None = None
        try:
            suppressed = await self._context.__aexit__(exc_type, exc_val, exc_tb)
        except BaseException as exc:
            exit_error = exc
        self._value = None
        self._runtime = None
        if runtime is not None:
            if self._session and value is not None:
                try:
                    await runtime.emit_session_end_async(value)
                except BaseException as exc:
                    exit_error = exc
            if connection is not None and connection is not _CLOSED_CONNECTION:
                try:
                    await runtime.emit_connection_destroy_async(connection)
                except BaseException as exc:
                    exit_error = exc
        if self._session and value is not None and value.connection is not _CLOSED_CONNECTION:
            value._mark_closed()
        if exit_error is not None:
            raise exit_error
        return suppressed
