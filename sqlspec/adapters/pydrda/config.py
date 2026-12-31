"""IBM Db2 DRDA (pydrda) database configuration."""

import contextlib
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pydrda._typing import (
    PydrdaAsyncConnection,
    PydrdaAsyncCursor,
    PydrdaAsyncRawCursor,
    PydrdaAsyncSessionContext,
    PydrdaRawCursor,
    PydrdaSyncConnection,
    PydrdaSyncCursor,
    PydrdaSyncSessionContext,
)
from sqlspec.adapters.pydrda.core import (
    apply_driver_features,
    build_connection_config,
    default_statement_config,
    resolve_connection_overrides,
    validate_async_pool_options,
)
from sqlspec.adapters.pydrda.driver import (
    PydrdaAsyncDriver,
    PydrdaAsyncExceptionHandler,
    PydrdaSyncDriver,
    PydrdaSyncExceptionHandler,
)
from sqlspec.adapters.pydrda.migrations import PydrdaAsyncMigrationTracker, PydrdaSyncMigrationTracker
from sqlspec.adapters.pydrda.pool import PydrdaAsyncConnectionPool, PydrdaSyncConnectionPool
from sqlspec.adapters.pydrda.tenant import (
    PydrdaAsyncGlobalVariableStrategy,
    PydrdaAsyncTenantLease,
    PydrdaSyncGlobalVariableStrategy,
    PydrdaSyncTenantLease,
)
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver import (
    AsyncPoolConnectionContext,
    AsyncPoolSessionFactory,
    SyncPoolConnectionContext,
    SyncPoolSessionFactory,
)
from sqlspec.exceptions import ImproperConfigurationError, with_cause
from sqlspec.extensions.events import EventRuntimeHints

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from sqlspec.core import StatementConfig
    from sqlspec.core.tenant import AsyncTenantStrategy, SyncTenantStrategy, TenantStrategyShorthand
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "PydrdaAsyncConfig",
    "PydrdaAsyncConnectionContext",
    "PydrdaAsyncPoolParams",
    "PydrdaConnectionParams",
    "PydrdaDriverFeatures",
    "PydrdaPoolParams",
    "PydrdaSyncConfig",
    "PydrdaSyncConnectionContext",
    "build_connection_config",
)

_ASYNC_POOL_KEYS: Final[tuple[str, ...]] = ("max_size", "acquire_timeout")
_REPLICA_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "host",
    "port",
    "database",
    "user",
    "password",
    "use_ssl",
    "ssl_client_cert_path",
    "timeout",
    "current_schema",
    "autocommit",
    "dsn",
    "pool_recycle_seconds",
    "health_check_interval",
    "max_size",
    "acquire_timeout",
})


class PydrdaConnectionParams(TypedDict):
    """IBM Db2 DRDA (pydrda) connection parameters."""

    host: NotRequired[str]
    """Db2 server hostname or IP address."""
    port: NotRequired[int]
    """Db2 DRDA TCP listener port (defaults to ``50000``)."""
    database: NotRequired[str]
    """Target Db2 database name."""
    user: NotRequired[str]
    """Authentication username."""
    password: NotRequired[str]
    """Authentication password."""
    use_ssl: NotRequired[bool]
    """Enable TLS transport encryption (defaults to ``False``). Note that ``drda`` does not call ``load_default_certs()``."""
    ssl_client_cert_path: NotRequired[str]
    """Server CA certificate file path passed to ``ssl.SSLContext.load_verify_locations()`` (not an mTLS client certificate)."""
    timeout: NotRequired[float]
    """Socket timeout in seconds."""
    current_schema: NotRequired[str]
    """Default SQL schema applied via ``SET CURRENT SCHEMA`` after connection open."""
    autocommit: NotRequired[bool]
    """Emulated autocommit baseline applied outside explicit transactions (defaults to ``True``)."""
    dsn: NotRequired[str]
    """Base ``db2://`` or ``pydrda://`` URL overridden by explicit keyword parameters."""


class PydrdaPoolParams(PydrdaConnectionParams):
    """IBM Db2 DRDA (pydrda) thread-local and task-scoped connection pool parameters."""

    pool_recycle_seconds: NotRequired[int]
    """Maximum connection age in seconds before replacement (defaults to ``86400``)."""
    health_check_interval: NotRequired[float]
    """Idle seconds elapsed before a pooled connection is pinged on reuse (defaults to ``30.0``)."""


class PydrdaAsyncPoolParams(PydrdaPoolParams):
    """IBM Db2 DRDA (pydrda) bounded native asyncio connection pool parameters."""

    max_size: NotRequired[int]
    """Maximum number of connections checked out or opening concurrently (defaults to ``10``)."""
    acquire_timeout: NotRequired[float]
    """Maximum seconds to wait for a free connection before raising ``ConnectionTimeoutError`` (defaults to ``30.0``)."""


class PydrdaDriverFeatures(TypedDict):
    """IBM Db2 DRDA (pydrda) driver feature flags controlling JSON codecs, column casing, and event queues."""

    tenant_strategy: NotRequired["SyncTenantStrategy | AsyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``"rcac"`` shorthand, applied to every session and connection lease."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Serializer converting dict/list parameters to JSON text (defaults to ``sqlspec.utils.serializers.to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Deserializer parsing JSON text payloads (defaults to ``sqlspec.utils.serializers.from_json``)."""
    on_connection_create: "NotRequired[Callable[[Any], Any]]"
    """Callback invoked with the raw ``pydrda`` sync or async connection after open."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec table-backed event channel support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event queue backend name (``'poll_queue'``)."""
    enable_lowercase_column_names: NotRequired[bool]
    """Normalize unquoted uppercase Db2 column names to lowercase (defaults to ``True``)."""


class PydrdaSyncConnectionContext(SyncPoolConnectionContext):
    """Context manager for synchronous pyDRDA connections."""

    __slots__ = ()


class _PydrdaSyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()


@mypyc_attr(native_class=False)
class PydrdaSyncConfig(SyncDatabaseConfig[PydrdaSyncConnection, PydrdaSyncConnectionPool, PydrdaSyncDriver]):
    """Configuration for IBM Db2 synchronous connections over ``pydrda``."""

    adapter_name: "ClassVar[str | None]" = "pydrda"
    driver_type: "ClassVar[type[PydrdaSyncDriver]]" = PydrdaSyncDriver
    connection_type: "ClassVar[type[PydrdaSyncConnection]]" = PydrdaSyncConnection
    migration_tracker_type: "ClassVar[type[PydrdaSyncMigrationTracker]]" = PydrdaSyncMigrationTracker
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rcac", "global_variable"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PydrdaSyncGlobalVariableStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PydrdaSyncTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = False
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[PydrdaSyncConnectionContext]]" = PydrdaSyncConnectionContext
    _session_factory_class: "ClassVar[type[_PydrdaSyncSessionConnectionHandler]]" = _PydrdaSyncSessionConnectionHandler
    _session_context_class: "ClassVar[type[PydrdaSyncSessionContext]]" = PydrdaSyncSessionContext
    _default_statement_config = default_statement_config

    __slots__ = ("_user_connection_hook",)

    def __init__(
        self,
        *,
        connection_config: "PydrdaPoolParams | dict[str, Any] | None" = None,
        connection_instance: "PydrdaSyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PydrdaDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize synchronous pyDRDA configuration."""
        if connection_config is None:
            connection_config = {"host": "localhost", "database": "SAMPLE"}
        async_only = sorted(key for key in connection_config if key in _ASYNC_POOL_KEYS)
        if async_only:
            msg = f"Async-only pydrda pool parameter(s) are not supported on PydrdaSyncConfig: {', '.join(async_only)}"
            raise ImproperConfigurationError(msg)
        normalized_connection_config = build_connection_config(connection_config)

        raw_driver_features = dict(driver_features) if driver_features else {}
        statement_config = statement_config or default_statement_config
        statement_config, features_dict = apply_driver_features(statement_config, raw_driver_features)
        self._user_connection_hook: Callable[[PydrdaSyncConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        resolved_extension_config = _resolve_events_extension_config(
            extension_config, raw_driver_features, features_dict
        )

        super().__init__(
            connection_config=normalized_connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=resolved_extension_config,
            observability_config=observability_config,
            **kwargs,
        )

    def create_connection(self) -> "PydrdaSyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            PydrdaSyncConnection: A newly opened physical DRDA connection.
        """
        self._require_leased_tenant_connection()
        return cast("PydrdaSyncConnection", self.provide_pool().new_connection())

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get namespace for dependency injection resolution."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "PydrdaConnectionParams": PydrdaConnectionParams,
            "PydrdaDriverFeatures": PydrdaDriverFeatures,
            "PydrdaPoolParams": PydrdaPoolParams,
            "PydrdaRawCursor": PydrdaRawCursor,
            "PydrdaSyncConfig": PydrdaSyncConfig,
            "PydrdaSyncConnection": PydrdaSyncConnection,
            "PydrdaSyncConnectionContext": PydrdaSyncConnectionContext,
            "PydrdaSyncConnectionPool": PydrdaSyncConnectionPool,
            "PydrdaSyncCursor": PydrdaSyncCursor,
            "PydrdaSyncDriver": PydrdaSyncDriver,
            "PydrdaSyncExceptionHandler": PydrdaSyncExceptionHandler,
            "PydrdaSyncSessionContext": PydrdaSyncSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for Db2 DRDA event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_driver(self, driver: "PydrdaSyncDriver") -> "PydrdaSyncDriver":
        """Apply observability and synchronize the configured autocommit baseline onto the driver."""
        prepared = super()._prepare_driver(driver)
        prepared._set_autocommit_baseline(bool(self.connection_config.get("autocommit", True)))
        return prepared

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return resolve_connection_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        if isinstance(spec_input, bool):
            return super()._build_replica_spec_overrides(spec_input)
        return _build_pydrda_replica_overrides(spec_input)

    def _create_pool(self) -> "PydrdaSyncConnectionPool":
        """Create a new thread-local and task-scoped connection pool."""
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        return PydrdaSyncConnectionPool(
            config,
            recycle_seconds=pool_recycle,
            health_check_interval=health_check,
            on_connection_create=self._user_connection_hook,
        )

    def _build_session_context(
        self, *args: Any, statement_config: "StatementConfig | None" = None, transaction: bool = False, **kwargs: Any
    ) -> "PydrdaSyncSessionContext":
        """Build a session context that restores the connection's autocommit baseline on exit.

        Args:
            *args: Unused positional arguments.
            statement_config: Statement configuration override for the session.
            transaction: Begin a transaction before the session driver is yielded.
            **kwargs: Unused keyword arguments.

        Returns:
            PydrdaSyncSessionContext: The session context manager.
        """
        handler = self._session_factory_class(self)
        return PydrdaSyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self.statement_config or self._default_statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
            autocommit_baseline=bool(self.connection_config.get("autocommit", True)),
            begin_transaction=transaction,
            driver_type=self.driver_type,
        )

    def _close_pool(self) -> None:
        """Close connection pool and release resources."""
        if self.connection_instance:
            self.connection_instance.close()
            self.connection_instance = None


class PydrdaAsyncConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for native asynchronous pyDRDA connections."""

    __slots__ = ()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: Any
    ) -> "bool | None":
        """Release the pooled connection without masking an exception from the context body."""
        if self._tenant_lease is not None:
            await self._tenant_lease.release(exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            return None
        connection = self._connection
        if connection is not None:
            pool = self._pool or getattr(self._config, "connection_instance", None)
            try:
                if pool is not None:
                    if exc_type is not None:
                        with contextlib.suppress(Exception):
                            await pool.release(connection)
                    else:
                        await pool.release(connection)
            finally:
                self._connection = None
                self._pool = None
        return None


class _PydrdaAsyncSessionConnectionHandler(AsyncPoolSessionFactory):
    __slots__ = ()

    async def release_connection(self, _conn: Any, **kwargs: Any) -> None:
        """Release the session connection without masking an exception from the session body."""
        if self._tenant_lease is not None:
            await self._tenant_lease.release(_conn, **kwargs)
            return
        connection = self._connection
        if connection is not None:
            pool = self._pool or getattr(self._config, "connection_instance", None)
            exc_type = kwargs.get("exc_type")
            try:
                if pool is not None:
                    if exc_type is not None:
                        with contextlib.suppress(Exception):
                            await pool.release(connection)
                    else:
                        await pool.release(connection)
            finally:
                self._connection = None
                self._pool = None


@mypyc_attr(native_class=False)
class PydrdaAsyncConfig(AsyncDatabaseConfig[PydrdaAsyncConnection, PydrdaAsyncConnectionPool, PydrdaAsyncDriver]):
    """Configuration for IBM Db2 asynchronous connections over ``drda.aio.AsyncConnection``."""

    adapter_name: "ClassVar[str | None]" = "pydrda"
    driver_type: "ClassVar[type[PydrdaAsyncDriver]]" = PydrdaAsyncDriver
    connection_type: "ClassVar[type[PydrdaAsyncConnection]]" = PydrdaAsyncConnection
    migration_tracker_type: "ClassVar[type[PydrdaAsyncMigrationTracker]]" = PydrdaAsyncMigrationTracker
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rcac", "global_variable"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PydrdaAsyncGlobalVariableStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PydrdaAsyncTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = False
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[PydrdaAsyncConnectionContext]]" = PydrdaAsyncConnectionContext
    _session_factory_class: "ClassVar[type[_PydrdaAsyncSessionConnectionHandler]]" = (
        _PydrdaAsyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[PydrdaAsyncSessionContext]]" = PydrdaAsyncSessionContext
    _default_statement_config = default_statement_config

    __slots__ = ("_user_connection_hook",)

    def __init__(
        self,
        *,
        connection_config: "PydrdaAsyncPoolParams | dict[str, Any] | None" = None,
        connection_instance: "PydrdaAsyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PydrdaDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize asynchronous pyDRDA configuration.

        ``max_size`` and ``acquire_timeout`` are kept for the pool; every other key is validated
        and normalized like the sync configuration's connection parameters.
        """
        if connection_config is None:
            connection_config = {"host": "localhost", "database": "SAMPLE"}
        raw_connection_config = dict(connection_config)
        pool_options = {
            key: raw_connection_config.pop(key)
            for key in _ASYNC_POOL_KEYS
            if raw_connection_config.get(key) is not None
        }
        if pool_options:
            validated_max_size, validated_acquire_timeout = validate_async_pool_options(
                pool_options.get("max_size", 10), pool_options.get("acquire_timeout", 30.0)
            )
            if "max_size" in pool_options:
                pool_options["max_size"] = validated_max_size
            if "acquire_timeout" in pool_options:
                pool_options["acquire_timeout"] = validated_acquire_timeout
        normalized_connection_config = build_connection_config(raw_connection_config)
        normalized_connection_config.update(pool_options)

        raw_driver_features = dict(driver_features) if driver_features else {}
        statement_config = statement_config or default_statement_config
        statement_config, features_dict = apply_driver_features(statement_config, raw_driver_features)
        self._user_connection_hook: Callable[[PydrdaAsyncConnection], Awaitable[None] | None] | None = (
            features_dict.pop("on_connection_create", None)
        )
        resolved_extension_config = _resolve_events_extension_config(
            extension_config, raw_driver_features, features_dict
        )

        super().__init__(
            connection_config=normalized_connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=resolved_extension_config,
            observability_config=observability_config,
            **kwargs,
        )

    async def create_connection(self) -> "PydrdaAsyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            PydrdaAsyncConnection: A newly opened ``drda.aio.connection.AsyncConnection``.
        """
        self._require_leased_tenant_connection()
        pool = await self.provide_pool()
        return cast("PydrdaAsyncConnection", await pool.new_connection())

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get namespace for dependency injection resolution."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "PydrdaAsyncConfig": PydrdaAsyncConfig,
            "PydrdaAsyncConnection": PydrdaAsyncConnection,
            "PydrdaAsyncConnectionContext": PydrdaAsyncConnectionContext,
            "PydrdaAsyncConnectionPool": PydrdaAsyncConnectionPool,
            "PydrdaAsyncCursor": PydrdaAsyncCursor,
            "PydrdaAsyncDriver": PydrdaAsyncDriver,
            "PydrdaAsyncExceptionHandler": PydrdaAsyncExceptionHandler,
            "PydrdaAsyncPoolParams": PydrdaAsyncPoolParams,
            "PydrdaAsyncRawCursor": PydrdaAsyncRawCursor,
            "PydrdaAsyncSessionContext": PydrdaAsyncSessionContext,
            "PydrdaConnectionParams": PydrdaConnectionParams,
            "PydrdaDriverFeatures": PydrdaDriverFeatures,
            "PydrdaPoolParams": PydrdaPoolParams,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for Db2 DRDA event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_driver(self, driver: "PydrdaAsyncDriver") -> "PydrdaAsyncDriver":
        """Apply observability and synchronize the configured autocommit baseline onto the driver."""
        prepared = super()._prepare_driver(driver)
        prepared._set_autocommit_baseline(bool(self.connection_config.get("autocommit", True)))
        return prepared

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return resolve_connection_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        if isinstance(spec_input, bool):
            return super()._build_replica_spec_overrides(spec_input)
        return _build_pydrda_replica_overrides(spec_input)

    async def _create_pool(self) -> "PydrdaAsyncConnectionPool":
        """Create a new bounded native asyncio connection pool."""
        config = dict(self.connection_config)
        max_size = config.pop("max_size", 10)
        acquire_timeout = config.pop("acquire_timeout", 30.0)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        return PydrdaAsyncConnectionPool(
            config,
            max_size=max_size,
            acquire_timeout=acquire_timeout,
            recycle_seconds=pool_recycle,
            health_check_interval=health_check,
            on_connection_create=self._user_connection_hook,
        )

    def _build_session_context(
        self, *args: Any, statement_config: "StatementConfig | None" = None, transaction: bool = False, **kwargs: Any
    ) -> "PydrdaAsyncSessionContext":
        """Build a session context that restores the connection's autocommit baseline on exit.

        Args:
            *args: Unused positional arguments.
            statement_config: Statement configuration override for the session.
            transaction: Begin a transaction before the session driver is yielded.
            **kwargs: Unused keyword arguments.

        Returns:
            PydrdaAsyncSessionContext: The session context manager.
        """
        handler = self._session_factory_class(self)
        return PydrdaAsyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self.statement_config or self._default_statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
            autocommit_baseline=bool(self.connection_config.get("autocommit", True)),
            begin_transaction=transaction,
            driver_type=self.driver_type,
        )

    async def _close_pool(self) -> None:
        """Close the connection pool and release its idle connections."""
        if self.connection_instance:
            await self.connection_instance.close()
            self.connection_instance = None


def _resolve_events_extension_config(
    extension_config: "ExtensionConfigs | None",
    raw_driver_features: "Mapping[str, Any]",
    features_dict: "Mapping[str, Any]",
) -> "ExtensionConfigs | None":
    """Propagate pyDRDA event driver features into ``extension_config['events']``."""
    if features_dict.get("enable_events") is False:
        if extension_config and "events" in extension_config:
            updated = cast("ExtensionConfigs", dict(extension_config))
            updated.pop("events", None)
            return updated
        return extension_config
    has_explicit_events_feature = bool(raw_driver_features.get("enable_events")) or (
        "events_backend" in raw_driver_features
    )
    has_events_extension = bool(extension_config and "events" in extension_config)
    if not has_explicit_events_feature and not has_events_extension:
        return extension_config
    resolved: dict[str, Any] = dict(extension_config) if extension_config else {}
    events_cfg = dict(resolved.get("events") or {})
    events_backend = features_dict.get("events_backend")
    if events_backend:
        events_cfg.setdefault("backend", events_backend)
    resolved["events"] = events_cfg
    return cast("ExtensionConfigs", resolved)


def _parse_replica_port(port_str: str) -> int:
    """Parse a TCP port string from a replica endpoint shorthand."""
    try:
        return int(port_str)
    except ValueError:
        msg = "Invalid pydrda replica port"
        raise with_cause(ImproperConfigurationError(msg), None) from None


def _build_pydrda_replica_overrides(spec_input: "str | Mapping[str, Any]") -> dict[str, Any]:
    """Normalize replica endpoint shorthand or mapping overrides without injecting CLI ``read_only``."""
    if isinstance(spec_input, str):
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "pydrda replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" in endpoint:
            parsed: dict[str, Any] = {"dsn": endpoint}
        elif endpoint.startswith("["):
            if "]:" in endpoint:
                host_part, _, port_part = endpoint[1:].partition("]:")
                parsed = {"host": host_part, "port": _parse_replica_port(port_part)}
            elif endpoint.endswith("]"):
                parsed = {"host": endpoint[1:-1]}
            else:
                msg = "Invalid pydrda replica endpoint"
                raise ImproperConfigurationError(msg)
        elif endpoint.count(":") == 1:
            host, _, port = endpoint.partition(":")
            parsed = {"host": host, "port": _parse_replica_port(port)}
        else:
            parsed = {"host": endpoint}
        return {"connection_config_overrides": parsed}
    result = dict(spec_input)
    options = dict(result.pop("connection_config_overrides", {}))
    for key in tuple(result):
        if key in _REPLICA_CONNECTION_KEYS:
            options[key] = result.pop(key)
    return {**result, "connection_config_overrides": options}
