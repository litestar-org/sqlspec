"""IBM Db2 database configuration."""

from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.db2._typing import (
    Db2AsyncConnection,
    Db2AsyncCursor,
    Db2AsyncRawCursor,
    Db2AsyncSessionContext,
    Db2RawCursor,
    Db2SyncConnection,
    Db2SyncCursor,
    Db2SyncSessionContext,
)
from sqlspec.adapters.db2.core import (
    apply_driver_features,
    build_connection_config,
    build_dsn_string,
    default_statement_config,
    resolve_connection_overrides,
)
from sqlspec.adapters.db2.driver import Db2AsyncDriver, Db2AsyncExceptionHandler, Db2SyncDriver, Db2SyncExceptionHandler
from sqlspec.adapters.db2.migrations import Db2AsyncMigrationTracker, Db2SyncMigrationTracker
from sqlspec.adapters.db2.pool import Db2AsyncConnectionPool, Db2SyncConnectionPool
from sqlspec.adapters.db2.tenant import (
    Db2AsyncGlobalVariableStrategy,
    Db2AsyncTenantLease,
    Db2SyncGlobalVariableStrategy,
    Db2SyncTenantLease,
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
    "Db2AsyncConfig",
    "Db2AsyncConnectionContext",
    "Db2AsyncPoolParams",
    "Db2ConnectionParams",
    "Db2DriverFeatures",
    "Db2PoolParams",
    "Db2SyncConfig",
    "Db2SyncConnectionContext",
    "build_connection_config",
)

_ASYNC_POOL_KEYS: Final = ("max_size", "acquire_timeout")


class Db2ConnectionParams(TypedDict):
    """IBM Db2 CLI connection parameters compiled into a ``KEY=VALUE;...`` DSN."""

    conn_options: NotRequired[dict[int, Any]]
    """Native CLI connection attributes copied for each connection."""
    read_only: NotRequired[bool]
    """Open connections using native CLI read-only access mode."""
    database: NotRequired[str]
    """Database name or cataloged alias mapped to the ``DATABASE`` CLI keyword."""
    hostname: NotRequired[str]
    """Db2 server hostname mapped to ``HOSTNAME`` (omit for cataloged local aliases)."""
    port: NotRequired[int]
    """Db2 TCP listener port mapped to ``PORT`` (defaults to ``50000`` when ``hostname`` is set)."""
    protocol: NotRequired[str]
    """Communications protocol mapped to ``PROTOCOL`` (defaults to ``'TCPIP'`` when ``hostname`` is set)."""
    user: NotRequired[str]
    """Authentication username mapped to the ``UID`` CLI keyword."""
    password: NotRequired[str]
    """Authentication password mapped to the ``PWD`` CLI keyword."""
    current_schema: NotRequired[str]
    """Default SQL schema mapped to the ``CURRENTSCHEMA`` CLI keyword."""
    security: NotRequired[str]
    """Transport security mode mapped to ``SECURITY`` (for example ``'SSL'``)."""
    ssl_server_certificate: NotRequired[str]
    """Server certificate file path mapped to the ``SSLSERVERCERTIFICATE`` CLI keyword."""
    authentication: NotRequired[str]
    """Db2 authentication mechanism mapped to the ``AUTHENTICATION`` CLI keyword."""
    connect_timeout: NotRequired[int]
    """Connection establishment timeout in seconds mapped to ``CONNECTTIMEOUT``."""
    autocommit: NotRequired[bool]
    """Initial connection autocommit state applied via ``ibm_db_dbi`` outside the DSN."""
    dsn: NotRequired[str]
    """Base ``KEY=VALUE;...`` string or ``db2://`` URL overridden by explicit keyword parameters."""
    extra: NotRequired["dict[str, str | int | bool]"]
    """Additional CLI keywords appended verbatim to the compiled DSN string. Keywords with a dedicated parameter are rejected."""


class Db2PoolParams(Db2ConnectionParams):
    """IBM Db2 thread-local connection pool parameters."""

    pool_recycle_seconds: NotRequired[int]
    """Maximum connection age in seconds before replacement (defaults to ``86400``)."""
    health_check_interval: NotRequired[float]
    """Idle seconds elapsed before a pooled connection is pinged on reuse (defaults to ``30.0``)."""


class Db2AsyncPoolParams(Db2PoolParams):
    """IBM Db2 bounded asyncio connection pool parameters."""

    max_size: NotRequired[int]
    """Maximum number of connections checked out or opening concurrently (defaults to ``10``)."""
    acquire_timeout: NotRequired[float]
    """Maximum seconds to wait for a free connection before raising ``ConnectionTimeoutError`` (defaults to ``30.0``)."""


class Db2DriverFeatures(TypedDict):
    """IBM Db2 driver feature flags controlling JSON codecs, column casing, and event queues."""

    tenant_strategy: NotRequired["SyncTenantStrategy | AsyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``"rcac"`` shorthand, applied to every session and connection lease."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Serializer converting dict/list parameters to JSON text (defaults to ``sqlspec.utils.serializers.to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Deserializer parsing JSON text payloads (defaults to ``sqlspec.utils.serializers.from_json``)."""
    on_connection_create: "NotRequired[Callable[[Any], Any]]"
    """Callback invoked with the raw ``ibm_db_dbi`` sync or async connection after open."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec table-backed event channel support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event queue backend name (``'poll_queue'``)."""
    enable_lowercase_column_names: NotRequired[bool]
    """Normalize unquoted uppercase Db2 column names to lowercase (defaults to ``True``)."""


class Db2SyncConnectionContext(SyncPoolConnectionContext):
    """Context manager for IBM Db2 connections."""

    __slots__ = ()


class _Db2SyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()


@mypyc_attr(native_class=False)
class Db2SyncConfig(SyncDatabaseConfig[Db2SyncConnection, Db2SyncConnectionPool, Db2SyncDriver]):
    """Configuration for IBM Db2 synchronous connections."""

    driver_type: "ClassVar[type[Db2SyncDriver]]" = Db2SyncDriver
    connection_type: "ClassVar[type[Db2SyncConnection]]" = cast("type[Db2SyncConnection]", Db2SyncConnection)
    migration_tracker_type: "ClassVar[type[Db2SyncMigrationTracker]]" = Db2SyncMigrationTracker
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rcac", "global_variable"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = Db2SyncGlobalVariableStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = Db2SyncTenantLease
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
    _connection_context_class: "ClassVar[type[Db2SyncConnectionContext]]" = Db2SyncConnectionContext
    _session_factory_class: "ClassVar[type[_Db2SyncSessionConnectionHandler]]" = _Db2SyncSessionConnectionHandler
    _session_context_class: "ClassVar[type[Db2SyncSessionContext]]" = Db2SyncSessionContext
    _default_statement_config = default_statement_config

    __slots__ = ("_user_connection_hook",)

    def __init__(
        self,
        *,
        connection_config: "Db2PoolParams | dict[str, Any] | None" = None,
        connection_instance: "Db2SyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "Db2DriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Db2 configuration."""
        if connection_config is None:
            connection_config = {"database": "SAMPLE"}
        async_only = sorted(key for key in connection_config if key in _ASYNC_POOL_KEYS)
        if async_only:
            msg = f"Async-only Db2 pool parameter(s) are not supported on Db2SyncConfig: {', '.join(async_only)}"
            raise ImproperConfigurationError(msg)
        normalized_connection_config = build_connection_config(connection_config)

        raw_driver_features = dict(driver_features) if driver_features else {}
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[Db2SyncConnection], None] | None = features_dict.pop(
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

    def create_connection(self) -> "Db2SyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            Db2SyncConnection: A newly opened physical connection.
        """
        self._require_leased_tenant_connection()
        return self.provide_pool().new_connection()

    def get_connection_string(self) -> str:
        """Generate a valid IBM Db2 CLI DSN connection string."""
        return build_dsn_string(self.connection_config)

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get namespace for dependency injection resolution."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "Db2SyncConfig": Db2SyncConfig,
            "Db2SyncConnection": Db2SyncConnection,
            "Db2SyncConnectionContext": Db2SyncConnectionContext,
            "Db2ConnectionParams": Db2ConnectionParams,
            "Db2SyncConnectionPool": Db2SyncConnectionPool,
            "Db2SyncCursor": Db2SyncCursor,
            "Db2SyncDriver": Db2SyncDriver,
            "Db2DriverFeatures": Db2DriverFeatures,
            "Db2SyncExceptionHandler": Db2SyncExceptionHandler,
            "Db2PoolParams": Db2PoolParams,
            "Db2RawCursor": Db2RawCursor,
            "Db2SyncSessionContext": Db2SyncSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for Db2 event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return resolve_connection_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        return _build_db2_replica_overrides(spec_input, self.connection_config)

    def _create_pool(self) -> "Db2SyncConnectionPool":
        """Create a new thread-local connection pool."""
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        conn_options = config.pop("conn_options", None)
        return Db2SyncConnectionPool(
            config,
            recycle_seconds=pool_recycle,
            health_check_interval=health_check,
            on_connection_create=self._user_connection_hook,
            conn_options=conn_options,
        )

    def _build_session_context(
        self, *args: Any, statement_config: "StatementConfig | None" = None, transaction: bool = False, **kwargs: Any
    ) -> "Db2SyncSessionContext":
        """Build a session context that restores the connection's autocommit baseline on exit.

        Args:
            *args: Unused positional arguments.
            statement_config: Statement configuration override for the session.
            transaction: Begin a transaction before the session driver is yielded.
            **kwargs: Unused keyword arguments.

        Returns:
            Db2SyncSessionContext: The session context manager.
        """
        handler = self._session_factory_class(self)
        return Db2SyncSessionContext(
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


class Db2AsyncConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for IBM Db2 connections."""

    __slots__ = ()


class _Db2AsyncSessionConnectionHandler(AsyncPoolSessionFactory):
    __slots__ = ()


@mypyc_attr(native_class=False)
class Db2AsyncConfig(AsyncDatabaseConfig[Db2AsyncConnection, Db2AsyncConnectionPool, Db2AsyncDriver]):
    """Configuration for IBM Db2 asynchronous connections over ``ibm_db_dbi.AsyncConnection``."""

    driver_type: "ClassVar[type[Db2AsyncDriver]]" = Db2AsyncDriver
    connection_type: "ClassVar[type[Db2AsyncConnection]]" = cast("type[Db2AsyncConnection]", Db2AsyncConnection)
    migration_tracker_type: "ClassVar[type[Db2AsyncMigrationTracker]]" = Db2AsyncMigrationTracker
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rcac", "global_variable"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = Db2AsyncGlobalVariableStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = Db2AsyncTenantLease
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
    _connection_context_class: "ClassVar[type[Db2AsyncConnectionContext]]" = Db2AsyncConnectionContext
    _session_factory_class: "ClassVar[type[_Db2AsyncSessionConnectionHandler]]" = _Db2AsyncSessionConnectionHandler
    _session_context_class: "ClassVar[type[Db2AsyncSessionContext]]" = Db2AsyncSessionContext
    _default_statement_config = default_statement_config

    __slots__ = ("_user_connection_hook",)

    def __init__(
        self,
        *,
        connection_config: "Db2AsyncPoolParams | dict[str, Any] | None" = None,
        connection_instance: "Db2AsyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "Db2DriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Db2 async configuration.

        ``max_size`` and ``acquire_timeout`` are kept for the pool; every other key is validated
        and normalized like the sync configuration's connection parameters.
        """
        if connection_config is None:
            connection_config = {"database": "SAMPLE"}
        raw_connection_config = dict(connection_config)
        pool_options = {
            key: raw_connection_config.pop(key)
            for key in _ASYNC_POOL_KEYS
            if raw_connection_config.get(key) is not None
        }
        normalized_connection_config = build_connection_config(raw_connection_config)
        normalized_connection_config.update(pool_options)

        raw_driver_features = dict(driver_features) if driver_features else {}
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[Db2AsyncConnection], Awaitable[None] | None] | None = features_dict.pop(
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

    async def create_connection(self) -> "Db2AsyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            Db2AsyncConnection: A newly opened ``ibm_db_dbi.AsyncConnection``.
        """
        self._require_leased_tenant_connection()
        pool = await self.provide_pool()
        return cast("Db2AsyncConnection", await pool.new_connection())

    def get_connection_string(self) -> str:
        """Generate a valid IBM Db2 CLI DSN connection string."""
        return build_dsn_string(self.connection_config)

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get namespace for dependency injection resolution."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "Db2AsyncConfig": Db2AsyncConfig,
            "Db2AsyncConnection": Db2AsyncConnection,
            "Db2AsyncConnectionContext": Db2AsyncConnectionContext,
            "Db2AsyncConnectionPool": Db2AsyncConnectionPool,
            "Db2AsyncCursor": Db2AsyncCursor,
            "Db2AsyncDriver": Db2AsyncDriver,
            "Db2AsyncExceptionHandler": Db2AsyncExceptionHandler,
            "Db2AsyncPoolParams": Db2AsyncPoolParams,
            "Db2AsyncRawCursor": Db2AsyncRawCursor,
            "Db2AsyncSessionContext": Db2AsyncSessionContext,
            "Db2ConnectionParams": Db2ConnectionParams,
            "Db2DriverFeatures": Db2DriverFeatures,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for Db2 event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return resolve_connection_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        return _build_db2_replica_overrides(spec_input, self.connection_config)

    async def _create_pool(self) -> "Db2AsyncConnectionPool":
        """Create a new bounded asyncio connection pool."""
        config = dict(self.connection_config)
        max_size = config.pop("max_size", 10)
        acquire_timeout = config.pop("acquire_timeout", 30.0)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        conn_options = config.pop("conn_options", None)
        return Db2AsyncConnectionPool(
            config,
            max_size=max_size,
            acquire_timeout=acquire_timeout,
            recycle_seconds=pool_recycle,
            health_check_interval=health_check,
            on_connection_create=self._user_connection_hook,
            conn_options=conn_options,
        )

    def _build_session_context(
        self, *args: Any, statement_config: "StatementConfig | None" = None, transaction: bool = False, **kwargs: Any
    ) -> "Db2AsyncSessionContext":
        """Build a session context that restores the connection's autocommit baseline on exit.

        Args:
            *args: Unused positional arguments.
            statement_config: Statement configuration override for the session.
            transaction: Begin a transaction before the session driver is yielded.
            **kwargs: Unused keyword arguments.

        Returns:
            Db2AsyncSessionContext: The session context manager.
        """
        handler = self._session_factory_class(self)
        return Db2AsyncSessionContext(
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
    """Propagate Db2 event driver features into ``extension_config['events']``."""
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


def _build_db2_replica_overrides(
    spec_input: "str | bool | Mapping[str, Any]", base_config: "Mapping[str, Any]"
) -> dict[str, Any]:
    """Normalize standby endpoint shorthand into independent clone options."""
    result: dict[str, Any] = {}
    if isinstance(spec_input, bool):
        if not spec_input:
            msg = "Db2 replica specification cannot be False"
            raise ImproperConfigurationError(msg)
        options: dict[str, Any] = {}
    elif isinstance(spec_input, str):
        if "://" in spec_input or "=" in spec_input:
            options = {"dsn": spec_input}
        elif spec_input.startswith("["):
            end_bracket = spec_input.find("]")
            if end_bracket == -1:
                msg = "Invalid Db2 replica endpoint"
                raise ImproperConfigurationError(msg)
            host = spec_input[1:end_bracket]
            remainder = spec_input[end_bracket + 1 :]
            if not host:
                msg = "Invalid Db2 replica endpoint"
                raise ImproperConfigurationError(msg)
            if not remainder:
                options = {"hostname": host}
            elif remainder.startswith(":"):
                try:
                    port = int(remainder[1:])
                except ValueError:
                    msg = "Invalid Db2 replica port in endpoint"
                    raise with_cause(ImproperConfigurationError(msg), None) from None
                options = {"hostname": host, "port": port}
            else:
                msg = "Invalid Db2 replica endpoint"
                raise ImproperConfigurationError(msg)
        else:
            host, separator, port_text = spec_input.rpartition(":")
            if separator and ":" not in host:
                try:
                    port = int(port_text)
                except ValueError:
                    msg = "Invalid Db2 replica port in endpoint"
                    raise with_cause(ImproperConfigurationError(msg), None) from None
                options = {"hostname": host, "port": port}
            else:
                options = {"hostname": spec_input}
    else:
        result = dict(spec_input)
        options = dict(result.pop("connection_config_overrides", {}))
        for key in tuple(result):
            if key in Db2ConnectionParams.__annotations__:
                options[key] = result.pop(key)
    if "dsn" in options and options.get("read_only") is None:
        options["read_only"] = build_connection_config({
            "database": base_config["database"],
            "dsn": options["dsn"],
        }).get("read_only", True)
    if options.get("read_only") is None:
        options["read_only"] = True
    return {**result, "connection_config_overrides": options}
