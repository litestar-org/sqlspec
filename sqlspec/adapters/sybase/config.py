"""Sybase ASE database configuration."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast

from sqlspec.adapters.sybase._typing import (
    SybaseConnection,
    SybaseCursor,
    SybaseError,
    SybaseRawCursor,
    SybaseSessionContext,
)
from sqlspec.adapters.sybase.core import (
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
    merge_sybase_derive_overrides,
    parse_sybase_replica_endpoint,
)
from sqlspec.adapters.sybase.driver import SybaseDriver, SybaseExceptionHandler
from sqlspec.adapters.sybase.migrations import SybaseSyncMigrationTracker
from sqlspec.adapters.sybase.pool import SybaseConnectionPool
from sqlspec.config import ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
)
from sqlspec.extensions.events import EventRuntimeHints

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "SybaseConfig",
    "SybaseConnectionContext",
    "SybaseConnectionParams",
    "SybaseDriverFeatures",
    "SybasePoolParams",
    "SybaseTimeout",
)

SybaseTimeout = int


class SybaseConnectionParams(TypedDict):
    """Sybase ASE connection parameters."""

    server: NotRequired[str]
    """Database server host, IP, or FreeTDS server definition name."""
    host: NotRequired[str]
    """Alias for ``server``."""
    freetds_server: NotRequired[str]
    """FreeTDS server configuration section name; requires an explicit port."""
    server_alias: NotRequired[str]
    """FreeTDS server configuration section name; requires an explicit port."""
    is_server_alias: NotRequired[bool]
    """Treat ``server`` as a FreeTDS configuration section name; requires an explicit port."""
    user: NotRequired[str]
    """Login user name."""
    username: NotRequired[str]
    """Alias for ``user``."""
    password: NotRequired[str]
    """Authentication password."""
    database: NotRequired[str]
    """Initial database name to connect to."""
    db: NotRequired[str]
    """Alias for ``database``."""
    port: NotRequired[int | str]
    """TCP port number; required for section aliases, otherwise defaults to 5000 when omitted from ``server``."""
    timeout: NotRequired[SybaseTimeout]
    """Per-connection query execution timeout as a non-negative integer in seconds (``0`` means wait indefinitely)."""
    login_timeout: NotRequired[SybaseTimeout]
    """Login and connection timeout as a non-negative integer in seconds. Process-wide in FreeTDS via ``dbsetlogintime()``."""
    charset: NotRequired[str]
    """Client character set encoding."""
    as_dict: NotRequired[bool]
    """Return query result rows as dictionaries."""
    appname: NotRequired[str]
    """Application name sent to the server for connection identification."""
    conn_properties: NotRequired[str]
    """Session initialization SQL; replaces the default connection properties when supplied."""
    autocommit: NotRequired[bool]
    """Enable autocommit mode for transactions."""
    tds_version: NotRequired[str]
    """TDS protocol version (only ``'5.0'`` is supported for Sybase ASE; FreeTDS negotiates via ``TDSVER=5.0`` or a server alias)."""
    encryption: NotRequired[Literal["default", "off", "request", "require"]]
    """TDS connection encryption level (``default``, ``off``, ``request``, or ``require``)."""
    arraysize: NotRequired[int]
    """Default cursor fetch array size."""
    read_only: NotRequired[bool]
    """Native pymssql login intent; does not enforce ASE read-only permissions."""
    pool_recycle_seconds: NotRequired[int]
    """Maximum age in seconds before a pooled connection is recycled."""
    health_check_interval: NotRequired[float]
    """Idle duration in seconds before a connection is checked on checkout."""
    extra: NotRequired["dict[str, Any]"]
    """Additional driver connection arguments. Explicit options take precedence."""


class SybasePoolParams(SybaseConnectionParams):
    """Sybase ASE pool parameters."""


class SybaseDriverFeatures(TypedDict):
    """Sybase ASE driver feature flags."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom callable for serializing objects to JSON strings."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom callable for deserializing JSON strings."""
    on_connection_create: "NotRequired[Callable[[SybaseConnection], None]]"
    """Callback invoked immediately when a new connection is established."""
    enable_events: NotRequired[bool]
    """Enable database event listening."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Backend mechanism used for dispatching events."""
    enable_lowercase_column_names: NotRequired[bool]
    """Normalize all-uppercase ASCII column names to lowercase (defaults to ``False``)."""


class SybaseConnectionContext(SyncPoolConnectionContext):
    """Context manager for Sybase ASE connections."""

    __slots__ = ()

    def __enter__(self) -> "SybaseConnection":
        try:
            return cast("SybaseConnection", super().__enter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class _SybaseSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> "SybaseConnection":
        try:
            return cast("SybaseConnection", super().acquire_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class SybaseConfig(SyncDatabaseConfig[SybaseConnection, SybaseConnectionPool, SybaseDriver]):
    """Configuration for Sybase ASE synchronous connections over pymssql (FreeTDS TDS 5.0)."""

    __slots__ = ("_user_connection_hook",)

    driver_type: "ClassVar[type[SybaseDriver]]" = SybaseDriver
    connection_type: "ClassVar[type[SybaseConnection]]" = cast("type[SybaseConnection]", SybaseConnection)
    migration_tracker_type: "ClassVar[type[SybaseSyncMigrationTracker]]" = SybaseSyncMigrationTracker
    supports_transactional_ddl: "ClassVar[bool]" = False
    supports_migration_schemas: "ClassVar[bool]" = False
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = True
    supports_native_parquet_import: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[SybaseConnectionContext]]" = SybaseConnectionContext
    _session_factory_class: "ClassVar[type[_SybaseSessionConnectionHandler]]" = _SybaseSessionConnectionHandler
    _session_context_class: "ClassVar[type[SybaseSessionContext]]" = SybaseSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "SybasePoolParams | dict[str, Any] | None" = None,
        connection_instance: "SybaseConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "SybaseDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        raw_config = dict(connection_config) if connection_config else {}
        extra = raw_config.get("extra")
        if extra is not None and not isinstance(extra, Mapping):
            msg = "The 'extra' field in connection_config must be a mapping."
            raise ImproperConfigurationError(msg)
        if isinstance(extra, Mapping):
            raw_config["extra"] = dict(extra)
        connection_config = build_connection_config(raw_config)

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[SybaseConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )

        super().__init__(
            connection_config=connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )

    def create_connection(self) -> "SybaseConnection":
        """Open a standalone Sybase ASE connection owned by the caller."""
        try:
            return self.provide_pool().new_connection()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "SybaseConfig": SybaseConfig,
            "SybaseConnection": SybaseConnection,
            "SybaseConnectionContext": SybaseConnectionContext,
            "SybaseConnectionParams": SybaseConnectionParams,
            "SybaseConnectionPool": SybaseConnectionPool,
            "SybaseCursor": SybaseCursor,
            "SybaseDriver": SybaseDriver,
            "SybaseDriverFeatures": SybaseDriverFeatures,
            "SybaseExceptionHandler": SybaseExceptionHandler,
            "SybasePoolParams": SybasePoolParams,
            "SybaseRawCursor": SybaseRawCursor,
            "SybaseSessionContext": SybaseSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for Sybase ASE event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        return merge_sybase_derive_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return {"connection_config_overrides": parse_sybase_replica_endpoint(spec_input)}
        return super()._build_replica_spec_overrides(spec_input)

    def _create_pool(self) -> "SybaseConnectionPool":
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        try:
            return SybaseConnectionPool(
                config,
                recycle_seconds=pool_recycle,
                health_check_interval=health_check,
                on_connection_create=self._user_connection_hook,
            )
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def _close_pool(self) -> None:
        if self.connection_instance:
            self.connection_instance.close()
            self.connection_instance = None


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, SybaseError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
