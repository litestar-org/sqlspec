"""mssql-python database configuration."""

import contextlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast

from sqlspec.adapters.mssql_python._typing import (
    MssqlPythonConnection,
    MssqlPythonError,
    MssqlPythonSessionContext,
    TokenProvider,
)
from sqlspec.adapters.mssql_python.core import (
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
    merge_connection_overrides,
    resolve_configured_database,
)
from sqlspec.adapters.mssql_python.driver import MssqlPythonDriver
from sqlspec.adapters.mssql_python.pool import MssqlPythonConnectionPool
from sqlspec.adapters.mssql_python.tenant import MssqlPythonSessionContextStrategy, MssqlPythonTenantLease
from sqlspec.config import DRIVER_FEATURE_LIFECYCLE_HOOKS, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.core.tenant import SyncTenantStrategy, TenantStrategyShorthand
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
)
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.config_tools import parse_odbc_connection_string

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    from sqlspec.adapters.mssql_python.migrations import MssqlPythonSyncMigrationTracker
    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = ("MssqlPythonConfig", "MssqlPythonConnectionParams", "MssqlPythonDriverFeatures", "MssqlPythonPoolParams")


class MssqlPythonConnectionParams(TypedDict):
    """mssql-python connection parameters."""

    connection_string: NotRequired[str]
    """Full ODBC/TDS semicolon-delimited connection string passed to ``mssql_python.connect``."""
    host: NotRequired[str]
    """Alias for the SQL Server endpoint."""
    server: NotRequired[str]
    """SQL Server hostname, ``host,port``, or ``host\\instance`` target."""
    address: NotRequired[str]
    """ODBC ``Address`` alias for ``server``."""
    addr: NotRequired[str]
    """ODBC ``Addr`` alias for ``server``."""
    port: NotRequired[int]
    """SQL Server TCP port (defaults to ``1433`` when omitted)."""
    database: NotRequired[str]
    """Initial SQL Server or Azure SQL database name."""
    db: NotRequired[str]
    """Alias normalized to ``Database`` in the connection string."""
    uid: NotRequired[str]
    """SQL authentication login ID."""
    user: NotRequired[str]
    """Alias normalized to ``UID`` in the connection string."""
    username: NotRequired[str]
    """Alias normalized to ``UID`` in the connection string."""
    pwd: NotRequired[str]
    """SQL authentication password."""
    password: NotRequired[str]
    """Alias normalized to ``PWD`` in the connection string."""
    authentication: NotRequired[str]
    """ODBC ``Authentication`` mode (such as ``ActiveDirectoryDefault`` or ``SqlPassword``)."""
    trusted_connection: NotRequired[bool | str]
    """Use integrated Windows / Kerberos authentication (``yes``/``no``)."""
    trust_server_certificate: NotRequired[bool | str]
    """Bypass TLS server certificate chain validation (``yes``/``no``)."""
    trust: NotRequired[bool | str]
    """Short alias for ``trust_server_certificate``."""
    encrypt: NotRequired[bool | str]
    """TLS encryption policy (``yes``, ``no``, ``strict``, ``mandatory``, or ``optional``)."""
    hostname_in_certificate: NotRequired[str]
    """Expected DNS subject name validated in the server TLS certificate."""
    hostnameincertificate: NotRequired[str]
    """ODBC keyword alias for ``hostname_in_certificate``."""
    server_certificate: NotRequired[str]
    """Filesystem path to an expected server certificate file for pinning."""
    servercertificate: NotRequired[str]
    """ODBC keyword alias for ``server_certificate``."""
    server_spn: NotRequired[str]
    """Kerberos Service Principal Name for the SQL Server target."""
    serverspn: NotRequired[str]
    """ODBC keyword alias for ``server_spn``."""
    multi_subnet_failover: NotRequired[bool | str]
    """Enable parallel IP connection attempts for Always On availability groups."""
    multisubnetfailover: NotRequired[bool | str]
    """ODBC keyword alias for ``multi_subnet_failover``."""
    application_intent: NotRequired[str]
    """Availability group workload routing intent (``ReadWrite`` or ``ReadOnly``)."""
    applicationintent: NotRequired[str]
    """ODBC keyword alias for ``application_intent``."""
    connect_retry_count: NotRequired[int]
    """Number of automatic connection retry attempts on broken idle connections."""
    connectretrycount: NotRequired[int]
    """ODBC keyword alias for ``connect_retry_count``."""
    connect_retry_interval: NotRequired[int]
    """Delay in seconds between automatic connection recovery attempts."""
    connectretryinterval: NotRequired[int]
    """ODBC keyword alias for ``connect_retry_interval``."""
    keep_alive: NotRequired[int]
    """TCP keepalive idle interval in milliseconds."""
    keepalive: NotRequired[int]
    """ODBC keyword alias for ``keep_alive``."""
    keep_alive_interval: NotRequired[int]
    """Interval in milliseconds between TCP keepalive probes."""
    keepaliveinterval: NotRequired[int]
    """ODBC keyword alias for ``keep_alive_interval``."""
    ip_address_preference: NotRequired[str]
    """Address family preference during DNS resolution (``IPv4First``, ``IPv6First``, or ``UsePlatformDefault``)."""
    ipaddresspreference: NotRequired[str]
    """ODBC keyword alias for ``ip_address_preference``."""
    packet_size: NotRequired[int]
    """TDS network packet size in bytes."""
    packetsize: NotRequired[int]
    """ODBC keyword alias for ``packet_size``."""
    connection_timeout: NotRequired[int]
    """Alias for ``timeout`` (login and connection-attempt timeout in seconds)."""
    login_timeout: NotRequired[int]
    """Alias for ``timeout`` (login and connection-attempt timeout in seconds)."""
    command_timeout: NotRequired[int]
    """Default SQL statement execution timeout in seconds assigned to ``connection.timeout``."""
    app: NotRequired[str]
    """Application name forwarded as ODBC ``APP`` (prefixed with ``MSSQL-Python`` and a pipe by the driver)."""
    application_name: NotRequired[str]
    """Alias normalized to ODBC ``APP``."""
    vector_type_support: NotRequired[Literal["off", "v1", "v2"]]
    """SQL Server native vector protocol support level (``off``, ``v1``, or ``v2``)."""
    vectortypesupport: NotRequired[Literal["off", "v1", "v2"]]
    """ODBC keyword alias for ``vector_type_support``."""
    retry_policy: NotRequired[Any]
    """Optional ``mssql_python.retry.RetryPolicy`` forwarded to ``mssql_python.connect``."""
    autocommit: NotRequired[bool]
    """Enable autocommit mode on new ``mssql-python`` connections."""
    attrs_before: NotRequired[dict[int, int | str | bytes]]
    """Pre-connect SQL_ATTR_* ODBC connection attributes dictionary (such as access tokens)."""
    timeout: NotRequired[int]
    """Login and connection-attempt timeout in seconds passed to ``mssql_python.connect(timeout=...)``."""
    native_uuid: NotRequired[bool]
    """Return ``UNIQUEIDENTIFIER`` columns as ``uuid.UUID`` objects instead of strings."""
    token_provider: NotRequired[TokenProvider]
    """Callable or Entra ID credential provider supplying OAuth access tokens."""
    extra: NotRequired[dict[str, Any]]
    """Additional connection attributes forwarded to ``mssql_python.connect``. Explicit options take precedence."""


class MssqlPythonPoolParams(MssqlPythonConnectionParams):
    """mssql-python driver-level pooling parameters."""

    pool_size: NotRequired[int]
    """Maximum number of connections retained in the process-wide ``mssql-python`` driver pool (``mssql_python.pooling(...)``)."""
    pool_idle_timeout: NotRequired[int]
    """Idle duration in seconds before pooled SQL Server connections are closed in the process-wide ``mssql-python`` pool."""
    pool_enabled: NotRequired[bool]
    """Enable process-wide ``mssql-python`` driver-level connection pooling (``mssql_python.pooling(...)``)."""


class MssqlPythonDriverFeatures(TypedDict):
    """mssql-python driver feature flags."""

    tenant_strategy: NotRequired[SyncTenantStrategy | TenantStrategyShorthand | None]
    """Opt-in tenant strategy, or the ``"session_context"`` shorthand, applied to every session and connection lease."""

    enable_pooling: NotRequired[bool]
    """Enable process-wide ``mssql-python`` driver pooling via ``mssql_python.pooling(...)`` (defaults to ``True``). Changes are ignored while pooling is already enabled."""
    json_serializer: "NotRequired[Callable[[Any], str]]"
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: "NotRequired[Callable[[str], Any]]"
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[MssqlPythonConnection], None]]"
    """Synchronous hook invoked with each raw ``mssql-python`` connection upon creation."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole SQL Server backend)."""


class MssqlPythonConnectionContext(SyncPoolConnectionContext):
    """Context manager for mssql-python sync connections."""

    __slots__ = ("_conn", "_pool")

    def __init__(self, config: "MssqlPythonConfig") -> None:
        super().__init__(config)
        self._conn: MssqlPythonConnection | None = None
        self._pool: Any = None

    def __enter__(self) -> "MssqlPythonConnection":
        try:
            if self._tenant_lease is not None:
                return cast("MssqlPythonConnection", self._tenant_lease.acquire())
            pool = self._config.provide_pool()
            conn = pool.acquire()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        self._pool = pool
        self._conn = conn
        return cast("MssqlPythonConnection", conn)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        if self._tenant_lease is not None:
            self._tenant_lease.release(exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            return None
        conn, self._conn = self._conn, None
        pool, self._pool = self._pool, None
        if conn is not None:
            if exc_type is not None:
                with contextlib.suppress(Exception):
                    conn.rollback()
            target_pool = pool if pool is not None else self._config.connection_instance
            if target_pool is not None:
                target_pool.release(conn)
        return None


class _MssqlPythonSyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ("_conn", "_pool")

    def __init__(self, config: "MssqlPythonConfig") -> None:
        super().__init__(config)
        self._conn: MssqlPythonConnection | None = None
        self._pool: Any = None

    def acquire_connection(self) -> "MssqlPythonConnection":
        try:
            if self._tenant_lease is not None:
                return cast("MssqlPythonConnection", self._tenant_lease.acquire())
            pool = self._config.provide_pool()
            conn = pool.acquire()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        self._pool = pool
        self._conn = conn
        return cast("MssqlPythonConnection", conn)

    def release_connection(self, _conn: "MssqlPythonConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            self._tenant_lease.release(_conn, **kwargs)
            return
        conn, self._conn = self._conn, None
        pool, self._pool = self._pool, None
        if conn is None:
            return
        target_pool = pool if pool is not None else self._config.connection_instance
        if target_pool is not None:
            target_pool.release(conn)


class _LazyMssqlPythonMigrationTracker:
    """Non-data descriptor that imports ``MssqlPythonSyncMigrationTracker`` on first access."""

    __slots__ = ("_cached",)

    def __init__(self) -> None:
        self._cached: type[MssqlPythonSyncMigrationTracker] | None = None

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> "type[MssqlPythonSyncMigrationTracker]":
        cached = self._cached
        if cached is None:
            from sqlspec.adapters.mssql_python.migrations import MssqlPythonSyncMigrationTracker

            cached = MssqlPythonSyncMigrationTracker
            self._cached = cached
        return cached


class MssqlPythonConfig(SyncDatabaseConfig[MssqlPythonConnection, MssqlPythonConnectionPool, MssqlPythonDriver]):
    """Configuration for mssql-python synchronous database connections."""

    __slots__ = ("_raw_connection_config", "_user_connection_hook")

    driver_type: "ClassVar[type[MssqlPythonDriver]]" = MssqlPythonDriver
    connection_type: "ClassVar[type[MssqlPythonConnection]]" = MssqlPythonConnection
    migration_tracker_type: "ClassVar[type[MssqlPythonSyncMigrationTracker]]" = cast(
        "type[MssqlPythonSyncMigrationTracker]", _LazyMssqlPythonMigrationTracker()
    )
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls", "session_context"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = MssqlPythonSessionContextStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = MssqlPythonTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_arrow_streaming: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[MssqlPythonConnectionContext]]" = MssqlPythonConnectionContext
    _session_factory_class: "ClassVar[type[_MssqlPythonSyncSessionConnectionHandler]]" = (
        _MssqlPythonSyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[MssqlPythonSessionContext]]" = MssqlPythonSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "MssqlPythonPoolParams | dict[str, Any] | None" = None,
        connection_instance: "MssqlPythonConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "MssqlPythonDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        normalized, features_dict, user_connection_hook = _normalize_mssql_python_init(
            connection_config, driver_features
        )
        self._raw_connection_config = dict(normalized)
        self._user_connection_hook = user_connection_hook
        statement_config, _ = apply_driver_features(statement_config or default_statement_config, features_dict)
        super().__init__(
            bind_key=bind_key,
            connection_config=normalized,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )
        if self.driver_features.get("tenant_strategy") is not None:
            if (
                self.connection_config.get("pool_enabled") is True
                or (driver_features or {}).get("enable_pooling") is True
            ):
                msg = "Tenant mode requires pool_enabled=False and enable_pooling=False"
                raise ImproperConfigurationError(msg)
            if connection_instance is not None and not connection_instance.require_unpooled:
                msg = "Tenant connection_instance must require verified unpooled operation"
                raise ImproperConfigurationError(msg)

    def create_connection(self) -> "MssqlPythonConnection":
        self._require_leased_tenant_connection()
        try:
            pool = self.provide_pool()
            return pool.acquire()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "MssqlPythonConfig": MssqlPythonConfig,
            "MssqlPythonConnection": MssqlPythonConnection,
            "MssqlPythonConnectionContext": MssqlPythonConnectionContext,
            "MssqlPythonConnectionParams": MssqlPythonConnectionParams,
            "MssqlPythonConnectionPool": MssqlPythonConnectionPool,
            "MssqlPythonDriver": MssqlPythonDriver,
            "MssqlPythonDriverFeatures": MssqlPythonDriverFeatures,
            "MssqlPythonPoolParams": MssqlPythonPoolParams,
            "MssqlPythonSessionContext": MssqlPythonSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return polling defaults for SQL Server queue fallback."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return merge_connection_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        if isinstance(spec_input, bool):
            if not spec_input:
                msg = f"{type(self).__name__} does not support False replica entries; pass True or explicit overrides"
                raise ImproperConfigurationError(msg)
            if not resolve_configured_database(self._raw_connection_config):
                msg = "SQL Server read-only intent requires a target database"
                raise ImproperConfigurationError(msg)
            return {"connection_config_overrides": {"application_intent": "ReadOnly", "multi_subnet_failover": True}}
        result: dict[str, Any] = {}
        if isinstance(spec_input, str):
            options: dict[str, Any] = {"connection_string" if "=" in spec_input else "host": spec_input}
        else:
            values = dict(spec_input)
            options = dict(values.pop("connection_config_overrides", {}))
            config_keys = {
                "driver_features_overrides",
                "statement_config",
                "migration_config",
                "extension_config",
                "observability_config",
                "bind_key",
            }
            for key in tuple(values):
                if key in config_keys or key in self.driver_features or key in DRIVER_FEATURE_LIFECYCLE_HOOKS:
                    result[key] = values.pop(key)
            options.update(values)
        string_options = dict(parse_odbc_connection_string(str(options.get("connection_string", ""))))
        intent = next(
            (value for key, value in string_options.items() if key.lower() == "applicationintent"), "ReadOnly"
        )
        failover = next((value for key, value in string_options.items() if key.lower() == "multisubnetfailover"), True)
        normalized_keys = {key.lower().replace("_", "") for key in options}
        extra_options = options.get("extra")
        if isinstance(extra_options, Mapping):
            normalized_keys.update(str(key).lower().replace("_", "") for key in extra_options)
        if "applicationintent" not in normalized_keys:
            options.setdefault("application_intent", intent)
        if "multisubnetfailover" not in normalized_keys:
            options.setdefault("multi_subnet_failover", failover)
        return {**result, "connection_config_overrides": options}

    def _create_pool(self) -> "MssqlPythonConnectionPool":
        connection_config = dict(self.connection_config)
        raw_command_timeout = connection_config.get("command_timeout")
        if raw_command_timeout is not None and (
            isinstance(raw_command_timeout, bool) or not isinstance(raw_command_timeout, int) or raw_command_timeout < 0
        ):
            msg = "mssql-python command_timeout must be a non-negative integer."
            raise ImproperConfigurationError(msg)
        try:
            pool_size = int(connection_config.get("pool_size", 100))
            pool_idle_timeout = int(connection_config.get("pool_idle_timeout", 600))
            tenant_mode = self.driver_features.get("tenant_strategy") is not None
            pool_enabled = (
                False
                if tenant_mode
                else bool(connection_config.get("pool_enabled", self.driver_features.get("enable_pooling", True)))
            )
            connection_string, connect_kwargs = build_connection_config(connection_config)
            return MssqlPythonConnectionPool(
                connection_string=connection_string,
                connect_kwargs=connect_kwargs,
                max_size=pool_size,
                idle_timeout=pool_idle_timeout,
                enabled=pool_enabled,
                require_unpooled=tenant_mode,
                command_timeout=raw_command_timeout,
                on_connection_create=self._user_connection_hook,
            )
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def _close_pool(self) -> None:
        if self.connection_instance is not None:
            self.connection_instance.close()
            self.connection_instance = None


def _normalize_mssql_python_init(
    connection_config: "MssqlPythonPoolParams | dict[str, Any] | None",
    driver_features: "MssqlPythonDriverFeatures | dict[str, Any] | None",
) -> "tuple[dict[str, Any], dict[str, Any], Callable[[MssqlPythonConnection], None] | None]":
    """Copy caller connection configuration and validate ``extra`` without flattening aliases."""
    normalized = dict(connection_config) if connection_config else {}
    extra = normalized.get("extra")
    if extra is not None and not isinstance(extra, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    if isinstance(extra, Mapping):
        normalized["extra"] = dict(extra)
    _, features_dict = apply_driver_features(default_statement_config, driver_features)
    hook = cast("Callable[[MssqlPythonConnection], None] | None", features_dict.pop("on_connection_create", None))
    return normalized, features_dict, hook


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, MssqlPythonError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
