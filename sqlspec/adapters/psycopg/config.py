"""Psycopg database configuration with direct field-based configuration."""

import asyncio
import inspect
import os
import sysconfig
import threading
from collections.abc import Mapping
from contextlib import nullcontext, suppress
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, Self, TypedDict, cast, overload

from mypy_extensions import mypyc_attr
from psycopg.adapt import AdaptersMap
from psycopg.types.json import set_json_dumps, set_json_loads

import sqlspec.adapters.psycopg._typing as _psycopg_typing
from sqlspec.adapters.psycopg._typing import (
    PsycopgAsyncConnection,
    PsycopgAsyncCursor,
    PsycopgAsyncSessionContext,
    PsycopgConnection,
    PsycopgSyncConnection,
    PsycopgSyncCursor,
    PsycopgSyncSessionContext,
)
from sqlspec.adapters.psycopg._typing import PsycopgAsyncConnectionPool as AsyncConnectionPool
from sqlspec.adapters.psycopg._typing import PsycopgAsyncNullConnectionPool as AsyncNullConnectionPool
from sqlspec.adapters.psycopg._typing import PsycopgConnectionPool as ConnectionPool
from sqlspec.adapters.psycopg._typing import PsycopgNullConnectionPool as NullConnectionPool
from sqlspec.adapters.psycopg.core import apply_driver_features, create_mapped_exception, default_statement_config
from sqlspec.adapters.psycopg.driver import (
    PsycopgAsyncDriver,
    PsycopgAsyncExceptionHandler,
    PsycopgSyncDriver,
    PsycopgSyncExceptionHandler,
)
from sqlspec.adapters.psycopg.tenant import (
    PsycopgAsyncRLSStrategy,
    PsycopgAsyncTenantLease,
    PsycopgSyncRLSStrategy,
    PsycopgSyncTenantLease,
    validate_psycopg_tenant_config,
)
from sqlspec.adapters.psycopg.type_converter import register_pgvector_async, register_pgvector_sync
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
    resolve_runtime_statement_config,
)
from sqlspec.driver import (
    AsyncPoolConnectionContext,
    AsyncPoolSessionFactory,
    SyncPoolConnectionContext,
    SyncPoolSessionFactory,
)
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.typing import ALLOYDB_CONNECTOR_INSTALLED
from sqlspec.utils.concurrency import is_free_threaded
from sqlspec.utils.config_tools import normalize_connection_config
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.tenant import TenantContextPayload

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from types import TracebackType
    from uuid import UUID

    from sqlspec.adapters.psycopg._typing import PsycopgAdaptContext as AdaptContext
    from sqlspec.adapters.psycopg._typing import PsycopgAsyncConnectFailedCB as AsyncConnectFailedCB
    from sqlspec.adapters.psycopg._typing import PsycopgAsyncConnectionCB as AsyncConnectionCB
    from sqlspec.adapters.psycopg._typing import PsycopgAsyncRowFactory as AsyncRowFactory
    from sqlspec.adapters.psycopg._typing import PsycopgConnectFailedCB as ConnectFailedCB
    from sqlspec.adapters.psycopg._typing import PsycopgConnection as Connection
    from sqlspec.adapters.psycopg._typing import PsycopgConnectionCB as ConnectionCB
    from sqlspec.adapters.psycopg._typing import PsycopgCursor as Cursor
    from sqlspec.adapters.psycopg._typing import PsycopgNativeAsyncConnection as AsyncConnection
    from sqlspec.adapters.psycopg._typing import PsycopgNativeAsyncCursor as AsyncCursor
    from sqlspec.adapters.psycopg._typing import PsycopgRowFactory as RowFactory
    from sqlspec.core import StatementConfig
    from sqlspec.core.tenant import AsyncTenantStrategy, SyncTenantStrategy, TenantStrategyShorthand

__all__ = (
    "PsycopgAsyncConfig",
    "PsycopgAsyncCursor",
    "PsycopgConnectionParams",
    "PsycopgDriverFeatures",
    "PsycopgPoolParams",
    "PsycopgSyncConfig",
    "PsycopgSyncCursor",
    "build_connection_config",
)


PsycopgSSLMode = Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]
logger: Final = get_logger("sqlspec.adapters.psycopg")
_ADAPTERS_INIT_LOCK: Final[threading.Lock] = threading.Lock()
_FREE_THREADED_LOG_LOCK: Final[threading.Lock] = threading.Lock()
_free_threaded_runtime_logged = False
_ALLOYDB_DIRECT_CONNECTION_KEYS: Final = ("conninfo", "host", "hostaddr", "port", "user", "password", "dbname", "db")
_PSYCOPG_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
    "conninfo",
    "dsn",
    "url",
    "connection_string",
    "host",
    "hostaddr",
    "port",
    "dbname",
    "database",
    "db",
    "user",
    "username",
    "password",
    "passfile",
    "service",
    "servicefile",
    "target_session_attrs",
)
_POOL_ONLY_CONFIG_KEYS: Final[frozenset[str]] = frozenset({
    "auth_token_provider",
    "check",
    "close_returns",
    "configure",
    "max_idle",
    "max_lifetime",
    "max_size",
    "max_waiting",
    "min_size",
    "name",
    "num_workers",
    "open",
    "reconnect_failed",
    "reconnect_timeout",
    "reset",
    "timeout",
})
_ALLOYDB_CONNECTOR_PACKAGE: Final = "google-cloud-alloydb-connector"
_DEFAULT_PSYCOPG_PREPARE_THRESHOLD: Final[int] = 5
_AUTH_TOKEN_DEFAULT_MAX_LIFETIME: Final[float] = 1800.0
_RUNTIME_FEATURE_KEYS: Final[frozenset[str]] = frozenset({
    "_statement_cache_holder",
    "active_extensions",
    "storage_capabilities",
})


class PsycopgConnectionParams(TypedDict):
    """Psycopg connection parameters."""

    conninfo: NotRequired[str]
    """PostgreSQL libpq connection URI or keyword/value conninfo string."""
    host: NotRequired[str]
    """Database server hostname or Unix socket directory."""
    port: NotRequired[int | str]
    """Server port or comma-separated multi-host ports (defaults to ``5432``)."""
    target_session_attrs: NotRequired[Literal["any", "read-write", "read-only", "primary", "standby", "prefer-standby"]]
    """Required server role for multi-host libpq connections."""
    load_balance_hosts: NotRequired[Literal["disable", "random"]]
    """Host connection ordering policy across multi-host targets."""
    user: NotRequired[str]
    """PostgreSQL role name used for authentication."""
    password: NotRequired[str]
    """Password or token for ``user``."""
    auth_token_provider: NotRequired["Callable[[], str] | Callable[[], Awaitable[str]]"]
    """Callable returning a fresh authentication password or IAM token on each connection attempt."""
    dbname: NotRequired[str]
    """Target PostgreSQL database name."""
    connect_timeout: NotRequired[int]
    """Connection establishment timeout in seconds."""
    options: NotRequired[str]
    """Command-line startup GUC options sent to the PostgreSQL backend."""
    application_name: NotRequired[str]
    """Application identifier reported in ``pg_stat_activity``."""
    sslmode: NotRequired[PsycopgSSLMode]
    """libpq TLS verification mode (``disable``, ``allow``, ``prefer``, ``require``, ``verify-ca``, or ``verify-full``)."""
    sslcert: NotRequired[str]
    """Path to the client TLS certificate file."""
    sslkey: NotRequired[str]
    """Path to the client TLS private key file."""
    sslrootcert: NotRequired[str]
    """Path to the trusted root CA certificate file."""
    autocommit: NotRequired[bool]
    """Enable Psycopg autocommit mode outside explicit transactions."""
    prepare_threshold: NotRequired[int | None]
    """Executions before server-side statement preparation, or ``None`` to disable prepared statements."""
    context: NotRequired["AdaptContext | None"]
    """Custom Psycopg ``AdaptContext`` used for type adaptation."""
    row_factory: NotRequired["RowFactory[Any] | AsyncRowFactory[Any] | None"]
    """Row factory applied to raw Psycopg connections or cursors."""
    cursor_factory: NotRequired["type[Cursor[Any] | AsyncCursor[Any]] | None"]
    """Custom Psycopg ``Cursor`` or ``AsyncCursor`` class."""
    extra: NotRequired["dict[str, Any]"]
    """Additional libpq keyword parameters forwarded to ``connect``. Explicit options take precedence."""


class PsycopgPoolParams(PsycopgConnectionParams):
    """Psycopg pool parameters."""

    min_size: NotRequired[int]
    """Minimum number of connections kept open in ``ConnectionPool`` / ``AsyncConnectionPool``."""
    max_size: NotRequired[int]
    """Maximum number of connections allowed in the pool."""
    connection_class: NotRequired["type[Connection[Any] | AsyncConnection[Any]]"]
    """Custom Psycopg ``Connection`` or ``AsyncConnection`` subclass."""
    name: NotRequired[str]
    """Pool identifier used in logs and worker thread names."""
    timeout: NotRequired[float]
    """Maximum wait time in seconds when acquiring a connection from the pool."""
    max_waiting: NotRequired[int]
    """Maximum number of queued callers waiting for a connection (``0`` means no limit)."""
    max_lifetime: NotRequired[float]
    """Maximum connection age in seconds before recycling."""
    max_idle: NotRequired[float]
    """Maximum idle duration in seconds before shrinking connections above ``min_size``."""
    reconnect_timeout: NotRequired[float]
    """Seconds to retry failed connection attempts before invoking ``reconnect_failed``."""
    num_workers: NotRequired[int]
    """Number of background maintenance workers run by ``psycopg_pool``."""
    open: NotRequired[bool | None]
    """Whether to open the pool immediately upon instantiation."""
    configure: NotRequired["ConnectionCB[PsycopgSyncConnection] | AsyncConnectionCB[PsycopgAsyncConnection] | None"]
    """Callback run once on each new physical connection before entering the pool."""
    check: NotRequired["ConnectionCB[PsycopgSyncConnection] | AsyncConnectionCB[PsycopgAsyncConnection] | None"]
    """Health-check callback run before lending out a pooled connection."""
    reset: NotRequired["ConnectionCB[PsycopgSyncConnection] | AsyncConnectionCB[PsycopgAsyncConnection] | None"]
    """Reset callback run when returning a connection to the pool."""
    close_returns: NotRequired[bool]
    """Make ``conn.close()`` return the connection to the pool instead of closing the socket."""
    reconnect_failed: NotRequired["ConnectFailedCB | AsyncConnectFailedCB | None"]
    """Callback invoked when pool reconnection attempts exceed ``reconnect_timeout``."""
    kwargs: NotRequired["dict[str, Any]"]
    """Explicit connection keyword mapping passed to ``psycopg.connect``."""


class PsycopgDriverFeatures(TypedDict):
    """Optional Psycopg driver feature flags, extension codecs, AlloyDB settings, and pooler modes."""

    enable_pgvector: NotRequired[bool]
    """Register ``pgvector`` adapters and promote the dialect when ``pgvector`` is installed."""
    enable_paradedb: NotRequired[bool]
    """Detect ``pg_search`` and promote the SQL dialect to ``paradedb`` (defaults to ``True``)."""
    enable_pg_textsearch: NotRequired[bool]
    """Detect ``pg_textsearch`` and promote the dialect for BM25 ``<@>`` ranking (defaults to ``True``)."""
    tenant_strategy: NotRequired["SyncTenantStrategy | AsyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``"rls"`` shorthand, applied to every session and connection lease."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to statement parameters and Psycopg JSON dumpers."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to Psycopg JSON/JSONB loaders."""
    on_connection_create: NotRequired["Callable[..., Any]"]
    """Sync or async callback invoked with each raw Psycopg connection after internal setup."""
    reset_session_on_release: NotRequired[bool]
    """Run ``DISCARD ALL`` on each connection before it returns to the pool (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel pub/sub support (defaults to ``True`` when ``events`` is configured)."""
    events_backend: NotRequired[Literal["notify", "notify_queue", "poll_queue"]]
    """Event transport backend (``notify`` for LISTEN/NOTIFY, ``notify_queue``, or ``poll_queue``)."""
    enable_alloydb: NotRequired[bool]
    """Route sync connections through ``google-cloud-alloydb-connector`` (defaults to ``False``)."""
    alloydb_instance_uri: NotRequired[str]
    """AlloyDB instance resource URI (``projects/.../locations/.../clusters/.../instances/...``)."""
    enable_alloydb_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the AlloyDB Python Connector."""
    alloydb_ip_type: NotRequired[str]
    """AlloyDB network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``PRIVATE``)."""
    enable_alloydb_columnar: NotRequired[bool]
    """Enable ``google_columnar_engine.enable_columnar_scan=on`` via startup ``options`` or per-transaction ``SET LOCAL``."""
    enable_pgcopy_binary: NotRequired[bool]
    """Enable binary streaming format for Arrow ingestion via PGCOPY binary protocol."""
    pooler_mode: NotRequired[Literal["session", "transaction", "statement", "auto"]]
    """External pooler compatibility mode; sets ``prepare_threshold=None`` in ``transaction`` or ``statement`` mode."""
    direct_dsn: NotRequired["str | Mapping[str, Any] | None"]
    """Direct PostgreSQL DSN or connection mapping bypassing the pooler for migrations and ``LISTEN/NOTIFY``."""
    enable_pooling: NotRequired[bool]
    """Enable connection pooling (defaults to ``True``; ``False`` uses ``NullConnectionPool`` / ``AsyncNullConnectionPool``)."""
    enable_free_threaded_pool_tuning: NotRequired[bool]
    """Scale unset sync pool ``max_size`` and ``num_workers`` for the host CPU count when running without the GIL (defaults to ``True``)."""


def build_connection_config(connection_config: "PsycopgPoolParams | Mapping[str, Any] | None") -> dict[str, Any]:
    """Build normalized psycopg connection configuration, resolving aliases for libpq compatibility.

    Maps connection string aliases (dsn, url, connection_string) to conninfo, database aliases
    (database, db) to dbname, and user aliases (username) to user, while discarding redundant keys
    that libpq rejects.
    """
    config = normalize_connection_config(connection_config, none_significant_keys=("prepare_threshold",))
    conninfo = _pop_alias(config, ("conninfo", "dsn", "url", "connection_string"))
    if conninfo is not None:
        config["conninfo"] = conninfo
    dbname = _pop_alias(config, ("dbname", "database", "db"))
    if dbname is not None:
        config["dbname"] = dbname
    user = _pop_alias(config, ("user", "username"))
    if user is not None:
        config["user"] = user
    return config


class PsycopgSyncConnectionContext(SyncPoolConnectionContext):
    """Context manager for Psycopg connections."""

    __slots__ = ()

    def __enter__(self) -> "PsycopgSyncConnection":
        if self._tenant_lease is not None:
            return cast("PsycopgSyncConnection", self._tenant_lease.acquire())
        try:
            self._ctx = self._config.provide_pool().connection()
            return cast("PsycopgSyncConnection", self._ctx.__enter__())
        except _psycopg_typing.psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        if self._tenant_lease is not None:
            self._tenant_lease.release(exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            return None
        if self._ctx is None:
            return None
        try:
            return cast("bool | None", self._ctx.__exit__(exc_type, exc_val, exc_tb))
        finally:
            self._ctx = None


class _PsycopgSyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> "PsycopgSyncConnection":
        if self._tenant_lease is not None:
            return cast("PsycopgSyncConnection", self._tenant_lease.acquire())
        try:
            self._ctx = self._config.provide_pool().connection()
            return cast("PsycopgSyncConnection", self._ctx.__enter__())
        except _psycopg_typing.psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    def release_connection(self, _conn: "PsycopgSyncConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            self._tenant_lease.release(_conn, **kwargs)
        elif self._ctx is not None:
            try:
                self._ctx.__exit__(kwargs.get("exc_type"), kwargs.get("exc_val"), kwargs.get("exc_tb"))
            finally:
                self._ctx = None


@mypyc_attr(native_class=False)
class PsycopgSyncConfig(SyncDatabaseConfig[PsycopgSyncConnection, ConnectionPool, PsycopgSyncDriver]):
    """Configuration for Psycopg synchronous database connections with direct field-based configuration."""

    driver_type: "ClassVar[type[PsycopgSyncDriver]]" = PsycopgSyncDriver
    connection_type: "ClassVar[type[PsycopgSyncConnection]]" = PsycopgSyncConnection
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PsycopgSyncRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PsycopgSyncTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = True
    supports_native_parquet_import: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[PsycopgSyncConnectionContext]]" = PsycopgSyncConnectionContext
    _session_factory_class: "ClassVar[type[_PsycopgSyncSessionConnectionHandler]]" = (
        _PsycopgSyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[PsycopgSyncSessionContext]]" = PsycopgSyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "PsycopgPoolParams | dict[str, Any] | None" = None,
        connection_instance: "ConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PsycopgDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Psycopg synchronous configuration.

        Args:
            connection_config: Connection and pool configuration parameters (TypedDict or dict)
            connection_instance: Existing pool instance to use
            migration_config: Migration configuration
            statement_config: Default SQL statement configuration
            driver_features: Optional driver feature configuration
            bind_key: Optional unique identifier for this configuration
            extension_config: Extension-specific configuration
            **kwargs: Additional keyword arguments
        """
        connection_config = build_connection_config(connection_config)

        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            validate_psycopg_tenant_config(
                driver_features or {}, connection_config, connection_instance, type(self).__name__
            )
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[PsycopgSyncConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        features_dict.setdefault("enable_alloydb", False)
        features_dict.setdefault("enable_alloydb_iam_auth", False)
        features_dict.setdefault("alloydb_ip_type", "PRIVATE")
        pooler_mode = features_dict.get("pooler_mode", "session")
        is_transaction_pooler = pooler_mode in {"transaction", "statement"}
        self._explicit_prepare_threshold = "prepare_threshold" in connection_config
        if is_transaction_pooler:
            connection_config.setdefault("prepare_threshold", None)
        if features_dict.get("enable_alloydb_columnar") and not is_transaction_pooler:
            existing_options = connection_config.get("options")
            columnar_opt = "-c google_columnar_engine.enable_columnar_scan=on"
            if not existing_options:
                connection_config["options"] = columnar_opt
            elif columnar_opt not in str(existing_options):
                connection_config["options"] = f"{existing_options} {columnar_opt}"
        self._probe_lock: threading.Lock = threading.Lock()
        self._pgvector_available: bool | None = None
        self._paradedb_available: bool | None = None
        self._pg_textsearch_available: bool | None = None
        self._pg_textsearch_probe_error: Exception | None = None
        self._alloydb_connector: Any | None = None

        super().__init__(
            connection_config=connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=extension_config,
            **kwargs,
        )

        self._validate_alloydb_config()

        if self.driver_features.get("tenant_strategy") is not None:
            self.driver_features["pooler_mode"] = validate_psycopg_tenant_config(
                self.driver_features, self.connection_config, self.connection_instance, "PsycopgSyncConfig"
            )

    @property
    def pg_textsearch_available(self) -> bool:
        """Return True if the pg_textsearch extension is available."""
        return bool(self._pg_textsearch_available)

    def derive_direct_config(self) -> Self:
        """Derive a session-mode Psycopg sync configuration targeting direct_dsn when configured."""
        direct_dsn = self.driver_features.get("direct_dsn")
        if not direct_dsn:
            return self
        conn_cfg = dict(self.connection_config)
        if isinstance(direct_dsn, Mapping):
            normalized_direct = build_connection_config(direct_dsn)
            if "conninfo" in normalized_direct:
                _strip_endpoint_identity(conn_cfg)
            conn_cfg.update(normalized_direct)
        else:
            _strip_endpoint_identity(conn_cfg)
            conn_cfg["conninfo"] = str(direct_dsn)
        is_pooled = self.driver_features.get("pooler_mode") in {"transaction", "statement"}
        if not self._explicit_prepare_threshold and is_pooled and conn_cfg.get("prepare_threshold") is None:
            conn_cfg.pop("prepare_threshold", None)
        features = {key: value for key, value in self.driver_features.items() if key not in _RUNTIME_FEATURE_KEYS}
        features["pooler_mode"] = "session"
        features["direct_dsn"] = None
        features["enable_alloydb"] = False
        features.pop("enable_cloud_sql", None)
        if self._user_connection_hook is not None:
            features["on_connection_create"] = self._user_connection_hook
        derived = type(self)(
            connection_config=conn_cfg,
            migration_config=dict(self.migration_config) if self.migration_config else None,
            statement_config=self.statement_config,
            driver_features=features,
            bind_key=self.bind_key,
            extension_config=dict(self.extension_config) if self.extension_config else None,
            observability_config=self.observability_config,
        )
        derived._tenant_key = self._tenant_key
        return derived

    def create_connection(self) -> "PsycopgSyncConnection":
        """Open a standalone connection owned by the caller.

        The connection is not bound to the pool, so closing it actually closes
        it and consumes no pool slot.

        Returns:
            A psycopg Connection instance.
        """
        self._require_leased_tenant_connection()
        connection_class, conninfo, connection_kwargs = self._connection_kwargs()
        connection = connection_class.connect(conninfo, **connection_kwargs)
        user_configure = self.connection_config.get("configure")
        try:
            self._configure_connection(cast("PsycopgSyncConnection", connection))
            if user_configure is not None and user_configure is not self._configure_connection:
                user_configure(cast("PsycopgSyncConnection", connection))
        except BaseException:
            with suppress(Exception):
                connection.close()
            raise
        return cast("PsycopgSyncConnection", connection)

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: None = None,
        bypass_tenant: Literal[False] = False,
        **kwargs: Any,
    ) -> "PsycopgSyncSessionContext": ...

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[PsycopgSyncDriver]": ...

    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "PsycopgSyncSessionContext | AbstractContextManager[PsycopgSyncDriver]":
        """Provide a driver session context manager.

        Args:
            *args: Additional arguments.
            statement_config: Optional statement configuration override.
            tenant: Tenant identity or payload bound until session cleanup; None inherits the current scope.
            bypass_tenant: Explicitly bypass tenant setup for this session.
            **kwargs: Additional keyword arguments.

        Returns:
            A PsycopgSyncDriver session context manager.
        """
        if bypass_tenant:
            if tenant is not None:
                msg = "provide_session() cannot combine tenant with bypass_tenant=True"
                raise ImproperConfigurationError(msg)
            return self._provide_sync_tenant_session(
                TenantContextPayload.bypass(), *args, statement_config=statement_config, **kwargs
            )
        if tenant is not None:
            return self._provide_sync_tenant_session(tenant, *args, statement_config=statement_config, **kwargs)
        handler = _PsycopgSyncSessionConnectionHandler(self)

        return PsycopgSyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self._default_runtime_statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
        )

    def provide_pool(self, *args: Any, **kwargs: Any) -> "ConnectionPool":
        """Provide pool instance.

        Returns:
            The connection pool.
        """
        if not self.connection_instance:
            self.connection_instance = self.create_pool()
        return self.connection_instance

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for Psycopg types.

        This provides all Psycopg-specific types that Litestar needs to recognize
        to avoid serialization attempts.

        Returns:
            Dictionary mapping type names to types.
        """
        namespace = super().get_signature_namespace()
        namespace.update({
            "PsycopgConnectionParams": PsycopgConnectionParams,
            "PsycopgPoolParams": PsycopgPoolParams,
            "PsycopgSyncConnectionContext": PsycopgSyncConnectionContext,
            "PsycopgSyncConnection": PsycopgSyncConnection,
            "PsycopgSyncCursor": PsycopgSyncCursor,
            "PsycopgSyncDriver": PsycopgSyncDriver,
            "PsycopgSyncExceptionHandler": PsycopgSyncExceptionHandler,
            "PsycopgSyncSessionContext": PsycopgSyncSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return polling defaults for PostgreSQL queue fallback."""

        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        if not self._explicit_prepare_threshold and "prepare_threshold" not in overrides:
            config.pop("prepare_threshold", None)
        return _normalize_derived_connection_config(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return _parse_replica_shorthand(spec_input)
        return super()._build_replica_spec_overrides(spec_input)

    def _validate_alloydb_config(self) -> None:
        """Validate sync-only AlloyDB connector configuration."""
        if not self.driver_features.get("enable_alloydb", False):
            return

        if not ALLOYDB_CONNECTOR_INSTALLED:
            raise MissingDependencyError(package=_ALLOYDB_CONNECTOR_PACKAGE, install_package=_ALLOYDB_CONNECTOR_PACKAGE)

        instance_uri = self.driver_features.get("alloydb_instance_uri")
        if not instance_uri:
            msg = (
                "alloydb_instance_uri required when enable_alloydb is True. "
                "Format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
            )
            raise ImproperConfigurationError(msg)

        if not str(instance_uri).startswith("projects/"):
            msg = (
                f"Invalid AlloyDB instance URI format: {instance_uri}. "
                "Expected format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
            )
            raise ImproperConfigurationError(msg)

    def _setup_alloydb_connector(
        self, config: "dict[str, Any]", pool_parameters: "dict[str, Any] | None" = None
    ) -> None:
        """Setup AlloyDB connector and configure psycopg-pool connection_class."""
        if self._alloydb_connector is None:
            self._alloydb_connector = _psycopg_typing.PsycopgAlloydbConnector()

        user = config.get("user")
        password = config.get("password")
        database = config.get("dbname") or config.get("db")
        prepare_threshold = config.pop("prepare_threshold", _DEFAULT_PSYCOPG_PREPARE_THRESHOLD)

        for key in _ALLOYDB_DIRECT_CONNECTION_KEYS:
            config.pop(key, None)

        if pool_parameters is not None:
            pool_parameters["connection_class"] = _make_alloydb_connection_class(
                connector=self._alloydb_connector,
                instance_uri=str(self.driver_features["alloydb_instance_uri"]),
                enable_iam_auth=bool(self.driver_features.get("enable_alloydb_iam_auth", False)),
                ip_type=str(self.driver_features.get("alloydb_ip_type", "PRIVATE")),
                user=cast("str | None", user),
                password=cast("str | None", password),
                database=cast("str | None", database),
                prepare_threshold=cast("int | None", prepare_threshold),
            )

    def _create_pool(self) -> "ConnectionPool":
        """Create the actual connection pool."""
        all_config = dict(self.connection_config)
        auth_token_provider = all_config.pop("auth_token_provider", None)
        default_max_lifetime = _AUTH_TOKEN_DEFAULT_MAX_LIFETIME if auth_token_provider is not None else 3600.0

        pool_parameters = {
            "connection_class": all_config.pop("connection_class", None),
            "min_size": all_config.pop("min_size", 4),
            "max_size": all_config.pop("max_size", None),
            "name": all_config.pop("name", None),
            "timeout": all_config.pop("timeout", 30.0),
            "max_waiting": all_config.pop("max_waiting", 0),
            "max_lifetime": all_config.pop("max_lifetime", default_max_lifetime),
            "max_idle": all_config.pop("max_idle", 600.0),
            "reconnect_timeout": all_config.pop("reconnect_timeout", 300.0),
            "reconnect_failed": all_config.pop("reconnect_failed", None),
            "num_workers": all_config.pop("num_workers", 3),
            "open": all_config.pop("open", True),
            "check": all_config.pop("check", None),
            "reset": all_config.pop("reset", None),
            "close_returns": all_config.pop("close_returns", False),
        }

        if callable(auth_token_provider) and not self.driver_features.get("enable_alloydb", False):
            base_conn_cls = cast(
                "type[PsycopgConnection[Any]]", pool_parameters.get("connection_class") or PsycopgConnection
            )
            pool_parameters["connection_class"] = _make_token_provider_sync_connection_class(
                base_conn_cls, cast("Callable[[], str]", auth_token_provider)
            )

        if self.driver_features.get("reset_session_on_release", False):
            pool_parameters["reset"] = _build_session_reset(pool_parameters.get("reset"))

        user_configure = all_config.pop("configure", None)
        if user_configure is not None and user_configure is not self._configure_connection:

            def _chained_configure(conn: "PsycopgSyncConnection") -> None:
                self._configure_connection(conn)
                user_configure(conn)

            pool_parameters["configure"] = _chained_configure
        else:
            pool_parameters["configure"] = self._configure_connection

        pool_parameters = {k: v for k, v in pool_parameters.items() if v is not None}

        conninfo = all_config.pop("conninfo", None)
        kwargs = all_config.pop("kwargs", {})
        all_config.update(kwargs)

        if self.driver_features.get("enable_alloydb", False):
            if conninfo is not None:
                all_config["conninfo"] = conninfo
            self._setup_alloydb_connector(all_config, pool_parameters)
            conninfo = None

        pooling_disabled = not bool(self.driver_features.get("enable_pooling", True))
        _log_free_threaded_runtime_once()
        pool_cls = NullConnectionPool if pooling_disabled else ConnectionPool
        if pooling_disabled:
            pool_parameters.pop("min_size", None)
        else:
            _apply_free_threaded_pool_defaults(pool_parameters, self.connection_config, self.driver_features)

        try:
            pool = pool_cls(conninfo or "", kwargs=all_config, **pool_parameters)
        except _psycopg_typing.psycopg_module.Error as exc:
            raise create_mapped_exception(exc) from exc

        return pool

    def _configure_connection(self, conn: "PsycopgSyncConnection") -> None:
        autocommit_setting = self.connection_config.get("autocommit")
        if autocommit_setting is not None:
            conn.autocommit = autocommit_setting

        serializer = self.driver_features.get("json_serializer", to_json)
        deserializer = self.driver_features.get("json_deserializer", from_json)
        _configure_json_adapters(conn, serializer, deserializer)

        if self._pgvector_available is None:
            with self._probe_lock:
                if self._pgvector_available is None:
                    detected_extensions: set[str] = set()
                    extensions = build_postgres_extension_probe_names(self.driver_features)
                    probe_succeeded = True
                    if extensions:
                        try:
                            cursor = conn.execute(
                                "SELECT extname FROM pg_extension WHERE extname = ANY(%s::text[])", (extensions,)
                            )
                            results = cursor.fetchall()
                            detected_extensions = {
                                cast("str", r["extname"] if isinstance(r, Mapping) else r[0]) for r in results
                            }
                        except Exception as exc:
                            probe_succeeded = False
                            self._pg_textsearch_probe_error = exc
                            if not conn.autocommit:
                                with suppress(Exception):
                                    conn.rollback()
                    if probe_succeeded:
                        statement_config, pgvector_available, paradedb_available = resolve_postgres_extension_state(
                            self.statement_config, self.driver_features, detected_extensions
                        )
                        self.statement_config = statement_config
                        self._paradedb_available = paradedb_available
                        self._pg_textsearch_available = is_postgres_extension_active(
                            self.driver_features, "pg_textsearch"
                        )
                        self._pgvector_available = pgvector_available
                    if not conn.autocommit:
                        conn.rollback()

        if self._pgvector_available:
            register_pgvector_sync(conn)

        if self._user_connection_hook is not None:
            try:
                self._user_connection_hook(conn)
                if not conn.autocommit:
                    conn.commit()
            except BaseException:
                if not conn.autocommit:
                    with suppress(Exception):
                        conn.rollback()
                raise

    def _ensure_pg_textsearch_available(self) -> None:
        if self._pg_textsearch_available:
            return
        msg = "ADK memory enable_bm25 requires the pg_textsearch PostgreSQL extension"
        raise ImproperConfigurationError(msg) from self._pg_textsearch_probe_error

    def _close_pool(self) -> None:
        """Close the actual connection pool and cleanup connectors."""
        try:
            if self.connection_instance:
                self.connection_instance.close()
        finally:
            self.connection_instance = None
            if self._alloydb_connector is not None:
                self._alloydb_connector.close()
                self._alloydb_connector = None

    def _connection_kwargs(self) -> "tuple[type[Any], str, dict[str, Any]]":
        """Split the pooled configuration into standalone connect arguments.

        Returns:
            The connection class, the conninfo string, and the connect kwargs.
        """
        all_config = {k: v for k, v in self.connection_config.items() if k not in _POOL_ONLY_CONFIG_KEYS}
        auth_token_provider = self.connection_config.get("auth_token_provider")
        if callable(auth_token_provider):
            all_config["password"] = str(auth_token_provider())
        connection_class = all_config.pop("connection_class", None) or PsycopgConnection
        conninfo = all_config.pop("conninfo", None)
        all_config.update(all_config.pop("kwargs", {}))
        if self.driver_features.get("enable_alloydb", False):
            if conninfo is not None:
                all_config["conninfo"] = conninfo
            alloydb_parameters: dict[str, Any] = {}
            self._setup_alloydb_connector(all_config, alloydb_parameters)
            connection_class = alloydb_parameters["connection_class"]
            conninfo = None
        return cast("type[Any]", connection_class), str(conninfo or ""), all_config


class PsycopgAsyncConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for Psycopg connections."""

    __slots__ = ("_ctx",)

    def __init__(self, config: "PsycopgAsyncConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def __aenter__(self) -> "PsycopgAsyncConnection":
        if self._tenant_lease is not None:
            return cast("PsycopgAsyncConnection", await self._tenant_lease.acquire())
        try:
            pool = await self._config.provide_pool()
            self._ctx = pool.connection()
            return cast("PsycopgAsyncConnection", await self._ctx.__aenter__())
        except _psycopg_typing.psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        if self._tenant_lease is not None:
            await self._tenant_lease.release(exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            return None
        if self._ctx is not None:
            try:
                return cast("bool | None", await self._ctx.__aexit__(exc_type, exc_val, exc_tb))
            finally:
                self._ctx = None
        return None


class _PsycopgAsyncSessionConnectionHandler(AsyncPoolSessionFactory):
    __slots__ = ("_ctx",)

    def __init__(self, config: "PsycopgAsyncConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def acquire_connection(self) -> "PsycopgAsyncConnection":
        if self._tenant_lease is not None:
            return cast("PsycopgAsyncConnection", await self._tenant_lease.acquire())
        try:
            pool = await self._config.provide_pool()
            self._ctx = pool.connection()
            return cast("PsycopgAsyncConnection", await self._ctx.__aenter__())
        except _psycopg_typing.psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    async def release_connection(self, _conn: "PsycopgAsyncConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            await self._tenant_lease.release(_conn, **kwargs)
        elif self._ctx is not None:
            try:
                await self._ctx.__aexit__(kwargs.get("exc_type"), kwargs.get("exc_val"), kwargs.get("exc_tb"))
            finally:
                self._ctx = None


@mypyc_attr(native_class=False)
class PsycopgAsyncConfig(AsyncDatabaseConfig[PsycopgAsyncConnection, AsyncConnectionPool, PsycopgAsyncDriver]):
    """Configuration for Psycopg asynchronous database connections with direct field-based configuration."""

    driver_type: ClassVar[type[PsycopgAsyncDriver]] = PsycopgAsyncDriver
    connection_type: "ClassVar[type[PsycopgAsyncConnection]]" = PsycopgAsyncConnection
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PsycopgAsyncRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PsycopgAsyncTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: ClassVar[bool] = True
    supports_native_arrow_import: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = True
    supports_native_parquet_import: ClassVar[bool] = True
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[PsycopgAsyncConnectionContext]]" = PsycopgAsyncConnectionContext
    _session_factory_class: "ClassVar[type[_PsycopgAsyncSessionConnectionHandler]]" = (
        _PsycopgAsyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[PsycopgAsyncSessionContext]]" = PsycopgAsyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "PsycopgPoolParams | dict[str, Any] | None" = None,
        connection_instance: "AsyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PsycopgDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Psycopg asynchronous configuration.

        Args:
            connection_config: Connection and pool configuration parameters (TypedDict or dict)
            connection_instance: Existing pool instance to use
            migration_config: Migration configuration
            statement_config: Default SQL statement configuration
            driver_features: Optional driver feature configuration
            bind_key: Optional unique identifier for this configuration
            extension_config: Extension-specific configuration
            **kwargs: Additional keyword arguments
        """
        connection_config = build_connection_config(connection_config)

        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            validate_psycopg_tenant_config(
                driver_features or {}, connection_config, connection_instance, type(self).__name__
            )
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        if features_dict.get("enable_alloydb", False):
            msg = "Google AlloyDB connector integration (enable_alloydb) is only supported on PsycopgSyncConfig"
            raise ImproperConfigurationError(msg)
        self._user_connection_hook: Callable[[PsycopgAsyncConnection], Awaitable[None]] | None = features_dict.pop(
            "on_connection_create", None
        )
        pooler_mode = features_dict.get("pooler_mode", "session")
        is_transaction_pooler = pooler_mode in {"transaction", "statement"}
        self._explicit_prepare_threshold = "prepare_threshold" in connection_config
        if is_transaction_pooler:
            connection_config.setdefault("prepare_threshold", None)
        if features_dict.get("enable_alloydb_columnar") and not is_transaction_pooler:
            existing_options = connection_config.get("options")
            columnar_opt = "-c google_columnar_engine.enable_columnar_scan=on"
            if not existing_options:
                connection_config["options"] = columnar_opt
            elif columnar_opt not in str(existing_options):
                connection_config["options"] = f"{existing_options} {columnar_opt}"
        self._probe_lock: asyncio.Lock | None = None
        self._pgvector_available: bool | None = None
        self._paradedb_available: bool | None = None
        self._pg_textsearch_available: bool | None = None
        self._pg_textsearch_probe_error: Exception | None = None

        super().__init__(
            connection_config=connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=extension_config,
            **kwargs,
        )

        if self.driver_features.get("tenant_strategy") is not None:
            self.driver_features["pooler_mode"] = validate_psycopg_tenant_config(
                self.driver_features, self.connection_config, self.connection_instance, "PsycopgAsyncConfig"
            )

    @property
    def pg_textsearch_available(self) -> bool:
        """Return True if the pg_textsearch extension is available."""
        return bool(self._pg_textsearch_available)

    def derive_direct_config(self) -> Self:
        """Derive a session-mode Psycopg async configuration targeting direct_dsn when configured."""
        direct_dsn = self.driver_features.get("direct_dsn")
        if not direct_dsn:
            return self
        conn_cfg = dict(self.connection_config)
        if isinstance(direct_dsn, Mapping):
            normalized_direct = build_connection_config(direct_dsn)
            if "conninfo" in normalized_direct:
                _strip_endpoint_identity(conn_cfg)
            conn_cfg.update(normalized_direct)
        else:
            _strip_endpoint_identity(conn_cfg)
            conn_cfg["conninfo"] = str(direct_dsn)
        is_pooled = self.driver_features.get("pooler_mode") in {"transaction", "statement"}
        if not self._explicit_prepare_threshold and is_pooled and conn_cfg.get("prepare_threshold") is None:
            conn_cfg.pop("prepare_threshold", None)
        features = {key: value for key, value in self.driver_features.items() if key not in _RUNTIME_FEATURE_KEYS}
        features["pooler_mode"] = "session"
        features["direct_dsn"] = None
        features["enable_alloydb"] = False
        features.pop("enable_cloud_sql", None)
        if self._user_connection_hook is not None:
            features["on_connection_create"] = self._user_connection_hook
        derived = type(self)(
            connection_config=conn_cfg,
            migration_config=dict(self.migration_config) if self.migration_config else None,
            statement_config=self.statement_config,
            driver_features=features,
            bind_key=self.bind_key,
            extension_config=dict(self.extension_config) if self.extension_config else None,
            observability_config=self.observability_config,
        )
        derived._tenant_key = self._tenant_key
        return derived

    async def create_connection(self) -> "PsycopgAsyncConnection":
        """Open a standalone connection owned by the caller.

        The connection is not bound to the pool, so closing it actually closes
        it and consumes no pool slot.

        Returns:
            A psycopg AsyncConnection instance.
        """
        self._require_leased_tenant_connection()
        connection_class, conninfo, connection_kwargs = self._connection_kwargs()
        auth_token_provider = self.connection_config.get("auth_token_provider")
        if callable(auth_token_provider):
            token_result = auth_token_provider()
            if inspect.isawaitable(token_result):
                token_result = await token_result
            connection_kwargs["password"] = str(token_result)
        connection = await connection_class.connect(conninfo, **connection_kwargs)
        user_configure = self.connection_config.get("configure")
        try:
            await self._configure_async_connection(cast("PsycopgAsyncConnection", connection))
            if user_configure is not None and user_configure is not self._configure_async_connection:
                await user_configure(cast("PsycopgAsyncConnection", connection))
        except BaseException:
            with suppress(Exception):
                await connection.close()
            raise
        return cast("PsycopgAsyncConnection", connection)

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for PsycopgAsyncConfig types.

        Returns:
            Dictionary mapping type names to types.
        """
        namespace = super().get_signature_namespace()
        namespace.update({
            "PsycopgAsyncConnectionContext": PsycopgAsyncConnectionContext,
            "PsycopgAsyncConnection": PsycopgAsyncConnection,
            "PsycopgAsyncCursor": PsycopgAsyncCursor,
            "PsycopgAsyncDriver": PsycopgAsyncDriver,
            "PsycopgAsyncExceptionHandler": PsycopgAsyncExceptionHandler,
            "PsycopgAsyncSessionContext": PsycopgAsyncSessionContext,
            "PsycopgConnectionParams": PsycopgConnectionParams,
            "PsycopgPoolParams": PsycopgPoolParams,
        })
        return namespace

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: None = None,
        bypass_tenant: Literal[False] = False,
        **kwargs: Any,
    ) -> "PsycopgAsyncSessionContext": ...

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[PsycopgAsyncDriver]": ...

    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "PsycopgAsyncSessionContext | AbstractAsyncContextManager[PsycopgAsyncDriver]":
        """Provide an async driver session context manager.

        Args:
            *args: Additional arguments.
            statement_config: Optional statement configuration override.
            tenant: Tenant identity or payload bound until session cleanup; None inherits the current scope.
            bypass_tenant: Explicitly bypass tenant setup for this session.
            **kwargs: Additional keyword arguments.

        Returns:
            A PsycopgAsyncDriver session context manager.
        """
        if bypass_tenant:
            if tenant is not None:
                msg = "provide_session() cannot combine tenant with bypass_tenant=True"
                raise ImproperConfigurationError(msg)
            return self._provide_async_tenant_session(
                TenantContextPayload.bypass(), *args, statement_config=statement_config, **kwargs
            )
        if tenant is not None:
            return self._provide_async_tenant_session(tenant, *args, statement_config=statement_config, **kwargs)
        handler = _PsycopgAsyncSessionConnectionHandler(self)

        return PsycopgAsyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self._default_runtime_statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
        )

    async def provide_pool(self, *args: Any, **kwargs: Any) -> "AsyncConnectionPool":
        """Provide async pool instance.

        Returns:
            The async connection pool.
        """
        if not self.connection_instance:
            self.connection_instance = await self.create_pool()
        return self.connection_instance

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return polling defaults for PostgreSQL queue fallback."""

        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        if not self._explicit_prepare_threshold and "prepare_threshold" not in overrides:
            config.pop("prepare_threshold", None)
        return _normalize_derived_connection_config(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return _parse_replica_shorthand(spec_input)
        return super()._build_replica_spec_overrides(spec_input)

    async def _create_pool(self) -> "AsyncConnectionPool":
        """Create the actual async connection pool."""

        all_config = dict(self.connection_config)
        auth_token_provider = all_config.pop("auth_token_provider", None)
        default_max_lifetime = _AUTH_TOKEN_DEFAULT_MAX_LIFETIME if auth_token_provider is not None else 3600.0

        pool_parameters = {
            "connection_class": all_config.pop("connection_class", None),
            "min_size": all_config.pop("min_size", 4),
            "max_size": all_config.pop("max_size", None),
            "name": all_config.pop("name", None),
            "timeout": all_config.pop("timeout", 30.0),
            "max_waiting": all_config.pop("max_waiting", 0),
            "max_lifetime": all_config.pop("max_lifetime", default_max_lifetime),
            "max_idle": all_config.pop("max_idle", 600.0),
            "reconnect_timeout": all_config.pop("reconnect_timeout", 300.0),
            "reconnect_failed": all_config.pop("reconnect_failed", None),
            "num_workers": all_config.pop("num_workers", 3),
            "check": all_config.pop("check", None),
            "reset": all_config.pop("reset", None),
            "close_returns": all_config.pop("close_returns", False),
        }
        if callable(auth_token_provider):
            base_async_cls = cast(
                "type[PsycopgAsyncConnection]", pool_parameters.get("connection_class") or PsycopgAsyncConnection
            )
            pool_parameters["connection_class"] = _make_token_provider_async_connection_class(
                base_async_cls, cast("Callable[[], str | Awaitable[str]]", auth_token_provider)
            )
        open_pool = all_config.pop("open", True)
        pool_parameters["open"] = False if open_pool is True else open_pool

        if self.driver_features.get("reset_session_on_release", False):
            pool_parameters["reset"] = _build_async_session_reset(pool_parameters.get("reset"))

        user_configure = all_config.pop("configure", None)
        if user_configure is not None and user_configure is not self._configure_async_connection:

            async def _chained_async_configure(conn: "PsycopgAsyncConnection") -> None:
                await self._configure_async_connection(conn)
                await user_configure(conn)

            pool_parameters["configure"] = _chained_async_configure
        else:
            pool_parameters["configure"] = self._configure_async_connection

        pool_parameters = {k: v for k, v in pool_parameters.items() if v is not None}

        conninfo = all_config.pop("conninfo", None)
        kwargs = all_config.pop("kwargs", {})
        all_config.update(kwargs)

        pooling_disabled = not bool(self.driver_features.get("enable_pooling", True))
        _log_free_threaded_runtime_once()
        pool_cls = AsyncNullConnectionPool if pooling_disabled else AsyncConnectionPool
        if pooling_disabled:
            pool_parameters.pop("min_size", None)

        try:
            pool = pool_cls(conninfo or "", kwargs=all_config, **pool_parameters)

            if open_pool is True:
                await pool.open()
        except _psycopg_typing.psycopg_module.Error as exc:
            raise create_mapped_exception(exc) from exc

        return pool

    async def _configure_async_connection(self, conn: "PsycopgAsyncConnection") -> None:
        autocommit_setting = self.connection_config.get("autocommit")
        if autocommit_setting is not None:
            await conn.set_autocommit(autocommit_setting)

        serializer = self.driver_features.get("json_serializer", to_json)
        deserializer = self.driver_features.get("json_deserializer", from_json)
        _configure_json_adapters(conn, serializer, deserializer)

        if self._pgvector_available is None:
            if self._probe_lock is None:
                self._probe_lock = asyncio.Lock()
            async with self._probe_lock:
                if self._pgvector_available is None:
                    detected_extensions: set[str] = set()
                    extensions = build_postgres_extension_probe_names(self.driver_features)
                    probe_succeeded = True
                    if extensions:
                        try:
                            cursor = await conn.execute(
                                "SELECT extname FROM pg_extension WHERE extname = ANY(%s::text[])", (extensions,)
                            )
                            results = await cursor.fetchall()
                            detected_extensions = {
                                cast("str", r["extname"] if isinstance(r, Mapping) else r[0]) for r in results
                            }
                        except Exception as exc:
                            probe_succeeded = False
                            self._pg_textsearch_probe_error = exc
                            if not conn.autocommit:
                                with suppress(Exception):
                                    await conn.rollback()
                    if probe_succeeded:
                        statement_config, pgvector_available, paradedb_available = resolve_postgres_extension_state(
                            self.statement_config, self.driver_features, detected_extensions
                        )
                        self.statement_config = statement_config
                        self._paradedb_available = paradedb_available
                        self._pg_textsearch_available = is_postgres_extension_active(
                            self.driver_features, "pg_textsearch"
                        )
                        self._pgvector_available = pgvector_available
                    if not conn.autocommit:
                        await conn.rollback()

        if self._pgvector_available:
            await register_pgvector_async(conn)

        if self._user_connection_hook is not None:
            try:
                hook_res = self._user_connection_hook(conn)
                if inspect.isawaitable(hook_res):
                    await hook_res
                if not conn.autocommit:
                    await conn.commit()
            except BaseException:
                if not conn.autocommit:
                    with suppress(Exception):
                        await conn.rollback()
                raise

    def _ensure_pg_textsearch_available(self) -> None:
        if self._pg_textsearch_available:
            return
        msg = "ADK memory enable_bm25 requires the pg_textsearch PostgreSQL extension"
        raise ImproperConfigurationError(msg) from self._pg_textsearch_probe_error

    async def _close_pool(self) -> None:
        """Close the actual async connection pool."""
        if not self.connection_instance:
            return

        try:
            await self.connection_instance.close()
        finally:
            self.connection_instance = None

    def _connection_kwargs(self) -> "tuple[type[Any], str, dict[str, Any]]":
        """Split the pooled configuration into standalone connect arguments.

        Returns:
            The connection class, the conninfo string, and the connect kwargs.
        """
        all_config = {k: v for k, v in self.connection_config.items() if k not in _POOL_ONLY_CONFIG_KEYS}
        connection_class = all_config.pop("connection_class", None) or PsycopgAsyncConnection
        conninfo = all_config.pop("conninfo", None)
        all_config.update(all_config.pop("kwargs", {}))
        return cast("type[Any]", connection_class), str(conninfo or ""), all_config


def _build_session_reset(user_reset: "Callable[..., Any] | None") -> "Callable[..., Any]":
    """Chain the built-in ``DISCARD ALL`` reset ahead of a user pool ``reset`` callback.

    Args:
        user_reset: Optional callback supplied through the pool configuration.

    Returns:
        Callback that resets the session and then runs the user callback.
    """

    def reset(connection: Any) -> None:
        autocommit = connection.autocommit
        connection.autocommit = True
        try:
            connection.execute("DISCARD ALL")
        finally:
            connection.autocommit = autocommit
        if user_reset is not None:
            user_reset(connection)

    return reset


def _build_async_session_reset(user_reset: "Callable[..., Any] | None") -> "Callable[..., Any]":
    """Chain the built-in ``DISCARD ALL`` reset ahead of a user pool ``reset`` callback.

    Args:
        user_reset: Optional callback supplied through the pool configuration.

    Returns:
        Coroutine function that resets the session and then runs the user callback.
    """

    async def reset(connection: Any) -> None:
        autocommit = connection.autocommit
        await connection.set_autocommit(True)
        try:
            await connection.execute("DISCARD ALL")
        finally:
            await connection.set_autocommit(autocommit)
        if user_reset is not None:
            result = user_reset(connection)
            if inspect.isawaitable(result):
                await result

    return reset


def _make_alloydb_connection_class(
    *,
    connector: Any,
    instance_uri: str,
    enable_iam_auth: bool,
    ip_type: str,
    user: str | None,
    password: str | None,
    database: str | None,
    prepare_threshold: int | None = _DEFAULT_PSYCOPG_PREPARE_THRESHOLD,
) -> "type[PsycopgConnection[Any]]":
    """Build a psycopg connection class backed by the AlloyDB connector."""

    class _AlloyDBPsycopgConnection(PsycopgConnection[Any]):
        default_prepare_threshold: ClassVar[int | None] = prepare_threshold

        @classmethod
        def connect(
            cls,
            conninfo: str = "",
            *,
            autocommit: bool = False,
            prepare_threshold: int | None = prepare_threshold,
            context: "AdaptContext | None" = None,
            row_factory: "RowFactory[Any] | None" = None,
            cursor_factory: "type[Cursor[Any]] | None" = None,
            **kwargs: str | int | None,
        ) -> Self:
            _ = (cls, conninfo, context)
            connector_kwargs = dict(kwargs)
            connector_kwargs["enable_iam_auth"] = enable_iam_auth
            connector_kwargs["ip_type"] = ip_type
            if user is not None:
                connector_kwargs["user"] = user
            if password is not None:
                connector_kwargs["password"] = password
            if database is not None:
                connector_kwargs["db"] = database
            conn = connector.connect(instance_uri, "psycopg", **connector_kwargs)
            if autocommit:
                conn.autocommit = autocommit
            if prepare_threshold != _DEFAULT_PSYCOPG_PREPARE_THRESHOLD:
                conn.prepare_threshold = prepare_threshold
            if row_factory is not None:
                conn.row_factory = row_factory
            if cursor_factory is not None:
                conn.cursor_factory = cursor_factory
            return cast("Self", conn)

    return _AlloyDBPsycopgConnection


def _make_token_provider_sync_connection_class(
    base_cls: "type[PsycopgConnection[Any]]", provider: "Callable[[], str]"
) -> "type[PsycopgConnection[Any]]":
    """Build a Psycopg sync connection subclass that refreshes ``password`` from ``provider``."""

    class _TokenProviderPsycopgConnection(base_cls):  # type: ignore[valid-type,misc]
        @classmethod
        def connect(cls, conninfo: str = "", **kwargs: Any) -> Self:
            kwargs["password"] = str(provider())
            return cast("Self", super().connect(conninfo, **kwargs))

    return _TokenProviderPsycopgConnection


def _make_token_provider_async_connection_class(
    base_cls: "type[PsycopgAsyncConnection]", provider: "Callable[[], str | Awaitable[str]]"
) -> "type[PsycopgAsyncConnection]":
    """Build a Psycopg async connection subclass that refreshes ``password`` from ``provider``."""

    class _TokenProviderPsycopgAsyncConnection(base_cls):  # type: ignore[valid-type,misc]
        @classmethod
        async def connect(cls, conninfo: str = "", **kwargs: Any) -> Self:
            token_result = provider()
            if inspect.isawaitable(token_result):
                token_result = await token_result
            kwargs["password"] = str(token_result)
            return cast("Self", await super().connect(conninfo, **kwargs))

    return _TokenProviderPsycopgAsyncConnection


def _pop_alias(config: "dict[str, Any]", aliases: "tuple[str, ...]") -> Any:
    """Pop every alias key from config and return the first non-None value."""
    found = None
    for alias in aliases:
        value = config.pop(alias, None)
        if found is None and value is not None:
            found = value
    return found


def _strip_endpoint_identity(config: "dict[str, Any]") -> None:
    """Remove inherited endpoint identity fields from config and nested kwargs."""
    for key in _PSYCOPG_ENDPOINT_IDENTITY_KEYS:
        config.pop(key, None)
    nested_kwargs = config.get("kwargs")
    if isinstance(nested_kwargs, dict):
        cleaned = dict(nested_kwargs)
        for key in _PSYCOPG_ENDPOINT_IDENTITY_KEYS:
            cleaned.pop(key, None)
        if cleaned:
            config["kwargs"] = cleaned
        else:
            config.pop("kwargs", None)


def _normalize_derived_connection_config(config: "dict[str, Any]", overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize derived connection overrides and prevent stale endpoint leakage."""
    aliases = ("conninfo", "dsn", "url", "connection_string")
    explicit_dsn = next((overrides[key] for key in aliases if key in overrides), None)
    if any(key in overrides for key in aliases):
        _strip_endpoint_identity(config)
        for key, value in overrides.items():
            if key in _PSYCOPG_ENDPOINT_IDENTITY_KEYS and key not in aliases:
                config[key] = value
        if explicit_dsn is not None:
            config["conninfo"] = explicit_dsn
    if "dbname" not in overrides and ("database" in overrides or "db" in overrides):
        config["dbname"] = overrides.get("database", overrides.get("db"))
    config.pop("database", None)
    config.pop("db", None)
    if "user" not in overrides and "username" in overrides:
        config["user"] = overrides["username"]
    config.pop("username", None)
    return config


def _parse_replica_shorthand(spec_input: str) -> dict[str, Any]:
    """Map string replica shorthand to conninfo or host overrides."""
    endpoint = spec_input.strip()
    if not endpoint:
        msg = "Psycopg replica endpoint must not be empty"
        raise ImproperConfigurationError(msg)
    key = "conninfo" if ("://" in endpoint or "=" in endpoint) else "host"
    return {"connection_config_overrides": {key: endpoint}}


def _configure_json_adapters(
    conn: Any, serializer: "Callable[[Any], str]", deserializer: "Callable[[str | bytes], Any]"
) -> None:
    """Register JSON codecs on a connection, serializing first-time global map cloning without the GIL."""
    with _ADAPTERS_INIT_LOCK if is_free_threaded() else nullcontext():
        if isinstance(getattr(conn, "adapters", None), AdaptersMap):
            set_json_dumps(serializer, conn)
            set_json_loads(deserializer, conn)


def _apply_free_threaded_pool_defaults(
    pool_parameters: "dict[str, Any]", connection_config: Mapping[str, Any], driver_features: Mapping[str, Any]
) -> None:
    """Scale unset sync pool size and maintenance workers on free-threaded Python runtimes."""
    if not is_free_threaded() or not driver_features.get("enable_free_threaded_pool_tuning", True):
        return
    cpu_count = os.cpu_count() or 4
    if pool_parameters.get("max_size") is None:
        raw_min_size = pool_parameters.get("min_size")
        min_size = 4 if raw_min_size is None else int(raw_min_size)
        pool_parameters["max_size"] = max(min_size, min(32, cpu_count * 2))
    if "num_workers" not in connection_config or connection_config.get("num_workers") is None:
        pool_parameters["num_workers"] = max(3, min(8, (cpu_count + 1) // 2))


def _log_free_threaded_runtime_once() -> None:
    """Emit a single diagnostic note per process on free-threaded Python builds."""
    if not sysconfig.get_config_var("Py_GIL_DISABLED"):
        return
    global _free_threaded_runtime_logged
    if _free_threaded_runtime_logged:
        return
    with _FREE_THREADED_LOG_LOCK:
        if _free_threaded_runtime_logged:
            return
        _free_threaded_runtime_logged = True
    psycopg_mod = _psycopg_typing.psycopg_module
    version = getattr(psycopg_mod, "__version__", "unknown")
    pq_impl = getattr(getattr(psycopg_mod, "pq", None), "__impl__", "unknown")
    if is_free_threaded():
        if pq_impl == "python":
            logger.debug(
                "Psycopg %s is using the pure-Python pq backend on free-threaded Python; "
                "install psycopg[binary]>=3.4.0 or psycopg[c]>=3.4.0 for the native free-threaded backend.",
                version,
            )
    else:
        logger.warning("Free-threaded Python build has the GIL enabled (psycopg %s, pq=%s).", version, pq_impl)
