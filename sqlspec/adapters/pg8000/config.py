"""Pure-Python PostgreSQL pg8000 database configuration."""

import contextlib
import logging
import math
import ssl
import threading
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, Self, TypedDict, cast, overload

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import Pg8000CloudSqlConnector as CloudSqlConnector
from sqlspec.adapters.pg8000._typing import (
    Pg8000Connection,
    Pg8000Cursor,
    Pg8000Error,
    Pg8000RawCursor,
    Pg8000SessionContext,
)
from sqlspec.adapters.pg8000.core import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    apply_driver_features,
    build_connection_config,
    calculate_connector_backoff_seconds,
    create_mapped_exception,
    default_statement_config,
    is_transient_connector_error,
    merge_derive_overrides,
    parse_pg8000_replica_shorthand,
)
from sqlspec.adapters.pg8000.data_dictionary import Pg8000DataDictionary
from sqlspec.adapters.pg8000.driver import Pg8000Driver, Pg8000ExceptionHandler
from sqlspec.adapters.pg8000.pool import Pg8000ConnectionPool
from sqlspec.adapters.pg8000.tenant import Pg8000RLSStrategy, Pg8000TenantLease, validate_pg8000_tenant_config
from sqlspec.adapters.pg8000.type_converter import register_json_codecs, register_pgvector
from sqlspec.config import ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
    resolve_runtime_statement_config,
)
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    MissingDependencyError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
)
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.typing import ALLOYDB_CONNECTOR_INSTALLED, CLOUD_SQL_CONNECTOR_INSTALLED, import_optional_attr
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.tenant import TenantContextPayload

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractContextManager
    from uuid import UUID

    from sqlspec.core import StatementConfig
    from sqlspec.core.tenant import SyncTenantStrategy, TenantStrategyShorthand
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "Pg8000Config",
    "Pg8000ConnectionContext",
    "Pg8000ConnectionParams",
    "Pg8000DriverFeatures",
    "Pg8000PoolParams",
    "build_connection_config",
    "default_statement_config",
)

logger = get_logger("sqlspec.adapters.pg8000")

_CLOUD_SQL_DIRECT_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "host",
    "port",
    "unix_sock",
    "ssl_context",
    "sock",
    "source_address",
    "user",
    "password",
    "database",
})
_CONNECTOR_STRIPPED_EXTRA_KEYS: Final[frozenset[str]] = frozenset({
    "autocommit",
    "auth_token_provider",
    "connection_creator",
})
_CLOUD_SQL_INSTANCE_PARTS: Final[int] = 3
_ALLOYDB_URI_PARTS: Final[int] = 8
_RUNTIME_FEATURE_KEYS: Final[frozenset[str]] = frozenset({
    "_statement_cache_holder",
    "active_extensions",
    "storage_capabilities",
})


class Pg8000ConnectionParams(TypedDict):
    """TypedDict for pg8000 connection parameters."""

    dsn: NotRequired[str]
    """PostgreSQL connection URI (``postgresql://``, ``postgres://``, or ``postgresql+pg8000://``)."""
    url: NotRequired[str]
    """Connection URL alias parsed identically to ``dsn``."""
    connection_string: NotRequired[str]
    """Connection string alias parsed identically to ``dsn``."""
    user: NotRequired[str]
    """PostgreSQL role name used for authentication."""
    username: NotRequired[str]
    """Alias normalized to ``user`` when ``user`` is omitted."""
    password: NotRequired[str]
    """Password or token for ``user``."""
    host: NotRequired[str]
    """Database server hostname for direct TCP connections (defaults to ``'localhost'``)."""
    port: NotRequired[int]
    """Database server TCP port for direct TCP connections (defaults to ``5432``)."""
    database: NotRequired[str]
    """Target PostgreSQL database name."""
    dbname: NotRequired[str]
    """Alias normalized to ``database`` when ``database`` is omitted."""
    db: NotRequired[str]
    """Short alias normalized to ``database`` when ``database`` is omitted."""
    unix_sock: NotRequired[str]
    """Filesystem path to a local PostgreSQL Unix domain socket."""
    ssl_context: NotRequired[ssl.SSLContext | None]
    """Optional ``ssl.SSLContext`` used to negotiate TLS with PostgreSQL."""
    timeout: NotRequired[float | None]
    """Socket timeout in seconds for network operations."""
    tcp_keepalive: NotRequired[bool]
    """Enable OS-level TCP keepalive probes on the socket (defaults to ``True``)."""
    application_name: NotRequired[str]
    """Application identifier reported in ``pg_stat_activity``."""
    replication: NotRequired[str]
    """PostgreSQL replication protocol mode passed in startup parameters."""
    startup_params: NotRequired["dict[str, str]"]
    """Additional PostgreSQL startup GUC key/value parameters sent during handshake."""
    sock: NotRequired[Any]
    """Pre-connected socket object supplied directly to ``pg8000.dbapi.connect``."""
    source_address: NotRequired[tuple[str, int] | None]
    """Optional ``(host, port)`` tuple bound as the client socket source address."""
    autocommit: NotRequired[bool]
    """Enable pg8000 autocommit mode on newly opened connections (defaults to ``False``)."""
    auth_token_provider: NotRequired["Callable[[], str]"]
    """Synchronous callable returning a fresh password or IAM token for each new connection."""
    connection_creator: NotRequired["Callable[[], Pg8000Connection]"]
    """Custom callable returning an opened ``pg8000.dbapi.Connection`` instance."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``pg8000.dbapi.connect``."""


class Pg8000PoolParams(Pg8000ConnectionParams):
    """TypedDict for pg8000 pool parameters, inheriting connection parameters."""

    pool_recycle_seconds: NotRequired[int]
    """Maximum connection age in seconds before recycling pooled connections (defaults to ``86400``)."""
    health_check_interval: NotRequired[float]
    """Minimum idle seconds before running a ``SELECT 1`` liveness check (defaults to ``30.0``)."""
    max_size: NotRequired[int]
    """Optional maximum number of concurrent connection checkouts across threads and tasks."""
    acquire_timeout: NotRequired[float]
    """Maximum seconds to wait for a checkout permit when ``max_size`` is set (defaults to ``30.0``)."""


class Pg8000DriverFeatures(TypedDict):
    """Optional pg8000 driver feature flags, codecs, cloud connectors, and pooler settings."""

    enable_pgvector: NotRequired[bool]
    """Register ``pgvector`` codecs and promote the dialect when ``pgvector`` is installed."""
    enable_paradedb: NotRequired[bool]
    """Detect ``pg_search`` and promote the SQL dialect to ``paradedb`` (defaults to ``True``)."""
    enable_pg_textsearch: NotRequired[bool]
    """Detect ``pg_textsearch`` and promote the SQL dialect for BM25 ``<@>`` ranking (defaults to ``True``)."""
    tenant_strategy: NotRequired["SyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``'rls'`` shorthand, applied to every session and connection lease."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer registered on connection output codecs (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer registered on ``json``/``jsonb`` input codecs (defaults to ``from_json``)."""
    on_connection_create: NotRequired["Callable[[Pg8000Connection], None]"]
    """Synchronous hook invoked with each raw ``pg8000.dbapi.Connection`` after internal setup."""
    reset_session_on_release: NotRequired[bool]
    """Execute ``DISCARD ALL`` and re-initialize each connection on outermost release (defaults to ``False``)."""
    pooler_mode: NotRequired[Literal["session", "transaction", "statement", "auto"]]
    """External pooler compatibility mode (``session``, ``transaction``, ``statement``, or ``auto``; defaults to ``'session'``)."""
    direct_dsn: NotRequired["str | Mapping[str, Any] | None"]
    """Direct PostgreSQL DSN or connection mapping bypassing the pooler for session-mode operations."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole backend for pg8000)."""
    enable_cloud_sql: NotRequired[bool]
    """Route connections through ``cloud-sql-python-connector`` (mutually exclusive with ``enable_alloydb``; defaults to ``False``)."""
    cloud_sql_instance: NotRequired[str]
    """Cloud SQL instance connection string in ``project:region:instance`` format."""
    cloud_sql_enable_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the Cloud SQL Python Connector (defaults to ``False``)."""
    cloud_sql_ip_type: NotRequired[str]
    """Cloud SQL network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``'PRIVATE'``)."""
    enable_alloydb: NotRequired[bool]
    """Route connections through ``google-cloud-alloydb-connector`` (mutually exclusive with ``enable_cloud_sql``; defaults to ``False``)."""
    alloydb_instance_uri: NotRequired[str]
    """AlloyDB instance resource URI (``projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE``)."""
    alloydb_ip_type: NotRequired[str]
    """AlloyDB network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``'PRIVATE'``)."""
    enable_alloydb_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the AlloyDB Python Connector (defaults to ``False``)."""
    enable_alloydb_columnar: NotRequired[bool]
    """Execute ``SET google_columnar_engine.enabled = on`` on new connections outside transaction pooler mode (defaults to ``False``)."""
    connector_retry_count: NotRequired[int]
    """Maximum retry attempts on transient Cloud SQL or AlloyDB connector errors (defaults to ``3``; ``0`` disables retries)."""
    connector_retry_delay: NotRequired[float]
    """Initial delay in seconds before jittered exponential connector retries (defaults to ``0.5``)."""
    connector_retry_max_delay: NotRequired[float]
    """Upper bound in seconds on the delay between connector retry attempts (defaults to ``5.0``)."""


class _Pg8000CloudSqlConnector:
    __slots__ = ("_auth_token_provider", "_config", "_database", "_driver_kwargs", "_password", "_user")

    def __init__(
        self,
        config: "Pg8000Config",
        user: str | None,
        password: str | None,
        database: str | None,
        driver_kwargs: "dict[str, Any]",
        auth_token_provider: "Callable[[], str] | None" = None,
    ) -> None:
        self._config = config
        self._user = user
        self._password = password
        self._database = database
        self._driver_kwargs = driver_kwargs
        self._auth_token_provider = auth_token_provider

    def __call__(self) -> Pg8000Connection:
        connector = self._config._get_cloud_sql_connector()
        if connector is None:
            msg = "Cloud SQL connector is not initialized"
            raise ImproperConfigurationError(msg)

        instance = str(self._config.driver_features["cloud_sql_instance"])
        enable_iam_auth = bool(self._config.driver_features.get("cloud_sql_enable_iam_auth", False))
        ip_type = str(self._config.driver_features.get("cloud_sql_ip_type", "PRIVATE"))
        conn_kwargs: dict[str, Any] = {**self._driver_kwargs, "enable_iam_auth": enable_iam_auth, "ip_type": ip_type}
        if self._user is not None:
            conn_kwargs["user"] = self._user
        if self._auth_token_provider is not None and not enable_iam_auth:
            conn_kwargs["password"] = str(self._auth_token_provider())
        elif self._password is not None:
            conn_kwargs["password"] = self._password
        if self._database is not None:
            conn_kwargs["db"] = self._database

        return _connect_with_retry(
            connector.connect,
            instance,
            conn_kwargs,
            connector_name="cloud_sql",
            max_retries=int(self._config.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)),
            base_delay=float(self._config.driver_features.get("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY)),
            max_delay=float(
                self._config.driver_features.get("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)
            ),
        )


class _Pg8000AlloyDbConnector:
    __slots__ = ("_auth_token_provider", "_config", "_database", "_driver_kwargs", "_password", "_user")

    def __init__(
        self,
        config: "Pg8000Config",
        user: str | None,
        password: str | None,
        database: str | None,
        driver_kwargs: "dict[str, Any]",
        auth_token_provider: "Callable[[], str] | None" = None,
    ) -> None:
        self._config = config
        self._user = user
        self._password = password
        self._database = database
        self._driver_kwargs = driver_kwargs
        self._auth_token_provider = auth_token_provider

    def __call__(self) -> Pg8000Connection:
        connector = self._config._get_alloydb_connector()
        if connector is None:
            msg = "AlloyDB connector is not initialized"
            raise ImproperConfigurationError(msg)

        instance_uri = str(self._config.driver_features["alloydb_instance_uri"])
        enable_iam_auth = bool(self._config.driver_features.get("enable_alloydb_iam_auth", False))
        ip_type = str(self._config.driver_features.get("alloydb_ip_type", "PRIVATE"))
        conn_kwargs: dict[str, Any] = {**self._driver_kwargs, "enable_iam_auth": enable_iam_auth, "ip_type": ip_type}
        if self._user is not None:
            conn_kwargs["user"] = self._user
        if self._auth_token_provider is not None and not enable_iam_auth:
            conn_kwargs["password"] = str(self._auth_token_provider())
        elif self._password is not None:
            conn_kwargs["password"] = self._password
        if self._database is not None:
            conn_kwargs["db"] = self._database

        return _connect_with_retry(
            connector.connect,
            instance_uri,
            conn_kwargs,
            connector_name="alloydb",
            max_retries=int(self._config.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)),
            base_delay=float(self._config.driver_features.get("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY)),
            max_delay=float(
                self._config.driver_features.get("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)
            ),
        )


class Pg8000ConnectionContext(SyncPoolConnectionContext):
    """Context manager for pg8000 connections."""

    __slots__ = ()

    def __enter__(self) -> Pg8000Connection:
        try:
            return cast("Pg8000Connection", super().__enter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class _Pg8000SessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> Pg8000Connection:
        try:
            return cast("Pg8000Connection", super().acquire_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


@mypyc_attr(native_class=False)
class Pg8000Config(SyncDatabaseConfig[Pg8000Connection, Pg8000ConnectionPool, Pg8000Driver]):
    """Configuration for pure-Python pg8000 synchronous PostgreSQL connections."""

    adapter_name: "ClassVar[str | None]" = "pg8000"
    driver_type: "ClassVar[type[Pg8000Driver]]" = Pg8000Driver
    connection_type: "ClassVar[type[Pg8000Connection]]" = cast("type[Pg8000Connection]", Pg8000Connection)
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = Pg8000RLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = Pg8000TenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = False
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[Pg8000ConnectionContext]]" = Pg8000ConnectionContext
    _session_factory_class: "ClassVar[type[_Pg8000SessionConnectionHandler]]" = _Pg8000SessionConnectionHandler
    _session_context_class: "ClassVar[type[Pg8000SessionContext]]" = Pg8000SessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "Pg8000PoolParams | dict[str, Any] | None" = None,
        connection_instance: "Pg8000ConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "Pg8000DriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize pg8000 synchronous configuration.

        Args:
            connection_config: Connection and pool configuration parameters.
            connection_instance: Existing connection pool instance to reuse.
            migration_config: Optional schema migration configuration.
            statement_config: Optional SQL statement configuration override.
            driver_features: Optional driver feature flags and connector settings.
            bind_key: Optional unique identifier for this configuration.
            extension_config: Optional framework or extension configuration.
            observability_config: Optional observability hooks and telemetry settings.
            **kwargs: Additional keyword arguments forwarded to the base config.
        """
        normalized_connection_config = build_connection_config(connection_config)

        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            validate_pg8000_tenant_config(driver_features or {}, type(self).__name__)

        statement_config = statement_config or default_statement_config
        statement_config, normalized_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(normalized_features)
        self._user_connection_hook: Callable[[Pg8000Connection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        replica_read_only = features_dict.pop("_replica_read_only", None)
        self._read_only: bool = (
            bool(kwargs.get("is_replica", False)) if replica_read_only is None else bool(replica_read_only)
        )
        self._probe_lock: threading.Lock = threading.Lock()
        self._pgvector_available: bool | None = None
        self._paradedb_available: bool | None = None
        self._pg_textsearch_available: bool | None = None
        self._pg_textsearch_probe_error: Exception | None = None
        self._cloud_sql_connector: Any | None = None
        self._alloydb_connector: Any | None = None

        super().__init__(
            connection_config=normalized_connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )

        self._validate_connector_config()

        if self.driver_features.get("tenant_strategy") is not None:
            self.driver_features["pooler_mode"] = validate_pg8000_tenant_config(self.driver_features, "Pg8000Config")

    @property
    def pg_textsearch_available(self) -> bool:
        """Return True if the pg_textsearch extension is available."""
        return bool(self._pg_textsearch_available)

    def create_connection(self) -> Pg8000Connection:
        """Open a standalone connection owned by the caller.

        The connection carries the same initialization as pooled connections
        without binding to a pool slot.

        Returns:
            A newly opened pg8000 connection instance.
        """
        self._require_leased_tenant_connection()
        try:
            return self.provide_pool().new_connection()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: None = None,
        bypass_tenant: Literal[False] = False,
        **kwargs: Any,
    ) -> Pg8000SessionContext: ...

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "AbstractContextManager[Pg8000Driver]": ...

    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "Pg8000SessionContext | AbstractContextManager[Pg8000Driver]":
        """Provide a driver session context manager.

        Args:
            *args: Additional positional arguments.
            statement_config: Optional statement configuration override.
            tenant: Tenant identity or payload bound until session cleanup; None inherits the current scope.
            bypass_tenant: Explicitly bypass tenant setup for this session.
            **kwargs: Additional keyword arguments.

        Returns:
            A pg8000 driver session context manager.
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
        handler = _Pg8000SessionConnectionHandler(self)
        return Pg8000SessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self._default_runtime_statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
        )

    def derive_direct_config(self) -> Self:
        """Derive a session-mode pg8000 configuration targeting ``direct_dsn`` when configured.

        Returns:
            A session-mode configuration targeting ``direct_dsn``, or ``self`` if unset.
        """
        direct_dsn = self.driver_features.get("direct_dsn")
        if not direct_dsn:
            return self
        conn_cfg = dict(self.connection_config)
        if isinstance(direct_dsn, Mapping):
            conn_cfg = merge_derive_overrides(conn_cfg, direct_dsn)
        else:
            conn_cfg = merge_derive_overrides(conn_cfg, {"dsn": str(direct_dsn)})

        features = {key: value for key, value in self.driver_features.items() if key not in _RUNTIME_FEATURE_KEYS}
        features["pooler_mode"] = "session"
        features["direct_dsn"] = None
        if self._user_connection_hook is not None:
            features["on_connection_create"] = self._user_connection_hook
        return type(self)(
            connection_config=conn_cfg,
            migration_config=dict(self.migration_config) if self.migration_config else None,
            statement_config=self.statement_config,
            driver_features=features,
            bind_key=self.bind_key,
            extension_config=dict(self.extension_config) if self.extension_config else None,
            observability_config=self.observability_config,
        )

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Return the signature namespace exposing all pg8000 adapter types."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "Pg8000Config": Pg8000Config,
            "Pg8000Connection": Pg8000Connection,
            "Pg8000ConnectionContext": Pg8000ConnectionContext,
            "Pg8000ConnectionParams": Pg8000ConnectionParams,
            "Pg8000ConnectionPool": Pg8000ConnectionPool,
            "Pg8000Cursor": Pg8000Cursor,
            "Pg8000DataDictionary": Pg8000DataDictionary,
            "Pg8000Driver": Pg8000Driver,
            "Pg8000DriverFeatures": Pg8000DriverFeatures,
            "Pg8000ExceptionHandler": Pg8000ExceptionHandler,
            "Pg8000PoolParams": Pg8000PoolParams,
            "Pg8000RLSStrategy": Pg8000RLSStrategy,
            "Pg8000RawCursor": Pg8000RawCursor,
            "Pg8000SessionContext": Pg8000SessionContext,
            "Pg8000TenantLease": Pg8000TenantLease,
        })
        return namespace

    def get_event_runtime_hints(self) -> EventRuntimeHints:
        """Return polling defaults for PostgreSQL event queue support."""
        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return merge_derive_overrides(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        values = parse_pg8000_replica_shorthand(spec_input)
        read_only = values.pop("read_only", True)
        connection = dict(values.pop("connection_config_overrides", {}))
        config_keys = {
            "driver_features_overrides",
            "statement_config",
            "migration_config",
            "extension_config",
            "observability_config",
            "bind_key",
        }
        forwarded = {key: values.pop(key) for key in tuple(values) if key in config_keys}
        connection.update(values)
        read_only = connection.pop("read_only", read_only)
        driver_features_overrides = dict(forwarded.get("driver_features_overrides") or {})
        driver_features_overrides["_replica_read_only"] = read_only is not False
        forwarded["driver_features_overrides"] = driver_features_overrides
        forwarded["connection_config_overrides"] = connection
        return forwarded

    def _get_cloud_sql_connector(self) -> Any | None:
        return self._cloud_sql_connector

    def _get_alloydb_connector(self) -> Any | None:
        return self._alloydb_connector

    def _validate_connector_config(self) -> None:
        raw_retry_count = self.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)
        if isinstance(raw_retry_count, bool) or not isinstance(raw_retry_count, int) or raw_retry_count < 0:
            msg = "connector_retry_count must be a non-negative integer"
            raise ImproperConfigurationError(msg)

        delays: list[float] = []
        for key, default in (
            ("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY),
            ("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY),
        ):
            raw_value = self.driver_features.get(key, default)
            if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
                msg = f"{key} must be a finite non-negative number"
                raise ImproperConfigurationError(msg)
            value = float(raw_value)
            if not math.isfinite(value) or value < 0.0:
                msg = f"{key} must be a finite non-negative number"
                raise ImproperConfigurationError(msg)
            delays.append(value)

        if delays[1] < delays[0]:
            msg = "connector_retry_max_delay must be greater than or equal to connector_retry_delay"
            raise ImproperConfigurationError(msg)

        enable_cloud_sql = bool(self.driver_features.get("enable_cloud_sql", False))
        enable_alloydb = bool(self.driver_features.get("enable_alloydb", False))

        match (enable_cloud_sql, enable_alloydb):
            case (True, True):
                msg = (
                    "Cannot enable both Cloud SQL and AlloyDB connectors simultaneously. "
                    "Use separate configs for each database."
                )
                raise ImproperConfigurationError(msg)
            case (False, False):
                return
            case (True, False):
                if self.connection_config.get("connection_creator") is not None:
                    msg = "Cannot combine enable_cloud_sql=True with connection_creator in connection_config."
                    raise ImproperConfigurationError(msg)
                if not CLOUD_SQL_CONNECTOR_INSTALLED:
                    raise MissingDependencyError(
                        package="cloud-sql-python-connector[pg8000]", install_package="cloud-sql"
                    )
                instance = self.driver_features.get("cloud_sql_instance")
                if not instance or not isinstance(instance, str):
                    msg = "cloud_sql_instance required when enable_cloud_sql is True. Format: 'project:region:instance'"
                    raise ImproperConfigurationError(msg)
                parts = instance.split(":")
                if len(parts) != _CLOUD_SQL_INSTANCE_PARTS or not all(part.strip() for part in parts):
                    msg = f"Invalid Cloud SQL instance format: {instance}. Expected format: 'project:region:instance'"
                    raise ImproperConfigurationError(msg)
            case (False, True):
                if self.connection_config.get("connection_creator") is not None:
                    msg = "Cannot combine enable_alloydb=True with connection_creator in connection_config."
                    raise ImproperConfigurationError(msg)
                if not ALLOYDB_CONNECTOR_INSTALLED:
                    raise MissingDependencyError(
                        package="google-cloud-alloydb-connector", install_package="google-cloud-alloydb-connector"
                    )
                instance_uri = self.driver_features.get("alloydb_instance_uri")
                if not instance_uri or not isinstance(instance_uri, str):
                    msg = (
                        "alloydb_instance_uri required when enable_alloydb is True. "
                        "Format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
                    )
                    raise ImproperConfigurationError(msg)
                uri_parts = instance_uri.split("/")
                if (
                    len(uri_parts) != _ALLOYDB_URI_PARTS
                    or uri_parts[0] != "projects"
                    or uri_parts[2] != "locations"
                    or uri_parts[4] != "clusters"
                    or uri_parts[6] != "instances"
                    or not all(part.strip() for part in uri_parts)
                ):
                    msg = (
                        f"Invalid AlloyDB instance URI format: {instance_uri}. "
                        "Expected format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
                    )
                    raise ImproperConfigurationError(msg)

    def _setup_cloud_sql_connector(
        self, config: "dict[str, Any]", *, auth_token_provider: "Callable[[], str] | None" = None
    ) -> _Pg8000CloudSqlConnector:
        if self._cloud_sql_connector is not None:
            with contextlib.suppress(Exception):
                self._cloud_sql_connector.close()
        self._cloud_sql_connector = CloudSqlConnector()

        user = cast("str | None", config.get("user"))
        password = cast("str | None", config.get("password"))
        database = cast("str | None", config.get("database"))

        driver_kwargs = {
            key: value
            for key, value in config.items()
            if key not in _CLOUD_SQL_DIRECT_CONNECTION_KEYS and key not in _CONNECTOR_STRIPPED_EXTRA_KEYS
        }
        return _Pg8000CloudSqlConnector(
            self, user, password, database, driver_kwargs, auth_token_provider=auth_token_provider
        )

    def _setup_alloydb_connector(
        self, config: "dict[str, Any]", *, auth_token_provider: "Callable[[], str] | None" = None
    ) -> _Pg8000AlloyDbConnector:
        if self._alloydb_connector is not None:
            with contextlib.suppress(Exception):
                self._alloydb_connector.close()
        self._alloydb_connector = _create_alloydb_connector()

        user = cast("str | None", config.get("user"))
        password = cast("str | None", config.get("password"))
        database = cast("str | None", config.get("database"))

        driver_kwargs = {
            key: value
            for key, value in config.items()
            if key not in _CLOUD_SQL_DIRECT_CONNECTION_KEYS and key not in _CONNECTOR_STRIPPED_EXTRA_KEYS
        }
        return _Pg8000AlloyDbConnector(
            self, user, password, database, driver_kwargs, auth_token_provider=auth_token_provider
        )

    def _create_pool(self) -> Pg8000ConnectionPool:
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        max_size = config.pop("max_size", None)
        acquire_timeout = config.pop("acquire_timeout", 30.0)
        auth_token_provider = config.pop("auth_token_provider", None)
        connection_creator = config.pop("connection_creator", None)

        connection_factory: Callable[[], Pg8000Connection] | None = connection_creator
        pool_auth_token_provider = auth_token_provider
        if self.driver_features.get("enable_cloud_sql", False):
            connection_factory = self._setup_cloud_sql_connector(config, auth_token_provider=auth_token_provider)
            pool_auth_token_provider = None
        elif self.driver_features.get("enable_alloydb", False):
            connection_factory = self._setup_alloydb_connector(config, auth_token_provider=auth_token_provider)
            pool_auth_token_provider = None

        try:
            return Pg8000ConnectionPool(
                config,
                recycle_seconds=pool_recycle,
                health_check_interval=health_check,
                max_size=max_size,
                acquire_timeout=acquire_timeout,
                on_connection_create=self._user_connection_hook,
                connection_factory=connection_factory,
                auth_token_provider=pool_auth_token_provider,
                read_only=self._read_only,
                reset_session_on_release=bool(self.driver_features.get("reset_session_on_release", False)),
                connection_initializer=self._configure_connection,
            )
        except BaseException as exc:
            with contextlib.suppress(Exception):
                self._close_connectors()
            if isinstance(exc, Exception):
                _raise_mapped_connection_error(exc)
            raise

    def _configure_connection(self, conn: Pg8000Connection) -> None:
        register_json_codecs(
            conn,
            json_serializer=self.driver_features.get("json_serializer", to_json),
            json_deserializer=self.driver_features.get("json_deserializer", from_json),
        )

        if self._pgvector_available is None:
            with self._probe_lock:
                if self._pgvector_available is None:
                    detected_extensions: set[str] = set()
                    extensions = build_postgres_extension_probe_names(self.driver_features)
                    probe_succeeded = True
                    if extensions:
                        try:
                            with Pg8000Cursor(conn) as cursor:
                                cursor.execute(
                                    "SELECT extname FROM pg_extension WHERE extname = ANY(%s)", (extensions,)
                                )
                                results = cursor.fetchall() or ()
                            detected_extensions = {
                                cast("str", row["extname"] if isinstance(row, Mapping) else row[0]) for row in results
                            }
                        except Exception as exc:
                            probe_succeeded = False
                            self._pg_textsearch_probe_error = exc
                            if not getattr(conn, "autocommit", False):
                                with contextlib.suppress(Exception):
                                    conn.rollback()
                    if probe_succeeded:
                        self._pg_textsearch_probe_error = None
                        self.statement_config, self._pgvector_available, self._paradedb_available = (
                            resolve_postgres_extension_state(
                                self.statement_config, self.driver_features, detected_extensions
                            )
                        )
                        self._pg_textsearch_available = is_postgres_extension_active(
                            self.driver_features, "pg_textsearch"
                        )
                        if extensions and not getattr(conn, "autocommit", False):
                            conn.rollback()

        if self._pgvector_available:
            register_pgvector(conn)

        if self.driver_features.get("enable_alloydb_columnar", False) and self.driver_features.get(
            "pooler_mode", "session"
        ) not in {"transaction", "statement"}:
            with Pg8000Cursor(conn) as cursor:
                cursor.execute("SET google_columnar_engine.enabled = on")
            if not getattr(conn, "autocommit", False):
                conn.commit()

        if self._read_only:
            with Pg8000Cursor(conn) as cursor:
                cursor.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            if not getattr(conn, "autocommit", False):
                conn.commit()

        if self._user_connection_hook is not None:
            try:
                self._user_connection_hook(conn)
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except BaseException:
                if not getattr(conn, "autocommit", False):
                    with contextlib.suppress(Exception):
                        conn.rollback()
                raise

    def _ensure_pg_textsearch_available(self) -> None:
        if self._pg_textsearch_available:
            return
        msg = "ADK memory enable_bm25 requires the pg_textsearch PostgreSQL extension"
        raise ImproperConfigurationError(msg) from self._pg_textsearch_probe_error

    def _close_pool(self) -> None:
        try:
            if self.connection_instance is not None:
                self.connection_instance.close()
        finally:
            self.connection_instance = None
            self._close_connectors()

    def _close_connectors(self) -> None:
        cloud_sql_connector = self._cloud_sql_connector
        self._cloud_sql_connector = None
        alloydb_connector = self._alloydb_connector
        self._alloydb_connector = None
        first_error: Exception | None = None
        if cloud_sql_connector is not None:
            try:
                cloud_sql_connector.close()
            except Exception as exc:
                first_error = exc
        if alloydb_connector is not None:
            try:
                alloydb_connector.close()
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error


def _create_alloydb_connector() -> Any:
    """Lazily instantiate the synchronous AlloyDB Python Connector."""
    connector_cls = import_optional_attr("google.cloud.alloydb.connector", "Connector")
    if connector_cls is None:
        msg = "Cannot import 'Connector' from 'google.cloud.alloydb.connector'"
        raise ImportError(msg)
    return connector_cls()


def _connect_with_retry(
    connect_fn: "Callable[..., Any]",
    instance_target: str,
    conn_kwargs: "dict[str, Any]",
    *,
    connector_name: str,
    max_retries: int,
    base_delay: float,
    max_delay: float,
) -> Pg8000Connection:
    """Invoke a synchronous cloud connector with jittered backoff on transient failures."""
    attempt = 0
    while True:
        try:
            return cast("Pg8000Connection", connect_fn(instance_target, "pg8000", **conn_kwargs))
        except Exception as exc:
            if attempt >= max_retries or not is_transient_connector_error(exc):
                raise
            retry_delay = calculate_connector_backoff_seconds(attempt, base_delay, max_delay)
            log_with_context(
                logger,
                logging.WARNING,
                "connector.retry",
                adapter="pg8000",
                connector=connector_name,
                attempt=attempt + 1,
                max_retries=max_retries,
                delay_seconds=round(retry_delay, 3),
                error_type=type(exc).__name__,
            )
        if retry_delay > 0.0:
            time.sleep(retry_delay)
        attempt += 1


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, Pg8000Error) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
