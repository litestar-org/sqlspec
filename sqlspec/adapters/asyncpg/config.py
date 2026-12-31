"""AsyncPG database configuration with direct field-based configuration."""

import asyncio
import inspect
import logging
import math
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qs, urlsplit

from mypy_extensions import mypyc_attr

import sqlspec.adapters.asyncpg._typing as _asyncpg_typing
from sqlspec.adapters.asyncpg._typing import (
    AsyncpgConnection,
    AsyncpgCursor,
    AsyncpgInterfaceError,
    AsyncpgPool,
    AsyncpgPostgresError,
    AsyncpgPreparedStatement,
    AsyncpgSessionContext,
    asyncpg_connect,
    asyncpg_create_pool,
)
from sqlspec.adapters.asyncpg._typing import AsyncpgConnectionMeta as ConnectionMeta
from sqlspec.adapters.asyncpg._typing import AsyncpgNativePool as Pool
from sqlspec.adapters.asyncpg._typing import AsyncpgNativePoolConnectionProxy as PoolConnectionProxy
from sqlspec.adapters.asyncpg._typing import AsyncpgPoolConnectionProxyMeta as PoolConnectionProxyMeta
from sqlspec.adapters.asyncpg._typing import AsyncpgRawConnection as Connection
from sqlspec.adapters.asyncpg._typing import AsyncpgRecord as Record
from sqlspec.adapters.asyncpg.core import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    apply_driver_features,
    build_connection_config,
    calculate_connector_backoff_seconds,
    create_mapped_exception,
    default_statement_config,
    is_transient_connector_error,
    register_json_codecs,
    register_pgvector_support,
)
from sqlspec.adapters.asyncpg.driver import AsyncpgDriver, AsyncpgExceptionHandler
from sqlspec.adapters.asyncpg.tenant import AsyncpgRLSStrategy, AsyncpgTenantLease, validate_asyncpg_tenant_config
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
    resolve_runtime_statement_config,
)
from sqlspec.driver import AsyncPoolConnectionContext, AsyncPoolSessionFactory
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.typing import ALLOYDB_CONNECTOR_INSTALLED, CLOUD_SQL_CONNECTOR_INSTALLED, PGVECTOR_INSTALLED
from sqlspec.utils.config_tools import normalize_connection_config
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.serializers import from_json, to_json

if TYPE_CHECKING:
    from asyncio.events import AbstractEventLoop
    from collections.abc import Awaitable, Callable

    from sqlspec.core import StatementConfig
    from sqlspec.core.tenant import AsyncTenantStrategy, TenantStrategyShorthand
    from sqlspec.observability import ObservabilityConfig


__all__ = (
    "PGVECTOR_INSTALLED",
    "AsyncpgConfig",
    "AsyncpgConnectionConfig",
    "AsyncpgDriverFeatures",
    "AsyncpgGSSLib",
    "AsyncpgPoolConfig",
    "AsyncpgTargetSessionAttrs",
    "register_json_codecs",
    "register_pgvector_support",
)


_POOL_ONLY_CONFIG_KEYS: Final[frozenset[str]] = frozenset({
    "init",
    "init_size",
    "max_inactive_connection_lifetime",
    "max_queries",
    "max_size",
    "min_size",
    "reset",
    "setup",
})
_SESSION_RESET_SQL: Final[str] = (
    "CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL; UNLISTEN *; SELECT pg_advisory_unlock_all(); "
    "DISCARD PLANS; DISCARD TEMP; DISCARD SEQUENCES"
)
_CLOUD_SQL_INSTANCE_PARTS: Final[int] = 3
_ALLOYDB_URI_PARTS: Final[int] = 8
_MAX_TCP_PORT: Final[int] = 65535
_AUTH_TOKEN_DEFAULT_INACTIVE_LIFETIME: Final[float] = 1800.0
_CONNECTOR_EXCLUDED_CONNECT_KWARGS: Final[frozenset[str]] = frozenset({
    "database",
    "db",
    "direct_tls",
    "driver",
    "dsn",
    "enable_iam_auth",
    "host",
    "instance_connection_string",
    "instance_uri",
    "ip_type",
    "password",
    "port",
    "ssl",
    "user",
})
_RUNTIME_FEATURE_KEYS: Final[frozenset[str]] = frozenset({
    "_statement_cache_holder",
    "active_extensions",
    "storage_capabilities",
})
_ASYNCPG_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
    "dsn",
    "conninfo",
    "url",
    "connection_string",
    "host",
    "port",
    "user",
    "username",
    "password",
    "passfile",
    "database",
    "dbname",
    "db",
    "service",
    "servicefile",
    "target_session_attrs",
)

logger: Final = get_logger(__name__)


AsyncpgTargetSessionAttrs = Literal["any", "primary", "standby", "read-write", "read-only", "prefer-standby"]
AsyncpgGSSLib = Literal["gssapi", "sspi"]


class AsyncpgConnectionConfig(TypedDict):
    """TypedDict for AsyncPG connection parameters."""

    dsn: NotRequired[str]
    """PostgreSQL connection URI (``postgresql://user:pass@host:port/dbname``)."""
    host: NotRequired[str | Sequence[str]]
    """Database hostname, socket directory, or sequence of failover hosts."""
    port: NotRequired[int | Sequence[int]]
    """Server port or sequence of ports matching the hosts (defaults to ``5432``)."""
    user: NotRequired[str]
    """PostgreSQL role name used for authentication."""
    password: NotRequired[str]
    """Password or dynamic token for ``user``."""
    auth_token_provider: NotRequired["Callable[[], str] | Callable[[], Awaitable[str]]"]
    """Callable or async callable returning a fresh password or IAM token for each new connection."""
    database: NotRequired[str]
    """Target PostgreSQL database name."""
    ssl: NotRequired[Any]
    """TLS mode string, boolean flag, or ``ssl.SSLContext`` instance."""
    passfile: NotRequired[str]
    """Path to a ``pgpass`` password file."""
    service: NotRequired[str]
    """Service section name in ``pg_service.conf``."""
    servicefile: NotRequired[str]
    """Path to an alternate ``pg_service.conf`` file."""
    direct_tls: NotRequired[bool]
    """Initiate TLS negotiation directly without PostgreSQL ``SSLRequest`` startup."""
    timeout: NotRequired[float]
    """Connection establishment timeout in seconds (alias supported by ``asyncpg.connect``)."""
    connect_timeout: NotRequired[float]
    """Pool connection establishment timeout in seconds."""
    command_timeout: NotRequired[float]
    """Default per-command execution timeout in seconds."""
    statement_cache_size: NotRequired[int]
    """Maximum number of server-side prepared statements cached per connection (``0`` disables caching)."""
    max_cached_statement_lifetime: NotRequired[int]
    """Maximum age in seconds before cached prepared statements are evicted."""
    max_cacheable_statement_size: NotRequired[int]
    """Maximum SQL byte length eligible for prepared statement caching."""
    server_settings: NotRequired["dict[str, str]"]
    """Startup PostgreSQL run-time GUC settings (such as ``application_name`` or ``search_path``)."""
    target_session_attrs: NotRequired[AsyncpgTargetSessionAttrs]
    """Required server session role when connecting to multi-host targets (such as ``read-write``)."""
    krbsrvname: NotRequired[str]
    """Kerberos service principal name used for GSSAPI authentication."""
    gsslib: NotRequired[AsyncpgGSSLib]
    """GSSAPI library backend (``gssapi`` or ``sspi`` on Windows)."""


class AsyncpgPoolConfig(AsyncpgConnectionConfig):
    """TypedDict for AsyncPG pool parameters, inheriting connection parameters."""

    init_size: NotRequired[int | None]
    """Initial number of connections opened during pool startup (defaults to ``min_size`` when ``None``)."""
    min_size: NotRequired[int]
    """Minimum number of connections maintained in the pool."""
    max_size: NotRequired[int]
    """Maximum number of concurrent connections allowed in the pool."""
    max_queries: NotRequired[int]
    """Number of executed queries after which a pooled connection is closed and replaced."""
    max_inactive_connection_lifetime: NotRequired[float]
    """Idle duration in seconds before unused connections above ``min_size`` are closed."""
    connect: NotRequired["Callable[..., Awaitable[AsyncpgConnection]]"]
    """Custom async callable invoked to establish raw ``asyncpg`` connections."""
    setup: NotRequired["Callable[[AsyncpgConnection], Awaitable[None]]"]
    """Async callback invoked before each connection acquisition from the pool."""
    init: NotRequired["Callable[[AsyncpgConnection], Awaitable[None]]"]
    """Async callback invoked once when a new physical connection is created."""
    reset: NotRequired["Callable[[AsyncpgConnection], Awaitable[None]]"]
    """Async callback invoked when a connection is released back to the pool."""
    loop: NotRequired["AbstractEventLoop"]
    """Explicit ``asyncio`` event loop passed to ``asyncpg.create_pool``."""
    connection_class: NotRequired[type["AsyncpgConnection"]]
    """Custom ``asyncpg.Connection`` subclass instantiated by the pool."""
    record_class: NotRequired[type[Record]]
    """Custom ``asyncpg.Record`` subclass returned by raw queries."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded directly to ``asyncpg.create_pool``. Explicit options take precedence."""


class AsyncpgDriverFeatures(TypedDict):
    """Optional driver feature flags, codecs, cloud connectors, and pooler settings for AsyncPG."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer registered on ``json``/``jsonb`` codecs (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer registered on ``json``/``jsonb`` codecs (defaults to ``from_json``)."""
    enable_json_codecs: NotRequired[bool]
    """Automatically register ``json`` and ``jsonb`` codecs on new connections (defaults to ``True``)."""
    enable_pgvector: NotRequired[bool]
    """Register ``pgvector`` binary codecs and promote the dialect when ``pgvector`` is installed."""
    enable_paradedb: NotRequired[bool]
    """Detect ``pg_search`` and promote the SQL dialect to ``paradedb`` (defaults to ``True``)."""
    enable_pg_textsearch: NotRequired[bool]
    """Detect ``pg_textsearch`` and promote the SQL dialect for BM25 ``<@>`` ranking (defaults to ``True``)."""
    enable_cloud_sql: NotRequired[bool]
    """Route connections through ``cloud-sql-python-connector`` (mutually exclusive with ``enable_alloydb``)."""
    cloud_sql_instance: NotRequired[str]
    """Cloud SQL instance connection string in ``project:region:instance`` format."""
    cloud_sql_enable_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the Cloud SQL Python Connector."""
    cloud_sql_ip_type: NotRequired[str]
    """Cloud SQL network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``PRIVATE``)."""
    enable_alloydb: NotRequired[bool]
    """Route connections through ``google-cloud-alloydb-connector`` (mutually exclusive with ``enable_cloud_sql``)."""
    alloydb_instance_uri: NotRequired[str]
    """AlloyDB instance resource URI (``projects/.../locations/.../clusters/.../instances/...``)."""
    enable_alloydb_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the AlloyDB Python Connector."""
    alloydb_ip_type: NotRequired[str]
    """AlloyDB network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``PRIVATE``)."""
    connector_retry_count: NotRequired[int]
    """Maximum retry attempts on transient Cloud SQL or AlloyDB connector errors (defaults to ``3``; ``0`` disables retries)."""
    connector_retry_delay: NotRequired[float]
    """Initial backoff delay in seconds before jittered exponential connector retries (defaults to ``0.5``)."""
    connector_retry_max_delay: NotRequired[float]
    """Upper bound in seconds on exponential backoff between connector retry attempts (defaults to ``5.0``)."""
    enable_alloydb_columnar: NotRequired[bool]
    """Enable ``google_columnar_engine.enable_columnar_scan=on`` at session startup or per transaction."""
    enable_pgcopy_binary: NotRequired[bool]
    """Enable binary COPY format for Arrow table ingestion."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel pub/sub support (defaults to ``True`` when ``events`` is configured)."""
    events_backend: NotRequired[Literal["notify", "notify_queue", "poll_queue"]]
    """Event transport backend (``notify`` for LISTEN/NOTIFY, ``notify_queue``, or ``poll_queue``)."""
    on_connection_create: NotRequired["Callable[[AsyncpgConnection], Awaitable[None]]"]
    """Async hook invoked with each raw ``asyncpg`` connection after internal codec setup."""
    reset_session_on_release: NotRequired[bool]
    """Clear cursors, session authorization, settings, listeners, session-level locks, plans, temp objects, and sequences when a connection is released (defaults to ``False``)."""
    pooler_mode: NotRequired[Literal["session", "transaction", "statement", "auto"] | None]
    """External pooler compatibility mode; sets ``statement_cache_size=0`` in ``transaction`` or ``statement`` mode."""
    direct_dsn: NotRequired["str | Mapping[str, Any] | None"]
    """Direct PostgreSQL DSN or connection mapping bypassing the pooler for migrations and ``LISTEN/NOTIFY``."""
    tenant_strategy: NotRequired["AsyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``"rls"`` shorthand, applied to every session and connection lease."""
    tenant_session_baseline: NotRequired["Mapping[str, str]"]
    """Declared session settings replayed before each tenant checkout."""
    type_codecs: NotRequired["list[dict[str, Any]]"]
    """Custom ``asyncpg`` type codec specifications registered on connection initialization."""


class _AsyncpgCloudSqlConnector:
    __slots__ = ("_auth_token_provider", "_config", "_database", "_password", "_user")

    def __init__(
        self,
        config: "AsyncpgConfig",
        user: str | None,
        password: str | None,
        database: str | None,
        *,
        auth_token_provider: "Callable[[], Any] | None" = None,
    ) -> None:
        self._config = config
        self._user = user
        self._password = password
        self._database = database
        self._auth_token_provider = auth_token_provider

    async def __call__(self, *args: Any, **kwargs: Any) -> "AsyncpgConnection":
        _ = args
        connector = self._config._cloud_sql_connector
        if connector is None:
            msg = "Cloud SQL connector is not initialized"
            raise ImproperConfigurationError(msg)
        enable_iam_auth = bool(self._config.driver_features.get("cloud_sql_enable_iam_auth", False))
        conn_kwargs: dict[str, Any] = _filter_connector_connect_kwargs(kwargs)
        conn_kwargs["instance_connection_string"] = self._config.driver_features["cloud_sql_instance"]
        conn_kwargs["driver"] = "asyncpg"
        conn_kwargs["enable_iam_auth"] = enable_iam_auth
        conn_kwargs["ip_type"] = self._config.driver_features.get("cloud_sql_ip_type", "PRIVATE")
        if self._user:
            conn_kwargs["user"] = self._user
        if not enable_iam_auth:
            if self._auth_token_provider is not None:
                conn_kwargs["password"] = await _resolve_connector_auth_token(self._auth_token_provider)
            elif self._password:
                conn_kwargs["password"] = self._password
        if self._database:
            conn_kwargs["db"] = self._database
        max_retries, base_backoff, max_backoff = self._config._connector_retry_settings()
        return await _connect_with_retry(
            connector.connect_async,
            conn_kwargs,
            connector_name="cloud_sql",
            max_retries=max_retries,
            base_backoff_seconds=base_backoff,
            max_backoff_seconds=max_backoff,
        )


class _AsyncpgAlloydbConnector:
    __slots__ = ("_auth_token_provider", "_config", "_database", "_password", "_user")

    def __init__(
        self,
        config: "AsyncpgConfig",
        user: str | None,
        password: str | None,
        database: str | None,
        *,
        auth_token_provider: "Callable[[], Any] | None" = None,
    ) -> None:
        self._config = config
        self._user = user
        self._password = password
        self._database = database
        self._auth_token_provider = auth_token_provider

    async def __call__(self, *args: Any, **kwargs: Any) -> "AsyncpgConnection":
        _ = args
        connector = self._config._alloydb_connector
        if connector is None:
            msg = "AlloyDB connector is not initialized"
            raise ImproperConfigurationError(msg)
        enable_iam_auth = bool(self._config.driver_features.get("enable_alloydb_iam_auth", False))
        conn_kwargs: dict[str, Any] = _filter_connector_connect_kwargs(kwargs)
        conn_kwargs["instance_uri"] = self._config.driver_features["alloydb_instance_uri"]
        conn_kwargs["driver"] = "asyncpg"
        conn_kwargs["enable_iam_auth"] = enable_iam_auth
        conn_kwargs["ip_type"] = self._config.driver_features.get("alloydb_ip_type", "PRIVATE")
        if self._user:
            conn_kwargs["user"] = self._user
        if not enable_iam_auth:
            if self._auth_token_provider is not None:
                conn_kwargs["password"] = await _resolve_connector_auth_token(self._auth_token_provider)
            elif self._password:
                conn_kwargs["password"] = self._password
        if self._database:
            conn_kwargs["db"] = self._database
        max_retries, base_backoff, max_backoff = self._config._connector_retry_settings()
        return await _connect_with_retry(
            connector.connect,
            conn_kwargs,
            connector_name="alloydb",
            max_retries=max_retries,
            base_backoff_seconds=base_backoff,
            max_backoff_seconds=max_backoff,
        )


class _AsyncpgSessionFactory(AsyncPoolSessionFactory):
    __slots__ = ()

    async def acquire_connection(self) -> AsyncpgConnection:
        try:
            return cast("AsyncpgConnection", await super().acquire_connection())
        except (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError) as exc:
            raise create_mapped_exception(exc) from exc


class AsyncpgConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for AsyncPG connections."""

    __slots__ = ()

    async def __aenter__(self) -> AsyncpgConnection:
        try:
            return cast("AsyncpgConnection", await super().__aenter__())
        except (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError) as exc:
            raise create_mapped_exception(exc) from exc


@mypyc_attr(native_class=False)
class AsyncpgConfig(AsyncDatabaseConfig[AsyncpgConnection, "Pool[Record]", AsyncpgDriver]):
    """Configuration for AsyncPG database connections using TypedDict."""

    driver_type: "ClassVar[type[AsyncpgDriver]]" = AsyncpgDriver
    connection_type: "ClassVar[type[Any]]" = cast("type[Any]", AsyncpgConnection)
    supports_tenant_strategy: "ClassVar[bool]" = True
    supports_tenant_session_baseline: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = AsyncpgRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = AsyncpgTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = False
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[AsyncpgConnectionContext]]" = AsyncpgConnectionContext
    _session_factory_class: "ClassVar[type[_AsyncpgSessionFactory]]" = _AsyncpgSessionFactory
    _session_context_class: "ClassVar[type[AsyncpgSessionContext]]" = AsyncpgSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "AsyncpgPoolConfig | dict[str, Any] | None" = None,
        connection_instance: "Pool[Record] | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "AsyncpgDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize AsyncPG configuration.

        Args:
            connection_config: Connection and pool configuration parameters (TypedDict or dict)
            connection_instance: Existing pool instance to use
            migration_config: Migration configuration
            statement_config: Statement configuration override
            driver_features: Driver features configuration (TypedDict or dict)
            bind_key: Optional unique identifier for this configuration
            extension_config: Extension-specific configuration
            observability_config: Adapter-level observability overrides for lifecycle hooks and observers
            **kwargs: Additional keyword arguments
        """
        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            validate_asyncpg_tenant_config(driver_features or {}, normalize_connection_config(connection_config))
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)
        features_dict = dict(driver_features)
        if connection_instance is None and "connection_instance" in features_dict:
            connection_instance = features_dict.pop("connection_instance")
        self._user_connection_hook: Callable[[AsyncpgConnection], Awaitable[None]] | None = features_dict.get(
            "on_connection_create"
        )
        raw_conn_cfg = normalize_connection_config(connection_config)
        self._explicit_statement_cache_size = "statement_cache_size" in raw_conn_cfg
        raw_server_settings = raw_conn_cfg.get("server_settings")
        self._explicit_server_settings: dict[str, str] | None = (
            dict(raw_server_settings) if isinstance(raw_server_settings, Mapping) else None
        )
        normalized_conn_cfg = build_connection_config(raw_conn_cfg)
        is_transaction_pooler = features_dict.get("pooler_mode") in {"transaction", "statement"}
        if is_transaction_pooler:
            normalized_conn_cfg["statement_cache_size"] = 0
        if bool(features_dict.get("enable_alloydb_columnar", False)) and not is_transaction_pooler:
            merged_settings = dict(self._explicit_server_settings) if self._explicit_server_settings is not None else {}
            merged_settings.setdefault("google_columnar_engine.enable_columnar_scan", "on")
            normalized_conn_cfg["server_settings"] = merged_settings
        self._custom_type_codecs: list[dict[str, Any]] = list(features_dict.get("type_codecs") or [])

        super().__init__(
            connection_config=normalized_conn_cfg,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features_dict,
            bind_key=bind_key,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )
        if self.driver_features.get("tenant_strategy") is not None:
            self.driver_features["tenant_session_baseline"] = validate_asyncpg_tenant_config(
                self.driver_features, self.connection_config
            )
            self.driver_features["pooler_mode"] = "session"
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook

        self._cloud_sql_connector: Any | None = None
        self._alloydb_connector: Any | None = None
        self._pgvector_available: bool | None = None
        self._paradedb_available: bool | None = None
        self._pg_textsearch_available: bool | None = None
        self._pg_textsearch_probe_error: Exception | None = None
        self._extension_probe_lock = asyncio.Lock()

        self._validate_connector_config()

    @property
    def pg_textsearch_available(self) -> bool:
        """Return True if the pg_textsearch extension is available."""
        return bool(self._pg_textsearch_available)

    async def create_connection(self) -> "AsyncpgConnection":
        """Open a standalone connection owned by the caller.

        The connection carries the same connection parameters and init hook the
        pool applies, consumes no pool slot, and must be closed by the caller.

        Returns:
            An AsyncPG connection instance.
        """
        self._require_leased_tenant_connection()
        config = {
            key: value for key, value in build_connection_config(self.connection_config).items() if value is not None
        }
        use_cloud_sql = bool(self.driver_features.get("enable_cloud_sql", False))
        use_alloydb = bool(self.driver_features.get("enable_alloydb", False))
        auth_token_provider = config.pop("auth_token_provider", None)
        connector_auth_provider: Callable[[], Any] | None = None
        if callable(auth_token_provider):
            if use_cloud_sql or use_alloydb:
                connector_auth_provider = auth_token_provider
                config.pop("password", None)
            else:
                config["password"] = auth_token_provider
        for key in _POOL_ONLY_CONFIG_KEYS:
            config.pop(key, None)

        if self.driver_features.get("pooler_mode") in {"transaction", "statement"}:
            config["statement_cache_size"] = 0

        if use_cloud_sql:
            self._setup_cloud_sql_connector(config, auth_token_provider=connector_auth_provider)
        elif use_alloydb:
            self._setup_alloydb_connector(config, auth_token_provider=connector_auth_provider)

        connect = config.pop("connect", None)
        if connect is None:
            connection = await asyncpg_connect(**config)
        elif isinstance(connect, (_AsyncpgCloudSqlConnector, _AsyncpgAlloydbConnector)):
            connection = await connect(**config)
        else:
            connection = await connect()
        user_init = self.connection_config.get("init")
        try:
            await self._init_connection(connection)
            if user_init is not None and user_init != self._init_connection:
                await user_init(connection)
        except BaseException:
            with suppress(Exception):
                await connection.close()
            raise
        return cast("AsyncpgConnection", connection)

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for AsyncPG types.

        This provides all AsyncPG-specific types that Litestar needs to recognize
        to avoid serialization attempts.

        Returns:
            Dictionary mapping type names to types.
        """

        namespace = super().get_signature_namespace()
        namespace.update({
            "Connection": Connection,
            "Pool": Pool,
            "PoolConnectionProxy": PoolConnectionProxy,
            "PoolConnectionProxyMeta": PoolConnectionProxyMeta,
            "ConnectionMeta": ConnectionMeta,
            "Record": Record,
            "AsyncpgConnection": AsyncpgConnection,
            "AsyncpgConnectionConfig": AsyncpgConnectionConfig,
            "AsyncpgConnectionContext": AsyncpgConnectionContext,
            "AsyncpgCursor": AsyncpgCursor,
            "AsyncpgDriver": AsyncpgDriver,
            "AsyncpgExceptionHandler": AsyncpgExceptionHandler,
            "AsyncpgPool": AsyncpgPool,
            "AsyncpgPoolConfig": AsyncpgPoolConfig,
            "AsyncpgPreparedStatement": AsyncpgPreparedStatement,
            "AsyncpgSessionContext": AsyncpgSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return polling defaults for PostgreSQL queue fallback."""

        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def derive_direct_config(self) -> Self:
        """Derive a session-mode configuration using direct_dsn for DDL, migrations, or LISTEN/NOTIFY."""
        direct_dsn = self.driver_features.get("direct_dsn")
        if not direct_dsn:
            return self
        conn_cfg: dict[str, Any] = dict(self.connection_config)
        if not self._explicit_statement_cache_size and conn_cfg.get("statement_cache_size") == 0:
            conn_cfg.pop("statement_cache_size", None)
        if self._explicit_server_settings is not None:
            conn_cfg["server_settings"] = dict(self._explicit_server_settings)
        else:
            conn_cfg.pop("server_settings", None)
        if isinstance(direct_dsn, str):
            for key in _ASYNCPG_ENDPOINT_IDENTITY_KEYS:
                conn_cfg.pop(key, None)
            conn_cfg["dsn"] = direct_dsn
        elif isinstance(direct_dsn, Mapping):
            normalized_direct = build_connection_config(normalize_connection_config(direct_dsn))
            if "dsn" in normalized_direct:
                for key in _ASYNCPG_ENDPOINT_IDENTITY_KEYS:
                    conn_cfg.pop(key, None)
            conn_cfg.update(normalized_direct)
        features: dict[str, Any] = {
            key: value for key, value in self.driver_features.items() if key not in _RUNTIME_FEATURE_KEYS
        }
        features["pooler_mode"] = "session"
        features["direct_dsn"] = None
        features["enable_cloud_sql"] = False
        features["enable_alloydb"] = False
        if self._user_connection_hook is not None:
            features["on_connection_create"] = self._user_connection_hook
        derived = type(self)(
            connection_config=cast("AsyncpgPoolConfig", conn_cfg),
            connection_instance=None,
            migration_config=dict(self.migration_config),
            statement_config=self.statement_config,
            driver_features=cast("AsyncpgDriverFeatures", features),
            bind_key=self.bind_key,
            extension_config=cast("ExtensionConfigs", dict(self.extension_config)),
            observability_config=self.observability_config,
        )
        derived._tenant_key = self._tenant_key
        return derived

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        extra_override = overrides.get("extra")
        extra_map: Mapping[str, Any] = extra_override if isinstance(extra_override, Mapping) else {}
        effective_overrides: dict[str, Any] = dict(extra_map)
        for key, value in overrides.items():
            if key == "extra":
                continue
            if value is not None or key not in effective_overrides:
                effective_overrides[key] = value
        if not self._explicit_statement_cache_size and "statement_cache_size" not in effective_overrides:
            config.pop("statement_cache_size", None)
        if "server_settings" not in effective_overrides:
            if self._explicit_server_settings is None:
                config.pop("server_settings", None)
            else:
                config["server_settings"] = dict(self._explicit_server_settings)
        aliases = ("dsn", "url", "conninfo", "connection_string")
        explicit_top_dsn = next((overrides[key] for key in aliases if overrides.get(key) is not None), None)
        explicit_dsn = next(
            (effective_overrides[key] for key in aliases if effective_overrides.get(key) is not None), None
        )
        endpoint_extra_map: Mapping[str, Any] = {} if explicit_top_dsn is not None else extra_map
        if explicit_dsn is not None:
            for key in _ASYNCPG_ENDPOINT_IDENTITY_KEYS:
                config.pop(key, None)
            config.update({
                key: value
                for key, value in overrides.items()
                if key in _ASYNCPG_ENDPOINT_IDENTITY_KEYS and key not in aliases
            })
            config["dsn"] = explicit_dsn
            if explicit_top_dsn is not None and extra_map:
                cleaned_extra = {k: v for k, v in extra_map.items() if k not in _ASYNCPG_ENDPOINT_IDENTITY_KEYS}
                if cleaned_extra:
                    config["extra"] = cleaned_extra
                else:
                    config.pop("extra", None)
        elif "host" in effective_overrides and "port" not in effective_overrides:
            host_arity = _host_arity(effective_overrides["host"])
            if isinstance(config.get("dsn"), str):
                dsn_port = _extract_dsn_port(config["dsn"])
                if isinstance(dsn_port, int):
                    config["port"] = dsn_port
                elif isinstance(dsn_port, list):
                    if host_arity is not None and (len(dsn_port) == 1 or len(dsn_port) == host_arity):
                        config["port"] = dsn_port
                    else:
                        config.pop("port", None)
                else:
                    _reconcile_inherited_port(config, host_arity)
            else:
                _reconcile_inherited_port(config, host_arity)
        _resolve_alias_override(config, overrides, endpoint_extra_map, "database", ("database", "dbname", "db"))
        _resolve_alias_override(config, overrides, endpoint_extra_map, "user", ("user", "username"))
        _resolve_alias_override(config, overrides, extra_map, "timeout", ("timeout", "connect_timeout"))
        return config

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            endpoint = spec_input.strip()
            if not endpoint:
                msg = "AsyncpgConfig replica endpoint must not be empty"
                raise ImproperConfigurationError(msg)
            key = "dsn" if ("://" in endpoint or "=" in endpoint) else "host"
            return {"connection_config_overrides": {key: endpoint}}
        return super()._build_replica_spec_overrides(spec_input)

    def _connector_retry_settings(self) -> "tuple[int, float, float]":
        max_retries = int(self.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT))
        base_backoff = float(self.driver_features.get("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY))
        max_backoff = float(self.driver_features.get("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY))
        return max_retries, base_backoff, max_backoff

    def _validate_connector_config(self) -> None:
        """Validate Google Cloud connector configuration.

        Raises:
            ImproperConfigurationError: If configuration is invalid.
            MissingDependencyError: If required connector packages are not installed.
        """
        raw_max_retries = self.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)
        if isinstance(raw_max_retries, bool) or not isinstance(raw_max_retries, int) or raw_max_retries < 0:
            msg = "connector_retry_count must be a non-negative integer"
            raise ImproperConfigurationError(msg)

        backoff_values: list[float] = []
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
            backoff_values.append(value)

        if backoff_values[1] < backoff_values[0]:
            msg = "connector_retry_max_delay must be greater than or equal to connector_retry_delay"
            raise ImproperConfigurationError(msg)

        enable_cloud_sql = self.driver_features.get("enable_cloud_sql", False)
        enable_alloydb = self.driver_features.get("enable_alloydb", False)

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
                if not CLOUD_SQL_CONNECTOR_INSTALLED:
                    raise MissingDependencyError(package="cloud-sql-python-connector", install_package="cloud-sql")

                instance = self.driver_features.get("cloud_sql_instance")
                if not instance or not isinstance(instance, str):
                    msg = "cloud_sql_instance required when enable_cloud_sql is True. Format: 'project:region:instance'"
                    raise ImproperConfigurationError(msg)

                parts = instance.split(":")
                if len(parts) != _CLOUD_SQL_INSTANCE_PARTS or not all(part.strip() for part in parts):
                    msg = f"Invalid Cloud SQL instance format: {instance}. Expected format: 'project:region:instance'"
                    raise ImproperConfigurationError(msg)
            case (False, True):
                if not ALLOYDB_CONNECTOR_INSTALLED:
                    raise MissingDependencyError(
                        package="google-cloud-alloydb-connector", install_package="google-cloud-alloydb-connector"
                    )

                instance_uri = self.driver_features.get("alloydb_instance_uri")
                if not instance_uri or not isinstance(instance_uri, str):
                    msg = "alloydb_instance_uri required when enable_alloydb is True. Format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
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
                    msg = f"Invalid AlloyDB instance URI format: {instance_uri}. Expected format: 'projects/PROJECT/locations/REGION/clusters/CLUSTER/instances/INSTANCE'"
                    raise ImproperConfigurationError(msg)

    def _setup_cloud_sql_connector(
        self, config: "dict[str, Any]", *, auth_token_provider: "Callable[[], Any] | None" = None
    ) -> None:
        """Setup Cloud SQL connector and configure pool for connection factory pattern.

        Args:
            config: Pool configuration dictionary to modify in-place.
            auth_token_provider: Optional sync or async token provider invoked per new connection.
        """
        if self._cloud_sql_connector is None:
            self._cloud_sql_connector = _asyncpg_typing.AsyncpgCloudSqlConnector()

        user = config.get("user")
        password = config.get("password")
        database = config.get("database")

        for key in ("dsn", "host", "port", "user", "password", "database"):
            config.pop(key, None)

        config["connect"] = _AsyncpgCloudSqlConnector(
            self, user, password, database, auth_token_provider=auth_token_provider
        )

    def _setup_alloydb_connector(
        self, config: "dict[str, Any]", *, auth_token_provider: "Callable[[], Any] | None" = None
    ) -> None:
        """Setup AlloyDB connector and configure pool for connection factory pattern.

        Args:
            config: Pool configuration dictionary to modify in-place.
            auth_token_provider: Optional sync or async token provider invoked per new connection.
        """
        if self._alloydb_connector is None:
            self._alloydb_connector = _asyncpg_typing.AsyncpgAlloydbAsyncConnector()

        user = config.get("user")
        password = config.get("password")
        database = config.get("database")

        for key in ("dsn", "host", "port", "user", "password", "database"):
            config.pop(key, None)

        config["connect"] = _AsyncpgAlloydbConnector(
            self, user, password, database, auth_token_provider=auth_token_provider
        )

    def _build_chained_init(
        self, user_init: "Callable[[AsyncpgConnection], Awaitable[None]]"
    ) -> "Callable[[AsyncpgConnection], Awaitable[None]]":
        async def _chained_init(connection: "AsyncpgConnection") -> None:
            await self._init_connection(connection)
            await user_init(connection)

        return _chained_init

    async def _create_pool(self) -> "Pool[Record]":
        """Create the actual async connection pool."""
        config = {
            key: value for key, value in build_connection_config(self.connection_config).items() if value is not None
        }
        use_cloud_sql = bool(self.driver_features.get("enable_cloud_sql", False))
        use_alloydb = bool(self.driver_features.get("enable_alloydb", False))
        auth_token_provider = config.pop("auth_token_provider", None)
        connector_auth_provider: Callable[[], Any] | None = None
        if callable(auth_token_provider):
            if use_cloud_sql or use_alloydb:
                connector_auth_provider = auth_token_provider
                config.pop("password", None)
            else:
                config["password"] = auth_token_provider
            config.setdefault("max_inactive_connection_lifetime", _AUTH_TOKEN_DEFAULT_INACTIVE_LIFETIME)

        if self.driver_features.get("pooler_mode") in {"transaction", "statement"}:
            config["statement_cache_size"] = 0

        if use_cloud_sql:
            self._setup_cloud_sql_connector(config, auth_token_provider=connector_auth_provider)
        elif use_alloydb:
            self._setup_alloydb_connector(config, auth_token_provider=connector_auth_provider)

        if self.driver_features.get("reset_session_on_release", False):
            config["reset"] = self._build_session_reset(config.pop("reset", None))

        user_init = config.pop("init", None)
        if user_init is not None and user_init != self._init_connection:
            config["init"] = self._build_chained_init(user_init)
        else:
            config["init"] = self._init_connection

        try:
            return await asyncpg_create_pool(**config)
        except BaseException as exc:
            if self._cloud_sql_connector is not None:
                with suppress(Exception):
                    await self._cloud_sql_connector.close_async()
                self._cloud_sql_connector = None
            if self._alloydb_connector is not None:
                with suppress(Exception):
                    await self._alloydb_connector.close()
                self._alloydb_connector = None
            if isinstance(exc, (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError)):
                raise create_mapped_exception(exc) from exc
            raise

    @staticmethod
    def _build_session_reset(
        user_reset: "Callable[[AsyncpgConnection], Awaitable[None]] | None",
    ) -> "Callable[[AsyncpgConnection], Awaitable[None]]":
        """Chain the built-in session reset ahead of a user ``reset`` callback.

        Args:
            user_reset: Optional callback supplied through the pool configuration.

        Returns:
            Coroutine function that resets the session and then runs the user callback.
        """

        async def reset(connection: "AsyncpgConnection") -> None:
            await connection.execute(_SESSION_RESET_SQL)
            if user_reset is not None:
                await user_reset(connection)

        return reset

    async def _init_connection(self, connection: "AsyncpgConnection") -> None:
        """Initialize connection with JSON codecs, pgvector support, custom codecs, and user callback.

        Args:
            connection: AsyncPG connection to initialize.
        """
        if self.driver_features.get("enable_json_codecs", True):
            await register_json_codecs(
                connection,
                encoder=self.driver_features.get("json_serializer", to_json),
                decoder=self.driver_features.get("json_deserializer", from_json),
            )

        async with self._extension_probe_lock:
            if self._pgvector_available is None:
                detected_extensions: set[str] = set()
                probe_failed = False
                extensions = build_postgres_extension_probe_names(self.driver_features)
                if extensions:
                    try:
                        results = await connection.fetch(
                            "SELECT extname FROM pg_extension WHERE extname = ANY($1::text[])", extensions
                        )
                        detected_extensions = {r["extname"] for r in results}
                    except Exception as exc:
                        probe_failed = True
                        self._pg_textsearch_probe_error = exc
                        self._pg_textsearch_available = False
                if not probe_failed:
                    self._pg_textsearch_probe_error = None
                    self.statement_config, self._pgvector_available, self._paradedb_available = (
                        resolve_postgres_extension_state(
                            self.statement_config, self.driver_features, detected_extensions
                        )
                    )
                    self._pg_textsearch_available = is_postgres_extension_active(self.driver_features, "pg_textsearch")

        if self._pgvector_available:
            await register_pgvector_support(connection)

        for codec in self._custom_type_codecs:
            codec_kwargs: dict[str, Any] = {
                "schema": codec.get("schema", "public"),
                "format": codec.get("format", "text"),
            }
            codec_kwargs["encoder"] = codec["encoder"]
            codec_kwargs["decoder"] = codec["decoder"]
            await connection.set_type_codec(codec["typename"], **codec_kwargs)

        if self._user_connection_hook is not None:
            await self._user_connection_hook(connection)

    def _ensure_pg_textsearch_available(self) -> None:
        if self._pg_textsearch_available:
            return
        msg = "ADK memory enable_bm25 requires the pg_textsearch PostgreSQL extension"
        raise ImproperConfigurationError(msg) from self._pg_textsearch_probe_error

    async def _close_pool(self) -> None:
        """Close the actual async connection pool and cleanup connectors."""
        if self.connection_instance:
            await self.connection_instance.close()
            self.connection_instance = None

        if self._cloud_sql_connector is not None:
            await self._cloud_sql_connector.close_async()
            self._cloud_sql_connector = None

        if self._alloydb_connector is not None:
            await self._alloydb_connector.close()
            self._alloydb_connector = None


def _resolve_alias_override(
    config: dict[str, Any],
    overrides: Mapping[str, Any],
    extra_map: Mapping[str, Any],
    target: str,
    aliases: tuple[str, ...],
) -> None:
    top_val = next((overrides[key] for key in aliases if overrides.get(key) is not None), None)
    extra_val = next((extra_map[key] for key in aliases if extra_map.get(key) is not None), None)
    chosen = top_val if top_val is not None else extra_val
    if chosen is not None:
        for key in aliases:
            config.pop(key, None)
        config[target] = chosen
    else:
        for key in aliases:
            if key != target:
                config.pop(key, None)


def _host_arity(host: Any) -> int | None:
    if isinstance(host, str):
        return 1
    if isinstance(host, Sequence) and not isinstance(host, (bytes, bytearray)):
        return len(host)
    return None


def _reconcile_inherited_port(config: dict[str, Any], host_arity: int | None) -> None:
    existing_port = config.get("port")
    if (
        isinstance(existing_port, Sequence)
        and not isinstance(existing_port, (str, bytes, bytearray))
        and len(existing_port) > 1
        and (host_arity is None or host_arity != len(existing_port))
    ):
        config.pop("port", None)


def _parse_port_list(raw: str) -> int | list[int] | None:
    parts = [part.strip() for part in raw.split(",")]
    if not parts or any(not part.isdigit() for part in parts):
        return None
    values = [int(part) for part in parts]
    if any(value < 0 or value > _MAX_TCP_PORT for value in values):
        return None
    return values[0] if len(values) == 1 else values


def _extract_netloc_ports(netloc: str) -> int | list[int] | None:
    hostspec = netloc.rsplit("@", 1)[-1]
    if not hostspec:
        return None
    ports: list[int] = []
    for entry in hostspec.split(","):
        if entry.startswith("["):
            match = re.fullmatch(r"\[[^\]]+\](?::([0-9]+))?", entry)
            if match is None or match.group(1) is None:
                return None
            port_str = match.group(1)
        elif entry.startswith("/") or ":" not in entry:
            return None
        else:
            _, _, port_str = entry.partition(":")
            if not port_str.isdigit():
                return None
        port_val = int(port_str)
        if port_val < 0 or port_val > _MAX_TCP_PORT:
            return None
        ports.append(port_val)
    return ports[0] if len(ports) == 1 else ports


def _extract_dsn_port(dsn: str) -> int | list[int] | None:
    """Extract explicit TCP port(s) from a PostgreSQL URL or conninfo DSN."""
    cleaned = dsn.strip()
    if "://" in cleaned:
        try:
            parsed = urlsplit(cleaned)
        except ValueError:
            return None
        ports = _extract_netloc_ports(parsed.netloc)
        if ports is not None:
            return ports
        if parsed.query:
            query_ports = parse_qs(parsed.query).get("port")
            if query_ports:
                return _parse_port_list(query_ports[-1])
        return None
    match = re.search(r"(?:^|\s)port\s*=\s*'?([0-9,]+)'?(?:\s|$)", cleaned)
    return _parse_port_list(match.group(1)) if match else None


async def _resolve_connector_auth_token(provider: "Callable[[], Any]") -> str:
    """Invoke a sync or async auth token provider and enforce a string token."""
    token: Any = provider()
    if inspect.isawaitable(token):
        token = await token
    if not isinstance(token, str):
        msg = "auth_token_provider must return a string token"
        raise ImproperConfigurationError(msg)
    return token


def _filter_connector_connect_kwargs(kwargs: "Mapping[str, Any]") -> "dict[str, Any]":
    """Return non-``None`` asyncpg connect kwargs not managed by the cloud connector."""
    return {
        key: value
        for key, value in kwargs.items()
        if value is not None and key not in _CONNECTOR_EXCLUDED_CONNECT_KWARGS
    }


async def _connect_with_retry(
    connect_fn: "Callable[..., Awaitable[Any]]",
    conn_kwargs: "dict[str, Any]",
    *,
    connector_name: str,
    max_retries: int,
    base_backoff_seconds: float,
    max_backoff_seconds: float,
) -> "AsyncpgConnection":
    """Invoke a connector coroutine with bounded backoff on transient failures."""
    attempt = 0
    while True:
        try:
            return cast("AsyncpgConnection", await connect_fn(**conn_kwargs))
        except Exception as exc:
            if attempt >= max_retries or not is_transient_connector_error(exc):
                raise
            retry_delay = calculate_connector_backoff_seconds(attempt, base_backoff_seconds, max_backoff_seconds)
            log_with_context(
                logger,
                logging.WARNING,
                "connector.retry",
                adapter="asyncpg",
                connector=connector_name,
                attempt=attempt + 1,
                max_retries=max_retries,
                delay_seconds=round(retry_delay, 3),
                error_type=type(exc).__name__,
            )
        if retry_delay > 0.0:
            await asyncio.sleep(retry_delay)
        attempt += 1
