"""CockroachDB AsyncPG configuration."""

import re
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast, overload
from urllib.parse import parse_qs, urlsplit

from sqlspec.adapters.cockroach_asyncpg._typing import (
    CockroachAsyncpgConnection,
    CockroachAsyncpgInterfaceError,
    CockroachAsyncpgPool,
    CockroachAsyncpgPostgresError,
    CockroachAsyncpgSessionContext,
)
from sqlspec.adapters.cockroach_asyncpg._typing import CockroachAsyncpgRecord as Record
from sqlspec.adapters.cockroach_asyncpg._typing import cockroach_asyncpg_connect as asyncpg_connect
from sqlspec.adapters.cockroach_asyncpg._typing import cockroach_asyncpg_create_pool as asyncpg_create_pool
from sqlspec.adapters.cockroach_asyncpg.core import (
    DEFAULT_FOLLOWER_READ_STALENESS,
    CockroachAsyncpgRetryConfig,
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
    register_json_codecs,
    register_pgvector_support,
    resolve_follower_read_options,
    validate_follower_read_staleness,
)
from sqlspec.adapters.cockroach_asyncpg.driver import CockroachAsyncpgDriver, CockroachAsyncpgExceptionHandler
from sqlspec.adapters.cockroach_asyncpg.tenant import (
    CockroachAsyncpgRLSStrategy,
    CockroachAsyncpgTenantLease,
    validate_cockroach_asyncpg_tenant_config,
)
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import ReadAsyncContext, ReadSelectionReceipt, resolve_runtime_statement_config
from sqlspec.core.tenant import AsyncTenantStrategy, TenantStrategyShorthand
from sqlspec.driver import AsyncPoolConnectionContext, AsyncPoolSessionFactory
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.config_tools import normalize_connection_config
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.tenant import TenantContextPayload

if TYPE_CHECKING:
    from asyncio.events import AbstractEventLoop
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from contextlib import AbstractAsyncContextManager
    from uuid import UUID

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "CockroachAsyncpgConfig",
    "CockroachAsyncpgConnectionConfig",
    "CockroachAsyncpgConnectionContext",
    "CockroachAsyncpgDriverFeatures",
    "CockroachAsyncpgGSSLib",
    "CockroachAsyncpgPoolConfig",
    "CockroachAsyncpgTargetSessionAttrs",
    "build_connection_config",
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
_SESSION_RESET_SQL: Final[str] = "CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL"
_MAX_TCP_PORT: Final[int] = 65535
_COCKROACH_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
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


CockroachAsyncpgTargetSessionAttrs = Literal["any", "primary", "standby", "read-write", "read-only", "prefer-standby"]
CockroachAsyncpgGSSLib = Literal["gssapi", "sspi"]


class CockroachAsyncpgConnectionConfig(TypedDict):
    """AsyncPG connection parameters for CockroachDB."""

    dsn: NotRequired[str]
    """CockroachDB PostgreSQL-compatible connection URI."""
    host: NotRequired[str | Sequence[str]]
    """CockroachDB node hostname, socket directory, or sequence of failover hosts."""
    port: NotRequired[int | Sequence[int]]
    """CockroachDB SQL TCP port or sequence of ports matching the hosts (defaults to ``26257``)."""
    user: NotRequired[str]
    """CockroachDB SQL username."""
    password: NotRequired[str]
    """Password or JWT token for ``user``."""
    service: NotRequired[str]
    """Service profile name in ``pg_service.conf``."""
    servicefile: NotRequired[str]
    """Path to an alternate ``pg_service.conf`` file."""
    database: NotRequired[str]
    """Target CockroachDB database name."""
    ssl: NotRequired[Any]
    """TLS mode string, boolean flag, or ``ssl.SSLContext`` instance."""
    passfile: NotRequired[str]
    """Path to a ``pgpass`` password file."""
    direct_tls: NotRequired[bool]
    """Initiate TLS handshake directly without ``SSLRequest`` negotiation."""
    timeout: NotRequired[float]
    """Connection establishment timeout in seconds."""
    connect_timeout: NotRequired[float]
    """Pool connection establishment timeout in seconds."""
    command_timeout: NotRequired[float]
    """Default per-command timeout in seconds."""
    application_name: NotRequired[str]
    """Application identifier forwarded via ``server_settings``."""
    cluster: NotRequired[str]
    """CockroachDB Serverless / Cloud routing cluster identifier."""
    default_transaction_use_follower_reads: NotRequired[bool]
    """Session setting enabling bounded-staleness follower reads on read-only transactions."""
    results_buffer_size: NotRequired[int]
    """CockroachDB server result streaming buffer size in bytes."""
    statement_cache_size: NotRequired[int]
    """Maximum prepared statements cached per connection (``0`` disables caching)."""
    max_cached_statement_lifetime: NotRequired[int]
    """Maximum age in seconds before cached prepared statements are evicted."""
    max_cacheable_statement_size: NotRequired[int]
    """Maximum SQL byte length eligible for prepared statement caching."""
    server_settings: NotRequired["dict[str, str]"]
    """Startup CockroachDB session variables passed at connection time."""
    target_session_attrs: NotRequired[CockroachAsyncpgTargetSessionAttrs]
    """Required node session attribute when connecting across multiple hosts."""
    statement_timeout: NotRequired[int]
    """Per-statement execution timeout in milliseconds forwarded via ``server_settings``."""
    idle_in_transaction_session_timeout: NotRequired[int]
    """Idle-in-transaction timeout in milliseconds before aborting open transactions."""
    krbsrvname: NotRequired[str]
    """Kerberos service principal name for GSSAPI authentication."""
    gsslib: NotRequired[CockroachAsyncpgGSSLib]
    """GSSAPI library implementation (``gssapi`` or ``sspi``)."""


class CockroachAsyncpgPoolConfig(CockroachAsyncpgConnectionConfig):
    """AsyncPG pool parameters for CockroachDB."""

    init_size: NotRequired[int | None]
    """Initial number of connections opened during pool startup (defaults to ``min_size`` when ``None``)."""
    min_size: NotRequired[int]
    """Minimum number of open connections maintained in the pool."""
    max_size: NotRequired[int]
    """Maximum number of concurrent connections allowed in the pool."""
    max_queries: NotRequired[int]
    """Number of queries after which a pooled connection is recycled."""
    max_inactive_connection_lifetime: NotRequired[float]
    """Idle timeout in seconds before closing unused connections above ``min_size``."""
    connect: NotRequired["Callable[..., Awaitable[CockroachAsyncpgConnection]]"]
    """Custom async connection factory passed to ``asyncpg.create_pool``."""
    setup: NotRequired["Callable[[CockroachAsyncpgConnection], Awaitable[None]]"]
    """Async hook run before each connection checkout from the pool."""
    init: NotRequired["Callable[[CockroachAsyncpgConnection], Awaitable[None]]"]
    """Async hook run once when a new physical connection is opened."""
    reset: NotRequired["Callable[[CockroachAsyncpgConnection], Awaitable[None]]"]
    """Async hook run when returning a connection to the pool."""
    loop: NotRequired["AbstractEventLoop"]
    """Explicit ``asyncio`` event loop for pool tasks."""
    connection_class: NotRequired[type["CockroachAsyncpgConnection"]]
    """Custom ``asyncpg.Connection`` subclass used by the pool."""
    record_class: NotRequired[type[Record]]
    """Custom ``asyncpg.Record`` subclass returned by raw queries."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``asyncpg.create_pool``. Explicit options take precedence."""


class _NativeStorageCSVOptions(TypedDict):
    """Explicit CSV conventions; no header or NULL marker is inferred."""

    nullas: NotRequired[str]
    nullif: NotRequired[str]
    skip: NotRequired[int]


class CockroachAsyncpgDriverFeatures(TypedDict):
    """Driver feature flags for CockroachDB retries, follower reads, codecs, and native storage."""

    tenant_strategy: NotRequired[AsyncTenantStrategy | TenantStrategyShorthand | None]
    """Opt-in tenant strategy, or the ``"rls"`` shorthand, applied to every session and connection lease."""
    tenant_session_baseline: NotRequired["Mapping[str, str]"]
    """Declared session settings replayed before each tenant checkout."""
    pooler_mode: NotRequired[Literal["session", "transaction", "statement", "auto"] | None]
    """Tenant connections require session affinity."""

    enable_native_storage: NotRequired[bool]
    """Opt in to server-side CockroachDB ``EXPORT`` and ``IMPORT INTO`` storage operations."""
    native_storage_csv_options: NotRequired[_NativeStorageCSVOptions]
    """Explicit CSV markers mapping supporting ``nullas`` (export NULL string), ``nullif`` (import NULL string), and ``skip`` (header line count to skip on import)."""
    enable_auto_retry: NotRequired[bool]
    """Automatically retry CockroachDB ``40001`` serialization failure transactions with backoff."""
    max_retries: NotRequired[int]
    """Maximum retry attempts on ``40001`` transaction serialization conflicts."""
    retry_delay_base_ms: NotRequired[float]
    """Initial exponential backoff delay in milliseconds between serialization retries."""
    retry_delay_max_ms: NotRequired[float]
    """Upper bound in milliseconds on exponential backoff delay between retries."""
    enable_retry_logging: NotRequired[bool]
    """Emit structured debug/warning logs when serialization retries occur."""
    enable_follower_reads: NotRequired[bool]
    """Allow ``AS OF SYSTEM TIME`` follower-read clauses on read queries."""
    default_staleness: NotRequired[str]
    """Default ``AS OF SYSTEM TIME`` staleness expression (such as ``'-5s'`` or ``follower_read_timestamp()``)."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer registered on ``json``/``jsonb`` codecs (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer registered on ``json``/``jsonb`` codecs (defaults to ``from_json``)."""
    enable_json_codecs: NotRequired[bool]
    """Register automatic ``json`` and ``jsonb`` codecs on new connections (defaults to ``True``)."""
    enable_pgvector: NotRequired[bool]
    """Register ``pgvector`` codecs for CockroachDB ``VECTOR`` columns when ``pgvector`` is installed."""
    on_connection_create: "NotRequired[Callable[[CockroachAsyncpgConnection], Awaitable[None]]]"
    """Async callback invoked with each raw ``asyncpg`` connection after codec initialization."""
    reset_session_on_release: NotRequired[bool]
    """Clear cursors, session authorization, and session settings when a connection is released (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable durable queue-backed SQLSpec event channel support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` for CockroachDB table-backed polling)."""


class _CockroachAsyncpgSessionFactory(AsyncPoolSessionFactory):
    """Factory creating AsyncPG database connections for CockroachDB sessions."""

    __slots__ = ()

    async def acquire_connection(self) -> "CockroachAsyncpgConnection":
        try:
            return cast("CockroachAsyncpgConnection", await super().acquire_connection())
        except (CockroachAsyncpgPostgresError, CockroachAsyncpgInterfaceError, TimeoutError, OSError) as exc:
            raise create_mapped_exception(exc) from exc


class CockroachAsyncpgConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for CockroachDB AsyncPG connections."""

    __slots__ = ()

    async def __aenter__(self) -> "CockroachAsyncpgConnection":
        try:
            return cast("CockroachAsyncpgConnection", await super().__aenter__())
        except (CockroachAsyncpgPostgresError, CockroachAsyncpgInterfaceError, TimeoutError, OSError) as exc:
            raise create_mapped_exception(exc) from exc


class CockroachAsyncpgConfig(
    AsyncDatabaseConfig[CockroachAsyncpgConnection, CockroachAsyncpgPool, CockroachAsyncpgDriver]
):
    """Configuration for CockroachDB using AsyncPG."""

    driver_type: "ClassVar[type[CockroachAsyncpgDriver]]" = CockroachAsyncpgDriver
    connection_type: "ClassVar[type[Any]]" = cast("type[Any]", CockroachAsyncpgConnection)
    supports_tenant_strategy: "ClassVar[bool]" = True
    supports_tenant_session_baseline: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = CockroachAsyncpgRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = CockroachAsyncpgTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = False
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = True
    supports_native_parquet_import: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[CockroachAsyncpgConnectionContext]]" = CockroachAsyncpgConnectionContext
    _session_factory_class: "ClassVar[type[_CockroachAsyncpgSessionFactory]]" = _CockroachAsyncpgSessionFactory
    _session_context_class: "ClassVar[type[CockroachAsyncpgSessionContext]]" = CockroachAsyncpgSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "CockroachAsyncpgPoolConfig | dict[str, Any] | None" = None,
        connection_instance: "CockroachAsyncpgPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "CockroachAsyncpgDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        if kwargs.get("replicas") is True:
            kwargs.pop("replicas")
            driver_features = dict(driver_features or {})
            driver_features.setdefault("enable_follower_reads", True)
            driver_features.setdefault("default_staleness", DEFAULT_FOLLOWER_READ_STALENESS)
        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            validate_cockroach_asyncpg_tenant_config(
                driver_features or {}, normalize_connection_config(connection_config), type(self).__name__
            )
        connection_config = build_connection_config(connection_config)
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        driver_features.setdefault("enable_native_storage", False)
        _validate_native_storage_options(driver_features)
        _validate_follower_read_features(driver_features)
        driver_features.setdefault("enable_auto_retry", True)
        features_dict = dict(driver_features)
        self._user_connection_hook: Callable[[CockroachAsyncpgConnection], Awaitable[None]] | None = features_dict.pop(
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
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook
        if self.driver_features.get("tenant_strategy") is not None:
            self.driver_features["tenant_session_baseline"] = validate_cockroach_asyncpg_tenant_config(
                self.driver_features, self.connection_config, type(self).__name__
            )
            self.driver_features["pooler_mode"] = "session"

    async def create_connection(self) -> "CockroachAsyncpgConnection":
        """Open a standalone connection owned by the caller.

        The connection carries the same connection settings and init hook the
        pool applies, consumes no pool slot, and must be closed by the caller.

        Returns:
            A CockroachDB asyncpg connection.
        """
        self._require_leased_tenant_connection()
        config = {
            key: value for key, value in build_connection_config(self.connection_config).items() if value is not None
        }
        for key in _POOL_ONLY_CONFIG_KEYS:
            config.pop(key, None)
        connect = config.pop("connect", None)
        connection = await connect() if connect is not None else await asyncpg_connect(**config)
        user_init = self.connection_config.get("init")
        try:
            await self._init_connection(connection)
            if user_init is not None and user_init != self._init_connection:
                await user_init(connection)
        except BaseException:
            with suppress(Exception):
                await connection.close()
            raise
        return cast("CockroachAsyncpgConnection", connection)

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: None = None,
        bypass_tenant: Literal[False] = False,
        follower_reads: bool | None = None,
        staleness: str | None = None,
        read_only_session: bool = False,
        **kwargs: Any,
    ) -> "CockroachAsyncpgSessionContext": ...

    @overload
    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        follower_reads: bool | None = None,
        staleness: str | None = None,
        read_only_session: bool = False,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[CockroachAsyncpgDriver]": ...

    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        follower_reads: bool | None = None,
        staleness: str | None = None,
        read_only_session: bool = False,
        **kwargs: Any,
    ) -> "CockroachAsyncpgSessionContext | AbstractAsyncContextManager[CockroachAsyncpgDriver]":
        if bypass_tenant:
            if tenant is not None:
                msg = "provide_session() cannot combine tenant with bypass_tenant=True"
                raise ImproperConfigurationError(msg)
            return self._provide_async_tenant_session(
                TenantContextPayload.bypass(),
                *args,
                statement_config=statement_config,
                follower_reads=follower_reads,
                staleness=staleness,
                read_only_session=read_only_session,
                **kwargs,
            )
        if tenant is not None:
            return self._provide_async_tenant_session(
                tenant,
                *args,
                statement_config=statement_config,
                follower_reads=follower_reads,
                staleness=staleness,
                read_only_session=read_only_session,
                **kwargs,
            )
        factory = _CockroachAsyncpgSessionFactory(self)
        driver_features = dict(self.driver_features)
        enabled, resolved_staleness, read_only = resolve_follower_read_options(
            driver_features,
            follower_reads=follower_reads,
            staleness=staleness,
            read_only_session=read_only_session,
            bind_key=self.bind_key,
        )
        driver_features.update(
            enable_follower_reads=enabled, default_staleness=resolved_staleness, read_only_session=read_only
        )

        return CockroachAsyncpgSessionContext(
            acquire_connection=factory.acquire_connection,
            release_connection=factory.release_connection,
            statement_config=statement_config or self._default_runtime_statement_config,
            driver_features=driver_features,
            prepare_driver=self._prepare_driver,
        )

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        staleness: str | None = None,
        **kwargs: Any,
    ) -> "AbstractAsyncContextManager[CockroachAsyncpgDriver]":
        """Provide read-only follower or strongly consistent sessions."""
        if self.has_replicas or replica_group is not None:
            return super().provide_replica_session(
                *args,
                replica_group=replica_group,
                statement_config=statement_config,
                tenant=tenant,
                bypass_tenant=bypass_tenant,
                follower_reads=True,
                staleness=staleness,
                read_only_session=True,
                **kwargs,
            )
        receipt = ReadSelectionReceipt()
        context = self.provide_session(
            *args,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            follower_reads=True,
            staleness=staleness,
            read_only_session=True,
            **kwargs,
        )
        return ReadAsyncContext(self._primary_read_async(context, receipt), receipt)

    def provide_replica_connection(
        self, *args: Any, replica_group: str | None = None, **kwargs: Any
    ) -> "AbstractAsyncContextManager[Any]":
        """Provide a native connection inside a read-only transaction."""
        context = self.provide_replica_session(*args, replica_group=replica_group, **kwargs)
        return ReadAsyncContext(self._replica_connection(context), cast("Any", context)._selection_receipt)

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "CockroachAsyncpgConfig": CockroachAsyncpgConfig,
            "CockroachAsyncpgConnection": CockroachAsyncpgConnection,
            "CockroachAsyncpgConnectionConfig": CockroachAsyncpgConnectionConfig,
            "CockroachAsyncpgConnectionContext": CockroachAsyncpgConnectionContext,
            "CockroachAsyncpgDriver": CockroachAsyncpgDriver,
            "CockroachAsyncpgDriverFeatures": CockroachAsyncpgDriverFeatures,
            "CockroachAsyncpgExceptionHandler": CockroachAsyncpgExceptionHandler,
            "CockroachAsyncpgPool": CockroachAsyncpgPool,
            "CockroachAsyncpgPoolConfig": CockroachAsyncpgPoolConfig,
            "CockroachAsyncpgRetryConfig": CockroachAsyncpgRetryConfig,
            "CockroachAsyncpgSessionContext": CockroachAsyncpgSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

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
        aliases = ("dsn", "url", "conninfo", "connection_string")
        explicit_top_dsn = next((overrides[key] for key in aliases if overrides.get(key) is not None), None)
        explicit_dsn = next(
            (effective_overrides[key] for key in aliases if effective_overrides.get(key) is not None), None
        )
        endpoint_extra_map: Mapping[str, Any] = {} if explicit_top_dsn is not None else extra_map
        if explicit_dsn is not None:
            for key in _COCKROACH_ENDPOINT_IDENTITY_KEYS:
                config.pop(key, None)
            config.update({
                key: value
                for key, value in overrides.items()
                if key in _COCKROACH_ENDPOINT_IDENTITY_KEYS and key not in aliases
            })
            config["dsn"] = explicit_dsn
            if explicit_top_dsn is not None and extra_map:
                cleaned_extra = {k: v for k, v in extra_map.items() if k not in _COCKROACH_ENDPOINT_IDENTITY_KEYS}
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
                msg = "CockroachAsyncpgConfig replica endpoint must not be empty"
                raise ImproperConfigurationError(msg)
            key = "dsn" if ("://" in endpoint or "=" in endpoint) else "host"
            return {"connection_config_overrides": {key: endpoint}}
        return super()._build_replica_spec_overrides(spec_input)

    @asynccontextmanager
    async def _replica_connection(
        self, context: "AbstractAsyncContextManager[CockroachAsyncpgDriver]"
    ) -> "AsyncGenerator[Any, None]":
        async with context as session:
            await session.begin()
            failed = False
            try:
                yield session.connection
            except BaseException:
                failed = True
                raise
            finally:
                if failed:
                    with suppress(Exception):
                        await session.rollback()
                else:
                    await session.rollback()

    def _build_chained_init(
        self, user_init: "Callable[[CockroachAsyncpgConnection], Awaitable[None]]"
    ) -> "Callable[[CockroachAsyncpgConnection], Awaitable[None]]":
        async def _chained_init(connection: "CockroachAsyncpgConnection") -> None:
            await self._init_connection(connection)
            await user_init(connection)

        return _chained_init

    async def _create_pool(self) -> "CockroachAsyncpgPool":
        config = {
            key: value for key, value in build_connection_config(self.connection_config).items() if value is not None
        }
        user_init = config.pop("init", None)
        if user_init is not None and user_init != self._init_connection:
            config["init"] = self._build_chained_init(user_init)
        else:
            config["init"] = self._init_connection
        if self.driver_features.get("reset_session_on_release", False):
            config["reset"] = self._build_session_reset(config.pop("reset", None))
        try:
            return await asyncpg_create_pool(**config)
        except (CockroachAsyncpgPostgresError, CockroachAsyncpgInterfaceError, TimeoutError, OSError) as exc:
            raise create_mapped_exception(exc) from exc

    @staticmethod
    def _build_session_reset(
        user_reset: "Callable[[CockroachAsyncpgConnection], Awaitable[None]] | None",
    ) -> "Callable[[CockroachAsyncpgConnection], Awaitable[None]]":
        """Chain the built-in session reset ahead of a user ``reset`` callback.

        Args:
            user_reset: Optional callback supplied through the pool configuration.

        Returns:
            Coroutine function that resets the session and then runs the user callback.
        """

        async def reset(connection: "CockroachAsyncpgConnection") -> None:
            await connection.execute(_SESSION_RESET_SQL)
            if user_reset is not None:
                await user_reset(connection)

        return reset

    async def _init_connection(self, connection: "CockroachAsyncpgConnection") -> None:
        """Initialize connection with JSON codecs and user callback."""
        if self.driver_features.get("enable_json_codecs", True):
            await register_json_codecs(
                connection,
                encoder=self.driver_features.get("json_serializer", to_json),
                decoder=self.driver_features.get("json_deserializer", from_json),
            )

        if self.driver_features.get("enable_pgvector") is True:
            await register_pgvector_support(connection)

        if self._user_connection_hook is not None:
            await self._user_connection_hook(connection)

    async def _close_pool(self) -> None:
        if not self.connection_instance:
            return
        await self.connection_instance.close()
        self.connection_instance = None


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
    """Extract explicit TCP port(s) from a CockroachDB PostgreSQL URL or conninfo DSN."""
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


def _validate_follower_read_features(driver_features: "dict[str, Any]") -> None:
    staleness = driver_features.get("default_staleness")
    if staleness is None:
        return
    if not isinstance(staleness, str):
        msg = "default_staleness must be a string."
        raise ImproperConfigurationError(msg)
    driver_features["default_staleness"] = validate_follower_read_staleness(staleness)


def _validate_native_storage_options(driver_features: "dict[str, Any]") -> None:
    if "native_storage_csv_options" not in driver_features:
        return
    options = driver_features["native_storage_csv_options"]
    if not isinstance(options, dict) or options.keys() - {"nullas", "nullif", "skip"}:
        msg = "native_storage_csv_options must contain only nullas, nullif, and skip."
        raise ImproperConfigurationError(msg)
    for key in ("nullas", "nullif"):
        if key in options and not isinstance(options[key], str):
            msg = "native_storage_csv_options nullas and nullif must be strings."
            raise ImproperConfigurationError(msg)
    if "skip" in options and (type(options["skip"]) is not int or options["skip"] < 0):
        msg = "native_storage_csv_options skip must be a nonnegative integer, excluding bool."
        raise ImproperConfigurationError(msg)
    driver_features["native_storage_csv_options"] = dict(options)
