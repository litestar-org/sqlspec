"""pymssql database configuration."""

import contextlib
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast

from sqlspec.adapters.pymssql._typing import (
    PymssqlConnection,
    PymssqlCursor,
    PymssqlError,
    PymssqlRawCursor,
    PymssqlSessionContext,
)
from sqlspec.adapters.pymssql.core import (
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
)
from sqlspec.adapters.pymssql.driver import PymssqlDriver, PymssqlExceptionHandler
from sqlspec.adapters.pymssql.pool import PymssqlConnectionPool
from sqlspec.adapters.pymssql.tenant import PymssqlSessionContextStrategy, PymssqlTenantLease
from sqlspec.config import ExtensionConfigs, SyncDatabaseConfig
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

if TYPE_CHECKING:
    from sqlspec.adapters.pymssql.migrations import PymssqlSyncMigrationTracker
    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = ("PymssqlConfig", "PymssqlConnectionParams", "PymssqlDriverFeatures", "PymssqlPoolParams", "PymssqlTimeout")

PymssqlTimeout = int


class PymssqlConnectionParams(TypedDict):
    """pymssql connection parameters."""

    server: NotRequired[str]
    """SQL Server hostname, ``host:port``, or ``host\\instance`` target. SQLSpec gives ``server`` precedence over ``host`` (unlike ``pymssql.connect``, where non-empty ``host`` overrides ``server``)."""
    host: NotRequired[str]
    """Alias for ``server``. SQLSpec gives canonical ``server`` precedence when both are supplied."""
    user: NotRequired[str]
    """SQL Server or Windows domain login (``DOMAIN\\user``)."""
    password: NotRequired[str]
    """Password for ``user``."""
    db: NotRequired[str]
    """Alias for the target database."""
    username: NotRequired[str]
    """Alias for the authentication user."""
    database: NotRequired[str]
    """Initial SQL Server database selected on connect."""
    port: NotRequired[int | str]
    """SQL Server TCP port (defaults to ``1433`` when ``server`` omits a port, instance, or IPv6 literal)."""
    timeout: NotRequired[PymssqlTimeout]
    """Per-connection query timeout as a non-negative integer in seconds (``0`` means wait indefinitely)."""
    login_timeout: NotRequired[PymssqlTimeout]
    """Connection and authentication timeout as a non-negative integer in seconds (defaults to ``60``). Process-wide in FreeTDS via ``dbsetlogintime()``."""
    charset: NotRequired[str]
    """Character encoding communicated over FreeTDS (defaults to ``'UTF-8'``)."""
    as_dict: NotRequired[bool]
    """Return rows from raw ``pymssql`` cursors as dictionaries instead of tuples."""
    appname: NotRequired[str]
    """Application name visible in ``sys.dm_exec_sessions``."""
    conn_properties: NotRequired["str | Iterable[str]"]
    """Session initialization SQL statement string or iterable of SQL statements run immediately upon connect."""
    autocommit: NotRequired[bool]
    """Enable autocommit mode on new ``pymssql`` connections."""
    tds_version: NotRequired[str]
    """Explicit FreeTDS protocol version (such as ``'7.4'``)."""
    encryption: NotRequired[Literal["default", "off", "request", "require"]]
    """FreeTDS TLS transport encryption requirement (``default``, ``off``, ``request``, or ``require``)."""
    use_datetime2: NotRequired[bool]
    """Bind Python ``datetime`` values using ``DATETIME2`` precision instead of legacy ``DATETIME``."""
    arraysize: NotRequired[int]
    """Default row batch count returned by ``cursor.fetchmany()``."""
    read_only: NotRequired[bool]
    """Set Always On ``ApplicationIntent=ReadOnly`` during login."""
    pool_recycle_seconds: NotRequired[int]
    """Maximum connection age in seconds before ``PymssqlConnectionPool`` recycles connections."""
    health_check_interval: NotRequired[float]
    """Minimum interval in seconds between connection health checks in ``PymssqlConnectionPool``."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``pymssql.connect``. Explicit options take precedence."""


class PymssqlPoolParams(PymssqlConnectionParams):
    """pymssql pool parameters."""


class PymssqlDriverFeatures(TypedDict):
    """Optional pymssql driver feature flags for JSON serialization, connection hooks, and events."""

    tenant_strategy: NotRequired[SyncTenantStrategy | TenantStrategyShorthand | None]
    """Opt-in tenant strategy, or the ``"session_context"`` shorthand, applied to every session and connection lease."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[PymssqlConnection], None]]"
    """Synchronous hook invoked with each raw ``pymssql.Connection`` upon creation."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole SQL Server backend)."""
    enable_pooling: NotRequired[bool]
    """Enable SQLSpec's thread-local connection pool (defaults to ``True``); ``pymssql`` has no driver-level pool."""
    enable_uuid_conversion: NotRequired[bool]
    """Enable automatic UUID string-to-object conversions."""


class PymssqlConnectionContext(SyncPoolConnectionContext):
    """Context manager for pymssql connections."""

    __slots__ = ("_unpooled_conn",)

    def __init__(self, config: "PymssqlConfig", tenant_lease: Any = None) -> None:
        super().__init__(config, tenant_lease)
        self._unpooled_conn: PymssqlConnection | None = None

    def __enter__(self) -> "PymssqlConnection":
        try:
            if self._tenant_lease is None and not self._config.driver_features.get("enable_pooling", True):
                conn = cast("PymssqlConnection", self._config.create_connection())
                self._unpooled_conn = conn
                return conn
            return cast("PymssqlConnection", super().__enter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
        conn, self._unpooled_conn = self._unpooled_conn, None
        if conn is not None:
            try:
                if exc_type is not None and not bool(getattr(conn, "autocommit_state", True)):
                    with contextlib.suppress(Exception):
                        conn.rollback()
            finally:
                with contextlib.suppress(Exception):
                    conn.close()
            return None
        return super().__exit__(exc_type, exc_val, exc_tb)


class _PymssqlSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ("_unpooled_conn",)

    def __init__(self, config: "PymssqlConfig") -> None:
        super().__init__(config)
        self._unpooled_conn: PymssqlConnection | None = None

    def acquire_connection(self) -> "PymssqlConnection":
        try:
            if self._tenant_lease is None and not self._config.driver_features.get("enable_pooling", True):
                conn = cast("PymssqlConnection", self._config.create_connection())
                self._unpooled_conn = conn
                return conn
            return cast("PymssqlConnection", super().acquire_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def release_connection(self, _conn: Any, **kwargs: Any) -> None:
        unpooled, self._unpooled_conn = self._unpooled_conn, None
        if unpooled is not None:
            with contextlib.suppress(Exception):
                unpooled.close()
            return
        super().release_connection(_conn, **kwargs)


class _LazyPymssqlMigrationTracker:
    """Non-data descriptor that imports ``PymssqlSyncMigrationTracker`` on first access."""

    __slots__ = ("_cached",)

    def __init__(self) -> None:
        self._cached: type[PymssqlSyncMigrationTracker] | None = None

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> "type[PymssqlSyncMigrationTracker]":
        cached = self._cached
        if cached is None:
            from sqlspec.adapters.pymssql.migrations import PymssqlSyncMigrationTracker

            cached = PymssqlSyncMigrationTracker
            self._cached = cached
        return cached


class PymssqlConfig(SyncDatabaseConfig[PymssqlConnection, PymssqlConnectionPool, PymssqlDriver]):
    """Configuration for pymssql synchronous connections."""

    __slots__ = ("_user_connection_hook",)

    driver_type: "ClassVar[type[PymssqlDriver]]" = PymssqlDriver
    connection_type: "ClassVar[type[PymssqlConnection]]" = cast("type[PymssqlConnection]", PymssqlConnection)
    migration_tracker_type: "ClassVar[type[PymssqlSyncMigrationTracker]]" = cast(
        "type[PymssqlSyncMigrationTracker]", _LazyPymssqlMigrationTracker()
    )
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls", "session_context"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PymssqlSessionContextStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PymssqlTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = True
    supports_native_parquet_import: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[PymssqlConnectionContext]]" = PymssqlConnectionContext
    _session_factory_class: "ClassVar[type[_PymssqlSessionConnectionHandler]]" = _PymssqlSessionConnectionHandler
    _session_context_class: "ClassVar[type[PymssqlSessionContext]]" = PymssqlSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "PymssqlPoolParams | dict[str, Any] | None" = None,
        connection_instance: "PymssqlConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PymssqlDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        connection_config = build_connection_config(connection_config or {})

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[PymssqlConnection], None] | None = features_dict.pop(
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

    def create_connection(self) -> "PymssqlConnection":
        """Open a standalone connection owned by the caller.

        The connection carries the same parameters and creation hook the pool
        applies, but it is not the pool's thread-local connection, so closing it
        leaves the pool usable.

        Returns:
            PymssqlConnection: A newly opened connection.
        """
        self._require_leased_tenant_connection()
        try:
            return self.provide_pool().new_connection()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "PymssqlConfig": PymssqlConfig,
            "PymssqlConnection": PymssqlConnection,
            "PymssqlConnectionContext": PymssqlConnectionContext,
            "PymssqlConnectionParams": PymssqlConnectionParams,
            "PymssqlConnectionPool": PymssqlConnectionPool,
            "PymssqlCursor": PymssqlCursor,
            "PymssqlDriver": PymssqlDriver,
            "PymssqlDriverFeatures": PymssqlDriverFeatures,
            "PymssqlExceptionHandler": PymssqlExceptionHandler,
            "PymssqlPoolParams": PymssqlPoolParams,
            "PymssqlRawCursor": PymssqlRawCursor,
            "PymssqlSessionContext": PymssqlSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return runtime hints for pymssql event channels."""
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        extra_overrides = overrides.get("extra")
        extra_map: Mapping[str, Any] | None = extra_overrides if isinstance(extra_overrides, Mapping) else None
        for canonical, alias in (("server", "host"), ("database", "db"), ("user", "username")):
            override_has_alias = alias in overrides or (extra_map is not None and alias in extra_map)
            override_has_canonical = canonical in overrides or (extra_map is not None and canonical in extra_map)
            if (override_has_alias and canonical not in overrides) or (
                override_has_canonical and canonical not in overrides and extra_map is not None
            ):
                config.pop(canonical, None)
        chosen_server = overrides.get("server")
        if chosen_server is None:
            chosen_server = overrides.get("host")
        if chosen_server is None and extra_map is not None:
            chosen_server = extra_map.get("server")
            if chosen_server is None:
                chosen_server = extra_map.get("host")
        has_port_override = "port" in overrides or (extra_map is not None and "port" in extra_map)
        if isinstance(chosen_server, str) and not has_port_override and _server_has_endpoint_qualifier(chosen_server):
            config.pop("port", None)
        return config

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return {"connection_config_overrides": {"server": spec_input}}
        if spec_input is True:
            if not str(self.connection_config.get("database") or "").strip():
                msg = "SQL Server read-only intent requires a target database"
                raise ImproperConfigurationError(msg)
            return {"connection_config_overrides": {"read_only": True}}
        return super()._build_replica_spec_overrides(spec_input)

    def _create_pool(self) -> "PymssqlConnectionPool":
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        try:
            return PymssqlConnectionPool(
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


def _server_has_endpoint_qualifier(server: str) -> bool:
    """Return True when ``server`` already includes a port, instance, or IPv6 literal."""
    cleaned = server.strip()
    return "\\" in cleaned or "," in cleaned or ":" in cleaned or cleaned.startswith("[")


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, PymssqlError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
