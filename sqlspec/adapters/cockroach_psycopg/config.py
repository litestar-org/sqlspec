"""CockroachDB configuration using psycopg."""

import inspect
import os
import re
import sysconfig
import threading
from collections.abc import Mapping
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast, overload

from sqlspec.adapters.cockroach_psycopg._typing import (
    CockroachAsyncConnection,
    CockroachPsycopgAsyncSessionContext,
    CockroachPsycopgSyncSessionContext,
    CockroachSyncConnection,
    cockroach_psycopg_module,
)
from sqlspec.adapters.cockroach_psycopg._typing import CockroachPsycopgAdaptersMap as AdaptersMap
from sqlspec.adapters.cockroach_psycopg._typing import CockroachPsycopgAsyncConnectionPool as AsyncConnectionPool
from sqlspec.adapters.cockroach_psycopg._typing import CockroachPsycopgConnectionPool as ConnectionPool
from sqlspec.adapters.cockroach_psycopg._typing import cockroach_psycopg_crdb as psycopg_crdb
from sqlspec.adapters.cockroach_psycopg._typing import cockroach_psycopg_set_json_dumps as set_json_dumps
from sqlspec.adapters.cockroach_psycopg._typing import cockroach_psycopg_set_json_loads as set_json_loads
from sqlspec.adapters.cockroach_psycopg.core import (
    DEFAULT_FOLLOWER_READ_STALENESS,
    CockroachPsycopgRetryConfig,
    apply_driver_features,
    build_connection_config,
    build_statement_config,
    create_mapped_exception,
    resolve_follower_read_options,
    validate_follower_read_staleness,
)
from sqlspec.adapters.cockroach_psycopg.driver import (
    CockroachPsycopgAsyncDriver,
    CockroachPsycopgAsyncExceptionHandler,
    CockroachPsycopgSyncDriver,
    CockroachPsycopgSyncExceptionHandler,
)
from sqlspec.adapters.cockroach_psycopg.tenant import (
    CockroachPsycopgAsyncRLSStrategy,
    CockroachPsycopgAsyncTenantLease,
    CockroachPsycopgSyncRLSStrategy,
    CockroachPsycopgSyncTenantLease,
    validate_cockroach_psycopg_tenant_config,
)
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import (
    ReadAsyncContext,
    ReadSelectionReceipt,
    ReadSyncContext,
    resolve_runtime_statement_config,
)
from sqlspec.core.tenant import AsyncTenantStrategy, SyncTenantStrategy, TenantStrategyShorthand, require_session_pooler
from sqlspec.driver import (
    AsyncPoolConnectionContext,
    AsyncPoolSessionFactory,
    SyncPoolConnectionContext,
    SyncPoolSessionFactory,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.concurrency import is_free_threaded
from sqlspec.utils.logging import get_logger
from sqlspec.utils.tenant import TenantContextPayload

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from types import TracebackType
    from uuid import UUID

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "CockroachPsycopgAsyncConfig",
    "CockroachPsycopgAsyncConnectionContext",
    "CockroachPsycopgConnectionConfig",
    "CockroachPsycopgDriverFeatures",
    "CockroachPsycopgPoolConfig",
    "CockroachPsycopgSyncConfig",
    "CockroachPsycopgSyncConnectionContext",
    "build_connection_config",
)

default_statement_config: Final = build_statement_config()
logger: Final = get_logger("sqlspec.adapters.cockroach_psycopg")
_ADAPTERS_INIT_LOCK: Final[threading.Lock] = threading.Lock()
_FREE_THREADED_LOG_LOCK: Final[threading.Lock] = threading.Lock()
_free_threaded_runtime_logged = False
_COCKROACH_PSYCOPG_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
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


class CockroachPsycopgConnectionConfig(TypedDict):
    """CockroachDB connection parameters."""

    conninfo: NotRequired[str]
    """CockroachDB libpq connection URI or keyword/value conninfo string."""
    host: NotRequired[str]
    """CockroachDB node or load-balancer hostname."""
    port: NotRequired[int | str]
    """CockroachDB SQL TCP port or comma-separated multi-host ports (defaults to ``26257``)."""
    target_session_attrs: NotRequired[Literal["any", "read-write", "read-only", "primary", "standby", "prefer-standby"]]
    """Required server role for multi-host libpq connections."""
    load_balance_hosts: NotRequired[Literal["disable", "random"]]
    """Host connection ordering policy across multi-host targets."""
    user: NotRequired[str]
    """CockroachDB SQL username."""
    password: NotRequired[str]
    """Password or JWT token for ``user``."""
    dbname: NotRequired[str]
    """Target CockroachDB database name."""
    connect_timeout: NotRequired[int]
    """Connection establishment timeout in seconds."""
    options: NotRequired[str]
    """Command-line startup session options sent to CockroachDB."""
    default_transaction_use_follower_reads: NotRequired[bool]
    """Enable bounded-staleness follower reads for read-only transactions."""
    results_buffer_size: NotRequired[int]
    """CockroachDB server result streaming buffer size in bytes."""
    statement_timeout: NotRequired[int]
    """Per-statement execution timeout in milliseconds."""
    idle_in_transaction_session_timeout: NotRequired[int]
    """Idle-in-transaction timeout in milliseconds before aborting open transactions."""
    application_name: NotRequired[str]
    """Application identifier visible in CockroachDB session diagnostics."""
    sslmode: NotRequired[str]
    """libpq TLS verification mode (such as ``require`` or ``verify-full``)."""
    sslcert: NotRequired[str]
    """Path to the client TLS certificate file."""
    sslkey: NotRequired[str]
    """Path to the client TLS private key file."""
    sslrootcert: NotRequired[str]
    """Path to the root CA certificate bundle."""
    autocommit: NotRequired[bool]
    """Enable Psycopg autocommit mode outside explicit transactions."""
    prepare_threshold: NotRequired[int | None]
    """Executions before Psycopg prepares a statement server-side, or ``None`` to disable."""
    row_factory: NotRequired["Callable[..., Any]"]
    """Custom Psycopg row factory applied to raw connections."""
    cursor_factory: NotRequired["type[Any]"]
    """Custom Psycopg cursor class used by raw connections."""
    context: NotRequired[Any]
    """Psycopg ``AdaptContext`` providing custom type adapters."""
    cluster: NotRequired[str]
    """CockroachDB Serverless / Cloud routing cluster identifier."""
    extra: NotRequired["dict[str, Any]"]
    """Additional libpq keyword parameters merged into ``connect``. Explicit options take precedence."""


class CockroachPsycopgPoolConfig(CockroachPsycopgConnectionConfig):
    """CockroachDB pool parameters."""

    min_size: NotRequired[int]
    """Minimum number of connections maintained in ``ConnectionPool`` / ``AsyncConnectionPool``."""
    max_size: NotRequired[int]
    """Maximum number of connections allowed in the pool."""
    name: NotRequired[str]
    """Diagnostic pool name used in logs and worker threads."""
    timeout: NotRequired[float]
    """Maximum wait time in seconds when acquiring a connection from the pool."""
    max_waiting: NotRequired[int]
    """Maximum queued callers waiting for an available connection (``0`` means unlimited)."""
    max_lifetime: NotRequired[float]
    """Maximum lifetime in seconds before a pooled connection is recycled."""
    max_idle: NotRequired[float]
    """Maximum idle time in seconds before shrinking connections above ``min_size``."""
    reconnect_timeout: NotRequired[float]
    """Duration in seconds the pool retries failed connection attempts before invoking ``reconnect_failed``."""
    reconnect_failed: NotRequired["Callable[..., Any]"]
    """Callback invoked when pool reconnection attempts exceed ``reconnect_timeout``."""
    num_workers: NotRequired[int]
    """Number of background maintenance worker threads/tasks managed by the pool."""
    configure: NotRequired["Callable[..., Any]"]
    """Callback invoked once on each newly created connection before entering the pool."""
    check: NotRequired["Callable[..., Any]"]
    """Health-check callback invoked before handing out a pooled connection."""
    reset: NotRequired["Callable[..., Any]"]
    """Callback invoked to clean connection state when returned to the pool."""
    open: NotRequired[bool | None]
    """Whether to open the pool immediately during construction."""
    close_returns: NotRequired[bool]
    """Make ``conn.close()`` return the connection to the pool instead of closing the socket."""
    kwargs: NotRequired["dict[str, Any]"]
    """Explicit connection keyword dictionary passed to ``psycopg.connect``."""


class _NativeStorageCSVOptions(TypedDict):
    """Explicit CSV conventions; no header or NULL marker is inferred."""

    nullas: NotRequired[str]
    nullif: NotRequired[str]
    skip: NotRequired[int]


class CockroachPsycopgDriverFeatures(TypedDict):
    """Driver feature flags for CockroachDB Psycopg retries, follower reads, and native storage."""

    tenant_strategy: NotRequired[SyncTenantStrategy | AsyncTenantStrategy | TenantStrategyShorthand | None]
    """Opt-in tenant strategy, or the ``"rls"`` shorthand, applied to every session and connection lease."""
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
    """Custom JSON serializer applied to statement parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer retained alongside ``json_serializer`` (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[..., Any]]"
    """Sync or async callback invoked with each raw Psycopg connection after internal setup."""
    reset_session_on_release: NotRequired[bool]
    """Run ``DISCARD ALL`` on each connection before it returns to the pool (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable durable queue-backed SQLSpec event channel support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` for CockroachDB table-backed polling)."""
    enable_free_threaded_pool_tuning: NotRequired[bool]
    """Scale unset sync pool ``max_size`` and ``num_workers`` for the host CPU count when running without the GIL (defaults to ``True``)."""


class CockroachPsycopgSyncConnectionContext(SyncPoolConnectionContext):
    """Context manager for Psycopg connections."""

    __slots__ = ()

    def __enter__(self) -> "CockroachSyncConnection":
        if self._tenant_lease is not None:
            return cast("CockroachSyncConnection", self._tenant_lease.acquire())
        try:
            self._ctx = self._config.provide_pool().connection()
            return cast("CockroachSyncConnection", self._ctx.__enter__())
        except cockroach_psycopg_module.Error as exc:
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


class _CockroachPsycopgSyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> "CockroachSyncConnection":
        if self._tenant_lease is not None:
            return cast("CockroachSyncConnection", self._tenant_lease.acquire())
        try:
            self._ctx = self._config.provide_pool().connection()
            return cast("CockroachSyncConnection", self._ctx.__enter__())
        except cockroach_psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    def release_connection(self, _conn: "CockroachSyncConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            self._tenant_lease.release(_conn, **kwargs)
        elif self._ctx is not None:
            try:
                self._ctx.__exit__(kwargs.get("exc_type"), kwargs.get("exc_val"), kwargs.get("exc_tb"))
            finally:
                self._ctx = None


class CockroachPsycopgSyncConfig(
    SyncDatabaseConfig[CockroachSyncConnection, ConnectionPool, CockroachPsycopgSyncDriver]
):
    """Configuration for CockroachDB synchronous connections using psycopg."""

    driver_type: "ClassVar[type[CockroachPsycopgSyncDriver]]" = CockroachPsycopgSyncDriver
    connection_type: "ClassVar[type[CockroachSyncConnection]]" = CockroachSyncConnection
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = CockroachPsycopgSyncRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = CockroachPsycopgSyncTenantLease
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
    _connection_context_class: "ClassVar[type[CockroachPsycopgSyncConnectionContext]]" = (
        CockroachPsycopgSyncConnectionContext
    )
    _session_factory_class: "ClassVar[type[_CockroachPsycopgSyncSessionConnectionHandler]]" = (
        _CockroachPsycopgSyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[CockroachPsycopgSyncSessionContext]]" = CockroachPsycopgSyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "CockroachPsycopgPoolConfig | dict[str, Any] | None" = None,
        connection_instance: "ConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "CockroachPsycopgDriverFeatures | dict[str, Any] | None" = None,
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
            require_session_pooler((driver_features or {}).get("pooler_mode"), type(self).__name__)
        connection_config = dict(connection_config or {})
        if driver_features is not None and driver_features.get("enable_follower_reads") is False:
            connection_config["default_transaction_use_follower_reads"] = False
        connection_config = build_connection_config(connection_config)
        statement_config = statement_config or default_statement_config
        _validate_driver_features(driver_features)
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        driver_features.setdefault("enable_native_storage", False)
        _validate_native_storage_options(driver_features)
        _validate_follower_read_features(driver_features)
        _validate_native_storage_autocommit(connection_config, driver_features)
        driver_features.setdefault("enable_auto_retry", True)
        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[CockroachSyncConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        self._user_configure: Callable[[CockroachSyncConnection], Any] | None = connection_config.get("configure")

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
        strategy = self.driver_features.get("tenant_strategy")
        if strategy is not None:
            self.driver_features["pooler_mode"] = validate_cockroach_psycopg_tenant_config(
                self.driver_features, self.connection_config, connection_instance, type(self).__name__
            )

    def create_connection(self) -> "CockroachSyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            A connection that is not bound to the pool and can be closed directly.
        """
        self._require_leased_tenant_connection()
        conninfo, connection_kwargs = _standalone_connection_kwargs(dict(self.connection_config))
        connection = psycopg_crdb.CrdbConnection.connect(conninfo, **connection_kwargs)
        try:
            self._configure_connection(connection)
        except BaseException:
            with suppress(Exception):
                connection.close()
            raise
        return connection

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
    ) -> "CockroachPsycopgSyncSessionContext": ...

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
    ) -> "AbstractContextManager[CockroachPsycopgSyncDriver]": ...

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
    ) -> "CockroachPsycopgSyncSessionContext | AbstractContextManager[CockroachPsycopgSyncDriver]":
        if bypass_tenant and tenant is not None:
            msg = "provide_session() cannot combine tenant with bypass_tenant=True"
            raise ImproperConfigurationError(msg)
        target_tenant = TenantContextPayload.bypass() if bypass_tenant else tenant
        if target_tenant is not None:
            return self._provide_sync_tenant_session(
                target_tenant,
                *args,
                statement_config=statement_config,
                follower_reads=follower_reads,
                staleness=staleness,
                read_only_session=read_only_session,
                **kwargs,
            )
        handler = _CockroachPsycopgSyncSessionConnectionHandler(self)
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

        return CockroachPsycopgSyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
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
    ) -> "AbstractContextManager[CockroachPsycopgSyncDriver]":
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
        return ReadSyncContext(self._primary_read_sync(context, receipt), receipt)

    def provide_replica_connection(
        self, *args: Any, replica_group: str | None = None, **kwargs: Any
    ) -> "AbstractContextManager[Any]":
        """Provide a native connection inside a read-only transaction."""
        context = self.provide_replica_session(*args, replica_group=replica_group, **kwargs)
        return ReadSyncContext(self._replica_connection(context), cast("Any", context)._selection_receipt)

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "CockroachPsycopgConnectionConfig": CockroachPsycopgConnectionConfig,
            "CockroachPsycopgConnectionPool": ConnectionPool,
            "CockroachPsycopgDriverFeatures": CockroachPsycopgDriverFeatures,
            "CockroachPsycopgPoolConfig": CockroachPsycopgPoolConfig,
            "CockroachPsycopgRetryConfig": CockroachPsycopgRetryConfig,
            "CockroachPsycopgSyncConfig": CockroachPsycopgSyncConfig,
            "CockroachPsycopgSyncConnectionContext": CockroachPsycopgSyncConnectionContext,
            "CockroachPsycopgSyncDriver": CockroachPsycopgSyncDriver,
            "CockroachPsycopgSyncExceptionHandler": CockroachPsycopgSyncExceptionHandler,
            "CockroachPsycopgSyncSessionContext": CockroachPsycopgSyncSessionContext,
            "CockroachSyncConnection": CockroachSyncConnection,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        return _normalize_derived_connection_config(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return _parse_replica_shorthand(spec_input)
        return super()._build_replica_spec_overrides(spec_input)

    @contextmanager
    def _replica_connection(
        self, context: "AbstractContextManager[CockroachPsycopgSyncDriver]"
    ) -> "Generator[Any, None, None]":
        with context as session:
            session.begin()
            failed = False
            try:
                yield session.connection
            except BaseException:
                failed = True
                raise
            finally:
                if failed:
                    with suppress(Exception):
                        session.rollback()
                else:
                    session.rollback()

    def _create_pool(self) -> "ConnectionPool":
        all_config = dict(self.connection_config)
        all_config.pop("configure", None)

        pool_parameters = {
            "min_size": all_config.pop("min_size", 4),
            "max_size": all_config.pop("max_size", None),
            "name": all_config.pop("name", None),
            "timeout": all_config.pop("timeout", 30.0),
            "max_waiting": all_config.pop("max_waiting", 0),
            "max_lifetime": all_config.pop("max_lifetime", 3600.0),
            "max_idle": all_config.pop("max_idle", 600.0),
            "reconnect_timeout": all_config.pop("reconnect_timeout", 300.0),
            "reconnect_failed": all_config.pop("reconnect_failed", None),
            "num_workers": all_config.pop("num_workers", 3),
            "check": all_config.pop("check", None),
            "reset": all_config.pop("reset", None),
            "open": all_config.pop("open", True),
            "close_returns": all_config.pop("close_returns", False),
        }

        if self.driver_features.get("reset_session_on_release", False):
            pool_parameters["reset"] = _build_session_reset(pool_parameters.get("reset"))
        pool_parameters["configure"] = self._configure_connection
        pool_parameters = {k: v for k, v in pool_parameters.items() if v is not None}
        _log_free_threaded_runtime_once()
        _apply_free_threaded_pool_defaults(pool_parameters, self.connection_config, self.driver_features)

        conninfo = all_config.pop("conninfo", None)
        all_config = _merge_cockroach_connect_kwargs(all_config)
        all_config.pop("connection_class", None)
        _apply_cluster_option(all_config)
        _fold_cockroach_session_options(all_config)
        try:
            return ConnectionPool(
                conninfo or "", kwargs=all_config, connection_class=psycopg_crdb.CrdbConnection, **pool_parameters
            )
        except cockroach_psycopg_module.Error as exc:
            raise create_mapped_exception(exc) from exc

    def _configure_connection(self, conn: "CockroachSyncConnection") -> None:
        autocommit_setting = self.connection_config.get("autocommit")
        if autocommit_setting is not None:
            conn.autocommit = autocommit_setting

        serializer = self.driver_features.get("json_serializer")
        deserializer = self.driver_features.get("json_deserializer")
        if serializer is not None or deserializer is not None:
            _configure_json_adapters(conn, serializer, deserializer)

        if self._user_connection_hook is not None:
            self._user_connection_hook(conn)

        if self._user_configure is not None:
            result = self._user_configure(conn)
            if inspect.isawaitable(result):
                msg = "Async configure callback cannot be used with CockroachPsycopgSyncConfig"
                raise ImproperConfigurationError(msg)

    def _close_pool(self) -> None:
        if not self.connection_instance:
            return
        try:
            self.connection_instance.close()
        finally:
            self.connection_instance = None


class CockroachPsycopgAsyncConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for Psycopg connections."""

    __slots__ = ("_ctx",)

    def __init__(self, config: "CockroachPsycopgAsyncConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def __aenter__(self) -> "CockroachAsyncConnection":
        if self._tenant_lease is not None:
            return cast("CockroachAsyncConnection", await self._tenant_lease.acquire())
        try:
            pool = await self._config.provide_pool()
            self._ctx = pool.connection()
            return cast("CockroachAsyncConnection", await self._ctx.__aenter__())
        except cockroach_psycopg_module.Error as exc:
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


class _CockroachPsycopgAsyncSessionConnectionHandler(AsyncPoolSessionFactory):
    __slots__ = ("_ctx",)

    def __init__(self, config: "CockroachPsycopgAsyncConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def acquire_connection(self) -> "CockroachAsyncConnection":
        if self._tenant_lease is not None:
            return cast("CockroachAsyncConnection", await self._tenant_lease.acquire())
        try:
            pool = await self._config.provide_pool()
            self._ctx = pool.connection()
            return cast("CockroachAsyncConnection", await self._ctx.__aenter__())
        except cockroach_psycopg_module.Error as exc:
            self._ctx = None
            raise create_mapped_exception(exc) from exc

    async def release_connection(self, _conn: "CockroachAsyncConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            await self._tenant_lease.release(_conn, **kwargs)
        elif self._ctx is not None:
            try:
                await self._ctx.__aexit__(kwargs.get("exc_type"), kwargs.get("exc_val"), kwargs.get("exc_tb"))
            finally:
                self._ctx = None


class CockroachPsycopgAsyncConfig(
    AsyncDatabaseConfig[CockroachAsyncConnection, AsyncConnectionPool, CockroachPsycopgAsyncDriver]
):
    """Configuration for CockroachDB async connections using psycopg."""

    driver_type: "ClassVar[type[CockroachPsycopgAsyncDriver]]" = CockroachPsycopgAsyncDriver
    connection_type: "ClassVar[type[CockroachAsyncConnection]]" = CockroachAsyncConnection
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = CockroachPsycopgAsyncRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = CockroachPsycopgAsyncTenantLease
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
    _connection_context_class: "ClassVar[type[CockroachPsycopgAsyncConnectionContext]]" = (
        CockroachPsycopgAsyncConnectionContext
    )
    _session_factory_class: "ClassVar[type[_CockroachPsycopgAsyncSessionConnectionHandler]]" = (
        _CockroachPsycopgAsyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[CockroachPsycopgAsyncSessionContext]]" = CockroachPsycopgAsyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "CockroachPsycopgPoolConfig | dict[str, Any] | None" = None,
        connection_instance: "AsyncConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "CockroachPsycopgDriverFeatures | dict[str, Any] | None" = None,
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
            require_session_pooler((driver_features or {}).get("pooler_mode"), type(self).__name__)
        connection_config = dict(connection_config or {})
        if driver_features is not None and driver_features.get("enable_follower_reads") is False:
            connection_config["default_transaction_use_follower_reads"] = False
        connection_config = build_connection_config(connection_config)
        statement_config = statement_config or default_statement_config
        _validate_driver_features(driver_features)
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        driver_features.setdefault("enable_native_storage", False)
        _validate_native_storage_options(driver_features)
        _validate_follower_read_features(driver_features)
        _validate_native_storage_autocommit(connection_config, driver_features)
        driver_features.setdefault("enable_auto_retry", True)
        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[CockroachAsyncConnection], Awaitable[None]] | None = features_dict.pop(
            "on_connection_create", None
        )
        self._user_configure: Callable[[CockroachAsyncConnection], Any] | None = connection_config.get("configure")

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
        strategy = self.driver_features.get("tenant_strategy")
        if strategy is not None:
            self.driver_features["pooler_mode"] = validate_cockroach_psycopg_tenant_config(
                self.driver_features, self.connection_config, connection_instance, type(self).__name__
            )

    async def create_connection(self) -> "CockroachAsyncConnection":
        """Open a standalone connection owned by the caller.

        Returns:
            A connection that is not bound to the pool and can be closed directly.
        """
        self._require_leased_tenant_connection()
        conninfo, connection_kwargs = _standalone_connection_kwargs(dict(self.connection_config))
        connection = await psycopg_crdb.AsyncCrdbConnection.connect(conninfo, **connection_kwargs)
        try:
            await self._configure_async_connection(connection)
        except BaseException:
            with suppress(Exception):
                await connection.close()
            raise
        return connection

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
    ) -> "CockroachPsycopgAsyncSessionContext": ...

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
    ) -> "AbstractAsyncContextManager[CockroachPsycopgAsyncDriver]": ...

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
    ) -> "CockroachPsycopgAsyncSessionContext | AbstractAsyncContextManager[CockroachPsycopgAsyncDriver]":
        if bypass_tenant and tenant is not None:
            msg = "provide_session() cannot combine tenant with bypass_tenant=True"
            raise ImproperConfigurationError(msg)
        target_tenant = TenantContextPayload.bypass() if bypass_tenant else tenant
        if target_tenant is not None:
            return self._provide_async_tenant_session(
                target_tenant,
                *args,
                statement_config=statement_config,
                follower_reads=follower_reads,
                staleness=staleness,
                read_only_session=read_only_session,
                **kwargs,
            )
        handler = _CockroachPsycopgAsyncSessionConnectionHandler(self)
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

        return CockroachPsycopgAsyncSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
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
    ) -> "AbstractAsyncContextManager[CockroachPsycopgAsyncDriver]":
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
            "CockroachAsyncConnection": CockroachAsyncConnection,
            "CockroachPsycopgAsyncConfig": CockroachPsycopgAsyncConfig,
            "CockroachPsycopgAsyncConnectionContext": CockroachPsycopgAsyncConnectionContext,
            "CockroachPsycopgAsyncConnectionPool": AsyncConnectionPool,
            "CockroachPsycopgAsyncDriver": CockroachPsycopgAsyncDriver,
            "CockroachPsycopgAsyncExceptionHandler": CockroachPsycopgAsyncExceptionHandler,
            "CockroachPsycopgAsyncSessionContext": CockroachPsycopgAsyncSessionContext,
            "CockroachPsycopgConnectionConfig": CockroachPsycopgConnectionConfig,
            "CockroachPsycopgDriverFeatures": CockroachPsycopgDriverFeatures,
            "CockroachPsycopgPoolConfig": CockroachPsycopgPoolConfig,
            "CockroachPsycopgRetryConfig": CockroachPsycopgRetryConfig,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def _default_runtime_statement_config(self) -> "StatementConfig":
        return resolve_runtime_statement_config(None, self.statement_config, default_statement_config)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        return _normalize_derived_connection_config(config, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            return _parse_replica_shorthand(spec_input)
        return super()._build_replica_spec_overrides(spec_input)

    @asynccontextmanager
    async def _replica_connection(
        self, context: "AbstractAsyncContextManager[CockroachPsycopgAsyncDriver]"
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

    async def _create_pool(self) -> "AsyncConnectionPool":
        all_config = dict(self.connection_config)
        all_config.pop("configure", None)

        pool_parameters = {
            "min_size": all_config.pop("min_size", 4),
            "max_size": all_config.pop("max_size", None),
            "name": all_config.pop("name", None),
            "timeout": all_config.pop("timeout", 30.0),
            "max_waiting": all_config.pop("max_waiting", 0),
            "max_lifetime": all_config.pop("max_lifetime", 3600.0),
            "max_idle": all_config.pop("max_idle", 600.0),
            "reconnect_timeout": all_config.pop("reconnect_timeout", 300.0),
            "reconnect_failed": all_config.pop("reconnect_failed", None),
            "num_workers": all_config.pop("num_workers", 3),
            "check": all_config.pop("check", None),
            "reset": all_config.pop("reset", None),
            "close_returns": all_config.pop("close_returns", False),
        }
        open_pool = all_config.pop("open", True)
        pool_parameters["open"] = False

        if self.driver_features.get("reset_session_on_release", False):
            pool_parameters["reset"] = _build_async_session_reset(pool_parameters.get("reset"))
        _log_free_threaded_runtime_once()
        pool_parameters["configure"] = self._configure_async_connection
        pool_parameters = {k: v for k, v in pool_parameters.items() if v is not None}

        conninfo = all_config.pop("conninfo", None)
        all_config = _merge_cockroach_connect_kwargs(all_config)
        all_config.pop("connection_class", None)
        _apply_cluster_option(all_config)
        _fold_cockroach_session_options(all_config)
        try:
            pool = AsyncConnectionPool(
                conninfo or "", kwargs=all_config, connection_class=psycopg_crdb.AsyncCrdbConnection, **pool_parameters
            )

            if open_pool is not False:
                await pool.open()
        except cockroach_psycopg_module.Error as exc:
            raise create_mapped_exception(exc) from exc
        return cast("AsyncConnectionPool", pool)

    async def _configure_async_connection(self, conn: "CockroachAsyncConnection") -> None:
        autocommit_setting = self.connection_config.get("autocommit")
        if autocommit_setting is not None:
            await conn.set_autocommit(autocommit_setting)

        serializer = self.driver_features.get("json_serializer")
        deserializer = self.driver_features.get("json_deserializer")
        if serializer is not None or deserializer is not None:
            _configure_json_adapters(conn, serializer, deserializer)

        if self._user_connection_hook is not None:
            await self._user_connection_hook(conn)

        if self._user_configure is not None:
            result = self._user_configure(conn)
            if inspect.isawaitable(result):
                await result

    async def _close_pool(self) -> None:
        if not self.connection_instance:
            return
        try:
            await self.connection_instance.close()
        finally:
            self.connection_instance = None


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


_POOL_ONLY_CONFIG_KEYS: Final[frozenset[str]] = frozenset({
    "check",
    "close_returns",
    "configure",
    "connection_class",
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
_MANAGED_OPTIONS_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?<!\S)(?:-c\s*|--)(default_transaction_use_follower_reads|results_buffer_size|statement_timeout|idle_in_transaction_session_timeout)=([^\s]+)"
)


def _merge_cockroach_connect_kwargs(all_config: "dict[str, Any]") -> "dict[str, Any]":
    """Merge ``kwargs`` beneath explicit top-level connection parameters."""
    raw_kwargs = all_config.pop("kwargs", None)
    merged: dict[str, Any] = dict(raw_kwargs) if isinstance(raw_kwargs, Mapping) else {}
    merged.update(all_config)
    return merged


def _standalone_connection_kwargs(connection_config: "dict[str, Any]") -> "tuple[str, dict[str, Any]]":
    """Split a pooled connection config into conninfo plus connect keyword arguments.

    Args:
        connection_config: The adapter's normalized connection configuration.

    Returns:
        The conninfo string and the keyword arguments accepted by ``connect``.
    """
    all_config = {k: v for k, v in connection_config.items() if k not in _POOL_ONLY_CONFIG_KEYS}
    conninfo = all_config.pop("conninfo", "")
    all_config = _merge_cockroach_connect_kwargs(all_config)
    for key in _POOL_ONLY_CONFIG_KEYS:
        all_config.pop(key, None)
    _apply_cluster_option(all_config)
    _fold_cockroach_session_options(all_config)
    return str(conninfo or ""), all_config


_CLUSTER_NAME_PATTERN: Final["re.Pattern[str]"] = re.compile(r"[A-Za-z0-9._-]+")


def _apply_cluster_option(connection_kwargs: "dict[str, Any]") -> None:
    """Fold a CockroachDB Cloud cluster name into the libpq options string.

    ``cluster`` is not a libpq connection parameter; multi-tenant routing is
    expressed through ``options=--cluster=<name>``.

    Raises:
        ImproperConfigurationError: If ``cluster`` is not a string or carries
            characters outside the permitted cluster-name pattern.
    """
    cluster = connection_kwargs.pop("cluster", None)
    if cluster is None:
        return
    if not isinstance(cluster, str):
        msg = "cluster must be a string"
        raise ImproperConfigurationError(msg)
    if not cluster:
        return
    if _CLUSTER_NAME_PATTERN.fullmatch(cluster) is None:
        msg = (
            f"CockroachDB cluster name {cluster!r} may contain only letters, digits, hyphens, underscores, and periods."
        )
        raise ImproperConfigurationError(msg)
    routing = f"--cluster={cluster}"
    existing = connection_kwargs.get("options")
    filtered_tokens: list[str] = []
    skip_next = False
    for option_arg in existing.split() if isinstance(existing, str) else ():
        if skip_next:
            skip_next = False
            continue
        if option_arg == "--cluster":
            skip_next = True
            continue
        if option_arg.startswith("--cluster="):
            continue
        filtered_tokens.append(option_arg)
    filtered_tokens.append(routing)
    connection_kwargs["options"] = " ".join(filtered_tokens)


def _fold_cockroach_session_options(connection_kwargs: "dict[str, Any]") -> None:
    """Fold CockroachDB-specific kwargs into libpq ``options`` without overriding existing options."""
    managed_keys = (
        "default_transaction_use_follower_reads",
        "results_buffer_size",
        "statement_timeout",
        "idle_in_transaction_session_timeout",
    )
    if not any(key in connection_kwargs for key in managed_keys):
        return
    managed: dict[str, str] = {}
    existing = str(connection_kwargs.get("options") or "")
    for match in _MANAGED_OPTIONS_PATTERN.finditer(existing):
        managed[match.group(1)] = match.group(2)
    remaining = _MANAGED_OPTIONS_PATTERN.sub("", existing).strip()
    if "default_transaction_use_follower_reads" in connection_kwargs:
        value = connection_kwargs.pop("default_transaction_use_follower_reads")
        if value is not None:
            if not isinstance(value, bool):
                msg = "default_transaction_use_follower_reads must be a boolean"
                raise ImproperConfigurationError(msg)
            managed.setdefault("default_transaction_use_follower_reads", "on" if value else "off")
    for key in ("results_buffer_size", "statement_timeout", "idle_in_transaction_session_timeout"):
        if key not in connection_kwargs:
            continue
        value = connection_kwargs.pop(key)
        if value is None:
            continue
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            msg = f"{key} must be a non-negative integer"
            raise ImproperConfigurationError(msg)
        managed.setdefault(key, str(value))
    if existing or managed:
        option_parts: list[str] = []
        if remaining:
            option_parts.append(remaining)
        for key, value in managed.items():
            option_parts.append(f"-c {key}={value}")
        connection_kwargs["options"] = " ".join(option_parts)


def _validate_driver_features(driver_features: "CockroachPsycopgDriverFeatures | dict[str, Any] | None") -> None:
    if driver_features and "prefer_uuid_keys" in driver_features:
        msg = "CockroachDB psycopg driver_features no longer supports unused 'prefer_uuid_keys'."
        raise ImproperConfigurationError(msg)


def _validate_native_storage_autocommit(connection_config: "dict[str, Any]", driver_features: "dict[str, Any]") -> None:
    if not driver_features.get("enable_native_storage"):
        return
    autocommit = connection_config.get("autocommit")
    if autocommit is None:
        autocommit = (connection_config.get("kwargs") or {}).get("autocommit")
    if autocommit is not True:
        msg = "enable_native_storage requires connection_config autocommit=True."
        raise ImproperConfigurationError(msg)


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


def _configure_json_adapters(
    conn: Any, serializer: "Callable[[Any], str] | None", deserializer: "Callable[[str | bytes], Any] | None"
) -> None:
    """Register JSON codecs on a connection, serializing first-time global map cloning without the GIL."""
    with _ADAPTERS_INIT_LOCK if is_free_threaded() else nullcontext():
        if isinstance(getattr(conn, "adapters", None), AdaptersMap):
            if serializer is not None:
                set_json_dumps(serializer, conn)
            if deserializer is not None:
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
    version = getattr(cockroach_psycopg_module, "__version__", "unknown")
    pq_impl = getattr(getattr(cockroach_psycopg_module, "pq", None), "__impl__", "unknown")
    if is_free_threaded():
        if pq_impl == "python":
            logger.debug(
                "Psycopg %s is using the pure-Python pq backend on free-threaded Python; "
                "install psycopg[binary]>=3.4.0 or psycopg[c]>=3.4.0 for the native free-threaded backend.",
                version,
            )
    else:
        logger.warning("Free-threaded Python build has the GIL enabled (psycopg %s, pq=%s).", version, pq_impl)


def _strip_endpoint_identity(config: "dict[str, Any]") -> None:
    """Remove inherited endpoint identity fields from config and nested kwargs."""
    for key in _COCKROACH_PSYCOPG_ENDPOINT_IDENTITY_KEYS:
        config.pop(key, None)
    nested_kwargs = config.get("kwargs")
    if isinstance(nested_kwargs, dict):
        cleaned = dict(nested_kwargs)
        for key in _COCKROACH_PSYCOPG_ENDPOINT_IDENTITY_KEYS:
            cleaned.pop(key, None)
        if cleaned:
            config["kwargs"] = cleaned
        else:
            config.pop("kwargs", None)


def _resolve_alias_override(
    config: "dict[str, Any]",
    overrides: Mapping[str, Any],
    extra_map: Mapping[str, Any],
    target: str,
    aliases: "tuple[str, ...]",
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


def _normalize_derived_connection_config(config: "dict[str, Any]", overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize derived CockroachDB connection overrides without stale endpoint leakage."""
    extra_override = overrides.get("extra")
    extra_map: Mapping[str, Any] = extra_override if isinstance(extra_override, Mapping) else {}
    effective_overrides: dict[str, Any] = dict(extra_map)
    for key, value in overrides.items():
        if key == "extra":
            continue
        if value is not None or key not in effective_overrides:
            effective_overrides[key] = value
    aliases = ("conninfo", "dsn", "url", "connection_string")
    explicit_top_dsn = next((overrides[key] for key in aliases if overrides.get(key) is not None), None)
    explicit_dsn = next((effective_overrides[key] for key in aliases if effective_overrides.get(key) is not None), None)
    endpoint_extra_map: Mapping[str, Any] = {} if explicit_top_dsn is not None else extra_map
    if explicit_dsn is not None:
        _strip_endpoint_identity(config)
        for key, value in overrides.items():
            if key in _COCKROACH_PSYCOPG_ENDPOINT_IDENTITY_KEYS and key not in aliases:
                config[key] = value
        config["conninfo"] = explicit_dsn
        if explicit_top_dsn is not None and extra_map:
            cleaned_extra = {k: v for k, v in extra_map.items() if k not in _COCKROACH_PSYCOPG_ENDPOINT_IDENTITY_KEYS}
            if cleaned_extra:
                config["extra"] = cleaned_extra
            else:
                config.pop("extra", None)
    elif "kwargs" not in overrides and isinstance(config.get("kwargs"), dict):
        cleaned_kwargs = dict(config["kwargs"])
        for key in effective_overrides:
            if key != "kwargs":
                cleaned_kwargs.pop(key, None)
        if "dbname" in effective_overrides or "database" in effective_overrides or "db" in effective_overrides:
            for key in ("dbname", "database", "db"):
                cleaned_kwargs.pop(key, None)
        if "user" in effective_overrides or "username" in effective_overrides:
            cleaned_kwargs.pop("user", None)
            cleaned_kwargs.pop("username", None)
        if cleaned_kwargs:
            config["kwargs"] = cleaned_kwargs
        else:
            config.pop("kwargs", None)
    _resolve_alias_override(config, overrides, endpoint_extra_map, "dbname", ("dbname", "database", "db"))
    _resolve_alias_override(config, overrides, endpoint_extra_map, "user", ("user", "username"))
    return config


def _parse_replica_shorthand(spec_input: str) -> dict[str, Any]:
    """Map string replica shorthand to conninfo or host overrides."""
    endpoint = spec_input.strip()
    if not endpoint:
        msg = "CockroachDB replica endpoint must not be empty"
        raise ImproperConfigurationError(msg)
    key = "conninfo" if ("://" in endpoint or "=" in endpoint) else "host"
    return {"connection_config_overrides": {key: endpoint}}
