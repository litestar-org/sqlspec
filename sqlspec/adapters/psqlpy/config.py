"""Psqlpy database configuration."""

import asyncio
import contextlib
import inspect
import re
import sys
import weakref
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qsl, unquote, urlsplit

from mypy_extensions import mypyc_attr

from sqlspec.adapters.psqlpy._typing import (
    ConnRecyclingMethod,
    LoadBalanceHosts,
    PsqlpyConnection,
    PsqlpyCursor,
    PsqlpyError,
    PsqlpySessionContext,
    SslMode,
    TargetSessionAttrs,
)
from sqlspec.adapters.psqlpy._typing import PsqlpyConnectionPool as ConnectionPool
from sqlspec.adapters.psqlpy.core import (
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
)
from sqlspec.adapters.psqlpy.driver import PsqlpyDriver, PsqlpyExceptionHandler
from sqlspec.adapters.psqlpy.tenant import PsqlpyRLSStrategy, PsqlpyTenantLease
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
    resolve_runtime_statement_config,
)
from sqlspec.core.tenant import require_session_pooler
from sqlspec.driver import AsyncPoolConnectionContext, AsyncPoolSessionFactory
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError, with_cause
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.config_tools import normalize_connection_config

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from types import TracebackType

    from sqlspec.core import StatementConfig
    from sqlspec.core.tenant import AsyncTenantStrategy, TenantStrategyShorthand

__all__ = ("PsqlpyConfig", "PsqlpyConnectionParams", "PsqlpyCursor", "PsqlpyDriverFeatures", "PsqlpyPoolParams")

_MAX_INITIALIZED_CONNECTION_IDS: Final[int] = 4096
_RUNTIME_FEATURE_KEYS: Final[frozenset[str]] = frozenset({
    "_statement_cache_holder",
    "active_extensions",
    "storage_capabilities",
})
_PSQLPY_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
    "dsn",
    "conninfo",
    "url",
    "connection_string",
    "host",
    "hosts",
    "port",
    "ports",
    "username",
    "user",
    "password",
    "db_name",
    "database",
    "dbname",
    "db",
    "target_session_attrs",
    "load_balance_hosts",
)


class PsqlpyConnectionParams(TypedDict):
    """Psqlpy connection parameters."""

    dsn: NotRequired[str]
    """PostgreSQL connection URI (``postgresql://user:pass@host:port/db``). When set, ``psqlpy`` ignores ``username``, ``password``, ``host``, ``hosts``, ``port``, ``ports``, ``db_name``, and ``target_session_attrs``."""
    username: NotRequired[str]
    """PostgreSQL role name used for authentication."""
    password: NotRequired[str]
    """Password for ``username``."""
    auth_token_provider: NotRequired["Callable[[], str] | Callable[[], Awaitable[str]]"]
    """Callable or async callable invoked once per ``_create_pool()`` to supply the pool password."""
    db_name: NotRequired[str]
    """Target PostgreSQL database name."""
    host: NotRequired[str]
    """Database server hostname or IP address."""
    port: NotRequired[int]
    """Database server TCP port (defaults to ``5432``)."""
    connect_timeout_sec: NotRequired[int]
    """Whole-second component of the TCP connection establishment timeout."""
    connect_timeout_nanosec: NotRequired[int]
    """Sub-second nanosecond component of the connection establishment timeout."""
    tcp_user_timeout_sec: NotRequired[int]
    """Whole-second TCP unacknowledged transmission timeout."""
    tcp_user_timeout_nanosec: NotRequired[int]
    """Sub-second nanosecond component of the TCP user timeout."""
    keepalives: NotRequired[bool]
    """Enable TCP keepalive probes on client sockets."""
    keepalives_idle_sec: NotRequired[int]
    """Idle duration in seconds before sending the first TCP keepalive probe."""
    keepalives_idle_nanosec: NotRequired[int]
    """Nanosecond component of the TCP keepalive idle interval."""
    keepalives_interval_sec: NotRequired[int]
    """Interval in seconds between consecutive unacknowledged TCP keepalive probes."""
    keepalives_interval_nanosec: NotRequired[int]
    """Nanosecond component of the TCP keepalive probe interval."""
    keepalives_retries: NotRequired[int]
    """Maximum unacknowledged TCP keepalive probes before dropping the connection."""
    ssl_mode: NotRequired[
        Literal["disable", "allow", "prefer", "require", "verify-ca", "verify_ca", "verify-full", "verify_full"]
        | SslMode
    ]
    """TLS negotiation policy (``disable``, ``allow``, ``prefer``, ``require``, ``verify-ca``, or ``verify-full``) or ``SslMode``."""
    ca_file: NotRequired[str]
    """Path to a PEM root CA bundle used to verify server certificates."""
    target_session_attrs: NotRequired[
        Literal["any", "read-write", "read-only", "primary", "standby"] | TargetSessionAttrs
    ]
    """Required server session state for multi-host routing (``any``, ``read-write``/``primary``, or ``read-only``/``standby``)."""
    options: NotRequired[str]
    """Command-line startup GUC options sent to the PostgreSQL backend."""
    application_name: NotRequired[str]
    """Application identifier reported in ``pg_stat_activity``."""
    load_balance_hosts: NotRequired[Literal["disable", "random"] | LoadBalanceHosts]
    """Host ordering policy across multi-host configurations (``disable`` or ``random``)."""


class PsqlpyPoolParams(PsqlpyConnectionParams):
    """Psqlpy pool parameters."""

    hosts: NotRequired[list[str]]
    """Ordered list of PostgreSQL hostnames for multi-host failover or load balancing."""
    ports: NotRequired[list[int]]
    """Port numbers corresponding to ``hosts``."""
    conn_recycling_method: NotRequired[Literal["clean", "fast", "verified"] | ConnRecyclingMethod]
    """Pool connection reset strategy (``clean``, ``fast``, or ``verified``) or ``ConnRecyclingMethod``."""
    max_db_pool_size: NotRequired[int]
    """Maximum number of concurrent connections held by ``psqlpy.ConnectionPool`` (must be ``>= 2``)."""
    configure: NotRequired["Callable[..., Any]"]
    """Optional pool connection configuration callback."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword options passed directly to ``psqlpy.ConnectionPool``. Explicit options take precedence."""


class PsqlpyDriverFeatures(TypedDict):
    """Optional driver feature flags, extension detection, and pooler settings for Psqlpy."""

    tenant_strategy: NotRequired["AsyncTenantStrategy | TenantStrategyShorthand | None"]
    """Opt-in tenant strategy, or the ``"rls"`` shorthand, applied to every session and connection lease."""
    enable_cast_detection: NotRequired[bool]
    """Use SQL type casts in statements to coerce JSON, UUID, and temporal bind values (defaults to ``True``)."""
    enable_pgvector: NotRequired[bool]
    """Detect the PostgreSQL ``vector`` extension and promote the dialect to ``pgvector``."""
    enable_paradedb: NotRequired[bool]
    """Detect ``pg_search`` and promote the dialect to ``paradedb`` (defaults to ``True``)."""
    enable_pg_textsearch: NotRequired[bool]
    """Detect ``pg_textsearch`` and promote the dialect for BM25 ``<@>`` ranking (defaults to ``True``)."""
    enable_alloydb_columnar: NotRequired[bool]
    """Enable ``google_columnar_engine.enable_columnar_scan=on`` at session startup or per transaction."""
    pooler_mode: NotRequired[Literal["session", "transaction", "statement", "auto"] | None]
    """External pooler compatibility mode; executes queries with ``prepared=False`` when not ``session``."""
    direct_dsn: NotRequired["str | Mapping[str, Any] | None"]
    """Direct PostgreSQL DSN or connection mapping bypassing the pooler for migrations and ``LISTEN/NOTIFY``."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to statement parameter conversion (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer retained alongside ``json_serializer`` (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[PsqlpyConnection], Awaitable[None]]]"
    """Async callback invoked once per physical ``psqlpy`` connection acquired from the pool."""
    reset_session_on_release: NotRequired[bool]
    """Clear cursors, session authorization, settings, listeners, session-level locks, plans, temp objects, and sequences when a connection is released (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel pub/sub support (defaults to ``True`` when ``events`` is configured)."""
    enable_pgcopy_binary: NotRequired[bool]
    """Enable binary wire format for PostgreSQL COPY operations."""
    events_backend: NotRequired[Literal["notify", "notify_queue", "poll_queue"]]
    """Event transport backend (``notify`` for LISTEN/NOTIFY, ``notify_queue``, or ``poll_queue``)."""


class _PsqlpySessionFactory(AsyncPoolSessionFactory):
    __slots__ = ("_ctx",)

    def __init__(self, config: "PsqlpyConfig") -> None:
        super().__init__(config)
        self._ctx: Any | None = None

    async def acquire_connection(self) -> "PsqlpyConnection":
        if self._tenant_lease is not None:
            return cast("PsqlpyConnection", await self._tenant_lease.acquire())
        try:
            pool = self._config.connection_instance
            if pool is None:
                pool = await self._config.create_pool()
                self._config.connection_instance = pool
            ctx = pool.acquire()
            self._ctx = ctx
            try:
                connection = cast("PsqlpyConnection", await ctx.__aenter__())
            except BaseException:
                self._ctx = None
                raise
            try:
                await self._config._ensure_connection(connection)  # pyright: ignore[reportPrivateUsage]
            except BaseException:
                await ctx.__aexit__(*sys.exc_info())
                self._ctx = None
                raise
        except PsqlpyError as exc:
            raise create_mapped_exception(exc) from exc
        return connection

    async def release_connection(self, _conn: "PsqlpyConnection", **kwargs: Any) -> None:
        if self._tenant_lease is not None:
            await self._tenant_lease.release(_conn, **kwargs)
            return
        exc_type = kwargs.get("exc_type")
        try:
            if _conn is not None and (exc_type is not None or await _is_in_transaction(_conn)):
                try:
                    await _rollback_before_release(_conn)
                except BaseException:
                    if exc_type is None:
                        raise
            if _conn is not None and self._config.driver_features.get("reset_session_on_release", False):
                try:
                    await _reset_or_terminate(_conn)
                except BaseException:
                    if exc_type is None:
                        raise
        finally:
            if self._ctx is not None:
                try:
                    await self._ctx.__aexit__(None, None, None)
                finally:
                    self._ctx = None


class PsqlpyConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for Psqlpy connections."""

    __slots__ = ("_ctx",)

    def __init__(self, config: "PsqlpyConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def __aenter__(self) -> PsqlpyConnection:
        if self._tenant_lease is not None:
            return cast("PsqlpyConnection", await self._tenant_lease.acquire())
        try:
            pool = self._config.connection_instance
            if pool is None:
                pool = await self._config.create_pool()
                self._config.connection_instance = pool

            ctx = pool.acquire()
            self._ctx = ctx
            try:
                connection = await ctx.__aenter__()
            except BaseException:
                self._ctx = None
                raise
            try:
                await self._config._ensure_connection(connection)  # pyright: ignore[reportPrivateUsage]
            except BaseException:
                await ctx.__aexit__(*sys.exc_info())
                self._ctx = None
                raise
        except PsqlpyError as exc:
            raise create_mapped_exception(exc) from exc
        typed_connection = cast("PsqlpyConnection", connection)
        self._connection = typed_connection
        return typed_connection

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        if self._tenant_lease is not None:
            await self._tenant_lease.release(exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            return None
        connection = self._connection
        self._connection = None
        try:
            if connection is not None and (exc_type is not None or await _is_in_transaction(connection)):
                try:
                    await _rollback_before_release(connection)
                except BaseException:
                    if exc_type is None:
                        raise
            if connection is not None and self._config.driver_features.get("reset_session_on_release", False):
                try:
                    await _reset_or_terminate(connection)
                except BaseException:
                    if exc_type is None:
                        raise
        finally:
            if self._ctx is not None:
                try:
                    await self._ctx.__aexit__(None, None, None)
                finally:
                    self._ctx = None
        return None


@mypyc_attr(native_class=False)
class PsqlpyConfig(AsyncDatabaseConfig[PsqlpyConnection, "ConnectionPool", PsqlpyDriver]):
    """Configuration for Psqlpy asynchronous database connections."""

    driver_type: ClassVar[type[PsqlpyDriver]] = PsqlpyDriver
    connection_type: "ClassVar[type[PsqlpyConnection]]" = PsqlpyConnection
    supports_tenant_strategy: "ClassVar[bool]" = True
    tenant_strategy_shorthands: "ClassVar[frozenset[str]]" = frozenset({"default", "rls"})
    tenant_strategy_type: "ClassVar[type[Any] | None]" = PsqlpyRLSStrategy
    tenant_lease_type: "ClassVar[type[Any] | None]" = PsqlpyTenantLease
    supports_transactional_ddl: "ClassVar[bool]" = True
    supports_migration_schemas: "ClassVar[bool]" = True
    supports_native_arrow_export: ClassVar[bool] = False
    supports_native_arrow_import: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = False
    supports_native_parquet_import: ClassVar[bool] = False
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    _connection_context_class: "ClassVar[type[PsqlpyConnectionContext]]" = PsqlpyConnectionContext
    _session_factory_class: "ClassVar[type[_PsqlpySessionFactory]]" = _PsqlpySessionFactory
    _session_context_class: "ClassVar[type[PsqlpySessionContext]]" = PsqlpySessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "PsqlpyPoolParams | dict[str, Any] | None" = None,
        connection_instance: "ConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PsqlpyDriverFeatures | dict[str, Any] | None" = None,
        bind_key: str | None = None,
        extension_config: "ExtensionConfigs | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Psqlpy configuration.

        Args:
            connection_config: Connection and pool configuration parameters.
            connection_instance: Existing connection pool instance to use.
            migration_config: Migration configuration.
            statement_config: SQL statement configuration.
            driver_features: Driver feature configuration (TypedDict or dict).
            bind_key: Optional unique identifier for this configuration.
            extension_config: Extension-specific configuration.
            **kwargs: Additional keyword arguments.
        """
        raw_conn_cfg = normalize_connection_config(connection_config)
        raw_options = raw_conn_cfg.get("options")
        self._explicit_options: str | None = raw_options if isinstance(raw_options, str) else None
        raw_configure = raw_conn_cfg.pop("configure", None)
        self._user_configure: Callable[[PsqlpyConnection], Any] | None = (
            raw_configure if callable(raw_configure) else None
        )
        connection_config = build_connection_config(raw_conn_cfg)

        raw_strategy = (driver_features or {}).get("tenant_strategy")
        if raw_strategy is not None and raw_strategy is not False:
            require_session_pooler((driver_features or {}).get("pooler_mode"), "PsqlpyConfig")
        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        is_transaction_pooler = features_dict.get("pooler_mode") in {"transaction", "statement"}
        if bool(features_dict.get("enable_alloydb_columnar", False)) and not is_transaction_pooler:
            columnar_opt = "-c google_columnar_engine.enable_columnar_scan=on"
            existing_options = connection_config.get("options")
            if isinstance(existing_options, str) and existing_options.strip():
                if "google_columnar_engine.enable_columnar_scan" not in existing_options:
                    connection_config["options"] = f"{existing_options} {columnar_opt}"
            else:
                connection_config["options"] = columnar_opt
        self._user_connection_hook: Callable[[PsqlpyConnection], Awaitable[None]] | None = features_dict.get(
            "on_connection_create"
        )
        self._initialized_connections: weakref.WeakSet[Any] = weakref.WeakSet()
        self._initialized_connection_ids: set[int] = set()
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
            self.driver_features["pooler_mode"] = require_session_pooler(
                self.driver_features.get("pooler_mode"), "PsqlpyConfig"
            )

    @property
    def pg_textsearch_available(self) -> bool:
        """Return True if the pg_textsearch extension is available."""
        return bool(self._pg_textsearch_available)

    async def create_connection(self) -> "PsqlpyConnection":
        """Acquire an initialized connection from the config's pool, creating the pool if needed.

        Unlike adapters with standalone driver connect APIs, ``psqlpy`` exposes
        connections exclusively through ``ConnectionPool``.

        Returns:
            A psqlpy Connection instance acquired from the pool.
        """
        self._require_leased_tenant_connection()
        pool = self.connection_instance
        if pool is None:
            pool = await self.create_pool()
            self.connection_instance = pool

        connection = await pool.connection()
        await self._ensure_connection(connection)
        return connection

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for Psqlpy types.

        Returns:
            Dictionary mapping type names to types.
        """
        namespace = super().get_signature_namespace()
        namespace.update({
            "PsqlpyConnectionContext": PsqlpyConnectionContext,
            "PsqlpyConnection": PsqlpyConnection,
            "PsqlpyConnectionParams": PsqlpyConnectionParams,
            "PsqlpyCursor": PsqlpyCursor,
            "PsqlpyDriver": PsqlpyDriver,
            "PsqlpyDriverFeatures": PsqlpyDriverFeatures,
            "PsqlpyExceptionHandler": PsqlpyExceptionHandler,
            "PsqlpyPoolParams": PsqlpyPoolParams,
            "PsqlpySessionContext": PsqlpySessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return LISTEN/NOTIFY defaults for Psqlpy adapters."""

        return EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    def derive_direct_config(self) -> Self:
        """Derive a session-mode configuration using direct_dsn for DDL, migrations, or LISTEN/NOTIFY."""
        direct_dsn = self.driver_features.get("direct_dsn")
        if not direct_dsn:
            return self
        conn_cfg: dict[str, Any] = dict(self.connection_config)
        if self._explicit_options is not None:
            conn_cfg["options"] = self._explicit_options
        else:
            conn_cfg.pop("options", None)
        if self._user_configure is not None:
            conn_cfg["configure"] = self._user_configure
        if isinstance(direct_dsn, str):
            for key in _PSQLPY_ENDPOINT_IDENTITY_KEYS:
                conn_cfg.pop(key, None)
            conn_cfg["dsn"] = direct_dsn
        elif isinstance(direct_dsn, Mapping):
            normalized_direct = build_connection_config(direct_dsn)
            if "dsn" in normalized_direct:
                for key in _PSQLPY_ENDPOINT_IDENTITY_KEYS:
                    conn_cfg.pop(key, None)
            conn_cfg.update(normalized_direct)
        features: dict[str, Any] = {
            key: value for key, value in self.driver_features.items() if key not in _RUNTIME_FEATURE_KEYS
        }
        features["pooler_mode"] = "session"
        features["direct_dsn"] = None
        features.pop("enable_cloud_sql", None)
        features.pop("enable_alloydb", None)
        if self._user_connection_hook is not None:
            features["on_connection_create"] = self._user_connection_hook
        derived = type(self)(
            connection_config=cast("PsqlpyPoolParams", conn_cfg),
            connection_instance=None,
            migration_config=dict(self.migration_config),
            statement_config=self.statement_config,
            driver_features=cast("PsqlpyDriverFeatures", features),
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
        aliases = ("dsn", "conninfo", "url", "connection_string")
        explicit_top_dsn = next((overrides[key] for key in aliases if overrides.get(key) is not None), None)
        explicit_dsn = next(
            (effective_overrides[key] for key in aliases if effective_overrides.get(key) is not None), None
        )
        endpoint_extra_map: Mapping[str, Any] = {} if explicit_top_dsn is not None else extra_map
        if explicit_dsn is not None:
            for key in _PSQLPY_ENDPOINT_IDENTITY_KEYS:
                config.pop(key, None)
            config.update({
                key: value
                for key, value in overrides.items()
                if key in _PSQLPY_ENDPOINT_IDENTITY_KEYS and key not in aliases
            })
            config["dsn"] = explicit_dsn
            if explicit_top_dsn is not None and extra_map:
                cleaned_extra = {k: v for k, v in extra_map.items() if k not in _PSQLPY_ENDPOINT_IDENTITY_KEYS}
                if cleaned_extra:
                    config["extra"] = cleaned_extra
                else:
                    config.pop("extra", None)
        for canonical, aliases_for_field in (
            ("db_name", ("db_name", "database", "dbname", "db")),
            ("username", ("username", "user")),
        ):
            top_val = next((overrides[key] for key in aliases_for_field if overrides.get(key) is not None), None)
            extra_val = next(
                (endpoint_extra_map[key] for key in aliases_for_field if endpoint_extra_map.get(key) is not None), None
            )
            chosen = top_val if top_val is not None else extra_val
            if chosen is not None:
                for key in aliases_for_field:
                    config.pop(key, None)
                config[canonical] = chosen
            else:
                for key in aliases_for_field:
                    if key != canonical:
                        config.pop(key, None)
        identity_fields = {
            "host",
            "hosts",
            "port",
            "ports",
            "username",
            "user",
            "password",
            "database",
            "dbname",
            "db",
            "db_name",
            "target_session_attrs",
            "load_balance_hosts",
        }
        dsn_merge_source: Mapping[str, Any] = overrides if explicit_top_dsn is not None else effective_overrides
        if isinstance(config.get("dsn"), str) and identity_fields.intersection(dsn_merge_source):
            override_for_build: dict[str, Any] = {k: v for k, v in overrides.items() if k != "extra"}
            if endpoint_extra_map:
                override_for_build["extra"] = dict(endpoint_extra_map)
            normalized_overrides = build_connection_config(override_for_build)
            for key in identity_fields:
                if key in dsn_merge_source and dsn_merge_source[key] is None:
                    normalized_overrides[key] = None
            for canonical, none_aliases in (("db_name", ("database", "dbname", "db")), ("username", ("user",))):
                if canonical not in normalized_overrides and any(
                    alias in dsn_merge_source and dsn_merge_source[alias] is None for alias in none_aliases
                ):
                    normalized_overrides[canonical] = None
            config["dsn"] = self._merge_derived_dsn(config["dsn"], normalized_overrides)
        if "options" not in effective_overrides:
            if self._explicit_options is None:
                config.pop("options", None)
            else:
                config["options"] = self._explicit_options
        if self._user_configure is not None and "configure" not in effective_overrides:
            config["configure"] = self._user_configure
        return config

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, str):
            endpoint = spec_input.strip()
            if not endpoint:
                msg = "PsqlpyConfig replica endpoint must not be empty"
                raise ImproperConfigurationError(msg)
            key = "dsn" if ("://" in endpoint or "=" in endpoint) else "host"
            return {"connection_config_overrides": {key: endpoint}}
        return super()._build_replica_spec_overrides(spec_input)

    @staticmethod
    def _merge_derived_dsn(dsn: str, overrides: Mapping[str, Any]) -> str:
        """Merge explicit connection identity overrides without losing DSN security settings."""
        fields = _parse_derived_dsn_fields(dsn)
        for source, target in (
            ("host", "host"),
            ("hosts", "host"),
            ("port", "port"),
            ("ports", "port"),
            ("username", "user"),
            ("password", "password"),
            ("db_name", "dbname"),
        ):
            if source in overrides:
                value = overrides[source]
                if value is None:
                    fields.pop(target, None)
                else:
                    fields[target] = (
                        ",".join(str(item) for item in value) if isinstance(value, (list, tuple)) else str(value)
                    )
        host_overridden = "host" in overrides or "hosts" in overrides
        port_overridden = "port" in overrides or "ports" in overrides
        if "host" in fields and "port" in fields:
            merged_hosts = [item for item in fields["host"].split(",") if item]
            merged_ports = [item for item in fields["port"].split(",") if item]
            if len(merged_ports) > 1 and len(merged_ports) != len(merged_hosts):
                if port_overridden:
                    message = "Number of derived ports must match number of hosts"
                    raise ImproperConfigurationError(message)
                if host_overridden:
                    if len(set(merged_ports)) == 1:
                        fields["port"] = merged_ports[0]
                    else:
                        fields.pop("port", None)
        if "target_session_attrs" in overrides:
            attrs = overrides["target_session_attrs"]
            if attrs is None:
                fields.pop("target_session_attrs", None)
            else:
                fields["target_session_attrs"] = (
                    "any"
                    if attrs == TargetSessionAttrs.Any
                    else ("read-write" if attrs == TargetSessionAttrs.ReadWrite else "read-only")
                )
        if "load_balance_hosts" in overrides:
            lb_hosts = overrides["load_balance_hosts"]
            if lb_hosts is None:
                fields.pop("load_balance_hosts", None)
            else:
                fields["load_balance_hosts"] = "disable" if lb_hosts == LoadBalanceHosts.Disable else "random"
        parts = []
        for key, value in fields.items():
            escaped = value.replace("\\", "\\\\").replace("'", "\\'")
            parts.append(f"{key}='{escaped}'")
        return " ".join(parts)

    async def _ensure_connection(self, connection: "PsqlpyConnection") -> None:
        """Ensure connection callback has been called once for this connection.

        Detects PostgreSQL extensions on first connection under a lock and updates
        dialect accordingly. Tracks initialized connections with a ``WeakSet`` and
        falls back to a bounded id set for non-weakrefable extension objects.
        """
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
                            result = await connection.fetch(
                                "SELECT extname FROM pg_extension WHERE extname = ANY($1::text[])", [extensions]
                            )
                            rows = result.result() if result else []
                            detected_extensions = {r["extname"] for r in rows}
                        except Exception as exc:
                            probe_succeeded = False
                            self._pg_textsearch_probe_error = exc
                    if probe_succeeded:
                        self.statement_config, self._pgvector_available, self._paradedb_available = (
                            resolve_postgres_extension_state(
                                self.statement_config, self.driver_features, detected_extensions
                            )
                        )
                        self._pg_textsearch_available = is_postgres_extension_active(
                            self.driver_features, "pg_textsearch"
                        )
                        self._pg_textsearch_probe_error = None

        try:
            conn_ref: weakref.ReferenceType[Any] | None = weakref.ref(connection)
        except TypeError:
            conn_ref = None
        already_initialized = (
            connection in self._initialized_connections
            if conn_ref is not None
            else id(connection) in self._initialized_connection_ids
        )
        if not already_initialized:
            if self._user_configure is not None:
                configure_res = self._user_configure(connection)
                if inspect.isawaitable(configure_res):
                    await configure_res
            if self._user_connection_hook is not None:
                hook_res = self._user_connection_hook(connection)
                if inspect.isawaitable(hook_res):
                    await hook_res
            if conn_ref is not None:
                self._initialized_connections.add(connection)
            else:
                if len(self._initialized_connection_ids) >= _MAX_INITIALIZED_CONNECTION_IDS:
                    self._initialized_connection_ids.clear()
                self._initialized_connection_ids.add(id(connection))

    def _ensure_pg_textsearch_available(self) -> None:
        """Raise MissingDependencyError if pg_textsearch is required but unavailable."""
        if not self.pg_textsearch_available:
            msg = "PostgreSQL extension 'pg_textsearch' is required for BM25 hybrid search but is not installed or enabled."
            raise MissingDependencyError(msg) from self._pg_textsearch_probe_error

    async def _create_pool(self) -> "ConnectionPool":
        """Create the actual async connection pool."""
        raw_cfg = dict(self.connection_config)
        auth_token_provider = raw_cfg.pop("auth_token_provider", None)
        raw_cfg.pop("configure", None)
        pool_cfg = build_connection_config(raw_cfg)
        if callable(auth_token_provider):
            if "dsn" in pool_cfg:
                msg = (
                    "auth_token_provider cannot be combined with 'dsn' in psqlpy because "
                    "psqlpy ignores 'password' when 'dsn' is set; use host, port, username, and db_name instead."
                )
                raise ImproperConfigurationError(msg)
            token_result = auth_token_provider()
            if inspect.isawaitable(token_result):
                token_result = await token_result
            if not isinstance(token_result, str):
                msg = "auth_token_provider must return a string token"
                raise ImproperConfigurationError(msg)
            pool_cfg["password"] = token_result
        try:
            return ConnectionPool(**pool_cfg)
        except PsqlpyError as exc:
            raise create_mapped_exception(exc) from exc

    async def _close_pool(self) -> None:
        """Close the actual async connection pool."""
        if not self.connection_instance:
            return

        self.connection_instance.close()
        self.connection_instance = None
        self._initialized_connections.clear()
        self._initialized_connection_ids.clear()


def _parse_derived_dsn_fields(dsn: str) -> dict[str, str]:
    """Parse a PostgreSQL URI or libpq keyword string into unescaped key-value fields."""
    fields: dict[str, str] = {}
    cleaned_dsn = dsn.strip()
    if cleaned_dsn.lower().startswith(("postgres://", "postgresql://")):
        try:
            parsed = urlsplit(cleaned_dsn)
        except ValueError:
            message = "Invalid PostgreSQL DSN endpoint"
            raise with_cause(ImproperConfigurationError(message), None) from None
        authority = parsed.netloc.rsplit("@", 1)[-1]
        if authority:
            hosts: list[str] = []
            ports: list[str] = []
            has_explicit_port = False
            for endpoint in authority.split(","):
                match = re.fullmatch(r"(?:\[([^]]+)\]|([^:]*))(?::([0-9]+))?", endpoint)
                if match is None:
                    message = "Invalid PostgreSQL DSN endpoint"
                    raise ImproperConfigurationError(message)
                hosts.append(unquote(match.group(1) or match.group(2) or ""))
                if match.group(3) is not None:
                    has_explicit_port = True
                    ports.append(match.group(3))
                else:
                    ports.append("")
            if any(hosts):
                fields["host"] = ",".join(hosts)
            if has_explicit_port:
                fields["port"] = ",".join(p or "5432" for p in ports)
        if parsed.username is not None:
            fields["user"] = unquote(parsed.username)
        if parsed.password is not None:
            fields["password"] = unquote(parsed.password)
        if parsed.path[1:]:
            fields["dbname"] = unquote(parsed.path[1:])
        fields.update(parse_qsl(parsed.query.replace("+", "%2B"), keep_blank_values=True))
        return fields
    pattern = r"([a-zA-Z_][a-zA-Z_0-9]*)\s*=\s*('(?:[^'\\]|\\.)*'|(?:[^\s\\]|\\.)*)"
    position = 0
    for match in re.finditer(pattern, dsn):
        if dsn[position : match.start()].strip():
            message = "Invalid PostgreSQL connection string"
            raise ImproperConfigurationError(message)
        raw = match.group(2)
        fields[match.group(1)] = re.sub(r"\\(.)", r"\1", raw[1:-1] if raw.startswith("'") else raw)
        position = match.end()
    if dsn[position:].strip():
        message = "Invalid PostgreSQL connection string"
        raise ImproperConfigurationError(message)
    return fields


async def _is_in_transaction(connection: Any) -> bool:
    """Return whether a psqlpy connection currently holds an open transaction."""
    in_transaction = getattr(connection, "in_transaction", None)
    if callable(in_transaction):
        res = in_transaction()
        return bool(await res) if inspect.isawaitable(res) else bool(res)
    return False


_SESSION_RESET_STATEMENTS: Final[tuple[str, ...]] = (
    "CLOSE ALL",
    "SET SESSION AUTHORIZATION DEFAULT",
    "RESET ALL",
    "UNLISTEN *",
    "SELECT pg_advisory_unlock_all()",
    "DISCARD PLANS",
    "DISCARD TEMP",
    "DISCARD SEQUENCES",
)


async def _reset_or_terminate(connection: Any) -> None:
    """Clear session state on a psqlpy connection or terminate the backend on failure."""
    try:
        for statement in _SESSION_RESET_STATEMENTS:
            await connection.execute(statement)
    except BaseException:
        with contextlib.suppress(Exception):
            await connection.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        raise


async def _rollback_before_release(connection: Any) -> None:
    """Roll back open work on a psqlpy connection or terminate the backend on failure."""
    try:
        await connection.execute("ROLLBACK")
    except BaseException:
        with contextlib.suppress(Exception):
            await connection.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        raise
