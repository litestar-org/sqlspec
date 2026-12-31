"""SAP SQL Anywhere database configuration."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast
from urllib.parse import parse_qs, unquote, urlsplit

from sqlspec.adapters.sqlanywhere._typing import (
    SqlanywhereConnection,
    SqlanywhereCursor,
    SqlanywhereError,
    SqlanywhereRawCursor,
    SqlanywhereSessionContext,
)
from sqlspec.adapters.sqlanywhere.core import (
    _normalize_raw_connection_config,
    apply_driver_features,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
    merge_sqlanywhere_derive_overrides,
)
from sqlspec.adapters.sqlanywhere.driver import SqlanywhereDriver, SqlanywhereExceptionHandler
from sqlspec.adapters.sqlanywhere.migrations import SqlanywhereSyncMigrationTracker
from sqlspec.adapters.sqlanywhere.pool import SqlanywhereConnectionPool
from sqlspec.config import DRIVER_FEATURE_LIFECYCLE_HOOKS, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
    with_cause,
)
from sqlspec.extensions.events import EventRuntimeHints

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "SqlanywhereConfig",
    "SqlanywhereConnectionContext",
    "SqlanywhereConnectionParams",
    "SqlanywhereDriverFeatures",
    "SqlanywherePoolParams",
)


class SqlanywhereConnectionParams(TypedDict):
    """SAP SQL Anywhere connection parameters."""

    nodetype: NotRequired[str]
    """SQL Anywhere mirror node role, including READONLY."""
    uid: NotRequired[str]
    """User ID / login name for authentication."""
    user: NotRequired[str]
    """Alias for ``uid``."""
    username: NotRequired[str]
    """Alias for ``uid``."""
    pwd: NotRequired[str]
    """Password for authentication."""
    password: NotRequired[str]
    """Alias for ``pwd``."""
    dbn: NotRequired[str]
    """Database name on the SQL Anywhere server."""
    database: NotRequired[str]
    """Alias for ``dbn``."""
    db: NotRequired[str]
    """Alias for ``dbn``."""
    eng: NotRequired[str]
    """SQL Anywhere database engine name."""
    server: NotRequired[str]
    """Alias for ``eng``."""
    engine: NotRequired[str]
    """Alias for ``eng``."""
    server_name: NotRequired[str]
    """Alias for ``eng``."""
    dbf: NotRequired[str]
    """Database file path for local or embedded engines."""
    database_file: NotRequired[str]
    """Alias for ``dbf``."""
    host: NotRequired[str]
    """TCP hostname or IP address of the server."""
    port: NotRequired[int | str]
    """TCP port number of the server."""
    dsn: NotRequired[str]
    """ODBC data source name."""
    links: NotRequired[str]
    """Network communications links protocol configuration."""
    commlinks: NotRequired[str]
    """Alias for ``links`` specifying SAP SQL Anywhere communications links."""
    charset: NotRequired[str]
    """Character set used for character data conversion (SQL Anywhere ``CharSet``)."""
    cs: NotRequired[str]
    """Short alias for ``charset`` (SQL Anywhere ``CS``)."""
    enc: NotRequired[str]
    """Transport encryption configuration (SQL Anywhere ``Encryption`` / ``ENC``)."""
    encryption: NotRequired[str]
    """Alias for ``enc`` specifying transport encryption settings."""
    extra: NotRequired["dict[str, Any]"]
    """Additional connection parameters passed to the driver. Explicit options take precedence."""


class SqlanywherePoolParams(SqlanywhereConnectionParams):
    """SAP SQL Anywhere pool parameters."""

    pool_min_size: NotRequired[int]
    """Minimum number of connections maintained in the pool."""
    pool_max_size: NotRequired[int]
    """Maximum number of connections allowed in the pool."""
    pool_timeout: NotRequired[float]
    """Seconds to wait for a connection before timing out."""
    pool_recycle_seconds: NotRequired[int]
    """Maximum age in seconds before a connection is recycled."""
    health_check_interval: NotRequired[float]
    """Interval in seconds between background health checks."""


class SqlanywhereDriverFeatures(TypedDict):
    """SAP SQL Anywhere driver feature flags."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom callable for serializing objects to JSON strings."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom callable for deserializing JSON strings."""
    on_connection_create: "NotRequired[Callable[[SqlanywhereConnection], None]]"
    """Callback invoked immediately when a new connection is established."""
    enable_events: NotRequired[bool]
    """Enable database event listening."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Backend mechanism used for dispatching events."""


class SqlanywhereConnectionContext(SyncPoolConnectionContext):
    """Context manager for SAP SQL Anywhere connections."""

    __slots__ = ()

    def __enter__(self) -> "SqlanywhereConnection":
        try:
            return cast("SqlanywhereConnection", super().__enter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class _SqlanywhereSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> "SqlanywhereConnection":
        try:
            return cast("SqlanywhereConnection", super().acquire_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class SqlanywhereConfig(SyncDatabaseConfig[SqlanywhereConnection, SqlanywhereConnectionPool, SqlanywhereDriver]):
    """Configuration for SAP SQL Anywhere synchronous connections over sqlanydb."""

    __slots__ = (
        "_health_check_interval",
        "_pool_max_size",
        "_pool_min_size",
        "_pool_recycle_seconds",
        "_pool_timeout",
        "_raw_connection_config",
        "_user_connection_hook",
    )

    driver_type: "ClassVar[type[SqlanywhereDriver]]" = SqlanywhereDriver
    connection_type: "ClassVar[type[SqlanywhereConnection]]" = cast(
        "type[SqlanywhereConnection]", SqlanywhereConnection
    )
    migration_tracker_type: "ClassVar[type[SqlanywhereSyncMigrationTracker]]" = SqlanywhereSyncMigrationTracker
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
    _connection_context_class: "ClassVar[type[SqlanywhereConnectionContext]]" = SqlanywhereConnectionContext
    _session_factory_class: "ClassVar[type[_SqlanywhereSessionConnectionHandler]]" = (
        _SqlanywhereSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[SqlanywhereSessionContext]]" = SqlanywhereSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "SqlanywherePoolParams | dict[str, Any] | None" = None,
        connection_instance: "SqlanywhereConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "SqlanywhereDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        raw_config = dict(connection_config) if connection_config else {}
        extra_in = raw_config.get("extra")
        if extra_in is not None and not isinstance(extra_in, Mapping):
            msg = "The 'extra' field in connection_config must be a mapping."
            raise ImproperConfigurationError(msg)
        extra_copy = dict(extra_in) if isinstance(extra_in, Mapping) else None
        if extra_copy is not None:
            raw_config["extra"] = extra_copy

        def _pop_pool_option(key: str) -> Any:
            value = raw_config.pop(key, None)
            if extra_copy is not None:
                extra_value = extra_copy.pop(key, None)
                if value is None:
                    value = extra_value
            return value

        pool_min_size = _pop_pool_option("pool_min_size")
        self._pool_min_size = 1 if pool_min_size is None else int(pool_min_size)
        pool_max_size = _pop_pool_option("pool_max_size")
        self._pool_max_size = 10 if pool_max_size is None else int(pool_max_size)
        pool_timeout = _pop_pool_option("pool_timeout")
        self._pool_timeout = 30.0 if pool_timeout is None else float(pool_timeout)
        pool_recycle_seconds = _pop_pool_option("pool_recycle_seconds")
        self._pool_recycle_seconds = 86400 if pool_recycle_seconds is None else int(pool_recycle_seconds)
        health_check_interval = _pop_pool_option("health_check_interval")
        self._health_check_interval = 30.0 if health_check_interval is None else float(health_check_interval)
        unformatted_config = _normalize_raw_connection_config(raw_config)
        self._raw_connection_config = dict(unformatted_config)
        normalized_connection_config = build_connection_config(unformatted_config)

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[SqlanywhereConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )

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

    def create_connection(self) -> "SqlanywhereConnection":
        """Open a standalone SAP SQL Anywhere connection owned by the caller."""
        try:
            return self.provide_pool().new_connection()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "SqlanywhereConfig": SqlanywhereConfig,
            "SqlanywhereConnection": SqlanywhereConnection,
            "SqlanywhereConnectionContext": SqlanywhereConnectionContext,
            "SqlanywhereConnectionParams": SqlanywhereConnectionParams,
            "SqlanywhereConnectionPool": SqlanywhereConnectionPool,
            "SqlanywhereCursor": SqlanywhereCursor,
            "SqlanywhereDriver": SqlanywhereDriver,
            "SqlanywhereDriverFeatures": SqlanywhereDriverFeatures,
            "SqlanywhereExceptionHandler": SqlanywhereExceptionHandler,
            "SqlanywherePoolParams": SqlanywherePoolParams,
            "SqlanywhereRawCursor": SqlanywhereRawCursor,
            "SqlanywhereSessionContext": SqlanywhereSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.5, lease_seconds=30, select_for_update=False, skip_locked=False)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        extra = overrides.get("extra")
        if extra is not None and not isinstance(extra, Mapping):
            msg = "The 'extra' field in connection_config must be a mapping."
            raise ImproperConfigurationError(msg)
        merged = merge_sqlanywhere_derive_overrides(self._raw_connection_config, overrides)
        config.update(merged)
        for key in tuple(config):
            lowered = str(key).lower()
            if (
                lowered in {"uid", "pwd", "dbn", "eng", "dbf", "dsn", "host", "port", "links", "charset", "enc"}
                and key not in merged
            ) or lowered in {"commlinks", "cs", "encryption"}:
                config.pop(key, None)
        extra_overrides = overrides.get("extra")
        extra_override_keys = set(extra_overrides) if isinstance(extra_overrides, Mapping) else set()
        for key, value in (
            ("pool_min_size", self._pool_min_size),
            ("pool_max_size", self._pool_max_size),
            ("pool_timeout", self._pool_timeout),
            ("pool_recycle_seconds", self._pool_recycle_seconds),
            ("health_check_interval", self._health_check_interval),
        ):
            if key not in overrides and key not in extra_override_keys:
                config.setdefault(key, value)
        return config

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(spec_input, bool):
            if not spec_input:
                msg = f"{type(self).__name__} does not support False replica entries; pass True or explicit overrides"
                raise ImproperConfigurationError(msg)
            return {"connection_config_overrides": {"nodetype": "READONLY"}}
        if isinstance(spec_input, str):
            try:
                parsed = urlsplit(spec_input if "://" in spec_input else f"sqlanywhere://{spec_input}")
                hostname, port = parsed.hostname, parsed.port
            except ValueError:
                msg = "Invalid SQL Anywhere replica endpoint"
                raise with_cause(ImproperConfigurationError(msg), None) from None
            if not hostname or parsed.fragment or (parsed.scheme and parsed.scheme != "sqlanywhere"):
                msg = "Invalid SQL Anywhere replica endpoint"
                raise ImproperConfigurationError(msg)
            connection: dict[str, Any] = {"nodetype": "READONLY", "host": hostname}
            if port is not None:
                connection["port"] = port
            if parsed.username is not None:
                connection["uid"] = unquote(parsed.username)
            if parsed.password is not None:
                connection["pwd"] = unquote(parsed.password)
            if parsed.path.strip("/"):
                connection["dbn"] = unquote(parsed.path.strip("/"))
            if parsed.query:
                _apply_sqlanywhere_replica_query(connection, parsed.query)
                if any(str(key).lower() in {"links", "commlinks"} for key in connection):
                    connection.pop("host", None)
                    connection.pop("port", None)
            return {"connection_config_overrides": connection}
        values = dict(spec_input)
        config_keys = {
            "driver_features_overrides",
            "statement_config",
            "migration_config",
            "extension_config",
            "observability_config",
            "bind_key",
        }
        forwarded = {
            key: values.pop(key)
            for key in tuple(values)
            if key in config_keys or key in self.driver_features or key in DRIVER_FEATURE_LIFECYCLE_HOOKS
        }
        connection = dict(values.pop("connection_config_overrides", {}))
        connection.update(values)
        extra = connection.get("extra")
        has_extra_nodetype = isinstance(extra, Mapping) and any(str(k).lower() == "nodetype" for k in extra)
        if "nodetype" not in connection and not has_extra_nodetype:
            connection["nodetype"] = "READONLY"
        forwarded["connection_config_overrides"] = connection
        return forwarded

    def _create_pool(self) -> "SqlanywhereConnectionPool":
        try:
            return SqlanywhereConnectionPool(
                self.connection_config,
                min_size=self._pool_min_size,
                max_size=self._pool_max_size,
                timeout=self._pool_timeout,
                recycle_seconds=self._pool_recycle_seconds,
                health_check_interval=self._health_check_interval,
                on_connection_create=self._user_connection_hook,
            )
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def _close_pool(self) -> None:
        if self.connection_instance:
            self.connection_instance.close()
            self.connection_instance = None


def _apply_sqlanywhere_replica_query(connection: dict[str, Any], query: str) -> None:
    """Validate and apply SQL Anywhere replica URL query parameters."""
    allowed_keys = {
        "charset",
        "commlinks",
        "cs",
        "database",
        "db",
        "dbf",
        "dbn",
        "enc",
        "encryption",
        "eng",
        "engine",
        "links",
        "nodetype",
        "server",
        "server_name",
    }
    for key, values in parse_qs(query, keep_blank_values=False).items():
        norm_key = key.strip().lower()
        if len(values) != 1:
            msg = f"Duplicate query parameter in SQL Anywhere replica endpoint: {key!r}"
            raise ImproperConfigurationError(msg)
        if norm_key not in allowed_keys:
            msg = f"Unsupported query parameter in SQL Anywhere replica endpoint: {key!r}"
            raise ImproperConfigurationError(msg)
        connection[norm_key] = values[0]


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, SqlanywhereError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
