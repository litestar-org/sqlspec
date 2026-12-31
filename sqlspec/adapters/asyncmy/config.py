"""Asyncmy database configuration."""

import contextlib
import inspect
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast
from weakref import WeakSet

from mypy_extensions import mypyc_attr

from sqlspec.adapters.asyncmy._typing import (
    AsyncmyConnection,
    AsyncmyCursor,
    AsyncmyDictCursor,
    AsyncmyModule,
    AsyncmyMySQLError,
    AsyncmyPool,
    AsyncmyRawCursor,
    AsyncmySessionContext,
)
from sqlspec.adapters.asyncmy.core import (
    apply_driver_features,
    create_mapped_exception,
    default_statement_config,
    merge_derive_overrides,
    parse_mysql_replica_shorthand,
)
from sqlspec.adapters.asyncmy.driver import AsyncmyDriver, AsyncmyExceptionHandler
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver import AsyncPoolConnectionContext, AsyncPoolSessionFactory
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
)
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils._config_aliases import parse_bool_option, pop_alias
from sqlspec.utils.config_tools import normalize_connection_config, parse_mysql_dsn
from sqlspec.utils.module_loader import ensure_pyarrow

if TYPE_CHECKING:
    import socket
    import ssl
    from collections.abc import Awaitable, Callable
    from types import TracebackType

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig
    from sqlspec.storage import StorageCapabilities


__all__ = (
    "AsyncmyConfig",
    "AsyncmyConnectionParams",
    "AsyncmyDriverFeatures",
    "AsyncmyPoolParams",
    "AsyncmySSLParams",
    "AsyncmySessionContext",
    "build_connection_config",
)


_ASYNCMY_POOL_ONLY_KEYS: Final = frozenset(("minsize", "maxsize", "pool_recycle"))
_ASYNCMY_POOL_KEYS = _ASYNCMY_POOL_ONLY_KEYS | {"echo"}
_ASYNCMY_SHARED_POOL_KEYS: Final = frozenset(("echo",))
_ASYNCMY_SUPPORTED_DSN_KEYS: Final[frozenset[str]] = frozenset({
    "allow_local_infile",
    "allow_public_key_retrieval",
    "autocommit",
    "binary_prefix",
    "charset",
    "client_flag",
    "connect_timeout",
    "cursor_class",
    "cursor_cls",
    "database",
    "db",
    "echo",
    "enable_cleartext_plugin",
    "host",
    "init_command",
    "local_infile",
    "max_allowed_packet",
    "maxsize",
    "minsize",
    "passwd",
    "password",
    "pool_recycle",
    "port",
    "program_name",
    "read_default_file",
    "read_default_group",
    "read_timeout",
    "server_public_key",
    "sql_mode",
    "ssl",
    "stmt_cache_size",
    "unix_socket",
    "use_unicode",
    "user",
    "username",
})
asyncmy: "AsyncmyModule" = cast("AsyncmyModule", AsyncmyModule)


class AsyncmySSLParams(TypedDict):
    """Asyncmy TLS parameters."""

    ca: NotRequired[str]
    """Path to the PEM CA bundle file used to verify server certificates."""
    capath: NotRequired[str]
    """Directory path containing hashed CA certificate files."""
    cert: NotRequired[str]
    """Path to the client TLS certificate file."""
    key: NotRequired[str]
    """Path to the client TLS private key file."""
    cipher: NotRequired[str]
    """OpenSSL cipher suite list string."""
    check_hostname: NotRequired[bool]
    """Verify that the server certificate matches the target hostname."""
    verify_mode: NotRequired[bool | int | str]
    """Certificate verification policy (``ssl.VerifyMode``, boolean, or mode name)."""


class AsyncmyConnectionParams(TypedDict):
    """Asyncmy connection parameters."""

    dsn: NotRequired[str]
    """MySQL/MariaDB connection URI (``mysql://user:pass@host:port/db``)."""
    url: NotRequired[str]
    """Connection URL alias parsed identically to ``dsn``."""
    connection_string: NotRequired[str]
    """Connection string alias parsed identically to ``dsn``."""
    host: NotRequired[str]
    """MySQL or MariaDB server hostname (defaults to ``'localhost'``)."""
    user: NotRequired[str]
    """Database account username."""
    username: NotRequired[str]
    """Alias normalized to ``user`` when ``user`` is omitted."""
    password: NotRequired[str]
    """Password for the database user."""
    database: NotRequired[str]
    """Default schema/database selected upon connecting."""
    db: NotRequired[str]
    """Alias for ``database`` accepted by ``asyncmy``."""
    port: NotRequired[int]
    """MySQL/MariaDB TCP port (defaults to ``3306``)."""
    unix_socket: NotRequired[str]
    """Filesystem path to a local MySQL Unix domain socket."""
    charset: NotRequired[str]
    """Connection character set (defaults to ``'utf8mb4'``)."""
    connect_timeout: NotRequired[int | float]
    """TCP handshake and authentication timeout in seconds."""
    read_default_file: NotRequired[str]
    """Path to a MySQL ``my.cnf`` option file."""
    read_default_group: NotRequired[str]
    """Option group name read from ``read_default_file``."""
    autocommit: NotRequired[bool | None]
    """Enable MySQL autocommit mode on new connections, or ``None`` to use the server default."""
    allow_local_infile: NotRequired[bool]
    """Permit client-side ``LOAD DATA LOCAL INFILE`` transfers."""
    allow_public_key_retrieval: NotRequired[bool]
    """Allow retrieving the server RSA public key during ``caching_sha2_password`` authentication."""
    local_infile: NotRequired[bool]
    """Alias enabling ``LOAD DATA LOCAL INFILE`` support."""
    enable_cleartext_plugin: NotRequired[bool]
    """Enable the ``mysql_clear_password`` client authentication plugin."""
    ssl: NotRequired["AsyncmySSLParams | ssl.SSLContext | dict[str, Any]"]
    """TLS configuration mapping or ``ssl.SSLContext`` instance."""
    sql_mode: NotRequired[str]
    """Session ``sql_mode`` string applied when the connection opens."""
    init_command: NotRequired[str]
    """SQL statement executed immediately after authentication."""
    auth_plugin_map: NotRequired["dict[str | bytes, type[Any]]"]
    """Mapping from MySQL auth plugin names to custom handler classes."""
    binary_prefix: NotRequired[bool]
    """Emit ``_binary`` introducer prefixes when escaping ``bytes`` literals."""
    client_flag: NotRequired[int]
    """Bitmask of MySQL ``CLIENT_*`` protocol capability flags."""
    conv: NotRequired["dict[Any, Any]"]
    """Custom MySQL field-type conversion table."""
    cursor_class: NotRequired[type["AsyncmyRawCursor"] | type["AsyncmyDictCursor"]]
    """Cursor class alias normalized for ``asyncmy`` connections."""
    cursor_cls: NotRequired[type["AsyncmyRawCursor"] | type["AsyncmyDictCursor"]]
    """Default ``asyncmy`` cursor class used by raw connections."""
    max_allowed_packet: NotRequired[int]
    """Maximum client packet size in bytes (defaults to ``16 MiB`` in ``asyncmy``)."""
    password_creator: NotRequired["Callable[[], str | bytes | Awaitable[str | bytes]]"]
    """Sync or async callable returning a fresh password before each connection attempt."""
    program_name: NotRequired[str]
    """Client program name reported in ``performance_schema.session_connect_attrs``."""
    query_callback: NotRequired["Callable[[Any, str, float], Any]"]
    """Callback invoked as ``callback(cursor, query, elapsed_ms)`` after each statement."""
    read_timeout: NotRequired[int | float]
    """Socket read timeout in seconds for query responses."""
    server_public_key: NotRequired[str | bytes]
    """RSA public key PEM used for ``caching_sha2_password`` / ``sha256_password`` exchange."""
    sock: NotRequired["socket.socket"]
    """Pre-connected socket used instead of opening a TCP or Unix socket."""
    stmt_cache_size: NotRequired[int]
    """Maximum prepared statements cached per ``asyncmy`` connection."""
    use_unicode: NotRequired[bool]
    """Decode string columns into Python ``str`` values (defaults to ``True``)."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``asyncmy.connect`` / ``create_pool``. Explicit options take precedence."""


class AsyncmyPoolParams(AsyncmyConnectionParams):
    """Asyncmy pool parameters."""

    minsize: NotRequired[int]
    """Minimum number of open connections maintained in ``asyncmy.Pool``."""
    maxsize: NotRequired[int]
    """Maximum number of concurrent connections allowed in ``asyncmy.Pool``."""
    echo: NotRequired[bool]
    """Log executed SQL statements on ``asyncmy`` connections and pools."""
    pool_recycle: NotRequired[int]
    """Maximum connection age in seconds before ``asyncmy`` recycles pooled connections."""


def build_connection_config(
    connection_config: "AsyncmyPoolParams | dict[str, Any] | Mapping[str, Any] | None",
) -> dict[str, Any]:
    """Normalize asyncmy connection configuration, parsing DSN and mapping aliases."""
    config = _normalize_connection_config(connection_config)
    dsn = pop_alias(config, ("dsn", "url", "connection_string"))
    user = pop_alias(config, ("user", "username"))
    if user is not None:
        config["user"] = user
    password = pop_alias(config, ("password", "passwd"))
    if password is not None:
        config["password"] = password
    database = pop_alias(config, ("database", "db"))
    if database is not None:
        config["database"] = database
    if dsn is not None and isinstance(dsn, str):
        dsn_params = _normalize_dsn_params(parse_mysql_dsn(dsn))
        for key, value in dsn_params.items():
            config.setdefault(key, value)
    if not (config.get("read_default_file") or config.get("read_default_group")):
        config.setdefault("host", "localhost")
        config.setdefault("port", 3306)
        config.setdefault("charset", "utf8mb4")
    return config


class AsyncmyDriverFeatures(TypedDict):
    """Optional Asyncmy driver feature flags for JSON serialization, bulk loading, and events."""

    enable_local_infile_bulk_load: NotRequired[bool]
    """Use ``LOAD DATA LOCAL INFILE`` for ``load_from_arrow`` when local infile is enabled on the connection."""
    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[AsyncmyConnection], Awaitable[None]]]"
    """Async callback invoked once per physical ``asyncmy`` connection acquired from the pool."""
    reset_session_on_release: NotRequired[bool]
    """Send ``COM_RESET_CONNECTION`` and re-initialize each connection when it is released (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole MySQL/MariaDB backend)."""


class _AsyncmySessionFactory(AsyncPoolSessionFactory):
    __slots__ = ("_contexts",)

    def __init__(self, config: "AsyncmyConfig") -> None:
        super().__init__(config)
        self._contexts: dict[int, Any] = {}

    async def acquire_connection(self) -> "AsyncmyConnection":
        try:
            pool = await self._config.provide_pool()
            ctx = pool.acquire()
            connection = cast("AsyncmyConnection", await ctx.__aenter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        self._contexts[id(connection)] = ctx
        try:
            ensure_conn = self._config._ensure_connection
            await ensure_conn(connection)
        except BaseException:
            self._contexts.pop(id(connection), None)
            with contextlib.suppress(Exception):
                await ctx.__aexit__(None, None, None)
            raise
        return connection

    async def release_connection(self, _conn: "AsyncmyConnection", **kwargs: Any) -> None:
        ctx = self._contexts.pop(id(_conn), None)
        if ctx is None:
            return
        exc_type = kwargs.get("exc_type")
        try:
            if _conn is not None:
                try:
                    await _rollback_before_release(_conn)
                except BaseException:
                    if exc_type is None:
                        raise
                if self._config.driver_features.get("reset_session_on_release", False):
                    await _reset_session(self._config, _conn)
        finally:
            await ctx.__aexit__(exc_type, kwargs.get("exc_val"), kwargs.get("exc_tb"))


class AsyncmyConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for Asyncmy connections."""

    __slots__ = ("_ctx",)

    def __init__(self, config: "AsyncmyConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None

    async def __aenter__(self) -> AsyncmyConnection:
        try:
            pool = await self._config.provide_pool()
            ctx = pool.acquire()
            connection = cast("AsyncmyConnection", await ctx.__aenter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        self._ctx = ctx
        self._connection = connection
        try:
            ensure_conn = self._config._ensure_connection
            await ensure_conn(connection)
        except BaseException:
            self._connection = None
            self._ctx = None
            with contextlib.suppress(Exception):
                await ctx.__aexit__(None, None, None)
            raise
        return connection

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        conn = self._connection
        self._connection = None
        ctx = self._ctx
        self._ctx = None
        exit_result: bool | None = None
        try:
            if conn is not None:
                try:
                    await _rollback_before_release(conn)
                except BaseException:
                    if exc_type is None:
                        raise
                if self._config.driver_features.get("reset_session_on_release", False):
                    await _reset_session(self._config, conn)
        finally:
            if ctx is not None:
                exit_result = cast("bool | None", await ctx.__aexit__(exc_type, exc_val, exc_tb))
        return exit_result


@mypyc_attr(native_class=False)
class AsyncmyConfig(AsyncDatabaseConfig[AsyncmyConnection, "AsyncmyPool", AsyncmyDriver]):
    """Configuration for Asyncmy database connections."""

    __slots__ = ("_allow_multi_statements", "_initialized_connections", "_read_only", "_user_connection_hook")

    driver_type: ClassVar[type[AsyncmyDriver]] = AsyncmyDriver
    connection_type: "ClassVar[type[Any]]" = cast("type[Any]", AsyncmyConnection)
    supports_transactional_ddl: ClassVar[bool] = False
    supports_native_arrow_export: ClassVar[bool] = False
    supports_native_parquet_export: ClassVar[bool] = False
    supports_native_arrow_import: ClassVar[bool] = False
    supports_native_parquet_import: ClassVar[bool] = False
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: ClassVar[TypeCoercionCapabilities] = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[AsyncmyConnectionContext]]" = AsyncmyConnectionContext
    _session_factory_class: "ClassVar[type[_AsyncmySessionFactory]]" = _AsyncmySessionFactory
    _session_context_class: "ClassVar[type[AsyncmySessionContext]]" = AsyncmySessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "AsyncmyPoolParams | dict[str, Any] | None" = None,
        connection_instance: "AsyncmyPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "AsyncmyDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Asyncmy configuration.

        Args:
            connection_config: Connection and pool configuration parameters
            connection_instance: Existing pool instance to use
            migration_config: Migration configuration
            statement_config: Statement configuration override
            driver_features: Driver feature configuration (TypedDict or dict)
            bind_key: Optional unique identifier for this configuration
            extension_config: Extension-specific configuration
            observability_config: Adapter-level observability overrides for lifecycle hooks and observers
            **kwargs: Additional keyword arguments
        """
        connection_config = build_connection_config(connection_config)

        statement_config = statement_config or default_statement_config
        statement_config, features_dict = apply_driver_features(statement_config, driver_features)
        self._user_connection_hook: Callable[[AsyncmyConnection], Awaitable[None]] | None = features_dict.pop(
            "on_connection_create", None
        )
        replica_read_only = features_dict.pop("_replica_read_only", None)
        self._read_only: bool = (
            bool(kwargs.get("is_replica", False)) if replica_read_only is None else bool(replica_read_only)
        )
        raw_client_flag = connection_config.get("client_flag")
        self._allow_multi_statements: bool = bool(
            isinstance(raw_client_flag, int) and (raw_client_flag & _CLIENT_MULTI_STATEMENTS)
        )
        self._initialized_connections: WeakSet[Any] = WeakSet()

        features_dict.setdefault("enable_local_infile_bulk_load", connection_config["local_infile"])
        if features_dict.get("enable_local_infile_bulk_load") and not connection_config.get("local_infile"):
            msg = "enable_local_infile_bulk_load requires local_infile=True or allow_local_infile=True in connection_config."
            raise ImproperConfigurationError(msg)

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

    async def create_connection(self) -> AsyncmyConnection:
        """Open a standalone connection owned by the caller.

        The connection carries the same connection settings and creation hook
        the pool applies, consumes no pool slot, and must be closed by the caller.

        Returns:
            An Asyncmy connection instance.
        """
        pool_kwargs, connection_kwargs = _split_pool_config(self.connection_config)
        connection_kwargs.update({key: value for key, value in pool_kwargs.items() if key in _ASYNCMY_SHARED_POOL_KEYS})
        try:
            connection = await asyncmy.connect(**connection_kwargs)
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            await self._ensure_connection(connection)
        except BaseException:
            connection.close()
            raise
        return connection

    async def provide_pool(self, *args: Any, **kwargs: Any) -> "AsyncmyPool":
        """Provide async pool instance.

        Returns:
            The async connection pool.
        """
        return await super().provide_pool(*args, **kwargs)

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for Asyncmy types.

        Returns:
            Dictionary mapping type names to types.
        """

        namespace = super().get_signature_namespace()
        namespace.update({
            "AsyncmyConnectionContext": AsyncmyConnectionContext,
            "AsyncmyConnection": AsyncmyConnection,
            "AsyncmyConnectionParams": AsyncmyConnectionParams,
            "AsyncmyCursor": AsyncmyCursor,
            "AsyncmyDictCursor": AsyncmyDictCursor,
            "AsyncmyDriver": AsyncmyDriver,
            "AsyncmyDriverFeatures": AsyncmyDriverFeatures,
            "AsyncmyExceptionHandler": AsyncmyExceptionHandler,
            "AsyncmyPool": AsyncmyPool,
            "AsyncmyPoolParams": AsyncmyPoolParams,
            "AsyncmyRawCursor": AsyncmyRawCursor,
            "AsyncmySessionContext": AsyncmySessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return queue polling defaults for Asyncmy adapters."""

        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5, select_for_update=True, skip_locked=True)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return merge_derive_overrides(config, overrides, clear_pool_name=False)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        values = parse_mysql_replica_shorthand(spec_input)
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

    def _build_storage_capabilities(self) -> "StorageCapabilities":
        capabilities = super()._build_storage_capabilities()
        arrow_ready = self._dependency_available(ensure_pyarrow)
        capabilities["arrow_import_enabled"] = arrow_ready
        capabilities["arrow_export_enabled"] = arrow_ready
        capabilities["parquet_import_enabled"] = arrow_ready
        capabilities["parquet_export_enabled"] = arrow_ready
        return capabilities

    async def _create_pool(self) -> "AsyncmyPool":
        """Create the actual async connection pool.

        MySQL/MariaDB handle JSON types natively without requiring connection-level
        type handlers. JSON serialization is handled via type_coercion_map in the
        driver's statement_config (see driver.py).

        Future driver_features can be added here if needed.
        """
        try:
            return await asyncmy.create_pool(**_pool_config(self.connection_config))
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    async def _ensure_connection(self, connection: "AsyncmyConnection") -> None:
        """Disable implicit multi-statements and apply read-only / create hooks once per connection.

        Upstream ``asyncmy`` unconditionally ORs ``CLIENT.MULTI_STATEMENTS`` during the initial
        handshake without an opt-out keyword parameter. Unless ``CLIENT.MULTI_STATEMENTS`` is
        explicitly requested via ``connection_config["client_flag"]``, SQLSpec sends
        ``COM_SET_OPTION(MYSQL_OPTION_MULTI_STATEMENTS_OFF)`` once per physical connection and
        again after ``COM_RESET_CONNECTION`` so single-statement queries cannot smuggle stacked SQL.
        """
        if self._allow_multi_statements and not self._read_only and self._user_connection_hook is None:
            return
        if connection not in self._initialized_connections:
            if not self._allow_multi_statements:
                try:
                    await _disable_multi_statements(connection)
                except Exception as exc:
                    _raise_mapped_connection_error(exc)
                    raise
            if self._read_only:
                try:
                    async with AsyncmyCursor(connection) as cursor:
                        await cursor.execute("SET SESSION TRANSACTION READ ONLY")
                except Exception as exc:
                    _raise_mapped_connection_error(exc)
                    raise
            if self._user_connection_hook is not None:
                await self._user_connection_hook(connection)
            self._initialized_connections.add(connection)

    async def _close_pool(self) -> None:
        """Close the actual async connection pool."""
        if self.connection_instance:
            self.connection_instance.close()
            await self.connection_instance.wait_closed()
            self.connection_instance = None


_COM_SET_OPTION: Final[int] = 0x1B
_MYSQL_OPTION_MULTI_STATEMENTS_OFF: Final[bytes] = b"\x01\x00"
_CLIENT_MULTI_STATEMENTS: Final[int] = 1 << 16
_COM_RESET_CONNECTION: Final[int] = 0x1F


def _normalize_dsn_params(dsn_params: dict[str, Any]) -> dict[str, Any]:
    """Map supported MySQL DSN query keys and reject unsupported ones for asyncmy."""
    normalized = dict(dsn_params)
    socket_alias = normalized.pop("socket", None)
    if socket_alias is not None and "unix_socket" not in normalized:
        normalized["unix_socket"] = socket_alias
    if "ssl" in normalized and not isinstance(normalized["ssl"], Mapping):
        msg = "asyncmy DSN parameter 'ssl' is not supported as a scalar value; pass an ssl.SSLContext or mapping via connection_config."
        raise ImproperConfigurationError(msg)
    unsupported = sorted(key for key in normalized if key not in _ASYNCMY_SUPPORTED_DSN_KEYS)
    if unsupported:
        keys_display = ", ".join(unsupported)
        msg = f"Unsupported asyncmy DSN parameter(s): {keys_display}"
        raise ImproperConfigurationError(msg)
    user = pop_alias(normalized, ("user", "username"))
    if user is not None:
        normalized["user"] = user
    password = pop_alias(normalized, ("password", "passwd"))
    if password is not None:
        normalized["password"] = password
    database = pop_alias(normalized, ("database", "db"))
    if database is not None:
        normalized["database"] = database
    cursor_cls = pop_alias(normalized, ("cursor_cls", "cursor_class"))
    if cursor_cls is not None:
        normalized["cursor_cls"] = cursor_cls
    if "allow_local_infile" in normalized or "local_infile" in normalized:
        allow_local_infile = bool(normalized.pop("allow_local_infile", False))
        normalized["local_infile"] = bool(normalized.get("local_infile", False) or allow_local_infile)
    for bool_key in ("allow_public_key_retrieval", "enable_cleartext_plugin"):
        raw_value = normalized.get(bool_key)
        if isinstance(raw_value, str):
            normalized[bool_key] = parse_bool_option(bool_key, raw_value)
    return normalized


def _normalize_connection_config(connection_config: "Mapping[str, Any] | None") -> "dict[str, Any]":
    """Normalize SQLSpec asyncmy config keys before storing them."""
    config = normalize_connection_config(connection_config, none_significant_keys=("autocommit",))

    if "cursor_class" in config:
        cursor_class = config.pop("cursor_class")
        existing_cursor_cls = config.get("cursor_cls")
        if existing_cursor_cls is not None and existing_cursor_cls is not cursor_class:
            msg = "Asyncmy connection_config received conflicting 'cursor_cls' and legacy 'cursor_class' values."
            raise ImproperConfigurationError(msg)
        config["cursor_cls"] = cursor_class

    allow_local_infile = bool(config.pop("allow_local_infile", False))
    config["local_infile"] = bool(config.get("local_infile", False) or allow_local_infile)

    return config


def _split_pool_config(connection_config: "Mapping[str, Any]") -> "tuple[dict[str, Any], dict[str, Any]]":
    """Split pool constructor settings from connection settings."""
    pool_kwargs: dict[str, Any] = {}
    connection_kwargs: dict[str, Any] = {}

    for key, value in connection_config.items():
        if value is None and key != "autocommit":
            continue
        if key in _ASYNCMY_POOL_KEYS:
            pool_kwargs[key] = value
            continue
        connection_kwargs[key] = value

    return pool_kwargs, connection_kwargs


def _pool_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    pool_kwargs, connection_kwargs = _split_pool_config(connection_config)
    return {**connection_kwargs, **pool_kwargs}


def _is_autocommit_enabled(connection: Any) -> bool:
    """Return whether autocommit is active on an asyncmy connection."""
    get_autocommit = getattr(connection, "get_autocommit", None)
    if callable(get_autocommit):
        return bool(get_autocommit())
    return bool(getattr(connection, "autocommit_mode", False))


async def _disable_multi_statements(connection: Any) -> None:
    """Send ``COM_SET_OPTION(MYSQL_OPTION_MULTI_STATEMENTS_OFF)`` when supported by the connection."""
    execute_command = getattr(connection, "_execute_command", None)
    read_packet = getattr(connection, "read_packet", None)
    if not callable(execute_command) or not callable(read_packet):
        return
    result = execute_command(_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)
    if inspect.isawaitable(result):
        await result
    packet = read_packet()
    if inspect.isawaitable(packet):
        await packet


def _is_connection_closed(connection: Any) -> bool:
    """Return whether an asyncmy connection reports itself as closed."""
    connected = getattr(connection, "connected", None)
    if isinstance(connected, bool):
        return not connected
    return bool(getattr(connection, "closed", False))


async def _reset_session(config: Any, connection: Any) -> None:
    """Reset server session state on a released connection, closing it when the reset cannot complete.

    Sends ``COM_RESET_CONNECTION`` through the driver command path and re-runs connection
    initialization. Without a command path, or when the reset fails, the connection is closed
    so the pool opens a fresh one.
    """
    if _is_connection_closed(connection):
        return
    execute_command = getattr(connection, "_execute_command", None)
    read_ok_packet = getattr(connection, "_read_ok_packet", None)
    if not callable(execute_command) or not callable(read_ok_packet):
        with contextlib.suppress(Exception):
            connection.close()
        return
    try:
        result = execute_command(_COM_RESET_CONNECTION, b"")
        if inspect.isawaitable(result):
            await result
        result = read_ok_packet()
        if inspect.isawaitable(result):
            await result
        config._initialized_connections.discard(connection)
        await config._ensure_connection(connection)
    except Exception:
        with contextlib.suppress(Exception):
            connection.close()


async def _rollback_before_release(connection: Any) -> None:
    """Roll back open work before pool release and close the connection when rollback fails."""
    if _is_connection_closed(connection) or _is_autocommit_enabled(connection):
        return
    try:
        await connection.rollback()
    except BaseException:
        with contextlib.suppress(Exception):
            connection.close()
        raise


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, AsyncmyMySQLError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
