"""aiomysql database configuration."""

import contextlib
import inspect
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast
from weakref import WeakSet

from mypy_extensions import mypyc_attr

from sqlspec.adapters.aiomysql._typing import (
    AiomysqlConnection,
    AiomysqlCursor,
    AiomysqlDictCursor,
    AiomysqlModule,
    AiomysqlPool,
    AiomysqlPymysqlMySQLError,
    AiomysqlRawCursor,
    AiomysqlSessionContext,
)
from sqlspec.adapters.aiomysql.core import (
    apply_driver_features,
    create_mapped_exception,
    default_statement_config,
    merge_derive_overrides,
    parse_mysql_replica_shorthand,
)
from sqlspec.adapters.aiomysql.driver import AiomysqlDriver, AiomysqlExceptionHandler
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
from sqlspec.utils._config_aliases import pop_alias
from sqlspec.utils.config_tools import normalize_connection_config, parse_mysql_dsn

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from ssl import SSLContext
    from types import TracebackType

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig


__all__ = (
    "AiomysqlConfig",
    "AiomysqlConnectionParams",
    "AiomysqlDriverFeatures",
    "AiomysqlPoolParams",
    "build_connection_config",
)

_COM_SET_OPTION: Final[int] = 0x1B
_MYSQL_OPTION_MULTI_STATEMENTS_OFF: Final[bytes] = b"\x01\x00"
_CLIENT_MULTI_STATEMENTS: Final[int] = 1 << 16
_COM_RESET_CONNECTION: Final[int] = 0x1F
_POOL_ONLY_CONFIG_KEYS: Final = frozenset({"maxsize", "minsize", "pool_recycle"})
_AIOMYSQL_SUPPORTED_DSN_KEYS: Final[frozenset[str]] = frozenset({
    "allow_local_infile",
    "auth_plugin",
    "autocommit",
    "charset",
    "client_flag",
    "connect_timeout",
    "cursor_class",
    "cursorclass",
    "database",
    "db",
    "echo",
    "host",
    "init_command",
    "local_infile",
    "maxsize",
    "minsize",
    "passwd",
    "password",
    "pool_recycle",
    "port",
    "program_name",
    "read_default_file",
    "read_default_group",
    "server_public_key",
    "sql_mode",
    "ssl",
    "unix_socket",
    "use_unicode",
    "user",
    "username",
})
aiomysql: "AiomysqlModule" = cast("AiomysqlModule", AiomysqlModule)


class AiomysqlConnectionParams(TypedDict):
    """aiomysql connection parameters.

    PyMySQL-only flat TLS and read/write timeout kwargs are intentionally excluded
    until aiomysql accepts them at runtime.
    """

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
    passwd: NotRequired[str]
    """Legacy PyMySQL/aiomysql alias for ``password``."""
    db: NotRequired[str]
    """Default schema/database selected upon connecting."""
    database: NotRequired[str]
    """Alias normalized to ``db`` when ``db`` is omitted."""
    port: NotRequired[int]
    """MySQL/MariaDB TCP port (defaults to ``3306``)."""
    unix_socket: NotRequired[str]
    """Filesystem path to a local MySQL Unix domain socket."""
    charset: NotRequired[str]
    """Connection character set (defaults to ``'utf8mb4'``)."""
    connect_timeout: NotRequired[int | float | None]
    """TCP connection establishment timeout in seconds."""
    read_default_file: NotRequired[str]
    """Path to a MySQL ``my.cnf`` option file."""
    read_default_group: NotRequired[str]
    """Option group name read from ``read_default_file``."""
    autocommit: NotRequired[bool | None]
    """Enable MySQL autocommit mode on new connections."""
    allow_local_infile: NotRequired[bool]
    """Alias enabling client-side ``LOAD DATA LOCAL INFILE`` transfers."""
    echo: NotRequired[bool]
    """Log executed SQL statements through ``aiomysql``."""
    local_infile: NotRequired[bool]
    """Permit client-side ``LOAD DATA LOCAL INFILE`` transfers."""
    ssl: NotRequired["SSLContext"]
    """Configured ``ssl.SSLContext`` used for TLS connections."""
    sql_mode: NotRequired[str]
    """Session ``sql_mode`` string applied at connection startup."""
    init_command: NotRequired[str]
    """SQL statement executed immediately after authentication."""
    conv: NotRequired["dict[int, Callable[[bytes], Any]] | dict[int, type[Any]] | Mapping[int, Any]"]
    """Custom PyMySQL/aiomysql type decoder mapping."""
    use_unicode: NotRequired[bool | None]
    """Decode text columns into Python ``str`` values (defaults to ``True``)."""
    client_flag: NotRequired[int]
    """Bitmask of MySQL ``CLIENT_*`` capability flags."""
    cursorclass: NotRequired[type["AiomysqlRawCursor"] | type["AiomysqlDictCursor"]]
    """Default ``aiomysql`` cursor class instantiated by ``conn.cursor()``."""
    cursor_class: NotRequired[type["AiomysqlRawCursor"] | type["AiomysqlDictCursor"]]
    """Alias normalized to ``cursorclass``."""
    auth_plugin: NotRequired[str]
    """Explicit client authentication plugin name (such as ``caching_sha2_password``)."""
    program_name: NotRequired[str]
    """Application name reported in MySQL connection attributes."""
    server_public_key: NotRequired[str | bytes]
    """Server RSA public key PEM for SHA-256 password exchange."""
    loop: NotRequired[Any]
    """Explicit ``asyncio`` event loop passed to ``aiomysql``."""
    extra: NotRequired[Mapping[str, Any]]
    """Additional keyword arguments forwarded to ``aiomysql.connect``. Explicit options take precedence."""


class AiomysqlPoolParams(AiomysqlConnectionParams):
    """aiomysql pool parameters."""

    minsize: NotRequired[int]
    """Minimum number of open connections maintained in ``aiomysql.Pool``."""
    maxsize: NotRequired[int]
    """Maximum number of concurrent connections allowed in ``aiomysql.Pool``."""
    pool_recycle: NotRequired[int]
    """Maximum connection age in seconds before recycling pooled connections."""


class AiomysqlDriverFeatures(TypedDict):
    """Optional aiomysql driver feature flags for JSON serialization, bulk loading, and events."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[AiomysqlConnection], Awaitable[None]]]"
    """Async callback invoked once per physical ``aiomysql`` connection acquired from the pool."""
    reset_session_on_release: NotRequired[bool]
    """Send ``COM_RESET_CONNECTION`` and re-initialize each connection when it is released (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole MySQL/MariaDB backend)."""
    enable_local_infile_bulk_load: NotRequired[bool]
    """Use ``LOAD DATA LOCAL INFILE`` for ``load_from_arrow`` when local infile is enabled."""


def build_connection_config(
    connection_config: "AiomysqlPoolParams | dict[str, Any] | Mapping[str, Any] | None",
) -> dict[str, Any]:
    """Normalize aiomysql connection configuration, parsing DSN and mapping aliases."""
    config = normalize_connection_config(connection_config)
    dsn = pop_alias(config, ("dsn", "url", "connection_string"))
    user = pop_alias(config, ("user", "username"))
    if user is not None:
        config["user"] = user
    password = pop_alias(config, ("password", "passwd"))
    if password is not None:
        config["password"] = password
    db = pop_alias(config, ("db", "database"))
    if db is not None:
        config["db"] = db
    if dsn is not None and isinstance(dsn, str):
        dsn_params = _normalize_dsn_params(parse_mysql_dsn(dsn))
        for key, value in dsn_params.items():
            config.setdefault(key, value)
    if "port" in config and config["port"] is None:
        config.pop("port")
    if config.get("read_default_group") and not config.get("read_default_file"):
        msg = "aiomysql parameter 'read_default_group' requires 'read_default_file'."
        raise ImproperConfigurationError(msg)
    if not config.get("read_default_file"):
        config.setdefault("host", "localhost")
        config.setdefault("port", 3306)
        config.setdefault("charset", "utf8mb4")
    return _normalize_local_infile(config)


class _AiomysqlSessionFactory(AsyncPoolSessionFactory):
    """Session factory for aiomysql connections.

    The ``_contexts`` dictionary maps connection IDs to pool acquire contexts
    to track and release connections safely across concurrent session checkouts
    from the same factory instance.
    """

    __slots__ = ("_contexts",)

    def __init__(self, config: "AiomysqlConfig") -> None:
        super().__init__(config)
        self._contexts: dict[int, Any] = {}

    async def acquire_connection(self) -> "AiomysqlConnection":
        try:
            pool = await self._config.provide_pool()
            ctx = pool.acquire()
            connection = cast("AiomysqlConnection", await ctx.__aenter__())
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

    async def release_connection(self, _conn: "AiomysqlConnection", **kwargs: Any) -> None:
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


class AiomysqlConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for aiomysql connections."""

    __slots__ = ("_ctx",)

    def __init__(self, config: "AiomysqlConfig") -> None:
        super().__init__(config)
        self._ctx: Any = None
        self._connection: AiomysqlConnection | None = None

    async def __aenter__(self) -> AiomysqlConnection:
        try:
            pool = await self._config.provide_pool()
            ctx = pool.acquire()
            connection = cast("AiomysqlConnection", await ctx.__aenter__())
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
class AiomysqlConfig(AsyncDatabaseConfig[AiomysqlConnection, "AiomysqlPool", AiomysqlDriver]):
    """Configuration for aiomysql database connections."""

    __slots__ = ("_allow_multi_statements", "_initialized_connections", "_read_only", "_user_connection_hook")

    driver_type: ClassVar[type[AiomysqlDriver]] = AiomysqlDriver
    connection_type: "ClassVar[type[Any]]" = cast("type[Any]", AiomysqlConnection)
    supports_transactional_ddl: ClassVar[bool] = False
    supports_native_arrow_export: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = True
    supports_native_arrow_import: ClassVar[bool] = True
    supports_native_parquet_import: ClassVar[bool] = True
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: ClassVar[TypeCoercionCapabilities] = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[AiomysqlConnectionContext]]" = AiomysqlConnectionContext
    _session_factory_class: "ClassVar[type[_AiomysqlSessionFactory]]" = _AiomysqlSessionFactory
    _session_context_class: "ClassVar[type[AiomysqlSessionContext]]" = AiomysqlSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "AiomysqlPoolParams | dict[str, Any] | None" = None,
        connection_instance: "AiomysqlPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "AiomysqlDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize aiomysql configuration.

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
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)
        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[AiomysqlConnection], Awaitable[None]] | None = features_dict.pop(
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

    async def create_connection(self) -> AiomysqlConnection:
        """Open a standalone connection owned by the caller.

        The connection carries the same connection settings and creation hook
        the pool applies, consumes no pool slot, and must be closed by the caller.

        Returns:
            An aiomysql connection instance.
        """
        try:
            connection = await aiomysql.connect(**self._connection_kwargs())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            await self._ensure_connection(connection)
        except BaseException:
            connection.close()
            raise
        return connection

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for aiomysql types.

        Returns:
            Dictionary mapping type names to types.
        """

        namespace = super().get_signature_namespace()
        namespace.update({
            "AiomysqlConnectionContext": AiomysqlConnectionContext,
            "AiomysqlConnection": AiomysqlConnection,
            "AiomysqlConnectionParams": AiomysqlConnectionParams,
            "AiomysqlCursor": AiomysqlCursor,
            "AiomysqlDictCursor": AiomysqlDictCursor,
            "AiomysqlDriver": AiomysqlDriver,
            "AiomysqlDriverFeatures": AiomysqlDriverFeatures,
            "AiomysqlExceptionHandler": AiomysqlExceptionHandler,
            "AiomysqlPool": AiomysqlPool,
            "AiomysqlPoolParams": AiomysqlPoolParams,
            "AiomysqlRawCursor": AiomysqlRawCursor,
            "AiomysqlSessionContext": AiomysqlSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return queue polling defaults for aiomysql adapters."""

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

    async def _create_pool(self) -> "AiomysqlPool":
        """Create the actual async connection pool.

        MySQL/MariaDB handle JSON types natively without requiring connection-level
        type handlers. JSON serialization is handled via type_coercion_map in the
        driver's statement_config (see driver.py).
        """
        try:
            return cast("AiomysqlPool", await aiomysql.create_pool(**self._pool_kwargs()))
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def _connection_kwargs(self) -> "dict[str, Any]":
        """Return aiomysql.connect-compatible kwargs without pool-only settings."""
        return _normalize_connection_kwargs(self.connection_config)

    def _pool_kwargs(self) -> "dict[str, Any]":
        """Return aiomysql.create_pool kwargs with normalized connection settings."""
        pool_kwargs = self._connection_kwargs()
        for key in _POOL_ONLY_CONFIG_KEYS:
            if key in self.connection_config:
                pool_kwargs[key] = self.connection_config[key]
        return pool_kwargs

    async def _ensure_connection(self, connection: "AiomysqlConnection") -> None:
        """Disable implicit multi-statements and apply read-only / create hooks once per connection.

        Upstream ``aiomysql`` unconditionally ORs ``CLIENT.MULTI_STATEMENTS`` during the initial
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
                    async with AiomysqlCursor(connection) as cursor:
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


def _normalize_dsn_params(dsn_params: dict[str, Any]) -> dict[str, Any]:
    """Map supported MySQL DSN query keys and reject unsupported ones for aiomysql."""
    normalized = dict(dsn_params)
    socket_alias = normalized.pop("socket", None)
    if socket_alias is not None and "unix_socket" not in normalized:
        normalized["unix_socket"] = socket_alias
    if "ssl" in normalized and not isinstance(normalized["ssl"], Mapping):
        msg = "aiomysql DSN parameter 'ssl' is not supported as a scalar value; pass an ssl.SSLContext via connection_config."
        raise ImproperConfigurationError(msg)
    unsupported = sorted(key for key in normalized if key not in _AIOMYSQL_SUPPORTED_DSN_KEYS)
    if unsupported:
        keys_display = ", ".join(unsupported)
        msg = f"Unsupported aiomysql DSN parameter(s): {keys_display}"
        raise ImproperConfigurationError(msg)
    user = pop_alias(normalized, ("user", "username"))
    if user is not None:
        normalized["user"] = user
    password = pop_alias(normalized, ("password", "passwd"))
    if password is not None:
        normalized["password"] = password
    db = pop_alias(normalized, ("db", "database"))
    if db is not None:
        normalized["db"] = db
    cursorclass = pop_alias(normalized, ("cursorclass", "cursor_class"))
    if cursorclass is not None:
        normalized["cursorclass"] = cursorclass
    return normalized


def _normalize_local_infile(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Normalize aiomysql local-infile aliases to the native connection flag."""
    config = dict(connection_config)

    config.pop("enable_local_infile", None)
    allow_local_infile = bool(config.pop("allow_local_infile", False))
    config["local_infile"] = bool(config.get("local_infile", False) or allow_local_infile)
    return config


def _normalize_connection_kwargs(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build aiomysql.connect-compatible kwargs from SQLSpec connection config."""
    config = _normalize_local_infile(connection_config)

    for key in _POOL_ONLY_CONFIG_KEYS:
        config.pop(key, None)

    cursorclass = pop_alias(config, ("cursorclass", "cursor_class"))
    if cursorclass is not None:
        config["cursorclass"] = cursorclass

    db = pop_alias(config, ("db", "database"))
    if db is not None:
        config["db"] = db

    password = pop_alias(config, ("password", "passwd"))
    if password is not None:
        config["password"] = password

    if "port" in config and config["port"] is None:
        config.pop("port")

    return config


def _is_autocommit_enabled(connection: Any) -> bool:
    """Return whether autocommit is active on an aiomysql connection."""
    get_autocommit = getattr(connection, "get_autocommit", None)
    if callable(get_autocommit):
        return bool(get_autocommit())
    return bool(getattr(connection, "autocommit_mode", False))


async def _disable_multi_statements(connection: Any) -> None:
    """Send ``COM_SET_OPTION(MYSQL_OPTION_MULTI_STATEMENTS_OFF)`` when supported by the connection."""
    execute_command = getattr(connection, "_execute_command", None)
    read_packet = getattr(connection, "_read_packet", None)
    if not callable(execute_command) or not callable(read_packet):
        return
    result = execute_command(_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)
    if inspect.isawaitable(result):
        await result
    packet = read_packet()
    if inspect.isawaitable(packet):
        await packet


async def _reset_session(config: Any, connection: Any) -> None:
    """Reset server session state on a released connection, closing it when the reset cannot complete.

    Sends ``COM_RESET_CONNECTION`` through the driver command path and re-runs connection
    initialization. Without a command path, or when the reset fails, the connection is closed
    so the pool opens a fresh one.
    """
    if getattr(connection, "closed", False):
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
    if getattr(connection, "closed", False) or _is_autocommit_enabled(connection):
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
    if isinstance(exc, AiomysqlPymysqlMySQLError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
