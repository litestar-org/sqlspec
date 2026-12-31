"""MysqlConnector database configuration."""

import contextlib
import math
from collections.abc import Callable, Mapping
from inspect import isawaitable
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast
from weakref import WeakSet

from sqlspec.adapters.mysqlconnector._typing import (
    MysqlConnectorAio,
    MysqlConnectorAsyncConnection,
    MysqlConnectorAsyncCursor,
    MysqlConnectorAsyncPool,
    MysqlConnectorAsyncSessionContext,
    MysqlConnectorConnectionPool,
    MysqlConnectorError,
    MysqlConnectorMysqlModule,
    MysqlConnectorSyncConnection,
    MysqlConnectorSyncCursor,
    MysqlConnectorSyncSessionContext,
)
from sqlspec.adapters.mysqlconnector.core import (
    apply_driver_features,
    create_mapped_exception,
    default_statement_config,
    merge_derive_overrides,
    parse_mysql_replica_shorthand,
)
from sqlspec.adapters.mysqlconnector.driver import (
    MysqlConnectorAsyncDriver,
    MysqlConnectorAsyncExceptionHandler,
    MysqlConnectorSyncDriver,
    MysqlConnectorSyncExceptionHandler,
)
from sqlspec.config import AsyncDatabaseConfig, ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver import (
    AsyncPoolConnectionContext,
    AsyncPoolSessionFactory,
    SyncPoolConnectionContext,
    SyncPoolSessionFactory,
)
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
    from collections.abc import Awaitable
    from types import TracebackType

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig


__all__ = (
    "MysqlConnectorAsyncConfig",
    "MysqlConnectorAsyncConnectionParams",
    "MysqlConnectorCursorParams",
    "MysqlConnectorDriverFeatures",
    "MysqlConnectorFailoverTarget",
    "MysqlConnectorPoolParams",
    "MysqlConnectorSyncConfig",
    "MysqlConnectorSyncConnectionParams",
    "build_connection_config",
)
mysql: "MysqlConnectorMysqlModule" = cast("MysqlConnectorMysqlModule", MysqlConnectorMysqlModule)
mysqlconnector_aio: "MysqlConnectorAio" = MysqlConnectorAio


MysqlConnectorClientFlags = int | list[int] | tuple[int, ...]
MysqlConnectorPathSequence = str | list[str] | tuple[str, ...]
MysqlConnectorStringSequence = list[str] | tuple[str, ...]


class MysqlConnectorFailoverTarget(TypedDict):
    """Connector/Python failover target parameters."""

    host: NotRequired[str]
    """Failover MySQL server hostname or IP address."""
    user: NotRequired[str]
    """Account username for the failover host."""
    password: NotRequired[str]
    """Account password for the failover host."""
    database: NotRequired[str]
    """Target database name on the failover host."""
    port: NotRequired[int]
    """MySQL TCP port on the failover host."""
    unix_socket: NotRequired[str]
    """Unix socket path on the failover target."""
    pool_name: NotRequired[str]
    """Pool identifier used if the failover entry initializes a Connector/Python pool."""
    pool_size: NotRequired[int]
    """Pool size used if the failover entry initializes a Connector/Python pool."""


class MysqlConnectorCursorParams(TypedDict):
    """Connector/Python cursor parameters routed by SQLSpec."""

    buffered: NotRequired[bool]
    """Fetch the complete result set client-side immediately after query execution."""
    raw: NotRequired[bool]
    """Return raw MySQL wire bytes without Python type conversion."""
    dictionary: NotRequired[bool]
    """Return rows from raw cursors as column-keyed dictionaries."""
    prepared: NotRequired[bool]
    """Execute statements through the MySQL binary prepared-statement protocol."""
    cursor_class: NotRequired[type[Any]]
    """Custom ``MySQLCursor`` subclass passed to ``connection.cursor()``."""


class _MysqlConnectorBaseConnectionParams(TypedDict):
    """Common Connector/Python connection parameters."""

    host: NotRequired[str]
    """MySQL server hostname or IP address (defaults to ``'localhost'``)."""
    user: NotRequired[str]
    """Database account username."""
    username: NotRequired[str]
    """Alias normalized to ``user`` when ``user`` is omitted."""
    password: NotRequired[str]
    """Primary password for ``user``."""
    passwd: NotRequired[str]
    """Legacy Connector/Python alias for ``password``."""
    password1: NotRequired[str]
    """First authentication factor password for multi-factor MySQL accounts."""
    password2: NotRequired[str]
    """Second authentication factor password or token for MFA accounts."""
    password3: NotRequired[str]
    """Third authentication factor password or token for MFA accounts."""
    database: NotRequired[str]
    """Default schema/database selected upon connecting."""
    db: NotRequired[str]
    """Alias normalized to ``database`` when ``database`` is omitted."""
    port: NotRequired[int]
    """MySQL server TCP port (defaults to ``3306``)."""
    unix_socket: NotRequired[str]
    """Filesystem path to a local MySQL Unix domain socket."""
    conn_attrs: NotRequired[dict[str, str]]
    """Custom key/value attributes exposed in ``performance_schema.session_connect_attrs``."""
    init_command: NotRequired[str]
    """SQL statement executed immediately after establishing a connection."""
    auth_plugin: NotRequired[str]
    """Default client authentication plugin name (such as ``caching_sha2_password``)."""
    webauthn_callback: NotRequired[Callable[[str], None] | str]
    """Callback invoked during FIDO/WebAuthn challenge-response authentication."""
    openid_token_file: NotRequired[str]
    """Path to a file containing an OpenID Connect identity token."""
    use_unicode: NotRequired[bool]
    """Decode character columns into Python ``str`` values (defaults to ``True``)."""
    charset: NotRequired[str]
    """Connection character set (defaults to ``'utf8mb4'``)."""
    collation: NotRequired[str]
    """Connection collation paired with ``charset``."""
    autocommit: NotRequired[bool]
    """Enable MySQL autocommit mode outside explicit transactions."""
    time_zone: NotRequired[str]
    """Session ``time_zone`` offset or named zone set on connect."""
    sql_mode: NotRequired[str]
    """Session ``sql_mode`` flags applied at connection startup."""
    get_warnings: NotRequired[bool]
    """Automatically fetch MySQL warnings after each statement."""
    raise_on_warnings: NotRequired[bool]
    """Raise a Python exception whenever the server reports a SQL warning."""
    connection_timeout: NotRequired[int]
    """Non-negative connection establishment timeout in integer seconds."""
    connect_timeout: NotRequired[int]
    """Alias for ``connection_timeout`` in non-negative integer seconds."""
    read_timeout: NotRequired[int]
    """Non-negative socket read timeout in integer seconds for server responses."""
    write_timeout: NotRequired[int]
    """Non-negative socket write timeout in integer seconds for outgoing packets."""
    client_flags: NotRequired[MysqlConnectorClientFlags]
    """MySQL ``ClientFlag`` bitmask or sequence of capability flags."""
    buffered: NotRequired[bool]
    """Default ``buffered`` cursor setting across statements on the connection."""
    raw: NotRequired[bool]
    """Default ``raw`` cursor setting returning unconverted wire bytes."""
    consume_results: NotRequired[bool]
    """Automatically drain unread cursor result sets before closing or reusing cursors."""
    tls_versions: NotRequired[MysqlConnectorStringSequence]
    """Permitted TLS protocol versions (such as ``['TLSv1.2', 'TLSv1.3']``)."""
    tls_ciphersuites: NotRequired[MysqlConnectorStringSequence]
    """Allowed TLS cipher suite names."""
    ssl_ca: NotRequired[str]
    """Path to the PEM CA bundle file used for server certificate verification."""
    ssl_cert: NotRequired[str]
    """Path to the client TLS certificate file."""
    ssl_key: NotRequired[str]
    """Path to the client TLS private key file."""
    ssl_disabled: NotRequired[bool]
    """Disable TLS encryption completely when ``True``."""
    ssl_verify_cert: NotRequired[bool]
    """Validate the server TLS certificate chain against ``ssl_ca``."""
    ssl_verify_identity: NotRequired[bool]
    """Verify that the server TLS certificate subject/SAN matches ``host``."""
    dns_srv: NotRequired[bool]
    """Resolve ``host`` as a DNS SRV record for multi-endpoint discovery."""
    kerberos_auth_mode: NotRequired[Literal["SSPI", "GSSAPI"]]
    """Kerberos client library mode on Windows (``SSPI`` or ``GSSAPI``)."""
    krb_service_principal: NotRequired[str]
    """Kerberos service principal name for ``authentication_kerberos_client``."""
    oci_config_file: NotRequired[str]
    """Path to an Oracle Cloud Infrastructure SDK configuration file for IAM auth."""
    oci_config_profile: NotRequired[str]
    """Profile section within ``oci_config_file``."""
    compress: NotRequired[bool]
    """Enable zlib packet compression on the MySQL wire protocol."""
    converter_class: NotRequired[type[Any]]
    """Custom ``MySQLConverterBase`` subclass converting Python and MySQL values."""
    converter_str_fallback: NotRequired[bool]
    """Serialize unsupported Python types via ``str(value)`` inside the converter."""
    failover: NotRequired[list[MysqlConnectorFailoverTarget] | tuple[MysqlConnectorFailoverTarget, ...]]
    """Ordered sequence of ``MysqlConnectorFailoverTarget`` server definitions."""
    option_files: NotRequired[MysqlConnectorPathSequence]
    """MySQL ``my.cnf`` / ``my.ini`` option file path or paths to load."""
    option_groups: NotRequired[MysqlConnectorStringSequence]
    """Option group names read from ``option_files``."""
    allow_local_infile: NotRequired[bool]
    """Permit ``LOAD DATA LOCAL INFILE`` client file uploads."""
    local_infile: NotRequired[bool]
    """Alias enabling ``LOAD DATA LOCAL INFILE`` transfers."""
    allow_local_infile_in_path: NotRequired[str]
    """Restrict ``LOAD DATA LOCAL INFILE`` uploads to files beneath this directory."""
    use_pure: NotRequired[bool]
    """Force the pure-Python Connector/Python implementation instead of the C extension."""
    dsn: NotRequired[str]
    """MySQL connection URI parsed by SQLSpec into Connector/Python keyword arguments."""
    url: NotRequired[str]
    """Connection URL alias parsed identically to ``dsn``."""
    connection_string: NotRequired[str]
    """Connection string alias parsed identically to ``dsn``."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``mysql.connector.connect``. Explicit options take precedence."""


class MysqlConnectorSyncConnectionParams(_MysqlConnectorBaseConnectionParams):
    """MysqlConnector sync connection parameters."""

    force_ipv6: NotRequired[bool]
    """Prefer IPv6 addresses when a hostname resolves to both IPv4 and IPv6."""
    ssl_cipher: NotRequired[str]
    """Deprecated TLS cipher specification string (sync connections only)."""
    pool_name: NotRequired[str]
    """Identifier assigned to the native ``MySQLConnectionPool``."""
    pool_size: NotRequired[int]
    """Number of connections maintained by ``MySQLConnectionPool`` (max ``32`` by default)."""
    pool_reset_session: NotRequired[bool]
    """Reset session variables when returning a connection to ``MySQLConnectionPool``."""


class MysqlConnectorPoolParams(MysqlConnectorSyncConnectionParams):
    """MysqlConnector pooling parameters.

    Note: pool_name, pool_size, and pool_reset_session are inherited from
    MysqlConnectorSyncConnectionParams.
    """


class MysqlConnectorAsyncConnectionParams(_MysqlConnectorBaseConnectionParams):
    """MysqlConnector async connection parameters."""

    pool_name: NotRequired[str]
    """Identifier assigned to the async connection pool."""
    pool_size: NotRequired[int]
    """Maximum number of connections managed by the async pool."""
    pool_reset_session: NotRequired[bool]
    """Reset session state when releasing a connection back to the async pool."""


class MysqlConnectorDriverFeatures(TypedDict):
    """Optional Connector/Python driver feature flags, cursor options, and bulk-load settings."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[..., Any]]"
    """Sync or async callback invoked when a physical or session-reset connection is acquired."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole MySQL backend)."""
    cursor_options: NotRequired[MysqlConnectorCursorParams]
    """Default ``MysqlConnectorCursorParams`` forwarded to ``connection.cursor()``."""
    enable_local_infile_bulk_load: NotRequired[bool]
    """Route ``load_from_arrow`` through ``LOAD DATA LOCAL INFILE`` when local infile is enabled."""


_MYSQLCONNECTOR_SUPPORTED_DSN_KEYS: Final[frozenset[str]] = frozenset({
    "allow_local_infile",
    "allow_local_infile_in_path",
    "auth_plugin",
    "autocommit",
    "buffered",
    "charset",
    "client_flags",
    "collation",
    "compress",
    "connect_timeout",
    "connection_timeout",
    "consume_results",
    "converter_str_fallback",
    "database",
    "db",
    "dns_srv",
    "force_ipv6",
    "get_warnings",
    "host",
    "init_command",
    "kerberos_auth_mode",
    "krb_service_principal",
    "local_infile",
    "oci_config_file",
    "oci_config_profile",
    "openid_token_file",
    "option_files",
    "option_groups",
    "passwd",
    "password",
    "password1",
    "password2",
    "password3",
    "pool_name",
    "pool_reset_session",
    "pool_size",
    "port",
    "raise_on_warnings",
    "raw",
    "read_default_file",
    "read_default_group",
    "read_timeout",
    "sql_mode",
    "ssl_ca",
    "ssl_cert",
    "ssl_cipher",
    "ssl_disabled",
    "ssl_key",
    "ssl_verify_cert",
    "ssl_verify_identity",
    "time_zone",
    "tls_ciphersuites",
    "tls_versions",
    "unix_socket",
    "use_pure",
    "use_unicode",
    "user",
    "username",
    "write_timeout",
})


_MYSQLCONNECTOR_TIMEOUT_KEYS: Final[tuple[str, ...]] = ("connection_timeout", "read_timeout", "write_timeout")


def build_connection_config(
    connection_config: "MysqlConnectorPoolParams | MysqlConnectorAsyncConnectionParams | Mapping[str, Any] | None",
) -> dict[str, Any]:
    """Normalize mysqlconnector connection configuration mapping, parsing any DSN and applying overrides."""
    config = normalize_connection_config(connection_config)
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
    connection_timeout = pop_alias(config, ("connection_timeout", "connect_timeout"))
    if connection_timeout is not None:
        config["connection_timeout"] = connection_timeout
    option_files = pop_alias(config, ("option_files", "read_default_file"))
    if option_files is not None:
        config["option_files"] = option_files
    option_groups = pop_alias(config, ("option_groups", "read_default_group"))
    if option_groups is not None:
        config["option_groups"] = option_groups
    _validate_int_timeouts(config, allow_integral_float=False)
    if dsn is not None and isinstance(dsn, str):
        dsn_params = _normalize_dsn_params(parse_mysql_dsn(dsn))
        for key, value in dsn_params.items():
            config.setdefault(key, value)
    if config.get("dns_srv"):
        if config.get("port") is not None:
            msg = "mysql-connector cannot combine 'port' with 'dns_srv=True'."
            raise ImproperConfigurationError(msg)
        config.pop("port", None)
    has_option_file = bool(config.get("option_files"))
    if config.get("option_groups") and not has_option_file:
        msg = "mysql-connector parameter 'option_groups' requires 'option_files' (or 'read_default_file')."
        raise ImproperConfigurationError(msg)
    if not has_option_file:
        config.setdefault("host", "localhost")
        if not config.get("dns_srv"):
            config.setdefault("port", 3306)
        config.setdefault("charset", "utf8mb4")
    has_local_infile_arg = "local_infile" in config or "allow_local_infile" in config
    raw_local_infile = config.pop("local_infile", None)
    if has_option_file and not has_local_infile_arg:
        return config
    if has_option_file and raw_local_infile is None and config.get("allow_local_infile") is None:
        config.pop("allow_local_infile", None)
        return config
    config["allow_local_infile"] = bool(config.get("allow_local_infile") or raw_local_infile)
    return config


class MysqlConnectorSyncConnectionContext(SyncPoolConnectionContext):
    """Context manager for mysql-connector sync connections."""

    __slots__ = ("_connection",)

    def __init__(self, config: "MysqlConnectorSyncConfig") -> None:
        super().__init__(config)
        self._connection: MysqlConnectorSyncConnection | None = None

    def __enter__(self) -> MysqlConnectorSyncConnection:
        self._connection = self._config._acquire_sync_connection()
        return cast("MysqlConnectorSyncConnection", self._connection)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        if self._connection is not None:
            conn = self._connection
            self._connection = None
            _rollback_before_release_sync(conn, exc_type)
        return None


class _MysqlConnectorSyncSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ("_connection",)

    def __init__(self, config: "MysqlConnectorSyncConfig") -> None:
        super().__init__(config)
        self._connection: MysqlConnectorSyncConnection | None = None

    def acquire_connection(self) -> MysqlConnectorSyncConnection:
        self._connection = self._config._acquire_sync_connection()
        return cast("MysqlConnectorSyncConnection", self._connection)

    def release_connection(self, _conn: MysqlConnectorSyncConnection, **kwargs: Any) -> None:
        if self._connection is None:
            return
        conn = self._connection
        self._connection = None
        _rollback_before_release_sync(conn, kwargs.get("exc_type"))


class MysqlConnectorAsyncConnectionContext(AsyncPoolConnectionContext):
    """Async context manager for mysql-connector async connections."""

    __slots__ = ()

    async def __aenter__(self) -> MysqlConnectorAsyncConnection:
        self._connection = await self._config._acquire_async_connection()
        return cast("MysqlConnectorAsyncConnection", self._connection)

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        if self._connection is not None:
            conn = self._connection
            self._connection = None
            await _rollback_before_release_async(conn, exc_type)
        return None


class _MysqlConnectorAsyncSessionConnectionHandler(AsyncPoolSessionFactory):
    __slots__ = ()

    async def acquire_connection(self) -> MysqlConnectorAsyncConnection:
        self._connection = await self._config._acquire_async_connection()
        return cast("MysqlConnectorAsyncConnection", self._connection)

    async def release_connection(self, _conn: MysqlConnectorAsyncConnection, **kwargs: Any) -> None:
        if self._connection is None:
            return
        conn = self._connection
        self._connection = None
        await _rollback_before_release_async(conn, kwargs.get("exc_type"))


_POOL_ONLY_CONFIG_KEYS: Final[frozenset[str]] = frozenset({"pool_name", "pool_size", "pool_reset_session"})


class MysqlConnectorSyncConfig(
    SyncDatabaseConfig[MysqlConnectorSyncConnection, "MysqlConnectorConnectionPool", MysqlConnectorSyncDriver]
):
    """Configuration for mysql-connector synchronous MySQL connections."""

    driver_type: ClassVar[type[MysqlConnectorSyncDriver]] = MysqlConnectorSyncDriver
    connection_type: ClassVar[type[MysqlConnectorSyncConnection]] = MysqlConnectorSyncConnection
    supports_transactional_ddl: ClassVar[bool] = False
    supports_native_arrow_export: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = True
    supports_native_arrow_import: ClassVar[bool] = True
    supports_native_parquet_import: ClassVar[bool] = True
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: ClassVar[TypeCoercionCapabilities] = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[MysqlConnectorSyncConnectionContext]]" = (
        MysqlConnectorSyncConnectionContext
    )
    _session_factory_class: "ClassVar[type[_MysqlConnectorSyncSessionConnectionHandler]]" = (
        _MysqlConnectorSyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[MysqlConnectorSyncSessionContext]]" = MysqlConnectorSyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "MysqlConnectorPoolParams | dict[str, Any] | None" = None,
        connection_instance: "MysqlConnectorConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "MysqlConnectorDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        connection_config = build_connection_config(connection_config)
        if any(connection_config.get(key) for key in ("ssl_ca", "ssl_cert", "ssl_key")) and not (
            connection_config.get("ssl_cert") and connection_config.get("ssl_key")
        ):
            msg = (
                "Async mysql-connector requires both 'ssl_cert' and 'ssl_key' whenever any of "
                "'ssl_ca', 'ssl_cert', or 'ssl_key' is configured."
            )
            raise ImproperConfigurationError(msg)

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)
        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[MysqlConnectorSyncConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        replica_read_only = features_dict.pop("_replica_read_only", None)
        self._read_only: bool = (
            bool(kwargs.get("is_replica", False)) if replica_read_only is None else bool(replica_read_only)
        )
        self._initialized_connections: WeakSet[Any] = WeakSet()

        infile_path = connection_config.get("allow_local_infile_in_path")
        has_local_infile = bool(connection_config.get("allow_local_infile") or infile_path)
        features_dict.setdefault("enable_local_infile_bulk_load", has_local_infile)
        if features_dict.get("enable_local_infile_bulk_load") and not has_local_infile:
            msg = (
                "enable_local_infile_bulk_load requires local_infile=True, allow_local_infile=True, "
                "or allow_local_infile_in_path in connection_config."
            )
            raise ImproperConfigurationError(msg)
        if infile_path:
            features_dict.setdefault("_local_infile_in_path", str(infile_path))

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

    def create_connection(self) -> MysqlConnectorSyncConnection:
        """Open a standalone connection owned by the caller.

        Pool settings are dropped, because mysql-connector routes ``connect`` to
        its own module-global pool as soon as it sees one, which would return a
        wrapper that neither applies autocommit nor closes on request.

        Returns:
            A newly opened mysql-connector connection.
        """
        config = {key: value for key, value in self.connection_config.items() if key not in _POOL_ONLY_CONFIG_KEYS}
        try:
            connection = mysql.connector.connect(**config)
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            autocommit = config.get("autocommit")
            if autocommit is not None:
                connection.autocommit = bool(autocommit)
            self._ensure_connection(connection)
        except BaseException:
            with contextlib.suppress(Exception):
                connection.close()
            raise
        return connection

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "MysqlConnectorSyncConfig": MysqlConnectorSyncConfig,
            "MysqlConnectorSyncConnection": MysqlConnectorSyncConnection,
            "MysqlConnectorSyncConnectionParams": MysqlConnectorSyncConnectionParams,
            "MysqlConnectorSyncCursor": MysqlConnectorSyncCursor,
            "MysqlConnectorSyncDriver": MysqlConnectorSyncDriver,
            "MysqlConnectorSyncExceptionHandler": MysqlConnectorSyncExceptionHandler,
            "MysqlConnectorSyncSessionContext": MysqlConnectorSyncSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5, select_for_update=True, skip_locked=True)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return merge_derive_overrides(config, overrides, clear_pool_name=True)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        return _replica_spec_overrides(spec_input)

    def _ensure_connection(self, connection: "MysqlConnectorSyncConnection") -> None:
        """Initialize connection state after creation or a native session reset."""
        if not self._read_only and self._user_connection_hook is None:
            return
        underlying = getattr(connection, "_cnx", None)
        should_reset_init = underlying is not None and self.connection_config.get("pool_reset_session", True)
        tracking_key = underlying or connection
        if should_reset_init or tracking_key not in self._initialized_connections:
            if self._read_only:
                try:
                    with MysqlConnectorSyncCursor(connection) as cursor:
                        cursor.execute("SET SESSION TRANSACTION READ ONLY")
                except Exception as exc:
                    _raise_mapped_connection_error(exc)
                    raise
            if self._user_connection_hook is not None:
                self._user_connection_hook(connection)
            if not should_reset_init:
                self._initialized_connections.add(tracking_key)

    def _acquire_sync_connection(self) -> MysqlConnectorSyncConnection:
        """Acquire and initialize a sync mysql-connector connection."""
        try:
            pool = self.provide_pool()
            connection = cast("MysqlConnectorSyncConnection", pool.get_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            self._ensure_connection(connection)
        except BaseException:
            with contextlib.suppress(Exception):
                connection.close()
            raise
        return connection

    def _create_pool(self) -> "MysqlConnectorConnectionPool":
        config = dict(self.connection_config)
        if config.get("failover") is not None:
            msg = (
                "mysql-connector MySQLConnectionPool does not support 'failover'; "
                "configure multiple endpoints using 'replicas=' instead."
            )
            raise ImproperConfigurationError(msg)
        pool_name = config.pop("pool_name", None)
        pool_size = config.pop("pool_size", None)
        pool_reset = config.pop("pool_reset_session", True)
        try:
            return MysqlConnectorConnectionPool(
                pool_name=pool_name,
                pool_size=5 if pool_size is None else pool_size,
                pool_reset_session=pool_reset,
                **config,
            )
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def _close_pool(self) -> None:
        pool = self.connection_instance
        if pool is not None:
            cnx_queue = getattr(pool, "_cnx_queue", None)
            if cnx_queue is not None:
                while not cnx_queue.empty():
                    with contextlib.suppress(Exception):
                        conn = cnx_queue.get_nowait()
                        conn.close()
            self.connection_instance = None


class MysqlConnectorAsyncConfig(
    AsyncDatabaseConfig[MysqlConnectorAsyncConnection, "MysqlConnectorAsyncPool", MysqlConnectorAsyncDriver]
):
    """Configuration for mysql-connector async MySQL connections."""

    driver_type: ClassVar[type[MysqlConnectorAsyncDriver]] = MysqlConnectorAsyncDriver
    connection_type: "ClassVar[type[Any]]" = cast("type[Any]", MysqlConnectorAsyncConnection)
    supports_transactional_ddl: ClassVar[bool] = False
    supports_native_arrow_export: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = True
    supports_native_arrow_import: ClassVar[bool] = True
    supports_native_parquet_import: ClassVar[bool] = True
    supports_native_row_streaming: ClassVar[bool] = True
    type_coercion_capabilities: ClassVar[TypeCoercionCapabilities] = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[MysqlConnectorAsyncConnectionContext]]" = (
        MysqlConnectorAsyncConnectionContext
    )
    _session_factory_class: "ClassVar[type[_MysqlConnectorAsyncSessionConnectionHandler]]" = (
        _MysqlConnectorAsyncSessionConnectionHandler
    )
    _session_context_class: "ClassVar[type[MysqlConnectorAsyncSessionContext]]" = MysqlConnectorAsyncSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "MysqlConnectorAsyncConnectionParams | dict[str, Any] | None" = None,
        connection_instance: Any = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "MysqlConnectorDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        connection_config = build_connection_config(connection_config)
        if any(connection_config.get(key) for key in ("ssl_ca", "ssl_cert", "ssl_key")) and not (
            connection_config.get("ssl_cert") and connection_config.get("ssl_key")
        ):
            msg = (
                "Async mysql-connector requires both 'ssl_cert' and 'ssl_key' whenever any of "
                "'ssl_ca', 'ssl_cert', or 'ssl_key' is configured."
            )
            raise ImproperConfigurationError(msg)

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)
        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[MysqlConnectorAsyncConnection], Awaitable[None]] | None = (
            features_dict.pop("on_connection_create", None)
        )
        replica_read_only = features_dict.pop("_replica_read_only", None)
        self._read_only: bool = (
            bool(kwargs.get("is_replica", False)) if replica_read_only is None else bool(replica_read_only)
        )

        infile_path = connection_config.get("allow_local_infile_in_path")
        has_local_infile = bool(connection_config.get("allow_local_infile") or infile_path)
        features_dict.setdefault("enable_local_infile_bulk_load", has_local_infile)
        if features_dict.get("enable_local_infile_bulk_load") and not has_local_infile:
            msg = (
                "enable_local_infile_bulk_load requires local_infile=True, allow_local_infile=True, "
                "or allow_local_infile_in_path in connection_config."
            )
            raise ImproperConfigurationError(msg)
        if infile_path:
            features_dict.setdefault("_local_infile_in_path", str(infile_path))

        self._initialized_connections: WeakSet[Any] = WeakSet()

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

    async def create_connection(self) -> MysqlConnectorAsyncConnection:
        """Open and initialize a standalone connection owned by the caller."""
        config = {key: value for key, value in self.connection_config.items() if key not in _POOL_ONLY_CONFIG_KEYS}
        try:
            connection = await mysqlconnector_aio.connect(**config)
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            autocommit = self.connection_config.get("autocommit")
            if autocommit is not None:
                await connection.set_autocommit(bool(autocommit))
            await self._ensure_connection(connection)
        except BaseException:
            with contextlib.suppress(Exception):
                await connection.close()
            raise
        return connection

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "MysqlConnectorAsyncConfig": MysqlConnectorAsyncConfig,
            "MysqlConnectorAsyncConnection": MysqlConnectorAsyncConnection,
            "MysqlConnectorAsyncConnectionParams": MysqlConnectorAsyncConnectionParams,
            "MysqlConnectorAsyncCursor": MysqlConnectorAsyncCursor,
            "MysqlConnectorAsyncDriver": MysqlConnectorAsyncDriver,
            "MysqlConnectorAsyncExceptionHandler": MysqlConnectorAsyncExceptionHandler,
            "MysqlConnectorAsyncSessionContext": MysqlConnectorAsyncSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        return EventRuntimeHints(poll_interval=0.25, lease_seconds=5, select_for_update=True, skip_locked=True)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        return merge_derive_overrides(config, overrides, clear_pool_name=True)

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        return _replica_spec_overrides(spec_input)

    async def _create_pool(self) -> "MysqlConnectorAsyncPool":
        if MysqlConnectorAsyncPool is None:
            msg = "Async connection pooling requires mysql-connector-python 9.4 or later"
            raise ImproperConfigurationError(msg)
        config = dict(self.connection_config)
        pool_name = config.pop("pool_name", None)
        pool_size = config.pop("pool_size", None)
        pool_reset = config.pop("pool_reset_session", True)
        try:
            pool = MysqlConnectorAsyncPool(
                pool_name=pool_name,
                pool_size=5 if pool_size is None else pool_size,
                pool_reset_session=pool_reset,
                **config,
            )
            try:
                await pool.initialize_pool()
            except BaseException:
                with contextlib.suppress(Exception):
                    await pool.close_pool()
                raise
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        return pool

    async def _close_pool(self) -> None:
        if self.connection_instance is not None:
            await self.connection_instance.close_pool()
            self.connection_instance = None

    async def _ensure_connection(self, connection: "MysqlConnectorAsyncConnection") -> None:
        """Initialize connection state after creation or a native session reset."""
        if not self._read_only and self._user_connection_hook is None:
            return
        underlying = getattr(connection, "_cnx", None)
        should_reset_init = underlying is not None and self.connection_config.get("pool_reset_session", True)
        tracking_key = underlying or connection
        if should_reset_init or tracking_key not in self._initialized_connections:
            if self._read_only:
                try:
                    async with MysqlConnectorAsyncCursor(connection) as cursor:
                        await cursor.execute("SET SESSION TRANSACTION READ ONLY")
                except Exception as exc:
                    _raise_mapped_connection_error(exc)
                    raise
            if self._user_connection_hook is not None:
                await self._user_connection_hook(connection)
            if not should_reset_init:
                self._initialized_connections.add(tracking_key)

    async def _acquire_async_connection(self) -> MysqlConnectorAsyncConnection:
        """Acquire and initialize an async mysql-connector connection from pool."""
        if (
            MysqlConnectorAsyncPool is None
            and self.connection_instance is None
            and not any(key in self.connection_config for key in _POOL_ONLY_CONFIG_KEYS)
        ):
            return await self.create_connection()
        try:
            pool = await self.provide_pool()
            connection = cast("MysqlConnectorAsyncConnection", await pool.get_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise
        try:
            await self._ensure_connection(connection)
        except BaseException:
            with contextlib.suppress(Exception):
                await connection.close()
            raise
        return connection


def _replica_spec_overrides(spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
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
    if read_only is not False:
        connection.setdefault("pool_reset_session", False)
    driver_features_overrides = dict(forwarded.get("driver_features_overrides") or {})
    driver_features_overrides["_replica_read_only"] = read_only is not False
    forwarded["driver_features_overrides"] = driver_features_overrides
    forwarded["connection_config_overrides"] = connection
    return forwarded


def _validate_int_timeouts(config: dict[str, Any], *, allow_integral_float: bool) -> None:
    """Validate that mysql-connector timeout parameters are non-negative integers.

    Args:
        config: Mutable connection configuration mapping.
        allow_integral_float: When ``True``, coerce integer-valued floats and digit
            strings produced by generic DSN parsing (such as ``"5"`` parsed as ``5.0``)
            to ``int`` while rejecting fractional values.

    Raises:
        ImproperConfigurationError: If any timeout is a boolean, negative, fractional,
            non-finite, or otherwise not convertible to a non-negative ``int``.
    """
    for key in _MYSQLCONNECTOR_TIMEOUT_KEYS:
        value = config.get(key)
        if value is None:
            continue
        if isinstance(value, bool):
            msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
            raise ImproperConfigurationError(msg)
        if isinstance(value, int):
            if value < 0:
                msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
                raise ImproperConfigurationError(msg)
            continue
        if allow_integral_float and isinstance(value, float) and math.isfinite(value) and value.is_integer():
            coerced = int(value)
            if coerced < 0:
                msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
                raise ImproperConfigurationError(msg)
            config[key] = coerced
            continue
        if allow_integral_float and isinstance(value, str):
            try:
                coerced = int(value.strip())
            except ValueError:
                msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
                raise ImproperConfigurationError(msg) from None
            if coerced < 0:
                msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
                raise ImproperConfigurationError(msg)
            config[key] = coerced
            continue
        msg = f"mysql-connector parameter '{key}' must be a non-negative integer."
        raise ImproperConfigurationError(msg)


def _normalize_dsn_params(dsn_params: dict[str, Any]) -> dict[str, Any]:
    """Map supported MySQL DSN query keys and reject unsupported ones for mysql-connector."""
    normalized = dict(dsn_params)
    socket_alias = normalized.pop("socket", None)
    if socket_alias is not None and "unix_socket" not in normalized:
        normalized["unix_socket"] = socket_alias
    unsupported = sorted(key for key in normalized if key not in _MYSQLCONNECTOR_SUPPORTED_DSN_KEYS)
    if unsupported:
        keys_display = ", ".join(unsupported)
        msg = f"Unsupported mysql-connector DSN parameter(s): {keys_display}"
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
    connection_timeout = pop_alias(normalized, ("connection_timeout", "connect_timeout"))
    if connection_timeout is not None:
        normalized["connection_timeout"] = connection_timeout
    option_files = pop_alias(normalized, ("option_files", "read_default_file"))
    if option_files is not None:
        normalized["option_files"] = option_files
    option_groups = pop_alias(normalized, ("option_groups", "read_default_group"))
    if option_groups is not None:
        normalized["option_groups"] = option_groups
    _validate_int_timeouts(normalized, allow_integral_float=True)
    raw_client_flags = normalized.get("client_flags")
    if isinstance(raw_client_flags, str):
        flag_parts = [part.strip() for part in raw_client_flags.split(",") if part.strip()]
        if not flag_parts:
            msg = "mysql-connector DSN parameter 'client_flags' must be an integer or comma-separated integers."
            raise ImproperConfigurationError(msg)
        try:
            parsed_flags = [int(part) for part in flag_parts]
        except ValueError:
            msg = "mysql-connector DSN parameter 'client_flags' must be an integer or comma-separated integers."
            raise ImproperConfigurationError(msg) from None
        normalized["client_flags"] = parsed_flags[0] if len(parsed_flags) == 1 else parsed_flags
    for list_key in ("tls_versions", "tls_ciphersuites"):
        raw_list = normalized.get(list_key)
        if isinstance(raw_list, str):
            items = [item.strip() for item in raw_list.split(",") if item.strip()]
            if not items:
                msg = f"mysql-connector DSN parameter '{list_key}' must be a non-empty comma-separated list."
                raise ImproperConfigurationError(msg)
            normalized[list_key] = items
    if "local_infile" in normalized or "allow_local_infile" in normalized:
        raw_local_infile = normalized.pop("local_infile", None)
        normalized["allow_local_infile"] = bool(normalized.get("allow_local_infile") or raw_local_infile)
    return normalized


def _disconnect_raw_sync(raw_cnx: Any) -> None:
    """Close the underlying synchronous socket when a pooled wrapper reset or rollback fails."""
    close = getattr(raw_cnx, "close", None) if raw_cnx is not None else None
    if callable(close):
        with contextlib.suppress(Exception):
            close()


async def _disconnect_raw_async(raw_cnx: Any) -> None:
    """Close the underlying asynchronous socket when a pooled wrapper reset or rollback fails."""
    close = getattr(raw_cnx, "close", None) if raw_cnx is not None else None
    if callable(close):
        with contextlib.suppress(Exception):
            close_res = close()
            if isawaitable(close_res):
                await close_res


def _is_autocommit_enabled_sync(conn: Any) -> bool:
    """Return whether autocommit is active on a sync mysql-connector connection without querying the server."""
    if getattr(conn, "in_transaction", False):
        return False
    conn_dict = getattr(conn, "__dict__", None)
    if isinstance(conn_dict, dict):
        direct = conn_dict.get("autocommit")
        if isinstance(direct, bool):
            return direct
    raw_cnx = getattr(conn, "_cnx", None)
    if raw_cnx is not None:
        raw_autocommit = getattr(raw_cnx, "_autocommit", None)
        if isinstance(raw_autocommit, bool):
            return raw_autocommit
    local_autocommit = getattr(conn, "_autocommit", None)
    if isinstance(local_autocommit, bool):
        return local_autocommit
    autocommit = getattr(conn, "autocommit", False)
    return autocommit if isinstance(autocommit, bool) else False


def _rollback_before_release_sync(conn: Any, exc_type: "type[BaseException] | None") -> None:
    """Roll back open work, return the pooled wrapper, and disconnect the socket when either step fails."""
    raw_cnx = getattr(conn, "_cnx", None)
    failure: BaseException | None = None
    try:
        if not _is_autocommit_enabled_sync(conn):
            conn.rollback()
    except BaseException as exc:
        failure = exc
        _disconnect_raw_sync(raw_cnx)
    try:
        conn.close()
    except BaseException as exc:
        if failure is None:
            failure = exc
        _disconnect_raw_sync(raw_cnx)
    if failure is not None and exc_type is None:
        raise failure


async def _is_autocommit_enabled_async(conn: Any) -> bool:
    """Return whether autocommit is active on an async mysql-connector connection.

    Async connections in mysql-connector raise ``ProgrammingError`` when accessing
    the ``.autocommit`` property synchronously and expose ``await get_autocommit()``
    and local ``_autocommit`` state instead. Treat connections with an open
    server transaction as requiring rollback even when autocommit is enabled.
    """
    if getattr(conn, "in_transaction", False):
        return False
    try:
        autocommit = conn.autocommit
    except AttributeError:
        autocommit = getattr(conn, "_autocommit", None)
    except MysqlConnectorError:
        autocommit = getattr(conn, "_autocommit", None)
        if autocommit is None:
            get_autocommit = getattr(conn, "get_autocommit", None)
            if callable(get_autocommit):
                autocommit = get_autocommit()
                if isawaitable(autocommit):
                    autocommit = await autocommit
    if isinstance(autocommit, bool):
        return autocommit
    return False


async def _rollback_before_release_async(conn: Any, exc_type: "type[BaseException] | None") -> None:
    """Roll back open async work, return the pooled wrapper, and disconnect the socket when either step fails."""
    raw_cnx = getattr(conn, "_cnx", None)
    failure: BaseException | None = None
    try:
        if not await _is_autocommit_enabled_async(conn):
            await conn.rollback()
    except BaseException as exc:
        failure = exc
        await _disconnect_raw_async(raw_cnx)
    try:
        await conn.close()
    except BaseException as exc:
        if failure is None:
            failure = exc
        await _disconnect_raw_async(raw_cnx)
    if failure is not None and exc_type is None:
        raise failure


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, MysqlConnectorError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
