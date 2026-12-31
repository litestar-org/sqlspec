"""PyMySQL database configuration."""

import configparser
import contextlib
import logging
import math
import ssl
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast

from sqlspec.adapters.pymysql._typing import PyMysqlCloudSqlConnector as Connector
from sqlspec.adapters.pymysql._typing import (
    PyMysqlConnection,
    PyMysqlCursor,
    PyMysqlDictCursor,
    PyMysqlMySQLError,
    PyMysqlRawCursor,
    PyMysqlSessionContext,
    PyMysqlSSCursor,
)
from sqlspec.adapters.pymysql.core import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    apply_driver_features,
    calculate_connector_backoff_seconds,
    create_mapped_exception,
    default_statement_config,
    is_transient_connector_error,
    merge_derive_overrides,
    parse_mysql_replica_shorthand,
)
from sqlspec.adapters.pymysql.driver import PyMysqlDriver, PyMysqlExceptionHandler
from sqlspec.adapters.pymysql.pool import PyMysqlConnectionPool
from sqlspec.config import ExtensionConfigs, SyncDatabaseConfig
from sqlspec.core import TypeCoercionCapabilities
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
from sqlspec.typing import CLOUD_SQL_CONNECTOR_INSTALLED
from sqlspec.utils._config_aliases import pop_alias
from sqlspec.utils.config_tools import normalize_connection_config, parse_mysql_dsn
from sqlspec.utils.logging import get_logger, log_with_context

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "PyMysqlConfig",
    "PyMysqlConnectionParams",
    "PyMysqlConverter",
    "PyMysqlDriverFeatures",
    "PyMysqlPoolParams",
    "PyMysqlSslConfig",
    "PyMysqlSslParams",
    "PyMysqlTimeout",
    "build_connection_config",
)


logger: Final = get_logger("sqlspec.adapters.pymysql")

PyMysqlConverter = Mapping[int | type[Any], Callable[..., Any]]
PyMysqlTimeout = int | float


class PyMysqlSslParams(TypedDict):
    """Mapping-style PyMySQL SSL parameters.

    Passing an ``ssl`` mapping is deprecated by PyMySQL but remains supported
    for compatibility with existing SQLSpec configs.
    """

    ca: NotRequired[str]
    """Path to the PEM CA bundle file used to verify server certificates."""
    capath: NotRequired[str]
    """Directory path containing hashed CA certificate files."""
    cert: NotRequired[str]
    """Path to the client TLS certificate file."""
    key: NotRequired[str]
    """Path to the client TLS private key file."""
    password: NotRequired[str]
    """Passphrase unlocking an encrypted client private key."""
    cipher: NotRequired[str]
    """OpenSSL cipher suite list string."""
    check_hostname: NotRequired[bool]
    """Verify that the server certificate matches the target hostname."""
    verify_mode: NotRequired[bool | int | str]
    """Certificate verification policy (``ssl.VerifyMode``, boolean, or mode name)."""


PyMysqlSslConfig = ssl.SSLContext | PyMysqlSslParams | Mapping[str, Any]


class PyMysqlConnectionParams(TypedDict):
    """PyMySQL connection parameters."""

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
    """Alias for ``database`` accepted by ``pymysql.connect``."""
    port: NotRequired[int]
    """MySQL/MariaDB TCP port (defaults to ``3306``)."""
    unix_socket: NotRequired[str]
    """Filesystem path to a local MySQL Unix domain socket."""
    charset: NotRequired[str]
    """Connection character set (defaults to ``'utf8mb4'``)."""
    collation: NotRequired[str]
    """Session collation paired with ``charset``."""
    sql_mode: NotRequired[str]
    """Session ``sql_mode`` string applied when the connection opens."""
    read_default_file: NotRequired[str]
    """Path to a MySQL ``my.cnf`` option file."""
    read_default_group: NotRequired[str]
    """Option group name read from ``read_default_file``."""
    conv: NotRequired[PyMysqlConverter]
    """Custom PyMySQL type encoder/decoder mapping."""
    use_unicode: NotRequired[bool]
    """Decode text columns into Python ``str`` values (defaults to ``True``)."""
    client_flag: NotRequired[int]
    """Bitmask of MySQL ``CLIENT_*`` protocol capability flags."""
    cursorclass: NotRequired[type[PyMysqlRawCursor]]
    """Default PyMySQL cursor class instantiated by ``conn.cursor()``."""
    init_command: NotRequired[str]
    """SQL statement executed immediately after authentication."""
    connect_timeout: NotRequired[PyMysqlTimeout]
    """Positive finite TCP handshake and authentication timeout in seconds (at most ``31536000``)."""
    read_timeout: NotRequired[PyMysqlTimeout]
    """Positive finite socket read timeout in seconds for server responses."""
    write_timeout: NotRequired[PyMysqlTimeout]
    """Positive finite socket write timeout in seconds for outgoing packets."""
    autocommit: NotRequired[bool]
    """Enable MySQL autocommit mode on new connections."""
    allow_local_infile: NotRequired[bool]
    """Alias enabling ``LOAD DATA LOCAL INFILE`` transfers."""
    local_infile: NotRequired[bool]
    """Permit client-side ``LOAD DATA LOCAL INFILE`` transfers."""
    max_allowed_packet: NotRequired[int]
    """Maximum client packet size in bytes."""
    defer_connect: NotRequired[bool]
    """Construct the ``pymysql.Connection`` instance without opening the socket immediately."""
    auth_plugin_map: NotRequired[Mapping[str, type[Any]]]
    """Mapping from MySQL auth plugin names to custom handler classes."""
    bind_address: NotRequired[str]
    """Local source IP address or hostname bound by the client socket."""
    binary_prefix: NotRequired[bool]
    """Emit ``_binary`` introducer prefixes when escaping ``bytes`` literals."""
    program_name: NotRequired[str]
    """Application name sent in MySQL connection attributes."""
    server_public_key: NotRequired[str | bytes]
    """Server RSA public key PEM used for SHA-256 password exchange."""
    ssl: NotRequired[PyMysqlSslConfig]
    """TLS ``ssl.SSLContext`` or ``PyMysqlSslParams`` mapping."""
    ssl_ca: NotRequired[str]
    """Path to the PEM CA bundle file for TLS verification."""
    ssl_cert: NotRequired[str]
    """Path to the client TLS certificate file."""
    ssl_disabled: NotRequired[bool]
    """Disable TLS negotiation completely when ``True``."""
    ssl_key: NotRequired[str]
    """Path to the client TLS private key file."""
    ssl_key_password: NotRequired[str]
    """Passphrase unlocking an encrypted ``ssl_key``."""
    ssl_verify_cert: NotRequired[bool]
    """Verify the server TLS certificate against ``ssl_ca``."""
    ssl_verify_identity: NotRequired[bool]
    """Verify that the server TLS certificate matches the target hostname."""
    extra: NotRequired["dict[str, Any]"]
    """Additional keyword arguments forwarded to ``pymysql.connect``. Explicit options take precedence."""


class PyMysqlPoolParams(PyMysqlConnectionParams):
    """PyMySQL pool parameters."""

    pool_recycle_seconds: NotRequired[int]
    """Maximum connection age in seconds before recycling pooled PyMySQL connections."""
    health_check_interval: NotRequired[float]
    """Minimum interval in seconds between ``conn.ping()`` liveness checks."""


class PyMysqlDriverFeatures(TypedDict):
    """Optional PyMySQL driver feature flags, Cloud SQL connector settings, and bulk-load options."""

    json_serializer: NotRequired["Callable[[Any], str]"]
    """Custom JSON serializer applied to bound JSON parameters (defaults to ``to_json``)."""
    json_deserializer: NotRequired["Callable[[str], Any]"]
    """Custom JSON deserializer applied to JSON result columns (defaults to ``from_json``)."""
    on_connection_create: "NotRequired[Callable[[PyMysqlConnection], None]]"
    """Synchronous hook invoked with each raw ``pymysql.Connection`` upon creation."""
    reset_session_on_release: NotRequired[bool]
    """Send ``COM_RESET_CONNECTION`` and re-initialize each connection when it is released (defaults to ``False``)."""
    enable_events: NotRequired[bool]
    """Enable durable table-backed SQLSpec event queue support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend (``poll_queue`` is the sole MySQL/MariaDB backend)."""
    enable_local_infile_bulk_load: NotRequired[bool]
    """Route ``load_from_arrow`` through ``LOAD DATA LOCAL INFILE`` when local infile is enabled."""
    enable_cloud_sql: NotRequired[bool]
    """Route connections through ``cloud-sql-python-connector`` (defaults to ``False``)."""
    cloud_sql_instance: NotRequired[str]
    """Cloud SQL instance connection string in ``project:region:instance`` format."""
    cloud_sql_enable_iam_auth: NotRequired[bool]
    """Use IAM database authentication with the Cloud SQL Python Connector."""
    cloud_sql_ip_type: NotRequired[str]
    """Cloud SQL network path (``PUBLIC``, ``PRIVATE``, or ``PSC``; defaults to ``PRIVATE``)."""
    connector_retry_count: NotRequired[int]
    """Maximum retry attempts on transient Cloud SQL connector errors (defaults to ``3``; ``0`` disables retries)."""
    connector_retry_delay: NotRequired[float]
    """Initial delay in seconds before jittered exponential connector retries (defaults to ``0.5``)."""
    connector_retry_max_delay: NotRequired[float]
    """Upper bound in seconds on the delay between connector retry attempts (defaults to ``5.0``)."""


_CLOUD_SQL_DIRECT_CONNECTION_KEYS: Final = frozenset((
    "bind_address",
    "database",
    "defer_connect",
    "host",
    "password",
    "port",
    "read_default_file",
    "read_default_group",
    "ssl",
    "ssl_ca",
    "ssl_cert",
    "ssl_disabled",
    "ssl_key",
    "ssl_key_password",
    "ssl_verify_cert",
    "ssl_verify_identity",
    "unix_socket",
    "user",
))
_PYMYSQL_MAX_CONNECT_TIMEOUT: Final[int] = 31536000
_PYMYSQL_TIMEOUT_KEYS: Final[tuple[str, ...]] = ("connect_timeout", "read_timeout", "write_timeout")
_PYMYSQL_SUPPORTED_DSN_KEYS: Final[frozenset[str]] = frozenset({
    "allow_local_infile",
    "autocommit",
    "binary_prefix",
    "bind_address",
    "charset",
    "client_flag",
    "collation",
    "connect_timeout",
    "database",
    "db",
    "defer_connect",
    "health_check_interval",
    "host",
    "init_command",
    "local_infile",
    "max_allowed_packet",
    "passwd",
    "password",
    "pool_recycle_seconds",
    "port",
    "program_name",
    "read_default_file",
    "read_default_group",
    "read_timeout",
    "server_public_key",
    "sql_mode",
    "ssl",
    "ssl_ca",
    "ssl_cert",
    "ssl_disabled",
    "ssl_key",
    "ssl_key_password",
    "ssl_verify_cert",
    "ssl_verify_identity",
    "unix_socket",
    "use_unicode",
    "user",
    "username",
    "write_timeout",
})
_PYMYSQL_FLAT_SSL_KEYS: Final[tuple[str, ...]] = (
    "ssl_ca",
    "ssl_cert",
    "ssl_key",
    "ssl_key_password",
    "ssl_verify_cert",
    "ssl_verify_identity",
)
_PYMYSQL_OPTION_FILE_SSL_KEYS: Final[tuple[str, ...]] = ("ca", "capath", "cert", "key", "password", "cipher")


def build_connection_config(
    connection_config: "PyMysqlPoolParams | dict[str, Any] | Mapping[str, Any] | None",
) -> dict[str, Any]:
    """Normalize pymysql connection configuration, parsing DSN and mapping aliases."""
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
    if dsn is not None and isinstance(dsn, str):
        dsn_params = _normalize_dsn_params(parse_mysql_dsn(dsn))
        for key, value in dsn_params.items():
            config.setdefault(key, value)
    if "connect_timeout" in config and config["connect_timeout"] is None:
        config.pop("connect_timeout")
    _validate_pymysql_timeouts(config)
    if not (config.get("read_default_file") or config.get("read_default_group")):
        config.setdefault("host", "localhost")
        config.setdefault("port", 3306)
        config.setdefault("charset", "utf8mb4")
    return _normalize_pymysql_tls(_normalize_local_infile(config))


class _PyMysqlCloudSqlConnector:
    __slots__ = ("_config", "_database", "_driver_kwargs", "_password", "_user")

    def __init__(
        self,
        config: "PyMysqlConfig",
        user: str | None,
        password: str | None,
        database: str | None,
        driver_kwargs: "dict[str, Any]",
    ) -> None:
        self._config = config
        self._user = user
        self._password = password
        self._database = database
        self._driver_kwargs = driver_kwargs

    def __call__(self) -> "PyMysqlConnection":
        connector = self._config._get_cloud_sql_connector()
        if connector is None:
            msg = "Cloud SQL connector is not initialized"
            raise ImproperConfigurationError(msg)

        conn_kwargs: dict[str, Any] = {
            **self._driver_kwargs,
            "instance_connection_string": self._config.driver_features["cloud_sql_instance"],
            "driver": "pymysql",
            "enable_iam_auth": self._config.driver_features.get("cloud_sql_enable_iam_auth", False),
            "ip_type": self._config.driver_features.get("cloud_sql_ip_type", "PRIVATE"),
        }
        if self._user is not None:
            conn_kwargs["user"] = self._user
        if self._password is not None:
            conn_kwargs["password"] = self._password
        if self._database is not None:
            conn_kwargs["database"] = self._database

        max_retries = int(self._config.driver_features.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT))
        base_delay = float(self._config.driver_features.get("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY))
        max_delay = float(
            self._config.driver_features.get("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)
        )
        attempt = 0
        while True:
            try:
                return cast("PyMysqlConnection", connector.connect(**conn_kwargs))
            except Exception as exc:
                if attempt >= max_retries or not is_transient_connector_error(exc):
                    raise
                retry_delay = calculate_connector_backoff_seconds(attempt, base_delay, max_delay)
                log_with_context(
                    logger,
                    logging.WARNING,
                    "connector.retry",
                    adapter="pymysql",
                    connector="cloud_sql",
                    attempt=attempt + 1,
                    max_retries=max_retries,
                    delay_seconds=round(retry_delay, 3),
                    error_type=type(exc).__name__,
                )
            if retry_delay > 0.0:
                time.sleep(retry_delay)
            attempt += 1


class PyMysqlConnectionContext(SyncPoolConnectionContext):
    """Context manager for PyMySQL connections."""

    __slots__ = ()

    def __enter__(self) -> PyMysqlConnection:
        try:
            return cast("PyMysqlConnection", super().__enter__())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class _PyMysqlSessionConnectionHandler(SyncPoolSessionFactory):
    __slots__ = ()

    def acquire_connection(self) -> PyMysqlConnection:
        try:
            return cast("PyMysqlConnection", super().acquire_connection())
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise


class PyMysqlConfig(SyncDatabaseConfig[PyMysqlConnection, PyMysqlConnectionPool, PyMysqlDriver]):
    """Configuration for PyMySQL synchronous connections."""

    driver_type: "ClassVar[type[PyMysqlDriver]]" = PyMysqlDriver
    connection_type: "ClassVar[type[PyMysqlConnection]]" = cast("type[PyMysqlConnection]", PyMysqlConnection)
    supports_transactional_ddl: "ClassVar[bool]" = False
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = True
    supports_native_parquet_import: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[PyMysqlConnectionContext]]" = PyMysqlConnectionContext
    _session_factory_class: "ClassVar[type[_PyMysqlSessionConnectionHandler]]" = _PyMysqlSessionConnectionHandler
    _session_context_class: "ClassVar[type[PyMysqlSessionContext]]" = PyMysqlSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: "PyMysqlPoolParams | dict[str, Any] | None" = None,
        connection_instance: "PyMysqlConnectionPool | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "PyMysqlDriverFeatures | dict[str, Any] | None" = None,
        bind_key: "str | None" = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        connection_config = build_connection_config(connection_config)

        statement_config = statement_config or default_statement_config
        statement_config, driver_features = apply_driver_features(statement_config, driver_features)

        features_dict = dict(driver_features) if driver_features else {}
        self._user_connection_hook: Callable[[PyMysqlConnection], None] | None = features_dict.pop(
            "on_connection_create", None
        )
        replica_read_only = features_dict.pop("_replica_read_only", None)
        self._read_only: bool = (
            bool(kwargs.get("is_replica", False)) if replica_read_only is None else bool(replica_read_only)
        )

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

        self._cloud_sql_connector: Any | None = None
        self._validate_connector_config()

    def create_connection(self) -> PyMysqlConnection:
        """Open a standalone connection owned by the caller.

        The connection carries the same parameters and creation hook the pool
        applies, but it is not the pool's thread-local connection, so closing it
        leaves the pool usable.

        Returns:
            PyMysqlConnection: A newly opened connection.
        """
        try:
            return self.provide_pool().new_connection()
        except Exception as exc:
            _raise_mapped_connection_error(exc)
            raise

    def get_signature_namespace(self) -> "dict[str, Any]":
        namespace = super().get_signature_namespace()
        namespace.update({
            "PyMysqlConnectionContext": PyMysqlConnectionContext,
            "PyMysqlConnection": PyMysqlConnection,
            "PyMysqlConnectionParams": PyMysqlConnectionParams,
            "PyMysqlConnectionPool": PyMysqlConnectionPool,
            "PyMysqlCursor": PyMysqlCursor,
            "PyMysqlDictCursor": PyMysqlDictCursor,
            "PyMysqlDriver": PyMysqlDriver,
            "PyMysqlDriverFeatures": PyMysqlDriverFeatures,
            "PyMysqlExceptionHandler": PyMysqlExceptionHandler,
            "PyMysqlPoolParams": PyMysqlPoolParams,
            "PyMysqlRawCursor": PyMysqlRawCursor,
            "PyMysqlSSCursor": PyMysqlSSCursor,
            "PyMysqlSessionContext": PyMysqlSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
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

    def _get_cloud_sql_connector(self) -> Any | None:
        """Return the configured Cloud SQL connector instance."""
        return self._cloud_sql_connector

    def _validate_connector_config(self) -> None:
        """Validate Google Cloud SQL connector configuration."""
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

        if not self.driver_features.get("enable_cloud_sql", False):
            return

        if not CLOUD_SQL_CONNECTOR_INSTALLED:
            raise MissingDependencyError(package="cloud-sql-python-connector", install_package="cloud-sql")

        instance = self.driver_features.get("cloud_sql_instance")
        if not instance:
            msg = "cloud_sql_instance required when enable_cloud_sql is True. Format: 'project:region:instance'"
            raise ImproperConfigurationError(msg)

        cloud_sql_instance_parts_expected = 2
        if instance.count(":") != cloud_sql_instance_parts_expected:
            msg = f"Invalid Cloud SQL instance format: {instance}. Expected format: 'project:region:instance'"
            raise ImproperConfigurationError(msg)

    def _setup_cloud_sql_connector(self, config: "dict[str, Any]") -> "_PyMysqlCloudSqlConnector":
        """Setup Cloud SQL connector and return a pool connection factory."""
        if self._cloud_sql_connector is not None:
            with contextlib.suppress(Exception):
                self._cloud_sql_connector.close()
        self._cloud_sql_connector = Connector()

        user = config.get("user")
        password = config.get("password")
        database = config.get("database")

        for key in _CLOUD_SQL_DIRECT_CONNECTION_KEYS:
            config.pop(key, None)

        return _PyMysqlCloudSqlConnector(self, user, password, database, dict(config))

    def _create_pool(self) -> "PyMysqlConnectionPool":
        config = dict(self.connection_config)
        pool_recycle = config.pop("pool_recycle_seconds", 86400)
        health_check = config.pop("health_check_interval", 30.0)
        connection_factory = None
        if self.driver_features.get("enable_cloud_sql", False):
            connection_factory = self._setup_cloud_sql_connector(config)
        try:
            return PyMysqlConnectionPool(
                config,
                recycle_seconds=pool_recycle,
                health_check_interval=health_check,
                on_connection_create=self._user_connection_hook,
                connection_factory=connection_factory,
                read_only=self._read_only,
                reset_session_on_release=bool(self.driver_features.get("reset_session_on_release", False)),
            )
        except BaseException as exc:
            if self._cloud_sql_connector is not None:
                with contextlib.suppress(Exception):
                    self._cloud_sql_connector.close()
                self._cloud_sql_connector = None
            if isinstance(exc, Exception):
                _raise_mapped_connection_error(exc)
            raise

    def _close_pool(self) -> None:
        if self.connection_instance:
            self.connection_instance.close()
            self.connection_instance = None

        if self._cloud_sql_connector is not None:
            self._cloud_sql_connector.close()
            self._cloud_sql_connector = None


def _normalize_dsn_params(dsn_params: dict[str, Any]) -> dict[str, Any]:
    """Map supported MySQL DSN query keys and reject unsupported ones for PyMySQL."""
    normalized = dict(dsn_params)
    socket_alias = normalized.pop("socket", None)
    if socket_alias is not None and "unix_socket" not in normalized:
        normalized["unix_socket"] = socket_alias
    if "ssl" in normalized and not isinstance(normalized["ssl"], Mapping):
        msg = (
            "PyMySQL DSN parameter 'ssl' is not supported as a scalar value; configure TLS using "
            "'ssl_disabled', 'ssl_ca', 'ssl_verify_cert', 'ssl_verify_identity', or an ssl.SSLContext."
        )
        raise ImproperConfigurationError(msg)
    unsupported = sorted(key for key in normalized if key not in _PYMYSQL_SUPPORTED_DSN_KEYS)
    if unsupported:
        keys_display = ", ".join(unsupported)
        msg = f"Unsupported PyMySQL DSN parameter(s): {keys_display}"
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
    return normalized


def _read_option_file_ssl_params(read_default_file: str | None, read_default_group: str | None) -> dict[str, str]:
    """Load ``ssl-*`` settings from a MySQL option file when present."""
    if not read_default_file and not read_default_group:
        return {}
    default_file = read_default_file or ("c:\\my.ini" if sys.platform.startswith("win") else "/etc/my.cnf")
    group = read_default_group or "client"
    parser = configparser.ConfigParser(interpolation=None)
    parser.read(Path(default_file).expanduser())
    if not parser.has_section(group):
        return {}
    values: dict[str, str] = {}
    for key in _PYMYSQL_OPTION_FILE_SSL_KEYS:
        option_name = f"ssl-{key}"
        if parser.has_option(group, option_name):
            raw_value = parser.get(group, option_name).strip()
            if raw_value:
                values[key] = raw_value
    return values


def _validate_pymysql_timeouts(config: dict[str, Any]) -> None:
    """Reject non-positive, boolean, non-finite, or out-of-range PyMySQL timeout values."""
    for key in _PYMYSQL_TIMEOUT_KEYS:
        value = config.get(key)
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            msg = f"PyMySQL parameter '{key}' must be a positive finite number."
            raise ImproperConfigurationError(msg)
        if key == "connect_timeout" and value > _PYMYSQL_MAX_CONNECT_TIMEOUT:
            msg = f"PyMySQL parameter 'connect_timeout' must be <= {_PYMYSQL_MAX_CONNECT_TIMEOUT}."
            raise ImproperConfigurationError(msg)


def _normalize_pymysql_tls(config: dict[str, Any]) -> dict[str, Any]:
    """Build a verifying ``SSLContext`` when PyMySQL would silently weaken TLS or drop option-file TLS.

    PyMySQL 1.2.0 replaces a caller-supplied ``SSLContext`` with an unverified dict
    when flat ``ssl_*`` keys are also present, drops ``ssl_ca`` verification unless
    ``ssl_verify_cert=True``, and ignores ``ssl_verify_cert=False`` for option-file
    TLS settings.
    """
    existing_ssl = config.get("ssl")
    if (
        existing_ssl is not None
        and existing_ssl is not False
        and not isinstance(existing_ssl, (ssl.SSLContext, Mapping))
    ):
        msg = (
            "PyMySQL parameter 'ssl' must be an ssl.SSLContext, a mapping, False, or None; configure TLS using "
            "'ssl_disabled', 'ssl_ca', 'ssl_verify_cert', 'ssl_verify_identity', or an ssl.SSLContext."
        )
        raise ImproperConfigurationError(msg)
    has_flat_ssl = any(config.get(key) is not None for key in _PYMYSQL_FLAT_SSL_KEYS)
    if isinstance(existing_ssl, ssl.SSLContext):
        if has_flat_ssl:
            msg = (
                "PyMySQL cannot combine an ssl.SSLContext in 'ssl' with flat 'ssl_*' options; "
                "configure verification and client certificates directly on the SSLContext."
            )
            raise ImproperConfigurationError(msg)
        return config
    if config.get("ssl_disabled"):
        return config
    ssl_verify_cert = config.get("ssl_verify_cert")
    ssl_verify_identity = config.get("ssl_verify_identity")
    if ssl_verify_identity is True and ssl_verify_cert is False:
        msg = "ssl_verify_identity=True requires certificate verification and cannot be combined with ssl_verify_cert=False."
        raise ImproperConfigurationError(msg)
    ssl_mapping = dict(existing_ssl) if isinstance(existing_ssl, Mapping) else {}
    option_file_ssl = (
        _read_option_file_ssl_params(config.get("read_default_file"), config.get("read_default_group"))
        if has_flat_ssl
        else {}
    )
    needs_verifying_context = bool(
        ssl_verify_cert is True or ssl_verify_identity is True or (has_flat_ssl and ssl_verify_cert is not False)
    )
    needs_option_merge = bool(has_flat_ssl and option_file_ssl)
    needs_mapping_merge = bool(has_flat_ssl and ssl_mapping)
    if not (needs_verifying_context or needs_option_merge or needs_mapping_merge):
        return config
    merged: dict[str, Any] = {**option_file_ssl, **ssl_mapping}
    if config.get("ssl_ca"):
        merged["ca"] = config["ssl_ca"]
    if config.get("ssl_cert") is not None:
        merged["cert"] = config["ssl_cert"]
    if config.get("ssl_key") is not None:
        merged["key"] = config["ssl_key"]
    if config.get("ssl_key_password") is not None:
        merged["password"] = config["ssl_key_password"]
    ctx = ssl.create_default_context(cafile=merged.get("ca"), capath=merged.get("capath"))
    verify_cert = ssl_verify_cert is not False or ssl_verify_identity is True
    default_check_hostname = False if (ssl_verify_cert is True and ssl_verify_identity is None) else verify_cert
    ctx.check_hostname = (
        bool(ssl_verify_identity)
        if ssl_verify_identity is not None
        else bool(merged.get("check_hostname", default_check_hostname))
    )
    ctx.verify_mode = ssl.CERT_REQUIRED if (verify_cert or ctx.check_hostname) else ssl.CERT_NONE
    if merged.get("cert"):
        ctx.load_cert_chain(merged["cert"], keyfile=merged.get("key"), password=merged.get("password"))
    if merged.get("cipher"):
        ctx.set_ciphers(merged["cipher"])
    ctx.options |= ssl.OP_NO_SSLv2 | ssl.OP_NO_SSLv3
    config["ssl"] = ctx
    for key in _PYMYSQL_FLAT_SSL_KEYS:
        config.pop(key, None)
    return config


def _normalize_local_infile(connection_config: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize PyMySQL local-infile aliases to the native connection flag."""
    config = dict(connection_config)
    allow_local_infile = bool(config.pop("allow_local_infile", False))
    config["local_infile"] = bool(config.get("local_infile", False) or allow_local_infile)
    return config


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, PyMysqlMySQLError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
