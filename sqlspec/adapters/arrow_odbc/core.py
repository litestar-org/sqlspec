"""arrow-odbc adapter core helpers."""

import contextlib
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

from sqlglot import exp

from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
    redact_connection_secrets,
)
from sqlspec.typing import ArrowException
from sqlspec.utils._config_aliases import ODBC_KEY_PATTERN as _ODBC_KEY_PATTERN
from sqlspec.utils._config_aliases import ODBC_PUNCTUATION, format_odbc_value, pop_alias
from sqlspec.utils.config_tools import parse_odbc_connection_string
from sqlspec.utils.serializers._json import from_json, to_json

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from sqlspec.core.statement import StatementConfig

__all__ = (
    "DB2_INDEX_EXISTS_SQL",
    "DB2_TABLE_EXISTS_SQL",
    "apply_driver_features",
    "atomic_store_write",
    "build_connection_config",
    "build_profile",
    "build_statement_config",
    "create_mapped_exception",
    "db2_timestamp_text",
    "default_statement_config",
    "driver_profile",
    "extract_native_error_number",
    "normalize_column_names",
    "quote_bracket_identifier",
    "resolve_dialect_from_dbms_name",
    "split_db2_name",
    "strip_bracket_quotes",
)

DB2_TABLE_EXISTS_SQL: Final[str] = (
    "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND TABNAME = ?"
)
DB2_INDEX_EXISTS_SQL: Final[str] = (
    "SELECT 1 FROM SYSCAT.INDEXES WHERE INDSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND INDNAME = ?"
)


_CONNECT_KWARG_KEYS: Final[set[str]] = {
    "user",
    "password",
    "login_timeout_sec",
    "packet_size",
    "autocommit",
    "entra_id",
}
_USER_CREDENTIAL_KEYS: Final[tuple[str, ...]] = ("user", "uid", "username")
_PASSWORD_CREDENTIAL_KEYS: Final[tuple[str, ...]] = ("password", "pwd")
_MIN_DELIMITER_LEN: Final[int] = 2
_CONNECTION_STRING_KEYS: Final[tuple[tuple[str, str], ...]] = (
    ("dsn", "DSN"),
    ("driver", "Driver"),
    ("server", "Server"),
    ("host", "Server"),
    ("port", "Port"),
    ("database", "Database"),
    ("application_intent", "ApplicationIntent"),
    ("uid", "UID"),
    ("pwd", "PWD"),
    ("trusted_connection", "Trusted_Connection"),
    ("trust_server_certificate", "TrustServerCertificate"),
    ("encrypt", "Encrypt"),
)
_DB2_CANONICAL_KEY_LOOKUP: Final[dict[str, str]] = {
    "dsn": "DSN",
    "driver": "Driver",
    "hostname": "Hostname",
    "host": "Hostname",
    "server": "Hostname",
    "address": "Hostname",
    "addr": "Hostname",
    "port": "Port",
    "protocol": "Protocol",
    "database": "Database",
    "db": "Database",
    "uid": "UID",
    "user": "UID",
    "username": "UID",
    "pwd": "PWD",
    "password": "PWD",
}
_DB2_KEYWORD_ORDER: Final[tuple[str, ...]] = ("dsn", "driver", "hostname", "port", "protocol", "database", "uid", "pwd")
_SQL_SERVER_ONLY_OPTIONS: Final[frozenset[str]] = frozenset({
    "trusted_connection",
    "trust_server_certificate",
    "trustservercertificate",
    "encrypt",
    "entra_id",
})
_DIALECT_PATTERNS: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("mssql", ("sql server", "sqlserver", "microsoft sql", "msodbcsql", "freetds", "tdsodbc")),
    ("oracle", ("oracle",)),
    ("mysql", ("mysql", "mariadb")),
    ("postgres", ("postgres", "postgresql", "psqlodbc")),
    ("sqlite", ("sqlite",)),
    ("duckdb", ("duckdb",)),
    ("snowflake", ("snowflake",)),
    ("db2", ("db2", "ibm data server driver", "clidriver", "libdb2o")),
)
_ARROW_ODBC_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"Native error:\s*(-?\d+)")
_SQL_SERVER_DIAGNOSTIC_MARKERS: Final[tuple[str, ...]] = ("sql server", "msodbcsql")
_MSSQL_CONSTRAINT_ERROR_CODE: Final[int] = 547
_ERROR_CODE_MAPPING: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    2601: (UniqueViolationError, "unique constraint violation"),
    2627: (UniqueViolationError, "unique constraint violation"),
    _MSSQL_CONSTRAINT_ERROR_CODE: (ForeignKeyViolationError, "foreign key or check constraint violation"),
    515: (NotNullViolationError, "not-null constraint violation"),
    229: (PermissionDeniedError, "permission denied"),
    230: (PermissionDeniedError, "permission denied"),
    18456: (PermissionDeniedError, "permission denied"),
    4060: (DatabaseConnectionError, "database connection error"),
    53: (DatabaseConnectionError, "database connection error"),
    1205: (DeadlockError, "deadlock detected"),
    -2: (QueryTimeoutError, "query timeout"),
    8114: (DataError, "data conversion error"),
    1105: (OperationalError, "operational error"),
    102: (SQLParsingError, "syntax error"),
}
_ARROW_ODBC_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(r"State:\s*([0-9A-Z]{5})")
_SQLSTATE_CLASS_CODE_LEN: Final[int] = 2
_SPECIFIC_SQLSTATE_MAPPING: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "23505": (UniqueViolationError, "unique constraint violation"),
    "23503": (ForeignKeyViolationError, "foreign key constraint violation"),
    "23502": (NotNullViolationError, "not-null constraint violation"),
    "23513": (CheckViolationError, "check constraint violation"),
    "23514": (CheckViolationError, "check constraint violation"),
    "40001": (DeadlockError, "deadlock detected"),
    "42501": (PermissionDeniedError, "insufficient privilege"),
    "57033": (DeadlockError, "statement rolled back due to deadlock or timeout"),
    "57014": (QueryTimeoutError, "query timeout or cancellation"),
    "HYT00": (QueryTimeoutError, "timeout expired"),
    "HYT01": (DatabaseConnectionError, "connection timeout expired"),
}
_LOCK_TIMEOUT_SQLSTATES: Final[frozenset[str]] = frozenset({"40001", "57033"})
_DB2_REASON_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r'Reason code\s*"?(\d+)"?', re.IGNORECASE)
_DB2_LOCK_TIMEOUT_REASON_CODE: Final[str] = "68"
_IMPLICIT_UPPER_COLUMN_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?!\d)(?:[A-Z0-9_]+)\Z")
_SQLSTATE_CLASS_MAPPING: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "08": (DatabaseConnectionError, "connection error"),
    "22": (DataError, "data error"),
    "23": (IntegrityError, "integrity constraint violation"),
    "28": (PermissionDeniedError, "invalid authorization"),
    "40": (TransactionError, "transaction rollback"),
    "42": (SQLParsingError, "syntax error or access rule violation"),
    "53": (OperationalError, "insufficient resources"),
    "57": (OperationalError, "operator intervention"),
}


def resolve_dialect_from_dbms_name(dbms_name: str | None) -> str:
    """Resolve an ODBC DBMS name, driver name, or connection string to a SQLSpec dialect name.

    A value containing ``=`` is read as an ODBC connection string, and only its
    first ``Driver`` value (or, without one, its first ``DSN`` value) is
    matched. Database, host, and user names in the string never select a
    dialect.

    Args:
        dbms_name: A DBMS name, an ODBC driver name, or an ODBC connection string.

    Returns:
        The matched dialect name, or ``"sqlite"`` when nothing identifies the driver.
    """
    matched = _match_dialect_from_dbms_name(dbms_name)
    return matched if matched is not None else "sqlite"


def create_mapped_exception(error: BaseException, *, logger: Any | None = None) -> SQLSpecError:
    """Map an arrow-odbc exception to SQLSpec's exception hierarchy."""
    redacted = redact_connection_secrets(str(error))
    if (
        getattr(error, "sqlstate", None) == "25006"
        or "25006" in str(error)
        or (_is_sql_server_diagnostic(str(error)) and extract_native_error_number(error) in {3906, 3908, 978})
    ):
        mapped_readonly = ReadOnlyTransactionError(redacted)
        mapped_readonly.__cause__ = error
        return mapped_readonly
    _ = logger
    if isinstance(error, ArrowException):
        return DataError(f"PyArrow data error. Original error: {redacted}")
    message = str(error)
    if _is_sql_server_diagnostic(message):
        error_number = extract_native_error_number(error)
        if error_number is not None:
            if error_number == _MSSQL_CONSTRAINT_ERROR_CODE and "check constraint" in message.lower():
                return CheckViolationError(
                    f"ODBC SQL Server error {error_number}: check constraint violation. Original error: {redacted}"
                )
            mapping = _ERROR_CODE_MAPPING.get(error_number)
            if mapping is not None:
                error_class, description = mapping
                return error_class(f"ODBC SQL Server error {error_number}: {description}. Original error: {redacted}")

    sqlstate = _extract_sqlstate(message)
    if sqlstate is not None:
        if sqlstate in _LOCK_TIMEOUT_SQLSTATES and _is_db2_lock_timeout(message):
            return QueryTimeoutError(f"ODBC error {sqlstate}: lock timeout. Original error: {redacted}")
        specific = _SPECIFIC_SQLSTATE_MAPPING.get(sqlstate)
        if specific is not None:
            error_class, description = specific
            return error_class(f"ODBC error {sqlstate}: {description}. Original error: {redacted}")
        mapped = _SQLSTATE_CLASS_MAPPING.get(sqlstate[:_SQLSTATE_CLASS_CODE_LEN])
        if mapped is not None:
            error_class, description = mapped
            return error_class(f"ODBC error {sqlstate}: {description}. Original error: {redacted}")

    if "Incorrect syntax near" in message:
        return SQLParsingError(f"ODBC SQL parsing error. Original error: {redacted}")
    return SQLSpecError(f"ODBC database error. Original error: {redacted}")


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Merge arrow-odbc driver feature defaults with caller overrides."""
    defaults: dict[str, Any] = {
        "chunk_size": 65_536,
        "max_bytes_per_batch": 512 * 1024 * 1024,
        "max_text_size": 1024 * 1024,
        "max_binary_size": 1024 * 1024,
        "fetch_concurrently": True,
        "query_timeout_sec": None,
        "json_serializer": to_json,
        "json_deserializer": from_json,
    }
    defaults.update(driver_features or {})
    serializer = defaults.get("json_serializer")
    deserializer = defaults.get("json_deserializer")
    if serializer is not to_json or deserializer is not from_json:
        statement_config = statement_config.replace(
            parameter_config=statement_config.parameter_config.with_json_serializers(
                serializer or to_json, deserializer=deserializer
            )
        )
    return statement_config, defaults


_CANONICAL_KEY_LOOKUP: Final[dict[str, str]] = {
    "dsn": "DSN",
    "driver": "Driver",
    "server": "Server",
    "host": "Server",
    "address": "Server",
    "addr": "Server",
    "port": "Port",
    "database": "Database",
    "db": "Database",
    "uid": "UID",
    "user": "UID",
    "username": "UID",
    "pwd": "PWD",
    "password": "PWD",
    "trusted_connection": "Trusted_Connection",
    "trustservercertificate": "TrustServerCertificate",
    "trust_server_certificate": "TrustServerCertificate",
    "encrypt": "Encrypt",
    "applicationintent": "ApplicationIntent",
    "application_intent": "ApplicationIntent",
    "app": "APP",
    "wsid": "WSID",
}


def build_connection_config(params: "Mapping[str, Any]", *, dialect: "str | None" = None) -> tuple[str, dict[str, Any]]:
    """Build arrow-odbc connection arguments with explicit-field precedence and key deduplication.

    When both ``connection_string`` and discrete connection fields are provided,
    discrete fields override matching options in ``connection_string``, new fields
    are appended, and keys are deduplicated. Explicit top-level keys take
    precedence over ``extra`` entries by canonical ODBC keyword. When only
    ``connection_string`` is provided, it passes through unchanged.

    For the ``db2`` dialect, host and port render as the IBM CLI ``Hostname`` and
    ``Port`` keywords, ``Protocol=TCPIP`` is added when a host is present and no
    protocol is configured, and SQL Server-only options are refused. SQL Server
    combines host and port as ``Server=host,port``; other dialects emit separate
    ``Server`` and ``Port`` keywords.

    Args:
        params: Raw connection configuration mapping.
        dialect: The resolved SQLSpec dialect of the target database.

    Returns:
        The ODBC connection string and the ``connect`` keyword arguments.

    Raises:
        ImproperConfigurationError: If required connection parameters are missing,
            ``extra`` is not a mapping, or a SQL Server-only option is configured
            for Db2.
    """
    config = dict(params)
    extra = config.pop("extra", None)
    if extra is not None and not isinstance(extra, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    if isinstance(extra, Mapping):
        is_db2 = (dialect or "").lower() == "db2"
        present_canonical = {_canonical_merge_key(str(k), is_db2=is_db2) for k, v in config.items() if v is not None}
        for extra_key, extra_value in extra.items():
            canonical = _canonical_merge_key(str(extra_key), is_db2=is_db2)
            if canonical not in present_canonical:
                config[str(extra_key)] = extra_value
                if extra_value is not None:
                    present_canonical.add(canonical)

    resolved_login_timeout = pop_alias(config, ("login_timeout_sec", "login_timeout"))
    if resolved_login_timeout is not None:
        config["login_timeout_sec"] = resolved_login_timeout

    resolved_user = _pop_credential_alias(config, _USER_CREDENTIAL_KEYS, "user")
    resolved_password = _pop_credential_alias(config, _PASSWORD_CREDENTIAL_KEYS, "password")
    connect_kwargs: dict[str, Any] = {}
    for key in tuple(config):
        if key in _CONNECT_KWARG_KEYS:
            value = config.pop(key)
            if value is not None:
                if key == "entra_id" and isinstance(value, str) and ("\x00" in value or "\r" in value or "\n" in value):
                    msg = "ODBC connection parameter 'entra_id' contains disallowed control characters."
                    raise ImproperConfigurationError(msg)
                connect_kwargs[key] = value
    if resolved_user is not None:
        connect_kwargs["user"] = resolved_user
    if resolved_password is not None:
        connect_kwargs["password"] = resolved_password
    strip_uid = "user" in connect_kwargs
    strip_pwd = "password" in connect_kwargs

    connection_string = config.pop("connection_string", None)
    resolved_dialect = _resolve_connection_dialect(config, connection_string, dialect)
    if resolved_dialect == "db2" and "entra_id" in connect_kwargs:
        msg = "'entra_id' is a SQL Server option and is not supported for Db2."
        raise ImproperConfigurationError(msg)
    if connection_string is not None:
        raw_conn_str = str(connection_string)
        if "\x00" in raw_conn_str or "\r" in raw_conn_str or "\n" in raw_conn_str:
            msg = "ODBC connection_string contains disallowed control characters."
            raise ImproperConfigurationError(msg)
        if not config:
            if resolved_dialect == "db2":
                _reject_db2_sql_server_options_in_string(raw_conn_str)
            return _strip_inline_credentials(raw_conn_str, strip_uid=strip_uid, strip_pwd=strip_pwd), connect_kwargs

    if resolved_dialect == "db2":
        return (
            _build_db2_connection_string(config, connection_string, strip_uid=strip_uid, strip_pwd=strip_pwd),
            connect_kwargs,
        )

    if connection_string is not None:
        return (
            _merge_connection_string(
                config, str(connection_string), resolved_dialect, strip_uid=strip_uid, strip_pwd=strip_pwd
            ),
            connect_kwargs,
        )

    _apply_standalone_host_port(config, resolved_dialect)
    return _render_standalone_connection_string(config), connect_kwargs


def build_profile() -> "DriverParameterProfile":
    """Create the arrow-odbc driver parameter profile."""
    return DriverParameterProfile(
        name="arrow_odbc",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=_custom_type_coercions(),
        default_dialect="sqlite",
    )


def build_statement_config(*, dialect: str = "sqlite", json_serializer: "Any" = to_json) -> "StatementConfig":
    """Construct the arrow-odbc statement configuration."""
    return build_statement_config_from_profile(
        driver_profile, statement_overrides={"dialect": dialect}, json_serializer=json_serializer
    )


def extract_native_error_number(error: BaseException) -> "int | None":
    """Return the ``Native error`` number an arrow-odbc diagnostic carries.

    Args:
        error: An arrow-odbc error, or a SQLSpec exception wrapping its text.

    Returns:
        The native error number, or ``None`` when the text carries none.
    """
    match = _ARROW_ODBC_ERROR_NUMBER_PATTERN.search(str(error))
    if match is None:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


def normalize_column_names(column_names: "list[str]", lowercase: bool) -> "list[str]":
    """Lowercase column names a database folded to uppercase.

    Names made only of uppercase letters, digits and underscores (and not
    starting with a digit) are lowercased; any other name, such as a quoted
    mixed-case identifier, is returned unchanged.

    Args:
        column_names: Column names as reported in the result schema.
        lowercase: Whether to lowercase implicit-uppercase names.

    Returns:
        Normalized column names in their original order.
    """
    if not lowercase:
        return column_names
    return [name.lower() if name and _IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name) else name for name in column_names]


def split_db2_name(name: str) -> "tuple[str | None, str]":
    """Split a possibly schema-qualified Db2 object name into its catalog names.

    Unquoted parts are upper-folded the way Db2 stores unquoted identifiers;
    quoted parts keep their case.

    Args:
        name: Object name, optionally qualified as ``schema.name``.

    Returns:
        The schema, or ``None`` for ``CURRENT SCHEMA``, and the object name.
    """
    parts = [
        part.name if isinstance(part, exp.Identifier) and part.quoted else part.name.upper()
        for part in exp.to_table(name, dialect="db2").parts
    ]
    if len(parts) == 1:
        return None, parts[0]
    return parts[-2], parts[-1]


def db2_timestamp_text(value: "datetime | None") -> "str | None":
    """Render a datetime as naive-UTC Db2 timestamp text.

    Aware values are converted to UTC; naive values are taken as UTC.

    Args:
        value: The datetime to render.

    Returns:
        ``YYYY-MM-DD HH:MM:SS.ffffff`` text, or ``None`` for ``None``.
    """
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value.isoformat(sep=" ", timespec="microseconds")


def quote_bracket_identifier(identifier: str) -> str:
    """Quote an identifier using SQL Server / T-SQL bracket syntax."""
    return f"[{identifier.replace(']', ']]')}]"


def strip_bracket_quotes(part: str) -> str:
    """Strip T-SQL bracket or double-quote enclosing delimiters from an identifier."""
    stripped = part.strip()
    if len(stripped) >= _MIN_DELIMITER_LEN and stripped[0] == "[" and stripped[-1] == "]":
        return stripped[1:-1].replace("]]", "]")
    if len(stripped) >= _MIN_DELIMITER_LEN and stripped[0] == '"' and stripped[-1] == '"':
        return stripped[1:-1].replace('""', '"')
    return stripped


@contextlib.contextmanager
def atomic_store_write(driver: Any) -> "Generator[None, None, None]":
    """Wrap multi-statement store mutations in an explicit transaction when supported.

    Yields:
        None while the atomic write block executes.
    """
    in_tx = getattr(driver, "_connection_in_transaction", None)
    if callable(in_tx) and in_tx() is True:
        yield
        return

    dialect = getattr(driver, "_dialect", "")
    autocommit = getattr(driver, "_connection_autocommit", True)
    can_begin = not (autocommit and dialect in {"db2", "oracle"})

    if can_begin and hasattr(driver, "begin"):
        driver.begin()

    try:
        yield
    except BaseException:
        if hasattr(driver, "rollback"):
            with contextlib.suppress(Exception):
                driver.rollback()
        raise
    else:
        if hasattr(driver, "commit"):
            driver.commit()


def _match_dialect_from_dbms_name(dbms_name: str | None) -> str | None:
    if not dbms_name:
        return None
    driver_name = _connection_string_driver_name(dbms_name) if "=" in dbms_name else dbms_name
    if not driver_name:
        return None
    lowered = driver_name.lower()
    for dialect, patterns in _DIALECT_PATTERNS:
        for pattern in patterns:
            if pattern in lowered:
                return dialect
    return None


def _resolve_connection_dialect(config: "dict[str, Any]", connection_string: Any, dialect: str | None) -> str:
    if dialect is not None:
        return dialect
    for candidate in (config.get("driver"), config.get("dsn"), connection_string):
        if candidate is None:
            continue
        matched = _match_dialect_from_dbms_name(str(candidate))
        if matched is not None:
            return matched
    return "mssql"


def _render_standalone_connection_string(config: "dict[str, Any]") -> str:
    """Format discrete non-Db2 ODBC connection parameters with canonical lowercase deduplication."""
    emitted: dict[str, tuple[str, str]] = {}
    standalone_consumed: set[str] = set()
    for key, option_name in _CONNECTION_STRING_KEYS:
        value = config.get(key)
        if value is None:
            continue
        canonical_lower = option_name.lower()
        if canonical_lower not in emitted:
            emitted[canonical_lower] = (option_name, _format_connection_value(option_name, value))
        standalone_consumed.add(key)

    for remaining_key, remaining_value in config.items():
        if remaining_key in standalone_consumed or remaining_value is None:
            continue
        canonical_remaining = _CANONICAL_KEY_LOOKUP.get(remaining_key.lower(), remaining_key)
        canonical_lower = canonical_remaining.lower()
        if canonical_lower not in emitted:
            emitted[canonical_lower] = (
                canonical_remaining,
                _format_connection_value(canonical_remaining, remaining_value),
            )

    if not emitted:
        msg = "arrow-odbc connection_config requires 'connection_string' or ODBC connection fields."
        raise ImproperConfigurationError(msg)

    return ";".join(f"{name}={val}" for name, val in emitted.values()) + ";"


def _apply_standalone_host_port(config: "dict[str, Any]", resolved_dialect: str) -> None:
    server = config.pop("server", None)
    host = config.pop("host", None)
    if server is None:
        server = host
    port = config.pop("port", None)
    if resolved_dialect == "mssql":
        if server is not None:
            config["server"] = _append_port(str(server), port)
        elif port is not None:
            config["port"] = port
        return
    if server is not None:
        config["server"] = str(server)
    if port is not None:
        config["port"] = port


def _merge_connection_string(
    config: "dict[str, Any]",
    connection_string: str,
    resolved_dialect: str,
    *,
    strip_uid: bool = False,
    strip_pwd: bool = False,
) -> str:
    options: dict[str, tuple[str, str]] = {}
    for raw_key, raw_value in parse_odbc_connection_string(connection_string):
        canonical_key = _CANONICAL_KEY_LOOKUP.get(raw_key.lower(), raw_key)
        lower_canonical = canonical_key.lower()
        if (strip_uid and lower_canonical == "uid") or (strip_pwd and lower_canonical == "pwd"):
            continue
        options[lower_canonical] = (canonical_key, raw_value)

    server = config.pop("server", None)
    host = config.pop("host", None)
    if server is None:
        server = host
    port = config.pop("port", None)
    written_discrete: set[str] = set()
    if resolved_dialect == "mssql":
        if server is not None:
            options["server"] = ("Server", _format_connection_value("Server", _append_port(str(server), port)))
            written_discrete.add("server")
        elif port is not None and "server" in options:
            disp, val = options["server"]
            options["server"] = (disp, _format_connection_value(disp, _append_port(_unbrace_odbc_value(val), port)))
            written_discrete.add("server")
        elif port is not None:
            options["port"] = ("Port", _format_connection_value("Port", port))
            written_discrete.add("port")
    else:
        if server is not None:
            options["server"] = ("Server", _format_connection_value("Server", server))
            written_discrete.add("server")
        if port is not None:
            options["port"] = ("Port", _format_connection_value("Port", port))
            written_discrete.add("port")

    consumed: set[str] = {"port"}
    for key, option_name in _CONNECTION_STRING_KEYS:
        if key in ("server", "host", "port"):
            continue
        value = config.get(key)
        if value is not None:
            canonical_name = _CANONICAL_KEY_LOOKUP.get(option_name.lower(), option_name)
            canonical_lower = canonical_name.lower()
            if canonical_lower not in written_discrete:
                options[canonical_lower] = (canonical_name, _format_connection_value(canonical_name, value))
                written_discrete.add(canonical_lower)
        consumed.add(key)

    for remaining_key, remaining_value in config.items():
        if remaining_key in consumed or remaining_value is None:
            continue
        canonical_key = _CANONICAL_KEY_LOOKUP.get(remaining_key.lower(), remaining_key)
        canonical_lower = canonical_key.lower()
        if canonical_lower not in written_discrete:
            options[canonical_lower] = (canonical_key, _format_connection_value(canonical_key, remaining_value))
            written_discrete.add(canonical_lower)

    merged_parts = [f"{name}={val}" for name, val in options.values()]
    return ";".join(merged_parts) + ";"


def _connection_string_driver_name(connection_string: str) -> "str | None":
    """Return the unbraced Driver value of a connection string, falling back to its DSN value."""
    options = parse_odbc_connection_string(connection_string)
    for wanted in ("driver", "dsn"):
        for key, value in options:
            if key.lower() == wanted:
                return value.strip().removeprefix("{").removesuffix("}").strip()
    return None


def _append_port(server: str, port: Any) -> str:
    """Append a port number to a server hostname for ODBC."""
    if port is None:
        return server
    port_str = str(port).strip()
    if not port_str:
        return server
    if "," in server:
        host = server.split(",", 1)[0]
        return f"{host},{port_str}"
    return f"{server},{port_str}"


def _build_db2_connection_string(
    config: "dict[str, Any]", connection_string: Any, *, strip_uid: bool = False, strip_pwd: bool = False
) -> str:
    """Render an IBM Db2 CLI connection string from a base string and discrete fields.

    Args:
        config: Discrete connection fields, which override matching options.
        connection_string: Optional base connection string.
        strip_uid: Remove inline UID from base connection string when user is supplied out-of-band.
        strip_pwd: Remove inline PWD from base connection string when password is supplied out-of-band.

    Returns:
        The connection string with CLI keywords in canonical order, followed by
        any other options in the order they were given.

    Raises:
        ImproperConfigurationError: If a SQL Server-only option is configured, or
            no connection option is present.
    """
    for key, value in config.items():
        if value is not None and key.lower() in _SQL_SERVER_ONLY_OPTIONS:
            msg = f"{key!r} is a SQL Server option and is not supported for Db2."
            raise ImproperConfigurationError(msg)

    options: dict[str, tuple[str, str]] = {}
    if connection_string is not None:
        raw_db2_conn_str = str(connection_string)
        _reject_db2_sql_server_options_in_string(raw_db2_conn_str)
        for raw_key, raw_value in parse_odbc_connection_string(raw_db2_conn_str):
            name = _DB2_CANONICAL_KEY_LOOKUP.get(raw_key.lower(), raw_key)
            lower_name = name.lower()
            if (strip_uid and lower_name == "uid") or (strip_pwd and lower_name == "pwd"):
                continue
            options[lower_name] = (name, raw_value)
    written_discrete: set[str] = set()
    for key, value in config.items():
        if value is None:
            continue
        name = _DB2_CANONICAL_KEY_LOOKUP.get(key.lower(), key)
        lower_name = name.lower()
        if lower_name not in written_discrete:
            options[lower_name] = (name, _format_connection_value(name, value, is_db2=True))
            written_discrete.add(lower_name)
    if "hostname" in options and "protocol" not in options:
        options["protocol"] = ("Protocol", "TCPIP")
    if not options:
        msg = "arrow-odbc connection_config requires 'connection_string' or ODBC connection fields."
        raise ImproperConfigurationError(msg)

    ordered = [options[key] for key in _DB2_KEYWORD_ORDER if key in options]
    ordered.extend(option for key, option in options.items() if key not in _DB2_KEYWORD_ORDER)
    return ";".join(f"{name}={value}" for name, value in ordered) + ";"


def _identity(value: Any) -> Any:
    return value


_CUSTOM_TYPE_COERCIONS: Final["dict[type, Callable[[Any], Any]]"] = {
    bool: _identity,
    int: _identity,
    float: _identity,
    str: _identity,
    bytes: _identity,
    **build_uuid_coercions(native=False),
}


def _custom_type_coercions() -> "dict[type, Callable[[Any], Any]]":
    """Return custom type coercions for arrow-odbc."""
    return dict(_CUSTOM_TYPE_COERCIONS)


def _extract_sqlstate(message: str) -> "str | None":
    match = _ARROW_ODBC_SQLSTATE_PATTERN.search(message)
    return match.group(1) if match is not None else None


def _is_db2_lock_timeout(message: str) -> bool:
    match = _DB2_REASON_CODE_PATTERN.search(message)
    return match is not None and match.group(1) == _DB2_LOCK_TIMEOUT_REASON_CODE


def _is_sql_server_diagnostic(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _SQL_SERVER_DIAGNOSTIC_MARKERS)


def _canonical_merge_key(raw_key: str, *, is_db2: bool) -> str:
    lowered = raw_key.lower()
    if lowered in _USER_CREDENTIAL_KEYS:
        return "user"
    if lowered in _PASSWORD_CREDENTIAL_KEYS:
        return "password"
    if lowered in {"login_timeout", "login_timeout_sec"}:
        return "login_timeout_sec"
    if lowered in {"host", "hostname", "server", "address", "addr"}:
        return "server"
    lookup = _DB2_CANONICAL_KEY_LOOKUP if is_db2 else _CANONICAL_KEY_LOOKUP
    return lookup.get(lowered, raw_key).lower()


def _pop_credential_alias(config: "dict[str, Any]", aliases: tuple[str, ...], target_key: str) -> "str | None":
    alias_set = set(aliases)
    matched_by_lower: dict[str, Any] = {}
    for raw_key in tuple(config):
        lowered = raw_key.lower()
        if lowered in alias_set:
            val = config.pop(raw_key)
            if val is not None and lowered not in matched_by_lower:
                matched_by_lower[lowered] = val
    for alias in aliases:
        if alias in matched_by_lower:
            text = str(matched_by_lower[alias])
            if "\x00" in text or "\r" in text or "\n" in text:
                msg = f"ODBC connection parameter {target_key!r} contains disallowed control characters."
                raise ImproperConfigurationError(msg)
            return text
    return None


def _strip_inline_credentials(connection_string: str, *, strip_uid: bool, strip_pwd: bool) -> str:
    if not strip_uid and not strip_pwd:
        return connection_string
    parsed = parse_odbc_connection_string(connection_string)
    filtered: list[tuple[str, str]] = []
    removed = False
    for raw_key, raw_value in parsed:
        canonical = _CANONICAL_KEY_LOOKUP.get(raw_key.lower(), raw_key).lower()
        if (strip_uid and canonical == "uid") or (strip_pwd and canonical == "pwd"):
            removed = True
            continue
        filtered.append((raw_key, raw_value))
    if not removed:
        return connection_string
    if not filtered:
        return ""
    return ";".join(f"{key}={val}" for key, val in filtered) + ";"


def _reject_db2_sql_server_options_in_string(connection_string: str) -> None:
    """Reject SQL Server-only options embedded inside a Db2 ODBC connection string."""
    for raw_key, _ in parse_odbc_connection_string(connection_string):
        if raw_key.lower() in _SQL_SERVER_ONLY_OPTIONS:
            msg = f"{raw_key!r} is a SQL Server option and is not supported for Db2."
            raise ImproperConfigurationError(msg)


def _unbrace_odbc_value(value: str) -> str:
    """Strip outer MS-ODBCSTR braces and unescape doubled closing braces when validly braced."""
    if (
        len(value) >= _MIN_DELIMITER_LEN
        and value[0] == "{"
        and value[-1] == "}"
        and "}" not in value[1:-1].replace("}}", "")
    ):
        return value[1:-1].replace("}}", "}")
    return value


def _format_connection_value(key: str, value: Any, *, is_db2: bool = False) -> str:
    """Validate an ODBC keyword and format its value using MS-ODBCSTR brace escaping."""
    if isinstance(value, str) and value:
        if "\x00" in key or "\r" in key or "\n" in key or _ODBC_KEY_PATTERN.fullmatch(key) is None:
            msg = f"Invalid ODBC connection parameter key: {key!r}."
            raise ImproperConfigurationError(msg)
        if "\x00" in value or "\r" in value or "\n" in value:
            msg = f"ODBC connection parameter {key!r} contains disallowed control characters."
            raise ImproperConfigurationError(msg)
        if (
            len(value) >= _MIN_DELIMITER_LEN
            and value[0] == "{"
            and value[-1] == "}"
            and "}" not in value[1:-1].replace("}}", "")
        ):
            return value
    punctuation = (
        ODBC_PUNCTUATION.replace(",", "") if key.lower() in {"server", "host", "hostname"} else ODBC_PUNCTUATION
    )
    return format_odbc_value(
        key,
        value,
        key_label="ODBC connection parameter",
        bool_true="1" if is_db2 else "yes",
        bool_false="0" if is_db2 else "no",
        extra_special=punctuation,
        preserve_braced_driver=True,
    )


driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
