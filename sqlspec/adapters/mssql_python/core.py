"""mssql-python adapter core helpers."""

import re
from collections.abc import Mapping, Sized
from typing import TYPE_CHECKING, Any, Final, Literal

from sqlspec.adapters.mssql_python._typing import MssqlPythonError
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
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
    ReplicaUnavailableError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
    redact_connection_secrets,
)
from sqlspec.utils._config_aliases import ODBC_KEY_PATTERN, format_odbc_value, pop_alias
from sqlspec.utils.config_tools import parse_odbc_connection_string
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_guards import has_rowcount, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from logging import Logger

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.statement import StatementConfig

__all__ = (
    "apply_driver_features",
    "build_connection_config",
    "build_insert_statement",
    "build_profile",
    "build_statement_config",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "escape_sql_literal",
    "execute_cache_hit",
    "extract_error_number",
    "extract_sqlstate",
    "format_identifier",
    "materialize_tuple_rows",
    "merge_connection_overrides",
    "normalize_execute_parameters",
    "quote_bracket_identifier",
    "resolve_column_names",
    "resolve_configured_database",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "split_schema_and_table",
    "validate_bulk_identifier",
)

logger: Final = get_logger("sqlspec.adapters.mssql_python")

_ODBC_KEY_PATTERN: Final[re.Pattern[str]] = ODBC_KEY_PATTERN
_UNQUOTED_TSQL_IDENTIFIER_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z_@#][A-Za-z0-9_@#$]*\Z")
_MAX_BULK_QUALIFIED_PARTS: Final[int] = 2
_MAX_TCP_PORT: Final[int] = 65535
_MIN_QUOTED_LEN: Final[int] = 2
_VALID_VECTOR_TYPE_SUPPORT: Final[frozenset[str]] = frozenset({"off", "v1", "v2"})

_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:\(([-]?\d+)(?:,|\))|\bMsg\s+([-]?\d+)\b)")
_ODBC_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:\[([0-9A-Z]{5})\]|\b(?:SQLSTATE|Driver\s+Error|DDBC\s+Error)[=:\s]+['\"]?([0-9A-Z]{5})\b)", re.IGNORECASE
)
_MSSQL_CONSTRAINT_547: Final[int] = 547
_REPLICA_UNAVAILABLE_CODE: Final[int] = 976
_COLUMN_CACHE_MAX_SIZE: Final[int] = 256
_SERVER_ALIASES: Final[tuple[str, ...]] = ("server", "address", "addr", "host")
_CONNECTION_STRING_KEYS: Final[tuple[tuple[tuple[str, ...], str, bool], ...]] = (
    (_SERVER_ALIASES, "Server", False),
    (("database", "db"), "Database", False),
    (("uid", "user", "username"), "UID", False),
    (("pwd", "password"), "PWD", False),
    (("authentication",), "Authentication", False),
    (("trusted_connection",), "Trusted_Connection", False),
    (("encrypt",), "Encrypt", False),
    (("trust_server_certificate", "trust"), "TrustServerCertificate", False),
    (("hostname_in_certificate", "hostnameincertificate"), "HostnameInCertificate", False),
    (("server_certificate", "servercertificate"), "ServerCertificate", False),
    (("server_spn", "serverspn"), "ServerSPN", False),
    (("multi_subnet_failover", "multisubnetfailover"), "MultiSubnetFailover", False),
    (("application_intent", "applicationintent"), "ApplicationIntent", False),
    (("connect_retry_count", "connectretrycount"), "ConnectRetryCount", False),
    (("connect_retry_interval", "connectretryinterval"), "ConnectRetryInterval", False),
    (("keep_alive", "keepalive"), "KeepAlive", False),
    (("keep_alive_interval", "keepaliveinterval"), "KeepAliveInterval", False),
    (("ip_address_preference", "ipaddresspreference"), "IpAddressPreference", False),
    (("packet_size", "packetsize", "packet size"), "PacketSize", False),
    (("app", "application_name", "application name"), "APP", False),
    (("vector_type_support", "vectortypesupport"), "VectorTypeSupport", False),
)
_CANONICAL_KEY_LOOKUP: Final[dict[str, str]] = {
    "address": "Server",
    "addr": "Server",
    **{alias.lower(): opt for aliases, opt, _ in _CONNECTION_STRING_KEYS for alias in aliases},
    **{opt.lower(): opt for _, opt, _ in _CONNECTION_STRING_KEYS},
}
_CONNECT_KWARG_KEYS: Final[set[str]] = {"autocommit", "attrs_before", "native_uuid", "token_provider", "retry_policy"}
_LOGIN_TIMEOUT_KEYS: Final[tuple[str, ...]] = ("timeout", "connection_timeout", "login_timeout")
_EXTRA_CANONICAL_KEY_LOOKUP: Final[dict[str, str]] = {
    **_CANONICAL_KEY_LOOKUP,
    **dict.fromkeys(_LOGIN_TIMEOUT_KEYS, "timeout"),
}
_POOL_CONFIG_KEYS: Final[set[str]] = {
    "pool_size",
    "pool_idle_timeout",
    "pool_enabled",
    "pool_min_size",
    "pool_max_size",
    "min_size",
    "max_size",
    "pool_timeout",
}
_IGNORED_CONNECTION_CONFIG_KEYS: Final[set[str]] = {"driver", "multiple_active_result_sets", "workstation_id"}
_ODBC_SQLSTATE_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "25006": (ReadOnlyTransactionError, "read-only transaction"),
    "08S01": (DatabaseConnectionError, "communication link failure"),
    "08001": (DatabaseConnectionError, "unable to connect to data source"),
    "HYT00": (QueryTimeoutError, "query timeout expired"),
    "HY008": (QueryTimeoutError, "operation canceled"),
}
_ERROR_CODE_MAPPING: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    220: (DataError, "arithmetic overflow error"),
    258: (QueryTimeoutError, "timeout waiting for latch"),
    2601: (UniqueViolationError, "unique constraint violation"),
    2627: (UniqueViolationError, "unique constraint violation"),
    3617: (QueryTimeoutError, "query canceled by user or attention event"),
    3930: (TransactionError, "current transaction cannot be committed"),
    515: (NotNullViolationError, "not-null constraint violation"),
    18456: (PermissionDeniedError, "permission denied"),
    229: (PermissionDeniedError, "permission denied"),
    230: (PermissionDeniedError, "permission denied"),
    262: (PermissionDeniedError, "permission denied"),
    4060: (DatabaseConnectionError, "database connection error"),
    53: (DatabaseConnectionError, "database connection error"),
    1205: (DeadlockError, "deadlock detected"),
    3960: (SerializationConflictError, "snapshot isolation conflict"),
    -2: (QueryTimeoutError, "query timeout"),
    1222: (QueryTimeoutError, "lock request time out period exceeded"),
    102: (SQLParsingError, "SQL syntax error"),
    105: (SQLParsingError, "unclosed quotation mark"),
    156: (SQLParsingError, "incorrect syntax near keyword"),
    207: (SQLParsingError, "invalid column name"),
    208: (SQLParsingError, "invalid object name"),
    241: (DataError, "data conversion error"),
    242: (DataError, "datetime conversion out of range"),
    245: (DataError, "data conversion error"),
    2628: (DataError, "string or binary data would be truncated"),
    8114: (DataError, "data conversion error"),
    8115: (DataError, "arithmetic overflow error"),
    8152: (DataError, "string or binary data would be truncated"),
    1105: (OperationalError, "operational error"),
    20003: (QueryTimeoutError, "query timeout expired (FreeTDS)"),
    20002: (DatabaseConnectionError, "adaptive Server connection failed (FreeTDS)"),
    20009: (DatabaseConnectionError, "unable to connect: host unreachable or server down (FreeTDS)"),
    20047: (DatabaseConnectionError, "connection closed or broken (FreeTDS)"),
}


def quote_bracket_identifier(identifier: str) -> str:
    """Quote a T-SQL identifier with square brackets."""
    cleaned = identifier.strip()
    if len(cleaned) >= _MIN_QUOTED_LEN and cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].replace("]]", "]")
    elif len(cleaned) >= _MIN_QUOTED_LEN and cleaned.startswith('"') and cleaned.endswith('"'):
        cleaned = cleaned[1:-1].replace('""', '"')
    return f"[{cleaned.replace(']', ']]')}]"


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a SQL string literal."""
    return value.replace("'", "''")


def split_schema_and_table(identifier: str, *, default_schema: str = "dbo") -> tuple[str, str]:
    """Split a table reference into unquoted ``(schema, table)`` names."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    if not parts:
        return default_schema, cleaned
    if len(parts) == 1:
        return default_schema, parts[0]
    return parts[-2], parts[-1]


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize parameters for mssql-python execute calls."""
    if parameters is None:
        return None
    if isinstance(parameters, list):
        return tuple(parameters)
    return parameters


def format_identifier(identifier: str) -> str:
    """Format a T-SQL identifier with bracket quoting."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    return ".".join([quote_bracket_identifier(part) for part in parts])


def validate_bulk_identifier(identifier: str, *, allow_schema: bool = False) -> str:
    """Validate a target table or column identifier for mssql-python bulk operations."""
    if not isinstance(identifier, str) or "\x00" in identifier or "\r" in identifier or "\n" in identifier:
        msg = f"Invalid SQL Server bulk identifier: {identifier!r}."
        raise ImproperConfigurationError(msg)
    cleaned = identifier.strip()
    if not cleaned:
        msg = "SQL Server bulk identifier must not be empty."
        raise ImproperConfigurationError(msg)
    parts = _split_validated_tsql_parts(cleaned, raw_identifier=identifier)
    max_parts = _MAX_BULK_QUALIFIED_PARTS if allow_schema else 1
    if not parts or len(parts) > max_parts:
        msg = f"Invalid SQL Server bulk identifier: {identifier!r}."
        raise ImproperConfigurationError(msg)
    return cleaned


def build_insert_statement(table: str, columns: "list[str]") -> str:
    """Build an mssql-python INSERT statement with positional qmark placeholders."""
    column_clause = ", ".join([quote_bracket_identifier(column) for column in columns])
    placeholders = ", ".join(["?"] * len(columns))
    return f"INSERT INTO {format_identifier(table)} ({column_clause}) VALUES ({placeholders})"


def resolve_column_names(
    description: "Sequence[Any] | None", column_name_cache: "dict[tuple[str, ...], list[str]] | None" = None
) -> "list[str]":
    """Resolve ordered column names from cursor metadata."""
    if not description:
        return []
    raw_names = tuple(str(desc[0]) for desc in description)
    if column_name_cache is None:
        return list(raw_names)
    cached = column_name_cache.get(raw_names)
    if cached is not None:
        return cached
    column_names = list(raw_names)
    if len(column_name_cache) >= _COLUMN_CACHE_MAX_SIZE:
        column_name_cache.pop(next(iter(column_name_cache)))
    column_name_cache[raw_names] = column_names
    return column_names


def collect_rows(
    fetched_data: "Sequence[Any] | None",
    description: "Sequence[Any] | None",
    column_name_cache: "dict[tuple[str, ...], list[str]] | None" = None,
) -> "tuple[list[tuple[Any, ...]], list[str], Literal['tuple']]":
    """Collect mssql-python rows as plain tuples alongside column names."""
    column_names = resolve_column_names(description, column_name_cache)
    if not fetched_data:
        return [], column_names, "tuple"
    return materialize_tuple_rows(fetched_data), column_names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from an mssql-python cursor."""
    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and rowcount >= 0:
        return rowcount
    return 0


def resolve_many_rowcount(cursor: Any, parameters: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve executemany rowcount using cursor metadata with payload fallback."""
    rowcount = resolve_rowcount(cursor)
    if rowcount > 0:
        return rowcount
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameters, Sized):
        return len(parameters)
    return 0


def extract_error_number(exc: BaseException | None) -> int | None:
    """Extract numeric SQL Server error code using fast attribute/string parsing before regex fallback."""
    if exc is None:
        return None
    for attr in ("number", "error_code", "errno"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and not isinstance(val, bool) and val != 0:
            return val
    ddbc_err = getattr(exc, "ddbc_error", None)
    if isinstance(ddbc_err, str) and ddbc_err.startswith("("):
        end_idx = ddbc_err.find(",")
        if end_idx == -1:
            end_idx = ddbc_err.find(")")
        if end_idx != -1:
            num_str = ddbc_err[1:end_idx].strip()
            try:
                return int(num_str)
            except ValueError:
                pass

    if exc.args:
        first_arg = exc.args[0]
        if isinstance(first_arg, int) and not isinstance(first_arg, bool) and first_arg != 0:
            return first_arg
        if isinstance(first_arg, tuple) and first_arg:
            nested = first_arg[0]
            if isinstance(nested, int) and not isinstance(nested, bool) and nested != 0:
                return nested
        if isinstance(first_arg, str):
            msg = first_arg
            start_idx = msg.rfind("(")
            if start_idx != -1:
                end_idx = msg.find(",", start_idx)
                if end_idx == -1:
                    end_idx = msg.find(")", start_idx)
                if end_idx != -1:
                    num_str = msg[start_idx + 1 : end_idx].strip()
                    try:
                        return int(num_str)
                    except ValueError:
                        pass

    matches = _ERROR_NUMBER_PATTERN.findall(str(exc))
    if not matches:
        return None
    last_match = matches[-1]
    return int(last_match[0] or last_match[1])


_SQLSTATE_LENGTH: Final[int] = 5


def extract_sqlstate(error: BaseException) -> str | None:
    """Extract an ODBC SQLSTATE code from a driver error."""
    val = getattr(error, "sqlstate", None)
    if isinstance(val, str) and val:
        return val.strip().upper()
    args: tuple[Any, ...] = getattr(error, "args", ())
    if len(args) > 1:
        second = args[1]
        if isinstance(second, str) and len(second.strip()) == _SQLSTATE_LENGTH:
            return second.strip().upper()
    if len(args) >= 1:
        first = args[0]
        if isinstance(first, str):
            stripped_first = first.strip().upper()
            if len(stripped_first) == _SQLSTATE_LENGTH and stripped_first in _ODBC_SQLSTATE_MAP:
                return stripped_first
    for match in _ODBC_SQLSTATE_PATTERN.finditer(str(error)):
        code = (match.group(1) or match.group(2)).upper()
        if code in _ODBC_SQLSTATE_MAP:
            return code
    return None


def create_mapped_exception(error: BaseException, *, logger: "Logger | None" = None) -> SQLSpecError:
    """Map a SQL Server exception to SQLSpec's exception hierarchy."""
    sqlstate = extract_sqlstate(error)
    number = extract_error_number(error)
    redacted = redact_connection_secrets(str(error))
    if sqlstate == "25006" or number in {3906, 3908, 978, 976}:
        mapped = (
            ReplicaUnavailableError(redacted)
            if number == _REPLICA_UNAVAILABLE_CODE
            else ReadOnlyTransactionError(redacted)
        )
        mapped.__cause__ = error
        return mapped
    if sqlstate is not None and sqlstate in _ODBC_SQLSTATE_MAP:
        error_class, description = _ODBC_SQLSTATE_MAP[sqlstate]
        return error_class(f"SQL Server SQLSTATE {sqlstate}: {description}. Original error: {redacted}")

    error_number = extract_error_number(error)

    if error_number == _MSSQL_CONSTRAINT_547:
        message = str(error)
        if "check constraint" in message.lower():
            return CheckViolationError(f"SQL Server error 547: check constraint violation. Original error: {redacted}")
        return ForeignKeyViolationError(
            f"SQL Server error 547: foreign key constraint violation. Original error: {redacted}"
        )
    if error_number is not None:
        mapping = _ERROR_CODE_MAPPING.get(error_number)
        if mapping is not None:
            error_class, description = mapping
            return error_class(f"SQL Server error {error_number}: {description}. Original error: {redacted}")
        if logger is not None:
            logger.debug("Unmapped SQL Server error number: %s", error_number)

    constraint_exception = _constraint_exception_from_message(error)
    if constraint_exception is not None:
        return constraint_exception

    exc_name = type(error).__name__
    if exc_name == "InterfaceError":
        return DatabaseConnectionError(f"SQL Server interface error. Original error: {redacted}")
    if exc_name == "IntegrityError":
        return IntegrityError(f"SQL Server integrity error. Original error: {redacted}")
    if exc_name == "OperationalError":
        return OperationalError(f"SQL Server operational error. Original error: {redacted}")
    if exc_name == "DataError":
        return DataError(f"SQL Server data error. Original error: {redacted}")
    return SQLSpecError(f"SQL Server database error. Original error: {redacted}")


def materialize_tuple_rows(fetched: "Sequence[Any] | None") -> "list[tuple[Any, ...]]":
    """Materialize mssql-python Row objects into plain tuples.

    Uses native tuple storage when available, avoiding a tuple copy per row.
    """
    if not fetched:
        return []
    first = fetched[0]
    if isinstance(first, tuple):
        return list(fetched) if not isinstance(fetched, list) else fetched
    if hasattr(first, "_values"):
        return [tuple(row._values) if not isinstance(row._values, tuple) else row._values for row in fetched]
    return [tuple(row) for row in fetched]


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "dict[tuple[str, ...], list[str]] | tuple[dict[tuple[str, ...], list[str]], list[bool]]",
    wire_sql: "str | None" = None,
) -> "SQLResult | None":
    """Execute a cached statement on an mssql-python connection and build its result.

    Args:
        connection: mssql-python connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: Session-local column name cache, or ``(column_name_cache, implicit_tx_box)``.
        wire_sql: Optional wire SQL override with sqlcommenter formatting applied.

    Returns:
        The statement result, or ``None`` when ``autocommit`` is disabled and no transaction flag box was provided.

    Raises:
        SQLSpecError: Mapped from any mssql-python error the statement raises.
    """
    if isinstance(state, tuple):
        column_name_cache, implicit_tx_box = state
    else:
        column_name_cache = state
        implicit_tx_box = None
    if not bool(getattr(connection, "autocommit", True)):
        if implicit_tx_box is None:
            return None
        implicit_tx_box[0] = True
    parameters = normalize_execute_parameters(params) or ()
    compiled_sql = cached.compiled_sql if wire_sql is None else wire_sql
    try:
        cursor = connection.cursor()
        try:
            if parameters:
                cursor.execute(compiled_sql, parameters)
            else:
                cursor.execute(compiled_sql)
            if not cached.operation_profile.returns_rows:
                return DMLResult(cached.operation_type, resolve_rowcount(cursor))
            fetched_data = cursor.fetchall()
            column_names = resolve_column_names(cursor.description, column_name_cache)
            rows = materialize_tuple_rows(fetched_data)
            return SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                compiled_sql,
                parameters,
                rows,
                column_names,
                len(rows),
                resolve_row_format(rows),
            )
        finally:
            _close_cursor(cursor)
    except MssqlPythonError as exc:
        mapped_error = create_mapped_exception(exc, logger=logger)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Merge mssql-python driver-feature defaults with caller overrides."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    features.setdefault("enable_pooling", not bool(features.get("tenant_strategy")))
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)

    if json_serializer is not None and (
        json_serializer is not to_json
        or json_deserializer is not from_json
        or statement_config.parameter_config.json_serializer is not to_json
    ):
        parameter_config = statement_config.parameter_config.with_json_serializers(
            json_serializer, deserializer=json_deserializer
        )
        statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def build_connection_config(params: "Mapping[str, Any]") -> tuple[str, dict[str, Any]]:
    """Build an ODBC connection string and mssql-python connect kwargs.

    When both ``connection_string`` and discrete connection fields are provided,
    discrete fields take precedence and override matching keys in the connection
    string. Key names are normalized case-insensitively to prevent duplicate
    keywords, satisfying mssql-python driver requirements. Explicit top-level
    keys take precedence over ``extra`` entries.

    Args:
        params: Raw connection configuration mapping.

    Returns:
        ODBC connection string and connect kwargs.
    """
    config = dict(params)
    extra = config.pop("extra", None)
    if extra is not None and not isinstance(extra, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    if isinstance(extra, Mapping):
        present_canonical = {
            _EXTRA_CANONICAL_KEY_LOOKUP.get(str(k).lower(), str(k)).lower() for k, v in config.items() if v is not None
        }
        for extra_key, extra_value in extra.items():
            canonical = _EXTRA_CANONICAL_KEY_LOOKUP.get(str(extra_key).lower(), str(extra_key)).lower()
            if canonical not in present_canonical:
                config[str(extra_key)] = extra_value
                if extra_value is not None:
                    present_canonical.add(canonical)
    connect_kwargs = {key: config.pop(key) for key in tuple(config) if key in _CONNECT_KWARG_KEYS}
    config.pop("command_timeout", None)
    timeout = pop_alias(
        config,
        _LOGIN_TIMEOUT_KEYS,
        option_name="timeout",
        strict=False,
        error_prefix="Conflicting mssql-python connection aliases",
    )
    if timeout is not None:
        connect_kwargs["timeout"] = timeout
    for key in _POOL_CONFIG_KEYS:
        config.pop(key, None)
    for key in tuple(config):
        if str(key).lower() in _IGNORED_CONNECTION_CONFIG_KEYS:
            config.pop(key, None)

    connection_string = config.pop("connection_string", None)
    if connection_string is not None:
        return _merge_connection_string(str(connection_string), config), connect_kwargs

    server = pop_alias(
        config,
        _SERVER_ALIASES,
        option_name="server",
        strict=True,
        error_prefix="Conflicting mssql-python connection aliases",
    )
    if not server:
        msg = "mssql-python connection_config requires 'server' or 'connection_string'."
        raise ValueError(msg)
    config["server"] = _append_port(str(server), config.pop("port", None))

    emitted: dict[str, str] = {}
    for keys, option_name, strict in _CONNECTION_STRING_KEYS:
        value = pop_alias(
            config,
            keys,
            option_name=option_name,
            strict=strict,
            error_prefix="Conflicting mssql-python connection aliases",
        )
        if value is None:
            continue
        value = _normalize_option_value(option_name, value)
        emitted[option_name.lower()] = f"{option_name}={_format_connection_value(option_name, value)}"

    for key, value in config.items():
        if value is not None:
            canonical_key = _CANONICAL_KEY_LOOKUP.get(key.lower(), key)
            canonical_lower = canonical_key.lower()
            if canonical_lower not in emitted:
                value = _normalize_option_value(canonical_key, value)
                emitted[canonical_lower] = f"{canonical_key}={_format_connection_value(canonical_key, value)}"

    return ";".join(emitted.values()) + ";", connect_kwargs


def merge_connection_overrides(raw_config: "Mapping[str, Any]", overrides: "Mapping[str, Any]") -> dict[str, Any]:
    """Resolve clone aliases without mutating inherited endpoint or timeout options."""
    result = dict(raw_config)
    groups = [*(aliases for aliases, _, _ in _CONNECTION_STRING_KEYS), _LOGIN_TIMEOUT_KEYS]
    has_explicit_conn_str = overrides.get("connection_string") is not None
    if "connection_string" in overrides:
        for key in tuple(result):
            if key.lower() in _CANONICAL_KEY_LOOKUP and key not in overrides:
                result.pop(key, None)
        if "port" not in overrides:
            result.pop("port", None)
        if "extra" not in overrides:
            result.pop("extra", None)
    top_overrides_lower = {str(key).lower() for key in overrides}
    overrides_lower = set(top_overrides_lower)
    extra_overrides = overrides.get("extra")
    has_extra_override = "extra" in overrides
    if type(extra_overrides) is dict or isinstance(extra_overrides, Mapping):
        for key in extra_overrides:
            overrides_lower.add(str(key).lower())
    result.update(overrides)
    raw_extra = result.get("extra")
    extra: dict[str, Any] | None = (
        dict(raw_extra) if (type(raw_extra) is dict or isinstance(raw_extra, Mapping)) else None
    )
    if has_explicit_conn_str and extra is not None:
        extra = {
            key: value
            for key, value in extra.items()
            if (str(key).lower() not in _CANONICAL_KEY_LOOKUP and str(key).lower() != "port") or key in overrides
        }
    for aliases in groups:
        canonical = _EXTRA_CANONICAL_KEY_LOOKUP[aliases[0]]
        if canonical.lower() in overrides_lower or any(alias in overrides_lower for alias in aliases):
            for key in tuple(result):
                if _EXTRA_CANONICAL_KEY_LOOKUP.get(key.lower(), key) == canonical and key not in overrides:
                    result.pop(key, None)
            if extra is not None and (
                not has_extra_override
                or canonical.lower() in top_overrides_lower
                or any(alias in top_overrides_lower for alias in aliases)
            ):
                extra = {
                    key: value
                    for key, value in extra.items()
                    if str(_EXTRA_CANONICAL_KEY_LOOKUP.get(str(key).lower(), key)).lower() != canonical.lower()
                }
    if extra is not None:
        if extra:
            result["extra"] = extra
        else:
            result.pop("extra", None)
    return result


def resolve_configured_database(config: "Mapping[str, Any]") -> str | None:
    """Resolve a target database from discrete options or an ODBC string.

    ``mssql-python`` only accepts the ``Database`` keyword and rejects
    ``Initial Catalog``.
    """
    value = config.get("database", config.get("db"))
    if value is None:
        value = next(
            (
                value
                for key, value in parse_odbc_connection_string(str(config.get("connection_string", "")))
                if key.lower() == "database"
            ),
            None,
        )
    return str(value).strip() or None if value is not None else None


def build_profile() -> "DriverParameterProfile":
    """Create the mssql-python driver parameter profile."""
    return DriverParameterProfile(
        name="mssql_python",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_PYFORMAT},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=_custom_type_coercions(),
        default_dialect="tsql",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the mssql-python statement configuration."""
    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "tsql"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def _close_cursor(cursor: Any) -> None:
    """Close a cursor, ignoring one that can no longer be closed."""
    try:
        cursor.close()
    except Exception:
        return


def _constraint_exception_from_message(error: BaseException) -> "SQLSpecError | None":
    """Classify SQL Server constraint messages when a driver omits the native error number."""
    message = str(error)
    redacted = redact_connection_secrets(message)
    normalized = message.lower()
    if "unique key constraint" in normalized or "duplicate key" in normalized:
        return UniqueViolationError(f"SQL Server unique constraint violation. Original error: {redacted}")
    if "cannot insert the value null" in normalized or "does not allow nulls" in normalized:
        return NotNullViolationError(f"SQL Server not-null constraint violation. Original error: {redacted}")
    if "check constraint" in normalized:
        return CheckViolationError(f"SQL Server check constraint violation. Original error: {redacted}")
    if "foreign key constraint" in normalized:
        return ForeignKeyViolationError(f"SQL Server foreign key constraint violation. Original error: {redacted}")
    return None


def _custom_type_coercions() -> "dict[type, Callable[[Any], Any]]":
    """Return custom type coercions for mssql-python."""
    return {bool: _identity, int: _identity, float: _identity, bytes: _identity, **build_uuid_coercions(native=True)}


def _identity(value: Any) -> Any:
    return value


def _merge_connection_string(raw_conn_str: str, config: dict[str, Any]) -> str:
    if "\x00" in raw_conn_str or "\r" in raw_conn_str or "\n" in raw_conn_str:
        msg = "ODBC connection_string contains disallowed control characters."
        raise ImproperConfigurationError(msg)
    if not config:
        return raw_conn_str

    options: dict[str, tuple[str, str]] = {}
    for raw_key, raw_value in parse_odbc_connection_string(raw_conn_str):
        canonical_key = _CANONICAL_KEY_LOOKUP.get(raw_key.lower(), raw_key)
        options[canonical_key.lower()] = (canonical_key, raw_value)

    server = pop_alias(
        config,
        _SERVER_ALIASES,
        option_name="server",
        strict=True,
        error_prefix="Conflicting mssql-python connection aliases",
    )
    port = config.pop("port", None)
    written_discrete: set[str] = set()
    if server is not None:
        options["server"] = ("Server", _format_connection_value("Server", _append_port(str(server), port)))
        written_discrete.add("server")
    elif port is not None and "server" in options:
        disp, val = options["server"]
        options["server"] = (disp, _format_connection_value(disp, _append_port(val, port)))
        written_discrete.add("server")

    for keys, option_name, strict in _CONNECTION_STRING_KEYS:
        if option_name == "Server":
            continue
        value = pop_alias(
            config,
            keys,
            option_name=option_name,
            strict=strict,
            error_prefix="Conflicting mssql-python connection aliases",
        )
        if value is not None:
            value = _normalize_option_value(option_name, value)
            lower_name = option_name.lower()
            options[lower_name] = (option_name, _format_connection_value(option_name, value))
            written_discrete.add(lower_name)

    for key, value in config.items():
        if value is not None:
            canonical_key = _CANONICAL_KEY_LOOKUP.get(key.lower(), key)
            lower_key = canonical_key.lower()
            if lower_key not in written_discrete:
                value = _normalize_option_value(canonical_key, value)
                options[lower_key] = (canonical_key, _format_connection_value(canonical_key, value))
                written_discrete.add(lower_key)

    return ";".join(f"{name}={val}" for name, val in options.values()) + ";"


def _normalize_option_value(option_name: str, value: Any) -> Any:
    """Validate option-specific constraints before ODBC serialization."""
    if option_name == "VectorTypeSupport":
        normalized = str(value).strip().lower()
        if normalized not in _VALID_VECTOR_TYPE_SUPPORT:
            msg = f"Invalid VectorTypeSupport value {value!r}; expected 'off', 'v1', or 'v2'."
            raise ImproperConfigurationError(msg)
        return normalized
    return value


def _format_connection_value(key: str, value: Any) -> str:
    """Validate an ODBC keyword and format its value using MS-ODBCSTR brace escaping."""
    return format_odbc_value(key, value, key_label="ODBC connection parameter", extra_special=" \t\v\f")


def _split_validated_tsql_parts(cleaned: str, *, raw_identifier: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    quote_end: str | None = None
    idx = 0
    length = len(cleaned)
    while idx < length:
        ch = cleaned[idx]
        if quote_end is not None:
            if ch == quote_end:
                if idx + 1 < length and cleaned[idx + 1] == quote_end:
                    buf.append(ch)
                    buf.append(ch)
                    idx += 2
                    continue
                quote_end = None
            buf.append(ch)
            idx += 1
            continue
        if ch in {"[", '"'}:
            if "".join(buf).strip():
                msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
                raise ImproperConfigurationError(msg)
            quote_end = "]" if ch == "[" else '"'
            buf.append(ch)
            idx += 1
            continue
        if ch == ".":
            parts.append(_validate_tsql_segment("".join(buf), raw_identifier=raw_identifier))
            buf.clear()
            idx += 1
            continue
        buf.append(ch)
        idx += 1
    if quote_end is not None:
        msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
        raise ImproperConfigurationError(msg)
    parts.append(_validate_tsql_segment("".join(buf), raw_identifier=raw_identifier))
    return parts


def _validate_tsql_segment(raw_segment: str, *, raw_identifier: str) -> str:
    segment = raw_segment.strip()
    if not segment:
        msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
        raise ImproperConfigurationError(msg)
    if segment[0] == "[":
        if len(segment) < _MIN_QUOTED_LEN or segment[-1] != "]":
            msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
            raise ImproperConfigurationError(msg)
        inner = segment[1:-1]
        if not inner or "]" in inner.replace("]]", ""):
            msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
            raise ImproperConfigurationError(msg)
        return inner.replace("]]", "]")
    if segment[0] == '"':
        if len(segment) < _MIN_QUOTED_LEN or segment[-1] != '"':
            msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
            raise ImproperConfigurationError(msg)
        inner = segment[1:-1]
        if not inner or '"' in inner.replace('""', ""):
            msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
            raise ImproperConfigurationError(msg)
        return inner.replace('""', '"')
    if _UNQUOTED_TSQL_IDENTIFIER_PATTERN.fullmatch(segment) is None:
        msg = f"Invalid SQL Server bulk identifier: {raw_identifier!r}."
        raise ImproperConfigurationError(msg)
    return segment


def _unbrace_odbc_value(value: str) -> str:
    """Unwrap one matching pair of MS-ODBCSTR outer braces and unescape doubled closing braces."""
    cleaned = value.strip()
    if len(cleaned) >= _MIN_QUOTED_LEN and cleaned[0] == "{" and cleaned[-1] == "}":
        inner = cleaned[1:-1]
        if "}" not in inner.replace("}}", ""):
            return inner.replace("}}", "}")
    return value


def _parse_tcp_port(port: Any) -> int:
    """Validate a TCP port value as an integer in ``1..65535``."""
    if isinstance(port, bool):
        msg = "mssql-python port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if isinstance(port, int):
        parsed = port
    elif isinstance(port, str):
        stripped = port.strip()
        if not stripped or not stripped.isdigit():
            msg = "mssql-python port must be an integer between 1 and 65535."
            raise ImproperConfigurationError(msg)
        parsed = int(stripped)
    else:
        msg = "mssql-python port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if not 1 <= parsed <= _MAX_TCP_PORT:
        msg = "mssql-python port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    return parsed


def _append_port(server: str, port: Any) -> str:
    """Append ``,port`` to a SQL Server host while handling braced, ``tcp:``, and IPv6 endpoints."""
    unbraced = _unbrace_odbc_value(server)
    if port is None:
        return unbraced
    parsed_port = _parse_tcp_port(port)
    lowered = unbraced.lower()
    if lowered.startswith(("np:", "lpc:")):
        return unbraced
    prefix = ""
    body = unbraced
    if lowered.startswith("tcp:"):
        prefix = unbraced[:4]
        body = unbraced[4:]
    if "," in body or "\\" in body:
        return unbraced
    if body.startswith("["):
        close_idx = body.find("]")
        if close_idx <= 1:
            msg = "Invalid IPv6 SQL Server endpoint."
            raise ImproperConfigurationError(msg)
        suffix = body[close_idx + 1 :].strip()
        if suffix:
            return unbraced
        return f"{prefix}{body},{parsed_port}"
    if body.count(":") > 1:
        return f"{prefix}{body},{parsed_port}"
    if ":" in body:
        return unbraced
    return f"{prefix}{body},{parsed_port}"


driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
