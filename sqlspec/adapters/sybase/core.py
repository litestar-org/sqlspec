"""Sybase ASE adapter compiled helpers."""

import re
from collections.abc import Callable, Mapping, Sized
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import parse_qs, unquote, urlsplit

from sqlspec.adapters.sybase._typing import SybaseError
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.dialects.sybase import Sybase as _SybaseDialect
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.utils._config_aliases import parse_bool_option, pop_alias
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_guards import has_rowcount, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Sequence
    from logging import Logger

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._validator import ParameterValidator
    from sqlspec.core.statement import StatementConfig

__all__ = (
    "DEFAULT_SYBASE_CONN_PROPERTIES",
    "DEFAULT_SYBASE_TDS_VERSION",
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
    "format_identifier",
    "has_literal_percent",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "prepare_execute_many_statement",
    "prepare_execution_statement",
    "quote_bracket_identifier",
    "resolve_column_names",
    "resolve_column_types",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "split_schema_and_table",
)

DEFAULT_SYBASE_CONN_PROPERTIES: Final[str] = (
    "SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;"
)
DEFAULT_SYBASE_TDS_VERSION: Final[str] = "5.0"

logger: Final = get_logger("sqlspec.adapters.sybase")

_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:\(([-]?\d+)(?:,|\))|\bMsg\s+([-]?\d+)\b)")
_READ_ONLY_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:\[25006\]|\bSQLSTATE[=:\s]+['\"]?25006\b)", re.IGNORECASE
)
_IMPLICIT_UPPER_COLUMN_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?!\d)(?:[A-Z0-9_]+)\Z")
_MIN_QUOTED_LEN: Final[int] = 2
_MAX_TCP_PORT: Final[int] = 65535
_SYBASE_CONSTRAINT_547: Final[int] = 547
_SYBASE_QUERY_BOOL_KEYS: Final[frozenset[str]] = frozenset({"as_dict", "autocommit", "read_only"})
_SYBASE_QUERY_NUMBER_KEYS: Final[frozenset[str]] = frozenset({"arraysize", "login_timeout", "port", "timeout"})
_SYBASE_QUERY_STR_KEYS: Final[frozenset[str]] = frozenset({
    "appname",
    "charset",
    "conn_properties",
    "database",
    "encryption",
    "tds_version",
})
_SYBASE_VALID_ENCRYPTION: Final[frozenset[str]] = frozenset({"default", "off", "request", "require"})
_SYBASE_READ_ONLY: Final[int] = 3906
_COLUMN_CACHE_MAX_SIZE: Final[int] = 256
_TYPE_CODE_STRING: Final[int] = 1
_TYPE_CODE_BINARY: Final[int] = 2
_TYPE_CODE_NUMBER: Final[int] = 3
_TYPE_CODE_DATETIME: Final[int] = 4
_TYPE_CODE_DECIMAL: Final[int] = 5
_MIN_DESCRIPTION_LEN: Final[int] = 2
_DECIMAL_PRECISION_INDEX: Final[int] = 4
_DECIMAL_SCALE_INDEX: Final[int] = 5
_MIN_DECIMAL_DESCRIPTION_LEN: Final[int] = 6
_SYBASE_MAX_DECIMAL_PRECISION: Final[int] = 38
_ERROR_CODE_MAPPING: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    3906: (ReadOnlyTransactionError, "read-only database"),
    2601: (UniqueViolationError, "unique index violation"),
    2627: (UniqueViolationError, "unique constraint violation"),
    546: (ForeignKeyViolationError, "foreign key constraint violation"),
    548: (CheckViolationError, "check constraint violation"),
    233: (NotNullViolationError, "not-null constraint violation"),
    515: (NotNullViolationError, "not-null constraint violation"),
    1205: (DeadlockError, "deadlock detected"),
    12205: (QueryTimeoutError, "lock wait period exceeded"),
    -2: (QueryTimeoutError, "query timeout"),
    1222: (QueryTimeoutError, "lock request time out period exceeded"),
    102: (SQLParsingError, "SQL syntax error"),
    105: (SQLParsingError, "unclosed quotation mark"),
    156: (SQLParsingError, "incorrect syntax near keyword"),
    11021: (SQLParsingError, "invalid function invocation"),
    207: (NotFoundError, "invalid column name"),
    208: (NotFoundError, "object not found"),
    4002: (DatabaseConnectionError, "login failed"),
    4060: (DatabaseConnectionError, "cannot open database"),
    18456: (DatabaseConnectionError, "login failed"),
    20002: (DatabaseConnectionError, "Adaptive Server connection failed"),
    20009: (DatabaseConnectionError, "Adaptive Server is unavailable or does not exist"),
    1105: (OperationalError, "cannot allocate space in database"),
    2762: (OperationalError, "DDL command is not allowed within a multi-statement transaction"),
    20047: (OperationalError, "DBPROCESS is dead or not enabled"),
    168: (DataError, "numeric scale conversion error"),
    220: (DataError, "arithmetic overflow error"),
    241: (DataError, "datetime conversion error"),
    242: (DataError, "datetime conversion out of range"),
    245: (DataError, "data conversion error"),
    247: (DataError, "arithmetic overflow during conversion"),
    3606: (DataError, "arithmetic overflow occurred"),
    9502: (DataError, "character or binary data would be truncated"),
    229: (PermissionDeniedError, "permission denied"),
    230: (PermissionDeniedError, "permission denied"),
    262: (PermissionDeniedError, "permission denied"),
    10330: (PermissionDeniedError, "object permission denied"),
    10331: (PermissionDeniedError, "database permission denied"),
    10332: (PermissionDeniedError, "execute permission denied"),
}


def quote_bracket_identifier(identifier: str) -> str:
    """Quote a Sybase T-SQL identifier with square brackets."""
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


def format_identifier(identifier: str) -> str:
    """Format a Sybase T-SQL identifier with bracket quoting."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    return ".".join([quote_bracket_identifier(part) for part in parts])


def build_insert_statement(table: str, columns: "list[str]") -> str:
    """Build a pymssql-compatible INSERT statement for Sybase ASE."""
    column_clause = ", ".join([quote_bracket_identifier(column) for column in columns])
    placeholders = ", ".join(["%s"] * len(columns)) if columns else ""
    return f"INSERT INTO {format_identifier(table)} ({column_clause}) VALUES ({placeholders})"


def has_literal_percent(sql: str, parameters: Any, validator: "ParameterValidator") -> bool:
    """Return whether ``sql`` contains literal ``%s`` or ``%d`` tokens outside positional placeholders."""
    if not parameters or not isinstance(parameters, (tuple, list)) or "%" not in sql:
        return False
    token_count = sql.count("%s") + sql.count("%d")
    if token_count == 0 or token_count == len(parameters):
        return False
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="sybase")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    return token_count > len(placeholders)


def prepare_execution_statement(sql: str, parameters: Any, validator: "ParameterValidator") -> "tuple[str, Any]":
    """Prepare SQL and parameters for Sybase ``pymssql`` ``cursor.execute``.

    ``pymssql`` runs client-side ``%s``/``%d`` substitution whenever a second
    argument is passed (even ``None`` or ``()``) and does not unescape ``%%``.
    Callers must omit the parameter argument when the returned parameters value
    is ``None``. Positional mode leaves bare ``%``, ``%%``, and ``%(name)s``
    literals untouched, so positional ``%s`` placeholders are rewritten to
    ``%(name)s`` keys with a ``dict`` payload only when literal ``%s`` or
    ``%d`` tokens appear outside real placeholders.
    """
    normalized = normalize_execute_parameters(parameters)
    if not normalized:
        return sql, None
    if "%" not in sql or not isinstance(normalized, tuple):
        return sql, normalized
    param_count = len(normalized)
    token_count = sql.count("%s") + sql.count("%d")
    if token_count <= param_count:
        return sql, normalized
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="sybase")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or token_count <= len(placeholders):
        return sql, normalized
    rewritten_sql, keys = _rewrite_positional_to_named(sql, placeholders)
    return rewritten_sql, {key: normalized[index] for index, key in enumerate(keys)}


def prepare_execute_many_statement(sql: str, parameters: Any, validator: "ParameterValidator") -> "tuple[str, Any]":
    """Prepare SQL and parameter batch for Sybase ``pymssql`` ``cursor.executemany``."""
    normalized = normalize_execute_many_parameters(parameters)
    if not normalized or "%" not in sql:
        return sql, normalized
    rows = normalized if isinstance(normalized, (list, tuple)) else list(normalized)
    if not rows:
        return sql, rows
    first = rows[0]
    if not isinstance(first, (tuple, list)):
        return sql, rows
    param_count = len(first)
    token_count = sql.count("%s") + sql.count("%d")
    if token_count <= param_count:
        return sql, rows
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="sybase")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or token_count <= len(placeholders):
        return sql, rows
    if any(not isinstance(row, (tuple, list)) or len(row) != param_count for row in rows):
        return sql, rows
    rewritten_sql, keys = _rewrite_positional_to_named(sql, placeholders)
    return rewritten_sql, [{key: row[index] for index, key in enumerate(keys)} for row in rows]


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize parameters for Sybase pymssql execute calls."""
    if parameters is None:
        return None
    if isinstance(parameters, list):
        return tuple(parameters)
    return parameters


def normalize_execute_many_parameters(parameters: Any) -> Any:
    """Normalize parameters for Sybase pymssql executemany calls."""
    return parameters


def build_profile() -> "DriverParameterProfile":
    """Create the Sybase ASE driver parameter profile."""
    return DriverParameterProfile(
        name="sybase",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_PYFORMAT},
        default_execution_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_styles={ParameterStyle.POSITIONAL_PYFORMAT},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=_custom_type_coercions(),
        default_dialect="sybase",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the Sybase ASE statement configuration."""
    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "sybase"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply Sybase ASE driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)
    features.setdefault("enable_lowercase_column_names", False)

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


def create_mapped_exception(error: BaseException, *, logger: "Logger | None" = None) -> SQLSpecError:
    """Map a Sybase ASE exception to SQLSpec's exception hierarchy."""
    raw_sqlstate = getattr(error, "sqlstate", None)
    sqlstate = raw_sqlstate.strip().upper() if isinstance(raw_sqlstate, str) else None
    raw_message = str(error)
    error_number = extract_error_number(error)
    if (
        sqlstate == "25006"
        or _READ_ONLY_SQLSTATE_PATTERN.search(raw_message) is not None
        or error_number == _SYBASE_READ_ONLY
    ):
        mapped_readonly = ReadOnlyTransactionError(redact_connection_secrets(raw_message))
        mapped_readonly.__cause__ = error
        return mapped_readonly

    redacted = redact_connection_secrets(raw_message)
    if error_number == _SYBASE_CONSTRAINT_547:
        message = raw_message
        if "check constraint" in message.lower():
            return CheckViolationError(f"Sybase ASE error 547: check constraint violation. Original error: {redacted}")
        return ForeignKeyViolationError(
            f"Sybase ASE error 547: foreign key constraint violation. Original error: {redacted}"
        )
    if error_number is not None:
        mapping = _ERROR_CODE_MAPPING.get(error_number)
        if mapping is not None:
            error_class, description = mapping
            return error_class(f"Sybase ASE error {error_number}: {description}. Original error: {redacted}")
        if logger is not None:
            logger.debug("Unmapped Sybase ASE error number: %s", error_number)

    constraint_exception = _constraint_exception_from_message(error)
    if constraint_exception is not None:
        return constraint_exception

    exc_name = type(error).__name__
    if exc_name == "InterfaceError":
        return DatabaseConnectionError(f"Sybase ASE interface error. Original error: {redacted}")
    if exc_name == "IntegrityError":
        return IntegrityError(f"Sybase ASE integrity error. Original error: {redacted}")
    if exc_name == "OperationalError":
        return OperationalError(f"Sybase ASE operational error. Original error: {redacted}")
    if exc_name == "DataError":
        return DataError(f"Sybase ASE data error. Original error: {redacted}")
    return SQLSpecError(f"Sybase ASE database error. Original error: {redacted}")


def resolve_column_names(
    description: "Sequence[Any] | None",
    column_name_cache: "dict[tuple[tuple[Any, ...], bool], list[str]] | None" = None,
    *,
    lowercase: bool = False,
) -> "list[str]":
    """Resolve ordered column names from cursor metadata."""
    if not description:
        return []
    raw_names = tuple(desc[0] for desc in description)
    if column_name_cache is None:
        return _normalize_column_names(list(raw_names), lowercase)
    cache_key = (raw_names, lowercase)
    cached = column_name_cache.get(cache_key)
    if cached is not None:
        return cached
    column_names = _normalize_column_names(list(raw_names), lowercase)
    if len(column_name_cache) >= _COLUMN_CACHE_MAX_SIZE:
        column_name_cache.pop(next(iter(column_name_cache)))
    column_name_cache[cache_key] = column_names
    return column_names


def resolve_column_types(description: "Sequence[Any] | None", *, lowercase: bool = False) -> "dict[str, str] | None":
    """Map Sybase ``pymssql`` ``cursor.description`` entries to neutral Arrow type tokens.

    ``pymssql`` exposes unhashable ``DBAPIType`` values (``1=STRING``,
    ``2=BINARY``, ``3=NUMBER``, ``4=DATETIME``, ``5=DECIMAL``), so comparisons
    use ``==`` instead of dict lookups. Ambiguous ``BINARY`` and ``NUMBER``
    codes map to ``"null"`` so all-NULL columns stay Arrow ``null`` rather than
    being coerced to ``string``.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        if len(col) < _MIN_DESCRIPTION_LEN:
            continue
        raw_name = col[0]
        type_code = col[1]
        if not raw_name or type_code is None or isinstance(type_code, bool):
            continue
        name = _normalize_column_name(raw_name, lowercase)
        if type_code == _TYPE_CODE_STRING:
            column_types[name] = "string"
        elif type_code == _TYPE_CODE_DATETIME:
            column_types[name] = "timestamp"
        elif type_code == _TYPE_CODE_DECIMAL:
            column_types[name] = _decimal_token(col)
        elif type_code in (_TYPE_CODE_BINARY, _TYPE_CODE_NUMBER):
            column_types[name] = "null"
    return column_types or None


def collect_rows(
    fetched_data: "Sequence[Any] | None",
    description: "Sequence[Any] | None",
    column_name_cache: "dict[tuple[tuple[Any, ...], bool], list[str]] | None" = None,
    *,
    lowercase: bool = False,
) -> "tuple[list[Any], list[str], Literal['dict', 'tuple', 'record']]":
    """Collect Sybase pymssql rows, preserving dictionary or tuple row shape."""
    column_names = resolve_column_names(description, column_name_cache, lowercase=lowercase)
    if not fetched_data:
        return [], column_names, "tuple"
    rows = fetched_data if isinstance(fetched_data, list) else list(fetched_data)
    if isinstance(rows[0], dict):
        if lowercase:
            rows = _normalize_dict_rows(rows)
        return rows, column_names, "dict"
    return rows, column_names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from a Sybase pymssql cursor."""
    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and rowcount >= 0:
        return rowcount
    return 0


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[dict[Any, Any], bool] | dict[Any, Any]",
) -> "SQLResult | None":
    """Execute a cached statement on a Sybase pymssql connection and build its result.

    Args:
        connection: pymssql connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: Session-local column name cache and lowercase flag, or a bare cache mapping.

    Returns:
        The statement result, or ``None`` when the statement has no parameters or the compiled SQL
        holds a literal percent that needs escaping.

    Raises:
        SQLSpecError: Mapped from any other exception the statement raises.
    """
    parameters = tuple(params) if isinstance(params, list) else params
    if not parameters:
        return None
    compiled_sql = cached.compiled_sql
    if has_literal_percent(compiled_sql, parameters, statement_config.parameter_validator):
        return None
    if isinstance(state, tuple):
        column_name_cache, lowercase = state
    else:
        column_name_cache = state
        lowercase = False
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(compiled_sql, parameters)
            if not cached.operation_profile.returns_rows:
                return DMLResult(cached.operation_type, resolve_rowcount(cursor))
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, _row_format = collect_rows(
                fetched_data, description, column_name_cache, lowercase=lowercase
            )
            result = SQLResult.create_cached_select(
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
            column_types = resolve_column_types(description, lowercase=lowercase)
            if column_types:
                result.set_metadata("column_types", column_types)
            return result
        finally:
            _close_cursor(cursor)
    except SQLSpecError:
        raise
    except SybaseError as exc:
        mapped_error = create_mapped_exception(exc, logger=logger)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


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
    """Extract integer Sybase ASE error code from an exception if present.

    Checks native integer attributes (number, error_code, errno) or args[0] before regex.
    """
    if exc is None:
        return None
    for attr in ("number", "error_code", "errno"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and not isinstance(val, bool) and val != 0:
            return val
    if exc.args:
        first = exc.args[0]
        if isinstance(first, int) and not isinstance(first, bool) and first != 0:
            return first
        if isinstance(first, tuple) and first:
            nested = first[0]
            if isinstance(nested, int) and not isinstance(nested, bool) and nested != 0:
                return nested
    matches = _ERROR_NUMBER_PATTERN.findall(str(exc))
    if not matches:
        return None
    last_match = matches[-1]
    return int(last_match[0] or last_match[1])


_SYBASE_ALIAS_MAP: Final[dict[str, str]] = {
    "server": "server",
    "host": "server",
    "freetds_server": "server",
    "server_alias": "server",
    "database": "database",
    "db": "database",
    "user": "user",
    "username": "user",
    "tds_version": "tds_version",
    "_sybase_tds_version": "tds_version",
}
_SYBASE_TIMEOUT_KEYS: Final[tuple[str, ...]] = ("timeout", "login_timeout")


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build a normalized Sybase ASE connection configuration dictionary.

    Host connections default to port 5000 when no port, instance, or IPv6
    literal is encoded in ``server``. FreeTDS section aliases retain an
    explicit port and a private marker for pool validation. Session properties,
    autocommit and charset receive ASE defaults unless supplied by the caller.
    Explicit top-level parameters take precedence over ``extra`` entries across
    canonical aliases (``server``/``host``/``freetds_server``/``server_alias``,
    ``database``/``db``, ``user``/``username``, ``tds_version``). ``timeout``
    and ``login_timeout`` must be non-negative integers because ``pymssql``
    truncates values via ``int()``.
    The pool validates protocol configuration without modifying ``TDSVER``.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Normalized connection parameters.

    Raises:
        ImproperConfigurationError: If ``extra`` is not a mapping, a timeout is
            invalid, or ``tds_version`` is not ``'5.0'``.
    """
    config = {k: v for k, v in connection_config.items() if k != "extra" and v is not None}
    extra = connection_config.get("extra")
    if extra is not None and not isinstance(extra, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    if isinstance(extra, Mapping):
        present_canonical = {_SYBASE_ALIAS_MAP.get(str(k), str(k)) for k in config}
        for extra_key, extra_value in extra.items():
            if extra_value is None:
                continue
            key_str = str(extra_key)
            canonical = _SYBASE_ALIAS_MAP.get(key_str, key_str)
            if canonical not in present_canonical:
                config[key_str] = extra_value
                present_canonical.add(canonical)
    freetds_server = _validate_server_alias(config.pop("freetds_server", None))
    server_alias = _validate_server_alias(config.pop("server_alias", None))
    alias_flag = config.pop("is_server_alias", False)
    is_server_alias = bool(config.pop("_sybase_server_alias", False) or alias_flag)
    server = pop_alias(config, ("server", "host"))
    alias = freetds_server if freetds_server is not None else server_alias
    if alias is not None:
        config["server"] = alias
        is_server_alias = True
    else:
        config["server"] = "localhost" if server is None else server
    if is_server_alias:
        config["_sybase_server_alias"] = True
    else:
        _normalize_server_and_port(config, default_port=5000)
    config.setdefault("charset", "UTF-8")
    config.setdefault("autocommit", True)
    config.setdefault("conn_properties", DEFAULT_SYBASE_CONN_PROPERTIES)
    database = pop_alias(config, ("database", "db"))
    if database is not None:
        config["database"] = database
    user = pop_alias(config, ("user", "username"))
    if user is not None:
        config["user"] = user
    for timeout_key in _SYBASE_TIMEOUT_KEYS:
        if timeout_key in config:
            _validate_timeout_int(timeout_key, config[timeout_key])
    tds_raw = pop_alias(config, ("tds_version", "_sybase_tds_version"))
    tds_version = DEFAULT_SYBASE_TDS_VERSION if tds_raw is None else str(tds_raw).strip()
    if tds_version != DEFAULT_SYBASE_TDS_VERSION:
        msg = f"Sybase ASE only supports TDS version '5.0', got {tds_version!r}."
        raise ImproperConfigurationError(msg)
    config["_sybase_tds_version"] = tds_version
    return config


def merge_sybase_derive_overrides(base_config: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve explicit endpoint aliases in a fresh derivation mapping.

    Top-level ``overrides`` keys take precedence over ``overrides['extra']``
    entries when resolving ``server``/``host``, ``freetds_server``/``server_alias``,
    ``user``/``username``, ``database``/``db``, and endpoint qualifier resets.
    """
    config = dict(base_config)
    config.update(overrides)
    explicit = dict(overrides)
    extra_in = explicit.pop("extra", None)
    extra_map = dict(extra_in) if isinstance(extra_in, Mapping) else {}
    if "url" in explicit:
        explicit.update(parse_sybase_replica_endpoint(str(explicit.pop("url"))))
        config.update(explicit)
        config.pop("url", None)
    for canonical, alias in (("user", "username"), ("database", "db")):
        top_canonical = explicit.get(canonical)
        top_alias = explicit.get(alias)
        extra_canonical = extra_map.get(canonical)
        extra_alias = extra_map.get(alias)
        if canonical in explicit or alias in explicit or canonical in extra_map or alias in extra_map:
            config.pop(alias, None)
            if top_canonical is not None:
                config[canonical] = top_canonical
            elif top_alias is not None:
                config[canonical] = top_alias
            elif extra_canonical is not None:
                config[canonical] = extra_canonical
            elif extra_alias is not None:
                config[canonical] = extra_alias
    top_server = explicit.get("server")
    if top_server is None:
        top_server = explicit.get("host")
    top_freetds = _validate_server_alias(explicit.get("freetds_server"))
    top_server_alias = _validate_server_alias(explicit.get("server_alias"))
    extra_freetds = _validate_server_alias(extra_map.get("freetds_server"))
    extra_server_alias = _validate_server_alias(extra_map.get("server_alias"))
    alias_name = next((candidate for candidate in (top_freetds, top_server_alias) if candidate), None)
    if alias_name is None and top_server is None:
        alias_name = next((candidate for candidate in (extra_freetds, extra_server_alias) if candidate), None)
    top_has_alias_flag = "is_server_alias" in explicit or "_sybase_server_alias" in explicit
    extra_has_alias_flag = "is_server_alias" in extra_map or "_sybase_server_alias" in extra_map
    has_alias_flag = top_has_alias_flag or extra_has_alias_flag
    flag_source = explicit if top_has_alias_flag else extra_map
    explicit_alias_flag = bool(flag_source.get("is_server_alias") or flag_source.get("_sybase_server_alias"))
    for key in ("freetds_server", "server_alias", "is_server_alias"):
        config.pop(key, None)
    has_server_override = "server" in explicit or "host" in explicit or "server" in extra_map or "host" in extra_map
    has_port_override = "port" in explicit or "port" in extra_map
    if alias_name is not None:
        config["server"] = alias_name
        config["_sybase_server_alias"] = True
        config.pop("host", None)
    elif has_server_override:
        if explicit_alias_flag:
            config["_sybase_server_alias"] = True
        else:
            config.pop("_sybase_server_alias", None)
        chosen_server = explicit.get("server")
        if chosen_server is None:
            chosen_server = explicit.get("host")
        if chosen_server is None:
            chosen_server = extra_map.get("server")
        if chosen_server is None:
            chosen_server = extra_map.get("host")
        if chosen_server is not None:
            config["server"] = chosen_server
            if (
                isinstance(chosen_server, str)
                and not has_port_override
                and _server_has_endpoint_qualifier(chosen_server)
            ):
                config.pop("port", None)
        config.pop("host", None)
    elif has_alias_flag:
        if explicit_alias_flag:
            config["_sybase_server_alias"] = True
        else:
            config.pop("_sybase_server_alias", None)
    return config


def parse_sybase_replica_endpoint(endpoint: str) -> dict[str, Any]:
    """Parse a reader URL or host endpoint without connecting."""
    try:
        parsed = urlsplit(endpoint if "://" in endpoint else "//" + endpoint)
        hostname, port = parsed.hostname, parsed.port
    except ValueError:
        msg = "Invalid sybase replica endpoint"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if not hostname or parsed.fragment or (parsed.scheme and parsed.scheme not in {"sybase", "ase"}):
        msg = "Invalid sybase replica endpoint"
        raise ImproperConfigurationError(msg)
    config: dict[str, Any] = {"host": hostname}
    if port is not None:
        config["port"] = port
    if parsed.username is not None:
        config["user"] = unquote(parsed.username)
    if parsed.password is not None:
        config["password"] = unquote(parsed.password)
    if parsed.path.strip("/"):
        config["database"] = unquote(parsed.path.strip("/"))
    if parsed.query:
        for key, values in parse_qs(parsed.query, keep_blank_values=False).items():
            if len(values) != 1:
                msg = f"Duplicate query parameter in sybase replica endpoint: {key!r}"
                raise ImproperConfigurationError(msg)
            norm_key = key.strip().lower()
            raw_val = values[0]
            if norm_key in _SYBASE_QUERY_BOOL_KEYS:
                config[norm_key] = parse_bool_option(
                    norm_key,
                    raw_val,
                    error_message=f"Invalid boolean query parameter {norm_key!r} in sybase replica endpoint",
                )
            elif norm_key in _SYBASE_QUERY_NUMBER_KEYS:
                config[norm_key] = _parse_query_number(norm_key, raw_val)
            elif norm_key in _SYBASE_QUERY_STR_KEYS:
                if norm_key == "encryption" and raw_val.lower() not in _SYBASE_VALID_ENCRYPTION:
                    msg = f"Invalid encryption value in sybase replica endpoint: {raw_val!r}"
                    raise ImproperConfigurationError(msg)
                if norm_key == "tds_version" and raw_val.strip() != DEFAULT_SYBASE_TDS_VERSION:
                    msg = f"Sybase ASE only supports TDS version '5.0', got {raw_val!r}."
                    raise ImproperConfigurationError(msg)
                config[norm_key] = raw_val.lower() if norm_key == "encryption" else raw_val
            else:
                msg = f"Unsupported query parameter in sybase replica endpoint: {key!r}"
                raise ImproperConfigurationError(msg)
    return config


def _validate_server_alias(value: Any) -> str | None:
    """Validate a FreeTDS server alias, rejecting blank or whitespace-only values."""
    if value is None:
        return None
    if not isinstance(value, str):
        msg = "Sybase FreeTDS server alias must be a non-empty string."
        raise ImproperConfigurationError(msg)
    cleaned = value.strip()
    if not cleaned:
        msg = "Sybase FreeTDS server alias must be a non-empty string."
        raise ImproperConfigurationError(msg)
    return cleaned


def _server_has_endpoint_qualifier(server: str) -> bool:
    """Return True when ``server`` already includes a port, instance, or IPv6 literal."""
    cleaned = server.strip()
    return "\\" in cleaned or "," in cleaned or ":" in cleaned or cleaned.startswith("[")


def _parse_tcp_port(port: Any) -> int:
    """Validate a TCP port value as an integer in ``1..65535``."""
    if isinstance(port, bool):
        msg = "Sybase port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if isinstance(port, int):
        parsed = port
    elif isinstance(port, str):
        stripped = port.strip()
        if not stripped or not stripped.isdigit():
            msg = "Sybase port must be an integer between 1 and 65535."
            raise ImproperConfigurationError(msg)
        parsed = int(stripped)
    else:
        msg = "Sybase port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if not 1 <= parsed <= _MAX_TCP_PORT:
        msg = "Sybase port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    return parsed


def _validate_timeout_int(key: str, value: Any) -> int:
    """Reject booleans, floats, and negative values for integer FreeTDS timeouts."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        msg = f"sybase {key!r} must be a non-negative integer (seconds)."
        raise ImproperConfigurationError(msg)
    return value


def _parse_query_number(key: str, raw_value: str) -> int:
    """Parse a numeric URL query parameter for Sybase replica endpoints."""
    if key == "port":
        return _parse_tcp_port(raw_value)
    if key == "arraysize":
        try:
            parsed_int = int(raw_value)
        except ValueError:
            msg = f"Invalid integer query parameter {key!r} in sybase replica endpoint"
            raise with_cause(ImproperConfigurationError(msg), None) from None
        if parsed_int < 1:
            msg = f"Query parameter {key!r} in sybase replica endpoint must be positive"
            raise ImproperConfigurationError(msg)
        return parsed_int
    try:
        parsed_int = int(raw_value.strip())
    except ValueError:
        msg = f"Invalid integer query parameter {key!r} in sybase replica endpoint; expected a non-negative integer"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    return _validate_timeout_int(key, parsed_int)


def _normalize_server_and_port(config: "dict[str, Any]", *, default_port: int) -> None:
    """Normalize ``host,port``, ``host:port``, IPv6, and named-instance server strings."""
    raw_port = config.pop("port", None)
    explicit_port = _parse_tcp_port(raw_port) if raw_port is not None else None
    server = config.get("server")
    if not isinstance(server, str):
        config["port"] = explicit_port if explicit_port is not None else default_port
        return
    cleaned = server.strip()
    if cleaned.count("\\") > 1:
        msg = "Invalid Sybase server instance syntax: expected at most one backslash."
        raise ImproperConfigurationError(msg)
    if "\\" in cleaned:
        config["server"] = cleaned
        if explicit_port is not None:
            config["port"] = explicit_port
        return
    if cleaned.startswith("["):
        close_idx = cleaned.find("]")
        if close_idx <= 1:
            msg = "Invalid IPv6 Sybase endpoint."
            raise ImproperConfigurationError(msg)
        host = cleaned[1:close_idx]
        suffix = cleaned[close_idx + 1 :].strip()
        embedded_port: int | None = None
        if suffix:
            if suffix[0] not in {":", ","}:
                msg = "Invalid IPv6 Sybase endpoint."
                raise ImproperConfigurationError(msg)
            embedded_port = _parse_tcp_port(suffix[1:])
        effective_port = explicit_port if explicit_port is not None else embedded_port
        if effective_port is not None:
            config["server"] = f"[{host}]:{effective_port}"
            config["port"] = effective_port
        else:
            config["server"] = f"[{host}]"
        return
    if cleaned.count(":") > 1:
        if explicit_port is not None:
            config["server"] = f"[{cleaned}]:{explicit_port}"
            config["port"] = explicit_port
        else:
            config["server"] = cleaned
        return
    if "," in cleaned:
        if cleaned.count(",") > 1:
            msg = "Invalid Sybase host,port syntax."
            raise ImproperConfigurationError(msg)
        host_part, port_part = cleaned.split(",", 1)
        embedded_port = _parse_tcp_port(port_part)
        config["server"] = host_part.strip()
        config["port"] = explicit_port if explicit_port is not None else embedded_port
        return
    if ":" in cleaned:
        host_part, port_part = cleaned.split(":", 1)
        embedded_port = _parse_tcp_port(port_part)
        config["server"] = host_part.strip()
        config["port"] = explicit_port if explicit_port is not None else embedded_port
        return
    config["server"] = cleaned
    config["port"] = explicit_port if explicit_port is not None else default_port


def _rewrite_positional_to_named(sql: str, placeholders: "Sequence[Any]") -> "tuple[str, tuple[str, ...]]":
    prefix = "_sqlspec_p"
    while f"%({prefix}" in sql:
        prefix = f"_{prefix}"
    segments: list[str] = []
    keys: list[str] = []
    copied = 0
    for index, info in enumerate(placeholders):
        key = f"{prefix}{index}"
        keys.append(key)
        pos = info.position
        segments.append(sql[copied:pos])
        segments.append(f"%({key})s")
        copied = pos + len(info.placeholder_text)
    segments.append(sql[copied:])
    return "".join(segments), tuple(keys)


def _close_cursor(cursor: Any) -> None:
    """Close a cursor, ignoring one that can no longer be closed."""
    try:
        cursor.close()
    except Exception:
        return


def _normalize_column_name(name: str, lowercase: bool) -> str:
    """Fold a single implicit-uppercase ASCII column name to lowercase when enabled."""
    if lowercase and name and _IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name):
        return name.lower()
    return name


def _normalize_column_names(column_names: "list[str]", lowercase: bool) -> "list[str]":
    """Lowercase all-uppercase ASCII column names when ``lowercase`` is enabled.

    Identifiers consisting solely of ASCII uppercase letters, digits, and
    underscores (not starting with a digit) are folded to lowercase. Mixed-case,
    leading-digit, and special-character identifiers are preserved unchanged.

    Args:
        column_names: Column names as reported by the cursor description.
        lowercase: Whether to lowercase implicit-uppercase column names.

    Returns:
        Normalized column names in their original order.
    """
    if not lowercase:
        return column_names
    return [name.lower() if name and _IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name) else name for name in column_names]


def _normalize_dict_rows(rows: "list[Any]") -> "list[Any]":
    """Remap implicit-uppercase ASCII keys to lowercase across dictionary rows."""
    if not rows:
        return rows
    raw_keys = list(rows[0].keys())
    str_keys = [key for key in raw_keys if isinstance(key, str)]
    if len(str_keys) == len(raw_keys):
        normalized_keys: list[Any] = list(_normalize_column_names(str_keys, True))
    else:
        normalized_keys = [_normalize_column_name(key, True) if isinstance(key, str) else key for key in raw_keys]
    if normalized_keys == raw_keys:
        return rows
    key_map = dict(zip(raw_keys, normalized_keys, strict=True))
    return [{key_map.get(key, key): value for key, value in row.items()} for row in rows]


def _decimal_token(col: "Sequence[Any]") -> str:
    if len(col) >= _MIN_DECIMAL_DESCRIPTION_LEN:
        precision = col[_DECIMAL_PRECISION_INDEX]
        scale = col[_DECIMAL_SCALE_INDEX]
        if (
            isinstance(precision, int)
            and not isinstance(precision, bool)
            and 1 <= precision <= _SYBASE_MAX_DECIMAL_PRECISION
            and isinstance(scale, int)
            and not isinstance(scale, bool)
            and 0 <= scale <= precision
        ):
            return f"decimal({precision},{scale})"
    return "decimal"


def _bool_to_int(value: bool) -> int:
    return int(value)


def _constraint_exception_from_message(error: BaseException) -> "SQLSpecError | None":
    """Classify Sybase ASE constraint messages when a driver omits the native error number."""
    message = str(error)
    redacted = redact_connection_secrets(message)
    normalized = message.lower()
    if "unique key constraint" in normalized or "duplicate key" in normalized:
        return UniqueViolationError(f"Sybase ASE unique constraint violation. Original error: {redacted}")
    if (
        "cannot insert the value null" in normalized
        or "does not allow nulls" in normalized
        or "does not allow null values" in normalized
    ):
        return NotNullViolationError(f"Sybase ASE not-null constraint violation. Original error: {redacted}")
    if "check constraint" in normalized:
        return CheckViolationError(f"Sybase ASE check constraint violation. Original error: {redacted}")
    if "foreign key constraint" in normalized:
        return ForeignKeyViolationError(f"Sybase ASE foreign key constraint violation. Original error: {redacted}")
    return None


def _custom_type_coercions() -> dict[type, Callable[[Any], Any]]:
    """Return custom type coercions for Sybase ASE."""
    coercions: dict[type, Callable[[Any], Any]] = {bool: _bool_to_int}
    coercions.update(build_uuid_coercions())
    return coercions


_ = _SybaseDialect
driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
