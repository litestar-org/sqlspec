"""pymssql adapter compiled helpers."""

import re
from collections.abc import Callable, Mapping, Sized
from typing import TYPE_CHECKING, Any, Final, Literal

from sqlspec.adapters.pymssql._typing import PymssqlError
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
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
)
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_converters import build_uuid_coercions
from sqlspec.utils.type_guards import has_rowcount, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Sequence
    from logging import Logger

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._validator import ParameterValidator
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
    "format_identifier",
    "has_literal_percent",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "prepare_execute_many_statement",
    "prepare_execution_statement",
    "quote_bracket_identifier",
    "resolve_column_names",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "split_schema_and_table",
)

logger = get_logger("sqlspec.adapters.pymssql")

_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:\(([-]?\d+)(?:,|\))|\bMsg\s+([-]?\d+)\b)")
_MSSQL_CONSTRAINT_547: Final[int] = 547
_MSSQL_REPLICA_UNAVAILABLE: Final[int] = 976
_COLUMN_CACHE_MAX_SIZE: Final[int] = 256
_ODBC_SQLSTATE_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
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
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].replace("]]", "]")
    elif cleaned.startswith('"') and cleaned.endswith('"'):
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
    """Format a T-SQL identifier with bracket quoting."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    return ".".join([quote_bracket_identifier(part) for part in parts])


def build_insert_statement(table: str, columns: "list[str]") -> str:
    """Build a pymssql-compatible INSERT statement."""
    column_clause = ", ".join([quote_bracket_identifier(column) for column in columns])
    placeholders = ", ".join(["%s"] * len(columns))
    return f"INSERT INTO {format_identifier(table)} ({column_clause}) VALUES ({placeholders})"


def has_literal_percent(sql: str, parameters: Any, validator: "ParameterValidator") -> bool:
    """Return whether ``sql`` contains literal percent signs outside positional placeholders."""
    if not parameters or "%" not in sql:
        return False
    if type(parameters) is dict or isinstance(parameters, Mapping):
        return False
    percent_count = sql.count("%")
    if isinstance(parameters, (tuple, list)):
        param_count = len(parameters)
        if percent_count == param_count and sql.count("%s") == param_count:
            return False
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    return percent_count > len(placeholders)


def prepare_execution_statement(sql: str, parameters: Any, validator: "ParameterValidator") -> "tuple[str, Any]":
    """Prepare SQL and parameters for ``pymssql`` ``cursor.execute``.

    ``pymssql`` runs client-side ``%s``/``%d`` substitution whenever a second
    argument is passed (even ``None`` or ``()``) and does not unescape ``%%``.
    Callers must omit the parameter argument when the returned parameters value
    is ``None``. When parameters are bound and ``sql`` contains literal percent
    characters, positional ``%s`` placeholders are rewritten to ``%(name)s``
    keys with a ``dict`` payload so ``pymssql`` leaves ``%s``, ``%d``, and bare
    ``%`` literals untouched.
    """
    normalized = normalize_execute_parameters(parameters)
    if not normalized:
        return sql, None
    if "%" not in sql or type(normalized) is dict or isinstance(normalized, Mapping):
        return sql, normalized
    if not isinstance(normalized, tuple):
        return sql, normalized
    param_count = len(normalized)
    percent_count = sql.count("%")
    if percent_count == param_count and sql.count("%s") == param_count:
        return sql, normalized
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or percent_count == len(placeholders):
        return sql, normalized
    rewritten_sql, keys = _rewrite_positional_to_named(sql, placeholders)
    return rewritten_sql, {key: normalized[index] for index, key in enumerate(keys)}


def prepare_execute_many_statement(sql: str, parameters: Any, validator: "ParameterValidator") -> "tuple[str, Any]":
    """Prepare SQL and parameter batch for ``pymssql`` ``cursor.executemany``."""
    normalized = normalize_execute_many_parameters(parameters)
    if not normalized or "%" not in sql:
        return sql, normalized
    rows = normalized if isinstance(normalized, (list, tuple)) else list(normalized)
    if not rows:
        return sql, rows
    first = rows[0]
    if type(first) is dict or isinstance(first, Mapping):
        return sql, rows
    if not isinstance(first, (tuple, list)):
        return sql, rows
    param_count = len(first)
    percent_count = sql.count("%")
    if percent_count == param_count and sql.count("%s") == param_count:
        return sql, rows
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or percent_count == len(placeholders):
        return sql, rows
    if any(not isinstance(row, (tuple, list)) or len(row) != param_count for row in rows):
        return sql, rows
    rewritten_sql, keys = _rewrite_positional_to_named(sql, placeholders)
    return rewritten_sql, [{key: row[index] for index, key in enumerate(keys)} for row in rows]


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize parameters for pymssql execute calls."""
    if parameters is None:
        return None
    if isinstance(parameters, list):
        return tuple(parameters)
    return parameters


def normalize_execute_many_parameters(parameters: Any) -> Any:
    """Normalize parameters for pymssql executemany calls."""
    return parameters


def build_profile() -> "DriverParameterProfile":
    """Create the pymssql driver parameter profile."""
    return DriverParameterProfile(
        name="pymssql",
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
        default_dialect="tsql",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the pymssql statement configuration."""
    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "tsql"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply pymssql driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)
    features.setdefault("enable_pooling", True)
    features.setdefault("events_backend", "poll_queue")
    features.setdefault("enable_uuid_conversion", False)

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


_SQLSTATE_LENGTH: Final[int] = 5


def extract_sqlstate(error: BaseException) -> str | None:
    """Extract an ODBC SQLSTATE code from a driver error."""
    val = getattr(error, "sqlstate", None)
    if isinstance(val, str) and val:
        return val.strip().upper()
    if hasattr(error, "args") and len(error.args) > 1:
        second = error.args[1]
        if isinstance(second, str) and len(second.strip()) == _SQLSTATE_LENGTH:
            return second.strip().upper()
    message = str(error).upper()
    for code in _ODBC_SQLSTATE_MAP:
        if code in message:
            return code
    return None


def create_mapped_exception(error: BaseException, *, logger: "Logger | None" = None) -> SQLSpecError:
    """Map a SQL Server exception to SQLSpec's exception hierarchy."""
    code = extract_error_number(error)
    if getattr(error, "sqlstate", None) == "25006" or "25006" in str(error) or code in {3906, 3908, 978, 976}:
        error_type = ReplicaUnavailableError if code == _MSSQL_REPLICA_UNAVAILABLE else ReadOnlyTransactionError
        mapped_reader_error = error_type(str(error))
        mapped_reader_error.__cause__ = error
        return mapped_reader_error
    sqlstate = extract_sqlstate(error)
    if sqlstate is not None and sqlstate in _ODBC_SQLSTATE_MAP:
        error_class, description = _ODBC_SQLSTATE_MAP[sqlstate]
        return error_class(f"SQL Server SQLSTATE {sqlstate}: {description}. Original error: {error}")

    error_number = extract_error_number(error)

    if error_number == _MSSQL_CONSTRAINT_547:
        message = str(error)
        if "check constraint" in message.lower():
            return CheckViolationError(f"SQL Server error 547: check constraint violation. Original error: {error}")
        return ForeignKeyViolationError(
            f"SQL Server error 547: foreign key constraint violation. Original error: {error}"
        )
    if error_number is not None:
        mapping = _ERROR_CODE_MAPPING.get(error_number)
        if mapping is not None:
            error_class, description = mapping
            return error_class(f"SQL Server error {error_number}: {description}. Original error: {error}")
        if logger is not None:
            logger.debug("Unmapped SQL Server error number: %s", error_number)

    constraint_exception = _constraint_exception_from_message(error)
    if constraint_exception is not None:
        return constraint_exception

    exc_name = type(error).__name__
    if exc_name == "InterfaceError":
        return DatabaseConnectionError(f"SQL Server interface error. Original error: {error}")
    if exc_name == "IntegrityError":
        return IntegrityError(f"SQL Server integrity error. Original error: {error}")
    if exc_name == "OperationalError":
        return OperationalError(f"SQL Server operational error. Original error: {error}")
    if exc_name == "DataError":
        return DataError(f"SQL Server data error. Original error: {error}")
    return SQLSpecError(f"SQL Server database error. Original error: {error}")


def resolve_column_names(
    description: "Sequence[Any] | None", column_name_cache: "dict[int, tuple[Any, list[str]]] | None" = None
) -> "list[str]":
    """Resolve ordered column names from cursor metadata."""
    if not description:
        return []
    if column_name_cache is None:
        return [desc[0] for desc in description]
    cache_key = id(description)
    cached = column_name_cache.get(cache_key)
    if cached is not None and cached[0] is description:
        return cached[1]
    column_names = [desc[0] for desc in description]
    if len(column_name_cache) >= _COLUMN_CACHE_MAX_SIZE:
        column_name_cache.pop(next(iter(column_name_cache)))
    column_name_cache[cache_key] = (description, column_names)
    return column_names


def collect_rows(
    fetched_data: "Sequence[Any] | None",
    description: "Sequence[Any] | None",
    column_name_cache: "dict[int, tuple[Any, list[str]]] | None" = None,
) -> "tuple[list[Any], list[str], Literal['dict', 'tuple', 'record']]":
    """Collect pymssql rows, preserving dictionary or tuple row shape."""
    column_names = resolve_column_names(description, column_name_cache)
    if not fetched_data:
        return [], column_names, "tuple"
    rows = fetched_data if isinstance(fetched_data, list) else list(fetched_data)
    if isinstance(rows[0], dict):
        return rows, column_names, "dict"
    return rows, column_names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from a pymssql cursor."""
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
    column_name_cache: "dict[int, tuple[Any, list[str]]]",
) -> "SQLResult | None":
    """Execute a cached statement on a pymssql connection and build its result.

    Args:
        connection: pymssql connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        column_name_cache: Session-local cache of resolved column names.

    Returns:
        The statement result, or ``None`` when the statement has no parameters or the compiled SQL
        holds a literal percent that needs escaping.

    Raises:
        SQLSpecError: Mapped from any pymssql error the statement raises.
    """
    parameters = tuple(params) if isinstance(params, list) else params
    if not parameters:
        return None
    compiled_sql = cached.compiled_sql
    if has_literal_percent(compiled_sql, parameters, statement_config.parameter_validator):
        return None
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(compiled_sql, parameters)
            if not cached.operation_profile.returns_rows:
                return DMLResult(cached.operation_type, resolve_rowcount(cursor))
            fetched_data = cursor.fetchall()
            rows, column_names, _row_format = collect_rows(fetched_data, cursor.description or None, column_name_cache)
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
    except PymssqlError as exc:
        mapped_error = create_mapped_exception(exc, logger=logger)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def _next_named_prefix(sql: str) -> str:
    prefix = "_sqlspec_p"
    while f"%({prefix}" in sql:
        prefix = f"_{prefix}"
    return prefix


def _rewrite_positional_to_named(sql: str, placeholders: "Sequence[Any]") -> "tuple[str, tuple[str, ...]]":
    prefix = _next_named_prefix(sql)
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
    """Extract integer SQL Server error code from an exception if present.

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


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build a normalized connection configuration dictionary.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Normalized connection parameters.
    """
    config = dict(connection_config)
    extra = config.pop("extra", None)
    if type(extra) is dict or isinstance(extra, Mapping):
        for extra_key, extra_value in extra.items():
            if extra_value is not None:
                config.setdefault(str(extra_key), extra_value)
    for canonical, alias in (("server", "host"), ("database", "db"), ("user", "username")):
        present = [key for key in config if key in {canonical, alias}]
        if present:
            value = config[present[-1]]
            config.pop(alias, None)
            config[canonical] = value
    config.setdefault("server", "localhost")
    config.setdefault("port", 1433)
    db_alias = config.pop("db", None)
    if "database" not in config and db_alias is not None:
        config["database"] = db_alias
    user_alias = config.pop("username", None)
    if "user" not in config and user_alias is not None:
        config["user"] = user_alias
    if config.get("read_only") and not str(config.get("database") or "").strip():
        msg = "SQL Server read-only intent requires a target database"
        raise ImproperConfigurationError(msg)
    return config


def _bool_to_int(value: bool) -> int:
    return int(value)


def _constraint_exception_from_message(error: BaseException) -> "SQLSpecError | None":
    """Classify SQL Server constraint messages when a driver omits the native error number."""
    message = str(error)
    normalized = message.lower()
    if "unique key constraint" in normalized or "duplicate key" in normalized:
        return UniqueViolationError(f"SQL Server unique constraint violation. Original error: {message}")
    if "cannot insert the value null" in normalized or "does not allow nulls" in normalized:
        return NotNullViolationError(f"SQL Server not-null constraint violation. Original error: {message}")
    if "check constraint" in normalized:
        return CheckViolationError(f"SQL Server check constraint violation. Original error: {message}")
    if "foreign key constraint" in normalized:
        return ForeignKeyViolationError(f"SQL Server foreign key constraint violation. Original error: {message}")
    return None


def _custom_type_coercions() -> dict[type, Callable[[Any], Any]]:
    """Return custom type coercions for pymssql."""
    coercions: dict[type, Callable[[Any], Any]] = {bool: _bool_to_int}
    coercions.update(build_uuid_coercions())
    return coercions


driver_profile = build_profile()
default_statement_config = build_statement_config()
