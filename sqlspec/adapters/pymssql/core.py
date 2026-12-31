"""pymssql adapter compiled helpers."""

import datetime as dt
import re
from collections.abc import Callable, Mapping, Sized
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, Literal
from uuid import UUID

from sqlspec.adapters.pymssql._typing import PymssqlError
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
from sqlspec.utils._config_aliases import pop_alias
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
    "apply_driver_features",
    "build_connection_config",
    "build_insert_statement",
    "build_profile",
    "build_statement_config",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "describe_tsql_column_types",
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

logger: Final = get_logger("sqlspec.adapters.pymssql")

_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:\(([-]?\d+)(?:,|\))|\bMsg\s+([-]?\d+)\b)")
_ODBC_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:\[([0-9A-Z]{5})\]|\b(?:SQLSTATE|Driver\s+Error|DDBC\s+Error)[=:\s]+['\"]?([0-9A-Z]{5})\b)", re.IGNORECASE
)
_READ_ONLY_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:\[25006\]|\bSQLSTATE[=:\s]+['\"]?25006\b)", re.IGNORECASE
)
_MIN_QUOTED_LEN: Final[int] = 2
_MAX_TCP_PORT: Final[int] = 65535
_MSSQL_CONSTRAINT_547: Final[int] = 547
_MSSQL_REPLICA_UNAVAILABLE: Final[int] = 976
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
_TSQL_MAX_DECIMAL_PRECISION: Final[int] = 38
_TSQL_BIGINT_MIN: Final[int] = -9223372036854775808
_TSQL_BIGINT_MAX: Final[int] = 9223372036854775807
_TSQL_DECIMAL_PATTERN: Final[re.Pattern[str]] = re.compile(r"^(?:decimal|numeric)\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
_DESCRIBE_FIRST_RESULT_SET_SQL: Final[str] = (
    "SELECT name, system_type_name "
    "FROM sys.dm_exec_describe_first_result_set(%s, %s, 0) "
    "WHERE error_number IS NULL AND is_hidden = 0 "
    "ORDER BY column_ordinal"
)
_TSQL_EXACT_TYPE_TOKENS: Final[dict[str, str]] = {
    "bit": "bool",
    "tinyint": "int16",
    "smallint": "int16",
    "int": "int32",
    "bigint": "int64",
    "real": "float32",
    "float": "float64",
    "money": "decimal(19,4)",
    "smallmoney": "decimal(10,4)",
    "date": "date",
    "time": "time",
    "datetime": "timestamp",
    "datetime2": "timestamp",
    "smalldatetime": "timestamp",
    "binary": "binary",
    "varbinary": "binary",
    "image": "binary",
    "rowversion": "binary",
    "timestamp": "binary",
    "char": "string",
    "varchar": "string",
    "nchar": "string",
    "nvarchar": "string",
    "text": "string",
    "ntext": "string",
    "xml": "string",
    "sysname": "string",
    "json": "string",
    "datetimeoffset": "null",
    "uniqueidentifier": "null",
    "sql_variant": "null",
}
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
    """Return whether ``sql`` contains literal ``%s`` or ``%d`` tokens outside positional placeholders."""
    if not parameters or not isinstance(parameters, (tuple, list)) or "%" not in sql:
        return False
    token_count = sql.count("%s") + sql.count("%d")
    if token_count == 0 or token_count == len(parameters):
        return False
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    return token_count > len(placeholders)


def prepare_execution_statement(sql: str, parameters: Any, validator: "ParameterValidator") -> "tuple[str, Any]":
    """Prepare SQL and parameters for ``pymssql`` ``cursor.execute``.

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
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or token_count <= len(placeholders):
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
    if not isinstance(first, (tuple, list)):
        return sql, rows
    param_count = len(first)
    token_count = sql.count("%s") + sql.count("%d")
    if token_count <= param_count:
        return sql, rows
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style is ParameterStyle.POSITIONAL_PYFORMAT
    ]
    if not placeholders or len(placeholders) != param_count or token_count <= len(placeholders):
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

    parameter_config = statement_config.parameter_config
    if json_serializer is not None and (
        json_serializer is not to_json
        or json_deserializer is not from_json
        or parameter_config.json_serializer is not to_json
        or parameter_config.json_deserializer is not from_json
    ):
        parameter_config = parameter_config.with_json_serializers(json_serializer, deserializer=json_deserializer)

    uuid_coercions = build_uuid_coercions()
    if not features["enable_uuid_conversion"]:
        updated_map = dict(parameter_config.type_coercion_map)
        removed = False
        for uuid_type in uuid_coercions:
            if uuid_type in updated_map:
                updated_map.pop(uuid_type, None)
                removed = True
        if removed:
            parameter_config = parameter_config.replace(type_coercion_map=updated_map)
    elif any(uuid_type not in parameter_config.type_coercion_map for uuid_type in uuid_coercions):
        updated_map = dict(parameter_config.type_coercion_map)
        updated_map.update(uuid_coercions)
        parameter_config = parameter_config.replace(type_coercion_map=updated_map)

    if parameter_config is not statement_config.parameter_config:
        statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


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
    code = extract_error_number(error)
    sqlstate = extract_sqlstate(error)
    raw_message = str(error)
    if (
        sqlstate == "25006"
        or _READ_ONLY_SQLSTATE_PATTERN.search(raw_message) is not None
        or code in {3906, 3908, 978, 976}
    ):
        error_type = ReplicaUnavailableError if code == _MSSQL_REPLICA_UNAVAILABLE else ReadOnlyTransactionError
        mapped_reader_error = error_type(redact_connection_secrets(raw_message))
        mapped_reader_error.__cause__ = error
        return mapped_reader_error
    redacted = redact_connection_secrets(raw_message)
    if sqlstate is not None and sqlstate in _ODBC_SQLSTATE_MAP:
        error_class, description = _ODBC_SQLSTATE_MAP[sqlstate]
        return error_class(f"SQL Server SQLSTATE {sqlstate}: {description}. Original error: {redacted}")

    error_number = extract_error_number(error)

    if error_number == _MSSQL_CONSTRAINT_547:
        message = raw_message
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


def resolve_column_names(
    description: "Sequence[Any] | None", column_name_cache: "dict[tuple[Any, ...], list[str]] | None" = None
) -> "list[str]":
    """Resolve ordered column names from cursor metadata."""
    if not description:
        return []
    raw_names = tuple(desc[0] for desc in description)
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


def resolve_column_types(description: "Sequence[Any] | None") -> "dict[str, str] | None":
    """Map ``pymssql`` ``cursor.description`` entries to neutral Arrow type tokens.

    ``pymssql`` collapses FreeTDS wire types into five unhashable ``DBAPIType``
    values (``1=STRING``, ``2=BINARY``, ``3=NUMBER``, ``4=DATETIME``,
    ``5=DECIMAL``), so comparisons use ``==`` rather than dict lookups.
    ``BINARY`` (which includes TDS 7.3+ ``datetime2``, ``date``, ``time``,
    ``datetimeoffset``, and ``uniqueidentifier``) and ``NUMBER`` (which includes
    ``bit``, integer types, ``real``, and ``float``) map to ``"null"`` so
    all-NULL columns are not misclassified as ``string``.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        if len(col) < _MIN_DESCRIPTION_LEN:
            continue
        name = col[0]
        type_code = col[1]
        if not name or type_code is None or isinstance(type_code, bool):
            continue
        if type_code == _TYPE_CODE_STRING:
            column_types[name] = "string"
        elif type_code == _TYPE_CODE_DATETIME:
            column_types[name] = "timestamp"
        elif type_code == _TYPE_CODE_DECIMAL:
            column_types[name] = _decimal_token(col)
        elif type_code in (_TYPE_CODE_BINARY, _TYPE_CODE_NUMBER):
            column_types[name] = "null"
    return column_types or None


def map_tsql_type_to_arrow_token(system_type_name: str) -> str | None:
    """Map a SQL Server ``system_type_name`` string to a neutral Arrow type token.

    ``datetimeoffset`` (which carries per-value offsets that fail timezone-strict
    PyArrow merges against UTC), ``uniqueidentifier`` (which infers as the Arrow
    UUID extension type), and ``sql_variant`` map to ``"null"`` so permissive
    concatenation succeeds against any materialized batch. T-SQL ``timestamp``
    is a synonym for ``rowversion`` and maps to ``"binary"``.
    """
    cleaned = system_type_name.strip().lower()
    if not cleaned:
        return None
    base = cleaned.split("(", 1)[0].strip()
    if base in {"decimal", "numeric"}:
        match = _TSQL_DECIMAL_PATTERN.match(cleaned)
        if match is not None:
            precision = int(match.group(1))
            scale = int(match.group(2))
            if 1 <= precision <= _TSQL_MAX_DECIMAL_PRECISION and 0 <= scale <= precision:
                return f"decimal({precision},{scale})"
        return "decimal"
    return _TSQL_EXACT_TYPE_TOKENS.get(base)


def build_describe_first_result_set_sql(
    sql: str, parameters: Any, validator: "ParameterValidator"
) -> "tuple[str, str | None] | None":
    """Rewrite a compiled ``pymssql`` statement for ``sys.dm_exec_describe_first_result_set``.

    Returns ``(tsql, params_declaration)`` where ``%s`` or ``%(name)s`` bindings
    are rewritten to non-colliding ``@`` T-SQL variables, or ``None`` when the
    parameter shape does not match the extracted placeholders.
    """
    placeholders = [
        info
        for info in validator.extract_parameters(sql, dialect="tsql")
        if info.style in {ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT}
    ]
    if not placeholders:
        return None if parameters else (sql, None)

    is_seq = isinstance(parameters, (tuple, list))
    if is_seq:
        if len(placeholders) != len(parameters):
            return None
    elif not (type(parameters) is dict or isinstance(parameters, Mapping)):
        return None

    sql_lower = sql.lower()
    prefix = "_sqlspec_d"
    while f"@{prefix}" in sql_lower:
        prefix = f"_{prefix}"

    segments: list[str] = []
    declarations: list[str] = []
    name_map: dict[str, str] = {}
    copied = 0
    for index, info in enumerate(placeholders):
        if is_seq:
            if info.style is not ParameterStyle.POSITIONAL_PYFORMAT:
                return None
            var_name = f"@{prefix}{index}"
            declarations.append(f"{var_name} {_infer_tsql_param_type(parameters[index])}")
        else:
            if info.style is not ParameterStyle.NAMED_PYFORMAT or info.name is None or info.name not in parameters:
                return None
            var_name = name_map.get(info.name, "")
            if not var_name:
                var_name = f"@{prefix}{len(name_map)}"
                name_map[info.name] = var_name
                declarations.append(f"{var_name} {_infer_tsql_param_type(parameters[info.name])}")
        pos = info.position
        segments.append(sql[copied:pos])
        segments.append(var_name)
        copied = pos + len(info.placeholder_text)
    segments.append(sql[copied:])
    return "".join(segments), ", ".join(declarations)


def describe_tsql_column_types(
    cursor: Any, sql: str, parameters: Any, validator: "ParameterValidator"
) -> "dict[str, str]":
    """Query SQL Server ``sys.dm_exec_describe_first_result_set`` for declared column types."""
    prepared = build_describe_first_result_set_sql(sql, parameters, validator)
    if prepared is None:
        return {}
    tsql, params_decl = prepared
    cursor.execute(_DESCRIBE_FIRST_RESULT_SET_SQL, (tsql, params_decl))
    rows = cursor.fetchall()
    if not rows:
        return {}
    described: dict[str, str] = {}
    for row in rows:
        if isinstance(row, Mapping):
            col_name = row.get("name")
            type_name = row.get("system_type_name")
        elif isinstance(row, (tuple, list)) and len(row) >= _MIN_DESCRIPTION_LEN:
            col_name = row[0]
            type_name = row[1]
        else:
            continue
        if not isinstance(col_name, str) or not col_name:
            continue
        col_type = map_tsql_type_to_arrow_token(type_name) if isinstance(type_name, str) else None
        if col_type is not None:
            described[col_name] = col_type
        else:
            described.pop(col_name, None)
    return described


def collect_rows(
    fetched_data: "Sequence[Any] | None",
    description: "Sequence[Any] | None",
    column_name_cache: "dict[tuple[Any, ...], list[str]] | None" = None,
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
    column_name_cache: "dict[tuple[Any, ...], list[str]]",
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
            description = cursor.description or None
            rows, column_names, _row_format = collect_rows(fetched_data, description, column_name_cache)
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
            column_types = resolve_column_types(description)
            if column_types:
                result.set_metadata("column_types", column_types)
            return result
        finally:
            _close_cursor(cursor)
    except PymssqlError as exc:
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


_PYMSSQL_ALIAS_MAP: Final[dict[str, str]] = {
    "server": "server",
    "host": "server",
    "database": "database",
    "db": "database",
    "user": "user",
    "username": "user",
}
_PYMSSQL_TIMEOUT_KEYS: Final[tuple[str, ...]] = ("timeout", "login_timeout")


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build a normalized connection configuration dictionary.

    Explicit top-level parameters take precedence over ``extra`` entries across
    canonical aliases (``server``/``host``, ``database``/``db``,
    ``user``/``username``). Within the same precedence level, SQLSpec gives
    canonical ``server`` precedence over ``host`` (unlike ``pymssql.connect``,
    where non-empty ``host`` overrides ``server``). ``timeout`` and
    ``login_timeout`` must be non-negative integers because ``pymssql``
    truncates values via ``int()``.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Normalized connection parameters.

    Raises:
        ImproperConfigurationError: If ``extra`` is not a mapping, a timeout is
            invalid, or read-only mode lacks a target database.
    """
    config = {k: v for k, v in connection_config.items() if k != "extra" and v is not None}
    extra = connection_config.get("extra")
    if extra is not None and not isinstance(extra, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    if isinstance(extra, Mapping):
        present_canonical = {_PYMSSQL_ALIAS_MAP.get(str(k), str(k)) for k in config}
        for extra_key, extra_value in extra.items():
            if extra_value is None:
                continue
            key_str = str(extra_key)
            canonical = _PYMSSQL_ALIAS_MAP.get(key_str, key_str)
            if canonical not in present_canonical:
                config[key_str] = extra_value
                present_canonical.add(canonical)
    server = pop_alias(config, ("server", "host"))
    database = pop_alias(config, ("database", "db"))
    user = pop_alias(config, ("user", "username"))
    config["server"] = "localhost" if server is None else server
    if database is not None:
        config["database"] = database
    if user is not None:
        config["user"] = user
    for timeout_key in _PYMSSQL_TIMEOUT_KEYS:
        if timeout_key in config:
            _validate_timeout_int(timeout_key, config[timeout_key])
    _normalize_server_and_port(config, default_port=1433)
    if config.get("read_only") and not str(config.get("database") or "").strip():
        msg = "SQL Server read-only intent requires a target database"
        raise ImproperConfigurationError(msg)
    return config


def _validate_timeout_int(key: str, value: Any) -> int:
    """Reject booleans, floats, and negative values for integer FreeTDS timeouts."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        msg = f"pymssql {key!r} must be a non-negative integer (seconds)."
        raise ImproperConfigurationError(msg)
    return value


def _parse_tcp_port(port: Any) -> int:
    """Validate a TCP port value as an integer in ``1..65535``."""
    if isinstance(port, bool):
        msg = "SQL Server port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if isinstance(port, int):
        parsed = port
    elif isinstance(port, str):
        stripped = port.strip()
        if not stripped or not stripped.isdigit():
            msg = "SQL Server port must be an integer between 1 and 65535."
            raise ImproperConfigurationError(msg)
        parsed = int(stripped)
    else:
        msg = "SQL Server port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if not 1 <= parsed <= _MAX_TCP_PORT:
        msg = "SQL Server port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    return parsed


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
        msg = "Invalid SQL Server instance syntax: expected at most one backslash."
        raise ImproperConfigurationError(msg)
    if "\\" in cleaned:
        config["server"] = cleaned
        if explicit_port is not None:
            config["port"] = explicit_port
        return
    if cleaned.startswith("["):
        close_idx = cleaned.find("]")
        if close_idx <= 1:
            msg = "Invalid IPv6 SQL Server endpoint."
            raise ImproperConfigurationError(msg)
        host = cleaned[1:close_idx]
        suffix = cleaned[close_idx + 1 :].strip()
        embedded_port: int | None = None
        if suffix:
            if suffix[0] not in {":", ","}:
                msg = "Invalid IPv6 SQL Server endpoint."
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
            msg = "Invalid SQL Server host,port syntax."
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


def _decimal_token(col: "Sequence[Any]") -> str:
    if len(col) >= _MIN_DECIMAL_DESCRIPTION_LEN:
        precision = col[_DECIMAL_PRECISION_INDEX]
        scale = col[_DECIMAL_SCALE_INDEX]
        if (
            isinstance(precision, int)
            and not isinstance(precision, bool)
            and 1 <= precision <= _TSQL_MAX_DECIMAL_PRECISION
            and isinstance(scale, int)
            and not isinstance(scale, bool)
            and 0 <= scale <= precision
        ):
            return f"decimal({precision},{scale})"
    return "decimal"


def _infer_tsql_param_type(value: Any) -> str:
    if isinstance(value, bool):
        return "bit"
    if isinstance(value, int):
        if _TSQL_BIGINT_MIN <= value <= _TSQL_BIGINT_MAX:
            return "bigint"
        return "decimal(38, 0)"
    if isinstance(value, float):
        return "float"
    if isinstance(value, Decimal):
        return "decimal(38, 9)"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "varbinary(max)"
    if isinstance(value, dt.datetime):
        return "datetimeoffset(7)" if value.tzinfo is not None else "datetime2(7)"
    if isinstance(value, dt.date):
        return "date"
    if isinstance(value, dt.time):
        return "time(7)"
    if isinstance(value, UUID):
        return "uniqueidentifier"
    return "nvarchar(max)"


def _bool_to_int(value: bool) -> int:
    return int(value)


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


def _custom_type_coercions() -> dict[type, Callable[[Any], Any]]:
    """Return custom type coercions for pymssql."""
    coercions: dict[type, Callable[[Any], Any]] = {bool: _bool_to_int}
    coercions.update(build_uuid_coercions())
    return coercions


driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
