"""PyMySQL adapter compiled helpers."""

import contextlib
import math
import secrets
import sys
from collections.abc import Callable, Mapping, Sequence, Sized
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, Literal

from sqlspec.adapters.pymysql._typing import PyMysqlMySQLError, PyMysqlSSCursor
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.driver._stream import rows_to_dicts
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    MissingDependencyError,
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
from sqlspec.utils.config_tools import parse_mysql_dsn
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import quote_backtick_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_lastrowid, has_rowcount, has_sqlstate, has_type_code, resolve_row_format

if TYPE_CHECKING:
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._validator import ParameterValidator
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.statement import StatementConfig

__all__ = (
    "DEFAULT_CONNECTOR_RETRY_COUNT",
    "DEFAULT_CONNECTOR_RETRY_DELAY",
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
    "PyMysqlStreamSource",
    "_resolve_column_types",
    "apply_driver_features",
    "build_gtid_wait_query",
    "build_insert_statement",
    "build_load_data_statement",
    "build_profile",
    "build_statement_config",
    "calculate_connector_backoff_seconds",
    "can_use_local_infile_records",
    "collect_rows",
    "collect_stream_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "encode_records_for_local_infile",
    "escape_literal_percent",
    "execute_cache_hit",
    "execute_many_cache_hit",
    "execute_raw_select_hit",
    "format_identifier",
    "is_transient_connector_error",
    "merge_derive_overrides",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "normalize_lastrowid",
    "parse_mysql_replica_shorthand",
    "resolve_many_rowcount",
    "resolve_row_plan",
    "resolve_rowcount",
)

logger: Final = get_logger("sqlspec.adapters.pymysql")

MYSQL_ER_OPTION_PREVENTS_STATEMENT: Final[int] = 1290
MYSQL_ER_DUP_ENTRY: Final[int] = 1062
MYSQL_ER_NO_DEFAULT_FOR_FIELD: Final[int] = 1364
MYSQL_ER_CHECK_CONSTRAINT_VIOLATED: Final[int] = 3819
MYSQL_ER_DBACCESS_DENIED: Final[int] = 1044
MYSQL_ER_ACCESS_DENIED: Final[int] = 1045
MYSQL_ER_TABLEACCESS_DENIED: Final[int] = 1142
MYSQL_ER_LOCK_DEADLOCK: Final[int] = 1213
MYSQL_ER_LOCK_WAIT_TIMEOUT: Final[int] = 1205

MYSQL_CR_CONNECTION_ERROR: Final[int] = 2002
MYSQL_CR_CONN_HOST_ERROR: Final[int] = 2003
MYSQL_CR_UNKNOWN_HOST: Final[int] = 2005
MYSQL_CR_SERVER_GONE_ERROR: Final[int] = 2006
MYSQL_CR_SERVER_LOST: Final[int] = 2013
MYSQL_CR_SSL_CONNECTION_ERROR: Final[int] = 2026
MYSQL_SYNTAX_ERROR_MIN: Final[int] = 1064
MYSQL_SYNTAX_ERROR_MAX_EXCLUSIVE: Final[int] = 1100

_MYSQL_DDL_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    1061: (OperationalError, "duplicate key name"),
    1091: (OperationalError, "cannot drop column or key"),
}
_MYSQL_SQLSTATE_EXACT_DISPATCH: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "23505": (UniqueViolationError, "unique constraint violation"),
    "23503": (ForeignKeyViolationError, "foreign key constraint violation"),
    "23502": (NotNullViolationError, "not-null constraint violation"),
    "23514": (CheckViolationError, "check constraint violation"),
    "42S02": (OperationalError, "table does not exist"),
    "42S22": (OperationalError, "column does not exist"),
}
_MYSQL_OPERATIONAL_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    1146: (OperationalError, "table does not exist"),
    1054: (OperationalError, "column does not exist"),
}
_MYSQL_SQLSTATE_PREFIX_DISPATCH: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "23": (IntegrityError, "integrity constraint violation"),
    "28": (PermissionDeniedError, "authorization error"),
    "40": (TransactionError, "transaction error"),
    "42": (SQLParsingError, "SQL syntax error"),
    "08": (DatabaseConnectionError, "connection error"),
    "22": (DataError, "data error"),
}
_MYSQL_CONSTRAINT_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    MYSQL_ER_DUP_ENTRY: (UniqueViolationError, "unique constraint violation"),
    1169: (UniqueViolationError, "unique constraint violation"),
    1586: (UniqueViolationError, "unique constraint violation"),
    1216: (ForeignKeyViolationError, "foreign key constraint violation"),
    1217: (ForeignKeyViolationError, "foreign key constraint violation"),
    1451: (ForeignKeyViolationError, "foreign key constraint violation"),
    1452: (ForeignKeyViolationError, "foreign key constraint violation"),
    1048: (NotNullViolationError, "not-null constraint violation"),
    MYSQL_ER_NO_DEFAULT_FOR_FIELD: (NotNullViolationError, "not-null constraint violation"),
    MYSQL_ER_CHECK_CONSTRAINT_VIOLATED: (CheckViolationError, "check constraint violation"),
    4025: (CheckViolationError, "check constraint violation"),
}
_MYSQL_ACCESS_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    MYSQL_ER_DBACCESS_DENIED: (PermissionDeniedError, "access denied"),
    MYSQL_ER_ACCESS_DENIED: (PermissionDeniedError, "access denied"),
    MYSQL_ER_TABLEACCESS_DENIED: (PermissionDeniedError, "access denied"),
    1290: (PermissionDeniedError, "read-only server"),
}
_MYSQL_TRANSACTION_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    MYSQL_ER_LOCK_DEADLOCK: (DeadlockError, "deadlock detected"),
    MYSQL_ER_LOCK_WAIT_TIMEOUT: (QueryTimeoutError, "lock wait timeout"),
    1317: (QueryTimeoutError, "query execution interrupted"),
    1969: (QueryTimeoutError, "query execution timeout"),
    3024: (QueryTimeoutError, "query execution timeout"),
}
_MYSQL_CONNECTION_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    1040: (DatabaseConnectionError, "too many connections"),
    MYSQL_CR_SERVER_LOST: (ConnectionTimeoutError, "connection lost"),
    MYSQL_CR_CONNECTION_ERROR: (DatabaseConnectionError, "connection error"),
    MYSQL_CR_CONN_HOST_ERROR: (DatabaseConnectionError, "connection error"),
    2004: (DatabaseConnectionError, "connection error"),
    MYSQL_CR_UNKNOWN_HOST: (DatabaseConnectionError, "connection error"),
    MYSQL_CR_SERVER_GONE_ERROR: (DatabaseConnectionError, "connection error"),
    MYSQL_CR_SSL_CONNECTION_ERROR: (DatabaseConnectionError, "ssl connection error"),
    2055: (DatabaseConnectionError, "connection error"),
    4031: (DatabaseConnectionError, "connection error"),
}
_MYSQL_DATA_ERROR_DISPATCH: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    1264: (DataError, "data error"),
    1265: (DataError, "data error"),
    1292: (DataError, "data error"),
    1366: (DataError, "data error"),
    1406: (DataError, "data error"),
    1411: (DataError, "data error"),
    3140: (DataError, "data error"),
    3141: (DataError, "data error"),
    3142: (DataError, "data error"),
    3143: (DataError, "data error"),
}
_SYSTEM_RANDOM: Final[secrets.SystemRandom] = secrets.SystemRandom()
_MAX_CONNECTOR_ERROR_DEPTH: Final[int] = 8
DEFAULT_CONNECTOR_RETRY_COUNT: Final[int] = 3
DEFAULT_CONNECTOR_RETRY_DELAY: Final[float] = 0.5
DEFAULT_CONNECTOR_RETRY_MAX_DELAY: Final[float] = 5.0
_TRANSIENT_HTTP_STATUS_CODES: Final[frozenset[int]] = frozenset({429, 500, 502, 503, 504})
_TRANSIENT_GRPC_STATUS_NAMES: Final[frozenset[str]] = frozenset({
    "ABORTED",
    "DEADLINE_EXCEEDED",
    "RESOURCE_EXHAUSTED",
    "UNAVAILABLE",
})
_PERMANENT_GRPC_STATUS_NAMES: Final[frozenset[str]] = frozenset({
    "ALREADY_EXISTS",
    "CANCELLED",
    "DATA_LOSS",
    "FAILED_PRECONDITION",
    "INVALID_ARGUMENT",
    "NOT_FOUND",
    "OUT_OF_RANGE",
    "PERMISSION_DENIED",
    "UNAUTHENTICATED",
    "UNIMPLEMENTED",
})
_PERMANENT_API_CORE_ERROR_NAMES: Final[tuple[str, ...]] = (
    "AlreadyExists",
    "BadRequest",
    "Cancelled",
    "Conflict",
    "DataLoss",
    "DuplicateCredentialArgs",
    "FailedPrecondition",
    "Forbidden",
    "InvalidArgument",
    "MethodNotAllowed",
    "MethodNotImplemented",
    "NotFound",
    "OutOfRange",
    "PermissionDenied",
    "PreconditionFailed",
    "Unauthenticated",
    "Unauthorized",
)
_TRANSIENT_API_CORE_ERROR_NAMES: Final[tuple[str, ...]] = (
    "Aborted",
    "BadGateway",
    "DeadlineExceeded",
    "GatewayTimeout",
    "InternalServerError",
    "ResourceExhausted",
    "ServiceUnavailable",
    "TooManyRequests",
)
_PERMANENT_CLOUD_SQL_ERROR_NAMES: Final[tuple[str, ...]] = (
    "AutoIAMAuthNotSupported",
    "CacheClosedError",
    "ClosedConnectorError",
    "CloudSQLIPTypeError",
    "ConnectorLoopError",
    "DnsLoopError",
    "IncompatibleDriverError",
    "PlatformNotSupportedError",
    "TLSVersionError",
)


class PyMysqlStreamSource:
    """Compiled chunk source streaming dict rows from a PyMySQL unbuffered ``SSCursor``."""

    __slots__ = (
        "_chunk_size",
        "_cursor",
        "_deserializer",
        "_driver",
        "_json_type_codes",
        "_parameters",
        "_row_plan",
        "_sql",
        "column_types",
    )

    def __init__(self, driver: Any, sql: str, parameters: Any, chunk_size: int, json_type_codes: "set[int]") -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor: Any = None
        self._json_type_codes = json_type_codes
        self._row_plan: tuple[list[str], list[int] | None] | None = None
        self.column_types: dict[str, str] | None = None
        deserializer = getattr(driver, "_json_deserializer", None)
        if deserializer is None and hasattr(driver, "driver_features") and isinstance(driver.driver_features, dict):
            deserializer = driver.driver_features.get("json_deserializer")
        self._deserializer: Callable[[Any], Any] = deserializer or from_json

    def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        self._driver._run_with_exception_handler(handler, self._start)
        self._driver._check_pending_exception(handler)

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        handler = self._driver.handle_database_exceptions()
        rows = self._driver._run_with_exception_handler(handler, self._cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        if self._row_plan is None:
            self._row_plan = resolve_row_plan(self._cursor.description, self._json_type_codes)
        return collect_stream_rows(rows, self._row_plan, self._deserializer)

    def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()

    def _start(self) -> None:
        try:
            cursor = self._driver.connection.cursor(PyMysqlSSCursor)
            self._cursor = cursor
            cursor.execute(self._sql, normalize_execute_parameters(self._parameters))
            self._row_plan = resolve_row_plan(self._cursor.description, self._json_type_codes)
            self.column_types = _resolve_column_types(self._cursor.description)
        except BaseException:
            self.close(error=True)
            raise


def build_profile() -> "DriverParameterProfile":
    """Create the PyMySQL driver parameter profile."""
    coercions: dict[type, Callable[[Any], Any]] = {bool: int, **build_uuid_coercions()}
    return DriverParameterProfile(
        name="PyMySQL",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_styles={ParameterStyle.POSITIONAL_PYFORMAT},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=coercions,
        default_dialect="mysql",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the PyMySQL statement configuration with optional JSON codecs."""
    serializer = json_serializer or to_json
    deserializer = json_deserializer or from_json
    profile = driver_profile
    return build_statement_config_from_profile(
        profile, statement_overrides={"dialect": "mysql"}, json_serializer=serializer, json_deserializer=deserializer
    )


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply PyMySQL driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)
    features.setdefault("enable_cloud_sql", False)
    features.setdefault("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)
    features.setdefault("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY)
    features.setdefault("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)

    if json_serializer is not None:
        parameter_config = statement_config.parameter_config.with_json_serializers(
            json_serializer, deserializer=json_deserializer
        )
        statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def is_transient_connector_error(error: BaseException) -> bool:
    """Return whether a Cloud SQL connector error is transient and retryable.

    Inspects loaded optional connector/RPC modules via ``sys.modules`` to avoid eager
    imports when cloud connectors are unused. Walks bounded causal links
    (``cause``, ``raw_error``, ``__cause__``, and unsuppressed ``__context__``) and
    fails fast on permanent configuration, authentication, permission, not-found,
    closed-connector, cancellation, and MySQL protocol errors.

    Args:
        error: Exception raised while establishing a connector-backed connection.

    Returns:
        ``True`` if the failure is transient and safe to retry, otherwise ``False``.
    """
    stack: list[BaseException] = [error]
    seen: set[int] = set()
    depth = 0
    default_verdict = False
    while stack and depth < _MAX_CONNECTOR_ERROR_DEPTH:
        current = stack.pop()
        obj_id = id(current)
        if obj_id in seen:
            continue
        seen.add(obj_id)
        depth += 1

        verdict = _classify_connector_error(current)
        if verdict is not None:
            return verdict
        if _is_retryable_connector_wrapper(current):
            default_verdict = True

        next_candidates = _next_connector_error_causes(current)
        stack.extend(candidate for candidate in next_candidates[::-1] if id(candidate) not in seen)
    return default_verdict


def calculate_connector_backoff_seconds(attempt: int, base_delay_seconds: float, max_delay_seconds: float) -> float:
    """Calculate jittered exponential backoff delay in seconds for connector retries.

    Caps the exponential term before applying half-jitter so retries spread across
    the upper half of ``[0, capped]`` when competing callers start concurrently.

    Args:
        attempt: Zero-based retry attempt index (``0`` before the first retry).
        base_delay_seconds: Initial delay in seconds before capping/jitter.
        max_delay_seconds: Upper bound in seconds for any single retry delay.

    Returns:
        Non-negative delay in seconds.
    """
    if base_delay_seconds <= 0.0 or max_delay_seconds <= 0.0:
        return 0.0
    exponent = min(max(attempt, 0), 30)
    capped = min(base_delay_seconds * (2**exponent), max_delay_seconds)
    return _SYSTEM_RANDOM.uniform(capped / 2.0, capped)


def format_identifier(identifier: str) -> str:
    """Format an SQL identifier with MySQL backtick quoting."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars="`", allow_bracket_quotes=False)
    formatted = ".".join([quote_backtick_identifier(part) for part in parts])
    return formatted or quote_backtick_identifier(cleaned)


def build_insert_statement(table: str, columns: "list[str]", *, escape_percent: bool = False) -> str:
    """Construct an INSERT statement with positional placeholders."""
    table_sql = format_identifier(table)
    if escape_percent:
        table_sql = table_sql.replace("%", "%%")
    column_clause = ", ".join([
        quote_backtick_identifier(column).replace("%", "%%") if escape_percent else quote_backtick_identifier(column)
        for column in columns
    ])
    placeholders = ", ".join(["%s" for _ in columns])
    return f"INSERT INTO {table_sql} ({column_clause}) VALUES ({placeholders})"


def can_use_local_infile_records(arrow_table: Any, records: "Sequence[Sequence[Any]]") -> bool:
    """Return whether Arrow records can be safely serialized via MySQL LOCAL INFILE TSV."""
    schema = getattr(arrow_table, "schema", None)
    if schema is not None:
        all_safe_types = True
        for field in schema:
            field_type = getattr(field, "type", None)
            type_str = str(field_type).lower() if field_type is not None else ""
            if "binary" in type_str or "duration" in type_str:
                return False
            if not type_str or not type_str.startswith((
                "int",
                "uint",
                "float",
                "double",
                "halffloat",
                "bool",
                "string",
                "large_string",
                "utf8",
                "large_utf8",
                "date",
                "timestamp",
                "time",
                "decimal",
            )):
                all_safe_types = False
        if all_safe_types:
            return True
    for row in records:
        for value in row:
            if isinstance(value, (bytes, bytearray, memoryview, timedelta)):
                return False
    return True


def encode_records_for_local_infile(records: "list[tuple[Any, ...]]") -> bytes:
    """Encode row tuples into MySQL LOCAL INFILE TSV byte payload."""
    lines: list[str] = []
    for record in records:
        fields: list[str] = []
        for value in record:
            if value is None:
                fields.append("\\N")
                continue
            if isinstance(value, bool):
                value = int(value)
            if isinstance(value, (bytes, bytearray, memoryview)):
                text = bytes(value).decode("utf-8", errors="replace")
            elif isinstance(value, str):
                text = value
            else:
                text = str(value)
            text = (
                text
                .replace("\\", "\\\\")
                .replace("\x00", "\\0")
                .replace("\t", "\\t")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\x1a", "\\Z")
            )
            fields.append(text)
        lines.append("\t".join(fields))
    return ("\n".join(lines) + "\n").encode("utf-8")


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize parameters for MySQL execute calls."""
    return parameters or None


def normalize_execute_many_parameters(parameters: Any) -> Any:
    """Normalize parameters for MySQL executemany calls."""
    return parameters


def resolve_row_plan(
    description: "Sequence[Any] | None", json_type_codes: "set[int]"
) -> "tuple[list[str], list[int] | None]":
    """Resolve ordered column names and JSON column indexes in one pass."""
    if not description:
        return [], None

    column_names: list[str] = []
    if not json_type_codes:
        column_names.extend([column[0] for column in description])
        return column_names, None

    json_indexes: list[int] = []
    append_json = json_indexes.append
    for index, column in enumerate(description):
        column_names.append(column[0])
        if isinstance(column, (tuple, list)):
            type_code = column[1] if len(column) > 1 else None
        else:
            type_code = column.type_code if has_type_code(column) else None
        if type_code in json_type_codes:
            append_json(index)
    return column_names, json_indexes or None


def collect_stream_rows(
    rows: "Sequence[Any]",
    row_plan: "tuple[list[str], list[int] | None]",
    deserializer: "Callable[[Any], Any]",
    *,
    logger: Any | None = None,
) -> "list[dict[str, Any]]":
    """Convert streamed rows to dictionaries with JSON decoding applied."""
    column_names, json_indexes = row_plan
    if not column_names or not rows:
        return []
    dict_rows = rows if isinstance(rows[0], dict) else rows_to_dicts(list(rows), column_names)
    if json_indexes:
        dict_rows = _deserialize_json_dict_rows(column_names, dict_rows, json_indexes, deserializer, logger=logger)
    return dict_rows if isinstance(dict_rows, list) else list(dict_rows)


def collect_rows(
    fetched_data: "Sequence[Any] | None",
    row_plan: "tuple[list[str], list[int] | None]",
    deserializer: "Callable[[Any], Any]",
    *,
    logger: Any | None = None,
) -> "tuple[list[Any], list[str], Literal['dict', 'tuple', 'record']]":
    """Collect fetched rows with JSON decoding and zero-copy fast-path."""
    column_names, json_indexes = row_plan
    if not column_names:
        return [], [], "tuple"
    if not fetched_data:
        return [], column_names, "tuple"

    first_row = fetched_data[0]
    if isinstance(first_row, dict):
        rows = fetched_data if isinstance(fetched_data, list) else list(fetched_data)
        if json_indexes:
            rows = _deserialize_json_dict_rows(column_names, rows, json_indexes, deserializer, logger=logger)
        return rows, column_names, "dict"

    if not json_indexes:
        return fetched_data if isinstance(fetched_data, list) else list(fetched_data), column_names, "tuple"

    rows = fetched_data if isinstance(fetched_data, list) else list(fetched_data)
    rows = _deserialize_json_tuple_rows(rows, json_indexes, deserializer, logger=logger)
    return rows, column_names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount safely from a cursor."""
    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and not isinstance(rowcount, bool) and rowcount >= 0:
        return rowcount
    return 0


def resolve_many_rowcount(cursor: Any, parameters: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve execute_many rowcount using cursor metadata with payload fallback."""
    rowcount = resolve_rowcount(cursor)
    if rowcount > 0:
        return rowcount
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameters, Sized):
        return len(parameters)
    return 0


def normalize_lastrowid(cursor: Any) -> int | None:
    """Normalize lastrowid for MySQL when rowcount indicates success."""
    if not has_rowcount(cursor):
        return None
    rowcount = cursor.rowcount
    if isinstance(rowcount, bool) or not isinstance(rowcount, int) or rowcount <= 0:
        return None
    if not has_lastrowid(cursor):
        return None
    last_id = cursor.lastrowid
    return last_id if isinstance(last_id, int) and not isinstance(last_id, bool) else None


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[Callable[[Any], Any], set[int]]",
) -> "SQLResult | None":
    """Execute a cached statement on a PyMySQL connection and build its result.

    Args:
        connection: PyMySQL connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: JSON deserializer and JSON column type codes of the owning session.

    Returns:
        The statement result, or ``None`` when the compiled SQL holds a literal percent that needs escaping.

    Raises:
        SQLSpecError: Mapped from any PyMySQL error the statement raises.
    """
    compiled_sql = cached.compiled_sql
    if _has_unescaped_percent(compiled_sql, params, statement_config.parameter_validator):
        return None
    deserializer, json_type_codes = state
    try:
        cursor = connection.cursor()
        try:
            if params:
                cursor.execute(compiled_sql, params)
            else:
                cursor.execute(compiled_sql)
            if not cached.operation_profile.returns_rows:
                affected_rows = resolve_rowcount(cursor)
                last_inserted_id = (
                    normalize_lastrowid(cursor) if cached.operation_type == "INSERT" and affected_rows > 0 else None
                )
                return DMLResult(cached.operation_type, affected_rows, last_inserted_id)
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, _row_format = collect_rows(
                fetched_data, resolve_row_plan(description, json_type_codes), deserializer, logger=logger
            )
            return SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                compiled_sql,
                params,
                rows,
                column_names,
                len(rows),
                resolve_row_format(rows),
                column_types=_resolve_column_types(description),
            )
        finally:
            with contextlib.suppress(Exception):
                cursor.close()
    except PyMysqlMySQLError as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def execute_raw_select_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[Callable[[Any], Any], set[int]]",
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on PyMySQL and return raw rows.

    Args:
        connection: PyMySQL connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: JSON deserializer and JSON column type codes of the owning session.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any PyMySQL error the statement raises.
    """
    _ = sql
    if not cached.operation_profile.returns_rows:
        return None
    compiled_sql = cached.compiled_sql
    if _has_unescaped_percent(compiled_sql, params, statement_config.parameter_validator):
        return None
    deserializer, json_type_codes = state
    try:
        cursor = connection.cursor()
        try:
            if params:
                cursor.execute(compiled_sql, params)
            else:
                cursor.execute(compiled_sql)
            fetched_data = cursor.fetchall()
            rows, column_names, _row_format = collect_rows(
                fetched_data, resolve_row_plan(cursor.description or None, json_type_codes), deserializer, logger=logger
            )
            return rows, column_names, resolve_row_format(rows)
        finally:
            with contextlib.suppress(Exception):
                cursor.close()
    except PyMysqlMySQLError as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[Callable[[Any], Any], set[int]]",
) -> "SQLResult | None":
    """Execute a cached batch statement directly via PyMySQL ``cursor.executemany``.

    Args:
        connection: PyMySQL connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: Unused executor state.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any PyMySQL error the statement raises.
    """
    _ = (sql, state)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    compiled_sql = cached.compiled_sql
    if _has_unescaped_percent(compiled_sql, parameter_sets, statement_config.parameter_validator, is_many=True):
        return None
    prepared_sets = normalize_execute_many_parameters(parameter_sets)
    if not prepared_sets:
        return None
    parameter_count = len(prepared_sets) if isinstance(prepared_sets, Sized) else None
    try:
        cursor = connection.cursor()
        try:
            cursor.executemany(compiled_sql, prepared_sets)
            affected_rows = resolve_many_rowcount(cursor, prepared_sets, fallback_count=parameter_count)
            return DMLResult(cached.operation_type, affected_rows)
        finally:
            with contextlib.suppress(Exception):
                cursor.close()
    except PyMysqlMySQLError as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map MySQL driver exceptions to SQLSpec errors."""
    _ = logger
    error_code = getattr(error, "errno", None)
    if error_code is None and isinstance(error, Exception) and error.args:
        value = error.args[0]
        if isinstance(value, int):
            error_code = value
    sqlstate = error.sqlstate if has_sqlstate(error) else None
    sqlstate_prefix = sqlstate[:2] if isinstance(sqlstate, str) and sqlstate else None

    read_only_message = str(error).lower().replace("-", "_")
    if (
        sqlstate == "25006"
        or error_code in {1792, 1836}
        or (error_code == MYSQL_ER_OPTION_PREVENTS_STATEMENT and "read_only" in read_only_message)
    ):
        return _create_mysql_error(error, sqlstate, error_code, ReadOnlyTransactionError, "read-only transaction")

    dispatch = _MYSQL_DDL_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_SQLSTATE_EXACT_DISPATCH.get(sqlstate) if sqlstate is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_CONSTRAINT_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    if sqlstate_prefix == "23":
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["23"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_ACCESS_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])
    if sqlstate_prefix == "28":
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["28"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_TRANSACTION_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])
    if sqlstate_prefix == "40":
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["40"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_OPERATIONAL_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    if sqlstate_prefix == "42":
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["42"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])
    if isinstance(error_code, int) and MYSQL_SYNTAX_ERROR_MIN <= error_code < MYSQL_SYNTAX_ERROR_MAX_EXCLUSIVE:
        return _create_mysql_error(error, sqlstate, error_code, SQLParsingError, "SQL syntax error")

    dispatch = _MYSQL_CONNECTION_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])
    if sqlstate_prefix == "08":
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["08"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    dispatch = _MYSQL_DATA_ERROR_DISPATCH.get(error_code) if error_code is not None else None
    if dispatch is not None:
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])
    if sqlstate_prefix == "22" or type(error).__name__ == "DataError" or isinstance(error, TypeError):
        dispatch = _MYSQL_SQLSTATE_PREFIX_DISPATCH["22"]
        return _create_mysql_error(error, sqlstate, error_code, dispatch[0], dispatch[1])

    type_name = type(error).__name__
    if type_name == "PoolError" or "PoolError" in str(type(error)):
        return _create_mysql_error(error, sqlstate, error_code, ConnectionTimeoutError, "connection pool error")
    if type_name == "InterfaceError":
        return _create_mysql_error(error, sqlstate, error_code, DatabaseConnectionError, "interface error")
    if type_name == "OperationalError":
        return _create_mysql_error(error, sqlstate, error_code, OperationalError, "operational error")

    return _create_mysql_error(error, sqlstate, error_code, SQLSpecError, "database error")


def escape_literal_percent(sql: str, parameters: Any, validator: "ParameterValidator") -> str:
    """Escape literal percent characters before driver-side interpolation."""
    if not parameters or "%" not in sql:
        return sql
    if isinstance(parameters, (tuple, list)) and not isinstance(parameters[0], (tuple, list, dict)):
        percent_count = sql.count("%")
        if percent_count == len(parameters) == sql.count("%s"):
            return sql
    keep = {info.position for info in validator.extract_parameters(sql, dialect="mysql")}
    if len(keep) == sql.count("%"):
        return sql
    return "".join(["%%" if char == "%" and index not in keep else char for index, char in enumerate(sql)])


def build_load_data_statement(
    table: str, columns: "list[str]", placeholder: str = "%s", *, escape_percent: bool = False
) -> str:
    """Build native LOAD DATA SQL with a bound filename."""
    table_sql = format_identifier(table)
    if escape_percent:
        table_sql = table_sql.replace("%", "%%")
    column_list = ", ".join([
        quote_backtick_identifier(column).replace("%", "%%") if escape_percent else quote_backtick_identifier(column)
        for column in columns
    ])
    return (
        f"LOAD DATA LOCAL INFILE {placeholder} INTO TABLE {table_sql} "
        "CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' "
        f"LINES TERMINATED BY '\\n' ({column_list})"
    )


def merge_derive_overrides(
    base_config: Mapping[str, Any], overrides: Mapping[str, Any], *, clear_pool_name: bool = False
) -> dict[str, Any]:
    """Merge clone parameters with explicit aliases taking precedence.

    Args:
        base_config: Inherited connection options.
        overrides: Explicit clone options.
        clear_pool_name: Remove an inherited native pool name.

    Returns:
        Independent normalized connection options.
    """
    result = dict(base_config)
    dsn_keys = ("dsn", "url", "connection_string")
    endpoint_keys = (
        "host",
        "port",
        "user",
        "username",
        "password",
        "passwd",
        "db",
        "database",
        "unix_socket",
        "charset",
    )
    stripped_keys = (*dsn_keys, *endpoint_keys)
    has_explicit_dsn = any(overrides.get(key) is not None for key in dsn_keys)
    if has_explicit_dsn:
        for key in dsn_keys:
            if key not in overrides:
                result.pop(key, None)
        for endpoint_key in endpoint_keys:
            if endpoint_key not in overrides:
                result.pop(endpoint_key, None)
    aliases = {
        "database": ("db",),
        "user": ("username",),
        "password": ("passwd",),
        "local_infile": ("allow_local_infile",),
        "connect_timeout": ("connection_timeout",),
        "cursorclass": ("cursor_class", "cursor_cls"),
    }
    raw_extra_override = overrides.get("extra")
    extra_override_map: Mapping[str, Any] = raw_extra_override if isinstance(raw_extra_override, Mapping) else {}
    effective_extra_aliases = (
        {k: v for k, v in extra_override_map.items() if k not in stripped_keys}
        if has_explicit_dsn
        else extra_override_map
    )
    for canonical, alternatives in aliases.items():
        if canonical not in overrides and (
            any(alias in overrides for alias in alternatives)
            or any(alias in effective_extra_aliases for alias in alternatives)
        ):
            result.pop(canonical, None)
    result.update(overrides)
    current_extra = result.get("extra")
    if has_explicit_dsn and isinstance(current_extra, Mapping):
        cleaned_extra = {k: v for k, v in current_extra.items() if k not in stripped_keys}
        if cleaned_extra:
            result["extra"] = cleaned_extra
        else:
            result.pop("extra", None)
    for canonical, alternatives in aliases.items():
        for alias in alternatives:
            if alias in result:
                value = result.pop(alias)
                if value is not None and (canonical not in result or result[canonical] is None):
                    result[canonical] = value
    if clear_pool_name and "pool_name" not in overrides:
        result.pop("pool_name", None)
    return result


def parse_mysql_replica_shorthand(spec: str | bool | Mapping[str, Any]) -> dict[str, Any]:
    """Parse explicit MySQL or MariaDB replica endpoints.

    Args:
        spec: Endpoint URL, host shorthand, or override mapping.

    Returns:
        Independent connection or config overrides.

    Raises:
        ImproperConfigurationError: The endpoint is missing or unsupported.
    """
    if isinstance(spec, bool):
        msg = "MySQL replicas require explicit endpoints or overrides"
        raise ImproperConfigurationError(msg)
    if type(spec) is dict or isinstance(spec, Mapping):
        return dict(spec)
    endpoint = spec if "://" in spec else "mysql://" + spec
    if not endpoint.lower().startswith(("mysql://", "mariadb://")):
        msg = "Replica endpoint must use mysql:// or mariadb://"
        raise ImproperConfigurationError(msg)
    options: dict[str, Any] = parse_mysql_dsn(endpoint)
    if not options.get("host"):
        msg = "Replica endpoint requires a host"
        raise ImproperConfigurationError(msg)
    return options


def build_gtid_wait_query(gtid_set: str, timeout: float, *, mariadb: bool) -> str:
    """Select a parameterized native GTID wait query.

    Args:
        gtid_set: Native GTID position to await.
        timeout: Finite nonnegative wait duration in seconds.
        mariadb: Select the MariaDB native function.

    Returns:
        SQL containing placeholders for the GTID position and timeout.

    Raises:
        ValueError: The GTID position is blank or the timeout is invalid.
    """
    if not gtid_set.strip() or isinstance(timeout, bool) or not math.isfinite(timeout) or timeout < 0:
        msg = "GTID wait requires a nonempty GTID set and a finite nonnegative timeout"
        raise ValueError(msg)
    return "SELECT MASTER_GTID_WAIT(%s, %s)" if mariadb else "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s)"


def _has_unescaped_percent(sql: str, params: Any, validator: "ParameterValidator", *, is_many: bool = False) -> bool:
    """Return whether compiled SQL contains literal percent tokens needing escaping."""
    if "%" not in sql:
        return False
    if params and isinstance(params, (tuple, list)):
        sample = params[0] if is_many else params
        if is_many and not isinstance(sample, (tuple, list)):
            sample = None
        if sample is not None and sql.count("%") == len(sample) == sql.count("%s"):
            return False
    return escape_literal_percent(sql, params or (None,), validator) != sql


def _deserialize_json_value(value: Any, deserializer: "Callable[[Any], Any]", *, logger: Any | None = None) -> Any:
    """Safely decode JSON column values using the specified deserializer."""
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            raw_bytes = bytes(value) if isinstance(value, (bytearray, memoryview)) else value
            return deserializer(raw_bytes)
        except Exception:
            if logger is not None:
                logger.debug("Failed to deserialize JSON column", exc_info=True)
            return value
    if isinstance(value, str):
        try:
            return deserializer(value)
        except Exception:
            if logger is not None:
                logger.debug("Failed to deserialize JSON column", exc_info=True)
            return value
    return value


def _deserialize_json_dict_rows(
    column_names: "Sequence[str]",
    rows: "Sequence[dict[str, Any]]",
    json_indexes: "list[int]",
    deserializer: "Callable[[Any], Any]",
    *,
    logger: Any | None = None,
) -> "list[dict[str, Any]]":
    """Deserialize JSON fields in dictionary rows in-place."""
    json_columns = [column_names[idx] for idx in json_indexes if idx < len(column_names)]
    for row in rows:
        for column in json_columns:
            if column in row and row[column] is not None:
                row[column] = _deserialize_json_value(row[column], deserializer, logger=logger)
    return rows if isinstance(rows, list) else list(rows)


def _deserialize_json_tuple_rows(
    rows: "Sequence[tuple[Any, ...]]",
    json_indexes: "list[int]",
    deserializer: "Callable[[Any], Any]",
    *,
    logger: Any | None = None,
) -> "list[tuple[Any, ...]]":
    """Deserialize JSON fields in tuple rows using sparse index iteration and lazy row mutation."""
    result: list[tuple[Any, ...]] = []
    for row in rows:
        row_len = len(row)
        row_list: list[Any] | None = None
        for idx in json_indexes:
            if idx >= row_len:
                continue
            raw_val = row[idx]
            if raw_val is None:
                continue
            decoded = _deserialize_json_value(raw_val, deserializer, logger=logger)
            if decoded is not raw_val:
                if row_list is None:
                    row_list = list(row)
                row_list[idx] = decoded
        result.append(tuple(row_list) if row_list is not None else row)
    return result


def _create_mysql_error(
    error: Any, sqlstate: str | None, code: int | None, error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a MySQL error instance without raising it."""
    code_str = f"[{sqlstate or code}]" if sqlstate or code else ""
    redacted = redact_connection_secrets(str(error))
    msg = f"MySQL {description} {code_str}: {redacted}" if code_str else f"MySQL {description}: {redacted}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


driver_profile: Final = build_profile()

_MYSQL_NEWDECIMAL_CODE: Final[int] = 246
_MYSQL_DECIMAL_MIN_LEN: Final[int] = 6
_DECIMAL_MAX_PRECISION: Final[int] = 76

_MYSQL_TYPE_CODE_TOKENS: Final[dict[int, str]] = {
    0: "decimal",
    1: "int32",
    2: "int32",
    3: "int64",
    4: "float32",
    5: "float64",
    7: "timestamp",
    8: "int64",
    10: "date",
    11: "time",
    12: "timestamp",
    246: "decimal",
    252: "binary",
    253: "string",
    254: "string",
}


def _decimal_token(col: Any) -> str:
    """Resolve a MySQL NEWDECIMAL field descriptor to an exact or fallback decimal token."""
    if not isinstance(col, (tuple, list)) or len(col) < _MYSQL_DECIMAL_MIN_LEN:
        return "decimal"
    raw_length = col[4]
    raw_scale = col[5]
    if isinstance(raw_length, bool) or not isinstance(raw_length, int):
        return "decimal"
    if isinstance(raw_scale, bool) or not isinstance(raw_scale, int):
        return "decimal"
    precision = raw_length - (1 if raw_scale else 0)
    if 1 <= precision <= _DECIMAL_MAX_PRECISION and 0 <= raw_scale <= precision:
        return f"decimal({precision},{raw_scale})"
    return "decimal"


def _resolve_column_types(description: Any) -> "dict[str, str] | None":
    """Map MySQL cursor column FIELD_TYPE codes to neutral Arrow type tokens.

    Returns ``None`` when the cursor has no description or reports no
    recognizable type codes.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        type_code = col[1]
        if type_code == _MYSQL_NEWDECIMAL_CODE:
            column_types[col[0]] = _decimal_token(col)
        else:
            token = _MYSQL_TYPE_CODE_TOKENS.get(type_code)
            if token is not None:
                column_types[col[0]] = token
    return column_types or None


def _instance_of_module_attrs(error: BaseException, module: Any, names: "tuple[str, ...]") -> bool:
    for name in names:
        candidate = getattr(module, name, None)
        if isinstance(candidate, type) and isinstance(error, candidate):
            return True
    return False


def _extract_grpc_status_name(error: BaseException) -> "str | None":
    raw_status: Any = getattr(error, "grpc_status_code", None)
    if raw_status is None:
        code_attr = getattr(error, "code", None)
        if callable(code_attr):
            try:
                raw_status = code_attr()
            except TypeError:
                raw_status = None
    if raw_status is None:
        return None
    status_name = getattr(raw_status, "name", None)
    if isinstance(status_name, str) and status_name:
        return status_name.strip().upper()
    if isinstance(raw_status, str) and raw_status:
        normalized = raw_status.strip().upper()
        if "." in normalized:
            normalized = normalized.rsplit(".", maxsplit=1)[-1]
        return normalized
    return None


def _classify_connector_error(error: BaseException) -> "bool | None":
    if not isinstance(error, Exception):
        return False
    if isinstance(
        error, (ImproperConfigurationError, MissingDependencyError, ValueError, TypeError, KeyError, PyMysqlMySQLError)
    ):
        return False
    if isinstance(error, (TimeoutError, ConnectionError)):
        return True

    cloud_sql_exc_mod = sys.modules.get("google.cloud.sql.connector.exceptions")
    if cloud_sql_exc_mod is not None:
        if _instance_of_module_attrs(error, cloud_sql_exc_mod, _PERMANENT_CLOUD_SQL_ERROR_NAMES):
            return False
        if _instance_of_module_attrs(error, cloud_sql_exc_mod, ("ResourceExhaustedError",)):
            return None

    api_core_exc_mod = sys.modules.get("google.api_core.exceptions")
    if api_core_exc_mod is not None:
        if _instance_of_module_attrs(error, api_core_exc_mod, ("RetryError",)):
            return None
        if _instance_of_module_attrs(error, api_core_exc_mod, _TRANSIENT_API_CORE_ERROR_NAMES):
            return True
        if _instance_of_module_attrs(error, api_core_exc_mod, _PERMANENT_API_CORE_ERROR_NAMES):
            return False

    auth_exc_mod = sys.modules.get("google.auth.exceptions")
    if auth_exc_mod is not None:
        if _instance_of_module_attrs(error, auth_exc_mod, ("DefaultCredentialsError", "OAuthError")):
            return False
        if _instance_of_module_attrs(error, auth_exc_mod, ("TransportError",)):
            return True
        if (
            _instance_of_module_attrs(error, auth_exc_mod, ("RefreshError",))
            and getattr(error, "retryable", False) is True
        ):
            return True

    aiohttp_mod = sys.modules.get("aiohttp")
    if aiohttp_mod is not None:
        if _instance_of_module_attrs(
            error,
            aiohttp_mod,
            (
                "ClientSSLError",
                "ClientConnectorCertificateError",
                "ClientConnectorSSLError",
                "ServerFingerprintMismatch",
            ),
        ):
            return False
        if _instance_of_module_attrs(error, aiohttp_mod, ("ClientResponseError",)):
            status = getattr(error, "status", None)
            return isinstance(status, int) and not isinstance(status, bool) and status in _TRANSIENT_HTTP_STATUS_CODES
        if _instance_of_module_attrs(
            error,
            aiohttp_mod,
            ("ServerTimeoutError", "ClientConnectionError", "ServerDisconnectedError", "ClientConnectorError"),
        ):
            return True

    grpc_status_name = _extract_grpc_status_name(error)
    if grpc_status_name is not None:
        if grpc_status_name in _PERMANENT_GRPC_STATUS_NAMES:
            return False
        if grpc_status_name in _TRANSIENT_GRPC_STATUS_NAMES:
            return True

    return None


def _is_retryable_connector_wrapper(error: BaseException) -> bool:
    cloud_sql_exc_mod = sys.modules.get("google.cloud.sql.connector.exceptions")
    if cloud_sql_exc_mod is not None and _instance_of_module_attrs(
        error, cloud_sql_exc_mod, ("ResourceExhaustedError",)
    ):
        return True
    api_core_exc_mod = sys.modules.get("google.api_core.exceptions")
    return api_core_exc_mod is not None and _instance_of_module_attrs(error, api_core_exc_mod, ("RetryError",))


def _next_connector_error_causes(error: BaseException) -> "list[BaseException]":
    causes: list[BaseException] = []
    retry_cause = getattr(error, "cause", None)
    if isinstance(retry_cause, BaseException):
        causes.append(retry_cause)
    raw_error = getattr(error, "raw_error", None)
    if isinstance(raw_error, BaseException):
        causes.append(raw_error)
    if error.__cause__ is not None:
        causes.append(error.__cause__)
    if error.__context__ is not None and not error.__suppress_context__:
        causes.append(error.__context__)
    return causes


default_statement_config: Final = build_statement_config()
