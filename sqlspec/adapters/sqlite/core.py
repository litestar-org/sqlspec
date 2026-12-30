"""SQLite adapter compiled helpers."""

import re
import sys
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

from sqlglot import exp

from sqlspec.adapters.sqlite._typing import sqlite_module as sqlite3
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import build_decimal_converter, build_uuid_coercions, time_iso_convert
from sqlspec.driver._stream import rows_to_dicts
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
    OperationCancelledError,
    PermissionDeniedError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.utils._config_aliases import pop_alias
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import quote_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_sqlite_error, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlspec.adapters.sqlite._typing import SqliteConnection
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.compiler import OperationType
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.statement import StatementConfig

__all__ = (
    "JULIAN_EPOCH",
    "ROWID_SAFE_OPERATIONS",
    "SECONDS_PER_DAY",
    "SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT",
    "SqliteStreamSource",
    "_filter_connection_params",
    "apply_driver_features",
    "apply_extension_pragmas",
    "build_connection_config",
    "build_insert_statement",
    "build_profile",
    "build_readonly_sqlite_uri",
    "build_statement_config",
    "collect_rows",
    "create_mapped_exception",
    "datetime_to_julian",
    "default_statement_config",
    "driver_profile",
    "end_transaction",
    "execute_cache_hit",
    "execute_many_cache_hit",
    "execute_raw_select_hit",
    "extension_pragma_statements",
    "format_identifier",
    "is_read_only_sqlite_config",
    "julian_to_datetime",
    "normalize_connection_config",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "normalize_lastrowid",
    "render_pragmas",
    "require_python_version",
    "resolve_lastrowid",
    "resolve_rowcount",
)

JULIAN_EPOCH: Final = 2440587.5
ROWID_SAFE_OPERATIONS: Final[frozenset[str]] = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})
SECONDS_PER_DAY: Final = 86400.0
SQLITE_CONSTRAINT_UNIQUE_CODE: Final = 2067
SQLITE_CONSTRAINT_PRIMARYKEY_CODE: Final = 1555
SQLITE_CONSTRAINT_ROWID_CODE: Final = 2579
SQLITE_CONSTRAINT_FOREIGNKEY_CODE: Final = 787
SQLITE_CONSTRAINT_NOTNULL_CODE: Final = 1299
SQLITE_CONSTRAINT_CHECK_CODE: Final = 275
SQLITE_CONSTRAINT_DATATYPE_CODE: Final = 3091
SQLITE_CONSTRAINT_CODE: Final = 19
SQLITE_CANTOPEN_CODE: Final = 14
SQLITE_NOTADB_CODE: Final = 26
SQLITE_IOERR_CODE: Final = 10
SQLITE_CORRUPT_CODE: Final = 11
SQLITE_MISMATCH_CODE: Final = 20
SQLITE_MISUSE_CODE: Final = 21
SQLITE_BUSY_CODE: Final = 5
SQLITE_LOCKED_CODE: Final = 6
SQLITE_INTERRUPT_CODE: Final = 9
SQLITE_PERM_CODE: Final = 3
SQLITE_TOOBIG_CODE: Final = 18
SQLITE_AUTH_CODE: Final = 23
SQLITE_RANGE_CODE: Final = 25
SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT = sys.version_info >= (3, 12)
SQLITE_DATABASE_LIST_MIN_COLUMNS: Final = 2
SQLITE_TABLE_LIST_MIN_COLUMNS: Final = 5
SQLITE_TABLE_INFO_MIN_COLUMNS: Final = 2
SQLITE_ROWID_ALIASES: Final = ("rowid", "_rowid_", "oid")
_PRAGMA_NAME_PATTERN: Final = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_PRAGMA_VALUE_PATTERN: Final = re.compile(r"\A[A-Za-z0-9_.\-]+\Z")
_EXTENSION_PRAGMA_PROFILE: Final = (
    "PRAGMA foreign_keys = ON",
    "PRAGMA cache_size = -64000",
    "PRAGMA mmap_size = 30000000",
    "PRAGMA journal_size_limit = 67108864",
)
_UNIX_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)
_DEFAULT_SCHEMAS: Final[frozenset[str]] = frozenset({"temp", "main"})


def datetime_to_julian(dt: "datetime | None") -> "float | None":
    """Convert datetime to Julian Day number for SQLite storage."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta_days = (dt - _UNIX_EPOCH).total_seconds() / SECONDS_PER_DAY
    return JULIAN_EPOCH + delta_days


def julian_to_datetime(julian: "float | None") -> "datetime | None":
    """Convert Julian Day number from SQLite to UTC-aware datetime."""
    if julian is None:
        return None
    delta_days = julian - JULIAN_EPOCH
    timestamp = delta_days * SECONDS_PER_DAY
    return _UNIX_EPOCH + timedelta(seconds=timestamp)


def end_transaction(
    connection: "SqliteConnection | Any",
    *,
    commit: bool,
    supports_autocommit: bool = SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT,
) -> None:
    """End an open transaction on a connection.

    Connection.commit and Connection.rollback are no-ops while the connection runs
    in sqlite3's autocommit mode, so the statement is issued directly there.

    Args:
        connection: Connection whose transaction should end.
        commit: Whether to commit rather than roll back.
        supports_autocommit: Whether this runtime's sqlite3 exposes autocommit.
    """
    try:
        in_transaction = getattr(connection, "in_transaction", True)
    except sqlite3.ProgrammingError:
        return
    if not in_transaction:
        return
    if supports_autocommit and getattr(connection, "autocommit", None) is True:
        cursor = connection.execute("COMMIT" if commit else "ROLLBACK")
        _close_cursor(cursor)
        return
    if commit:
        connection.commit()
    else:
        connection.rollback()


def extension_pragma_statements(config: Any, extension_name: str) -> "tuple[str, ...]":
    extension_config = cast("dict[str, Any]", config.extension_config)
    settings = cast("dict[str, Any]", extension_config.get(extension_name, {}))
    profile = settings.get("pragma_profile", False)
    if not isinstance(profile, bool):
        msg = f"extension_config['{extension_name}']['pragma_profile'] must be a boolean"
        raise ImproperConfigurationError(msg)
    statements: list[str] = list(_EXTENSION_PRAGMA_PROFILE) if profile else []
    overrides = settings.get("pragma_overrides")
    if overrides is None:
        return tuple(statements)
    if type(overrides) is not dict and not isinstance(overrides, Mapping):
        msg = f"extension_config['{extension_name}']['pragma_overrides'] must be a mapping of PRAGMA names to values"
        raise ImproperConfigurationError(msg)
    try:
        statements.extend(f"PRAGMA {name} = {value}" for name, value in render_pragmas(overrides))
    except ImproperConfigurationError as exc:
        msg = str(exc).replace(
            "driver_features['pragmas']", f"extension_config['{extension_name}']['pragma_overrides']"
        )
        raise with_cause(ImproperConfigurationError(msg), exc) from exc
    return tuple(statements)


def apply_extension_pragmas(connection: Any, statements: "tuple[str, ...]") -> None:
    for statement in statements:
        cursor = connection.execute(statement)
        _close_cursor(cursor)


def render_pragmas(pragmas: "Mapping[str, Any]") -> "list[tuple[str, str]]":
    rendered: list[tuple[str, str]] = []
    for pragma_name, pragma_value in pragmas.items():
        if not isinstance(pragma_name, str) or _PRAGMA_NAME_PATTERN.fullmatch(pragma_name) is None:
            msg = f"Invalid PRAGMA name in driver_features['pragmas']: {pragma_name!r}"
            raise ImproperConfigurationError(msg)
        if isinstance(pragma_value, bool):
            rendered_value = "1" if pragma_value else "0"
        elif isinstance(pragma_value, int):
            rendered_value = str(pragma_value)
        elif isinstance(pragma_value, str) and _PRAGMA_VALUE_PATTERN.fullmatch(pragma_value) is not None:
            rendered_value = pragma_value
        else:
            msg = f"Invalid PRAGMA value for {pragma_name!r} in driver_features['pragmas']: {pragma_value!r}"
            raise ImproperConfigurationError(msg)
        rendered.append((pragma_name, rendered_value))
    return rendered


_TIME_TO_ISO: Final = time_iso_convert
_DECIMAL_TO_STRING: Final = build_decimal_converter(mode="string")


def format_identifier(identifier: str) -> str:
    cleaned = identifier.strip()
    if not cleaned or "\x00" in cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)

    parts = split_qualified_identifier(cleaned, quote_chars='"')
    if not parts:
        msg = f"Invalid SQLite identifier: {identifier!r}"
        raise SQLSpecError(msg)
    return ".".join(quote_identifier(part) for part in parts)


def build_insert_statement(table: str, columns: "list[str]") -> str:
    column_clause = ", ".join(quote_identifier(column) for column in columns)
    placeholders = ", ".join("?" for _ in columns)
    return f"INSERT INTO {format_identifier(table)} ({column_clause}) VALUES ({placeholders})"


def collect_rows(fetched_data: "list[Any]", description: "Sequence[Any] | None") -> "tuple[list[Any], list[str], int]":
    """Collect SQLite result rows as raw tuples.

    Returns raw driver-native rows without dict conversion for lazy materialization.

    Args:
        fetched_data: Raw rows from cursor.fetchall()
        description: Cursor description (tuple of tuples)

    Returns:
        Tuple of (data, column_names, row_count)
    """
    if not description:
        return [], [], 0

    column_names = [col[0] for col in description]
    return fetched_data, column_names, len(fetched_data)


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from a SQLite cursor.

    Args:
        cursor: SQLite cursor with optional rowcount metadata.

    Returns:
        Positive rowcount value or 0 when unknown.
    """
    try:
        rowcount = cursor.rowcount
    except AttributeError:
        return 0

    if isinstance(rowcount, int) and rowcount > 0:
        return rowcount
    return 0


def normalize_lastrowid(cursor: Any, operation_type: "OperationType", rowcount: int) -> "int | None":
    """Return SQLite lastrowid for a successful INSERT.

    Args:
        cursor: SQLite cursor with optional lastrowid metadata.
        operation_type: Compiled statement operation type.
        rowcount: Normalized affected-row count.

    Returns:
        Integer lastrowid (excluding ``bool``), or None for non-INSERT or unsuccessful operations.
    """
    if operation_type != "INSERT" or rowcount <= 0:
        return None
    try:
        lastrowid = cursor.lastrowid
    except AttributeError:
        return None
    return lastrowid if isinstance(lastrowid, int) and not isinstance(lastrowid, bool) else None


def resolve_lastrowid(
    connection: Any,
    cursor: Any,
    operation_type: "OperationType",
    rowcount: int,
    expression: Any,
    eligibility_cache: "dict[Any, bool]",
    compiled_sql: "str | None" = None,
) -> "int | None":
    """Resolve lastrowid only when compiled target metadata proves rowid eligibility.

    SQLite leaves lastrowid unchanged after inserts into WITHOUT ROWID tables. A
    successful INSERT therefore performs one schema metadata lookup per target
    and caches it until the driver observes DDL; ambiguous targets return None.

    Args:
        connection: SQLite connection used for schema metadata.
        cursor: Executed SQLite cursor.
        operation_type: Compiled statement operation type.
        rowcount: Normalized affected-row count.
        expression: Compiled SQLGlot expression.
        eligibility_cache: Driver-local eligibility cache, keyed by ``(schema, table)`` target and
            by compiled SQL text.
        compiled_sql: Optional compiled SQL text used to key eligibility lookups without AST walks.
            Text that ends with a comment is resolved by target and never stored, so per-request
            comments do not add entries.

    Returns:
        Integer lastrowid when the current target is a rowid table, otherwise None.
    """
    if operation_type != "INSERT" or rowcount <= 0:
        return None
    if compiled_sql is not None:
        supports_rowid = eligibility_cache.get(compiled_sql)
        if supports_rowid is None:
            supports_rowid = _target_rowid_eligibility(connection, expression, eligibility_cache)
            if supports_rowid is not None and not compiled_sql.endswith("*/"):
                if len(eligibility_cache) >= _ROWID_ELIGIBILITY_CACHE_SIZE:
                    eligibility_cache.clear()
                eligibility_cache[compiled_sql] = supports_rowid
        if not supports_rowid:
            return None
        return normalize_lastrowid(cursor, operation_type, rowcount)
    if not _target_rowid_eligibility(connection, expression, eligibility_cache):
        return None
    return normalize_lastrowid(cursor, operation_type, rowcount)


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
    wire_sql: "str | None" = None,
) -> "SQLResult":
    """Execute a cached statement on a SQLite connection and build its result.

    Args:
        connection: SQLite connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.
        wire_sql: Optional wire SQL override with sqlcommenter formatting applied.

    Returns:
        The statement result.

    Raises:
        SQLSpecError: Mapped from any ``sqlite3.Error`` the statement raises.
    """
    operation_type = cached.operation_type
    if operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    executed_sql = cached.compiled_sql if wire_sql is None else wire_sql
    try:
        cursor = connection.execute(executed_sql, params or ())
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    try:
        if not cached.operation_profile.returns_rows:
            rowcount = cursor.rowcount
            affected_rows: int = rowcount if isinstance(rowcount, int) and rowcount > 0 else 0
            if operation_type != "INSERT" or affected_rows == 0:
                return DMLResult(operation_type, affected_rows, None)
            return DMLResult(
                operation_type,
                affected_rows,
                resolve_lastrowid(
                    connection,
                    cursor,
                    operation_type,
                    affected_rows,
                    cached.processed_state.parsed_expression,
                    rowid_target_cache,
                    cached.compiled_sql,
                ),
            )
        fetched_data: list[Any] = cursor.fetchall()
        last_inserted_id: int | None = None
        if operation_type != "SELECT":
            effective_rowcount = resolve_rowcount(cursor) or (len(fetched_data) if operation_type == "INSERT" else 0)
            last_inserted_id = resolve_lastrowid(
                connection,
                cursor,
                operation_type,
                effective_rowcount,
                cached.processed_state.parsed_expression,
                rowid_target_cache,
                cached.compiled_sql,
            )
        description = cursor.description
        column_names: list[str] = [column[0] for column in description] if description else []
        return SQLResult.create_cached_select(
            sql,
            statement_config,
            cached.processed_state,
            executed_sql,
            params,
            fetched_data,
            column_names,
            len(fetched_data),
            resolve_row_format(fetched_data),
            last_inserted_id,
        )
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        _close_cursor(cursor)


def execute_raw_select_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on SQLite and return raw rows.

    Args:
        connection: SQLite connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when the statement
        does not return rows.

    Raises:
        SQLSpecError: Mapped from any ``sqlite3.Error`` the statement raises.
    """
    _ = (sql, statement_config)
    if not cached.operation_profile.returns_rows:
        return None
    if cached.operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    try:
        cursor = connection.execute(cached.compiled_sql, params or ())
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    try:
        fetched_data: list[Any] = cursor.fetchall()
        description = cursor.description
        column_names: list[str] = [column[0] for column in description] if description else []
        return fetched_data, column_names, resolve_row_format(fetched_data)
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        _close_cursor(cursor)


def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
) -> "SQLResult | None":
    """Execute a cached batch statement directly via ``connection.executemany``.

    Args:
        connection: SQLite connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any ``sqlite3.Error`` the statement raises.
    """
    _ = (sql, statement_config)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    if cached.operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    try:
        cursor = connection.executemany(cached.compiled_sql, parameter_sets)
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    try:
        return DMLResult(cached.operation_type, resolve_rowcount(cursor))
    except sqlite3.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        _close_cursor(cursor)


def require_python_version(feature: str, minimum: "tuple[int, int]") -> None:
    """Raise when the running Python version does not provide a sqlite3 API."""
    if sys.version_info < minimum:
        msg = (
            f"{feature} requires Python {minimum[0]}.{minimum[1]} or newer; "
            f"running Python {sys.version_info[0]}.{sys.version_info[1]}."
        )
        raise ImproperConfigurationError(msg)


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize parameters for SQLite execute calls.

    Args:
        parameters: Prepared parameters payload.

    Returns:
        Normalized parameters payload.
    """
    return parameters or ()


class SqliteStreamSource:
    """Compiled chunk source streaming dict rows from a SQLite cursor via ``fetchmany``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor", "_driver", "_parameters", "_sql")

    def __init__(self, driver: Any, sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor: Any = None
        self._column_names: list[str] | None = None

    def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        with handler:
            cursor = self._driver.connection.cursor()
            cursor.arraysize = self._chunk_size
            self._cursor = cursor
            cursor.execute(self._sql, normalize_execute_parameters(self._parameters))
        self._driver._check_pending_exception(handler)

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        handler = self._driver.handle_database_exceptions()
        rows: list[Any] = []
        with handler:
            rows = self._cursor.fetchmany(self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        if isinstance(rows[0], dict):
            return [dict(row) for row in rows]
        if self._column_names is None:
            self._column_names = [description[0] for description in self._cursor.description]
        return rows_to_dicts(rows, self._column_names)

    def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        if cursor is not None:
            _close_cursor(cursor)


def normalize_execute_many_parameters(parameters: Any) -> Any:
    """Normalize parameters for SQLite executemany calls.

    Args:
        parameters: Prepared parameters payload.

    Returns:
        Normalized parameters payload.
    """
    return parameters


_INSERT_TARGET_CACHE_SIZE: Final[int] = 512
_ROWID_ELIGIBILITY_CACHE_SIZE: Final[int] = 512
_INSERT_TARGET_CACHE: Final["dict[int, tuple[Any, tuple[str | None, str] | None]]"] = {}
_EXCLUDED_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "query_only",
    "enable_foreign_keys",
    "enable_optimizations",
    "health_check_interval",
    "pool_min_size",
    "pool_max_size",
    "pool_timeout",
    "pool_recycle_seconds",
    "extra",
    "db",
    "path",
    "file",
})


def is_read_only_sqlite_config(connection_config: Mapping[str, Any]) -> bool:
    """Return whether a configuration requests SQLite read-only enforcement."""
    query_only = connection_config.get("query_only")
    if query_only is None:
        extra = connection_config.get("extra")
        if type(extra) is dict or isinstance(extra, Mapping):
            query_only = extra.get("query_only")
    if query_only:
        return True
    explicit_uri = connection_config.get("uri")
    if explicit_uri is None:
        extra = connection_config.get("extra")
        if type(extra) is dict or isinstance(extra, Mapping):
            explicit_uri = extra.get("uri")
    if explicit_uri is not True:
        return False
    database = str(connection_config.get("database", ""))
    return database.startswith("file:") and dict(parse_qsl(urlsplit(database).query)).get("mode") == "ro"


def build_readonly_sqlite_uri(database: str) -> str:
    """Build a read-only URI for a file-backed SQLite database."""
    uri = urlsplit(database) if database.startswith("file:") else None
    query = dict(parse_qsl(uri.query)) if uri is not None else {}
    if (
        not database
        or database == ":memory:"
        or (uri is not None and unquote(uri.path) == ":memory:")
        or query.get("mode") == "memory"
    ):
        msg = "SQLite read replicas require a file-backed database"
        raise ImproperConfigurationError(msg)
    if uri is None:
        uri = urlsplit(Path(database).resolve().as_uri())
    query["mode"] = "ro"
    return urlunsplit((uri.scheme, uri.netloc, uri.path, urlencode(query), uri.fragment))


def normalize_connection_config(
    connection_config: "Mapping[str, Any] | None", *, none_significant_keys: "Sequence[str] | None" = None
) -> "dict[str, Any]":
    """Flatten ``extra`` into a copy of ``connection_config`` with explicit keys winning.

    Args:
        connection_config: Raw connection configuration mapping.
        none_significant_keys: Keys where an explicit top-level ``None`` prevents
            fallback from ``extra``.

    Returns:
        Normalized connection configuration dictionary.

    Raises:
        ImproperConfigurationError: If ``extra`` is present and is neither a
            mapping nor ``None``.
    """
    normalized: dict[str, Any] = dict(connection_config) if connection_config else {}
    extras = normalized.pop("extra", None)
    if extras is None:
        return normalized
    if type(extras) is not dict and not isinstance(extras, Mapping):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    significant = set(none_significant_keys) if none_significant_keys else set()
    for key, value in extras.items():
        if key not in normalized or (normalized[key] is None and key not in significant):
            normalized[key] = value
    return normalized


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build connection configuration for pool creation.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Dictionary with connection parameters.
    """
    normalized = normalize_connection_config(connection_config, none_significant_keys=("isolation_level",))
    database = pop_alias(normalized, ("database", "db", "path", "file"))
    connection_parameters = _filter_connection_params(normalized)
    if database is not None:
        connection_parameters["database"] = database
    return connection_parameters


def create_mapped_exception(error: BaseException, *, logger: Any | None = None) -> SQLSpecError:
    """Map SQLite exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. SQLite extended error codes (most reliable)
        2. SQLite error names
        3. Error message patterns
        4. Default SQLSpecError fallback

    Args:
        error: The SQLite exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    if has_sqlite_error(error):
        error_code = error.sqlite_errorcode
        error_name = error.sqlite_errorname
    else:
        error_code = None
        error_name = None
    error_msg = str(error).lower()
    primary_code = (error_code & 0xFF) if isinstance(error_code, int) else None
    if (
        primary_code == sqlite3.SQLITE_READONLY
        or (isinstance(error_name, str) and error_name.startswith("SQLITE_READONLY"))
        or "readonly database" in error_msg
        or "read-only database" in error_msg
    ):
        return _create_sqlite_error(error, error_code, ReadOnlyTransactionError, "read-only database")

    constraint_error = _map_constraint_exception(error, error_code, error_name, primary_code, error_msg)
    if constraint_error is not None:
        return constraint_error

    if primary_code == SQLITE_BUSY_CODE or (isinstance(error_name, str) and error_name.startswith("SQLITE_BUSY")):
        return _create_sqlite_error(error, error_code, DeadlockError, "database busy")
    if primary_code == SQLITE_LOCKED_CODE or (isinstance(error_name, str) and error_name.startswith("SQLITE_LOCKED")):
        return _create_sqlite_error(error, error_code, DeadlockError, "database locked")
    if error_code is None and (
        "database is locked" in error_msg
        or "database table is locked" in error_msg
        or "database locked" in error_msg
        or "database is busy" in error_msg
        or "database busy" in error_msg
    ):
        return _create_sqlite_error(error, 0, DeadlockError, "database locked")

    if primary_code == SQLITE_INTERRUPT_CODE or error_name == "SQLITE_INTERRUPT":
        return _create_sqlite_error(error, error_code, OperationCancelledError, "query interrupted")
    if error_code is None and "interrupted" in error_msg:
        return _create_sqlite_error(error, 0, OperationCancelledError, "query interrupted")

    if primary_code == SQLITE_PERM_CODE or error_name == "SQLITE_PERM":
        return _create_sqlite_error(error, error_code, PermissionDeniedError, "permission denied")
    if error_code is None and "permission denied" in error_msg:
        return _create_sqlite_error(error, 0, PermissionDeniedError, "permission denied")

    if primary_code == SQLITE_AUTH_CODE or error_name == "SQLITE_AUTH":
        return _create_sqlite_error(error, error_code, PermissionDeniedError, "authorization denied")
    if primary_code in (SQLITE_RANGE_CODE, SQLITE_TOOBIG_CODE) or error_name in ("SQLITE_RANGE", "SQLITE_TOOBIG"):
        return _create_sqlite_error(error, error_code, DataError, "data range or size exceeded")

    if primary_code in (SQLITE_CANTOPEN_CODE, SQLITE_NOTADB_CODE) or (
        isinstance(error_name, str) and error_name.startswith(("SQLITE_CANTOPEN", "SQLITE_NOTADB"))
    ):
        return _create_sqlite_error(error, error_code, DatabaseConnectionError, "connection error")
    if primary_code in (SQLITE_IOERR_CODE, SQLITE_CORRUPT_CODE) or (
        isinstance(error_name, str) and error_name.startswith(("SQLITE_IOERR", "SQLITE_CORRUPT"))
    ):
        return _create_sqlite_error(error, error_code, OperationalError, "operational error")

    if primary_code == SQLITE_MISMATCH_CODE or error_name == "SQLITE_MISMATCH":
        return _create_sqlite_error(error, error_code, DataError, "data error")

    if primary_code == SQLITE_MISUSE_CODE or error_name == "SQLITE_MISUSE":
        return _create_sqlite_error(error, error_code, DataError, "programming error")

    if "syntax" in error_msg:
        return _create_sqlite_error(error, error_code, SQLParsingError, "SQL syntax error")

    if isinstance(error, sqlite3.ProgrammingError):
        return _create_sqlite_error(error, error_code, DataError, "programming error")
    if isinstance(error, sqlite3.InterfaceError):
        return _create_sqlite_error(error, error_code, OperationalError, "interface error")
    if primary_code == 1 or isinstance(error, sqlite3.OperationalError):
        return _create_sqlite_error(error, error_code, OperationalError, "operational error")
    if isinstance(error, sqlite3.DataError):
        return _create_sqlite_error(error, error_code, DataError, "data error")

    return _create_sqlite_error(error, error_code, SQLSpecError, "database error")


def build_profile() -> "DriverParameterProfile":
    """Create the SQLite driver parameter profile."""

    return DriverParameterProfile(
        name="SQLite",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={
            bool: int,
            datetime: _TIME_TO_ISO,
            date: _TIME_TO_ISO,
            Decimal: _DECIMAL_TO_STRING,
            **build_uuid_coercions(),
        },
        default_dialect="sqlite",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the SQLite statement configuration with optional JSON codecs."""
    serializer = json_serializer or to_json
    deserializer = json_deserializer or from_json
    profile = driver_profile
    return build_statement_config_from_profile(
        profile,
        statement_overrides={"dialect": "sqlite", "enable_parameter_type_wrapping": False},
        json_serializer=serializer,
        json_deserializer=deserializer,
    )


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply SQLite driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    has_custom_serializer = "json_serializer" in features
    has_custom_deserializer = "json_deserializer" in features
    features.setdefault("enable_custom_adapters", False)
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)

    if json_serializer is not None and (has_custom_serializer or has_custom_deserializer):
        parameter_config = statement_config.parameter_config.with_json_serializers(
            json_serializer, deserializer=json_deserializer
        )
        statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def _target_rowid_eligibility(connection: Any, expression: Any, eligibility_cache: "dict[Any, bool]") -> "bool | None":
    """Return whether the INSERT target of ``expression`` is a rowid table, or None without a target."""
    target = _resolve_insert_target(expression)
    if target is None:
        return None
    supports_rowid = eligibility_cache.get(target)
    if supports_rowid is None:
        supports_rowid = _target_supports_rowid(connection, target)
        if len(eligibility_cache) >= _ROWID_ELIGIBILITY_CACHE_SIZE:
            eligibility_cache.clear()
        eligibility_cache[target] = supports_rowid
    return supports_rowid


def _close_cursor(cursor: Any) -> None:
    """Close a cursor, ignoring one that can no longer be closed."""
    try:
        cursor.close()
    except Exception:
        return


def _filter_connection_params(mapping: Mapping[str, Any]) -> dict[str, Any]:
    """Filter connection parameters for SQLite."""
    return {
        key: value
        for key, value in mapping.items()
        if key not in _EXCLUDED_CONNECTION_KEYS
        and (value is not None or key == "isolation_level")
        and (key != "autocommit" or SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT)
    }


def _normalize_metadata_row(row: Any) -> Any:
    if isinstance(row, dict):
        return tuple(row.values())
    return row


def _resolve_insert_target(expression: Any) -> "tuple[str | None, str] | None":
    """Return the schema and table an INSERT writes to, remembered per compiled expression.

    Compiled expressions are shared by every execution of a cached statement, so the target is
    derived once and looked up by identity afterwards.
    """
    cached = _INSERT_TARGET_CACHE.get(id(expression))
    if cached is not None and cached[0] is expression:
        return cached[1]
    target = _read_insert_target(expression)
    if len(_INSERT_TARGET_CACHE) >= _INSERT_TARGET_CACHE_SIZE:
        _INSERT_TARGET_CACHE.clear()
    _INSERT_TARGET_CACHE[id(expression)] = (expression, target)
    return target


def _read_insert_target(expression: Any) -> "tuple[str | None, str] | None":
    if not isinstance(expression, exp.Insert):
        return None
    target = expression.this
    if isinstance(target, exp.Schema):
        target = target.this
    if not isinstance(target, exp.Table) or target.catalog:
        return None
    table_name = target.name
    if not table_name:
        return None
    return target.db or None, table_name


def _target_supports_rowid(connection: Any, target: "tuple[str | None, str]") -> bool:
    target_schema, target_table = target
    try:
        table_cursor = connection.execute("PRAGMA table_list")
        try:
            table_rows = [_normalize_metadata_row(row) for row in table_cursor.fetchall()]
        finally:
            _close_cursor(table_cursor)
    except sqlite3.Error:
        return _target_supports_rowid_legacy(connection, target)

    candidates = [
        row
        for row in table_rows
        if len(row) >= SQLITE_TABLE_LIST_MIN_COLUMNS
        and isinstance(row[0], str)
        and isinstance(row[1], str)
        and row[1].casefold() == target_table.casefold()
        and row[2] == "table"
    ]
    if target_schema is not None:
        candidates = [row for row in candidates if row[0].casefold() == target_schema.casefold()]
        if not candidates:
            return _target_supports_rowid_legacy(connection, target)
        return len(candidates) == 1 and candidates[0][4] == 0
    if not candidates:
        return _target_supports_rowid_legacy(connection, target)

    schema_order = ["temp", "main"]
    if not any(row[0].casefold() in _DEFAULT_SCHEMAS for row in candidates):
        try:
            database_cursor = connection.execute("PRAGMA database_list")
            try:
                db_rows = [_normalize_metadata_row(row) for row in database_cursor.fetchall()]
                schema_order.extend(
                    row[1]
                    for row in db_rows
                    if len(row) >= SQLITE_DATABASE_LIST_MIN_COLUMNS and isinstance(row[1], str)
                )
            finally:
                _close_cursor(database_cursor)
        except sqlite3.Error:
            return False

    for schema_name in schema_order:
        for row in candidates:
            if row[0].casefold() == schema_name.casefold():
                return bool(row[4] == 0)
    return False


def _target_supports_rowid_legacy(connection: Any, target: "tuple[str | None, str]") -> bool:
    target_schema, target_table = target
    schema_order = [target_schema] if target_schema is not None else ["temp", "main"]
    if target_schema is None:
        try:
            database_cursor = connection.execute("PRAGMA database_list")
            try:
                db_rows = [_normalize_metadata_row(row) for row in database_cursor.fetchall()]
                schema_order.extend(
                    row[1]
                    for row in db_rows
                    if len(row) >= SQLITE_DATABASE_LIST_MIN_COLUMNS
                    and isinstance(row[1], str)
                    and row[1] not in {"main", "temp"}
                )
            finally:
                _close_cursor(database_cursor)
        except sqlite3.Error:
            return False

    for schema_name in schema_order:
        if schema_name is None:
            continue
        quoted_schema = quote_identifier(schema_name)
        schema_cursor = None
        schema_row = None
        try:
            schema_cursor = connection.execute(
                f"SELECT type FROM {quoted_schema}.sqlite_master WHERE name = ? COLLATE NOCASE", (target_table,)
            )
            fetched_schema_row = schema_cursor.fetchone()
            schema_row = _normalize_metadata_row(fetched_schema_row) if fetched_schema_row is not None else None
        except sqlite3.Error:
            pass
        finally:
            if schema_cursor is not None:
                _close_cursor(schema_cursor)
        if schema_row is None:
            continue
        if not schema_row or schema_row[0] != "table":
            return False
        qualified_target = f"{quoted_schema}.{quote_identifier(target_table)}"
        table_info_cursor = None
        try:
            table_info_cursor = connection.execute(
                f"PRAGMA {quoted_schema}.table_info({quote_identifier(target_table)})"
            )
            info_rows = [_normalize_metadata_row(row) for row in table_info_cursor.fetchall()]
            column_names = {
                row[1].casefold()
                for row in info_rows
                if len(row) >= SQLITE_TABLE_INFO_MIN_COLUMNS and isinstance(row[1], str)
            }
        except sqlite3.Error:
            return False
        finally:
            if table_info_cursor is not None:
                _close_cursor(table_info_cursor)
        hidden_alias = next((alias for alias in SQLITE_ROWID_ALIASES if alias not in column_names), None)
        if hidden_alias is None:
            return False
        probe_cursor = None
        try:
            probe_cursor = connection.execute(f"SELECT {hidden_alias} FROM {qualified_target} LIMIT 0")
        except sqlite3.Error:
            return False
        finally:
            if probe_cursor is not None:
                _close_cursor(probe_cursor)
        return True
    return False


def _map_constraint_exception(
    error: Any, error_code: "int | None", error_name: "str | None", primary_code: "int | None", error_msg: str
) -> "SQLSpecError | None":
    if error_code in (
        SQLITE_CONSTRAINT_UNIQUE_CODE,
        SQLITE_CONSTRAINT_PRIMARYKEY_CODE,
        SQLITE_CONSTRAINT_ROWID_CODE,
    ) or error_name in ("SQLITE_CONSTRAINT_UNIQUE", "SQLITE_CONSTRAINT_PRIMARYKEY", "SQLITE_CONSTRAINT_ROWID"):
        return _create_sqlite_error(error, error_code, UniqueViolationError, "unique constraint violation")
    if error_code == SQLITE_CONSTRAINT_FOREIGNKEY_CODE or error_name == "SQLITE_CONSTRAINT_FOREIGNKEY":
        return _create_sqlite_error(error, error_code, ForeignKeyViolationError, "foreign key constraint violation")
    if error_code == SQLITE_CONSTRAINT_NOTNULL_CODE or error_name == "SQLITE_CONSTRAINT_NOTNULL":
        return _create_sqlite_error(error, error_code, NotNullViolationError, "not-null constraint violation")
    if error_code == SQLITE_CONSTRAINT_CHECK_CODE or error_name == "SQLITE_CONSTRAINT_CHECK":
        return _create_sqlite_error(error, error_code, CheckViolationError, "check constraint violation")
    if error_code == SQLITE_CONSTRAINT_DATATYPE_CODE or error_name == "SQLITE_CONSTRAINT_DATATYPE":
        return _create_sqlite_error(error, error_code, DataError, "datatype constraint violation")

    if (
        not error_code
        or primary_code == SQLITE_CONSTRAINT_CODE
        or error_name == "SQLITE_CONSTRAINT"
        or isinstance(error, sqlite3.IntegrityError)
    ):
        code_for_msg = error_code or 0
        if "unique constraint" in error_msg or "primary key" in error_msg:
            return _create_sqlite_error(error, code_for_msg, UniqueViolationError, "unique constraint violation")
        if "foreign key constraint" in error_msg:
            return _create_sqlite_error(
                error, code_for_msg, ForeignKeyViolationError, "foreign key constraint violation"
            )
        if "not null constraint" in error_msg:
            return _create_sqlite_error(error, code_for_msg, NotNullViolationError, "not-null constraint violation")
        if "check constraint" in error_msg:
            return _create_sqlite_error(error, code_for_msg, CheckViolationError, "check constraint violation")
        if "cannot store" in error_msg:
            return _create_sqlite_error(error, code_for_msg, DataError, "datatype constraint violation")
        if (
            primary_code == SQLITE_CONSTRAINT_CODE
            or error_name == "SQLITE_CONSTRAINT"
            or isinstance(error, sqlite3.IntegrityError)
        ):
            return _create_sqlite_error(error, error_code, IntegrityError, "integrity constraint violation")
    return None


def _create_sqlite_error(
    error: Any, code: "int | None", error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a SQLSpec exception from a SQLite error.

    Args:
        error: The original SQLite exception
        code: SQLite extended error code
        error_class: The SQLSpec exception class to instantiate
        description: Human-readable description of the error type

    Returns:
        A new SQLSpec exception instance with the original as its cause
    """
    code_str = f"[code {code}]" if code else ""
    redacted = redact_connection_secrets(str(error))
    msg = f"SQLite {description} {code_str}: {redacted}" if code_str else f"SQLite {description}: {redacted}"
    exc = error_class(msg)
    exc.__cause__ = cast("BaseException", error)
    return exc


driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()
