"""AIOSQLite adapter compiled helpers."""

import contextlib
import re
import sys
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, TypeVar, cast
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

from sqlglot import exp

from sqlspec.adapters.aiosqlite._typing import aiosqlite_module as aiosqlite
from sqlspec.adapters.aiosqlite._typing import aiosqlite_sqlite_module as sqlite3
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
    with_cause,
)
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import quote_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_rowcount, has_sqlite_error, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from sqlspec.adapters.aiosqlite._typing import AiosqliteConnection
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.compiler import OperationType
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.statement import StatementConfig

_T = TypeVar("_T")

__all__ = (
    "JULIAN_EPOCH",
    "ROWID_SAFE_OPERATIONS",
    "SECONDS_PER_DAY",
    "SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT",
    "AiosqliteStreamSource",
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
    "execute_and_resolve_metadata",
    "execute_and_resolve_rowcount",
    "execute_cache_hit",
    "execute_fetchall_with_description",
    "execute_fetchall_with_metadata",
    "execute_many_cache_hit",
    "execute_many_on_worker_thread",
    "execute_raw_select_hit",
    "extension_pragma_statements",
    "format_identifier",
    "is_read_only_sqlite_config",
    "julian_to_datetime",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "normalize_lastrowid",
    "render_pragmas",
    "require_python_version",
    "resolve_lastrowid",
    "resolve_rowcount",
    "run_on_worker_thread",
)


_TIME_TO_ISO = time_iso_convert
_DECIMAL_TO_STRING = build_decimal_converter(mode="string")
_PRAGMA_NAME_PATTERN = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_PRAGMA_VALUE_PATTERN = re.compile(r"\A[A-Za-z0-9_.\-]+\Z")
_EXTENSION_PRAGMA_PROFILE = (
    "PRAGMA foreign_keys = ON",
    "PRAGMA cache_size = -64000",
    "PRAGMA mmap_size = 30000000",
    "PRAGMA journal_size_limit = 67108864",
)

JULIAN_EPOCH = 2440587.5
ROWID_SAFE_OPERATIONS: Final[frozenset[str]] = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})
SECONDS_PER_DAY = 86400.0
SQLITE_CONSTRAINT_UNIQUE_CODE = 2067
SQLITE_CONSTRAINT_PRIMARYKEY_CODE = 1555
SQLITE_CONSTRAINT_ROWID_CODE = 2579
SQLITE_CONSTRAINT_FOREIGNKEY_CODE = 787
SQLITE_CONSTRAINT_NOTNULL_CODE = 1299
SQLITE_CONSTRAINT_CHECK_CODE = 275
SQLITE_CONSTRAINT_DATATYPE_CODE = 3091
SQLITE_CONSTRAINT_CODE = 19
SQLITE_CANTOPEN_CODE = 14
SQLITE_IOERR_CODE = 10
SQLITE_CORRUPT_CODE = 11
SQLITE_MISMATCH_CODE = 20
SQLITE_BUSY_CODE = 5
SQLITE_LOCKED_CODE = 6
SQLITE_INTERRUPT_CODE = 9
SQLITE_PERM_CODE = 3
SQLITE_TOOBIG_CODE = 18
SQLITE_AUTH_CODE = 23
SQLITE_RANGE_CODE = 25
SQLITE_NOTADB_CODE = 26
SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT = sys.version_info >= (3, 12)
SQLITE_DATABASE_LIST_MIN_COLUMNS = 2
SQLITE_TABLE_LIST_MIN_COLUMNS = 5
SQLITE_TABLE_INFO_MIN_COLUMNS = 2
SQLITE_ROWID_ALIASES = ("rowid", "_rowid_", "oid")
_UNIX_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)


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


async def end_transaction(
    connection: "AiosqliteConnection | Any", *, commit: bool, supports_autocommit: "bool | None" = None
) -> None:
    """End an open transaction on an aiosqlite connection.

    Connection.commit and Connection.rollback are no-ops while the underlying
    sqlite3 connection runs in autocommit mode, so the statement is issued
    directly there.

    Args:
        connection: Connection whose transaction should end.
        commit: Whether to commit rather than roll back.
        supports_autocommit: Whether this runtime's sqlite3 exposes autocommit.
    """
    if supports_autocommit is None:
        supports_autocommit = SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT
    try:
        raw_conn = getattr(connection, "_conn", None)
    except (ValueError, sqlite3.ProgrammingError):
        return
    if isinstance(raw_conn, sqlite3.Connection) and callable(getattr(connection, "_execute", None)):
        conn_dict = getattr(connection, "__dict__", None)
        has_method_override = isinstance(conn_dict, dict) and (
            "commit" in conn_dict or "rollback" in conn_dict or "execute" in conn_dict
        )
        if not has_method_override:
            if commit:
                worker_queue = getattr(connection, "_tx", None)
                if worker_queue is not None and worker_queue.empty():
                    try:
                        if not raw_conn.in_transaction:
                            return
                    except (ValueError, sqlite3.ProgrammingError):
                        return
            await run_on_worker_thread(
                connection, _end_transaction_on_worker, raw_conn, commit=commit, supports_autocommit=supports_autocommit
            )
            return
        autocommit, in_transaction = await run_on_worker_thread(connection, _read_transaction_state_on_worker, raw_conn)
    else:
        try:
            autocommit = (
                getattr(raw_conn, "autocommit", False) is True or getattr(connection, "autocommit", False) is True
            )
            in_transaction = (
                bool(getattr(raw_conn, "in_transaction", False))
                if raw_conn is not None
                else bool(getattr(connection, "in_transaction", False))
            )
        except (ValueError, sqlite3.ProgrammingError):
            return
    if supports_autocommit and autocommit:
        if in_transaction:
            await connection.execute("COMMIT" if commit else "ROLLBACK")
        return
    if commit:
        await connection.commit()
    else:
        await connection.rollback()


async def run_on_worker_thread(
    connection: "AiosqliteConnection", function: "Callable[..., _T]", *args: Any, **kwargs: Any
) -> _T:
    """Execute a sqlite3 callable on the aiosqlite worker thread."""
    execute = cast("Callable[..., Awaitable[_T]]", connection._execute)
    return await execute(function, *args, **kwargs)


def execute_fetchall_with_metadata(
    connection: "AiosqliteConnection",
    sql: str,
    parameters: Any,
    operation_type: "OperationType",
    expression: Any,
    eligibility_cache: "dict[Any, bool]",
    cache_key: "str | None" = None,
) -> "tuple[list[Any], Any, int, int | None]":
    """Execute a query and return rows plus execution metadata on the worker thread."""
    raw_connection = connection._conn
    cursor = cast("Any", raw_connection.execute(sql, normalize_execute_parameters(parameters)))
    try:
        fetched_data = cursor.fetchall()
        rowcount = cursor.rowcount if isinstance(cursor.rowcount, int) and cursor.rowcount > 0 else 0
        effective_rowcount = rowcount or (len(fetched_data) if operation_type == "INSERT" else 0)
        last_inserted_id = resolve_lastrowid(
            raw_connection, cursor, operation_type, effective_rowcount, expression, eligibility_cache, cache_key
        )
        return fetched_data, cursor.description, rowcount, last_inserted_id
    finally:
        _close_cursor(cursor)


def execute_and_resolve_metadata(
    connection: "AiosqliteConnection",
    sql: str,
    parameters: Any,
    operation_type: "OperationType",
    expression: Any,
    eligibility_cache: "dict[Any, bool]",
    cache_key: "str | None" = None,
) -> "tuple[int, int | None]":
    """Execute a statement and resolve rowcount and lastrowid on the worker thread."""
    raw_connection = connection._conn
    cursor = raw_connection.execute(sql, normalize_execute_parameters(parameters))
    try:
        rowcount = (
            cursor.rowcount if has_rowcount(cursor) and isinstance(cursor.rowcount, int) and cursor.rowcount > 0 else 0
        )
        return rowcount, resolve_lastrowid(
            raw_connection, cursor, operation_type, rowcount, expression, eligibility_cache, cache_key
        )
    finally:
        _close_cursor(cursor)


def execute_many_on_worker_thread(connection: "AiosqliteConnection", sql: str, parameters: Any) -> int:
    """Execute SQL with multiple parameter sets on the worker thread."""
    raw_connection = connection._conn
    cursor = raw_connection.cursor()
    try:
        cursor.executemany(sql, normalize_execute_many_parameters(parameters))
        return (
            cursor.rowcount if has_rowcount(cursor) and isinstance(cursor.rowcount, int) and cursor.rowcount > 0 else 0
        )
    finally:
        _close_cursor(cursor)


def execute_fetchall_with_description(
    connection: "AiosqliteConnection", sql: str, parameters: Any
) -> "tuple[list[Any], Any]":
    """Execute a query and return raw rows plus description on the worker thread."""
    fetched_data, description, _rowcount, _last_inserted_id = execute_fetchall_with_metadata(
        connection, sql, parameters, "SELECT", None, {}
    )
    return fetched_data, description


def execute_and_resolve_rowcount(connection: "AiosqliteConnection", sql: str, parameters: Any) -> int:
    """Execute a statement and resolve rowcount on the worker thread."""
    rowcount, _last_inserted_id = execute_and_resolve_metadata(connection, sql, parameters, "COMMAND", None, {})
    return rowcount


async def execute_cache_hit(
    connection: "AiosqliteConnection",
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
) -> "SQLResult":
    """Execute a cached statement on the aiosqlite worker thread and build its result.

    Args:
        connection: aiosqlite connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.

    Returns:
        The statement result.

    Raises:
        SQLSpecError: Mapped from any SQLite error the statement raises.
    """
    operation_type = cached.operation_type
    if operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    try:
        if not cached.operation_profile.returns_rows:
            affected_rows, dml_last_inserted_id = await run_on_worker_thread(
                connection,
                execute_and_resolve_metadata,
                connection,
                cached.compiled_sql,
                params,
                operation_type,
                cached.processed_state.parsed_expression,
                rowid_target_cache,
                cached.compiled_sql,
            )
            return DMLResult(operation_type, affected_rows, dml_last_inserted_id)
        fetched_data, description, _affected_rows, last_inserted_id = await run_on_worker_thread(
            connection,
            execute_fetchall_with_metadata,
            connection,
            cached.compiled_sql,
            params,
            operation_type,
            cached.processed_state.parsed_expression,
            rowid_target_cache,
            cached.compiled_sql,
        )
    except (aiosqlite.Error, sqlite3.Error) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    data, column_names, row_count = collect_rows(fetched_data, description)
    return SQLResult.create_cached_select(
        sql,
        statement_config,
        cached.processed_state,
        cached.compiled_sql,
        params,
        data,
        column_names,
        row_count,
        resolve_row_format(data),
        last_inserted_id,
    )


def _execute_raw_select_on_worker(
    connection: "AiosqliteConnection", sql: str, parameters: Any
) -> "tuple[list[Any], Any]":
    """Execute a row-returning query on the worker thread without lastrowid lookup."""
    raw_connection = connection._conn
    cursor = cast("Any", raw_connection.execute(sql, normalize_execute_parameters(parameters)))
    try:
        return cursor.fetchall(), cursor.description
    finally:
        _close_cursor(cursor)


async def execute_raw_select_hit(
    connection: "AiosqliteConnection",
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on the aiosqlite worker thread and return raw rows.

    Args:
        connection: aiosqlite connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when the statement
        does not return rows.

    Raises:
        SQLSpecError: Mapped from any SQLite error the statement raises.
    """
    _ = (sql, statement_config)
    if not cached.operation_profile.returns_rows:
        return None
    if cached.operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    try:
        fetched_data, description = await run_on_worker_thread(
            connection, _execute_raw_select_on_worker, connection, cached.compiled_sql, params
        )
    except (aiosqlite.Error, sqlite3.Error) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    data, column_names, _row_count = collect_rows(fetched_data, description)
    return data, column_names, resolve_row_format(data)


async def execute_many_cache_hit(
    connection: "AiosqliteConnection",
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    rowid_target_cache: "dict[Any, bool]",
) -> "SQLResult | None":
    """Execute a cached batch statement directly on the aiosqlite worker thread.

    Args:
        connection: aiosqlite connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        rowid_target_cache: Driver-local rowid eligibility cache, cleared when the statement can change schema.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any SQLite error the statement raises.
    """
    _ = (sql, statement_config)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    if cached.operation_type not in ROWID_SAFE_OPERATIONS:
        rowid_target_cache.clear()
    try:
        affected_rows = await run_on_worker_thread(
            connection, execute_many_on_worker_thread, connection, cached.compiled_sql, parameter_sets
        )
    except (aiosqlite.Error, sqlite3.Error) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    return DMLResult(cached.operation_type, affected_rows)


def normalize_lastrowid(cursor: Any, operation_type: "OperationType", rowcount: int) -> "int | None":
    """Return aiosqlite lastrowid for a successful INSERT.

    Args:
        cursor: Aiosqlite cursor with optional lastrowid metadata.
        operation_type: Compiled statement operation type.
        rowcount: Normalized affected-row count.

    Returns:
        Integer lastrowid (excluding ``bool``), or None for non-INSERT or unsuccessful operations.
    """
    if operation_type != "INSERT" or rowcount <= 0:
        return None
    lastrowid = getattr(cursor, "lastrowid", None)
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
        connection: Raw SQLite connection used for schema metadata.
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
    """Collect aiosqlite result rows as raw tuples.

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
    """Resolve rowcount from an aiosqlite cursor.

    Args:
        cursor: Aiosqlite cursor with optional rowcount metadata.

    Returns:
        Positive rowcount value or 0 when unknown.
    """
    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and rowcount > 0:
        return rowcount
    return 0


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


class AiosqliteStreamSource:
    """Compiled async chunk source streaming dict rows from an aiosqlite cursor via ``fetchmany``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor", "_driver", "_parameters", "_sql")

    def __init__(self, driver: Any, sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor: Any = None
        self._column_names: list[str] | None = None

    async def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        await self._driver._run_with_exception_handler(handler, self._start)
        self._driver._check_pending_exception(handler)

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        handler = self._driver.handle_database_exceptions()
        rows = await self._driver._run_with_exception_handler(handler, self._cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        if isinstance(rows[0], dict):
            return [dict(row) for row in rows]
        if self._column_names is None:
            self._column_names = [description[0] for description in self._cursor.description]
        return rows_to_dicts(rows, self._column_names)

    async def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        if cursor is not None:
            with contextlib.suppress(Exception):
                await cursor.close()

    async def _start(self) -> None:
        cursor = await self._driver.connection.cursor()
        cursor.arraysize = self._chunk_size
        self._cursor = cursor
        await cursor.execute(self._sql, normalize_execute_parameters(self._parameters))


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
_INSERT_TARGET_CACHE: "dict[int, tuple[Any, tuple[str | None, str] | None]]" = {}
_EXCLUDED_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "query_only",
    "enable_foreign_keys",
    "enable_optimizations",
    "pool_size",
    "min_size",
    "connect_timeout",
    "idle_timeout",
    "operation_timeout",
    "health_check_interval",
    "extra",
    "pool_min_size",
    "pool_max_size",
    "pool_timeout",
    "pool_recycle_seconds",
    "db",
    "path",
    "file",
})


def is_read_only_sqlite_config(connection_config: Mapping[str, Any]) -> bool:
    """Return whether a configuration requests SQLite read-only enforcement."""
    if connection_config.get("query_only"):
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


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build connection configuration for pool creation.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Dictionary with connection parameters.
    """
    connection_parameters = _filter_connection_params(connection_config)
    if "database" not in connection_parameters:
        database = (
            connection_config.get("database")
            or connection_config.get("db")
            or connection_config.get("path")
            or connection_config.get("file")
        )
        if database is not None:
            connection_parameters["database"] = database
    extra = connection_config.get("extra")
    if type(extra) is dict or isinstance(extra, Mapping):
        connection_parameters.update(_filter_connection_params(extra))
    return connection_parameters


def create_mapped_exception(error: BaseException, *, logger: Any | None = None) -> SQLSpecError:
    """Map aiosqlite exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __aexit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Args:
        error: The aiosqlite exception to map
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
        return _create_aiosqlite_error(error, error_code, ReadOnlyTransactionError, "read-only database")

    constraint_error = _map_constraint_exception(error, error_code, error_name, primary_code, error_msg)
    if constraint_error is not None:
        return constraint_error

    if primary_code == SQLITE_BUSY_CODE or (isinstance(error_name, str) and error_name.startswith("SQLITE_BUSY")):
        return _create_aiosqlite_error(error, error_code, DeadlockError, "database busy")
    if primary_code == SQLITE_LOCKED_CODE or (isinstance(error_name, str) and error_name.startswith("SQLITE_LOCKED")):
        return _create_aiosqlite_error(error, error_code, DeadlockError, "database locked")
    if error_code is None and (
        "database is locked" in error_msg
        or "database table is locked" in error_msg
        or "database locked" in error_msg
        or "database is busy" in error_msg
        or "database busy" in error_msg
    ):
        return _create_aiosqlite_error(error, 0, DeadlockError, "database locked")

    if primary_code == SQLITE_INTERRUPT_CODE or error_name == "SQLITE_INTERRUPT":
        return _create_aiosqlite_error(error, error_code, OperationCancelledError, "query interrupted")
    if error_code is None and "interrupted" in error_msg:
        return _create_aiosqlite_error(error, 0, OperationCancelledError, "query interrupted")

    if primary_code == SQLITE_PERM_CODE or error_name == "SQLITE_PERM":
        return _create_aiosqlite_error(error, error_code, PermissionDeniedError, "permission denied")
    if error_code is None and "permission denied" in error_msg:
        return _create_aiosqlite_error(error, 0, PermissionDeniedError, "permission denied")

    if primary_code == SQLITE_AUTH_CODE or error_name == "SQLITE_AUTH":
        return _create_aiosqlite_error(error, error_code, PermissionDeniedError, "authorization denied")
    if primary_code in (SQLITE_RANGE_CODE, SQLITE_TOOBIG_CODE) or error_name in ("SQLITE_RANGE", "SQLITE_TOOBIG"):
        return _create_aiosqlite_error(error, error_code, DataError, "data range or size exceeded")
    if primary_code in (SQLITE_CANTOPEN_CODE, SQLITE_NOTADB_CODE) or (
        isinstance(error_name, str) and error_name.startswith(("SQLITE_CANTOPEN", "SQLITE_NOTADB"))
    ):
        return _create_aiosqlite_error(error, error_code, DatabaseConnectionError, "connection error")
    if primary_code in (SQLITE_IOERR_CODE, SQLITE_CORRUPT_CODE) or (
        isinstance(error_name, str) and error_name.startswith(("SQLITE_IOERR", "SQLITE_CORRUPT"))
    ):
        return _create_aiosqlite_error(error, error_code, OperationalError, "operational error")
    if primary_code == SQLITE_MISMATCH_CODE or error_name == "SQLITE_MISMATCH":
        return _create_aiosqlite_error(error, error_code, DataError, "data error")
    if "syntax" in error_msg:
        return _create_aiosqlite_error(error, error_code, SQLParsingError, "SQL syntax error")
    if isinstance(error, sqlite3.ProgrammingError):
        return _create_aiosqlite_error(error, error_code, DataError, "programming error")
    if isinstance(error, sqlite3.InterfaceError):
        return _create_aiosqlite_error(error, error_code, OperationalError, "interface error")
    if primary_code == 1 or isinstance(error, sqlite3.OperationalError):
        return _create_aiosqlite_error(error, error_code, OperationalError, "operational error")
    if isinstance(error, sqlite3.DataError):
        return _create_aiosqlite_error(error, error_code, DataError, "data error")
    return _create_aiosqlite_error(error, error_code, SQLSpecError, "database error")


def build_profile() -> "DriverParameterProfile":
    """Create the AIOSQLite driver parameter profile."""

    return DriverParameterProfile(
        name="AIOSQLite",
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
    """Construct the AIOSQLite statement configuration with optional JSON codecs."""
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
    """Apply AIOSQLite driver feature defaults to statement config."""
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


async def apply_extension_pragmas(connection: Any, statements: "tuple[str, ...]") -> None:
    for statement in statements:
        cursor = await connection.execute(statement)
        if cursor is not None and callable(getattr(cursor, "close", None)):
            with contextlib.suppress(Exception):
                await cursor.close()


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


def _filter_connection_params(mapping: Mapping[str, Any]) -> dict[str, Any]:
    """Filter connection parameters to only those accepted by SQLite/aiosqlite."""
    return {
        key: value
        for key, value in mapping.items()
        if key not in _EXCLUDED_CONNECTION_KEYS
        and (value is not None or key == "isolation_level")
        and (key != "autocommit" or SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT)
    }


driver_profile = build_profile()

default_statement_config = build_statement_config()


def _close_cursor(cursor: Any) -> None:
    """Close a cursor, ignoring one that can no longer be closed."""
    try:
        cursor.close()
    except Exception:
        return


def _end_transaction_on_worker(raw_conn: Any, *, commit: bool, supports_autocommit: bool) -> None:
    """End an open transaction on a sqlite3 connection on the worker thread."""
    try:
        in_transaction = bool(getattr(raw_conn, "in_transaction", False))
    except (ValueError, sqlite3.ProgrammingError):
        return
    if not in_transaction:
        return
    if supports_autocommit and getattr(raw_conn, "autocommit", False) is True:
        cursor = raw_conn.execute("COMMIT" if commit else "ROLLBACK")
        _close_cursor(cursor)
        return
    if commit:
        raw_conn.commit()
    else:
        raw_conn.rollback()


def _read_transaction_state_on_worker(raw_conn: Any) -> "tuple[bool, bool]":
    """Read sqlite3 autocommit and in_transaction state on the worker thread."""
    try:
        return getattr(raw_conn, "autocommit", False) is True, bool(getattr(raw_conn, "in_transaction", False))
    except (ValueError, sqlite3.ProgrammingError):
        return False, False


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
    if not any(row[0].casefold() in {"temp", "main"} for row in candidates):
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
        return _create_aiosqlite_error(error, error_code, UniqueViolationError, "unique constraint violation")
    if error_code == SQLITE_CONSTRAINT_FOREIGNKEY_CODE or error_name == "SQLITE_CONSTRAINT_FOREIGNKEY":
        return _create_aiosqlite_error(error, error_code, ForeignKeyViolationError, "foreign key constraint violation")
    if error_code == SQLITE_CONSTRAINT_NOTNULL_CODE or error_name == "SQLITE_CONSTRAINT_NOTNULL":
        return _create_aiosqlite_error(error, error_code, NotNullViolationError, "not-null constraint violation")
    if error_code == SQLITE_CONSTRAINT_CHECK_CODE or error_name == "SQLITE_CONSTRAINT_CHECK":
        return _create_aiosqlite_error(error, error_code, CheckViolationError, "check constraint violation")
    if error_code == SQLITE_CONSTRAINT_DATATYPE_CODE or error_name == "SQLITE_CONSTRAINT_DATATYPE":
        return _create_aiosqlite_error(error, error_code, DataError, "datatype constraint violation")

    if (
        not error_code
        or primary_code == SQLITE_CONSTRAINT_CODE
        or error_name == "SQLITE_CONSTRAINT"
        or isinstance(error, sqlite3.IntegrityError)
    ):
        code_for_msg = error_code or 0
        if "unique constraint" in error_msg or "primary key" in error_msg:
            return _create_aiosqlite_error(error, code_for_msg, UniqueViolationError, "unique constraint violation")
        if "foreign key constraint" in error_msg:
            return _create_aiosqlite_error(
                error, code_for_msg, ForeignKeyViolationError, "foreign key constraint violation"
            )
        if "not null constraint" in error_msg:
            return _create_aiosqlite_error(error, code_for_msg, NotNullViolationError, "not-null constraint violation")
        if "check constraint" in error_msg:
            return _create_aiosqlite_error(error, code_for_msg, CheckViolationError, "check constraint violation")
        if "cannot store" in error_msg:
            return _create_aiosqlite_error(error, code_for_msg, DataError, "datatype constraint violation")
        if (
            primary_code == SQLITE_CONSTRAINT_CODE
            or error_name == "SQLITE_CONSTRAINT"
            or isinstance(error, sqlite3.IntegrityError)
        ):
            return _create_aiosqlite_error(error, error_code, IntegrityError, "integrity constraint violation")
    return None


def _create_aiosqlite_error(
    error: Any, code: "int | None", error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a SQLSpec exception from an aiosqlite error.

    Args:
        error: The original aiosqlite exception
        code: SQLite extended error code
        error_class: The SQLSpec exception class to instantiate
        description: Human-readable description of the error type

    Returns:
        A new SQLSpec exception instance with the original as its cause
    """
    code_str = f"[code {code}]" if code else ""
    msg = f"AIOSQLite {description} {code_str}: {error}" if code_str else f"AIOSQLite {description}: {error}"
    exc = error_class(msg)
    exc.__cause__ = cast("BaseException", error)
    return exc
