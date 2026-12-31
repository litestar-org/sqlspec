"""Pure-Python pg8000 adapter core helpers."""

import contextlib
import datetime as dt
import math
import posixpath
import secrets
import ssl
import sys
from collections.abc import Mapping, Sized
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, final
from urllib.parse import parse_qsl, unquote, urlsplit

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import (
    PG8000_DRIVER_ERRORS,
    Pg8000DataError,
    Pg8000Error,
    Pg8000IntegrityError,
    Pg8000InterfaceError,
    Pg8000OperationalError,
    Pg8000ProgrammingError,
    pg8000_dbapi,
)
from sqlspec.adapters.pg8000.type_converter import resolve_column_types
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import (
    build_json_list_converter,
    build_json_tuple_converter,
    build_uuid_coercions,
    hash_callable,
)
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
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
    _classify_timeout_or_cancellation,
    map_sqlstate_to_exception,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.typing import PGVECTOR_INSTALLED
from sqlspec.utils._config_aliases import parse_bool_option
from sqlspec.utils.config_tools import normalize_connection_config
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.type_guards import has_rowcount, resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._types import ParameterStyleConfig
    from sqlspec.core.parameters._validator import ParameterValidator
    from sqlspec.core.statement import StatementConfig

__all__ = (
    "DEFAULT_CONNECTOR_RETRY_COUNT",
    "DEFAULT_CONNECTOR_RETRY_DELAY",
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
    "Pg8000StreamSource",
    "apply_driver_features",
    "build_connection_config",
    "build_postgres_storage_params_sql",
    "build_profile",
    "build_statement_config",
    "calculate_connector_backoff_seconds",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "escape_literal_percent",
    "execute_cache_hit",
    "execute_with_optional_parameters",
    "extract_error_response",
    "is_transient_connector_error",
    "merge_derive_overrides",
    "parse_pg8000_dsn",
    "parse_pg8000_replica_shorthand",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "source_uses_pyformat",
)

DEFAULT_CONNECTOR_RETRY_COUNT: Final[int] = 3
DEFAULT_CONNECTOR_RETRY_DELAY: Final[float] = 0.5
DEFAULT_CONNECTOR_RETRY_MAX_DELAY: Final[float] = 5.0

_SYSTEM_RANDOM: Final[secrets.SystemRandom] = secrets.SystemRandom()
_MAX_CONNECTOR_ERROR_DEPTH: Final[int] = 8
_ALLOWED_DSN_SCHEMES: Final[frozenset[str]] = frozenset({"postgresql", "postgres", "postgresql+pg8000"})
_DSN_KEYS: Final[tuple[str, ...]] = ("dsn", "url", "connection_string")
_ALLOWED_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "dsn",
    "url",
    "connection_string",
    "user",
    "username",
    "password",
    "host",
    "port",
    "database",
    "dbname",
    "db",
    "unix_sock",
    "ssl_context",
    "timeout",
    "tcp_keepalive",
    "application_name",
    "replication",
    "startup_params",
    "sock",
    "source_address",
    "autocommit",
    "auth_token_provider",
    "connection_creator",
    "extra",
    "pool_recycle_seconds",
    "health_check_interval",
    "max_size",
    "acquire_timeout",
})
_ENDPOINT_IDENTITY_KEYS: Final[tuple[str, ...]] = (
    "dsn",
    "url",
    "connection_string",
    "host",
    "port",
    "user",
    "username",
    "password",
    "database",
    "dbname",
    "db",
    "unix_sock",
    "sock",
)
_CONNECTION_ALIASES: Final[dict[str, tuple[str, ...]]] = {"user": ("username",), "database": ("dbname", "db")}
_UNSUPPORTED_LIBPQ_QUERY_KEYS: Final[frozenset[str]] = frozenset({
    "channel_binding",
    "gssdelegation",
    "gssencmode",
    "gsslib",
    "hostaddr",
    "keepalives",
    "keepalives_count",
    "keepalives_idle",
    "keepalives_interval",
    "krbsrvname",
    "load_balance_hosts",
    "passfile",
    "require_auth",
    "requirepeer",
    "service",
    "servicefile",
    "ssl_max_protocol_version",
    "ssl_min_protocol_version",
    "sslcompression",
    "sslcrl",
    "sslcrldir",
    "sslnegotiation",
    "sslsni",
    "target_session_attrs",
    "tcp_user_timeout",
})
_SSL_QUERY_KEYS: Final[frozenset[str]] = frozenset({
    "ssl",
    "sslcert",
    "sslkey",
    "sslmode",
    "sslpassword",
    "sslrootcert",
})
_UNSET_SSL: Final[object] = object()
_MAX_PORT: Final[int] = 65535
_EXACT_SQLSTATE_MAPPINGS: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "23505": (UniqueViolationError, "unique constraint violation"),
    "23503": (ForeignKeyViolationError, "foreign key constraint violation"),
    "23502": (NotNullViolationError, "not-null constraint violation"),
    "23514": (CheckViolationError, "check constraint violation"),
    "40001": (SerializationConflictError, "serialization failure"),
    "40P01": (DeadlockError, "deadlock detected"),
    "42601": (SQLParsingError, "SQL syntax error"),
    "42501": (PermissionDeniedError, "insufficient privilege"),
    "25006": (ReadOnlyTransactionError, "read-only transaction"),
    "55P03": (QueryTimeoutError, "lock timeout"),
    "57P01": (ConnectionTimeoutError, "admin shutdown"),
    "57P03": (ConnectionTimeoutError, "cannot connect now"),
}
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
_ALLOYDB_EXCEPTION_MODULES: Final[tuple[str, ...]] = (
    "google.cloud.alloydb.connector.exceptions",
    "google.cloud.alloydbconnector.exceptions",
)
_PERMANENT_ALLOYDB_ERROR_NAMES: Final[tuple[str, ...]] = ("ClosedConnectorError", "IPTypeNotFoundError")
_VALID_POOLER_MODES: Final[frozenset[str]] = frozenset({"session", "transaction", "statement", "auto"})
_JSON_CAST_TYPES: Final[frozenset[str]] = frozenset({"JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"})
_SQL_OUTSIDE: Final[int] = 0
_SQL_INSIDE_SQ: Final[int] = 1
_SQL_INSIDE_QI: Final[int] = 2
_SQL_INSIDE_ES: Final[int] = 3
_SQL_INSIDE_CO: Final[int] = 4
_SQL_INSIDE_DQ: Final[int] = 5
_SQL_INSIDE_BQ: Final[int] = 6


@mypyc_attr(allow_interpreted_subclasses=False)
class Pg8000StreamSource:
    """Chunk source streaming dict rows from a pg8000 DB-API cursor."""

    __slots__ = (
        "_chunk_size",
        "_column_names",
        "_column_types_resolver",
        "_connection",
        "_cursor",
        "_driver",
        "_parameters",
        "_sql",
        "column_types",
    )

    def __init__(
        self,
        driver: Any,
        sql: str,
        parameters: Any,
        chunk_size: int,
        *,
        column_types_resolver: "Callable[[Any], dict[str, str] | None] | None" = None,
    ) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._connection: Any = None
        self._cursor: Any = None
        self._column_names: list[str] | None = None
        self._column_types_resolver = column_types_resolver
        self.column_types: dict[str, str] | None = None

    def start(self) -> None:
        """Open a cursor on the driver connection and execute the streaming query."""
        handler = self._driver.handle_database_exceptions()
        self._driver._run_with_exception_handler(handler, self._start)
        self._driver._check_pending_exception(handler)

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        """Fetch the next chunk of rows as dictionaries."""
        if self._cursor is None:
            return []
        handler = self._driver.handle_database_exceptions()
        rows = self._driver._run_with_exception_handler(handler, self._cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        if self._column_names is None:
            self._column_names = _extract_column_names(self._cursor.description)
        row_list = rows if isinstance(rows, list) else list(rows)
        return rows_to_dicts(row_list, self._column_names)

    def close(self, error: bool = False) -> None:
        """Close the streaming cursor idempotently while the session still owns the connection."""
        _ = error
        cursor = self._cursor
        self._cursor = None
        owned = self._driver.connection is self._connection
        self._connection = None
        if not owned:
            return
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()

    def _start(self) -> None:
        self._connection = self._driver.connection
        cursor = self._connection.cursor()
        try:
            execute_with_optional_parameters(cursor, self._sql, self._parameters)
            self._cursor = cursor
            description = cursor.description
            if description:
                self._column_names = _extract_column_names(description)
            if self._column_types_resolver is not None:
                self.column_types = self._column_types_resolver(description)
        except BaseException:
            self._cursor = None
            self._connection = None
            with contextlib.suppress(Exception):
                cursor.close()
            raise


def build_postgres_storage_params_sql(
    settings: "dict[str, object] | Mapping[str, object] | None",
    *,
    include_autovacuum: bool = False,
    default_fillfactor: int | None = None,
    default_vacuum_scale: float | None = None,
    default_analyze_scale: float | None = None,
    section: str = "storage",
) -> str:
    """Format a PostgreSQL ``WITH (...)`` table storage parameters clause.

    Args:
        settings: Extension configuration mapping containing optional storage keys.
        include_autovacuum: When ``True``, also validate and include autovacuum scale factors.
        default_fillfactor: Optional fallback fillfactor when omitted from ``settings``.
        default_vacuum_scale: Optional fallback ``autovacuum_vacuum_scale_factor``.
        default_analyze_scale: Optional fallback ``autovacuum_analyze_scale_factor``.
        section: Configuration section name included in validation error messages.

    Returns:
        Formatted `` WITH (...)`` clause, or an empty string when no parameters apply.

    Raises:
        ValueError: If ``fillfactor`` is not an integer in ``10..100`` or an autovacuum
            scale factor is not a number in ``0..1``.
    """
    options: list[str] = []
    config_dict = dict(settings) if settings else {}
    fillfactor = config_dict.get("fillfactor", default_fillfactor)
    if fillfactor is not None:
        if not isinstance(fillfactor, int) or isinstance(fillfactor, bool) or fillfactor not in range(10, 101):
            msg = f"extension_config['{section}']['fillfactor'] must be an integer from 10 to 100"
            raise ValueError(msg)
        options.append(f"fillfactor = {fillfactor}")
    if include_autovacuum:
        scales = (
            ("autovacuum_vacuum_scale_factor", default_vacuum_scale),
            ("autovacuum_analyze_scale_factor", default_analyze_scale),
        )
        for key, default_val in scales:
            value = config_dict.get(key, default_val)
            if value is not None:
                if not isinstance(value, (int, float)) or isinstance(value, bool) or not 0 <= float(value) <= 1:
                    msg = f"extension_config['{section}']['{key}'] must be a number from 0 to 1"
                    raise ValueError(msg)
                options.append(f"{key} = {float(value):g}")
    return f" WITH ({', '.join(options)})" if options else ""


def build_profile() -> "DriverParameterProfile":
    """Create the pg8000 driver parameter profile."""
    return DriverParameterProfile(
        name="pg8000",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON, ParameterStyle.POSITIONAL_PYFORMAT},
        default_execution_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_styles={ParameterStyle.POSITIONAL_PYFORMAT},
        has_native_list_expansion=True,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=_custom_type_coercions(),
        default_dialect="postgres",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the pg8000 statement configuration with optional JSON codecs."""
    serializer = json_serializer or to_json
    deserializer = json_deserializer or from_json
    base_config = build_statement_config_from_profile(
        driver_profile, json_serializer=serializer, json_deserializer=deserializer
    )
    return base_config.replace(parameter_config=_parameter_config(base_config.parameter_config, serializer))


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply pg8000 driver feature defaults and JSON codecs to statement config.

    Args:
        statement_config: Base statement configuration to update.
        driver_features: Optional feature flag mapping supplied by the caller.

    Returns:
        Tuple of updated ``StatementConfig`` and normalized feature dictionary.

    Raises:
        ImproperConfigurationError: If ``pooler_mode`` is not a supported mode.
    """
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    serializer = features.get("json_serializer") or to_json
    deserializer = features.get("json_deserializer") or from_json
    features["json_serializer"] = serializer
    features["json_deserializer"] = deserializer
    features.setdefault("enable_pgvector", PGVECTOR_INSTALLED)
    features.setdefault("enable_paradedb", True)
    features.setdefault("enable_pg_textsearch", True)
    features.setdefault("reset_session_on_release", False)
    features.setdefault("direct_dsn", None)
    features.setdefault("enable_cloud_sql", False)
    features.setdefault("cloud_sql_enable_iam_auth", False)
    features.setdefault("cloud_sql_ip_type", "PRIVATE")
    features.setdefault("enable_alloydb", False)
    features.setdefault("enable_alloydb_iam_auth", False)
    features.setdefault("enable_alloydb_columnar", False)
    features.setdefault("alloydb_ip_type", "PRIVATE")
    features.setdefault("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)
    features.setdefault("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY)
    features.setdefault("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)

    raw_pooler_mode = features.get("pooler_mode")
    if raw_pooler_mode is None:
        features["pooler_mode"] = "session"
    else:
        normalized_mode = str(raw_pooler_mode).lower()
        if normalized_mode not in _VALID_POOLER_MODES:
            msg = (
                f"Invalid pooler_mode: {raw_pooler_mode!r}. Expected 'session', 'transaction', 'statement', or 'auto'."
            )
            raise ImproperConfigurationError(msg)
        features["pooler_mode"] = "session" if normalized_mode == "auto" else normalized_mode

    base_config = build_statement_config_from_profile(
        driver_profile, json_serializer=serializer, json_deserializer=deserializer
    )
    parameter_config = _parameter_config(base_config.parameter_config, serializer)
    statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def source_uses_pyformat(raw_sql: str, validator: "ParameterValidator") -> bool:
    """Return whether raw SQL text contains ``%s`` or ``%(name)s`` placeholders.

    Args:
        raw_sql: SQL text as written by the caller.
        validator: Parameter validator used to scan placeholders.

    Returns:
        ``True`` when the text contains a pyformat placeholder outside literals and comments.
    """
    if "%s" not in raw_sql and "%S" not in raw_sql and "%(" not in raw_sql:
        return False
    return any(
        info.style in {ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT}
        for info in validator.extract_parameters(raw_sql, dialect="postgres")
    )


def escape_literal_percent(
    sql: str,
    parameters: Any,
    validator: "ParameterValidator",
    *,
    preserve_percent_escapes: bool = False,
    force: bool = False,
) -> str:
    """Escape literal percent characters in unquoted SQL outside literals and comments.

    Matches ``pg8000.dbapi.convert_paramstyle("format", ...)`` lexical states so
    percent signs inside single-quoted strings, ``E'...'`` escaped strings,
    dollar-quoted strings, double-quoted identifiers, line comments, and nested
    block comments remain untouched while bare ``%`` tokens outside quotes and
    comments are doubled to ``%%``.

    Args:
        sql: Compiled SQL text using ``%s`` placeholders.
        parameters: Prepared parameters payload; no escaping happens without parameters
            unless ``force`` is ``True``.
        validator: Parameter validator used to locate ``%s`` placeholders.
        preserve_percent_escapes: Keep existing ``%%`` escapes unchanged when caller SQL
            already used pyformat placeholders and escaped literal percents itself.
        force: Escape literal percent tokens even when ``parameters`` is empty, used
            for stream-based ``COPY`` calls where pg8000 still parses format tokens.

    Returns:
        SQL text with unquoted literal percent characters escaped to ``%%``.
    """
    if (not parameters and not force) or "%" not in sql:
        return sql
    keep = {info.position for info in validator.extract_parameters(sql, dialect="postgres")}
    segments: list[str] = []
    copied = 0
    state = _SQL_OUTSIDE
    in_quote_escape = False
    in_param_escape = False
    dq_tags: list[str] = []
    dq_tag: str | None = None
    bq_depth = 0
    prev_c: str | None = None
    length = len(sql)
    supports_block_comments = _SUPPORTS_BLOCK_COMMENTS
    supports_tagged_dollar = _SUPPORTS_TAGGED_DOLLAR

    for index, char in enumerate(sql):
        next_c = sql[index + 1] if index + 1 < length else None

        if state == _SQL_OUTSIDE:
            if char == "%":
                if in_param_escape:
                    in_param_escape = False
                elif preserve_percent_escapes and next_c == "%":
                    in_param_escape = True
                elif index not in keep:
                    segments.append(sql[copied:index])
                    segments.append("%%")
                    copied = index + 1
            else:
                state = _enter_sql_state(
                    char,
                    prev_c,
                    supports_block_comments=supports_block_comments,
                    supports_tagged_dollar=supports_tagged_dollar,
                )
                if state == _SQL_INSIDE_BQ:
                    bq_depth = 1
                elif state == _SQL_INSIDE_DQ:
                    dq_tags = []
                    dq_tag = "" if supports_tagged_dollar else None
        elif state == _SQL_INSIDE_SQ:
            state, in_quote_escape = _advance_single_quote(char, next_c, in_quote_escape)
        elif state == _SQL_INSIDE_QI:
            if char == '"':
                state = _SQL_OUTSIDE
        elif state == _SQL_INSIDE_ES:
            state, in_quote_escape = _advance_escaped_quote(char, in_quote_escape)
        elif state == _SQL_INSIDE_DQ:
            if supports_tagged_dollar:
                exited, dq_tag = _advance_dollar_quote(char, dq_tags, dq_tag)
                if exited:
                    state = _SQL_OUTSIDE
            elif char == "$" and prev_c == "$":
                state = _SQL_OUTSIDE
        elif state == _SQL_INSIDE_BQ:
            state, bq_depth = _advance_block_comment(char, prev_c, bq_depth)
        elif state == _SQL_INSIDE_CO and char == "\n":
            state = _SQL_OUTSIDE

        prev_c = char

    if not segments:
        return sql
    segments.append(sql[copied:])
    return "".join(segments)


def collect_rows(fetched_data: Any, description: Any) -> "tuple[list[Any], list[str]]":
    """Collect pg8000 rows and column names from DB-API 7-tuple or attribute descriptions.

    ``pg8000.dbapi.Cursor.fetchall()`` returns a ``tuple`` of ``list`` rows; this helper
    materializes a ``list`` of ``tuple`` rows so downstream ``SQLResult`` and compiled
    paths satisfy ``row_format="tuple"`` fidelity.

    Args:
        fetched_data: Rows returned from ``cursor.fetchall()``.
        description: Cursor description metadata sequence.

    Returns:
        Tuple of ``(rows, column_names)``.
    """
    if not description:
        return [], []
    if not fetched_data:
        return [], _extract_column_names(description)
    return _materialize_tuple_rows(fetched_data), _extract_column_names(description)


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from a pg8000 cursor.

    Args:
        cursor: pg8000 cursor with optional rowcount metadata.

    Returns:
        Positive rowcount value or ``0`` when unknown or non-positive.
    """
    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and not isinstance(rowcount, bool) and rowcount > 0:
        return rowcount
    return 0


def resolve_many_rowcount(cursor: Any, parameters: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve rowcount for ``execute_many`` operations on pg8000.

    Prefers the driver-provided positive rowcount when available and falls back to
    ``fallback_count`` or ``len(parameters)`` when ``Cursor.executemany`` reports ``-1``.

    Args:
        cursor: pg8000 cursor with optional rowcount metadata.
        parameters: Prepared executemany parameter payload.
        fallback_count: Optional precomputed parameter payload size.

    Returns:
        Positive rowcount value, parameter set count, or ``0`` for empty/unknown batches.
    """
    try:
        rowcount = cursor.rowcount
    except AttributeError:
        rowcount = None
    if isinstance(rowcount, int) and not isinstance(rowcount, bool) and rowcount > 0:
        return rowcount
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameters, Sized):
        return len(parameters)
    return 0


def execute_with_optional_parameters(cursor: Any, sql: str, parameters: Any) -> None:
    """Execute a SQL statement with optional parameters.

    Args:
        cursor: pg8000 DB-API cursor object.
        sql: SQL string to execute.
        parameters: Prepared parameters payload.
    """
    if parameters:
        cursor.execute(sql, parameters)
    else:
        cursor.execute(sql)


def execute_cache_hit(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "SQLResult | None":
    """Execute a cached statement on a pg8000 connection and build its result.

    Statements whose compiled SQL contains percent signs other than its parameter
    placeholders are declined by returning ``None``.

    Args:
        connection: pg8000 connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration used to rebuild the statement lazily.
        state: Unused executor state.

    Returns:
        The statement result, or ``None`` when the statement is declined.

    Raises:
        SQLSpecError: Mapped from any pg8000 or transport error raised during execution.
    """
    _ = state
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != (cached.parameter_profile.total_count if params else 0):
        return None
    cursor: Any = None
    try:
        if cached.has_json_cast and params:
            params = _coerce_parameters_with_casts(
                params,
                cached.parameter_casts,
                statement_config.parameter_config.json_serializer or to_json,
                named_parameters=cached.parameter_profile.named_parameters,
            )
        cursor = connection.cursor()
        execute_with_optional_parameters(cursor, compiled_sql, params)
        if not cached.operation_profile.returns_rows:
            return DMLResult(cached.operation_type, resolve_rowcount(cursor))
        fetched = cursor.fetchall()
        data: list[Any] = _materialize_tuple_rows(fetched)
        description = cursor.description
        column_names = _extract_column_names(description)
        result = SQLResult.create_cached_select(
            sql,
            statement_config,
            cached.processed_state,
            compiled_sql,
            params,
            data,
            column_names,
            len(data),
            resolve_row_format(data),
            None,
            resolve_column_types(description),
        )
    except PG8000_DRIVER_ERRORS as exc:
        raise create_mapped_exception(exc) from exc
    else:
        return result
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()


def parse_pg8000_dsn(dsn: str) -> dict[str, Any]:
    """Parse a PostgreSQL DSN URL into pg8000 connection keyword arguments.

    Accepts ``postgresql://``, ``postgres://``, and ``postgresql+pg8000://`` schemes.

    Args:
        dsn: PostgreSQL connection URI.

    Returns:
        Dictionary of extracted pg8000 connection parameters.

    Raises:
        ImproperConfigurationError: If the DSN scheme, port, or numeric options are invalid.
    """
    cleaned = dsn.strip()
    if not cleaned or "://" not in cleaned:
        msg = (
            "pg8000 DSN must be a valid PostgreSQL URI with scheme postgresql://, postgres://, or postgresql+pg8000://"
        )
        raise ImproperConfigurationError(msg)

    try:
        parsed = urlsplit(cleaned)
        port = parsed.port
    except ValueError:
        msg = "Invalid pg8000 DSN"
        raise with_cause(ImproperConfigurationError(msg), None) from None

    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_DSN_SCHEMES:
        msg = (
            f"Unsupported pg8000 DSN scheme {parsed.scheme!r}. "
            "Expected 'postgresql', 'postgres', or 'postgresql+pg8000'."
        )
        raise ImproperConfigurationError(msg)

    if port is not None and port <= 0:
        msg = f"Invalid port {port} in pg8000 DSN. Port must be between 1 and 65535."
        raise ImproperConfigurationError(msg)

    params: dict[str, Any] = {}
    if parsed.username:
        params["user"] = unquote(parsed.username)
    if parsed.password is not None:
        params["password"] = unquote(parsed.password)
    effective_port = port
    raw_host_dir: str | None = None
    raw_unix_sock: str | None = None
    if parsed.hostname:
        decoded_host = unquote(parsed.hostname)
        if decoded_host.startswith("/"):
            raw_host_dir = decoded_host
        else:
            params["host"] = decoded_host
    if port is not None:
        params["port"] = port

    database_path = unquote(parsed.path.lstrip("/"))
    if database_path:
        params["database"] = database_path

    startup_params, ssl_params, query_port, query_host_dir, query_unix_sock = _parse_pg8000_query_params(
        parsed.query, params
    )
    if query_port is not None:
        effective_port = query_port
    if query_host_dir is not None:
        raw_host_dir = query_host_dir
    if query_unix_sock is not None:
        raw_unix_sock = query_unix_sock

    socket_port = effective_port if effective_port is not None else 5432
    if raw_unix_sock is not None:
        params["unix_sock"] = (
            posixpath.join(raw_unix_sock, f".s.PGSQL.{socket_port}")
            if ".s.PGSQL." not in raw_unix_sock and Path(raw_unix_sock).is_dir()
            else raw_unix_sock
        )
    elif raw_host_dir is not None:
        params["unix_sock"] = (
            raw_host_dir if ".s.PGSQL." in raw_host_dir else posixpath.join(raw_host_dir, f".s.PGSQL.{socket_port}")
        )

    ssl_context = _build_pg8000_ssl_context(ssl_params)
    if ssl_context is not _UNSET_SSL:
        params["ssl_context"] = ssl_context

    if startup_params:
        params["startup_params"] = startup_params

    return params


def build_connection_config(connection_config: Mapping[str, Any] | None) -> dict[str, Any]:
    """Normalize and validate pg8000 connection configuration parameters.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Normalized connection dictionary ready for pg8000 connection creation.

    Raises:
        ImproperConfigurationError: If unknown keys, invalid ``extra``, or invalid DSNs are provided.
    """
    raw_mapping: dict[str, Any] = dict(connection_config) if connection_config else {}
    unknown_keys = sorted(key for key in raw_mapping if key not in _ALLOWED_CONNECTION_KEYS)
    if unknown_keys:
        keys_display = ", ".join(unknown_keys)
        msg = f"Unsupported pg8000 connection configuration key(s): {keys_display}"
        raise ImproperConfigurationError(msg)

    extra_value = raw_mapping.pop("extra", None)
    if extra_value is not None and (type(extra_value) is not dict and not isinstance(extra_value, Mapping)):
        msg = "The 'extra' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)

    normalized = normalize_connection_config(raw_mapping, none_significant_keys=("ssl_context",))

    dsn_value: Any = None
    for dsn_key in _DSN_KEYS:
        if dsn_key in normalized:
            candidate = normalized.pop(dsn_key)
            if dsn_value is None and candidate is not None:
                dsn_value = candidate

    extra_normalized: dict[str, Any] = {}
    if extra_value is not None:
        extra_normalized = dict(extra_value)
        extra_dsn_value: Any = None
        for dsn_key in _DSN_KEYS:
            if dsn_key in extra_normalized:
                candidate = extra_normalized.pop(dsn_key)
                if extra_dsn_value is None and candidate is not None:
                    extra_dsn_value = candidate
        if dsn_value is None and extra_dsn_value is not None:
            dsn_value = extra_dsn_value
        _normalize_connection_aliases(extra_normalized)

    parsed_dsn: dict[str, Any] = {}
    if dsn_value is not None:
        if not isinstance(dsn_value, str):
            msg = "pg8000 DSN value must be a string."
            raise ImproperConfigurationError(msg)
        parsed_dsn = parse_pg8000_dsn(dsn_value)

    _normalize_connection_aliases(normalized)

    merged_startup = _merge_startup_params(
        parsed_dsn.get("startup_params"), extra_normalized.get("startup_params"), normalized.get("startup_params")
    )
    result: dict[str, Any] = dict(parsed_dsn)
    for key, value in extra_normalized.items():
        if key == "startup_params" and (type(value) is dict or isinstance(value, Mapping)):
            continue
        if key not in normalized or (normalized[key] is None and key != "ssl_context"):
            result[key] = value
    for key, value in normalized.items():
        if key == "startup_params" and (type(value) is dict or isinstance(value, Mapping)):
            continue
        if value is not None or key not in result:
            result[key] = value
    if merged_startup is not None:
        result["startup_params"] = merged_startup
    _clear_conflicting_socket_params(result, extra_normalized, normalized)

    if result.get("tcp_keepalive") is None:
        result["tcp_keepalive"] = True
    if result.get("autocommit") is None:
        result["autocommit"] = False

    if result.get("unix_sock") is None and result.get("sock") is None and result.get("connection_creator") is None:
        if result.get("host") is None:
            result["host"] = "localhost"
        if result.get("port") is None:
            result["port"] = 5432

    return result


def merge_derive_overrides(base_config: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Merge derived config overrides, clearing stale endpoint identity keys on DSN changes.

    Args:
        base_config: Inherited connection configuration dictionary.
        overrides: Explicit override values for the derived configuration.

    Returns:
        Independent merged connection dictionary with normalized aliases.
    """
    extra_override = overrides.get("extra")
    extra_map: Mapping[str, Any] = extra_override if isinstance(extra_override, Mapping) else {}
    effective_overrides: dict[str, Any] = dict(extra_map)
    for key, value in overrides.items():
        if key == "extra":
            continue
        if value is not None or key not in effective_overrides:
            effective_overrides[key] = value

    explicit_top_dsn = any(overrides.get(key) is not None for key in _DSN_KEYS)
    endpoint_extra_map: Mapping[str, Any] = {} if explicit_top_dsn else extra_map
    alias_presence_source: Mapping[str, Any] = overrides if explicit_top_dsn else effective_overrides

    result = dict(base_config)
    if any(effective_overrides.get(key) is not None for key in _DSN_KEYS):
        for endpoint_key in _ENDPOINT_IDENTITY_KEYS:
            if endpoint_key not in overrides:
                result.pop(endpoint_key, None)
    elif effective_overrides.get("unix_sock") is not None or effective_overrides.get("sock") is not None:
        for tcp_key in ("host", "port"):
            if tcp_key not in effective_overrides:
                result.pop(tcp_key, None)
    elif effective_overrides.get("host") is not None or effective_overrides.get("port") is not None:
        for sock_key in ("unix_sock", "sock"):
            if sock_key not in effective_overrides:
                result.pop(sock_key, None)

    result.update(overrides)
    current_extra = result.get("extra")
    if explicit_top_dsn and isinstance(current_extra, Mapping):
        cleaned_extra = {k: v for k, v in current_extra.items() if k not in _ENDPOINT_IDENTITY_KEYS}
        if cleaned_extra:
            result["extra"] = cleaned_extra
        else:
            result.pop("extra", None)
    for canonical, alternatives in _CONNECTION_ALIASES.items():
        all_aliases = (canonical, *alternatives)
        top_val = next((overrides[key] for key in all_aliases if overrides.get(key) is not None), None)
        extra_val = next(
            (endpoint_extra_map[key] for key in all_aliases if endpoint_extra_map.get(key) is not None), None
        )
        chosen = top_val if top_val is not None else extra_val
        if chosen is not None:
            for key in all_aliases:
                result.pop(key, None)
            result[canonical] = chosen
        elif canonical not in overrides and any(alias in alias_presence_source for alias in alternatives):
            result.pop(canonical, None)
    _normalize_connection_aliases(result)
    return result


def parse_pg8000_replica_shorthand(spec: str | bool | Mapping[str, Any]) -> dict[str, Any]:
    """Parse replica shorthand strings or override mappings for pg8000.

    Maps PostgreSQL URLs to ``{"connection_config_overrides": {"dsn": endpoint}}`` and
    bare hostnames to ``{"connection_config_overrides": {"host": endpoint}}``.

    Args:
        spec: Replica endpoint URL, hostname shorthand, or override mapping.

    Returns:
        Normalized replica override dictionary.

    Raises:
        ImproperConfigurationError: If ``spec`` is a boolean, blank string, or invalid URL.
    """
    if isinstance(spec, bool):
        msg = "pg8000 replicas require explicit endpoints or overrides."
        raise ImproperConfigurationError(msg)
    if type(spec) is dict or isinstance(spec, Mapping):
        return dict(spec)
    if not isinstance(spec, str):
        msg = "pg8000 replica shorthand must be a string endpoint or override mapping."
        raise ImproperConfigurationError(msg)

    endpoint = spec.strip()
    if not endpoint:
        msg = "pg8000 replica endpoint must not be empty."
        raise ImproperConfigurationError(msg)

    if "://" in endpoint:
        parse_pg8000_dsn(endpoint)
        return {"connection_config_overrides": {"dsn": endpoint}}

    return {"connection_config_overrides": {"host": endpoint}}


def extract_error_response(error: Any) -> dict[str, str]:
    """Extract the PostgreSQL ErrorResponse mapping from a pg8000 error.

    Args:
        error: Exception raised by pg8000.

    Returns:
        Dictionary of PostgreSQL ErrorResponse fields (such as ``C``, ``M``, ``D``, ``H``, ``S``),
        or an empty dictionary when not present.
    """
    args = getattr(error, "args", None)
    if isinstance(args, tuple) and args and isinstance(args[0], Mapping):
        return {str(key): str(value) for key, value in args[0].items() if value is not None}
    return {}


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map pg8000 and transport exceptions to SQLSpec exception classes.

    Args:
        error: The pg8000 or transport exception to map.
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception instance with ``__cause__`` attached.
    """
    _ = logger
    response = extract_error_response(error)
    raw_sqlstate: Any = response.get("C")
    if not raw_sqlstate:
        raw_sqlstate = getattr(error, "sqlstate", None)
    error_code = raw_sqlstate if isinstance(raw_sqlstate, str) and raw_sqlstate else None
    formatted_message = _format_error_message(error, response)

    if error_code is not None:
        if error_code == "57014":
            termination_cls = _classify_timeout_or_cancellation(formatted_message) or OperationCancelledError
            return _create_postgres_error(error, error_code, termination_cls, "query terminated", formatted_message)

        exact_mapping = _EXACT_SQLSTATE_MAPPINGS.get(error_code)
        if exact_mapping is not None:
            exc_cls, description = exact_mapping
            return _create_postgres_error(error, error_code, exc_cls, description, formatted_message)

        if error_code.startswith("25"):
            return _create_postgres_error(
                error, error_code, TransactionError, "invalid transaction state", formatted_message
            )

        mapped_cls = map_sqlstate_to_exception(error_code)
        if mapped_cls is not None:
            return _create_postgres_error(error, error_code, mapped_cls, "database error", formatted_message)

    if isinstance(error, TimeoutError):
        return _create_postgres_error(
            error, error_code, ConnectionTimeoutError, "connection timeout", formatted_message
        )
    if isinstance(error, (Pg8000InterfaceError, OSError)):
        return _create_postgres_error(error, error_code, DatabaseConnectionError, "connection error", formatted_message)
    if isinstance(error, Pg8000DataError):
        return _create_postgres_error(error, error_code, DataError, "data error", formatted_message)
    if isinstance(error, Pg8000IntegrityError):
        return _create_postgres_error(error, error_code, IntegrityError, "integrity error", formatted_message)
    if isinstance(error, Pg8000ProgrammingError):
        return _create_postgres_error(error, error_code, SQLParsingError, "programming error", formatted_message)
    if isinstance(error, Pg8000OperationalError):
        return _create_postgres_error(error, error_code, OperationalError, "operational error", formatted_message)

    return _create_postgres_error(error, error_code, SQLSpecError, "database error", formatted_message)


def is_transient_connector_error(error: BaseException) -> bool:
    """Return whether a Cloud SQL or AlloyDB connector error is transient and retryable.

    Inspects loaded optional connector and RPC modules via ``sys.modules`` to avoid eager
    imports when cloud connectors are unused. Walks bounded causal links
    (``cause``, ``raw_error``, ``__cause__``, and unsuppressed ``__context__``) and
    fails fast on permanent configuration, authentication, permission, not-found,
    closed-connector, cancellation, and pg8000 protocol errors.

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
        base_delay_seconds: Initial delay in seconds before capping and jitter.
        max_delay_seconds: Upper bound in seconds for any single retry delay.

    Returns:
        Non-negative delay in seconds.
    """
    if base_delay_seconds <= 0.0 or max_delay_seconds <= 0.0:
        return 0.0
    exponent = min(max(attempt, 0), 30)
    capped = min(base_delay_seconds * (2**exponent), max_delay_seconds)
    return _SYSTEM_RANDOM.uniform(capped / 2.0, capped)


def _probe_paramstyle_lexer() -> "tuple[bool, bool]":
    convert = getattr(pg8000_dbapi, "convert_paramstyle", None)
    if not callable(convert):
        return False, False
    try:
        convert("format", "SELECT /* 50% */ %s", (1,))
        supports_block_comments = True
    except Exception:
        supports_block_comments = False
    try:
        convert("format", "SELECT $tag$50%$tag$, %s", (1,))
        supports_tagged_dollar = True
    except Exception:
        supports_tagged_dollar = False
    return supports_block_comments, supports_tagged_dollar


def _enter_sql_state(
    char: str, prev_c: str | None, *, supports_block_comments: bool = True, supports_tagged_dollar: bool = True
) -> int:
    if char == "'":
        return _SQL_INSIDE_ES if prev_c is not None and prev_c in "Ee" else _SQL_INSIDE_SQ
    if char == '"':
        return _SQL_INSIDE_QI
    if char == "-" and prev_c == "-":
        return _SQL_INSIDE_CO
    if supports_block_comments and char == "*" and prev_c == "/":
        return _SQL_INSIDE_BQ
    if char == "$" and (supports_tagged_dollar or prev_c == "$"):
        return _SQL_INSIDE_DQ
    return _SQL_OUTSIDE


def _advance_single_quote(char: str, next_c: str | None, in_quote_escape: bool) -> "tuple[int, bool]":
    if char == "'":
        if in_quote_escape:
            return _SQL_INSIDE_SQ, False
        if next_c == "'":
            return _SQL_INSIDE_SQ, True
        return _SQL_OUTSIDE, False
    return _SQL_INSIDE_SQ, in_quote_escape


def _advance_escaped_quote(char: str, in_quote_escape: bool) -> "tuple[int, bool]":
    if in_quote_escape:
        return _SQL_INSIDE_ES, False
    next_escape = char == "\\"
    next_state = _SQL_OUTSIDE if char == "'" else _SQL_INSIDE_ES
    return next_state, next_escape


def _advance_dollar_quote(char: str, dq_tags: "list[str]", dq_tag: str | None) -> "tuple[bool, str | None]":
    if char != "$":
        return False, dq_tag + char if dq_tag is not None else None
    if dq_tag is None:
        return False, ""
    if dq_tag in dq_tags:
        del dq_tags[dq_tags.index(dq_tag) :]
        return not dq_tags, None
    dq_tags.append(dq_tag)
    return False, None


def _advance_block_comment(char: str, prev_c: str | None, bq_depth: int) -> "tuple[int, int]":
    if char == "/" and prev_c == "*":
        next_depth = bq_depth - 1
        return (_SQL_OUTSIDE if next_depth == 0 else _SQL_INSIDE_BQ), next_depth
    if char == "*" and prev_c == "/":
        return _SQL_INSIDE_BQ, bq_depth + 1
    return _SQL_INSIDE_BQ, bq_depth


def _parse_pg8000_query_port(raw_value: str) -> int:
    """Validate and parse a ``port`` query parameter from a pg8000 DSN."""
    try:
        query_port = int(raw_value)
    except ValueError:
        msg = "Invalid port in pg8000 DSN. Port must be between 1 and 65535."
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if not 1 <= query_port <= _MAX_PORT:
        msg = f"Invalid port {query_port} in pg8000 DSN. Port must be between 1 and 65535."
        raise ImproperConfigurationError(msg)
    return query_port


def _parse_pg8000_query_params(
    raw_query: str, params: dict[str, Any]
) -> "tuple[dict[str, str], dict[str, str], int | None, str | None, str | None]":
    """Classify pg8000 DSN query parameters into connect kwargs, startup GUCs, and TLS options."""
    startup_params: dict[str, str] = {}
    ssl_params: dict[str, str] = {}
    query_port: int | None = None
    raw_host_dir: str | None = None
    raw_unix_sock: str | None = None
    if not raw_query:
        return startup_params, ssl_params, query_port, raw_host_dir, raw_unix_sock
    for key, raw_item in parse_qsl(raw_query.replace("+", "%2B"), keep_blank_values=True):
        if key == "password":
            params["password"] = raw_item
            continue
        raw_value = raw_item.strip()
        if not raw_value:
            continue
        if key in _SSL_QUERY_KEYS:
            ssl_params[key] = raw_value
        elif key in _UNSUPPORTED_LIBPQ_QUERY_KEYS:
            msg = f"Unsupported libpq query parameter {key!r} in pg8000 DSN."
            raise ImproperConfigurationError(msg)
        elif key in {"timeout", "connect_timeout"}:
            params["timeout"] = _parse_dsn_timeout(key, raw_value)
        elif key == "port":
            query_port = _parse_pg8000_query_port(raw_value)
            params["port"] = query_port
        elif key in {"application_name", "user", "replication"}:
            params[key] = raw_value
        elif key in {"database", "dbname"}:
            params["database"] = raw_value
        elif key == "unix_sock":
            raw_unix_sock = raw_value
        elif key == "host":
            if raw_value.startswith("/"):
                raw_host_dir = raw_value
            else:
                params["host"] = raw_value
        else:
            startup_params[key] = raw_value
    return startup_params, ssl_params, query_port, raw_host_dir, raw_unix_sock


def _build_pg8000_ssl_context(ssl_params: dict[str, str]) -> Any:
    """Translate PostgreSQL TLS DSN query parameters into a pg8000 ``ssl_context`` value."""
    if not ssl_params:
        return _UNSET_SSL
    raw_mode = ssl_params.get("sslmode")
    if raw_mode is not None:
        sslmode = raw_mode.strip().lower()
    elif "ssl" in ssl_params:
        sslmode = "require" if parse_bool_option("ssl", ssl_params["ssl"]) else "disable"
    elif "sslrootcert" in ssl_params:
        sslmode = "verify-ca"
    else:
        sslmode = "require"

    sslrootcert = ssl_params.get("sslrootcert")
    sslcert = ssl_params.get("sslcert")
    sslkey = ssl_params.get("sslkey")
    sslpassword = ssl_params.get("sslpassword")

    if sslkey and not sslcert:
        msg = "sslkey requires sslcert in pg8000 DSN."
        raise ImproperConfigurationError(msg)

    if sslmode == "disable":
        return False
    if sslmode == "prefer" and not (sslrootcert or sslcert or sslkey):
        return None
    if sslmode == "require":
        if sslrootcert:
            ctx = ssl.create_default_context(cafile=sslrootcert)
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_REQUIRED
        else:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
    elif sslmode in {"verify-ca", "prefer"}:
        ctx = ssl.create_default_context(cafile=sslrootcert)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
    elif sslmode == "verify-full":
        ctx = ssl.create_default_context(cafile=sslrootcert)
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
    else:
        msg = f"Unsupported sslmode {sslmode!r} in pg8000 DSN."
        raise ImproperConfigurationError(msg)

    if sslcert:
        ctx.load_cert_chain(sslcert, keyfile=sslkey, password=sslpassword)
    return ctx


def _parse_dsn_timeout(param_name: str, raw_value: str) -> float | None:
    try:
        timeout = float(raw_value)
    except ValueError:
        msg = f"Invalid {param_name} value in pg8000 DSN."
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if not math.isfinite(timeout) or timeout < 0.0:
        msg = f"Invalid {param_name} value in pg8000 DSN. Expected a finite non-negative number."
        raise ImproperConfigurationError(msg)
    return None if timeout == 0.0 else timeout


def _merge_startup_params(*layers: Any) -> "dict[str, Any] | None":
    merged: dict[str, Any] = {}
    has_mapping = False
    for layer in layers:
        if type(layer) is dict or isinstance(layer, Mapping):
            merged.update(layer)
            has_mapping = True
    return merged if has_mapping else None


def _clear_conflicting_socket_params(
    result: dict[str, Any], extra_normalized: Mapping[str, Any], normalized: Mapping[str, Any]
) -> None:
    has_explicit_tcp = (
        extra_normalized.get("host") is not None
        or normalized.get("host") is not None
        or extra_normalized.get("port") is not None
        or normalized.get("port") is not None
    )
    has_explicit_sock = (
        extra_normalized.get("unix_sock") is not None
        or normalized.get("unix_sock") is not None
        or extra_normalized.get("sock") is not None
        or normalized.get("sock") is not None
    )
    if has_explicit_tcp and not has_explicit_sock:
        result.pop("unix_sock", None)
        result.pop("sock", None)


def _normalize_connection_aliases(config: dict[str, Any]) -> None:
    for canonical, alternatives in _CONNECTION_ALIASES.items():
        for alias in alternatives:
            if alias in config:
                alias_value = config.pop(alias)
                if canonical not in config or config[canonical] is None:
                    config[canonical] = alias_value


def _format_error_message(error: Any, response: dict[str, str]) -> str:
    primary = response.get("M")
    if not primary:
        return str(error)
    parts = [primary]
    detail = response.get("D")
    if detail:
        parts.append(f"Detail: {detail}")
    hint = response.get("H")
    if hint:
        parts.append(f"Hint: {hint}")
    return "; ".join(parts)


def _create_postgres_error(
    error: Any, code: str | None, error_class: type[SQLSpecError], description: str, message: str
) -> SQLSpecError:
    redacted = redact_connection_secrets(message)
    full_message = f"PostgreSQL {description} [{code}]: {redacted}" if code else f"PostgreSQL {description}: {redacted}"
    exc = error_class(full_message)
    exc.__cause__ = error
    return exc


def _instance_of_module_attrs(error: BaseException, module: Any, names: tuple[str, ...]) -> bool:
    for name in names:
        candidate = getattr(module, name, None)
        if isinstance(candidate, type) and isinstance(error, candidate):
            return True
    return False


def _extract_grpc_status_name(error: BaseException) -> str | None:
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


def _classify_connector_error(error: BaseException) -> bool | None:
    if not isinstance(error, Exception):
        return False
    if isinstance(
        error, (ImproperConfigurationError, MissingDependencyError, ValueError, TypeError, KeyError, Pg8000Error)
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

    for module_name in _ALLOYDB_EXCEPTION_MODULES:
        alloydb_exc_mod = sys.modules.get(module_name)
        if alloydb_exc_mod is not None and _instance_of_module_attrs(
            error, alloydb_exc_mod, _PERMANENT_ALLOYDB_ERROR_NAMES
        ):
            return False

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


def _next_connector_error_causes(error: BaseException) -> list[BaseException]:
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


def _identity(value: Any) -> Any:
    return value


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _Pg8000DeclaredJsonCoercer:
    """Serialize non-string values declared as JSON or JSONB for pg8000."""

    __slots__ = ("_serializer",)

    def __init__(self, serializer: "Callable[[Any], str]") -> None:
        self._serializer = serializer

    def __call__(self, value: Any, declared_type: str) -> Any:
        _ = declared_type
        return self._serializer(value)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _Pg8000DeclaredJsonCoercer:
            return NotImplemented
        return self._serializer == other._serializer

    def __hash__(self) -> int:
        return hash((_Pg8000DeclaredJsonCoercer, hash_callable(self._serializer)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_Pg8000DeclaredJsonCoercer, (self._serializer,))


def _coerce_parameters_with_casts(
    parameters: Any,
    parameter_casts: "Mapping[int, str]",
    serializer: "Callable[[Any], str]",
    *,
    named_parameters: "tuple[str, ...] | None" = None,
) -> Any:
    """Serialize container values bound to explicit JSON or JSONB cast targets."""
    if not parameter_casts or not parameters:
        return parameters
    params_type = type(parameters)
    if params_type is list or params_type is tuple or isinstance(parameters, (list, tuple)):
        coerced: list[Any] | None = None
        param_len = len(parameters)
        for idx, cast_type in parameter_casts.items():
            if cast_type not in _JSON_CAST_TYPES or idx < 1 or idx > param_len:
                continue
            value = parameters[idx - 1]
            value_type = type(value)
            if (
                value_type is dict
                or value_type is list
                or value_type is tuple
                or isinstance(value, (dict, list, tuple))
            ):
                if coerced is None:
                    coerced = list(parameters)
                coerced[idx - 1] = serializer(value)
        if coerced is None:
            return parameters
        return tuple(coerced) if params_type is tuple or isinstance(parameters, tuple) else coerced
    if (params_type is dict or isinstance(parameters, dict)) and named_parameters:
        coerced_dict: dict[str, Any] | None = None
        unique_names: tuple[str, ...] | None = None
        for idx, cast_type in parameter_casts.items():
            if cast_type not in _JSON_CAST_TYPES or idx < 1:
                continue
            if unique_names is None:
                unique_names = (
                    named_parameters if len(named_parameters) <= 1 else tuple(dict.fromkeys(named_parameters))
                )
            if idx > len(unique_names):
                continue
            name = unique_names[idx - 1]
            if name not in parameters:
                continue
            value = parameters[name]
            value_type = type(value)
            if (
                value_type is dict
                or value_type is list
                or value_type is tuple
                or isinstance(value, (dict, list, tuple))
            ):
                if coerced_dict is None:
                    coerced_dict = dict(parameters)
                coerced_dict[name] = serializer(value)
        return coerced_dict if coerced_dict is not None else parameters
    return parameters


def _coerce_many_parameters_with_casts(
    parameter_sets: Any,
    parameter_casts: "Mapping[int, str]",
    serializer: "Callable[[Any], str]",
    *,
    named_parameters: "tuple[str, ...] | None" = None,
) -> Any:
    """Apply cast-aware JSON serialization across a batch of parameter sets."""
    if not parameter_casts or not parameter_sets:
        return parameter_sets
    json_casts = {idx: cast_type for idx, cast_type in parameter_casts.items() if cast_type in _JSON_CAST_TYPES}
    if not json_casts:
        return parameter_sets
    unique_names: tuple[str, ...] | None = (
        (named_parameters if len(named_parameters) <= 1 else tuple(dict.fromkeys(named_parameters)))
        if named_parameters
        else None
    )
    copied_rows: list[Any] | None = None
    for idx, row in enumerate(parameter_sets):
        coerced_row = _coerce_parameters_with_casts(row, json_casts, serializer, named_parameters=unique_names)
        if coerced_row is not row:
            if copied_rows is None:
                copied_rows = list(parameter_sets[:idx])
            copied_rows.append(coerced_row)
        elif copied_rows is not None:
            copied_rows.append(row)
    return copied_rows if copied_rows is not None else parameter_sets


def _custom_type_coercions() -> "dict[type, Callable[[Any], Any]]":
    return {dt.datetime: _identity, dt.date: _identity, dt.time: _identity, **build_uuid_coercions(native=True)}


def _parameter_config(
    base_config: "ParameterStyleConfig", serializer: "Callable[[Any], str]"
) -> "ParameterStyleConfig":
    updated_type_map = dict(base_config.type_coercion_map)
    updated_type_map[list] = build_json_list_converter(serializer)
    updated_type_map[tuple] = build_json_tuple_converter(serializer)

    return base_config.replace(
        type_coercion_map=updated_type_map, declared_json_coercer=_Pg8000DeclaredJsonCoercer(serializer)
    )


def _materialize_tuple_rows(fetched_data: Any) -> "list[Any]":
    if not fetched_data:
        return []
    first_row = fetched_data[0]
    if type(first_row) is list:
        return [tuple(row) for row in fetched_data]
    if type(fetched_data) is list or isinstance(fetched_data, list):
        return fetched_data
    return list(fetched_data)


def _extract_column_names(description: Any) -> "list[str]":
    if not description:
        return []
    column_names: list[str] = []
    for col in description:
        col_type = type(col)
        if col_type is tuple or col_type is list:
            name = col[0] if col else None
        else:
            name = getattr(col, "name", None)
            if name is None and isinstance(col, (tuple, list)) and col:
                name = col[0]
        if type(name) is str:
            column_names.append(name)
        elif name is not None:
            column_names.append(str(name))
    return column_names


_SUPPORTS_BLOCK_COMMENTS, _SUPPORTS_TAGGED_DOLLAR = _probe_paramstyle_lexer()

driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()
