"""AsyncPG adapter compiled helpers."""

import contextlib
import datetime as dt
import re
import secrets
import sys
from collections.abc import Sized
from typing import TYPE_CHECKING, Any, Final, NamedTuple, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.asyncpg._typing import AsyncpgInterfaceError, AsyncpgPostgresError
from sqlspec.adapters.asyncpg._typing import asyncpg_module as asyncpg
from sqlspec.core.config_runtime import resolve_runtime_statement_config
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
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
    UniqueViolationError,
    _classify_timeout_or_cancellation,
    map_sqlstate_to_exception,
    redact_connection_secrets,
)
from sqlspec.typing import PGVECTOR_INSTALLED
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.type_guards import has_sqlstate

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._types import ParameterStyleConfig
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.stack import StackOperation
    from sqlspec.core.statement import SQL, StatementConfig

__all__ = (
    "DEFAULT_CONNECTOR_RETRY_COUNT",
    "DEFAULT_CONNECTOR_RETRY_DELAY",
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
    "AsyncpgStreamSource",
    "NormalizedStackOperation",
    "apply_driver_features",
    "build_connection_config",
    "build_postgres_storage_params_sql",
    "build_profile",
    "build_statement_config",
    "calculate_connector_backoff_seconds",
    "collect_rows",
    "configure_parameter_serializers",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "execute_cache_hit",
    "execute_many_cache_hit",
    "execute_raw_select_hit",
    "is_transient_connector_error",
    "parse_status",
    "register_json_codecs",
    "register_pgvector_support",
    "resolve_many_rowcount",
    "resolve_runtime_statement_config",
)

ASYNC_PG_STATUS_REGEX: Final["re.Pattern[str]"] = re.compile(r"\A([A-Z]+)(?:\s+(\d+))?\s+(\d+)\Z", re.IGNORECASE)

logger: Final = get_logger("sqlspec.adapters.asyncpg.core")
_PGVECTOR_MISSING_LOGGED = False
_JSONB_BINARY_VERSION: Final = b"\x01"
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
_PERMANENT_ALLOYDB_ERROR_NAMES: Final[tuple[str, ...]] = ("ClosedConnectorError", "IPTypeNotFoundError")


class NormalizedStackOperation(NamedTuple):
    """Normalized execution metadata used for prepared stack operations."""

    operation: "StackOperation"
    statement: "SQL"
    sql: str
    parameters: "tuple[Any, ...] | list[Any] | dict[str, Any] | None"


_EXCEPTION_MAPPING_DISPATCHER: Final = TypeDispatcher["tuple[str, type[SQLSpecError], str]"]()


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build normalized connection configuration resolving parameter aliases for asyncpg.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Dictionary with connection parameters.
    """
    config = dict(connection_config)
    for target, aliases in (
        ("dsn", ("dsn", "conninfo", "url", "connection_string")),
        ("database", ("database", "dbname", "db")),
        ("user", ("user", "username")),
    ):
        found = False
        selected = None
        for key in aliases:
            if key in config:
                value = config.pop(key)
                if not found:
                    selected = value
                    found = True
        if found:
            config[target] = selected
    return config


def build_postgres_storage_params_sql(
    settings: "dict[str, object] | Mapping[str, object] | None",
    *,
    include_autovacuum: bool = False,
    default_fillfactor: int | None = None,
    default_vacuum_scale: float | None = None,
    default_analyze_scale: float | None = None,
    section: str = "storage",
) -> str:
    """Format PostgreSQL table storage parameters (WITH fillfactor = ...) clause."""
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
    """Create the AsyncPG driver parameter profile."""

    return DriverParameterProfile(
        name="AsyncPG",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_style=ParameterStyle.NUMERIC,
        supported_execution_styles={ParameterStyle.NUMERIC},
        has_native_list_expansion=True,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="driver",
        custom_type_coercions=_custom_type_coercions(),
        default_dialect="postgres",
    )


def configure_parameter_serializers(
    parameter_config: "ParameterStyleConfig",
    serializer: "Callable[[Any], str]",
    *,
    deserializer: "Callable[[str], Any] | None" = None,
) -> "ParameterStyleConfig":
    """Return a parameter configuration updated with AsyncPG JSON codecs."""

    effective_deserializer = deserializer or parameter_config.json_deserializer or from_json
    return parameter_config.replace(json_serializer=serializer, json_deserializer=effective_deserializer)


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the AsyncPG statement configuration with optional JSON codecs."""

    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "postgres"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


async def register_json_codecs(connection: Any, encoder: Any, decoder: Any) -> None:
    """Register JSON type codecs on asyncpg connection."""
    try:
        await connection.set_type_codec(
            "json", encoder=_JsonEncoder(encoder), decoder=_JsonDecoder(decoder), schema="pg_catalog", format="binary"
        )
        await connection.set_type_codec(
            "jsonb",
            encoder=_JsonbEncoder(encoder),
            decoder=_JsonbDecoder(decoder),
            schema="pg_catalog",
            format="binary",
        )
    except Exception:
        logger.exception("Failed to register JSON type codecs")


async def register_pgvector_support(connection: Any) -> None:
    """Register pgvector extension support on asyncpg connection."""
    if not PGVECTOR_INSTALLED:
        global _PGVECTOR_MISSING_LOGGED
        if not _PGVECTOR_MISSING_LOGGED:
            logger.debug("pgvector not installed - skipping vector type support")
            _PGVECTOR_MISSING_LOGGED = True
        return

    pgvector_asyncpg = import_optional("pgvector.asyncpg")
    if pgvector_asyncpg is None:
        return
    try:
        await pgvector_asyncpg.register_vector(connection)
    except Exception:
        logger.exception("Failed to register pgvector support")


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply AsyncPG driver feature defaults to statement config."""
    processed_features: dict[str, Any] = dict(driver_features) if driver_features else {}

    serializer = processed_features.setdefault("json_serializer", to_json)
    deserializer = processed_features.setdefault("json_deserializer", from_json)
    processed_features.setdefault("enable_json_codecs", True)
    processed_features.setdefault("enable_pgvector", PGVECTOR_INSTALLED)
    processed_features.setdefault("enable_paradedb", True)
    processed_features.setdefault("enable_pg_textsearch", True)
    processed_features.setdefault("enable_cloud_sql", False)
    processed_features.setdefault("enable_alloydb", False)
    processed_features.setdefault("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT)
    processed_features.setdefault("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY)
    processed_features.setdefault("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY)
    processed_features.setdefault("enable_events", True)
    processed_features.setdefault("events_backend", "notify")
    raw_pooler_mode = processed_features.get("pooler_mode")
    if raw_pooler_mode is None:
        processed_features["pooler_mode"] = "session"
    else:
        normalized_mode = str(raw_pooler_mode).lower()
        if normalized_mode not in {"session", "transaction", "statement", "auto"}:
            msg = (
                f"Invalid pooler_mode: {raw_pooler_mode!r}. Expected 'session', 'transaction', 'statement', or 'auto'."
            )
            raise ImproperConfigurationError(msg)
        processed_features["pooler_mode"] = "session" if normalized_mode == "auto" else normalized_mode
    processed_features.setdefault("direct_dsn", None)
    processed_features.setdefault("enable_alloydb_columnar", False)

    parameter_config = configure_parameter_serializers(
        statement_config.parameter_config, serializer, deserializer=deserializer
    )
    statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, processed_features


def parse_status(status: Any) -> int:
    """Parse AsyncPG status string to extract row count.

    AsyncPG returns status strings like "INSERT 0 1", "UPDATE 3", "DELETE 2"
    for non-SELECT operations. This method extracts the affected row count.

    Args:
        status: Status string from AsyncPG operation.

    Returns:
        Number of affected rows, or 0 if cannot parse.
    """
    if not status or not isinstance(status, str):
        return 0

    match = ASYNC_PG_STATUS_REGEX.fullmatch(status.strip())
    if match is None:
        return 0
    try:
        return int(match.group(3))
    except ValueError:
        return 0


def is_transient_connector_error(error: BaseException) -> bool:
    """Return whether a Cloud SQL or AlloyDB connector error is transient and retryable.

    Inspects loaded optional connector/RPC modules via ``sys.modules`` to avoid eager
    imports when cloud connectors are unused. Walks bounded causal links
    (``cause``, ``raw_error``, ``__cause__``, and unsuppressed ``__context__``) and
    fails fast on permanent configuration, authentication, permission, not-found,
    closed-connector, cancellation, and PostgreSQL protocol errors.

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


def resolve_many_rowcount(parameter_sets: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve execute_many rowcount using the parameter payload size."""
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameter_sets, Sized):
        return len(parameter_sets)
    return 0


_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.ReadOnlySQLTransactionError, ("25006", ReadOnlyTransactionError, "read-only transaction")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.UniqueViolationError, ("23505", UniqueViolationError, "unique constraint violation")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.ForeignKeyViolationError, ("23503", ForeignKeyViolationError, "foreign key constraint violation")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.NotNullViolationError, ("23502", NotNullViolationError, "not-null constraint violation")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.CheckViolationError, ("23514", CheckViolationError, "check constraint violation")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.IntegrityConstraintViolationError, ("23000", IntegrityError, "integrity constraint violation")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.DeadlockDetectedError, ("40P01", DeadlockError, "deadlock detected")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.SerializationError, ("40001", SerializationConflictError, "serialization failure")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.QueryCanceledError, ("57014", OperationCancelledError, "query canceled")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.InsufficientPrivilegeError, ("42501", PermissionDeniedError, "insufficient privilege")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.InvalidPasswordError, ("28P01", PermissionDeniedError, "invalid password")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.InvalidAuthorizationSpecificationError, ("28000", PermissionDeniedError, "authorization error")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.ConnectionDoesNotExistError, ("08003", DatabaseConnectionError, "connection does not exist")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.CannotConnectNowError, ("57P03", DatabaseConnectionError, "cannot connect now")
)
_EXCEPTION_MAPPING_DISPATCHER.register(
    asyncpg.exceptions.PostgresSyntaxError, ("42601", SQLParsingError, "SQL syntax error")
)


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map asyncpg exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __aexit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. Native asyncpg exception types (isinstance checks - most reliable)
        2. SQLSTATE code via centralized utility
        3. Generic SQLSpecError fallback

    Args:
        error: The asyncpg exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    if isinstance(error, TimeoutError):
        timeout_error = QueryTimeoutError(redact_connection_secrets(str(error)))
        timeout_error.__cause__ = error
        return timeout_error
    if isinstance(error, (OSError, AsyncpgInterfaceError)):
        connection_error = DatabaseConnectionError(redact_connection_secrets(str(error)))
        connection_error.__cause__ = error if isinstance(error, BaseException) else None
        return connection_error

    mapped_error = _EXCEPTION_MAPPING_DISPATCHER.get(error)
    if mapped_error is not None:
        error_code, error_class, description = mapped_error
        if error_code == "57014":
            termination_class = _classify_timeout_or_cancellation(str(error)) or OperationalError
            return _create_postgres_error(error, error_code, termination_class, description)
        return _create_postgres_error(error, error_code, error_class, description)

    sqlstate_code: str | None = error.sqlstate if has_sqlstate(error) else None
    if sqlstate_code == "25006":
        return _create_postgres_error(error, sqlstate_code, ReadOnlyTransactionError, "read-only transaction")
    if sqlstate_code:
        if sqlstate_code == "57014":
            termination_class = _classify_timeout_or_cancellation(str(error)) or OperationalError
            return _create_postgres_error(error, sqlstate_code, termination_class, "query terminated")
        exc_class = map_sqlstate_to_exception(sqlstate_code)
        if exc_class:
            return _create_postgres_error(error, sqlstate_code, exc_class, "database error")

    return _create_postgres_error(error, sqlstate_code, SQLSpecError, "database error")


def collect_rows(records: "list[Any] | None") -> "tuple[list[Any], list[str]]":
    """Collect AsyncPG records and column names.

    Returns raw asyncpg.Record objects without copying to dicts.
    Lazy dict materialization is handled by SQLResult when needed.

    Args:
        records: Records returned from asyncpg fetch.

    Returns:
        Tuple of (rows, column_names).
    """
    if not records:
        return [], []
    column_names = list(records[0].keys())
    return records, column_names


async def execute_cache_hit(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "SQLResult":
    """Execute a cached statement on an asyncpg connection and build its result.

    Args:
        connection: asyncpg connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying the timeout and rebuilding the result statement.
        state: Unused executor state.

    Returns:
        The statement result.

    Raises:
        SQLSpecError: Mapped from any asyncpg, timeout, transport, or SQLSTATE-bearing error the statement raises.
    """
    _ = state
    timeout = _cache_hit_timeout(statement_config)
    compiled_sql = cached.compiled_sql
    args: Any = (
        params if isinstance(params, (tuple, list)) else tuple(params.values()) if isinstance(params, dict) else ()
    )
    try:
        if cached.operation_profile.returns_rows:
            records = (
                await connection.fetch(compiled_sql, *args, timeout=timeout)
                if timeout is not None
                else await connection.fetch(compiled_sql, *args)
            )
            data, column_names = collect_rows(records)
            return SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                compiled_sql,
                params,
                data,
                column_names,
                len(data),
                "record",
                None,
            )
        status = (
            await connection.execute(compiled_sql, *args, timeout=timeout)
            if timeout is not None
            else await connection.execute(compiled_sql, *args)
        )
        return DMLResult(cached.operation_type, parse_status(status))
    except Exception as exc:
        if isinstance(exc, SQLSpecError):
            raise
        if isinstance(exc, (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError)) or hasattr(
            exc, "sqlstate"
        ):
            mapped_error = create_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise


async def execute_raw_select_hit(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on asyncpg and return raw records.

    Args:
        connection: asyncpg connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying timeout metadata.
        state: Unused executor state.

    Returns:
        Tuple of ``(data, column_names, "record")``, or ``None`` when the statement
        does not return rows.

    Raises:
        SQLSpecError: Mapped from any asyncpg, timeout, transport, or SQLSTATE-bearing error.
    """
    _ = (sql, state)
    if not cached.operation_profile.returns_rows:
        return None
    timeout = _cache_hit_timeout(statement_config)
    compiled_sql = cached.compiled_sql
    args: Any = (
        params if isinstance(params, (tuple, list)) else tuple(params.values()) if isinstance(params, dict) else ()
    )
    try:
        records = (
            await connection.fetch(compiled_sql, *args, timeout=timeout)
            if timeout is not None
            else await connection.fetch(compiled_sql, *args)
        )
    except Exception as exc:
        if isinstance(exc, SQLSpecError):
            raise
        if isinstance(exc, (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError)) or hasattr(
            exc, "sqlstate"
        ):
            mapped_error = create_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise
    else:
        data, column_names = collect_rows(records)
        return data, column_names, "record"


async def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: Any,
) -> "SQLResult | None":
    """Execute a cached batch statement directly via ``connection.executemany``.

    Args:
        connection: asyncpg connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying timeout metadata.
        state: Unused executor state.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any asyncpg, timeout, transport, or SQLSTATE-bearing error.
    """
    _ = (sql, state)
    if cached.operation_profile.returns_rows or not parameter_sets or cached.operation_type.startswith("COPY"):
        return None
    param_list = parameter_sets if isinstance(parameter_sets, list) else list(parameter_sets)
    if not param_list:
        return None
    timeout = _cache_hit_timeout(statement_config)
    try:
        if timeout is not None:
            await connection.executemany(cached.compiled_sql, param_list, timeout=timeout)
        else:
            await connection.executemany(cached.compiled_sql, param_list)
        return DMLResult(cached.operation_type, resolve_many_rowcount(param_list))
    except Exception as exc:
        if isinstance(exc, SQLSpecError):
            raise
        if isinstance(exc, (AsyncpgPostgresError, AsyncpgInterfaceError, TimeoutError, OSError)) or hasattr(
            exc, "sqlstate"
        ):
            mapped_error = create_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise


@mypyc_attr(allow_interpreted_subclasses=False)
class AsyncpgStreamSource:
    """Compiled async chunk source streaming dict rows from an asyncpg cursor in a stream-owned transaction."""

    __slots__ = ("_chunk_size", "_connection", "_cursor", "_driver", "_parameters", "_sql", "_timeout", "_transaction")

    def __init__(
        self,
        driver: Any,
        sql: str,
        parameters: "tuple[Any, ...]",
        chunk_size: int,
        timeout: "float | dict[str, Any] | None" = None,
    ) -> None:
        if isinstance(timeout, dict):
            self._timeout: float | None = (
                float(timeout["timeout"]) if "timeout" in timeout and timeout["timeout"] is not None else None
            )
        else:
            self._timeout = float(timeout) if timeout is not None else None
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._connection: Any = None
        self._cursor: Any = None
        self._transaction: Any = None

    async def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            async with handler:
                await self._start()
        else:
            await self._driver._run_with_exception_handler(handler, self._start)
        self._driver._check_pending_exception(handler)

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        handler = self._driver.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            async with handler:
                records = (
                    await self._cursor.fetch(self._chunk_size, timeout=self._timeout)
                    if self._timeout is not None
                    else await self._cursor.fetch(self._chunk_size)
                )
        elif self._timeout is not None:
            records = await self._driver._run_with_exception_handler(
                handler, self._cursor.fetch, self._chunk_size, timeout=self._timeout
            )
        else:
            records = await self._driver._run_with_exception_handler(handler, self._cursor.fetch, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if records is None:
            msg = "Asyncpg cursor fetch completed without returning records"
            raise RuntimeError(msg)
        return [dict(record) for record in records]

    async def close(self, error: bool = False) -> None:
        """Close the server-side portal and finalize any stream-owned transaction."""
        cursor = self._cursor
        self._cursor = None
        transaction = self._transaction
        self._transaction = None
        connection = self._connection
        self._connection = None
        if self._driver.connection is not connection:
            return
        close_error: BaseException | None = None
        try:
            if cursor is not None and getattr(cursor, "_portal_name", None):
                await cursor._close_portal(self._timeout)
            if transaction is not None:
                if error:
                    await transaction.rollback()
                else:
                    await transaction.commit()
        except BaseException as exc:
            close_error = exc
        if close_error is not None:
            with contextlib.suppress(Exception):
                await connection.close()
            raise close_error

    async def _start(self) -> None:
        connection = self._driver.connection
        self._connection = connection
        already_in_tx = self._driver._connection_in_transaction()
        if not already_in_tx:
            transaction = connection.transaction()
            await transaction.start()
            self._transaction = transaction
        cursor_error: BaseException | None = None
        try:
            if self._timeout is not None:
                self._cursor = await connection.cursor(self._sql, *self._parameters, timeout=self._timeout)
            else:
                self._cursor = await connection.cursor(self._sql, *self._parameters)
        except BaseException as exc:
            cursor_error = exc
        if cursor_error is None:
            return
        transaction = self._transaction
        self._transaction = None
        if transaction is not None:
            rollback_failed = False
            try:
                await transaction.rollback()
            except BaseException:
                rollback_failed = True
            if rollback_failed:
                with contextlib.suppress(Exception):
                    await connection.close()
        raise cursor_error


def _cache_hit_timeout(statement_config: "StatementConfig") -> "float | None":
    """Return the per-statement timeout configured in the statement execution arguments."""
    options = statement_config.execution_args
    if not options:
        return None
    if "timeout" in options:
        value = options["timeout"]
        return float(value) if value is not None else None
    if "command_timeout" in options:
        value = options["command_timeout"]
        return float(value) if value is not None else None
    return None


def _convert_datetime_param(value: Any) -> Any:
    """Convert datetime parameter, handling ISO strings."""

    if isinstance(value, str):
        return dt.datetime.fromisoformat(value)
    return value


def _convert_date_param(value: Any) -> Any:
    """Convert date parameter, handling ISO strings."""

    if isinstance(value, str):
        return dt.date.fromisoformat(value)
    return value


def _convert_time_param(value: Any) -> Any:
    """Convert time parameter, handling ISO strings."""

    if isinstance(value, str):
        return dt.time.fromisoformat(value)
    return value


def _custom_type_coercions() -> "dict[type, Callable[[Any], Any]]":
    """Return custom type coercions for AsyncPG."""

    return {
        dt.datetime: _convert_datetime_param,
        dt.date: _convert_date_param,
        dt.time: _convert_time_param,
        **build_uuid_coercions(native=True),
    }


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonEncoder:
    __slots__ = ("_encoder",)

    def __init__(self, encoder: "Callable[[Any], str]") -> None:
        self._encoder = encoder

    def __call__(self, value: Any) -> bytes:
        return _encode_json_payload(value, self._encoder)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonDecoder:
    __slots__ = ("_decoder",)

    def __init__(self, decoder: "Callable[[str], Any]") -> None:
        self._decoder = decoder

    def __call__(self, value: Any) -> Any:
        return _decode_json_payload(value, self._decoder)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonbEncoder:
    __slots__ = ("_encoder",)

    def __init__(self, encoder: "Callable[[Any], str]") -> None:
        self._encoder = encoder

    def __call__(self, value: Any) -> bytes:
        return _encode_jsonb_payload(value, self._encoder)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonbDecoder:
    __slots__ = ("_decoder",)

    def __init__(self, decoder: "Callable[[str], Any]") -> None:
        self._decoder = decoder

    def __call__(self, value: Any) -> Any:
        return _decode_jsonb_payload(value, self._decoder)


def _encode_json_payload(value: Any, encoder: "Callable[[Any], str]") -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw_bytes = value.tobytes() if isinstance(value, memoryview) else bytes(value)
        if raw_bytes.startswith(_JSONB_BINARY_VERSION):
            return raw_bytes[1:]
        return raw_bytes

    encoded: Any = encoder(value)
    if isinstance(encoded, bytes):
        return encoded[1:] if encoded.startswith(_JSONB_BINARY_VERSION) else encoded
    if isinstance(encoded, bytearray):
        raw_encoded = bytes(encoded)
        return raw_encoded[1:] if raw_encoded.startswith(_JSONB_BINARY_VERSION) else raw_encoded
    if isinstance(encoded, memoryview):
        raw_encoded = encoded.tobytes()
        return raw_encoded[1:] if raw_encoded.startswith(_JSONB_BINARY_VERSION) else raw_encoded
    return str(encoded).encode("utf-8")


def _decode_json_payload(value: Any, decoder: "Callable[[str], Any]") -> Any:
    if isinstance(value, str):
        return decoder(value)
    if isinstance(value, memoryview):
        value = value.tobytes()
    return decoder(bytes(value).decode("utf-8"))


def _encode_jsonb_payload(value: Any, encoder: "Callable[[Any], str]") -> bytes:
    payload = _encode_json_payload(value, encoder)
    if payload.startswith(_JSONB_BINARY_VERSION):
        return payload
    return _JSONB_BINARY_VERSION + payload


def _decode_jsonb_payload(value: Any, decoder: "Callable[[str], Any]") -> Any:
    if isinstance(value, str):
        return decoder(value)
    if isinstance(value, memoryview):
        value = value.tobytes()
    payload = bytes(value)
    if payload.startswith(_JSONB_BINARY_VERSION):
        payload = payload[1:]
    return decoder(payload.decode("utf-8"))


def _create_postgres_error(
    error: Any, code: "str | None", error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a SQLSpec exception from an asyncpg error.

    Args:
        error: The original asyncpg exception
        code: PostgreSQL SQLSTATE error code
        error_class: The SQLSpec exception class to instantiate
        description: Human-readable description of the error type

    Returns:
        A new SQLSpec exception instance with the original as its cause
    """
    redacted = redact_connection_secrets(str(error))
    msg = f"PostgreSQL {description} [{code}]: {redacted}" if code else f"PostgreSQL {description}: {redacted}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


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
        error,
        (
            ImproperConfigurationError,
            MissingDependencyError,
            ValueError,
            TypeError,
            KeyError,
            AsyncpgPostgresError,
            AsyncpgInterfaceError,
        ),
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

    alloydb_exc_mod = sys.modules.get("google.cloud.alloydbconnector.exceptions")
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


driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()
