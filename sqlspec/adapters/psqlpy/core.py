"""psqlpy adapter compiled helpers."""

import contextlib
import datetime as dt
import decimal
import re
import uuid
from collections.abc import Mapping
from functools import lru_cache
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, cast, final

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import exp
from sqlglot.errors import ParseError

from sqlspec.adapters.psqlpy._typing import (
    PSQLPY_JSONB,
    ConnRecyclingMethod,
    LoadBalanceHosts,
    PsqlpyBaseConnectionError,
    PsqlpyBaseConnectionPoolError,
    PsqlpyConnectionExecuteError,
    PsqlpyDatabaseError,
    PsqlpyDataError,
    PsqlpyError,
    PsqlpyIntegrityError,
    PsqlpyOperationalError,
    SslMode,
    TargetSessionAttrs,
)
from sqlspec.adapters.psqlpy.type_converter import coerce_pgvector
from sqlspec.core.cache import CachedQuery
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
    resolve_runtime_statement_config,
)
from sqlspec.core.parameters._declared import register_param_wrapper
from sqlspec.core.parameters._processor import type_coercion_dispatcher, type_coercion_fallbacks
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle, ParameterStyleConfig
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.sqlcommenter import split_sqlcomment
from sqlspec.core.type_converter import build_nested_decimal_normalizer, build_uuid_coercions, hash_callable
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    ReadOnlyTransactionError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    _classify_timeout_or_cancellation,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.typing import PGVECTOR_INSTALLED, Empty
from sqlspec.utils._config_aliases import pop_alias
from sqlspec.utils.config_tools import normalize_connection_config
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import quote_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_query_result_metadata
from sqlspec.utils.uuids import uuid_from_string

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.statement import SQL, StatementConfig

__all__ = (
    "PsqlpyStreamSource",
    "apply_driver_features",
    "build_connection_config",
    "build_postgres_extension_probe_names",
    "build_postgres_storage_params_sql",
    "build_profile",
    "build_statement_config",
    "coerce_json_columns",
    "coerce_numeric_for_write",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "execute_cache_hit",
    "execute_many_cache_hit",
    "execute_raw_select_hit",
    "extract_rows_affected",
    "fetch_dml_rowcount",
    "format_execute_many_parameters",
    "format_table_identifier",
    "get_parameter_casts",
    "is_postgres_extension_active",
    "prepare_parameters_with_casts",
    "resolve_postgres_extension_state",
    "resolve_runtime_statement_config",
    "split_schema_and_table",
    "unwrap_encoded_json_parameters",
)


_JSON_CASTS: Final[frozenset[str]] = frozenset({"JSON", "JSONB"})
_TIMESTAMP_CASTS: Final[frozenset[str]] = frozenset({
    "TIMESTAMP",
    "TIMESTAMPTZ",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP WITHOUT TIME ZONE",
})
_UUID_CASTS: Final[frozenset[str]] = frozenset({"UUID"})
_DECIMAL_NORMALIZER: Final = build_nested_decimal_normalizer(mode="float")
PSQLPY_STATUS_REGEX: Final["re.Pattern[str]"] = re.compile(r"\A([A-Z]+)(?:\s+(\d+))?\s+(\d+)\Z", re.IGNORECASE)
_DML_COUNT_CTE_ALIAS: Final = "_sqlspec_affected"
_encoded_json_emitted: bool = False
_DML_COUNT_COLUMN: Final = "_sqlspec_rows_affected"
_DML_COUNT_QUERY_CACHE_SIZE: Final = 1024
_CAST_DIALECTS: Final[frozenset[str]] = frozenset({"postgres", "postgresql", "pgvector", "paradedb", "pg_textsearch"})
_PASSTHROUGH_WRITE_SCALARS: Final[frozenset[type[Any]]] = frozenset({int, str, bool, bytes, type(None)})
_PASSTHROUGH_READ_SCALARS: Final[frozenset[type[Any]]] = frozenset({
    int,
    str,
    bool,
    bytes,
    float,
    decimal.Decimal,
    type(None),
})

logger: Final = get_logger("sqlspec.adapters.psqlpy.core")
_NUMERIC_COERCE_TYPES: Final["tuple[type[Any], ...]"] = (float, decimal.Decimal, list, tuple)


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
    """Create the psqlpy driver parameter profile."""
    coercions: dict[type, Callable[[Any], Any]] = build_uuid_coercions(native=True)
    return DriverParameterProfile(
        name="Psqlpy",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_DOLLAR, ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.NUMERIC,
        supported_execution_styles={ParameterStyle.NUMERIC},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=coercions,
        default_dialect="postgres",
    )


def build_statement_config(
    *, json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> "StatementConfig":
    """Construct the psqlpy statement configuration with optional JSON codecs."""
    serializer = json_serializer or to_json
    deserializer = json_deserializer or from_json
    profile = driver_profile
    base_config = build_statement_config_from_profile(
        profile, json_serializer=serializer, json_deserializer=deserializer
    )
    parameter_config = _parameter_config(base_config.parameter_config, serializer)
    return base_config.replace(parameter_config=parameter_config)


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build normalized connection configuration resolving parameter aliases for psqlpy.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Dictionary with connection parameters.
    """
    normalized = normalize_connection_config(connection_config)
    config = {key: value for key, value in normalized.items() if value is not None}
    dsn = pop_alias(config, ("dsn", "conninfo", "url", "connection_string"))
    if dsn is not None:
        config["dsn"] = dsn
    db_name = pop_alias(config, ("db_name", "database", "dbname", "db"))
    if db_name is not None:
        config["db_name"] = db_name
    username = pop_alias(config, ("username", "user"))
    if username is not None:
        config["username"] = username
    enum_fields = (
        (
            "ssl_mode",
            SslMode,
            {
                "disable": SslMode.Disable,
                "allow": SslMode.Allow,
                "prefer": SslMode.Prefer,
                "require": SslMode.Require,
                "verify-ca": SslMode.VerifyCa,
                "verify_ca": SslMode.VerifyCa,
                "verify-full": SslMode.VerifyFull,
                "verify_full": SslMode.VerifyFull,
            },
        ),
        (
            "conn_recycling_method",
            ConnRecyclingMethod,
            {
                "clean": ConnRecyclingMethod.Clean,
                "fast": ConnRecyclingMethod.Fast,
                "verified": ConnRecyclingMethod.Verified,
            },
        ),
        (
            "target_session_attrs",
            TargetSessionAttrs,
            {
                "any": TargetSessionAttrs.Any,
                "read-write": TargetSessionAttrs.ReadWrite,
                "primary": TargetSessionAttrs.ReadWrite,
                "read-only": TargetSessionAttrs.ReadOnly,
                "standby": TargetSessionAttrs.ReadOnly,
            },
        ),
        (
            "load_balance_hosts",
            LoadBalanceHosts,
            {"disable": LoadBalanceHosts.Disable, "random": LoadBalanceHosts.Random},
        ),
    )
    for key, enum_type, choices in enum_fields:
        value = config.get(key)
        if value is None or isinstance(value, enum_type):
            continue
        if not isinstance(value, str) or value.lower() not in choices:
            msg = f"Invalid {key}: {value!r}"
            raise ImproperConfigurationError(msg)
        config[key] = choices[value.lower()]
    if "auth_token_provider" in config:
        if config["auth_token_provider"] is None:
            config.pop("auth_token_provider", None)
        elif "dsn" in config:
            msg = (
                "auth_token_provider cannot be combined with 'dsn' in psqlpy because "
                "psqlpy ignores 'password' when 'dsn' is set; use host, port, username, and db_name instead."
            )
            raise ImproperConfigurationError(msg)
    return config


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply psqlpy driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    serializer = features.get("json_serializer", to_json)
    deserializer = features.get("json_deserializer", from_json)
    features.setdefault("json_serializer", serializer)
    features.setdefault("json_deserializer", deserializer)
    features.setdefault("enable_cast_detection", True)
    features.setdefault("enable_pgvector", PGVECTOR_INSTALLED)
    features.setdefault("enable_paradedb", True)
    features.setdefault("enable_pg_textsearch", True)
    raw_pooler_mode = features.get("pooler_mode")
    if raw_pooler_mode is None:
        features["pooler_mode"] = "session"
    else:
        normalized_mode = str(raw_pooler_mode).lower()
        if normalized_mode not in {"session", "transaction", "statement", "auto"}:
            msg = (
                f"Invalid pooler_mode: {raw_pooler_mode!r}. Expected 'session', 'transaction', 'statement', or 'auto'."
            )
            raise ImproperConfigurationError(msg)
        features["pooler_mode"] = "session" if normalized_mode == "auto" else normalized_mode
    features.setdefault("direct_dsn", None)
    features.setdefault("enable_alloydb_columnar", False)

    base_config = build_statement_config_from_profile(
        driver_profile, json_serializer=serializer, json_deserializer=deserializer
    )
    parameter_config = _parameter_config(base_config.parameter_config, serializer)
    statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def collect_rows(query_result: Any | None) -> "tuple[list[dict[str, Any]], list[str]]":
    """Collect psqlpy rows and column names.

    Args:
        query_result: Result returned from cursor.fetch().

    Returns:
        Tuple of (rows, column_names).
    """
    if not query_result:
        return [], []

    if isinstance(query_result, list):
        dict_rows = cast("list[dict[str, Any]]", query_result)
    else:
        try:
            dict_rows = cast("list[dict[str, Any]]", query_result.result())
        except Exception as exc:
            if "type: void" in str(exc):
                return [], []
            raise
    if not dict_rows:
        return [], []
    return dict_rows, list(dict_rows[0])


@mypyc_attr(allow_interpreted_subclasses=False)
class PsqlpyStreamSource:
    """Compiled async chunk source streaming dict rows from a psqlpy server-side cursor.

    Outside a caller transaction the cursor is declared inside a stream-owned
    transaction, which is committed on close and rolled back on failure. Inside
    one the cursor is declared on the connection and the caller's transaction is
    left untouched.
    """

    __slots__ = ("_chunk_size", "_connection", "_cursor", "_driver", "_parameters", "_sql", "_transaction")

    def __init__(self, driver: Any, sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._connection: Any = None
        self._cursor: Any = None
        self._transaction: Any = None

    async def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        await self._driver._run_with_exception_handler(handler, self._start)
        self._driver._check_pending_exception(handler)

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        handler = self._driver.handle_database_exceptions()
        query_result = await self._driver._run_with_exception_handler(handler, self._cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if query_result is None:
            return []
        return cast("list[dict[str, Any]]", query_result.result())

    async def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        transaction = self._transaction
        self._transaction = None
        connection = self._connection
        self._connection = None
        if self._driver.connection is not connection:
            return
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()
        if transaction is not None:
            finish_error: Exception | None = None
            try:
                if error:
                    await transaction.rollback()
                else:
                    await transaction.commit()
            except Exception as exc:
                finish_error = exc
            if finish_error is not None:
                with contextlib.suppress(Exception):
                    await transaction.rollback()

    async def _start(self) -> None:
        connection = self._driver.connection
        self._connection = connection
        if self._driver._connection_in_transaction():
            cursor = connection.cursor(self._sql, self._parameters, array_size=self._chunk_size)
            await cursor.start()
            self._cursor = cursor
            return
        transaction = connection.transaction()
        await transaction.begin()
        self._transaction = transaction
        start_error: BaseException | None = None
        try:
            cursor = transaction.cursor(self._sql, self._parameters, array_size=self._chunk_size)
            await cursor.start()
            self._cursor = cursor
        except BaseException as exc:
            start_error = exc
        if start_error is not None:
            self._transaction = None
            with contextlib.suppress(Exception):
                await transaction.rollback()
            raise start_error


def coerce_numeric_for_write(value: Any) -> Any:
    if isinstance(value, float):
        return decimal.Decimal(str(value))
    if isinstance(value, list):
        coerced_list: list[Any] | None = None
        for index, item in enumerate(value):
            coerced_item = coerce_numeric_for_write(item)
            if coerced_list is None:
                if coerced_item is item:
                    continue
                coerced_list = list(value[:index])
            coerced_list.append(coerced_item)
        return value if coerced_list is None else coerced_list
    if isinstance(value, tuple):
        coerced_tuple: list[Any] | None = None
        for index, item in enumerate(value):
            coerced_item = coerce_numeric_for_write(item)
            if coerced_tuple is None:
                if coerced_item is item:
                    continue
                coerced_tuple = list(value[:index])
            coerced_tuple.append(coerced_item)
        return value if coerced_tuple is None else tuple(coerced_tuple)
    return value


def coerce_json_columns(
    records: "list[tuple[Any, ...]]",
    columns: "list[str]",
    json_columns: "set[str]",
    *,
    deserializer: "Callable[[str], Any]" = from_json,
) -> "list[tuple[Any, ...]]":
    """Parse JSON text into objects for destination columns typed json or jsonb.

    psqlpy binds a value by the destination column type, so a JSON column needs
    a dict or list rather than the text an Arrow string column carries. Only the
    columns the database reports as JSON are converted, because converting a
    JSON-looking string bound for a text column would break it.

    Args:
        records: Row tuples in column order.
        columns: Destination column names, positionally aligned with the rows.
        json_columns: Names of destination columns typed json or jsonb.
        deserializer: JSON decoder callable.

    Returns:
        The rows, with JSON column values decoded.
    """
    if not json_columns:
        return records
    indexes = [index for index, name in enumerate(columns) if name in json_columns]
    if not indexes:
        return records
    coerced: list[tuple[Any, ...]] = []
    for record in records:
        row = list(record)
        for index in indexes:
            row[index] = _decode_arrow_json_column_value(row[index], deserializer=deserializer)
        coerced.append(tuple(row))
    return coerced


def split_schema_and_table(identifier: str) -> "tuple[str | None, str]":
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    if len(parts) == 1:
        return None, parts[0]
    schema_name = ".".join(parts[:-1])
    table_name = parts[-1]
    if not table_name:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    return schema_name or None, table_name


def extract_rows_affected(result: Any) -> int:
    """Extract rows affected from psqlpy results."""
    try:
        if has_query_result_metadata(result):
            if result.tag:
                return _parse_psqlpy_command_tag(result.tag)
            if result.status:
                return _parse_psqlpy_command_tag(result.status)
        if isinstance(result, str):
            return _parse_psqlpy_command_tag(result)
    except Exception as error:
        logger.debug("Failed to parse psqlpy command tag: %s", error)
    return 0


_EMPTY_PARAMETER_CASTS: Final[Mapping[int, str]] = MappingProxyType({})


def get_parameter_casts(statement: "SQL | CachedQuery") -> "Mapping[int, str]":
    """Get parameter cast metadata from a SQLSpec statement."""
    if isinstance(statement, CachedQuery):
        return statement.parameter_casts
    state = statement.get_processed_state()
    return _EMPTY_PARAMETER_CASTS if state is Empty or not state.parameter_casts else state.parameter_casts


def prepare_parameters_with_casts(
    parameters: Any, parameter_casts: "Mapping[int, str]", statement_config: "StatementConfig"
) -> Any:
    """Prepare parameters with cast-aware type coercion."""
    params_type = type(parameters)
    if params_type is list or params_type is tuple or isinstance(parameters, (list, tuple)):
        if not parameters:
            return parameters
        param_config = statement_config.parameter_config
        type_map = param_config.type_coercion_map
        fallbacks = type_coercion_fallbacks(type_map) if type_map else ()
        dispatcher = type_coercion_dispatcher(fallbacks) if fallbacks else None
        unwrap_markers = _encoded_json_emitted
        coerced: list[Any] | None = None
        if not parameter_casts:
            if not type_map or dispatcher is None:
                return unwrap_encoded_json_parameters(parameters) if unwrap_markers else parameters
            for idx, param in enumerate(parameters):
                exact_converter = type_map.get(type(param))
                if exact_converter is not None:
                    prepared_value = exact_converter(param)
                else:
                    fallback_converter = dispatcher.get(param)
                    prepared_value = fallback_converter(param) if fallback_converter is not None else param
                if unwrap_markers and type(prepared_value) is _EncodedJsonStr:
                    prepared_value = str(prepared_value)
                if prepared_value is not param and coerced is None:
                    coerced = list(parameters[:idx])
                if coerced is not None:
                    coerced.append(prepared_value)
        else:
            serializer = param_config.json_serializer or to_json
            for idx, param in enumerate(parameters, start=1):
                cast_type = parameter_casts.get(idx, "")
                prepared_value = param
                if type_map and dispatcher is not None:
                    exact_converter = type_map.get(type(prepared_value))
                    if exact_converter is not None:
                        prepared_value = exact_converter(prepared_value)
                    else:
                        fallback_converter = dispatcher.get(prepared_value)
                        if fallback_converter is not None:
                            prepared_value = fallback_converter(prepared_value)
                if cast_type:
                    prepared_value = _coerce_parameter_for_cast(prepared_value, cast_type, serializer)
                elif unwrap_markers and type(prepared_value) is _EncodedJsonStr:
                    prepared_value = str(prepared_value)
                if prepared_value is not param and coerced is None:
                    coerced = list(parameters[: idx - 1])
                if coerced is not None:
                    coerced.append(prepared_value)

        if coerced is not None:
            return tuple(coerced) if params_type is tuple or isinstance(parameters, tuple) else coerced
        return parameters
    return parameters


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map psqlpy exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    psqlpy doesn't expose SQLSTATE codes directly, so we rely on message-based
    pattern matching for exception classification.

    Mapped Exceptions:
        * Integrity constraint violations (UniqueViolationError, ForeignKeyViolationError, etc.)
        * Transaction/serialization errors (DeadlockError, SerializationConflictError)
        * ConnectionTimeoutError / DatabaseConnectionError: connection errors
        * QueryTimeoutError and OperationCancelledError
        * PermissionDeniedError: permission denied, authentication failed
        * DataError: data conversion and formatting errors
        * SQLParsingError: syntax/parse errors

    Args:
        error: The psqlpy exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    error_msg = str(error).lower()
    if getattr(error, "sqlstate", None) == "25006" or any(
        value in error_msg for value in ("25006", "read-only transaction", "read-only sql transaction")
    ):
        return _create_postgres_error(error, ReadOnlyTransactionError, "read-only transaction")

    if isinstance(error, (PsqlpyDataError, TypeError)):
        return _create_postgres_error(error, DataError, "data error")

    if "syntax error" in error_msg or "parse error" in error_msg:
        return _create_postgres_error(error, SQLParsingError, "SQL syntax error")

    if "unique constraint" in error_msg or "duplicate key value" in error_msg:
        return _create_postgres_error(error, UniqueViolationError, "unique constraint violation")
    if "foreign key constraint" in error_msg:
        return _create_postgres_error(error, ForeignKeyViolationError, "foreign key constraint violation")
    if "not-null constraint" in error_msg or ("null value in column" in error_msg and "violates not-null" in error_msg):
        return _create_postgres_error(error, NotNullViolationError, "not-null constraint violation")
    if "check constraint" in error_msg:
        return _create_postgres_error(error, CheckViolationError, "check constraint violation")
    if "constraint" in error_msg:
        return _create_postgres_error(error, IntegrityError, "integrity constraint violation")

    if "deadlock" in error_msg:
        return _create_postgres_error(error, DeadlockError, "deadlock detected")
    if "serialization failure" in error_msg or "could not serialize" in error_msg:
        return _create_postgres_error(error, SerializationConflictError, "serialization failure")

    if (
        "connection" in error_msg
        or "could not connect to server" in error_msg
        or "broken pipe" in error_msg
        or "failed to connect" in error_msg
    ):
        if "timeout" in error_msg or "timed out" in error_msg:
            return _create_postgres_error(error, ConnectionTimeoutError, "connection timeout")
        return _create_postgres_error(error, DatabaseConnectionError, "connection error")

    if error_class := _classify_timeout_or_cancellation(error_msg):
        return _create_postgres_error(error, error_class, "query terminated")

    if "permission denied" in error_msg or "insufficient privilege" in error_msg:
        return _create_postgres_error(error, PermissionDeniedError, "permission denied")
    if "authentication failed" in error_msg or "no password supplied" in error_msg:
        return _create_postgres_error(error, PermissionDeniedError, "authentication error")

    if isinstance(error, PsqlpyOperationalError):
        return _create_postgres_error(error, OperationalError, "operational error")
    if isinstance(error, PsqlpyIntegrityError):
        return _create_postgres_error(error, IntegrityError, "integrity constraint violation")
    if isinstance(error, (PsqlpyBaseConnectionError, PsqlpyBaseConnectionPoolError, PsqlpyConnectionExecuteError)):
        if "timeout" in error_msg or "timed out" in error_msg:
            return _create_postgres_error(error, ConnectionTimeoutError, "connection timeout")
        return _create_postgres_error(error, DatabaseConnectionError, "connection error")

    return _create_postgres_error(error, SQLSpecError, "database error")


def format_table_identifier(identifier: str) -> str:
    schema_name, table_name = split_schema_and_table(identifier)
    if schema_name:
        return f"{quote_identifier(schema_name)}.{quote_identifier(table_name)}"
    return quote_identifier(table_name)


def unwrap_encoded_json_parameters(parameters: Any, *, is_many: bool = False) -> Any:
    """Convert internal pre-encoded JSON scalar wrappers back into plain ``str`` values."""
    if not _encoded_json_emitted:
        return parameters
    params_type = type(parameters)
    if params_type is not list and params_type is not tuple and not isinstance(parameters, (list, tuple)):
        return parameters
    if is_many:
        coerced_sets: list[Any] | None = None
        for idx, param_set in enumerate(parameters):
            row_type = type(param_set)
            if row_type is list or row_type is tuple or isinstance(param_set, (list, tuple)):
                coerced_row: list[Any] | None = None
                for col_idx, item in enumerate(param_set):
                    if type(item) is _EncodedJsonStr:
                        if coerced_row is None:
                            coerced_row = list(param_set[:col_idx])
                        coerced_row.append(str(item))
                    elif coerced_row is not None:
                        coerced_row.append(item)
                if coerced_row is not None:
                    if coerced_sets is None:
                        coerced_sets = list(parameters[:idx])
                    coerced_sets.append(
                        tuple(coerced_row) if row_type is tuple or isinstance(param_set, tuple) else coerced_row
                    )
                    continue
            if coerced_sets is not None:
                coerced_sets.append(param_set)
        if coerced_sets is None:
            return parameters
        return tuple(coerced_sets) if params_type is tuple or isinstance(parameters, tuple) else coerced_sets
    coerced: list[Any] | None = None
    for idx, item in enumerate(parameters):
        if type(item) is _EncodedJsonStr:
            if coerced is None:
                coerced = list(parameters[:idx])
            coerced.append(str(item))
        elif coerced is not None:
            coerced.append(item)
    if coerced is None:
        return parameters
    return tuple(coerced) if params_type is tuple or isinstance(parameters, tuple) else coerced


def format_execute_many_parameters(parameters: Any, *, coerce_numeric: bool) -> "list[list[Any]]":
    """Normalize execute_many parameters for psqlpy.

    Args:
        parameters: Prepared parameter payload.
        coerce_numeric: Whether numeric write coercion should be applied.

    Returns:
        Parameter payload normalized to ``list[list[Any]]``.
    """
    if not parameters:
        return []

    if (
        isinstance(parameters, list)
        and not coerce_numeric
        and all(isinstance(param_set, list) for param_set in parameters)
    ):
        return cast("list[list[Any]]", parameters)

    if isinstance(parameters, (list, tuple)):
        formatted: list[list[Any]] = []
        append = formatted.append
        for param_set in parameters:
            append(_format_execute_many_param_set(param_set, coerce_numeric=coerce_numeric))
        return formatted

    return [_format_execute_many_param_set(parameters, coerce_numeric=coerce_numeric)]


async def fetch_dml_rowcount(connection: Any, sql: str, params: Any, unprepared: bool) -> "int | None":
    """Execute one DML statement through a counting query and return its exact affected-row count.

    Args:
        connection: psqlpy connection to execute on.
        sql: Wire SQL of the DML statement, with any trailing sqlcommenter block.
        params: Positional parameters for the statement.
        unprepared: Whether the statement runs without a server-side prepared statement.

    Returns:
        The affected-row count, or None when the statement cannot be wrapped in a counting query.

    Raises:
        SQLSpecError: If the counting query returns anything other than one non-negative integer.
    """
    base_sql, comment_suffix = split_sqlcomment(sql)
    count_sql = _dml_count_query(base_sql)
    if count_sql is None:
        return None
    wire_count_sql = f"{count_sql} {comment_suffix}" if comment_suffix else count_sql
    count_result = (
        await connection.fetch(wire_count_sql, params, prepared=False)
        if unprepared
        else await connection.fetch(wire_count_sql, params)
    )
    count_rows, _ = collect_rows(count_result)
    if len(count_rows) != 1 or set(count_rows[0]) != {_DML_COUNT_COLUMN}:
        msg = "psqlpy DML row count query returned an invalid result"
        raise SQLSpecError(msg)
    rows_affected = count_rows[0][_DML_COUNT_COLUMN]
    if type(rows_affected) is not int or rows_affected < 0:
        msg = "psqlpy DML row count query returned an invalid count"
        raise SQLSpecError(msg)
    return rows_affected


async def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[dict[str, Any], bool]",
) -> "SQLResult | None":
    """Execute a cached statement on a psqlpy connection and build its result.

    Statements are declined when cast detection is disabled or the statement
    dialect is not a PostgreSQL dialect.

    Args:
        connection: psqlpy connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying parameter coercion and rebuilding the result statement.
        state: Driver feature flags of the owning session and whether it runs statements unprepared.

    Returns:
        The statement result, or None when the statement is declined.

    Raises:
        SQLSpecError: Mapped from any psqlpy error the statement raises.
    """
    driver_features, unprepared = state
    if (
        not driver_features.get("enable_cast_detection", True)
        or (statement_config.dialect or "postgres") not in _CAST_DIALECTS
    ):
        return None
    operation_type = cached.operation_type
    compiled_sql = cached.compiled_sql
    try:
        fast_args = _passthrough_scalar_args(
            params, cached.parameter_casts, statement_config, is_select=operation_type == "SELECT"
        )
        if fast_args is not None:
            args: Any = fast_args
        else:
            prepared: Any = prepare_parameters_with_casts(params, cached.parameter_casts, statement_config)
            if operation_type != "SELECT":
                prepared = coerce_numeric_for_write(prepared)
            args = (
                tuple(prepared)
                if isinstance(prepared, (list, tuple))
                else tuple(prepared.values())
                if isinstance(prepared, dict)
                else ()
            )
        if cached.operation_profile.returns_rows:
            query_result = (
                await connection.fetch(compiled_sql, args, prepared=False)
                if unprepared
                else await connection.fetch(compiled_sql, args)
            )
            dict_rows, column_names = collect_rows(query_result)
            return SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                compiled_sql,
                params,
                cast("list[Any]", dict_rows),
                column_names,
                len(dict_rows),
                "dict",
                None,
            )
        if operation_type in {"INSERT", "UPDATE", "DELETE"}:
            rows_affected = await fetch_dml_rowcount(connection, compiled_sql, args, unprepared)
            if rows_affected is not None:
                return DMLResult(operation_type, rows_affected)
        result = (
            await connection.execute(compiled_sql, args, prepared=False)
            if unprepared
            else await connection.execute(compiled_sql, args)
        )
        return DMLResult(operation_type, extract_rows_affected(result))
    except (PsqlpyDatabaseError, PsqlpyConnectionExecuteError, PsqlpyError, TypeError) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


async def execute_raw_select_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[dict[str, Any], bool]",
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on psqlpy and return raw dict rows.

    Statements are declined when the statement does not return rows, when cast
    detection is disabled, or when the dialect is not a PostgreSQL dialect.

    Args:
        connection: psqlpy connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying parameter coercion.
        state: Driver feature flags of the owning session and whether it runs unprepared.

    Returns:
        Tuple of ``(data, column_names, "dict")``, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any psqlpy error the statement raises.
    """
    _ = sql
    driver_features, unprepared = state
    if (
        not cached.operation_profile.returns_rows
        or not driver_features.get("enable_cast_detection", True)
        or (statement_config.dialect or "postgres") not in _CAST_DIALECTS
    ):
        return None
    operation_type = cached.operation_type
    compiled_sql = cached.compiled_sql
    try:
        fast_args = _passthrough_scalar_args(
            params, cached.parameter_casts, statement_config, is_select=operation_type == "SELECT"
        )
        if fast_args is not None:
            args: Any = fast_args
        else:
            prepared: Any = prepare_parameters_with_casts(params, cached.parameter_casts, statement_config)
            if operation_type != "SELECT":
                prepared = coerce_numeric_for_write(prepared)
            args = (
                tuple(prepared)
                if isinstance(prepared, (list, tuple))
                else tuple(prepared.values())
                if isinstance(prepared, dict)
                else ()
            )
        query_result = (
            await connection.fetch(compiled_sql, args, prepared=False)
            if unprepared
            else await connection.fetch(compiled_sql, args)
        )
        dict_rows, column_names = collect_rows(query_result)
        return cast("list[Any]", dict_rows), column_names, "dict"
    except (PsqlpyDatabaseError, PsqlpyConnectionExecuteError, PsqlpyError, TypeError) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


async def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[dict[str, Any], bool]",
) -> "SQLResult | None":
    """Execute a cached batch statement directly via ``connection.execute_many``.

    Args:
        connection: psqlpy connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration supplying parameter coercion.
        state: Driver feature flags of the owning session and whether it runs unprepared.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any psqlpy error the statement raises.
    """
    _ = sql
    driver_features, unprepared = state
    if (
        cached.operation_profile.returns_rows
        or not parameter_sets
        or not driver_features.get("enable_cast_detection", True)
        or (statement_config.dialect or "postgres") not in _CAST_DIALECTS
    ):
        return None
    param_list = parameter_sets if isinstance(parameter_sets, list) else list(parameter_sets)
    if not param_list:
        return None
    try:
        prepared_sets: Any = (
            [
                prepare_parameters_with_casts(param_set, cached.parameter_casts, statement_config)
                for param_set in param_list
            ]
            if cached.parameter_casts
            else param_list
        )
        if cached.operation_type != "SELECT":
            prepared_sets = coerce_numeric_for_write(prepared_sets)
        formatted_parameters = format_execute_many_parameters(prepared_sets, coerce_numeric=False)
        if unprepared:
            await connection.execute_many(cached.compiled_sql, formatted_parameters, prepared=False)
        else:
            await connection.execute_many(cached.compiled_sql, formatted_parameters)
        return DMLResult(cached.operation_type, len(formatted_parameters))
    except (PsqlpyDatabaseError, PsqlpyConnectionExecuteError, PsqlpyError, TypeError) as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc


def _passthrough_scalar_args(
    params: Any, parameter_casts: "Mapping[int, str]", statement_config: "StatementConfig", *, is_select: bool
) -> "tuple[Any, ...] | None":
    """Return tuple args directly when parameters are passthrough scalars with no casts."""
    if parameter_casts or _encoded_json_emitted:
        return None
    params_type = type(params)
    if params_type is not tuple and params_type is not list:
        return None
    if not params:
        return ()
    allowed = _PASSTHROUGH_READ_SCALARS if is_select else _PASSTHROUGH_WRITE_SCALARS
    type_map = statement_config.parameter_config.type_coercion_map
    if type_map:
        for value in params:
            value_type = type(value)
            if value_type not in allowed or value_type in type_map:
                return None
    else:
        for value in params:
            if type(value) not in allowed:
                return None
    return params if params_type is tuple else tuple(params)


def _coerce_json_parameter(value: Any, cast_type: str, serializer: "Callable[[Any], str]") -> Any:
    """Serialize JSON parameters according to the detected cast type."""

    if value is None:
        return None
    if type(value) is _EncodedJsonStr:
        return str(value)
    jsonb_type = PSQLPY_JSONB
    if cast_type == "JSONB":
        if jsonb_type is not None and isinstance(value, jsonb_type):
            return value
        if jsonb_type is not None:
            if isinstance(value, dict):
                return jsonb_type(value)
            if isinstance(value, (list, tuple)):
                return jsonb_type(list(value))
    if isinstance(value, tuple):
        return list(value)
    if jsonb_type is not None and isinstance(value, jsonb_type):
        return value
    if isinstance(value, (dict, list)):
        return value
    try:
        serialized_value = serializer(value)
    except Exception as error:
        msg = "Failed to serialize JSON parameter for psqlpy."
        raise with_cause(SQLSpecError(msg), error) from error
    return serialized_value


def _coerce_uuid_parameter(value: Any) -> Any:
    """Convert UUID-compatible parameters to ``uuid.UUID`` instances."""

    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid_from_string(value)
        except ValueError as error:
            msg = "Invalid UUID parameter for psqlpy."
            raise with_cause(SQLSpecError(msg), error) from error
    return value


def _coerce_timestamp_parameter(value: Any) -> Any:
    """Convert ISO-formatted timestamp strings to ``dt.datetime``."""

    if isinstance(value, dt.datetime):
        return value
    if isinstance(value, str):
        normalized_value = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            return dt.datetime.fromisoformat(normalized_value)
        except ValueError as error:
            msg = "Invalid ISO timestamp parameter for psqlpy."
            raise with_cause(SQLSpecError(msg), error) from error
    return value


def _coerce_parameter_for_cast(value: Any, cast_type: str, serializer: "Callable[[Any], str]") -> Any:
    """Apply cast-aware coercion for psqlpy parameters."""

    upper_cast = cast_type.upper()
    if upper_cast in _JSON_CASTS:
        return _coerce_json_parameter(value, upper_cast, serializer)
    if upper_cast in _UUID_CASTS:
        return _coerce_uuid_parameter(value)
    if upper_cast == "VECTOR":
        return coerce_pgvector(value)
    if upper_cast in _TIMESTAMP_CASTS:
        return _coerce_timestamp_parameter(value)
    return value


def _prepare_dict_parameter(value: "dict[str, Any]") -> "dict[str, Any]":
    normalized = _DECIMAL_NORMALIZER(value)
    return normalized if isinstance(normalized, dict) else value


def _prepare_list_parameter(value: "list[Any]") -> "list[Any]":
    normalized = _DECIMAL_NORMALIZER(value)
    return normalized if isinstance(normalized, list) else value


def _prepare_tuple_parameter(value: "tuple[Any, ...]") -> "tuple[Any, ...]":
    normalized = _DECIMAL_NORMALIZER(value)
    if isinstance(normalized, list):
        return tuple(normalized)
    return normalized if isinstance(normalized, tuple) else value


@mypyc_attr(native_class=False)
class _EncodedJsonStr(str):
    """Pre-encoded JSON scalar text emitted by declared JSON or JSONB coercion."""

    __slots__ = ()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PsqlpyDeclaredJsonCoercer:
    """Coerce non-string values declared as JSON or JSONB for psqlpy."""

    __slots__ = ("_serializer",)

    def __init__(self, serializer: "Callable[[Any], str]") -> None:
        self._serializer = serializer

    def __call__(self, value: Any, declared_type: str) -> Any:
        if value is None:
            return None
        if isinstance(value, (dict, list, tuple)):
            normalized = _DECIMAL_NORMALIZER(value)
            return _coerce_json_parameter(normalized, declared_type.upper(), self._serializer)
        if PSQLPY_JSONB is not None and isinstance(value, PSQLPY_JSONB):
            return value
        try:
            serialized = self._serializer(value)
        except Exception as error:
            msg = "Failed to serialize JSON parameter for psqlpy."
            raise with_cause(SQLSpecError(msg), error) from error
        global _encoded_json_emitted
        if not _encoded_json_emitted:
            _encoded_json_emitted = True
        return _EncodedJsonStr(serialized)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _PsqlpyDeclaredJsonCoercer:
            return NotImplemented
        return self._serializer == other._serializer

    def __hash__(self) -> int:
        return hash((_PsqlpyDeclaredJsonCoercer, hash_callable(self._serializer)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_PsqlpyDeclaredJsonCoercer, (self._serializer,))


def _parameter_config(
    base_config: "ParameterStyleConfig", serializer: "Callable[[Any], str]"
) -> "ParameterStyleConfig":
    """Construct parameter configuration for psqlpy.

    Args:
        base_config: Base parameter configuration to extend.
        serializer: JSON serializer used for scalar declared JSON values.

    Returns:
        ParameterStyleConfig with updated type coercions.
    """

    updated_type_map = dict(base_config.type_coercion_map)
    updated_type_map[dict] = _prepare_dict_parameter
    updated_type_map[list] = _prepare_list_parameter
    updated_type_map[tuple] = _prepare_tuple_parameter

    return base_config.replace(
        type_coercion_map=updated_type_map, declared_json_coercer=_PsqlpyDeclaredJsonCoercer(serializer)
    )


def _parse_psqlpy_command_tag(tag: str) -> int:
    """Parse PostgreSQL command tag to extract rows affected.

    Args:
        tag: PostgreSQL command tag string.

    Returns:
        Number of rows affected, 0 if unable to parse.
    """
    if not tag:
        return 0

    match = PSQLPY_STATUS_REGEX.fullmatch(tag.strip())
    if match:
        command = match.group(1).upper()
        if command == "INSERT" and match.group(3):
            return int(match.group(3))
        if command in {"UPDATE", "DELETE"} and match.group(3):
            return int(match.group(3))
    return 0


@lru_cache(maxsize=_DML_COUNT_QUERY_CACHE_SIZE)
def _dml_count_query(sql: str) -> str | None:
    """Build a PostgreSQL query that returns an exact count for one DML statement."""
    try:
        expression = sqlglot.parse_one(sql, dialect="postgres")
    except ParseError:
        return None

    if not isinstance(expression, (exp.Insert, exp.Update, exp.Delete)) or expression.args.get("returning"):
        return None

    existing_with = expression.args.get("with_")
    if existing_with is not None and existing_with.args.get("recursive"):
        return None

    used_aliases = {cte.alias_or_name for cte in expression.find_all(exp.CTE)}
    cte_alias = _DML_COUNT_CTE_ALIAS
    suffix = 1
    while cte_alias in used_aliases:
        cte_alias = f"{_DML_COUNT_CTE_ALIAS}_{suffix}"
        suffix += 1

    if existing_with is not None:
        expression.set("with_", None)

    expression = expression.returning("1", dialect="postgres", copy=False)
    count_expression = exp.alias_(exp.Count(this=exp.Star()), _DML_COUNT_COLUMN, copy=False)
    count_query = exp.select(count_expression, copy=False).from_(cte_alias, copy=False)
    if existing_with is not None:
        count_query.set("with_", existing_with)
    count_query.with_(cte_alias, as_=expression, copy=False)
    return count_query.sql(dialect="postgres", copy=False)


def _create_postgres_error(error: Any, error_class: type[SQLSpecError], description: str) -> SQLSpecError:
    """Create a SQLSpec exception from a psqlpy error.

    Args:
        error: The original psqlpy exception
        error_class: The SQLSpec exception class to instantiate
        description: Human-readable description of the error type

    Returns:
        A new SQLSpec exception instance with the original as its cause
    """
    msg = f"PostgreSQL {description}: {redact_connection_secrets(str(error))}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


def _sequence_needs_numeric_coercion(values: "list[Any] | tuple[Any, ...]") -> bool:
    """Return True when any value in a parameter sequence needs numeric coercion."""
    return any(isinstance(value, _NUMERIC_COERCE_TYPES) for value in values)


def _format_execute_many_param_set(param_set: Any, *, coerce_numeric: bool) -> "list[Any]":
    """Normalize a single execute_many parameter set to list form."""
    if isinstance(param_set, list):
        if not coerce_numeric or not _sequence_needs_numeric_coercion(param_set):
            return param_set
        coerced = coerce_numeric_for_write(param_set)
        if isinstance(coerced, list):
            return coerced
        if isinstance(coerced, tuple):
            return list(coerced)
        return [coerced]

    if isinstance(param_set, tuple):
        if not coerce_numeric or not _sequence_needs_numeric_coercion(param_set):
            return list(param_set)
        coerced = coerce_numeric_for_write(param_set)
        if isinstance(coerced, tuple):
            return list(coerced)
        if isinstance(coerced, list):
            return coerced
        return [coerced]

    if coerce_numeric:
        coerced = coerce_numeric_for_write(param_set)
        if isinstance(coerced, list):
            return coerced
        if isinstance(coerced, tuple):
            return list(coerced)
        return [coerced]

    return [param_set]


def _decode_arrow_json_column_value(value: Any, *, deserializer: "Callable[[str], Any]" = from_json) -> Any:
    """Decode Arrow UTF-8 JSON document cells into dict/list values for psqlpy binary COPY."""
    if not isinstance(value, str):
        return value
    stripped = value.lstrip()
    if not stripped or stripped[0] not in "{[":
        return value
    try:
        decoded = deserializer(value)
    except Exception:
        return value
    return decoded if isinstance(decoded, (dict, list, tuple)) else value


driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()

if PSQLPY_JSONB is not None:
    register_param_wrapper(("json", "jsonb"), PSQLPY_JSONB, unwrap=None)
