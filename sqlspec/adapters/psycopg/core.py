"""psycopg adapter compiled helpers."""

import contextlib
import datetime as dt
from collections.abc import Sized
from typing import TYPE_CHECKING, Any, Final, LiteralString, NamedTuple, cast

from sqlspec.adapters.psycopg._typing import PsycopgComposed, PsycopgIdentifier, PsycopgJson, PsycopgJsonb, PsycopgSQL
from sqlspec.adapters.psycopg._typing import psycopg_errors as pg_errors
from sqlspec.adapters.psycopg._typing import psycopg_module as psycopg
from sqlspec.core.parameters._declared import register_param_wrapper
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.type_converter import build_json_list_converter, build_json_tuple_converter, build_uuid_coercions
from sqlspec.driver._common import ExecutionResult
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
)
from sqlspec.typing import PGVECTOR_INSTALLED
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_guards import has_rowcount, has_sqlstate, resolve_row_format
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.parameters._types import ParameterStyleConfig
    from sqlspec.core.parameters._validator import ParameterValidator
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.stack import StackOperation
    from sqlspec.core.statement import SQL, StatementConfig

__all__ = (
    "OPEN_TRANSACTION_STATUSES",
    "TRANSACTION_STATUS_ACTIVE",
    "TRANSACTION_STATUS_INERROR",
    "TRANSACTION_STATUS_INTRANS",
    "PipelineCursorEntry",
    "PreparedStackOperation",
    "PsycopgAsyncStreamSource",
    "PsycopgSyncStreamSource",
    "apply_driver_features",
    "build_async_pipeline_execution_result",
    "build_copy_from_command",
    "build_pipeline_execution_result",
    "build_postgres_storage_params_sql",
    "build_profile",
    "build_statement_config",
    "build_truncate_command",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "escape_literal_percent",
    "execute_cache_hit",
    "execute_cache_hit_async",
    "execute_many_cache_hit",
    "execute_many_cache_hit_async",
    "execute_raw_select_hit",
    "execute_raw_select_hit_async",
    "execute_with_optional_parameters",
    "execute_with_optional_parameters_async",
    "pipeline_supported",
    "resolve_column_types",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "source_uses_pyformat",
)

_JSON_CAST_TYPES: Final[frozenset[str]] = frozenset({"JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"})
_JSONB_CAST_TYPES: Final[frozenset[str]] = frozenset({"JSONB", "TYPE.JSONB"})
_PSYCOPG_NUMERIC_OID: Final[int] = 1700
_DECIMAL_MAX_PRECISION: Final[int] = 76
_PSYCOPG_OID_TOKENS: Final[dict[int, str]] = {
    16: "bool",
    17: "binary",
    20: "int64",
    21: "int16",
    23: "int32",
    25: "string",
    114: "string",
    700: "float32",
    701: "float64",
    1043: "string",
    1082: "date",
    1083: "time",
    1114: "timestamp",
    1184: "timestamptz",
    1700: "decimal",
    2950: "string",
    3802: "string",
}


TRANSACTION_STATUS_ACTIVE: Final = 1
TRANSACTION_STATUS_INTRANS: Final = 2
TRANSACTION_STATUS_INERROR: Final = 3
OPEN_TRANSACTION_STATUSES: Final[tuple[int, ...]] = (
    TRANSACTION_STATUS_ACTIVE,
    TRANSACTION_STATUS_INTRANS,
    TRANSACTION_STATUS_INERROR,
)


class PreparedStackOperation(NamedTuple):
    """Precompiled stack operation metadata for psycopg pipeline execution."""

    operation_index: int
    operation: "StackOperation"
    statement: "SQL"
    sql: "LiteralString | PsycopgSQL | PsycopgComposed"
    parameters: "tuple[Any, ...] | list[Any] | dict[str, Any] | None"


class PipelineCursorEntry(NamedTuple):
    """Cursor pending result data for psycopg pipeline execution."""

    prepared: "PreparedStackOperation"
    cursor: Any


def pipeline_supported() -> bool:
    """Return True when libpq pipeline support is available."""
    try:
        capabilities = psycopg.capabilities
    except AttributeError:
        return False
    try:
        return bool(capabilities.has_pipeline())
    except Exception:
        return False


def build_copy_from_command(table: str, columns: "list[str]", *, binary: bool = False) -> "PsycopgComposed":
    table_identifier = _compose_table_identifier(table)
    column_sql = PsycopgSQL(", ").join([PsycopgIdentifier(column) for column in columns])
    if binary:
        return PsycopgSQL("COPY {} ({}) FROM STDIN WITH (FORMAT BINARY)").format(table_identifier, column_sql)
    return PsycopgSQL("COPY {} ({}) FROM STDIN").format(table_identifier, column_sql)


def build_truncate_command(table: str) -> "PsycopgComposed":
    return PsycopgSQL("TRUNCATE TABLE {}").format(_compose_table_identifier(table))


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
    """Create the psycopg driver parameter profile."""

    return DriverParameterProfile(
        name="Psycopg",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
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
    """Construct the psycopg statement configuration with optional JSON codecs."""
    serializer = json_serializer or to_json
    deserializer = json_deserializer or from_json
    profile = driver_profile
    parameter_config = _parameter_config(profile, serializer, deserializer)
    base_config = build_statement_config_from_profile(
        profile, json_serializer=serializer, json_deserializer=deserializer
    )
    return base_config.replace(parameter_config=parameter_config)


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply psycopg driver feature defaults to statement config."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    serializer = features.get("json_serializer", to_json)
    deserializer = features.get("json_deserializer", from_json)
    features.setdefault("json_serializer", serializer)
    features.setdefault("json_deserializer", deserializer)
    features.setdefault("enable_pgvector", PGVECTOR_INSTALLED)
    features.setdefault("enable_paradedb", True)
    features.setdefault("enable_pg_textsearch", True)
    features.setdefault("enable_alloydb_columnar", False)
    features.setdefault("enable_pgcopy_binary", False)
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

    parameter_config = _parameter_config(driver_profile, serializer, deserializer)
    statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def collect_rows(fetched_data: "list[Any] | None", description: "list[Any] | None") -> "tuple[list[Any], list[str]]":
    """Collect psycopg rows and column names.

    Args:
        fetched_data: Rows returned from cursor.fetchall().
        description: Cursor description metadata.

    Returns:
        Tuple of (rows, column_names).
    """
    if not description:
        return [], []
    column_names = [col.name for col in description]
    return fetched_data or [], column_names


def execute_with_optional_parameters(cursor: Any, sql: str, parameters: Any) -> None:
    """Execute statement with optional parameters.

    Args:
        cursor: Psycopg cursor object.
        sql: SQL string to execute.
        parameters: Prepared parameters payload.
    """
    if parameters:
        cursor.execute(sql, parameters)
    else:
        cursor.execute(sql)


async def execute_with_optional_parameters_async(cursor: Any, sql: str, parameters: Any) -> None:
    """Execute statement with optional parameters in async mode.

    Args:
        cursor: Psycopg async cursor object.
        sql: SQL string to execute.
        parameters: Prepared parameters payload.
    """
    if parameters:
        await cursor.execute(sql, parameters)
    else:
        await cursor.execute(sql)


class PsycopgSyncStreamSource:
    """Compiled chunk source streaming dict rows from a psycopg server-side named cursor.

    The server-side cursor is declared inside a stream-owned transaction (a savepoint
    when one is already active, a transaction block under autocommit).
    """

    __slots__ = (
        "_chunk_size",
        "_column_names",
        "_column_types_resolver",
        "_connection",
        "_cursor",
        "_driver",
        "_parameters",
        "_sql",
        "_transaction",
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
        self._transaction: Any = None
        self._column_names: list[str] | None = None
        self._column_types_resolver = column_types_resolver
        self.column_types: dict[str, str] | None = None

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
        if self._column_names is None:
            self._column_names = [column.name for column in self._cursor.description]
        return rows_to_dicts(rows, self._column_names)

    def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        transaction = self._transaction
        self._transaction = None
        owned = self._driver.connection is self._connection
        self._connection = None
        if not owned:
            return
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()
        if transaction is not None:
            with contextlib.suppress(Exception):
                if error:
                    transaction.__exit__(RuntimeError, RuntimeError("stream failed"), None)
                else:
                    transaction.__exit__(None, None, None)

    def _start(self) -> None:
        self._connection = self._driver.connection
        transaction = self._connection.transaction()
        transaction.__enter__()
        self._transaction = transaction
        try:
            cursor = self._connection.cursor(name=f"sqlspec_stream_{uuid4().hex}")
            cursor.itersize = self._chunk_size
            execute_with_optional_parameters(cursor, self._sql, self._parameters)
            self._cursor = cursor
            if self._column_types_resolver is not None:
                self.column_types = self._column_types_resolver(cursor.description)
        except BaseException as exc:
            self._transaction = None
            with contextlib.suppress(Exception):
                transaction.__exit__(type(exc), exc, exc.__traceback__)
            raise


class PsycopgAsyncStreamSource:
    """Compiled async chunk source streaming dict rows from a psycopg server-side named cursor.

    The server-side cursor is declared inside a stream-owned transaction (a savepoint
    when one is already active, a transaction block under autocommit).
    """

    __slots__ = (
        "_chunk_size",
        "_column_names",
        "_column_types_resolver",
        "_connection",
        "_cursor",
        "_driver",
        "_parameters",
        "_sql",
        "_transaction",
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
        self._transaction: Any = None
        self._column_names: list[str] | None = None
        self._column_types_resolver = column_types_resolver
        self.column_types: dict[str, str] | None = None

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
        if self._column_names is None:
            self._column_names = [column.name for column in self._cursor.description]
        return rows_to_dicts(rows, self._column_names)

    async def close(self, error: bool = False) -> None:
        cursor = self._cursor
        self._cursor = None
        transaction = self._transaction
        self._transaction = None
        owned = self._driver.connection is self._connection
        self._connection = None
        if not owned:
            return
        if cursor is not None:
            with contextlib.suppress(Exception):
                await cursor.close()
        if transaction is not None:
            with contextlib.suppress(Exception):
                if error:
                    await transaction.__aexit__(RuntimeError, RuntimeError("stream failed"), None)
                else:
                    await transaction.__aexit__(None, None, None)

    async def _start(self) -> None:
        self._connection = self._driver.connection
        transaction = self._connection.transaction()
        await transaction.__aenter__()
        self._transaction = transaction
        start_error: BaseException | None = None
        try:
            cursor = self._connection.cursor(name=f"sqlspec_stream_{uuid4().hex}")
            cursor.itersize = self._chunk_size
            await execute_with_optional_parameters_async(cursor, self._sql, self._parameters)
            self._cursor = cursor
            if self._column_types_resolver is not None:
                self.column_types = self._column_types_resolver(cursor.description)
        except BaseException as exc:
            start_error = exc
        if start_error is not None:
            self._transaction = None
            with contextlib.suppress(Exception):
                await transaction.__aexit__(type(start_error), start_error, start_error.__traceback__)
            raise start_error


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from a psycopg cursor.

    Args:
        cursor: Psycopg cursor with optional rowcount metadata.

    Returns:
        Positive rowcount value or 0 when unknown.
    """

    if not has_rowcount(cursor):
        return 0
    rowcount = cursor.rowcount
    if isinstance(rowcount, int) and rowcount > 0:
        return rowcount
    return 0


def execute_cache_hit(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "SQLResult | None":
    """Execute a cached statement on a psycopg connection and build its result.

    Statements whose compiled SQL holds percent signs other than its parameter
    placeholders are declined.

    Args:
        connection: psycopg connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: Unused executor state.

    Returns:
        The statement result, or None when the statement is declined.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = state
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != (cached.parameter_profile.total_count if params else 0):
        return None
    cursor: Any = None
    try:
        if cached.has_json_cast and params:
            params = _coerce_parameters_with_casts(
                params, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
            )
        cursor = connection.cursor()
        if params:
            cursor.execute(compiled_sql, params)
        else:
            cursor.execute(compiled_sql)
        if not cached.operation_profile.returns_rows:
            return DMLResult(cached.operation_type, resolve_rowcount(cursor))
        fetched = cursor.fetchall()
        data: list[Any] = fetched or []
        description = cursor.description
        column_names: list[str] = [column.name for column in description] if description else []
        return SQLResult.create_cached_select(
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
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()


async def execute_cache_hit_async(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "SQLResult | None":
    """Execute a cached statement on an async psycopg connection and build its result.

    Statements whose compiled SQL holds percent signs other than its parameter
    placeholders are declined.

    Args:
        connection: psycopg connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: Unused executor state.

    Returns:
        The statement result, or None when the statement is declined.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = state
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != (cached.parameter_profile.total_count if params else 0):
        return None
    cursor: Any = None
    error: BaseException | None = None
    result: SQLResult | None = None
    try:
        if cached.has_json_cast and params:
            params = _coerce_parameters_with_casts(
                params, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
            )
        cursor = connection.cursor()
        if params:
            await cursor.execute(compiled_sql, params)
        else:
            await cursor.execute(compiled_sql)
        if not cached.operation_profile.returns_rows:
            result = DMLResult(cached.operation_type, resolve_rowcount(cursor))
        else:
            fetched = await cursor.fetchall()
            data: list[Any] = fetched or []
            description = cursor.description
            column_names: list[str] = [column.name for column in description] if description else []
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
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        error = mapped_error
    except BaseException as cleanup_trigger:
        error = cleanup_trigger
    if cursor is not None:
        with contextlib.suppress(Exception):
            await cursor.close()
    if error is not None:
        raise error
    return result


def execute_raw_select_hit(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on a sync psycopg connection and return raw rows.

    Statements whose compiled SQL holds percent signs other than its parameter
    placeholders are declined.

    Args:
        connection: psycopg connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: Unused executor state.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = (sql, statement_config, state)
    if not cached.operation_profile.returns_rows:
        return None
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != (cached.parameter_profile.total_count if params else 0):
        return None
    cursor: Any = None
    try:
        if cached.has_json_cast and params:
            params = _coerce_parameters_with_casts(
                params, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
            )
        cursor = connection.cursor()
        if params:
            cursor.execute(compiled_sql, params)
        else:
            cursor.execute(compiled_sql)
        fetched = cursor.fetchall()
        data: list[Any] = fetched or []
        description = cursor.description
        column_names: list[str] = [column.name for column in description] if description else []
        return data, column_names, resolve_row_format(data)
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()


async def execute_raw_select_hit_async(
    connection: Any, sql: str, params: Any, cached: "CachedQuery", statement_config: "StatementConfig", state: Any
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on an async psycopg connection and return raw rows.

    Statements whose compiled SQL holds percent signs other than its parameter
    placeholders are declined.

    Args:
        connection: psycopg async connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: Unused executor state.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = (sql, statement_config, state)
    if not cached.operation_profile.returns_rows:
        return None
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != (cached.parameter_profile.total_count if params else 0):
        return None
    cursor: Any = None
    error: BaseException | None = None
    outcome: tuple[list[Any], list[str], RowFormat] | None = None
    try:
        if cached.has_json_cast and params:
            params = _coerce_parameters_with_casts(
                params, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
            )
        cursor = connection.cursor()
        if params:
            await cursor.execute(compiled_sql, params)
        else:
            await cursor.execute(compiled_sql)
        fetched = await cursor.fetchall()
        data: list[Any] = fetched or []
        description = cursor.description
        column_names: list[str] = [column.name for column in description] if description else []
        outcome = (data, column_names, resolve_row_format(data))
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        error = mapped_error
    except BaseException as cleanup_trigger:
        error = cleanup_trigger
    if cursor is not None:
        with contextlib.suppress(Exception):
            await cursor.close()
    if error is not None:
        raise error
    return outcome


def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: Any,
) -> "SQLResult | None":
    """Execute a cached batch statement directly via sync psycopg ``cursor.executemany``.

    Args:
        connection: psycopg connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: Unused executor state.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = (sql, statement_config, state)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != cached.parameter_profile.total_count:
        return None
    param_list = parameter_sets if isinstance(parameter_sets, list) else list(parameter_sets)
    if not param_list:
        return None
    if cached.has_json_cast:
        param_list = _coerce_many_parameters_with_casts(
            param_list, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
        )
    cursor: Any = None
    try:
        cursor = connection.cursor()
        cursor.executemany(compiled_sql, param_list)
        affected_rows = resolve_many_rowcount(cursor, param_list, fallback_count=len(param_list))
        return DMLResult(cached.operation_type, affected_rows)
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()


async def execute_many_cache_hit_async(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: Any,
) -> "SQLResult | None":
    """Execute a cached batch statement directly via async psycopg ``cursor.executemany``.

    Args:
        connection: psycopg async connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: Unused executor state.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any ``psycopg.Error`` the statement raises.
    """
    _ = (sql, statement_config, state)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    compiled_sql = cached.compiled_sql
    if compiled_sql.count("%") != cached.parameter_profile.total_count:
        return None
    param_list = parameter_sets if isinstance(parameter_sets, list) else list(parameter_sets)
    if not param_list:
        return None
    if cached.has_json_cast:
        param_list = _coerce_many_parameters_with_casts(
            param_list, cached.parameter_casts, named_parameters=cached.parameter_profile.named_parameters
        )
    cursor: Any = None
    error: BaseException | None = None
    result: SQLResult | None = None
    try:
        cursor = connection.cursor()
        await cursor.executemany(compiled_sql, param_list)
        affected_rows = resolve_many_rowcount(cursor, param_list, fallback_count=len(param_list))
        result = DMLResult(cached.operation_type, affected_rows)
    except psycopg.Error as exc:
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        error = mapped_error
    except BaseException as cleanup_trigger:
        error = cleanup_trigger
    if cursor is not None:
        with contextlib.suppress(Exception):
            await cursor.close()
    if error is not None:
        raise error
    return result


def resolve_many_rowcount(cursor: Any, parameters: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve rowcount for execute_many operations.

    Prefers the driver-provided rowcount when available, with a fallback to
    the number of parameter sets when the driver reports unknown rowcount.

    Args:
        cursor: Psycopg cursor with optional rowcount metadata.
        parameters: Prepared executemany parameter payload.
        fallback_count: Optional precomputed parameter payload size.

    Returns:
        Positive rowcount value, parameter set count, or 0 when unknown.
    """

    try:
        rowcount = cursor.rowcount
    except AttributeError:
        rowcount = None
    if isinstance(rowcount, int) and rowcount > 0:
        return rowcount
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameters, Sized):
        return len(parameters)
    return 0


def build_pipeline_execution_result(
    statement: "SQL",
    cursor: Any,
    *,
    column_name_resolver: "Callable[[Any], list[str]] | None" = None,
    column_types_resolver: "Callable[[Any], dict[str, str] | None] | None" = None,
) -> "ExecutionResult":
    """Build an ExecutionResult for psycopg pipeline execution.

    Args:
        statement: SQL statement executed by the pipeline.
        cursor: Psycopg cursor holding the pipeline result.
        column_name_resolver: Optional cached column-name resolver.
        column_types_resolver: Optional cursor column-type resolver.

    Returns:
        ExecutionResult representing the pipeline operation.
    """

    if statement.returns_rows() or cursor.description is not None:
        fetched_data = cast("list[Any] | None", cursor.fetchall()) or []
        description = cursor.description
        if column_name_resolver is None:
            fetched_data, column_names = collect_rows(fetched_data, description)
        else:
            column_names = column_name_resolver(description)
        column_types = column_types_resolver(description) if column_types_resolver is not None else None
        row_format = resolve_row_format(fetched_data)
        return ExecutionResult(
            cursor_result=cursor,
            rowcount_override=None,
            special_data=None,
            selected_data=fetched_data,
            column_names=column_names,
            column_types=column_types,
            data_row_count=len(fetched_data),
            statement_count=None,
            successful_statements=None,
            is_script_result=False,
            is_select_result=True,
            is_many_result=False,
            row_format=row_format,
            last_inserted_id=None,
        )

    affected_rows = resolve_rowcount(cursor)
    return ExecutionResult(
        cursor_result=cursor,
        rowcount_override=affected_rows,
        special_data=None,
        selected_data=None,
        column_names=None,
        data_row_count=None,
        statement_count=None,
        successful_statements=None,
        is_script_result=False,
        is_select_result=False,
        is_many_result=False,
        last_inserted_id=None,
    )


async def build_async_pipeline_execution_result(
    statement: "SQL",
    cursor: Any,
    *,
    column_name_resolver: "Callable[[Any], list[str]] | None" = None,
    column_types_resolver: "Callable[[Any], dict[str, str] | None] | None" = None,
) -> "ExecutionResult":
    """Build an ExecutionResult for psycopg async pipeline execution.

    Args:
        statement: SQL statement executed by the pipeline.
        cursor: Psycopg cursor holding the pipeline result.
        column_name_resolver: Optional cached column-name resolver.
        column_types_resolver: Optional cursor column-type resolver.

    Returns:
        ExecutionResult representing the pipeline operation.
    """

    if statement.returns_rows() or cursor.description is not None:
        fetched_data = cast("list[Any] | None", await cursor.fetchall()) or []
        description = cursor.description
        if column_name_resolver is None:
            fetched_data, column_names = collect_rows(fetched_data, description)
        else:
            column_names = column_name_resolver(description)
        column_types = column_types_resolver(description) if column_types_resolver is not None else None
        row_format = resolve_row_format(fetched_data)
        return ExecutionResult(
            cursor_result=cursor,
            rowcount_override=None,
            special_data=None,
            selected_data=fetched_data,
            column_names=column_names,
            column_types=column_types,
            data_row_count=len(fetched_data),
            statement_count=None,
            successful_statements=None,
            is_script_result=False,
            is_select_result=True,
            is_many_result=False,
            row_format=row_format,
            last_inserted_id=None,
        )

    affected_rows = resolve_rowcount(cursor)
    return ExecutionResult(
        cursor_result=cursor,
        rowcount_override=affected_rows,
        special_data=None,
        selected_data=None,
        column_names=None,
        data_row_count=None,
        statement_count=None,
        successful_statements=None,
        is_script_result=False,
        is_select_result=False,
        is_many_result=False,
        last_inserted_id=None,
    )


_EXCEPTION_MAPPING: Final[dict[type[Any], tuple[str, type[SQLSpecError], str]]] = {}

_EXCEPTION_MAPPING_CACHE: Final[dict[type[Any], tuple[str, type[SQLSpecError], str]]] = {}


def resolve_column_types(description: Any) -> "dict[str, str] | None":
    """Map psycopg cursor column OIDs to neutral Arrow type tokens.

    Returns ``None`` when the cursor has no description or reports no
    recognizable OIDs, so callers can pass the result straight through
    without adding a code path for the empty case.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        type_code = getattr(col, "type_code", None)
        if type_code == _PSYCOPG_NUMERIC_OID:
            column_types[col.name] = _numeric_token(col)
        elif type_code is not None:
            token = _PSYCOPG_OID_TOKENS.get(type_code)
            if token is not None:
                column_types[col.name] = token
    return column_types or None


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map psycopg exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. Exact native psycopg exception types (excluding broad ``OperationalError``)
        2. Non-null SQLSTATE code via centralized utility
        3. Inherited psycopg exception type fallback (including ``OperationalError`` with ``sqlstate=None``)
        4. Generic SQLSpecError fallback

    Args:
        error: The psycopg exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    error_type = type(error)
    exact_match = _EXCEPTION_MAPPING.get(error_type) if error_type is not psycopg.OperationalError else None
    if exact_match is not None:
        mapped_error_code, error_class, description = exact_match
        sqlstate_code = getattr(error, "sqlstate", None) or mapped_error_code
        if sqlstate_code == "57014":
            termination_class = _classify_timeout_or_cancellation(str(error)) or OperationalError
            return _create_postgres_error(error, sqlstate_code, termination_class, description)
        if sqlstate_code == "55P03":
            return _create_postgres_error(error, sqlstate_code, QueryTimeoutError, description)
        if sqlstate_code == "25006":
            return _create_postgres_error(error, sqlstate_code, ReadOnlyTransactionError, "read-only transaction")
        if sqlstate_code.startswith("25"):
            return _create_postgres_error(error, sqlstate_code, TransactionError, description)
        return _create_postgres_error(error, sqlstate_code, error_class, description)

    sqlstate_attr = error.sqlstate if has_sqlstate(error) else None
    error_code: str | None = str(sqlstate_attr) if sqlstate_attr is not None else None
    if error_code:
        if error_code == "57014":
            termination_class = _classify_timeout_or_cancellation(str(error)) or OperationalError
            return _create_postgres_error(error, error_code, termination_class, "query terminated")
        if error_code == "55P03":
            return _create_postgres_error(error, error_code, QueryTimeoutError, "lock timeout")
        if error_code == "25006":
            return _create_postgres_error(error, error_code, ReadOnlyTransactionError, "read-only transaction")
        if error_code.startswith("25"):
            return _create_postgres_error(error, error_code, TransactionError, "invalid transaction state")
        exc_class = map_sqlstate_to_exception(error_code)
        if exc_class:
            return _create_postgres_error(error, error_code, exc_class, "database error")

    fallback_error = _EXCEPTION_MAPPING.get(error_type)
    if fallback_error is None:
        fallback_error = _resolve_exception_mapping(error_type)
    if fallback_error is not None:
        mapped_error_code, error_class, description = fallback_error
        sqlstate_code = error_code or mapped_error_code
        return _create_postgres_error(error, sqlstate_code, error_class, description)

    return _create_postgres_error(error, error_code, SQLSpecError, "database error")


def source_uses_pyformat(raw_sql: str, validator: "ParameterValidator") -> bool:
    """Return whether the caller's SQL text used psycopg ``%s`` or ``%(name)s`` placeholders.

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
    sql: str, parameters: Any, validator: "ParameterValidator", *, preserve_percent_escapes: bool = False
) -> str:
    """Escape literal percent characters before driver-side interpolation.

    Args:
        sql: Compiled SQL text using ``%s`` or ``%(name)s`` placeholders.
        parameters: Prepared parameters payload; no escaping happens without parameters.
        validator: Parameter validator used to locate placeholders.
        preserve_percent_escapes: Keep an existing ``%%`` as written. Set when the caller's
            SQL already used pyformat placeholders and therefore escaped literal percents itself.

    Returns:
        SQL text where every literal percent survives psycopg interpolation unchanged.
    """
    if not parameters or "%" not in sql:
        return sql
    keep = {info.position for info in validator.extract_parameters(sql, dialect="postgres")}
    segments: list[str] = []
    copied = 0
    index = sql.find("%")
    while index != -1:
        if preserve_percent_escapes and sql.startswith("%%", index):
            index += 2
        elif index in keep:
            index += 1
        else:
            segments.append(sql[copied:index])
            segments.append("%%")
            index += 1
            copied = index
        index = sql.find("%", index)
    if not segments:
        return sql
    segments.append(sql[copied:])
    return "".join(segments)


def _register_exception_mappings() -> None:
    from sqlspec.typing import import_optional_attr

    pool_timeout = import_optional_attr("psycopg_pool", "PoolTimeout")
    if pool_timeout is not None:
        _EXCEPTION_MAPPING[pool_timeout] = ("", ConnectionTimeoutError, "connection pool timeout")

    _EXCEPTION_MAPPING.update({
        pg_errors.ReadOnlySqlTransaction: ("25006", ReadOnlyTransactionError, "read-only transaction"),
        pg_errors.LockNotAvailable: ("55P03", QueryTimeoutError, "lock not available"),
        pg_errors.UniqueViolation: ("23505", UniqueViolationError, "unique constraint violation"),
        pg_errors.ForeignKeyViolation: ("23503", ForeignKeyViolationError, "foreign key constraint violation"),
        pg_errors.NotNullViolation: ("23502", NotNullViolationError, "not-null constraint violation"),
        pg_errors.CheckViolation: ("23514", CheckViolationError, "check constraint violation"),
        pg_errors.IntegrityError: ("23000", IntegrityError, "integrity constraint violation"),
        pg_errors.DeadlockDetected: ("40P01", DeadlockError, "deadlock detected"),
        pg_errors.SerializationFailure: ("40001", SerializationConflictError, "serialization failure"),
        pg_errors.QueryCanceled: ("57014", OperationCancelledError, "query canceled"),
        pg_errors.InsufficientPrivilege: ("42501", PermissionDeniedError, "insufficient privilege"),
        pg_errors.AdminShutdown: ("57P01", ConnectionTimeoutError, "admin shutdown"),
        pg_errors.CannotConnectNow: ("57P03", ConnectionTimeoutError, "cannot connect now"),
        pg_errors.SyntaxError: ("42601", SQLParsingError, "SQL syntax error"),
        psycopg.OperationalError: ("", DatabaseConnectionError, "operational error"),
        psycopg.DataError: ("", DataError, "data error"),
        psycopg.NotSupportedError: ("", SQLSpecError, "not supported"),
        psycopg.InterfaceError: ("", DatabaseConnectionError, "interface error"),
    })


def _compose_table_identifier(table: str) -> "PsycopgComposed":
    parts = split_qualified_identifier(table, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        msg = "Table name must not be empty"
        raise SQLSpecError(msg)
    identifiers = [PsycopgIdentifier(part) for part in parts]
    return PsycopgSQL(".").join(identifiers)


def _identity(value: Any) -> Any:
    return value


def _unwrap_psycopg_json(value: Any) -> Any:
    return value.obj


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Wrap declared JSON and JSONB values using psycopg's native adapters."""
    if isinstance(value, (PsycopgJson, PsycopgJsonb)):
        return value
    return PsycopgJsonb(value) if declared_type == "jsonb" else PsycopgJson(value)


def _coerce_parameters_with_casts(
    parameters: Any, parameter_casts: "Mapping[int, str]", *, named_parameters: "tuple[str, ...] | None" = None
) -> Any:
    """Wrap JSON and JSONB cast-target container values in psycopg JSON adapters."""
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
                coerced[idx - 1] = PsycopgJsonb(value) if cast_type in _JSONB_CAST_TYPES else PsycopgJson(value)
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
                coerced_dict[name] = PsycopgJsonb(value) if cast_type in _JSONB_CAST_TYPES else PsycopgJson(value)
        return coerced_dict if coerced_dict is not None else parameters
    return parameters


def _coerce_many_parameters_with_casts(
    parameter_sets: Any, parameter_casts: "Mapping[int, str]", *, named_parameters: "tuple[str, ...] | None" = None
) -> Any:
    """Apply cast-aware JSON wrapping across a batch of parameter sets."""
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
        coerced_row = _coerce_parameters_with_casts(row, json_casts, named_parameters=unique_names)
        if coerced_row is not row:
            if copied_rows is None:
                copied_rows = list(parameter_sets[:idx])
            copied_rows.append(coerced_row)
        elif copied_rows is not None:
            copied_rows.append(row)
    return copied_rows if copied_rows is not None else parameter_sets


def _custom_type_coercions() -> "dict[type, Callable[[Any], Any]]":
    """Return custom type coercions for psycopg."""

    return {dt.datetime: _identity, dt.date: _identity, dt.time: _identity, **build_uuid_coercions(native=True)}


def _parameter_config(
    profile: "DriverParameterProfile", serializer: "Callable[[Any], str]", deserializer: "Callable[[str], Any]"
) -> "ParameterStyleConfig":
    """Construct parameter configuration with shared JSON serializer support.

    Args:
        profile: Driver parameter profile to extend.
        serializer: JSON serializer for parameter coercion.
        deserializer: JSON deserializer for result coercion.

    Returns:
        ParameterStyleConfig with updated type coercions.
    """

    base_config = build_statement_config_from_profile(
        profile, json_serializer=serializer, json_deserializer=deserializer
    ).parameter_config

    updated_type_map = dict(base_config.type_coercion_map)
    updated_type_map[list] = build_json_list_converter(serializer)
    updated_type_map[tuple] = build_json_tuple_converter(serializer)

    return base_config.replace(type_coercion_map=updated_type_map, declared_json_coercer=_coerce_declared_json)


def _create_postgres_error(
    error: Any, code: "str | None", error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a SQLSpec exception from a psycopg error.

    Args:
        error: The original psycopg exception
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


def _numeric_token(col: Any) -> str:
    """Resolve a psycopg numeric column descriptor to an exact or fallback decimal token."""
    precision = getattr(col, "precision", None)
    scale = getattr(col, "scale", None)
    if isinstance(precision, bool) or not isinstance(precision, int):
        return "decimal"
    if isinstance(scale, bool) or not isinstance(scale, int):
        return "decimal"
    if 1 <= precision <= _DECIMAL_MAX_PRECISION and 0 <= scale <= precision:
        return f"decimal({precision},{scale})"
    return "decimal"


def _resolve_exception_mapping(error_type: type[Any]) -> "tuple[str, type[SQLSpecError], str] | None":
    mapped_error = _EXCEPTION_MAPPING_CACHE.get(error_type)
    if mapped_error is not None:
        return mapped_error

    for base_type in error_type.__mro__[1:]:
        mapped_error = _EXCEPTION_MAPPING.get(base_type)
        if mapped_error is not None:
            _EXCEPTION_MAPPING_CACHE[error_type] = mapped_error
            return mapped_error
    return None


driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()

register_param_wrapper(("json", "jsonb"), PsycopgJson, unwrap=_unwrap_psycopg_json)
register_param_wrapper(("json", "jsonb"), PsycopgJsonb, unwrap=_unwrap_psycopg_json)

_register_exception_mappings()
