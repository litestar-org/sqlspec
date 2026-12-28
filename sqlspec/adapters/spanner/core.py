"""Spanner adapter compiled helpers."""

import contextlib
import re
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timedelta
from functools import partial
from itertools import islice
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast, final

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import exp
from sqlglot.errors import SqlglotError

from sqlspec.adapters.spanner._typing import SpannerJsonObject as JsonObject
from sqlspec.adapters.spanner._typing import SpannerTypeCode as TypeCode
from sqlspec.adapters.spanner._typing import spanner_exceptions as api_exceptions
from sqlspec.adapters.spanner._typing import spanner_param_types
from sqlspec.adapters.spanner.type_converter import coerce_params_for_spanner, infer_spanner_param_types
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle, TypedParameter
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import should_json_encode_sequence
from sqlspec.driver._exception_handler import _run_with_async_exception_handler, _run_with_sync_exception_handler
from sqlspec.driver._stream import rows_to_dicts
from sqlspec.exceptions import (
    DataError,
    DeadlockError,
    ImproperConfigurationError,
    IntegrityError,
    NotFoundError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLConversionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    with_cause,
)
from sqlspec.utils.arrow_helpers import convert_dict_to_arrow
from sqlspec.utils.routing import RoutingContext
from sqlspec.utils.serializers._json import from_json, to_json

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Generator, Sequence

    from sqlspec.adapters.spanner._typing import SpannerDirectedReadOptions as DirectedReadOptions
    from sqlspec.adapters.spanner._typing import SpannerExecuteSqlRequest as ExecuteSqlRequest
    from sqlspec.adapters.spanner._typing import SpannerRequestOptions as RequestOptions
    from sqlspec.adapters.spanner._typing import SpannerRetry as Retry
    from sqlspec.typing import ArrowRecordBatch, ArrowRecordBatchReader, ArrowReturnFormat, ArrowTable

__all__ = (
    "SpannerAsyncStreamSource",
    "SpannerExecuteOptions",
    "SpannerSyncStreamSource",
    "apply_driver_features",
    "build_execute_kwargs",
    "build_param_type_signature",
    "build_profile",
    "build_session_driver_features",
    "build_statement_config",
    "chunk_mutation_rows",
    "coerce_params",
    "collect_rows",
    "create_arrow_data",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "execute_ddl_async",
    "execute_ddl_sync",
    "execute_partitioned_dml_async",
    "execute_partitioned_dml_sync",
    "infer_param_types",
    "is_ddl_statement",
    "is_query_statement",
    "list_existing_table_names_async",
    "list_existing_table_names_sync",
    "pop_execute_options",
    "renew_transaction",
    "resolve_column_names",
    "resolve_row_plan",
    "resolve_snapshot_kwargs",
    "resolve_transaction_completion",
    "run_in_transaction_async",
    "run_in_transaction_sync",
    "supports_batch_update",
    "supports_write",
)

COLUMN_CACHE_MAX_SIZE: int = 128
_MAX_MUTATIONS_PER_COMMIT = 80_000
_DDL_KEYWORDS: Final[frozenset[str]] = frozenset({"ALTER", "ANALYZE", "CREATE", "DROP", "GRANT", "RENAME", "REVOKE"})
_LEADING_KEYWORD_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"\A(?:\s+|--[^\n]*(?:\n|\Z)|/\*.*?\*/)*([A-Za-z]+)", re.DOTALL
)


class SpannerExecuteOptions:
    """Per-call Spanner execution options captured for a single dispatch."""

    __slots__ = ("directed_read_options", "last_statement", "query_options", "request_options", "retry", "timeout")

    def __init__(
        self,
        *,
        request_options: "RequestOptions | dict[str, Any] | None" = None,
        query_options: "ExecuteSqlRequest.QueryOptions | dict[str, Any] | None" = None,
        directed_read_options: "DirectedReadOptions | None" = None,
        retry: "Retry | None" = None,
        timeout: "float | None" = None,
        last_statement: bool = False,
    ) -> None:
        self.request_options = request_options
        self.query_options = query_options
        self.directed_read_options = directed_read_options
        self.retry = retry
        self.timeout = timeout
        self.last_statement = last_statement


def build_execute_kwargs(
    driver_features: dict[str, Any],
    pending: "SpannerExecuteOptions | None",
    *,
    for_read: bool = False,
    for_batch: bool = False,
) -> dict[str, Any]:
    """Merge driver defaults and per-call options for the native execution method."""
    kwargs: dict[str, Any] = {key: driver_features[key] for key in ("retry", "timeout") if key in driver_features}
    request_options = driver_features.get("request_options")
    if request_options is not None:
        kwargs["request_options"] = request_options
    if not for_batch:
        query_options = driver_features.get("query_options")
        if query_options is not None:
            kwargs["query_options"] = query_options
    if for_read and not for_batch:
        directed_read_options = driver_features.get("directed_read_options")
        if directed_read_options is not None:
            kwargs["directed_read_options"] = directed_read_options
    if pending is not None:
        if pending.request_options is not None:
            kwargs["request_options"] = pending.request_options
        if not for_batch and pending.query_options is not None:
            kwargs["query_options"] = pending.query_options
        if pending.retry is not None:
            kwargs["retry"] = pending.retry
        if pending.timeout is not None:
            kwargs["timeout"] = pending.timeout
        if for_read and not for_batch and pending.directed_read_options is not None:
            kwargs["directed_read_options"] = pending.directed_read_options
        if not for_read and pending.last_statement:
            kwargs["last_statement"] = True
    return kwargs


_EXECUTE_OPTION_KEYS: Final[tuple[str, ...]] = (
    "request_options",
    "query_options",
    "directed_read_options",
    "retry",
    "timeout",
    "last_statement",
)


def pop_execute_options(kwargs: dict[str, Any]) -> "SpannerExecuteOptions | None":
    """Remove native execution options before processing SQL parameters."""
    has_options = False
    for key in _EXECUTE_OPTION_KEYS:
        if key in kwargs:
            has_options = True
            break
    if not has_options:
        return None
    return SpannerExecuteOptions(
        request_options=kwargs.pop("request_options", None),
        query_options=kwargs.pop("query_options", None),
        directed_read_options=kwargs.pop("directed_read_options", None),
        retry=kwargs.pop("retry", None),
        timeout=kwargs.pop("timeout", None),
        last_statement=bool(kwargs.pop("last_statement", False)),
    )


def chunk_mutation_rows(
    columns: "list[str]",
    records: "list[tuple[Any, ...]]",
    coerce_row: "Callable[[dict[str, Any]], dict[str, Any] | None]",
) -> "list[list[list[Any]]]":
    """Coerce Arrow rows into chunks bounded by Spanner's mutation-group ceiling."""
    column_count = len(columns)
    max_cells = _MAX_MUTATIONS_PER_COMMIT
    chunks: list[list[list[Any]]] = []
    values: list[list[Any]] = []
    pending_cells = 0
    for record in records:
        if values and pending_cells + column_count > max_cells:
            chunks.append(values)
            values = []
            pending_cells = 0
        coerced = coerce_row({f"p{i}": value for i, value in enumerate(record)}) or {}
        values.append([coerced.get(f"p{i}") for i in range(column_count)])
        pending_cells += column_count
        if pending_cells == max_cells:
            chunks.append(values)
            values = []
            pending_cells = 0
    if values:
        chunks.append(values)
    return chunks


def build_profile() -> "DriverParameterProfile":
    """Create the Spanner driver parameter profile."""

    return DriverParameterProfile(
        name="Spanner",
        default_style=ParameterStyle.NAMED_AT,
        supported_styles={ParameterStyle.NAMED_AT},
        default_execution_style=ParameterStyle.NAMED_AT,
        supported_execution_styles={ParameterStyle.NAMED_AT},
        has_native_list_expansion=True,
        json_serializer_strategy="none",
        default_dialect="spanner",
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        custom_type_coercions=None,
        extras={},
    )


def build_statement_config() -> StatementConfig:
    """Construct the Spanner statement configuration."""
    profile = driver_profile
    return build_statement_config_from_profile(
        profile,
        parameter_overrides={"declared_json_coercer": _coerce_declared_json},
        statement_overrides={"dialect": "spanner"},
    )


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply Spanner driver feature defaults."""
    processed_features: dict[str, Any] = dict(driver_features) if driver_features else {}
    processed_features.setdefault("enable_uuid_conversion", True)
    processed_features.setdefault("json_serializer", to_json)
    processed_features.setdefault("json_deserializer", from_json)
    return statement_config, processed_features


def supports_write(cursor: Any) -> bool:
    """Return True when the cursor supports DML execution."""
    try:
        _ = cursor.execute_update
    except AttributeError:
        return False
    return True


def supports_batch_update(cursor: Any) -> bool:
    """Return True when the cursor supports batch updates."""
    try:
        _ = cursor.batch_update
    except AttributeError:
        return False
    return True


def infer_param_types(params: "dict[str, Any] | list[Any] | tuple[Any, ...] | None") -> "dict[str, Any]":
    """Infer Spanner param_types from Python values."""
    if not isinstance(params, dict):
        return {}
    return infer_spanner_param_types(params)


def build_param_type_signature(params: "dict[str, Any] | None") -> "tuple[tuple[str, type[Any], Any], ...]":
    """Build a hashable signature for Spanner param type inference caching.

    Includes declared ``original_type`` and ``semantic_name`` for ``TypedParameter``
    values as well as sequence element shape so differently typed NULLs, semantic
    overrides such as ``FLOAT32`` or ``VECTOR``, and arrays with different element
    types do not collide in the batch parameter-type cache.

    Args:
        params: Parameter mapping as supplied, before coercion.

    Returns:
        Tuple signature of parameter name, runtime type, and declared or element metadata.
    """
    if not params:
        return ()
    signature: list[tuple[str, type[Any], Any]] = []
    for key, value in params.items():
        if type(value) is TypedParameter:
            raw_value = value.value
            seq_sig = _sequence_type_signature(raw_value) if isinstance(raw_value, (list, tuple)) else None
            metadata: Any = (
                (value.original_type, value.semantic_name, seq_sig)
                if seq_sig is not None
                else (value.original_type, value.semantic_name)
            )
            signature.append((key, type(raw_value), metadata))
        elif isinstance(value, (list, tuple)):
            signature.append((key, type(value), _sequence_type_signature(value)))
        else:
            signature.append((key, type(value), None))
    return tuple(signature)


def resolve_column_names(fields: "Sequence[Any] | None", cache: "dict[int, tuple[Any, list[str]]]") -> list[str]:
    """Resolve and cache Spanner field names for row materialization."""
    if not fields:
        return []

    cache_key = id(fields)
    cached = cache.get(cache_key)
    if cached is not None and cached[0] is fields:
        return cached[1]

    column_names = [field.name for field in fields]
    if len(cache) >= COLUMN_CACHE_MAX_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = (fields, column_names)
    return column_names


def resolve_row_plan(
    fields: "Sequence[Any] | None",
    cache: "dict[int, tuple[Any, list[str], tuple[tuple[int, Any], ...] | None]]",
    *,
    json_deserializer: "Callable[[str], Any]",
) -> "tuple[list[str], tuple[tuple[int, Any], ...] | None]":
    """Resolve column names and metadata-driven converters for a Spanner result."""
    if not fields:
        return [], None

    cache_key = id(fields)
    cached = cache.get(cache_key)
    if cached is not None and cached[0] is fields:
        return cached[1], cached[2]

    column_names = [getattr(field, "name", "") for field in fields]
    plan_entries: list[tuple[int, Any]] = []
    append_plan_entry = plan_entries.append
    convert_json = partial(_convert_json_row_value, json_deserializer=json_deserializer)
    for index, field in enumerate(fields):
        field_type = getattr(field, "type_", None)
        type_code = getattr(field_type, "code", None)
        if type_code == TypeCode.JSON:
            append_plan_entry((index, convert_json))

    plan = tuple(plan_entries) if plan_entries else None
    if len(cache) >= COLUMN_CACHE_MAX_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = (fields, column_names, plan)
    return column_names, plan


def coerce_params(
    params: "dict[str, Any] | list[Any] | tuple[Any, ...] | None",
    *,
    json_serializer: "Callable[[Any], str] | None" = None,
    enable_uuid_conversion: bool = True,
) -> "dict[str, Any] | None":
    """Coerce Python types to Spanner-compatible formats."""
    if not isinstance(params, dict):
        return None
    return coerce_params_for_spanner(
        params, json_serializer=json_serializer, enable_uuid_conversion=enable_uuid_conversion
    )


def collect_rows(
    rows: "list[Any]",
    fields: "Sequence[Any]",
    *,
    column_names: "list[str] | None" = None,
    column_plan: "tuple[tuple[int, Any], ...] | None" = None,
) -> "tuple[list[Any], list[str]]":
    """Collect Spanner rows as tuples with type conversion applied.

    When a metadata-driven column plan is unavailable, the original row list
    is returned unchanged. When a plan exists, only the planned columns are
    converted and the rows are copied once.

    Args:
        rows: Rows from result set.
        fields: Result set fields metadata.
        column_names: Optional precomputed column names.
        column_plan: Optional zero-copy column conversion plan.

    Returns:
        Tuple of (rows, column_names).
    """
    resolved_column_names = column_names if column_names is not None else [field.name for field in fields]
    if column_plan is None:
        all_tuples = True
        for row in rows:
            if type(row) is not tuple:
                all_tuples = False
                break
        if all_tuples:
            return rows, resolved_column_names
        return [tuple(row) for row in rows], resolved_column_names

    data: list[Any] = []
    append = data.append
    for row in rows:
        converted_row = list(row)
        for index, converter in column_plan:
            converted_row[index] = converter(converted_row[index])
        append(tuple(converted_row))
    return data, resolved_column_names


def create_arrow_data(
    data: "list[dict[str, Any]]", return_format: "ArrowReturnFormat"
) -> "ArrowTable | ArrowRecordBatch | ArrowRecordBatchReader | list[ArrowRecordBatch]":
    """Create Arrow data from Spanner row dictionaries.

    Args:
        data: Row dictionaries from Spanner results.
        return_format: Arrow return format.

    Returns:
        Arrow data in the requested format.
    """
    return convert_dict_to_arrow(data, return_format=return_format)


_GRPC_STATUS_CODE_MAP: Final[dict[int, type[SQLSpecError]]] = {
    3: SQLParsingError,
    4: QueryTimeoutError,
    5: NotFoundError,
    6: UniqueViolationError,
    7: PermissionDeniedError,
    8: OperationalError,
    9: IntegrityError,
    10: DeadlockError,
    11: DataError,
    14: OperationalError,
    16: PermissionDeniedError,
}


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map Spanner exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. Native google.api_core exception types (isinstance checks)
        2. Default SQLSpecError fallback

    Args:
        error: The Spanner exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    del logger
    if hasattr(error, "code") and not isinstance(error, BaseException):
        status_code = error.code
        if isinstance(status_code, int) and status_code in _GRPC_STATUS_CODE_MAP:
            msg = str(getattr(error, "message", "batch DML failure") or "batch DML failure")
            return _GRPC_STATUS_CODE_MAP[status_code](msg)

    if isinstance(error, api_exceptions.AlreadyExists):
        return _create_spanner_error(error, UniqueViolationError, "resource already exists")

    if isinstance(error, api_exceptions.NotFound):
        return _create_spanner_error(error, NotFoundError, "resource not found")

    if isinstance(error, api_exceptions.InvalidArgument):
        return _create_spanner_error(error, SQLParsingError, "invalid query or argument")

    if isinstance(error, api_exceptions.PermissionDenied):
        return _create_spanner_error(error, PermissionDeniedError, "permission denied")
    if isinstance(error, api_exceptions.Unauthenticated):
        return _create_spanner_error(error, PermissionDeniedError, "authentication failed")

    if isinstance(error, api_exceptions.Aborted):
        return _create_spanner_error(error, DeadlockError, "transaction aborted")

    if isinstance(error, api_exceptions.FailedPrecondition):
        return _create_spanner_error(error, IntegrityError, "constraint violation or precondition failed")

    if isinstance(error, api_exceptions.OutOfRange):
        return _create_spanner_error(error, DataError, "out of range")

    if isinstance(error, api_exceptions.Cancelled):
        return _create_spanner_error(error, OperationCancelledError, "operation cancelled")
    if isinstance(error, api_exceptions.DeadlineExceeded):
        return _create_spanner_error(error, QueryTimeoutError, "deadline exceeded")

    if isinstance(
        error, (api_exceptions.ServiceUnavailable, api_exceptions.TooManyRequests, api_exceptions.ResourceExhausted)
    ):
        return _create_spanner_error(error, OperationalError, "service unavailable or rate limited")

    return _create_spanner_error(error, SQLSpecError, "error")


def build_session_driver_features(
    features: dict[str, Any],
    *,
    request_options: "RequestOptions | dict[str, Any] | None" = None,
    directed_read_options: "DirectedReadOptions | None" = None,
    query_options: "ExecuteSqlRequest.QueryOptions | dict[str, Any] | None" = None,
    retry: "Retry | None" = None,
    timeout: "float | None" = None,
) -> "dict[str, Any]":
    """Apply session overrides without changing the configuration's defaults.

    Args:
        features: Configuration driver features.
        request_options: Session-scoped RequestOptions.
        directed_read_options: Session-scoped DirectedReadOptions.
        query_options: Session-scoped QueryOptions.
        retry: Session-scoped retry policy.
        timeout: Session-scoped timeout in seconds.

    Returns:
        The configuration features when no override is given, otherwise a copy
        with the overrides applied.
    """
    if (
        request_options is None
        and directed_read_options is None
        and query_options is None
        and retry is None
        and timeout is None
    ):
        return features
    driver_features = dict(features)
    if request_options is not None:
        driver_features["request_options"] = request_options
    if directed_read_options is not None:
        driver_features["directed_read_options"] = directed_read_options
    if query_options is not None:
        driver_features["query_options"] = query_options
    if retry is not None:
        driver_features["retry"] = retry
    if timeout is not None:
        driver_features["timeout"] = timeout
    return driver_features


def is_ddl_statement(sql: str) -> bool:
    """Return True when a statement is schema DDL that Spanner applies through ``update_ddl``.

    Args:
        sql: A single SQL statement.

    Returns:
        True when the first keyword after any leading comments starts a Spanner
        DDL statement (``CREATE``, ``ALTER``, ``DROP``, ``GRANT``, ``REVOKE``,
        ``RENAME`` or ``ANALYZE``).
    """
    match = _LEADING_KEYWORD_PATTERN.match(sql)
    return match is not None and match.group(1).upper() in _DDL_KEYWORDS


def is_query_statement(sql: str, dialect: str) -> bool:
    """Return True when a script statement returns rows.

    Args:
        sql: A single SQL statement.
        dialect: SQLGlot dialect used to parse the statement.

    Returns:
        True for queries; statements SQLGlot cannot parse are treated as
        queries when they start with ``SELECT``.
    """
    try:
        return isinstance(sqlglot.parse_one(sql, read=dialect), exp.Query)
    except SqlglotError:
        return sql.upper().strip().startswith("SELECT")


def renew_transaction(transaction: Any) -> Any:
    """Return a new read-write transaction on the session that owns ``transaction``.

    Args:
        transaction: A finished sync or async Spanner ``Transaction``.

    Returns:
        A transaction of the same kind that has not begun on the server.
    """
    return transaction._session.transaction()


def resolve_transaction_completion(transaction: Any, *, failed: bool) -> "Literal['commit', 'rollback', 'skip']":
    """Decide how to finish a Spanner read-write transaction.

    A transaction that already committed or rolled back is skipped. After
    failure it rolls back, which discards buffered mutations and contacts the
    server only when the transaction has begun there. After success it
    commits when it has begun on the server or buffered mutations.

    Args:
        transaction: A sync or async Spanner ``Transaction``.
        failed: Whether the enclosing unit of work raised or asked to roll back.

    Returns:
        ``"commit"``, ``"rollback"``, or ``"skip"``.
    """
    if transaction.committed is not None or transaction.rolled_back:
        return "skip"
    if failed:
        return "rollback"
    if transaction._transaction_id is not None or transaction._mutations:
        return "commit"
    return "skip"


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _SpannerSyncTransactionWork:
    """Run a unit of work for the sync Spanner transaction runner."""

    __slots__ = ("_build_driver", "_fn")

    def __init__(self, build_driver: "Callable[[Any], Any]", fn: "Callable[..., Any]") -> None:
        self._build_driver = build_driver
        self._fn = fn

    def __call__(self, transaction: Any, *args: Any, **kwargs: Any) -> Any:
        driver = self._build_driver(transaction)
        try:
            return self._fn(driver, *args, **kwargs)
        except DeadlockError as exc:
            cause = exc.__cause__
            if isinstance(cause, api_exceptions.Aborted):
                cause.__cause__ = None
                raise cause from None
            raise


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _SpannerAsyncTransactionWork:
    """Run a unit of work for the async Spanner transaction runner."""

    __slots__ = ("_build_driver", "_fn")

    def __init__(self, build_driver: "Callable[[Any], Any]", fn: "Callable[..., Awaitable[Any]]") -> None:
        self._build_driver = build_driver
        self._fn = fn

    async def __call__(self, transaction: Any, *args: Any, **kwargs: Any) -> Any:
        driver = self._build_driver(transaction)
        try:
            return await self._fn(driver, *args, **kwargs)
        except DeadlockError as exc:
            cause = exc.__cause__
            if isinstance(cause, api_exceptions.Aborted):
                cause.__cause__ = None
                raise cause from None
            raise


def run_in_transaction_sync(
    database: Any, build_driver: "Callable[[Any], Any]", fn: "Callable[..., Any]", *args: Any, **kwargs: Any
) -> Any:
    """Run ``fn`` inside the sync Spanner retryable transaction runner.

    ``fn`` receives a driver bound to the runner's transaction. A
    ``DeadlockError`` caused by ``Aborted`` is unwrapped so the runner retries,
    and a terminal Google API error is mapped to a SQLSpec exception.

    Args:
        database: Sync Spanner database.
        build_driver: Factory that binds a driver to a transaction.
        fn: Unit of work called as ``fn(driver, *args, **kwargs)``.
        *args: Positional arguments for ``fn``.
        **kwargs: Keyword arguments for the runner and ``fn``.

    Returns:
        The value returned by ``fn``.

    Raises:
        SQLSpecError: The mapped error when the runner fails.
    """
    try:
        return database.run_in_transaction(_SpannerSyncTransactionWork(build_driver, fn), *args, **kwargs)
    except api_exceptions.GoogleAPICallError as exc:
        raise with_cause(create_mapped_exception(exc), exc) from exc


async def run_in_transaction_async(
    database: Any, build_driver: "Callable[[Any], Any]", fn: "Callable[..., Awaitable[Any]]", *args: Any, **kwargs: Any
) -> Any:
    """Run ``fn`` inside the async Spanner retryable transaction runner.

    ``fn`` receives a driver bound to the runner's transaction. A
    ``DeadlockError`` caused by ``Aborted`` is unwrapped so the runner retries,
    and a terminal Google API error is mapped to a SQLSpec exception.

    Args:
        database: Async Spanner database.
        build_driver: Factory that binds a driver to a transaction.
        fn: Coroutine function called as ``await fn(driver, *args, **kwargs)``.
        *args: Positional arguments for ``fn``.
        **kwargs: Keyword arguments for the runner and ``fn``.

    Returns:
        The value returned by ``fn``.

    Raises:
        SQLSpecError: The mapped error when the runner fails.
    """
    try:
        return await database.run_in_transaction(_SpannerAsyncTransactionWork(build_driver, fn), *args, **kwargs)
    except api_exceptions.GoogleAPICallError as exc:
        raise with_cause(create_mapped_exception(exc), exc) from exc


def list_existing_table_names_sync(database: Any) -> "set[str]":
    """Return the table names in a sync Spanner database's default schema.

    Args:
        database: Sync Spanner database.

    Returns:
        Table names.
    """
    return {table.table_id for table in database.list_tables()}


async def list_existing_table_names_async(database: Any) -> "set[str]":
    """Return the table names in an async Spanner database's default schema.

    Args:
        database: Async Spanner database.

    Returns:
        Table names.
    """
    names: set[str] = set()
    async for table in database.list_tables():
        names.add(table.table_id)
    return names


def execute_ddl_sync(database: Any, statements: "list[str]", *, timeout: "float | None" = None) -> None:
    """Apply DDL statements through a sync Spanner database and wait for completion.

    Args:
        database: Sync Spanner database.
        statements: DDL statements; nothing runs when empty.
        timeout: Seconds to wait for the schema operation, or None to wait indefinitely.
    """
    if not statements:
        return
    database.update_ddl(statements).result(timeout=timeout)


async def execute_ddl_async(database: Any, statements: "list[str]", *, timeout: "float | None" = None) -> None:
    """Apply DDL statements through an async Spanner database and wait for completion.

    Args:
        database: Async Spanner database.
        statements: DDL statements; nothing runs when empty.
        timeout: Seconds to wait for the schema operation, or None to wait indefinitely.
    """
    if not statements:
        return
    operation = await database.update_ddl(statements)
    await operation.result(timeout=timeout)


def execute_partitioned_dml_sync(
    database: Any,
    sql: str,
    params: "dict[str, Any] | None" = None,
    param_types: "dict[str, Any] | None" = None,
    *,
    json_serializer: "Callable[[Any], str] | None" = None,
    enable_uuid_conversion: bool = True,
    **kwargs: Any,
) -> int:
    """Execute a Partitioned DML statement on a sync Spanner database.

    Args:
        database: Sync Spanner database.
        sql: Partitioned DML statement.
        params: Optional parameter dictionary.
        param_types: Optional Spanner parameter types dictionary.
        json_serializer: Optional JSON serializer for parameter coercion.
        enable_uuid_conversion: Whether to convert UUID parameters to strings.
        **kwargs: Additional keyword arguments passed to ``database.execute_partitioned_dml``.

    Returns:
        Lower bound of the number of rows modified.

    Raises:
        SQLSpecError: Mapped exception when the Spanner API call fails.
    """
    resolved_types = param_types if param_types is not None else (infer_param_types(params) if params else None)
    coerced_params = (
        coerce_params(params, json_serializer=json_serializer, enable_uuid_conversion=enable_uuid_conversion)
        if params
        else None
    )
    try:
        return int(
            database.execute_partitioned_dml(sql, params=coerced_params, param_types=resolved_types, **kwargs) or 0
        )
    except api_exceptions.GoogleAPICallError as exc:
        raise with_cause(create_mapped_exception(exc), exc) from exc


async def execute_partitioned_dml_async(
    database: Any,
    sql: str,
    params: "dict[str, Any] | None" = None,
    param_types: "dict[str, Any] | None" = None,
    *,
    json_serializer: "Callable[[Any], str] | None" = None,
    enable_uuid_conversion: bool = True,
    **kwargs: Any,
) -> int:
    """Execute a Partitioned DML statement on an async Spanner database.

    Args:
        database: Async Spanner database.
        sql: Partitioned DML statement.
        params: Optional parameter dictionary.
        param_types: Optional Spanner parameter types dictionary.
        json_serializer: Optional JSON serializer for parameter coercion.
        enable_uuid_conversion: Whether to convert UUID parameters to strings.
        **kwargs: Additional keyword arguments passed to ``database.execute_partitioned_dml``.

    Returns:
        Lower bound of the number of rows modified.

    Raises:
        SQLSpecError: Mapped exception when the Spanner API call fails.
    """
    resolved_types = param_types if param_types is not None else (infer_param_types(params) if params else None)
    coerced_params = (
        coerce_params(params, json_serializer=json_serializer, enable_uuid_conversion=enable_uuid_conversion)
        if params
        else None
    )
    try:
        result = await database.execute_partitioned_dml(
            sql, params=coerced_params, param_types=resolved_types, **kwargs
        )
        return int(result or 0)
    except api_exceptions.GoogleAPICallError as exc:
        raise with_cause(create_mapped_exception(exc), exc) from exc


class _SpannerStreamSourceBase:
    """Row conversion shared by the sync and async Spanner stream sources."""

    __slots__ = (
        "_chunk_size",
        "_column_names",
        "_column_plan",
        "_driver",
        "_execute_kwargs",
        "_param_types",
        "_params",
        "_result_set",
        "_sql",
    )

    def __init__(
        self,
        driver: Any,
        sql: str,
        params: "dict[str, Any] | None",
        param_types: "dict[str, Any]",
        chunk_size: int,
        execute_kwargs: "dict[str, Any]",
    ) -> None:
        self._driver = driver
        self._sql = sql
        self._params = params
        self._param_types = param_types
        self._chunk_size = chunk_size
        self._execute_kwargs = execute_kwargs
        self._column_names: list[str] | None = None
        self._column_plan: tuple[tuple[int, Any], ...] | None = None
        self._result_set: Any = None

    def _rows_to_chunk(self, rows: "list[Any]") -> "list[dict[str, Any]]":
        column_names = self._column_names
        if column_names is None:
            metadata = self._result_set.metadata
            fields = metadata.row_type.fields if metadata is not None else None
            if not fields:
                msg = "Result set metadata not available."
                raise SQLConversionError(msg)
            column_names, self._column_plan = self._driver._resolve_row_plan(fields)
        converted_rows, resolved_column_names = collect_rows(
            rows, (), column_names=column_names, column_plan=self._column_plan
        )
        self._column_names = resolved_column_names
        return rows_to_dicts(converted_rows, resolved_column_names)

    def _reset(self) -> None:
        self._result_set = None
        self._column_names = None
        self._column_plan = None


class SpannerSyncStreamSource(_SpannerStreamSourceBase):
    """Chunk source streaming dict rows from a sync Spanner query."""

    __slots__ = ("_row_iterator",)

    def __init__(
        self,
        driver: Any,
        sql: str,
        params: "dict[str, Any] | None",
        param_types: "dict[str, Any]",
        chunk_size: int,
        execute_kwargs: "dict[str, Any]",
    ) -> None:
        super().__init__(driver, sql, params, param_types, chunk_size, execute_kwargs)
        self._row_iterator: Generator[Any, None, None] | None = None

    def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        _run_with_sync_exception_handler(handler, self._start_query)
        self._driver._check_pending_exception(handler)

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        row_iterator = self._row_iterator
        if self._result_set is None or row_iterator is None:
            return []
        handler = self._driver.handle_database_exceptions()
        rows: list[Any] | None = _run_with_sync_exception_handler(handler, list, islice(row_iterator, self._chunk_size))
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        return self._rows_to_chunk(rows)

    def close(self, error: bool = False) -> None:
        row_iterator = self._row_iterator
        self._row_iterator = None
        if row_iterator is not None:
            row_iterator.close()
        self._reset()

    def _start_query(self) -> None:
        result_set = self._driver.connection.execute_sql(
            self._sql, params=self._params, param_types=self._param_types, **self._execute_kwargs
        )
        self._result_set = result_set
        self._row_iterator = cast("Generator[Any, None, None]", iter(result_set))


class SpannerAsyncStreamSource(_SpannerStreamSourceBase):
    """Chunk source streaming dict rows from an async Spanner query."""

    __slots__ = ("_row_iterator",)

    def __init__(
        self,
        driver: Any,
        sql: str,
        params: "dict[str, Any] | None",
        param_types: "dict[str, Any]",
        chunk_size: int,
        execute_kwargs: "dict[str, Any]",
    ) -> None:
        super().__init__(driver, sql, params, param_types, chunk_size, execute_kwargs)
        self._row_iterator: AsyncGenerator[Any, None] | None = None

    async def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        await _run_with_async_exception_handler(handler, self._start_query)
        self._driver._check_pending_exception(handler)

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        row_iterator = self._row_iterator
        if self._result_set is None or row_iterator is None:
            return []
        handler = self._driver.handle_database_exceptions()
        rows = await _run_with_async_exception_handler(handler, self._fetch_rows, row_iterator)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        return self._rows_to_chunk(rows)

    async def close(self, error: bool = False) -> None:
        row_iterator = self._row_iterator
        self._row_iterator = None
        if row_iterator is not None:
            await row_iterator.aclose()
        self._reset()

    async def _start_query(self) -> None:
        result_set = await self._driver.connection.execute_sql(
            self._sql, params=self._params, param_types=self._param_types, **self._execute_kwargs
        )
        self._result_set = result_set
        self._row_iterator = cast("AsyncGenerator[Any, None]", result_set.__aiter__())

    async def _fetch_rows(self, row_iterator: "AsyncGenerator[Any, None]") -> "list[Any]":
        rows: list[Any] = []
        with contextlib.suppress(StopAsyncIteration):
            while len(rows) < self._chunk_size:
                rows.append(await row_iterator.__anext__())
        return rows


def resolve_snapshot_kwargs(
    *,
    exact_staleness: timedelta | None = None,
    max_staleness: timedelta | None = None,
    read_timestamp: datetime | None = None,
    min_read_timestamp: datetime | None = None,
    multi_use: bool | None = None,
    default_staleness: Mapping[str, Any] | None = None,
    transaction: bool = False,
    apply_default_staleness: bool = True,
    bind_key: str | None = None,
) -> dict[str, Any]:
    """Resolve native snapshot bounds with request primary pins taking precedence."""
    supplied: dict[str, Any] = {
        key: value
        for key, value in (
            ("exact_staleness", exact_staleness),
            ("max_staleness", max_staleness),
            ("read_timestamp", read_timestamp),
            ("min_read_timestamp", min_read_timestamp),
        )
        if value is not None
    }
    if len(supplied) > 1:
        msg = "Spanner snapshot timestamp bounds are mutually exclusive"
        raise ImproperConfigurationError(msg)
    if multi_use is not None and not isinstance(multi_use, bool):
        msg = "Spanner multi_use must be a boolean"
        raise ImproperConfigurationError(msg)
    if transaction:
        if supplied or multi_use is not None:
            msg = "Snapshot timestamp bounds cannot be combined with transaction=True"
            raise ImproperConfigurationError(msg)
        return {}
    entry = RoutingContext.get_entry(bind_key)
    if entry is not None and (entry.mode == "primary" or entry.pinned_by_write):
        return {"multi_use": True}
    if not supplied and entry is not None and entry.max_staleness_seconds is not None:
        supplied = {"max_staleness": timedelta(seconds=entry.max_staleness_seconds)}
    if not supplied and default_staleness is not None and apply_default_staleness:
        supplied = dict(default_staleness)
        if multi_use is None:
            raw_multi_use: Any = supplied.pop("multi_use", None)
            if raw_multi_use is not None and not isinstance(raw_multi_use, bool):
                msg = "Spanner multi_use must be a boolean"
                raise ImproperConfigurationError(msg)
            multi_use = raw_multi_use
        else:
            supplied.pop("multi_use", None)
        if len(supplied) > 1:
            msg = "Spanner default snapshot timestamp bounds are mutually exclusive"
            raise ImproperConfigurationError(msg)
    if multi_use is not None and not isinstance(multi_use, bool):
        msg = "Spanner multi_use must be a boolean"
        raise ImproperConfigurationError(msg)
    result: dict[str, Any] = {}
    for key, value in supplied.items():
        if key in {"exact_staleness", "max_staleness"}:
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                try:
                    value = timedelta(seconds=value)
                except (ValueError, OverflowError) as exc:
                    msg = "Spanner staleness must be finite and within the supported duration range"
                    raise with_cause(ImproperConfigurationError(msg), exc) from exc
            if not isinstance(value, timedelta) or value.total_seconds() < 0:
                msg = "Spanner staleness must be a nonnegative duration or numeric seconds"
                raise ImproperConfigurationError(msg)
        elif key in {"read_timestamp", "min_read_timestamp"}:
            if isinstance(value, str):
                try:
                    value = datetime.fromisoformat(value)
                except ValueError as exc:
                    msg = "Spanner snapshot timestamps must be valid ISO-8601 values"
                    raise with_cause(ImproperConfigurationError(msg), exc) from exc
            if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
                msg = "Spanner snapshot timestamps must include a timezone"
                raise ImproperConfigurationError(msg)
        else:
            msg = f"Unknown Spanner snapshot bound {key!r}"
            raise ImproperConfigurationError(msg)
        result[key] = value
    single_use = bool({"max_staleness", "min_read_timestamp"} & result.keys())
    if single_use and multi_use is True:
        msg = "Spanner max_staleness and min_read_timestamp require multi_use=False"
        raise ImproperConfigurationError(msg)
    result["multi_use"] = not single_use if multi_use is None else multi_use
    return result


def _convert_json_row_value(value: Any, *, json_deserializer: "Callable[[str], Any]") -> Any:
    """Convert a native Spanner JSON cell using the configured deserializer."""
    if isinstance(value, JsonObject):
        json_object = cast("Any", value)
        if json_object._is_null:
            return None
        if json_deserializer is from_json:
            if json_object._is_array:
                return list(json_object._array_value)
            if json_object._is_scalar_value:
                return json_object._simple_value
            return dict(value)
        json_value = json_object.serialize()
        if json_value is None:
            return None
    elif isinstance(value, str):
        json_value = value
    else:
        return value

    try:
        return json_deserializer(json_value)
    except (TypeError, ValueError):
        return value


def _create_spanner_error(error: Any, error_class: type[SQLSpecError], description: str) -> SQLSpecError:
    """Create a Spanner error instance without raising it."""
    msg = f"Spanner {description}: {error}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Tag declared JSON and JSONB values so Spanner infers a JSON parameter type."""
    _ = declared_type
    return TypedParameter(value, type(value), "JSON")


def _sequence_type_signature(value: Any) -> "tuple[Any, ...]":
    """Return a hashable element-shape signature for sequence parameters."""
    if should_json_encode_sequence(value):
        return ("json",)
    if not value:
        return ("empty",)
    for item in value:
        if item is not None:
            return ("elem", type(item))
    return ("nulls",)


driver_profile = build_profile()

default_statement_config = build_statement_config()

_DDL_TIMEOUT_SECONDS: Final[float] = 300.0


def _json_param_type() -> Any:
    """Return the SPANNER_PARAM_TYPES JSON type or fallback to STRING."""
    return getattr(spanner_param_types, "JSON", getattr(spanner_param_types, "STRING", None))


def _extract_spanner_json_codecs(config: Any) -> "tuple[Callable[[Any], str], Callable[[str], Any]]":
    driver_features = getattr(config, "driver_features", None)
    features = driver_features if (type(driver_features) is dict or isinstance(driver_features, Mapping)) else {}
    serializer = features.get("json_serializer")
    deserializer = features.get("json_deserializer")
    return (
        cast("Callable[[Any], str]", serializer if callable(serializer) else to_json),
        cast("Callable[[str], Any]", deserializer if callable(deserializer) else from_json),
    )


def _spanner_row_deletion_policy(adk_config: "Mapping[str, Any]", ttl_key: str, column: str) -> str:
    retention = adk_config.get("retention")
    if not isinstance(retention, dict):
        return ""
    ttl_seconds = retention.get(ttl_key)
    if not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
        return ""
    ttl_days = max(1, (ttl_seconds + 86_399) // 86_400)
    return f",\nROW DELETION POLICY (OLDER_THAN({column}, INTERVAL {ttl_days} DAY))"


def _is_spanner_table_missing(exc: Exception, *table_names: str) -> bool:
    message = str(exc).lower()
    return "not found" in message and any(table_name.lower() in message for table_name in table_names)


class _SpannerReadProtocol(Protocol):  # noqa: PYI046
    def execute_sql(
        self, sql: str, params: "dict[str, Any] | None" = None, param_types: "dict[str, Any] | None" = None
    ) -> "Iterable[Any]": ...


class _SpannerWriteTransactionProtocol(Protocol):
    def execute_update(
        self, sql: str, params: "dict[str, Any] | None" = None, param_types: "dict[str, Any] | None" = None
    ) -> int: ...


def _adk_config(config: Any) -> "dict[str, Any]":
    extension_config = getattr(config, "extension_config", None)
    adk_config = extension_config.get("adk") if isinstance(extension_config, dict) else {}
    if not isinstance(adk_config, dict):
        return {}
    return adk_config


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _SpannerSyncUpdateJob:
    """Callable transaction work item for Spanner sync single DML updates."""

    __slots__ = ("_params", "_sql", "_types")

    def __init__(self, sql: str, params: "dict[str, Any]", types: "dict[str, Any]") -> None:
        self._sql = sql
        self._params = params
        self._types = types

    def __call__(self, transaction: Any) -> int:
        writer = cast("_SpannerWriteTransactionProtocol", transaction)
        return int(writer.execute_update(self._sql, params=self._params, param_types=self._types))


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _SpannerAsyncUpdateJob:
    """Callable async transaction work item for Spanner async single DML updates."""

    __slots__ = ("_params", "_sql", "_types")

    def __init__(self, sql: str, params: "dict[str, Any]", types: "dict[str, Any]") -> None:
        self._sql = sql
        self._params = params
        self._types = types

    async def __call__(self, transaction: Any) -> int:
        return int(await transaction.execute_update(self._sql, params=self._params, param_types=self._types))
