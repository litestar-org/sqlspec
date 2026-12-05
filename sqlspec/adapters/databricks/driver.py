"""Synchronous Databricks SQL Warehouse execution driver and Cloud Fetch Arrow pipelines."""

import contextlib
import importlib
import io
import os
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.databricks._typing import DatabricksCursor
from sqlspec.adapters.databricks.core import (
    DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS,
    build_copy_into_volume_sql,
    build_empty_arrow_table_from_description,
    build_put_volume_sql,
    build_remove_volume_sql,
    build_volume_stage_path,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    descriptor_column_name,
    descriptor_type_code,
    driver_profile,
    format_databricks_identifier,
    is_databricks_error,
    is_local_path_allowed,
    normalize_column_names,
    normalize_execute_parameters,
    normalize_many_parameters,
    resolve_rowcount,
)
from sqlspec.adapters.databricks.type_converter import DATABRICKS_SEMI_STRUCTURED_TYPE_CODES, DatabricksOutputConverter
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.core.result._base import build_arrow_result_from_reader, build_arrow_result_from_table
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE, SyncRowStream
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import (
    ImproperConfigurationError,
    NotFoundError,
    OperationalError,
    PermissionDeniedError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
)
from sqlspec.storage._staging_sql import build_create_table_from_arrow_schema
from sqlspec.storage._utils import import_pyarrow, import_pyarrow_parquet
from sqlspec.typing import ArrowReturnFormat, import_optional
from sqlspec.utils.arrow_helpers import arrow_reader_with_deferred_close
from sqlspec.utils.correlation import CorrelationContext
from sqlspec.utils.module_loader import ensure_pyarrow
from sqlspec.utils.serializers._json import to_json
from sqlspec.utils.text import quote_backtick_identifier, split_qualified_identifier

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.databricks.data_dictionary import DatabricksSyncDataDictionary
    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import ArrowResult, SQLResult
    from sqlspec.core.statement import Statement
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import StatementParameters

__all__ = (
    "DEFAULT_ARROW_FETCH_SIZE",
    "DatabricksDriver",
    "DatabricksExceptionHandler",
    "build_arrow_reader_from_cursor",
    "materialize_arrow_table_from_batches",
)

DEFAULT_ARROW_FETCH_SIZE: Final[int] = 10_000
_MAX_SCHEMA_PARTS: Final[int] = 2
_SHOW_SCHEMAS_FALLBACK_MARKERS: Final[tuple[str, ...]] = (
    "system.information_schema",
    "information_schema",
    "table_or_view_not_found",
    "insufficient_permissions",
    "uc_not_enabled",
    "hive_metastore",
)


def materialize_arrow_table_from_batches(cursor: Any, driver_features: Mapping[str, Any]) -> Any:
    """Materialize a PyArrow table from a Databricks cursor, preferring Cloud Fetch ``fetchall_arrow``.

    Normalizes column names according to ``driver_features``, constructs an empty typed table
    from ``cursor.description`` when no rows are returned, and falls back to ``cursor.fetchall()``
    when Arrow fetching is unavailable.

    Args:
        cursor: Executed Databricks DB-API cursor.
        driver_features: Normalized Databricks driver feature mapping.

    Returns:
        Materialized ``pyarrow.Table``.
    """
    fetchall_arrow = getattr(cursor, "fetchall_arrow", None)
    if callable(fetchall_arrow):
        try:
            table: Any = fetchall_arrow()
        except Exception as exc:
            if not _is_arrow_fallback_error(exc):
                raise
            return _rows_to_arrow_table(cursor, driver_features)
        if table is None or table.num_rows == 0:
            if cursor.description or table is None:
                return build_empty_arrow_table_from_description(cursor.description, driver_features)
            return _normalize_arrow_table(table, driver_features)
        return _normalize_arrow_table(table, driver_features)

    pa = import_pyarrow()
    tables = list(_iter_arrow_tables(cursor, driver_features, chunk_size=DEFAULT_ARROW_FETCH_SIZE))
    if not tables:
        return build_empty_arrow_table_from_description(cursor.description, driver_features)
    return tables[0] if len(tables) == 1 else pa.concat_tables(tables, promote_options="default")


def build_arrow_reader_from_cursor(
    cursor: Any,
    cursor_close_callback: Callable[[], None],
    driver_features: Mapping[str, Any],
    *,
    batch_size: int | None = None,
) -> Any:
    """Build a streaming ``RecordBatchReader`` with deferred cursor closure on exhaustion or early close.

    Pulls chunked Arrow tables using ``fetchmany_arrow`` (defaulting to
    ``DEFAULT_ARROW_FETCH_SIZE``), materializes the first chunk or empty schema before
    returning, casts subsequent chunks to the initial schema when needed, and closes the
    cursor on setup error, stream exhaustion, or explicit ``close()``.

    Args:
        cursor: Executed Databricks DB-API cursor.
        cursor_close_callback: Idempotent callback closing the tracked cursor.
        driver_features: Normalized Databricks driver feature mapping.
        batch_size: Optional maximum rows per Arrow chunk and record batch.

    Returns:
        ``pyarrow.RecordBatchReader`` wrapped with deferred cursor closure.

    Raises:
        ValueError: If ``batch_size`` is provided and not positive.
    """
    pa = import_pyarrow()
    closed = False

    def close_once() -> None:
        nonlocal closed
        if not closed:
            closed = True
            cursor_close_callback()

    if batch_size is not None and batch_size <= 0:
        close_once()
        msg = "batch_size must be a positive integer"
        raise ValueError(msg)

    try:
        fetch_size = batch_size if batch_size is not None else DEFAULT_ARROW_FETCH_SIZE
        tables = iter(_iter_arrow_tables(cursor, driver_features, chunk_size=fetch_size))
        first = next(tables, None)
        if first is None:
            first = build_empty_arrow_table_from_description(cursor.description, driver_features)
    except BaseException:
        close_once()
        raise

    def batches() -> Iterator[Any]:
        try:
            yield from first.to_batches(max_chunksize=batch_size)
            for table in tables:
                if table.schema != first.schema:
                    table = table.cast(first.schema)
                yield from table.to_batches(max_chunksize=batch_size)
        finally:
            close_once()

    reader = pa.RecordBatchReader.from_batches(first.schema, batches())
    return arrow_reader_with_deferred_close(reader, close_once)


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksExceptionHandler(BaseSyncExceptionHandler):
    """Capture mapped Databricks connector exceptions for deferred re-raising."""

    __slots__ = ()

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        if exc_type is not None and is_databricks_error(exc_val):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksDriver(SyncDriverAdapterBase):
    """Execute Databricks SQL Warehouse statements, scripts, transactions, and asynchronous queries."""

    __slots__ = (
        "_active_stream_cursors",
        "_async_cursors",
        "_async_statements",
        "_column_name_cache",
        "_data_dictionary",
        "_in_transaction",
        "_migration_schema_restore",
        "_session_query_tags",
    )
    dialect: "DialectType | None" = "databricks"
    native_arrow_export: ClassVar[bool] = True

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )
        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._active_stream_cursors: dict[int, Any] = {}
        self._async_cursors: dict[str, Any] = {}
        self._async_statements: dict[str, SQL] = {}
        self._column_name_cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
        self._data_dictionary: DatabricksSyncDataDictionary | None = None
        self._in_transaction: bool = False
        self._migration_schema_restore: tuple[str | None, str] | None = None
        raw_tags = getattr(connection, "_query_tags", None)
        self._session_query_tags: dict[str, str] = (
            {str(key): str(value) for key, value in raw_tags.items()} if isinstance(raw_tags, Mapping) else {}
        )

    @property
    def data_dictionary(self) -> "DatabricksSyncDataDictionary":
        """Return the lazily loaded Databricks Unity Catalog data dictionary.

        Raises:
            NotImplementedError: If the Databricks data dictionary module is not installed.
        """
        if self._data_dictionary is None:
            try:
                module = importlib.import_module("sqlspec.adapters.databricks.data_dictionary")
            except ModuleNotFoundError as exc:
                if exc.name == "sqlspec.adapters.databricks.data_dictionary":
                    msg = "Databricks data dictionary is not installed"
                    raise NotImplementedError(msg) from exc
                raise
            dictionary_cls = getattr(module, "DatabricksSyncDataDictionary", None)
            if dictionary_cls is None:
                msg = "Databricks data dictionary is not installed"
                raise NotImplementedError(msg)
            self._data_dictionary = cast("DatabricksSyncDataDictionary", dictionary_cls())
        return self._data_dictionary

    def close(self) -> None:
        """Close and clear all tracked stream and asynchronous query cursors."""
        stream_cursors, self._active_stream_cursors = self._active_stream_cursors, {}
        for cursor in stream_cursors.values():
            with contextlib.suppress(Exception):
                cursor.close()
        async_cursors, self._async_cursors = self._async_cursors, {}
        self._async_statements.clear()
        for cursor in async_cursors.values():
            with contextlib.suppress(Exception):
                cursor.close()

    def with_cursor(self, connection: Any) -> DatabricksCursor:
        """Acquire a Databricks cursor context manager that closes on exit."""
        return DatabricksCursor(connection)

    def handle_database_exceptions(self) -> DatabricksExceptionHandler:
        """Create a deferred Databricks exception handler."""
        return DatabricksExceptionHandler()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Materialize rows with normalized column names and optional semi-structured JSON decoding."""
        converter = (
            DatabricksOutputConverter(self.driver_features.get("json_deserializer"))
            if self.driver_features.get("enable_json_deserialization", True)
            else None
        )
        data, names, _ = collect_rows(
            fetched,
            cursor.description,
            self._column_name_cache,
            converter=converter,
            enable_lowercase_column_names=bool(self.driver_features.get("enable_lowercase_column_names", True)),
        )
        return data, names, len(data)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Return known affected row count from a Databricks cursor, or minus one."""
        return resolve_rowcount(cursor)

    def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Compile, bind, execute, and materialize a single Databricks SQL statement."""
        sql, params = self._compiled_sql(statement, self.statement_config)
        self._execute_cursor(cursor, sql, params, statement=statement)
        if statement.returns_rows() or self._should_force_select(statement, cursor):
            data, names, count = self.collect_rows(cursor, cursor.fetchall())
            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=names,
                data_row_count=count,
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a batched DML statement via ``cursor.executemany`` when parameter rows are non-empty."""
        sql, params = self._compiled_sql(statement, self.statement_config)
        rows = normalize_many_parameters(params)
        affected = 0
        if rows:
            cursor.executemany(sql, rows)
            affected = resolve_rowcount(cursor)
        return self.create_execution_result(cursor, rowcount_override=affected, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Split a Databricks SQL script and execute each statement on its own cursor."""
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        statements = self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)
        statement_count = len(statements)
        runtime = self._observability
        has_observers = runtime is not None and runtime.has_statement_observers
        successful = 0
        for index, text in enumerate(statements):
            started = perf_counter() if has_observers else 0.0
            rows_affected: int | None = None
            with self.with_cursor(self.connection) as owned_cursor:
                self._execute_cursor(owned_cursor, text, None)
                if has_observers:
                    rows_affected = resolve_rowcount(owned_cursor)
            if has_observers:
                duration = perf_counter() - started
                single_statement = self._sub_statement(text, prepared_parameters)
                try:
                    operation = single_statement.operation_type
                finally:
                    self._release_pooled_statement(single_statement)
                self._emit_script_statement_event(
                    sql=text,
                    parameters=prepared_parameters,
                    operation=operation,
                    rows_affected=rows_affected,
                    duration_s=duration,
                    started_at=started,
                    profile=None,
                    script_ordinal=index,
                    script_statement_count=statement_count,
                )
            successful += 1
        return self.create_execution_result(
            cursor, statement_count=statement_count, successful_statements=successful, is_script_result=True
        )

    def begin(self) -> None:
        """Begin an interactive transaction when ``ignore_transactions=False`` is configured.

        Raises:
            ImproperConfigurationError: If the session has already closed.
            TransactionError: If the connection has ``ignore_transactions=True``.
        """
        if self._ignore_transactions():
            msg = (
                "Interactive transactions require ignore_transactions=False and "
                "Unity Catalog catalog-managed tables (DBR >=18.0)"
            )
            raise TransactionError(msg)
        handler = self.handle_database_exceptions()
        with handler, self.with_cursor(self.connection) as cursor:
            cursor.execute("BEGIN TRANSACTION")
        self._check_pending_exception(handler)
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active transaction, acting as a no-op when ``ignore_transactions=True``."""
        if self._ignore_transactions():
            return
        handler = self.handle_database_exceptions()
        self._run_with_exception_handler(handler, self.connection.commit)
        self._check_pending_exception(handler)
        self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active transaction, acting as a no-op when ignored and idle."""
        if self._ignore_transactions() and not self._in_transaction:
            return
        handler = self.handle_database_exceptions()
        self._run_with_exception_handler(handler, self.connection.rollback)
        self._check_pending_exception(handler)
        self._in_transaction = False

    def create_savepoint(self, name: str) -> None:
        """Reject unsupported Databricks savepoints."""
        msg = "Databricks does not support savepoints"
        raise NotImplementedError(msg)

    def release_savepoint(self, name: str) -> None:
        """Reject unsupported Databricks savepoints."""
        msg = "Databricks does not support savepoints"
        raise NotImplementedError(msg)

    def rollback_to_savepoint(self, name: str) -> None:
        """Reject unsupported Databricks savepoints."""
        msg = "Databricks does not support savepoints"
        raise NotImplementedError(msg)

    def execute_async_query(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> str:
        """Submit an asynchronous warehouse query and return its tracked query identifier.

        The underlying cursor remains open and owned by the driver until
        :meth:`fetch_async_query_result`, :meth:`cancel_query`, or :meth:`close` completes.

        Args:
            statement: SQL string, ``SQL`` object, or query builder to submit.
            *parameters: Positional parameters or statement filters.
            statement_config: Optional statement configuration override.
            **kwargs: Named parameters or execution overrides.

        Returns:
            Warehouse query identifier string.

        Raises:
            ImproperConfigurationError: If the session has already closed.
            SQLSpecError: If submission fails or returns an empty query identifier.
        """
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        config = statement_config or self.statement_config
        prepared = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
        sql, params = self._compiled_sql(prepared, config)
        query_ids: list[str] = []
        owned_cursors: list[Any] = []

        def submit() -> "SQLResult":
            handler = self.handle_database_exceptions()
            cursor: Any = None
            result: SQLResult | None = None
            try:
                with handler:
                    cursor = self.connection.cursor()
                    cursor.execute_async(
                        sql, normalize_execute_parameters(params), **self._statement_execute_options(prepared)
                    )
                    raw_query_id = getattr(cursor, "query_id", None)
                    if raw_query_id:
                        query_ids.append(str(raw_query_id))
                    result = self.build_statement_result(
                        prepared, self.create_execution_result(cursor, rowcount_override=0)
                    )
                self._check_pending_exception(handler)
            except BaseException:
                if cursor is not None:
                    with contextlib.suppress(Exception):
                        cursor.close()
                raise
            if not query_ids:
                if cursor is not None:
                    with contextlib.suppress(Exception):
                        cursor.close()
                msg = "Databricks did not return an asynchronous query identifier"
                raise SQLSpecError(msg)
            if result is None:
                if cursor is not None:
                    with contextlib.suppress(Exception):
                        cursor.close()
                msg = "Databricks asynchronous submission produced no result"
                raise SQLSpecError(msg)
            owned_cursors.append(cursor)
            return result

        try:
            self._execute_with_observability_sync(
                compiled_sql=sql,
                execution_parameters=params,
                operation=prepared.operation_type,
                is_many=False,
                is_script=False,
                runner=submit,
            )
        except BaseException:
            if owned_cursors:
                with contextlib.suppress(Exception):
                    owned_cursors[0].close()
            raise

        query_id = query_ids[0]
        previous = self._async_cursors.get(query_id)
        if previous is not None and previous is not owned_cursors[0]:
            with contextlib.suppress(Exception):
                previous.close()
        self._async_statements[query_id] = prepared
        self._async_cursors[query_id] = owned_cursors[0]
        return query_id

    def fetch_async_query_result(
        self, query_id: str, *, statement_config: StatementConfig | None = None
    ) -> "SQLResult":
        """Wait for a submitted asynchronous warehouse query, materialize its result, and close its cursor.

        Args:
            query_id: Identifier returned by :meth:`execute_async_query`.
            statement_config: Optional statement configuration override.

        Returns:
            Materialized ``SQLResult`` for the completed warehouse query.

        Raises:
            ImproperConfigurationError: If the session has already closed.
            NotFoundError: If ``query_id`` is not tracked by this driver.
            SQLSpecError: If fetching the asynchronous result fails.
        """
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        cursor = self._async_cursors.pop(query_id, None)
        statement = self._async_statements.pop(query_id, None)
        if cursor is None or statement is None:
            if cursor is not None:
                with contextlib.suppress(Exception):
                    cursor.close()
            msg = f"Unknown Databricks asynchronous query identifier: {query_id}"
            raise NotFoundError(msg)

        sql, params = self._compiled_sql(statement, statement_config or statement.statement_config)

        def fetch() -> "SQLResult":
            handler = self.handle_database_exceptions()
            result: SQLResult | None = None
            with handler:
                cursor.get_async_execution_result()
                if cursor.description:
                    fetched = cursor.fetchall()
                    data, names, count = self.collect_rows(cursor, fetched)
                    execution = self.create_execution_result(
                        cursor,
                        selected_data=data,
                        column_names=names,
                        data_row_count=count,
                        is_select_result=True,
                        row_format="tuple",
                    )
                else:
                    execution = self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))
                result = self.build_statement_result(statement, execution)
            self._check_pending_exception(handler)
            if result is None:
                msg = "Databricks asynchronous result is unavailable"
                raise SQLSpecError(msg)
            return result

        try:
            return self._execute_with_observability_sync(
                compiled_sql=sql,
                execution_parameters=params,
                operation=statement.operation_type,
                is_many=False,
                is_script=False,
                runner=fetch,
            )
        finally:
            with contextlib.suppress(Exception):
                cursor.close()

    def cancel_query(self, query_id: str) -> None:
        """Cancel a tracked asynchronous warehouse query and close its cursor.

        Args:
            query_id: Identifier returned by :meth:`execute_async_query`.

        Raises:
            ImproperConfigurationError: If the session has already closed.
            NotFoundError: If ``query_id`` is not tracked by this driver.
        """
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        cursor = self._async_cursors.pop(query_id, None)
        self._async_statements.pop(query_id, None)
        if cursor is None:
            msg = f"Unknown Databricks asynchronous query identifier: {query_id}"
            raise NotFoundError(msg)
        handler = self.handle_database_exceptions()
        try:
            self._run_with_exception_handler(handler, cursor.cancel)
            self._check_pending_exception(handler)
        finally:
            with contextlib.suppress(Exception):
                cursor.close()

    def select_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        return_format: ArrowReturnFormat = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Export Databricks query results as Apache Arrow via Cloud Fetch or chunked streaming.

        Args:
            statement: SQL string, ``SQL`` object, or query builder to execute.
            *parameters: Positional parameters or statement filters.
            statement_config: Optional statement configuration override.
            return_format: Output shape (``"table"``, ``"reader"``, ``"batch"``, or ``"batches"``).
            native_only: Accepted for base driver parity; Databricks always attempts Cloud Fetch Arrow first.
            batch_size: Optional row chunk size for streaming readers or batch splitting.
            arrow_schema: Optional target ``pyarrow.Schema`` for output casting.
            **kwargs: Named parameters or execution overrides.

        Returns:
            ``ArrowResult`` holding the requested Arrow payload.

        Raises:
            ImproperConfigurationError: If the session has already closed.
            SQLSpecError: If Databricks produces no Arrow result or raises a connector error.
        """
        _ = native_only
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        ensure_pyarrow()
        config = statement_config or self.statement_config
        prepared = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
        cursor = self.connection.cursor()
        handler = self.handle_database_exceptions()
        result: ArrowResult | None = None
        close_cursor: Callable[[], None] | None = None
        reader_owned = False
        try:
            with handler:
                sql, params = self._compiled_sql(prepared, config)
                self._execute_cursor(cursor, sql, params, statement=prepared)
                if return_format == "reader":
                    close_cursor = self._track_stream_cursor(cursor)
                    reader = build_arrow_reader_from_cursor(
                        cursor, close_cursor, self.driver_features, batch_size=batch_size
                    )
                    result = build_arrow_result_from_reader(
                        prepared, reader, return_format=return_format, batch_size=batch_size, arrow_schema=arrow_schema
                    )
                    reader_owned = True
                else:
                    table = materialize_arrow_table_from_batches(cursor, self.driver_features)
                    result = build_arrow_result_from_table(
                        prepared, table, return_format=return_format, batch_size=batch_size, arrow_schema=arrow_schema
                    )
            self._check_pending_exception(handler)
        finally:
            if not reader_owned:
                if close_cursor is not None:
                    with contextlib.suppress(Exception):
                        close_cursor()
                else:
                    self._active_stream_cursors.pop(id(cursor), None)
                    with contextlib.suppress(Exception):
                        cursor.close()
        if result is None:
            msg = "Databricks did not produce an Arrow result"
            raise SQLSpecError(msg)
        return result

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a lazy Cloud Fetch Arrow-backed row stream."""
        return SyncRowStream(_DatabricksArrowStreamSource(self, statement, chunk_size))

    def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
    ) -> "StorageBridgeJob":
        """Stream a Databricks query to storage through the Arrow bridge.

        Args:
            statement: SQL query string or ``SQL`` object to export.
            destination: Target storage path or URI.
            *parameters: Positional query parameters or statement filters.
            statement_config: Optional statement configuration override.
            partitioner: Optional partitioner metadata attached to job telemetry.
            format_hint: Optional output storage format hint (for example ``"parquet"``).
            telemetry: Optional inbound telemetry mapping merged into the job telemetry.

        Returns:
            ``StorageBridgeJob`` describing the completed export and telemetry.
        """
        self._require_capability("arrow_export_enabled")
        result = self._select_for_storage(statement, *parameters, statement_config=statement_config)
        payload = self._write_storage_result(
            result, destination, format_hint=format_hint, pipeline=self._storage_pipeline()
        )
        self._attach_partition_telemetry(payload, partitioner)
        return self._storage_job(payload, telemetry)

    def has_schema(self, schema: str) -> bool:
        """Check whether a Databricks schema exists via ``system.information_schema`` with ``SHOW SCHEMAS`` fallback.

        Args:
            schema: Unqualified schema name or two-part ``catalog.schema`` identifier.

        Returns:
            ``True`` when the schema exists in the target or current catalog, else ``False``.

        Raises:
            ImproperConfigurationError: If ``schema`` is invalid or exceeds two identifier parts.
        """
        catalog_name, schema_name = _parse_databricks_schema_identifier(schema)
        if catalog_name is not None and catalog_name.lower() == "hive_metastore":
            return self._has_schema_via_show(catalog_name=catalog_name, schema_name=schema_name)
        try:
            if catalog_name is not None:
                count = self.select_value_or_none(
                    "SELECT COUNT(*) FROM system.information_schema.schemata "
                    "WHERE LOWER(catalog_name) = LOWER(:catalog_name) AND LOWER(schema_name) = LOWER(:schema_name)",
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                )
            else:
                count = self.select_value_or_none(
                    "SELECT COUNT(*) FROM system.information_schema.schemata "
                    "WHERE LOWER(catalog_name) = LOWER(current_catalog()) AND LOWER(schema_name) = LOWER(:schema_name)",
                    schema_name=schema_name,
                )
        except Exception as exc:
            if not _should_fallback_to_show_schemas(exc):
                raise
            return self._has_schema_via_show(catalog_name=catalog_name, schema_name=schema_name)
        return bool(count)

    def set_migration_session_schema(self, schema: str) -> None:
        """Capture the current catalog and schema once, then switch the session to a validated target schema.

        Args:
            schema: Unqualified schema name or two-part ``catalog.schema`` identifier.

        Raises:
            ImproperConfigurationError: If ``schema`` is invalid or exceeds two identifier parts.
            SQLSpecError: If the active session schema cannot be captured for restoration.
        """
        target_catalog, target_schema = _parse_databricks_schema_identifier(schema)
        if self._migration_schema_restore is None:
            current = self.select_one("SELECT current_catalog() AS catalog_name, current_schema() AS schema_name")
            normalized = {str(key).lower(): value for key, value in current.items()}
            prior_catalog = normalized.get("catalog_name")
            prior_schema = normalized.get("schema_name")
            if not isinstance(prior_schema, str) or not prior_schema.strip():
                msg = "Cannot switch Databricks migration schema without a restorable current schema"
                raise SQLSpecError(msg)
            captured_catalog = prior_catalog if isinstance(prior_catalog, str) and prior_catalog.strip() else None
            self._migration_schema_restore = (captured_catalog, prior_schema)
        if target_catalog is not None:
            self.execute(f"USE CATALOG {quote_backtick_identifier(target_catalog)}")
        self.execute(f"USE SCHEMA {quote_backtick_identifier(target_schema)}")

    def reset_migration_session_schema(self) -> None:
        """Restore the captured catalog and schema, clearing the saved scope only after success."""
        previous = self._migration_schema_restore
        if previous is None:
            return
        prior_catalog, prior_schema = previous
        if prior_catalog is not None:
            self.execute(f"USE CATALOG {quote_backtick_identifier(prior_catalog)}")
        self.execute(f"USE SCHEMA {quote_backtick_identifier(prior_schema)}")
        self._migration_schema_restore = None

    def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        batch_size: int = 10_000,
        if_not_exists: bool = False,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: bool | str | None = None,
        conflict_keys: Sequence[str] | None = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: Sequence[str] | None = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: Mapping[str, str] | None = None,
    ) -> "StorageBridgeJob":
        """Load Apache Arrow data into Databricks via Unity Catalog Volumes Parquet staging or batched inserts.

        Args:
            table: Target Databricks table identifier (1-, 2-, or 3-part).
            source: ``ArrowResult``, ``pyarrow.Table``, ``RecordBatch``, reader, or Arrow-coercible payload.
            batch_size: Maximum number of rows per batched ``INSERT`` fallback chunk.
            if_not_exists: Create the target Delta table from the Arrow schema before loading when ``True``.
            partitioner: Optional partitioner metadata attached to job telemetry.
            overwrite: Execute ``DELETE FROM`` on the target before inserting or copying rows when ``True``.
            telemetry: Optional inbound telemetry mapping merged into the returned job.
            stage_table: Optional staging table flag or explicit staging table name.
            conflict_keys: Optional conflict key columns enabling staged ``MERGE INTO`` upserts.
            on_conflict: Conflict action (``"update"`` or ``"nothing"``).
            exclude_update_columns: Optional columns excluded from ``MERGE`` updates.
            drop_stage_table: Whether to drop the staging table after merge completion.
            drop_indexes: Accepted for base driver parity (no-op on Delta Lake tables).
            concurrent_indexes: Accepted for base driver parity.
            type_casts: Optional column-to-SQL-type mapping for staged ``CAST`` projections.

        Returns:
            ``StorageBridgeJob`` describing the completed load and telemetry.

        Raises:
            ImproperConfigurationError: If the session is closed or target identifiers/volume paths are invalid.
            ValueError: If ``batch_size`` is not positive.
        """
        self._require_capability("arrow_import_enabled")
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        if batch_size <= 0:
            msg = "batch_size must be positive"
            raise ValueError(msg)
        arrow_table = self._coerce_arrow_table(source)
        formatted = format_databricks_identifier(table)
        if if_not_exists:
            self.execute(build_create_table_from_arrow_schema(formatted, arrow_table, dialect="databricks"))
        if stage_table or conflict_keys or drop_indexes:

            def _raw_load(
                target: str,
                payload: Any,
                *,
                partitioner: dict[str, object] | None = None,
                overwrite: bool = False,
                telemetry: "StorageTelemetry | None" = None,
            ) -> "StorageBridgeJob":
                return self._load_from_arrow_physical(
                    target,
                    payload,
                    batch_size=batch_size,
                    partitioner=partitioner,
                    overwrite=overwrite,
                    telemetry=telemetry,
                )

            return self._execute_staged_load_sync(
                formatted,
                arrow_table,
                raw_loader=_raw_load,
                partitioner=partitioner,
                overwrite=overwrite,
                telemetry=telemetry,
                stage_table=format_databricks_identifier(stage_table) if isinstance(stage_table, str) else stage_table,
                conflict_keys=conflict_keys,
                on_conflict=on_conflict,
                exclude_update_columns=exclude_update_columns,
                drop_stage_table=drop_stage_table,
                drop_indexes=drop_indexes,
                concurrent_indexes=concurrent_indexes,
                type_casts=type_casts,
            )
        return self._load_from_arrow_physical(
            formatted,
            arrow_table,
            batch_size=batch_size,
            partitioner=partitioner,
            overwrite=overwrite,
            telemetry=telemetry,
        )

    def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "StorageFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        storage_options: "dict[str, Any] | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        checkpoint_table: str | None = None,
        checkpoint_phase: str = "default",
        max_workers: int = 1,
        executor: Literal["thread", "process"] = "thread",
        arrow_schema: Any = None,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load artifacts from storage directly via UC Volumes Parquet staging or the Arrow pipeline.

        When Unity Catalog Volumes staging is enabled, ``source`` is an allowed local Parquet
        file, and no staging table, merge keys, checkpoints, schema casts, or custom storage
        options are requested, uploads the file directly via ``PUT INTO`` and ``COPY INTO``.
        Otherwise delegates to the generic sync storage ingestion pipeline.

        Args:
            table: Target Databricks table identifier.
            source: Storage path, URI, prefix, glob pattern, or sequence of sources.
            file_format: Source artifact format (for example ``"parquet"``).
            partitioner: Optional partitioner metadata attached to telemetry.
            overwrite: Whether to delete existing target rows before loading.
            storage_options: Optional backend storage configuration overrides.
            stage_table: Optional staging table flag or explicit staging table name.
            conflict_keys: Optional conflict key columns for server-side merge/upsert.
            on_conflict: Conflict action (``"update"`` or ``"nothing"``).
            exclude_update_columns: Optional columns excluded from ``SET`` updates.
            drop_stage_table: Whether to drop the staging table after merge.
            drop_indexes: Whether to drop and rebuild secondary indexes (no-op on Delta).
            concurrent_indexes: Accepted for base driver parity.
            checkpoint_table: Optional table name for multi-shard checkpoint tracking.
            checkpoint_phase: Checkpoint phase identifier.
            max_workers: Maximum parallel workers for multi-shard ingestion.
            executor: Worker pool executor type.
            arrow_schema: Optional explicit PyArrow schema for decode pinning.
            type_casts: Optional column-to-SQL-type mapping for staged casts.

        Returns:
            ``StorageBridgeJob`` with execution telemetry.
        """
        volume_path = self.driver_features.get("staging_volume_path")
        allowed_paths = _connection_staging_allowed_paths(self.connection)
        if (
            bool(self.driver_features.get("enable_volume_staging", False))
            and isinstance(volume_path, str)
            and bool(volume_path)
            and file_format == "parquet"
            and isinstance(source, (str, Path))
            and not stage_table
            and not conflict_keys
            and not drop_indexes
            and checkpoint_table is None
            and arrow_schema is None
            and not type_casts
            and not storage_options
        ):
            local_path = Path(source)
            if local_path.is_file() and is_local_path_allowed(local_path, allowed_paths):
                return self._load_local_parquet_to_volume(
                    table, local_path, volume_path=volume_path, partitioner=partitioner, overwrite=overwrite
                )
        return super().load_from_storage(
            table,
            source,
            file_format=file_format,
            partitioner=partitioner,
            overwrite=overwrite,
            storage_options=storage_options,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            checkpoint_table=checkpoint_table,
            checkpoint_phase=checkpoint_phase,
            max_workers=max_workers,
            executor=executor,
            arrow_schema=arrow_schema,
            type_casts=type_casts,
        )

    def _has_schema_via_show(self, *, catalog_name: str | None, schema_name: str) -> bool:
        sql = (
            f"SHOW SCHEMAS IN {quote_backtick_identifier(catalog_name)}" if catalog_name is not None else "SHOW SCHEMAS"
        )
        rows = self.select(sql)
        target = schema_name.lower()
        for row in rows:
            normalized = {str(key).lower(): value for key, value in row.items()}
            raw = normalized.get("schema_name")
            if raw is None:
                raw = normalized.get("databasename")
            if raw is None:
                raw = normalized.get("namespace")
            if raw is None and normalized:
                raw = next(iter(normalized.values()))
            if raw is not None and str(raw).strip().lower() == target:
                return True
        return False

    def _load_from_arrow_physical(
        self,
        table: str,
        source: Any,
        *,
        batch_size: int = 10_000,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
    ) -> "StorageBridgeJob":
        arrow_table = self._coerce_arrow_table(source)
        formatted = format_databricks_identifier(table)
        threshold = int(self.driver_features.get("stage_parquet_threshold_rows", DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS))
        volume_path = self.driver_features.get("staging_volume_path")
        if (
            arrow_table.num_rows > 0
            and bool(self.driver_features.get("enable_volume_staging", False))
            and volume_path is not None
            and arrow_table.num_rows >= threshold
        ):
            self._load_volume_parquet_stage(formatted, arrow_table, volume_path=volume_path, overwrite=overwrite)
        elif arrow_table.num_rows > 0 or overwrite:
            if overwrite:
                self.execute(f"DELETE FROM {formatted}")
            if arrow_table.num_rows > 0 and arrow_table.num_columns > 0:
                pa = import_pyarrow()
                nested = {field.name for field in arrow_table.schema if pa.types.is_nested(field.type)}
                serializer = self.driver_features.get("json_serializer", to_json)
                column_names = list(arrow_table.column_names)
                columns_sql = ", ".join(quote_backtick_identifier(name) for name in column_names)
                is_named = (
                    self.statement_config.parameter_config.default_execution_parameter_style
                    == ParameterStyle.NAMED_COLON
                )
                if is_named:
                    param_names = [f"p{index}" for index in range(len(column_names))]
                    placeholders = ", ".join(f":{name}" for name in param_names)
                    insert_sql = f"INSERT INTO {formatted} ({columns_sql}) VALUES ({placeholders})"
                    for batch in arrow_table.to_batches(max_chunksize=batch_size):
                        named_rows: list[dict[str, Any]] = [
                            {
                                param_name: (
                                    serializer(row[col_name])
                                    if col_name in nested and row[col_name] is not None
                                    else row[col_name]
                                )
                                for col_name, param_name in zip(column_names, param_names, strict=True)
                            }
                            for row in batch.to_pylist()
                        ]
                        self.execute_many(insert_sql, named_rows)
                else:
                    placeholders = ", ".join("?" for _ in column_names)
                    insert_sql = f"INSERT INTO {formatted} ({columns_sql}) VALUES ({placeholders})"
                    for batch in arrow_table.to_batches(max_chunksize=batch_size):
                        positional_rows: list[tuple[Any, ...]] = [
                            tuple(
                                serializer(row[col_name])
                                if col_name in nested and row[col_name] is not None
                                else row[col_name]
                                for col_name in column_names
                            )
                            for row in batch.to_pylist()
                        ]
                        self.execute_many(insert_sql, positional_rows)
        payload = self._ingest_telemetry(arrow_table)
        payload["destination"] = table
        self._attach_partition_telemetry(payload, partitioner)
        return self._storage_job(payload, telemetry)

    def _load_volume_parquet_stage(self, table: str, arrow_table: Any, *, volume_path: str, overwrite: bool) -> None:
        pq = import_pyarrow_parquet()
        remote_path = build_volume_stage_path(volume_path)
        allowed_paths = _connection_staging_allowed_paths(self.connection)
        allowed_dir = _resolve_writable_staging_dir(allowed_paths)
        handler = self.handle_database_exceptions()
        with handler, self.with_cursor(self.connection) as cursor:
            try:
                if allowed_dir is not None:
                    with TemporaryDirectory(dir=allowed_dir, prefix="sqlspec_dbx_") as directory:
                        local_file = Path(directory) / "part_0.parquet"
                        pq.write_table(arrow_table, local_file)
                        if is_local_path_allowed(local_file, allowed_paths):
                            cursor.execute(build_put_volume_sql(str(local_file), remote_path))
                        else:
                            buffer = io.BytesIO()
                            pq.write_table(arrow_table, buffer)
                            buffer.seek(0)
                            cursor.execute(build_put_volume_sql("__input_stream__", remote_path), input_stream=buffer)
                else:
                    buffer = io.BytesIO()
                    pq.write_table(arrow_table, buffer)
                    buffer.seek(0)
                    cursor.execute(build_put_volume_sql("__input_stream__", remote_path), input_stream=buffer)
                if overwrite:
                    cursor.execute(f"DELETE FROM {table}")
                cursor.execute(build_copy_into_volume_sql(table, remote_path))
            finally:
                with contextlib.suppress(Exception):
                    cursor.execute(build_remove_volume_sql(remote_path))
        self._check_pending_exception(handler)

    def _load_local_parquet_to_volume(
        self,
        table: str,
        local_path: Path,
        *,
        volume_path: str,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
    ) -> "StorageBridgeJob":
        self._require_capability("arrow_import_enabled")
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        formatted = format_databricks_identifier(table)
        remote_path = build_volume_stage_path(volume_path)
        resolved_local = local_path.resolve()
        bytes_processed = resolved_local.stat().st_size
        started = perf_counter()
        handler = self.handle_database_exceptions()
        with handler, self.with_cursor(self.connection) as cursor:
            try:
                cursor.execute(build_put_volume_sql(str(resolved_local), remote_path))
                if overwrite:
                    cursor.execute(f"DELETE FROM {formatted}")
                cursor.execute(build_copy_into_volume_sql(formatted, remote_path))
            finally:
                with contextlib.suppress(Exception):
                    cursor.execute(build_remove_volume_sql(remote_path))
        self._check_pending_exception(handler)
        payload: StorageTelemetry = {
            "destination": formatted,
            "bytes_processed": bytes_processed,
            "duration_s": perf_counter() - started,
            "format": "parquet",
        }
        self._attach_partition_telemetry(payload, partitioner)
        return self._storage_job(payload)

    def _ignore_transactions(self) -> bool:
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        flag = getattr(self.connection, "_ignore_transactions", None)
        if flag is None:
            flag = getattr(self.connection, "ignore_transactions", True)
        return bool(flag)

    def _track_stream_cursor(self, cursor: Any) -> Callable[[], None]:
        self._active_stream_cursors[id(cursor)] = cursor

        def close_cursor() -> None:
            owned = self._active_stream_cursors.pop(id(cursor), None)
            if owned is not None:
                owned.close()

        return close_cursor

    def _statement_execute_options(self, statement: SQL | None = None) -> dict[str, Any]:
        if not self.driver_features.get("enable_query_tag_correlation"):
            return {}
        correlation = CorrelationContext.get()
        if not correlation:
            return {}
        tags: dict[str, str] = dict(self._session_query_tags)
        tags["sqlspec_correlation"] = correlation
        if statement is not None:
            tags["sqlspec_read_only"] = "true" if statement.is_read_only() else "false"
        return {"query_tags": tags} if tags else {}

    def _execute_cursor(self, cursor: Any, sql: str, params: Any, *, statement: SQL | None = None) -> None:
        options = self._statement_execute_options(statement)
        cursor.execute(sql, normalize_execute_parameters(params), **options)

    def _execute_cache_hit_with_cursor(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Apply statement correlation and Databricks row semantics on cache hits."""
        statement = self._cached_statement(
            sql, params, cached, params, params_are_simple=True, compiled_sql=self._format_wire_sql(cached.compiled_sql)
        )
        try:
            with self.with_cursor(self.connection) as cursor:
                return self.build_statement_result(statement, self.dispatch_execute(cursor, statement))
        finally:
            self._release_pooled_statement(statement)

    def _connection_in_transaction(self) -> bool:
        return self._in_transaction


def _parse_databricks_schema_identifier(schema: str) -> tuple[str | None, str]:
    formatted = format_databricks_identifier(schema)
    parts = split_qualified_identifier(formatted, quote_chars="`", allow_bracket_quotes=False)
    if not parts or len(parts) > _MAX_SCHEMA_PARTS:
        msg = f"Databricks schema identifier must contain 1 or 2 parts: {schema!r}"
        raise ImproperConfigurationError(msg)
    if len(parts) == _MAX_SCHEMA_PARTS:
        return parts[0], parts[1]
    return None, parts[0]


def _should_fallback_to_show_schemas(exc: Exception) -> bool:
    if isinstance(exc, (PermissionDeniedError, NotFoundError)):
        return True
    if isinstance(exc, (SQLParsingError, OperationalError)):
        message = str(exc).lower()
        return any(marker in message for marker in _SHOW_SCHEMAS_FALLBACK_MARKERS)
    return False


def _connection_staging_allowed_paths(connection: Any) -> Any:
    allowed = getattr(connection, "staging_allowed_local_path", None)
    if allowed is None:
        allowed = getattr(connection, "_staging_allowed_local_path", None)
    return allowed


def _resolve_writable_staging_dir(allowed_paths: Any) -> Path | None:
    if allowed_paths is None:
        return None
    candidates: Sequence[Any]
    if isinstance(allowed_paths, (str, Path)):
        candidates = (allowed_paths,)
    elif isinstance(allowed_paths, Sequence) and not isinstance(allowed_paths, (bytes, bytearray)):
        candidates = allowed_paths
    else:
        return None
    for entry in candidates:
        if not isinstance(entry, (str, Path)):
            continue
        if isinstance(entry, str) and not entry.strip():
            continue
        try:
            candidate = Path(entry).resolve()
        except OSError:
            continue
        if (
            candidate.is_dir()
            and os.access(candidate, os.W_OK | os.X_OK)
            and is_local_path_allowed(candidate, allowed_paths)
        ):
            return candidate
    return None


def _is_arrow_fallback_error(error: BaseException) -> bool:
    if isinstance(error, (AttributeError, ImportError)):
        return True
    exc_mod = import_optional("databricks.sql.exc")
    not_supported_cls = getattr(exc_mod, "NotSupportedError", None)
    if isinstance(not_supported_cls, type) and isinstance(error, not_supported_cls):
        return True
    return any(cls.__name__ == "NotSupportedError" for cls in type(error).__mro__)


def _normalize_arrow_table(table: Any, features: Mapping[str, Any]) -> Any:
    names = normalize_column_names(
        table.column_names, enable_lowercase_column_names=bool(features.get("enable_lowercase_column_names", True))
    )
    return table.rename_columns(names) if names != table.column_names else table


def _rows_to_arrow_table(cursor: Any, features: Mapping[str, Any]) -> Any:
    pa = import_pyarrow()
    enable_lowercase = bool(features.get("enable_lowercase_column_names", True))
    raw_names = [descriptor_column_name(column) for column in cursor.description or ()]
    names = normalize_column_names(raw_names, enable_lowercase_column_names=enable_lowercase)
    rows = cursor.fetchall()
    if not rows:
        return build_empty_arrow_table_from_description(cursor.description, features)
    dictionaries: list[dict[str, Any]] = []
    for row in rows:
        if isinstance(row, Mapping):
            if raw_names:
                dictionaries.append({
                    name: (row[raw_name] if raw_name in row else row.get(name))
                    for raw_name, name in zip(raw_names, names, strict=True)
                })
            else:
                row_keys = normalize_column_names(
                    [str(key) for key in row], enable_lowercase_column_names=enable_lowercase
                )
                dictionaries.append(dict(zip(row_keys, row.values(), strict=True)))
        else:
            dictionaries.append(dict(zip(names, row, strict=False)))
    return pa.Table.from_pylist(dictionaries)


def _iter_arrow_tables(cursor: Any, features: Mapping[str, Any], *, chunk_size: int | None = None) -> Iterator[Any]:
    fetchmany_arrow = getattr(cursor, "fetchmany_arrow", None)
    fetchall_arrow = getattr(cursor, "fetchall_arrow", None)
    row_fallback = False
    yielded = False
    try:
        if chunk_size is not None and callable(fetchmany_arrow):
            while True:
                table: Any = fetchmany_arrow(chunk_size)
                if table is None or table.num_rows == 0:
                    break
                yielded = True
                yield _normalize_arrow_table(table, features)
        elif callable(fetchall_arrow):
            table = fetchall_arrow()
            if table is not None and table.num_rows > 0:
                yielded = True
                yield _normalize_arrow_table(table, features)
        else:
            row_fallback = True
    except Exception as exc:
        if yielded or not _is_arrow_fallback_error(exc):
            raise
        row_fallback = True
    if row_fallback:
        yield _rows_to_arrow_table(cursor, features)


class _DatabricksArrowStreamSource:
    __slots__ = ("_chunk_size", "_driver", "_iterator", "_reader", "_statement", "_variant_names")

    def __init__(self, driver: DatabricksDriver, statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._reader: Any = None
        self._iterator: Any = None
        self._variant_names: set[str] = set()

    def start(self) -> None:
        if self._driver.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        ensure_pyarrow()
        cursor = self._driver.connection.cursor()
        close_cursor = self._driver._track_stream_cursor(cursor)
        handler = self._driver.handle_database_exceptions()
        try:
            with handler:
                sql, params = self._driver._compiled_sql(self._statement, self._driver.statement_config)
                self._driver._execute_cursor(cursor, sql, params, statement=self._statement)
                names = normalize_column_names(
                    [descriptor_column_name(item) for item in cursor.description or ()],
                    enable_lowercase_column_names=bool(
                        self._driver.driver_features.get("enable_lowercase_column_names", True)
                    ),
                )
                self._variant_names = {
                    names[index]
                    for index, item in enumerate(cursor.description or ())
                    if (type_code := descriptor_type_code(item)) is not None
                    and type_code.split("<", 1)[0].strip() in DATABRICKS_SEMI_STRUCTURED_TYPE_CODES
                }
                self._reader = build_arrow_reader_from_cursor(
                    cursor, close_cursor, self._driver.driver_features, batch_size=self._chunk_size
                )
                self._iterator = iter(self._reader)
            self._driver._check_pending_exception(handler)
        except BaseException:
            close_cursor()
            raise

    def fetch_chunk(self) -> list[dict[str, Any]]:
        handler = self._driver.handle_database_exceptions()
        rows: list[dict[str, Any]] = []
        with handler:
            batch = next(self._iterator, None)
            if batch is not None:
                rows = batch.to_pylist()
                if self._variant_names and self._driver.driver_features.get("enable_json_deserialization", True):
                    converter = DatabricksOutputConverter(self._driver.driver_features.get("json_deserializer"))
                    for row in rows:
                        for name in self._variant_names:
                            if name in row:
                                row[name] = converter.convert_variant(row[name])
        self._driver._check_pending_exception(handler)
        return rows

    def close(self, error: bool = False) -> None:
        _ = error
        if self._reader is not None:
            self._reader.close()
            self._reader = None
            self._iterator = None


register_driver_profile("databricks", driver_profile)
