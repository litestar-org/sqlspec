"""BigQuery driver implementation.

Provides Google Cloud BigQuery connectivity with parameter style conversion,
type coercion, error handling, and query job management.
"""

import io
import sys
from collections.abc import Mapping
from contextlib import suppress
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.adapters.bigquery._typing import BIGQUERY_POLLING_DEFAULT_VALUE as POLLING_DEFAULT_VALUE
from sqlspec.adapters.bigquery._typing import (
    BigQueryConnection,
    BigQueryConnectionProperty,
    BigQueryCursor,
    BigQueryQueryJobConfig,
    BigQuerySessionContext,
    BigQueryStorageWriteModule,
    BigQueryStorageWriteTypes,
    GoogleAPIError,
    GoogleCloudError,
)
from sqlspec.adapters.bigquery.core import (
    DEFAULT_REQUEST_TIMEOUT,
    BigQueryStreamSource,
    build_arrow_write_stream_payload,
    build_dml_rowcount,
    build_export_statement,
    build_export_uri,
    build_inlined_script,
    build_load_job_config,
    build_load_job_telemetry,
    build_retry,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    is_simple_insert,
    normalize_script_rowcount,
    resolve_column_names,
    resolve_export_format,
    run_query_and_wait,
    run_query_job,
    storage_api_available,
    try_bulk_insert,
    uses_local_bigquery_endpoint,
)
from sqlspec.adapters.bigquery.data_dictionary import BigQueryDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.parameters._transformers import build_literal_inlining_transform
from sqlspec.core.result._base import build_arrow_result_from_reader, build_arrow_result_from_table
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.driver._common import ExecutionResult, validate_load_from_storage_kwargs
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import SyncRowStream
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, StorageOperationFailedError
from sqlspec.storage._utils import import_pyarrow, import_pyarrow_parquet
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import ensure_pyarrow
from sqlspec.utils.serializers._json import to_json
from sqlspec.utils.text import split_qualified_identifier

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.bigquery._typing import BigQueryQueryJob as QueryJob
    from sqlspec.adapters.bigquery._typing import BigQueryQueryJobConfig as QueryJobConfig
    from sqlspec.adapters.bigquery._typing import BigQueryRetry as Retry
    from sqlspec.adapters.bigquery._typing import bigquery_storage_read_module as bigquery_storage
    from sqlspec.adapters.bigquery.core import BigQueryLoadFormat
    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import ArrowResult
    from sqlspec.core.statement import Statement
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import ArrowRecordBatch, ArrowRecordBatchReader, ArrowReturnFormat, StatementParameters

__all__ = ("BigQueryCursor", "BigQueryDriver", "BigQueryExceptionHandler", "BigQuerySessionContext")

logger = get_logger(__name__)
_DATASET_TABLE_PARTS = 2
_PROJECT_DATASET_TABLE_PARTS = 3


@mypyc_attr(allow_interpreted_subclasses=True)
class BigQueryExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling BigQuery API exceptions.

    Maps HTTP status codes and API error reasons to SQLSpec exceptions stored on
    ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, (GoogleCloudError, GoogleAPIError)):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class BigQueryDriver(SyncDriverAdapterBase):
    """BigQuery driver implementation.

    Provides Google Cloud BigQuery connectivity with parameter style conversion,
    type coercion, error handling, and query job management.
    """

    __slots__ = (
        "_column_name_cache",
        "_data_dictionary",
        "_default_query_job_config",
        "_enable_query_and_wait",
        "_enable_storage_write_api",
        "_in_transaction",
        "_job_result_kwargs_defaults",
        "_job_result_timeout",
        "_job_retry",
        "_job_retry_deadline",
        "_json_serializer",
        "_literal_inliner",
        "_request_timeout",
        "_session_id",
    )
    dialect: "DialectType | None" = "bigquery"
    native_arrow_export: ClassVar[bool] = True

    def __init__(
        self,
        connection: BigQueryConnection,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        features = driver_features or {}

        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        parameter_json_serializer = statement_config.parameter_config.json_serializer
        if parameter_json_serializer is None:
            parameter_json_serializer = features.get("json_serializer", to_json)

        self._json_serializer: Callable[[Any], str] = parameter_json_serializer
        self._literal_inliner = build_literal_inlining_transform(json_serializer=self._json_serializer)

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        default_job_config = features.get("default_query_job_config")
        if default_job_config is None:
            connection_default = getattr(connection, "default_query_job_config", None)
            if isinstance(connection_default, BigQueryQueryJobConfig):
                default_job_config = connection_default
        self._default_query_job_config: QueryJobConfig | None = default_job_config
        self._data_dictionary: BigQueryDataDictionary | None = None
        self._column_name_cache: dict[int, tuple[Any, list[str]]] = {}
        self._job_result_kwargs_defaults = self._build_job_result_kwargs(features)
        self._job_retry_deadline = float(features.get("job_retry_deadline", 60.0))
        self._job_retry: Retry | None = build_retry(self._job_retry_deadline) if self._job_retry_deadline > 0 else None
        self._job_result_timeout: float | object = features.get("job_result_timeout", POLLING_DEFAULT_VALUE)
        self._request_timeout = self._resolve_request_timeout(features)
        self._enable_query_and_wait = bool(features.get("enable_query_and_wait", True))
        self._enable_storage_write_api = bool(features.get("enable_storage_write_api", False))
        self._in_transaction: bool = False
        self._session_id: str | None = None

    @property
    def data_dictionary(self) -> "BigQueryDataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for metadata queries
        """
        if self._data_dictionary is None:
            self._data_dictionary = BigQueryDataDictionary()
        return self._data_dictionary

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> ExecutionResult:
        """Execute single SQL statement with BigQuery data handling.

        Args:
            cursor: BigQuery cursor object
            statement: SQL statement to execute

        Returns:
            ExecutionResult with query results and metadata
        """
        sql, parameters = self._compiled_sql(statement, self.statement_config)
        if self._can_use_query_and_wait(statement, sql=sql):
            row_iterator = run_query_and_wait(
                cursor,
                sql,
                parameters,
                default_job_config=self._default_query_job_config,
                json_serializer=self._json_serializer,
                retry=self._job_retry,
                wait_timeout=self._job_request_timeout(),
                job_retry=self._job_retry,
                page_size=self._job_result_kwargs_defaults.get("page_size"),
                max_results=self._job_result_kwargs_defaults.get("max_results"),
            )
            cursor.job = None
            iterator_schema = getattr(row_iterator, "schema", None)
            if statement.returns_rows() or iterator_schema:
                column_names = resolve_column_names(iterator_schema, self._column_name_cache)
                rows_list, _ = collect_rows(row_iterator, iterator_schema, column_names=column_names)

                return self.create_execution_result(
                    cursor,
                    selected_data=rows_list,
                    column_names=column_names,
                    data_row_count=len(rows_list),
                    is_select_result=True,
                    row_format="record",
                )

            affected_rows = build_dml_rowcount(row_iterator, 0)
            return self.create_execution_result(cursor, rowcount_override=affected_rows)

        cursor.job = self._run_query_job(cursor, sql, parameters)
        statement_type = str(cursor.job.statement_type or "").upper()
        is_select_like = (
            statement.returns_rows() or statement_type == "SELECT" or self._should_force_select(statement, cursor)
        )

        if is_select_like:
            job_result = cursor.job.result(
                job_retry=self._job_retry, timeout=self._job_result_timeout, **self._job_result_kwargs()
            )
            job_schema = cursor.job.schema or getattr(job_result, "schema", None)
            column_names = resolve_column_names(job_schema, self._column_name_cache)
            rows_list, _ = collect_rows(job_result, job_schema, column_names=column_names)

            return self.create_execution_result(
                cursor,
                selected_data=rows_list,
                column_names=column_names,
                data_row_count=len(rows_list),
                is_select_result=True,
                row_format="record",
            )

        affected_rows = build_dml_rowcount(cursor.job, 0)
        return self.create_execution_result(cursor, rowcount_override=affected_rows)

    def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> ExecutionResult:
        """BigQuery execute_many with Parquet bulk load optimization.

        Uses Parquet bulk load for INSERT operations (fast path) and falls back
        to literal inlining for UPDATE/DELETE operations.

        Args:
            cursor: BigQuery cursor object
            statement: SQL statement to execute with multiple parameter sets

        Returns:
            ExecutionResult with batch execution details
        """
        compiled_statement, prepared_parameters = self._compiled_statement(statement, self.statement_config)
        sql = compiled_statement.compiled_sql
        parsed_expression = compiled_statement.expression

        if not prepared_parameters:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

        if isinstance(prepared_parameters, tuple):
            prepared_parameters = list(prepared_parameters)

        if not isinstance(prepared_parameters, list):
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

        allow_parse = statement.statement_config.enable_parsing
        if is_simple_insert(sql, parsed_expression, allow_parse=allow_parse):
            rowcount = try_bulk_insert(
                self.connection,
                sql,
                prepared_parameters,
                parsed_expression,
                allow_parse=allow_parse,
                result_timeout=self._job_request_timeout(),
                default_dataset=self._default_dataset_id(),
            )
            if rowcount is not None:
                return self.create_execution_result(cursor, rowcount_override=rowcount, is_many_result=True)

        script_sql = build_inlined_script(
            sql, prepared_parameters, parsed_expression, allow_parse=allow_parse, literal_inliner=self._literal_inliner
        )
        cursor.job = self._run_query_job(cursor, script_sql, None)
        cursor.job.result(job_retry=self._job_retry, timeout=self._job_result_timeout)
        affected_rows = build_dml_rowcount(cursor.job, len(prepared_parameters))
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> ExecutionResult:
        """Execute a procedural script as one native BigQuery job.

        Parameters bind natively unless a statement outside the DML and DQL set uses a placeholder,
        in which case every value is written into the script as an escaped literal.
        """
        script_statement = statement
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None and not any(
            piece.statement_config.parameter_config.needs_static_script_compilation for piece in bound_statements
        ):
            script_statement = SQL(
                statement.raw_sql,
                *statement.positional_parameters,
                statement_config=self.statement_config,
                **statement.named_parameters,
            )
        sql, parameters = self._compiled_sql(script_statement, self.statement_config)
        stmt_count = max(
            len(self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)), 1
        )
        cursor.job = self._run_query_job(cursor, sql, parameters)
        cursor.job.result(job_retry=self._job_retry, timeout=self._job_result_timeout)
        return self.create_execution_result(
            cursor,
            statement_count=stmt_count,
            successful_statements=stmt_count,
            rowcount_override=normalize_script_rowcount(0, cursor.job),
            is_script_result=True,
        )

    def begin(self) -> None:
        """Begin a BigQuery multi-statement session transaction."""
        self._in_transaction = True
        if not hasattr(self.connection, "query"):
            return
        exc_handler = self.handle_database_exceptions()

        def _begin_op() -> None:
            job_config = (
                BigQueryQueryJobConfig(create_session=True)
                if self._session_id is None
                else BigQueryQueryJobConfig(
                    connection_properties=[BigQueryConnectionProperty("session_id", self._session_id)]
                )
            )
            job = run_query_job(
                self.connection,
                "BEGIN TRANSACTION",
                None,
                default_job_config=self._default_query_job_config,
                job_config=job_config,
                json_serializer=self._json_serializer,
                retry=self._job_retry,
                timeout=self._job_request_timeout(),
                job_retry=self._job_retry,
            )
            result_fn = getattr(job, "result", None)
            if callable(result_fn):
                result_fn(job_retry=self._job_retry, timeout=self._job_result_timeout)
            session_info = getattr(job, "session_info", None)
            session_id = getattr(session_info, "session_id", None)
            if isinstance(session_id, str) and session_id:
                self._session_id = session_id

        if sys.exc_info()[1] is None:
            with exc_handler:
                _begin_op()
        else:
            self._run_with_exception_handler(exc_handler, _begin_op)
        self._check_pending_exception(exc_handler)

    def commit(self) -> None:
        """Commit the active BigQuery session transaction."""
        was_in_tx = self._in_transaction
        self._in_transaction = False
        if not was_in_tx or not hasattr(self.connection, "query"):
            return
        exc_handler = self.handle_database_exceptions()

        def _commit_op() -> None:
            job = self._run_query_job(self.connection, "COMMIT TRANSACTION", None)
            result_fn = getattr(job, "result", None)
            if callable(result_fn):
                result_fn(job_retry=self._job_retry, timeout=self._job_result_timeout)

        if sys.exc_info()[1] is None:
            with exc_handler:
                _commit_op()
        else:
            self._run_with_exception_handler(exc_handler, _commit_op)
        self._check_pending_exception(exc_handler)

    def rollback(self) -> None:
        """Rollback the active BigQuery session transaction."""
        was_in_tx = self._in_transaction
        self._in_transaction = False
        if not was_in_tx or not hasattr(self.connection, "query"):
            return
        exc_handler = self.handle_database_exceptions()

        def _rollback_op() -> None:
            job = self._run_query_job(self.connection, "ROLLBACK TRANSACTION", None)
            result_fn = getattr(job, "result", None)
            if callable(result_fn):
                result_fn(job_retry=self._job_retry, timeout=self._job_result_timeout)

        if sys.exc_info()[1] is None:
            with exc_handler:
                _rollback_op()
        else:
            self._run_with_exception_handler(exc_handler, _rollback_op)
        self._check_pending_exception(exc_handler)

    def dry_run(
        self,
        statement: "Statement | QueryBuilder | SQL | str",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> int:
        """Execute a dry-run query job and return total bytes processed."""
        config = statement_config or self.statement_config
        prepared = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
        sql, driver_params = self._compiled_sql(prepared, config)
        job_config = BigQueryQueryJobConfig(dry_run=True, use_query_cache=False)
        if self._session_id is not None:
            job_config.connection_properties = [BigQueryConnectionProperty("session_id", self._session_id)]
        exc_handler = self.handle_database_exceptions()
        total_bytes = 0

        def _dry_run_op() -> int:
            job = run_query_job(
                self.connection,
                sql,
                driver_params,
                default_job_config=self._default_query_job_config,
                job_config=job_config,
                json_serializer=self._json_serializer,
                retry=self._job_retry,
                timeout=self._job_request_timeout(),
                job_retry=self._job_retry,
            )
            return int(getattr(job, "total_bytes_processed", 0) or 0)

        if sys.exc_info()[1] is None:
            with exc_handler:
                total_bytes = _dry_run_op()
        else:
            res = self._run_with_exception_handler(exc_handler, _dry_run_op)
            if res is not None:
                total_bytes = res
        self._check_pending_exception(exc_handler)
        return total_bytes

    def create_savepoint(self, name: str) -> None:
        """Raise because BigQuery does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "BigQuery does not support savepoints."
        raise NotImplementedError(msg)

    def release_savepoint(self, name: str) -> None:
        """Raise because BigQuery does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "BigQuery does not support savepoints."
        raise NotImplementedError(msg)

    def rollback_to_savepoint(self, name: str) -> None:
        """Raise because BigQuery does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "BigQuery does not support savepoints."
        raise NotImplementedError(msg)

    def with_cursor(self, connection: "BigQueryConnection") -> "BigQueryCursor":
        """Create context manager for cursor management.

        Returns:
            BigQueryCursor: Cursor object for query execution
        """
        return BigQueryCursor(connection)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native BigQuery row stream backed by page-wise ``RowIterator`` iteration."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(BigQueryStreamSource(self, sql, prepared_parameters, chunk_size))

    def handle_database_exceptions(self) -> "BigQueryExceptionHandler":
        """Handle database-specific exceptions and wrap them appropriately."""
        return BigQueryExceptionHandler()

    def select_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow (BigQuery native with Storage API).

        BigQuery provides native Arrow via Storage API (query_job.to_arrow()).
        Requires google-cloud-bigquery-storage package and API enabled.
        Falls back to dict conversion if Storage API not available.

        Args:
            statement: SQL statement, string, or QueryBuilder
            *parameters: Query parameters or filters
            statement_config: Optional statement configuration override
            return_format: "table" for pyarrow.Table (default), "batch" for RecordBatch,
                "batches" for list of RecordBatch, "reader" for RecordBatchReader
            native_only: If True, raise error if Storage API unavailable (default: False)
            batch_size: Batch size hint (for future streaming implementation)
            arrow_schema: Optional pyarrow.Schema for type casting
            **kwargs: Additional keyword arguments

        Returns:
            ArrowResult with native Arrow data (if Storage API available) or converted data

        Raises:
            MissingDependencyError: If pyarrow is not installed.
        """
        ensure_pyarrow()

        if return_format in {"reader", "batches"}:
            if uses_local_bigquery_endpoint(self.connection) or (native_only and not storage_api_available()):
                if native_only:
                    msg = (
                        "BigQuery native Arrow requires Storage API.\n"
                        "1. Install: pip install google-cloud-bigquery-storage\n"
                        "2. Enable API: https://console.cloud.google.com/apis/library/bigquerystorage.googleapis.com\n"
                        "3. Grant permissions: roles/bigquery.dataViewer\n"
                        "4. Use a real BigQuery endpoint instead of the local emulator"
                    )
                    cause = RuntimeError(msg)
                    error = ImproperConfigurationError(msg)
                    error.__cause__ = cause
                    raise error from cause

                return super().select_to_arrow(
                    statement,
                    *parameters,
                    statement_config=statement_config,
                    return_format=return_format,
                    native_only=native_only,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                    **kwargs,
                )

            config = statement_config or self.statement_config
            prepared_statement = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
            sql, driver_params = self._compiled_sql(prepared_statement, config)

            exc_handler = self.handle_database_exceptions()
            streaming_result: ArrowResult | None = None

            def _streaming_op() -> Any:
                query_job = self._run_query_job(self.connection, sql, driver_params)
                row_iterator = query_job.result(
                    page_size=batch_size, job_retry=self._job_retry, timeout=self._job_result_timeout
                )
                arrow_batches = row_iterator.to_arrow_iterable(bqstorage_client=self._bqstorage_client_or_none())
                fallback_schema = (
                    arrow_schema
                    if arrow_schema is not None
                    else (query_job.schema or getattr(row_iterator, "schema", None))
                )
                arrow_reader = _bigquery_arrow_reader_from_iterable(arrow_batches, schema=fallback_schema)
                return build_arrow_result_from_reader(
                    prepared_statement,
                    arrow_reader,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )

            if sys.exc_info()[1] is None:
                with exc_handler:
                    streaming_result = _streaming_op()
            else:
                streaming_result = self._run_with_exception_handler(exc_handler, _streaming_op)
            self._check_pending_exception(exc_handler)
            if streaming_result is None:
                msg = "Unreachable"
                raise RuntimeError(msg)
            return streaming_result

        native_arrow_available = storage_api_available() and not uses_local_bigquery_endpoint(self.connection)
        if not native_arrow_available:
            if native_only:
                msg = (
                    "BigQuery native Arrow requires Storage API.\n"
                    "1. Install: pip install google-cloud-bigquery-storage\n"
                    "2. Enable API: https://console.cloud.google.com/apis/library/bigquerystorage.googleapis.com\n"
                    "3. Grant permissions: roles/bigquery.dataViewer\n"
                    "4. Use a real BigQuery endpoint instead of the local emulator"
                )
                cause = RuntimeError(msg)
                error = ImproperConfigurationError(msg)
                error.__cause__ = cause
                raise error from cause

            result: ArrowResult = super().select_to_arrow(
                statement,
                *parameters,
                statement_config=statement_config,
                return_format=return_format,
                native_only=native_only,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
                **kwargs,
            )
            return result

        config = statement_config or self.statement_config
        prepared_statement = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)

        sql, driver_params = self._compiled_sql(prepared_statement, config)

        exc_handler = self.handle_database_exceptions()
        arrow_result: ArrowResult | None = None

        with exc_handler:
            query_job = self._run_query_job(self.connection, sql, driver_params)
            query_job.result(job_retry=self._job_retry, timeout=self._job_result_timeout, **self._job_result_kwargs())

            arrow_table = query_job.to_arrow()

            arrow_result = build_arrow_result_from_table(
                prepared_statement,
                arrow_table,
                return_format=return_format,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
            )

        self._check_pending_exception(exc_handler)

        if arrow_result is None:
            msg = "Unreachable"
            raise RuntimeError(msg)

        return arrow_result

    def select_to_storage(
        self,
        statement: "Statement | QueryBuilder | SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Export eligible remote queries natively, or persist client Arrow results.

        Native exports overwrite matching shards but do not remove stale shards.
        Set ``enable_native_storage=False`` to force the client storage writer.
        """

        self._require_capability("arrow_export_enabled")
        export_format = resolve_export_format(format_hint)
        native_uri = str(destination)
        if (
            self.driver_features.get("enable_native_storage", True)
            and export_format is not None
            and self.storage_pipeline_factory is None
            and not uses_local_bigquery_endpoint(self.connection)
        ):
            if native_uri.startswith("alias://"):
                native_uri = self._storage_pipeline().resolve_destination(destination).uri
            scheme = native_uri.partition("://")[0]
            connection = self.driver_features.get("native_export_connection")
            if scheme in {"gs", "gcs"} or (scheme in {"s3", "azure"} and connection is not None):
                native_uri = build_export_uri(native_uri, format_hint)
                config = statement_config or self.statement_config
                prepared = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
                sql, driver_params = self._compiled_sql(prepared, config)
                export_sql = build_export_statement(sql, native_uri, export_format, connection)
                handler = self.handle_database_exceptions()
                native_telemetry: StorageTelemetry = {
                    "destination": native_uri,
                    "format": format_hint or "parquet",
                    "extra": {"native_export": True},
                }
                span = self.observability.start_storage_span("write", destination=native_uri, format_label=format_hint)
                try:
                    with handler:
                        job = self._run_query_job(self.connection, export_sql, driver_params)
                        job.result(
                            job_retry=self._job_retry, timeout=self._job_result_timeout, **self._job_result_kwargs()
                        )
                        native_telemetry["extra"]["job_id"] = job.job_id
                except Exception as exc:
                    self.observability.end_storage_span(span, error=exc)
                    raise
                if handler.pending_exception is not None:
                    self.observability.end_storage_span(span, error=handler.pending_exception)
                    self._check_pending_exception(handler)
                native_telemetry = self.observability.annotate_storage_telemetry(native_telemetry)
                self.observability.end_storage_span(span, telemetry=native_telemetry)
                self._attach_partition_telemetry(native_telemetry, partitioner)
                return self._storage_job(native_telemetry, telemetry)
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=sync_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def load_from_records(
        self,
        table: str,
        records: "Sequence[Mapping[str, Any]] | Sequence[Sequence[Any]]",
        *,
        columns: "list[str] | None" = None,
        overwrite: bool = False,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load in-memory records through BigQuery's newline-delimited JSON load API."""
        if drop_indexes:
            with self.without_indexes(table, concurrent=concurrent_indexes):
                return self.load_from_records(
                    table,
                    records,
                    columns=columns,
                    overwrite=overwrite,
                    stage_table=stage_table,
                    conflict_keys=conflict_keys,
                    on_conflict=on_conflict,
                    exclude_update_columns=exclude_update_columns,
                    drop_stage_table=drop_stage_table,
                    drop_indexes=False,
                    concurrent_indexes=concurrent_indexes,
                    type_casts=type_casts,
                )
        if stage_table or conflict_keys:
            return self._execute_staged_load_sync(
                table,
                records,
                raw_loader=lambda tbl, src, **kwargs: self.load_from_records(tbl, src, columns=columns, **kwargs),
                overwrite=overwrite,
                stage_table=stage_table,
                conflict_keys=conflict_keys,
                on_conflict=on_conflict,
                exclude_update_columns=exclude_update_columns,
                drop_stage_table=drop_stage_table,
                drop_indexes=False,
                concurrent_indexes=concurrent_indexes,
                type_casts=type_casts,
            )
        rows = _records_to_json_rows(records, columns)
        job_config = build_load_job_config("jsonl", overwrite)
        qualified_table = self._qualify_table_name(table)
        exc_handler = self.handle_database_exceptions()
        job: Any = None
        with exc_handler:
            job = self.connection.load_table_from_json(
                rows, qualified_table, job_config=job_config, timeout=self._job_request_timeout()
            )
            job.result(timeout=self._job_request_timeout())
        self._check_pending_exception(exc_handler)
        telemetry_payload = build_load_job_telemetry(job, qualified_table, format_label="jsonl")
        return self._storage_job(telemetry_payload)

    def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = False,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = True,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into BigQuery (Parquet load job, or opt-in Storage Write API)."""

        self._require_capability("parquet_import_enabled")
        if drop_indexes:
            with self.without_indexes(table, concurrent=concurrent_indexes):
                return self.load_from_arrow(
                    table,
                    source,
                    partitioner=partitioner,
                    overwrite=overwrite,
                    telemetry=telemetry,
                    stage_table=stage_table,
                    conflict_keys=conflict_keys,
                    on_conflict=on_conflict,
                    exclude_update_columns=exclude_update_columns,
                    drop_stage_table=drop_stage_table,
                    drop_indexes=False,
                    concurrent_indexes=concurrent_indexes,
                    type_casts=type_casts,
                )
        if stage_table or conflict_keys:
            return self._execute_staged_load_sync(
                table,
                source,
                raw_loader=self.load_from_arrow,
                partitioner=partitioner,
                overwrite=overwrite,
                telemetry=telemetry,
                stage_table=stage_table,
                conflict_keys=conflict_keys,
                on_conflict=on_conflict,
                exclude_update_columns=exclude_update_columns,
                drop_stage_table=drop_stage_table,
                drop_indexes=False,
                concurrent_indexes=concurrent_indexes,
                type_casts=type_casts,
            )
        arrow_table = self._coerce_arrow_table(source)
        ensure_pyarrow()
        qualified_table = self._qualify_table_name(table)

        if (
            self._enable_storage_write_api
            and not overwrite
            and not uses_local_bigquery_endpoint(self.connection)
            and BigQueryStorageWriteModule is not None
            and BigQueryStorageWriteTypes is not None
        ):
            telemetry_payload = self._load_arrow_via_storage_write_api(qualified_table, arrow_table)
            if telemetry:
                telemetry_payload.setdefault("extra", {})
                telemetry_payload["extra"]["arrow_rows"] = telemetry.get("rows_processed")
            self._attach_partition_telemetry(telemetry_payload, partitioner)
            return self._storage_job(telemetry_payload)

        pq = import_pyarrow_parquet()
        buffer = io.BytesIO()
        pq.write_table(arrow_table, buffer)
        buffer.seek(0)
        job_config = build_load_job_config("parquet", overwrite)
        exc_handler = self.handle_database_exceptions()
        job: Any = None
        with exc_handler:
            job = self.connection.load_table_from_file(
                buffer, qualified_table, job_config=job_config, timeout=self._job_request_timeout()
            )
            job.result(timeout=self._job_request_timeout())
        self._check_pending_exception(exc_handler)
        telemetry_payload = build_load_job_telemetry(job, qualified_table, format_label="parquet")
        if telemetry:
            telemetry_payload.setdefault("extra", {})
            telemetry_payload["extra"]["arrow_rows"] = telemetry.get("rows_processed")
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload)

    def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "BigQueryLoadFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Load staged artifacts from storage into BigQuery."""
        if (
            kwargs
            or not isinstance(source, (str, Path))
            or (_normalize_bigquery_gcs_uri(source) is None and _is_non_gcs_multi_object_source(source))
        ):
            validate_load_from_storage_kwargs(kwargs)
            return super().load_from_storage(
                table,
                source,
                file_format=cast("StorageFormat", file_format),
                partitioner=partitioner,
                overwrite=overwrite,
                storage_options=kwargs.get("storage_options"),
                stage_table=kwargs.get("stage_table"),
                conflict_keys=kwargs.get("conflict_keys"),
                on_conflict=kwargs.get("on_conflict", "update"),
                exclude_update_columns=kwargs.get("exclude_update_columns"),
                drop_stage_table=kwargs.get("drop_stage_table", True),
                drop_indexes=kwargs.get("drop_indexes", False),
                concurrent_indexes=kwargs.get("concurrent_indexes", False),
                checkpoint_table=kwargs.get("checkpoint_table"),
                checkpoint_phase=kwargs.get("checkpoint_phase", "default"),
                max_workers=kwargs.get("max_workers", 1),
                executor=kwargs.get("executor", "thread"),
                arrow_schema=kwargs.get("arrow_schema"),
                type_casts=kwargs.get("type_casts"),
            )

        job_config = build_load_job_config(file_format, overwrite)
        qualified_table = self._qualify_table_name(table)
        gcs_source = _normalize_bigquery_gcs_uri(source)
        exc_handler = self.handle_database_exceptions()
        job: Any = None
        source_telemetry: StorageTelemetry | None = None
        with exc_handler:
            if gcs_source is not None:
                job = self.connection.load_table_from_uri(
                    gcs_source,
                    qualified_table,
                    job_config=job_config,
                    retry=self._job_retry,
                    timeout=self._job_request_timeout(),
                )
            else:
                buffer = io.BytesIO()
                for chunk in self._storage_pipeline().stream_read(source):
                    buffer.write(chunk)
                source_telemetry = {
                    "destination": str(source),
                    "bytes_processed": buffer.tell(),
                    "rows_processed": 0,
                    "format": file_format,
                }
                buffer.seek(0)
                job = self.connection.load_table_from_file(
                    buffer, qualified_table, job_config=job_config, timeout=self._job_request_timeout()
                )
            job.result(timeout=self._job_request_timeout())
        self._check_pending_exception(exc_handler)
        telemetry_payload = build_load_job_telemetry(job, qualified_table, format_label=file_format)
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, source_telemetry)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect BigQuery rows for the direct execution path."""
        schema = cursor.job.schema if cursor.job else None
        column_names = resolve_column_names(schema, self._column_name_cache)
        data, _ = collect_rows(fetched, schema, column_names=column_names)
        return data, column_names, len(data)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from BigQuery job for the direct execution path."""
        return build_dml_rowcount(cursor.job, 0) if cursor.job else 0

    def _default_dataset_id(self) -> "str | None":
        if self._default_query_job_config is None:
            return None
        default_dataset = getattr(self._default_query_job_config, "default_dataset", None)
        if default_dataset is None:
            return None
        if isinstance(default_dataset, str):
            return default_dataset or None
        project = getattr(default_dataset, "project", None)
        dataset_id = getattr(default_dataset, "dataset_id", None)
        if project and dataset_id:
            return f"{project}.{dataset_id}"
        if dataset_id:
            return str(dataset_id)
        return str(default_dataset)

    def _qualify_table_name(self, table: str) -> str:
        if "." in table:
            return table
        default_dataset = self._default_dataset_id()
        if default_dataset:
            return f"{default_dataset}.{table}"
        return table

    def _can_use_query_and_wait(self, statement: "SQL", sql: str) -> bool:
        """Use the interactive fast path only for compatible query jobs."""
        if not self._enable_query_and_wait or not hasattr(self.connection, "query_and_wait"):
            return False
        if self._in_transaction or self._session_id is not None:
            return False
        if self._job_result_timeout is not POLLING_DEFAULT_VALUE or uses_local_bigquery_endpoint(self.connection):
            return False
        config = self._default_query_job_config
        if config is not None:
            if config.destination is not None or config.dry_run or config.create_session:
                return False
            if config.priority == "BATCH":
                return False
        return not isinstance(statement.expression, exp.Export) and not sql.lstrip().upper().startswith("EXPORT DATA")

    def _resolve_request_timeout(self, features: "dict[str, Any]") -> float:
        timeout = features.get("request_timeout")
        if timeout is None:
            timeout = self._job_result_timeout
        if isinstance(timeout, (int, float)) and not isinstance(timeout, bool):
            return float(timeout)
        return DEFAULT_REQUEST_TIMEOUT

    def _build_job_result_kwargs(self, features: dict[str, Any]) -> dict[str, Any]:
        """Build QueryJob.result keyword arguments for SELECT fetches."""
        job_result_kwargs: dict[str, Any] = {}
        query_page_size = features.get("query_page_size")
        if query_page_size is not None:
            job_result_kwargs["page_size"] = query_page_size
        query_max_results = features.get("query_max_results")
        if query_max_results is not None:
            job_result_kwargs["max_results"] = query_max_results
        return job_result_kwargs

    def _job_request_timeout(self) -> float:
        return self._request_timeout

    def _run_query_job(self, connection: "BigQueryConnection", sql: str, parameters: Any) -> "QueryJob":
        job_config: QueryJobConfig | None = None
        if self._session_id is not None:
            job_config = BigQueryQueryJobConfig(
                connection_properties=[BigQueryConnectionProperty("session_id", self._session_id)]
            )
        return run_query_job(
            connection,
            sql,
            parameters,
            default_job_config=self._default_query_job_config,
            job_config=job_config,
            json_serializer=self._json_serializer,
            retry=self._job_retry,
            timeout=self._job_request_timeout(),
            job_retry=self._job_retry,
        )

    def _job_result_kwargs(self) -> dict[str, Any]:
        return dict(self._job_result_kwargs_defaults)

    def _bqstorage_client_or_none(self) -> "bigquery_storage.BigQueryReadClient | None":
        ensure_client = getattr(self.connection, "_ensure_bqstorage_client", None)
        if not callable(ensure_client):
            return None
        try:
            client = ensure_client()
        except Exception:
            return None
        else:
            return cast("bigquery_storage.BigQueryReadClient | None", client)

    def _load_arrow_via_storage_write_api(
        self, table: str, arrow_table: "Any", *, stream_type: str | None = None
    ) -> "StorageTelemetry":
        """Ingest an Arrow table via BigQuery Storage Write API using native arrow_rows."""
        if BigQueryStorageWriteModule is None or BigQueryStorageWriteTypes is None:
            msg = "google-cloud-bigquery-storage is required for BigQuery Storage Write API ingestion"
            raise ImportError(msg)
        types = BigQueryStorageWriteTypes

        resolved_stream_type = stream_type or self.driver_features.get("storage_write_stream_type", "PENDING")
        normalized_stream_type = str(resolved_stream_type).upper()
        if normalized_stream_type not in {"COMMITTED", "PENDING"}:
            msg = f"Unsupported storage_write_stream_type '{resolved_stream_type}'. Expected 'COMMITTED' or 'PENDING'."
            raise ImproperConfigurationError(msg)
        is_committed = normalized_stream_type == "COMMITTED"

        project, dataset, table_name = _resolve_storage_write_table_path(table, self.connection.project)

        provider = self.driver_features.get("_storage_write_client_provider")
        if provider is not None:
            client = provider(self.connection)
        else:
            credentials = getattr(self.connection, "_credentials", None)
            write_client_cls = cast("Any", BigQueryStorageWriteModule).BigQueryWriteClient
            client = write_client_cls(credentials=credentials)
        parent = f"projects/{project}/datasets/{dataset}/tables/{table_name}"
        write_stream_type_enum = types.WriteStream.Type.COMMITTED if is_committed else types.WriteStream.Type.PENDING
        write_stream = client.create_write_stream(
            parent=parent, write_stream=types.WriteStream(type_=write_stream_type_enum)
        )
        stream_name = write_stream.name

        try:
            requests = build_arrow_write_stream_payload(stream_name, arrow_table, types)
            if requests:
                for response in client.append_rows(requests=iter(requests)):
                    if response.error.code:
                        _raise_storage_write_append_failed(response.error.message)

        except BaseException:
            with suppress(Exception):
                client.finalize_write_stream(name=stream_name)
            raise

        client.finalize_write_stream(name=stream_name)
        if not is_committed:
            commit = client.batch_commit_write_streams(
                request=types.BatchCommitWriteStreamsRequest(parent=parent, write_streams=[stream_name])
            )
            if getattr(commit, "stream_errors", None):
                msg = f"Storage Write API commit failed: {commit.stream_errors}"
                raise StorageOperationFailedError(msg)

        telemetry_payload = self._ingest_telemetry(arrow_table, format_label="arrow-storage-write")
        telemetry_payload["destination"] = table
        return telemetry_payload

    def _connection_in_transaction(self) -> bool:
        """Check if connection is in transaction."""
        return self._in_transaction


def _raise_storage_write_append_failed(message: Any) -> None:
    msg = f"Storage Write API append failed: {message}"
    raise StorageOperationFailedError(msg)


def _close_bigquery_cursor(cursor: BigQueryCursor) -> None:
    try:
        if cursor.job is not None:
            if cursor.job.state in {"PENDING", "RUNNING"}:
                cursor.job.cancel()
            cursor.job = None
    except Exception:
        logger.exception("Failed to cancel BigQuery job during cursor cleanup")


def _resolve_storage_write_table_path(table: str, default_project: str) -> tuple[str, str, str]:
    parts = split_qualified_identifier(table, quote_chars="`", allow_bracket_quotes=False)
    if len(parts) == 1 and "." in parts[0]:
        parts = tuple(part for part in parts[0].split(".") if part)
    if len(parts) == _DATASET_TABLE_PARTS:
        dataset, table_name = parts
        return default_project, dataset, table_name
    if len(parts) == _PROJECT_DATASET_TABLE_PARTS:
        project, dataset, table_name = parts
        return project, dataset, table_name
    msg = f"Storage Write API requires a dataset-qualified table, got '{table}'"
    raise StorageOperationFailedError(msg)


register_driver_profile("bigquery", driver_profile)


def _bigquery_arrow_reader_from_iterable(
    batches: "Iterable[ArrowRecordBatch]", schema: Any = None
) -> "ArrowRecordBatchReader":
    ensure_pyarrow()
    pa = import_pyarrow()
    iterator = iter(batches)
    try:
        first_batch = next(iterator)
    except StopIteration:
        if isinstance(schema, pa.Schema):
            empty_schema = schema
        elif isinstance(schema, (list, tuple)):
            type_map = {
                "INTEGER": pa.int64(),
                "INT64": pa.int64(),
                "FLOAT": pa.float64(),
                "FLOAT64": pa.float64(),
                "BOOLEAN": pa.bool_(),
                "BOOL": pa.bool_(),
                "STRING": pa.string(),
                "BYTES": pa.binary(),
                "DATE": pa.date32(),
                "DATETIME": pa.timestamp("us"),
                "TIMESTAMP": pa.timestamp("us", tz="UTC"),
                "NUMERIC": pa.decimal128(38, 9),
                "BIGNUMERIC": pa.decimal256(76, 38),
            }
            fields = [
                pa.field(
                    getattr(field, "name", str(field)),
                    type_map.get(str(getattr(field, "field_type", "")).upper(), pa.null()),
                )
                for field in schema
            ]
            empty_schema = pa.schema(fields)
        else:
            empty_schema = pa.schema([])
        return cast("ArrowRecordBatchReader", pa.RecordBatchReader.from_batches(empty_schema, ()))
    return cast(
        "ArrowRecordBatchReader", pa.RecordBatchReader.from_batches(first_batch.schema, chain((first_batch,), iterator))
    )


def _records_to_json_rows(
    records: "Sequence[Mapping[str, Any]] | Sequence[Sequence[Any]]", columns: "list[str] | None"
) -> "list[dict[str, Any]]":
    materialized = records if isinstance(records, list) else list(records)
    if not materialized:
        msg = "load_from_records requires at least one record."
        raise ImproperConfigurationError(msg)

    first = materialized[0]
    if isinstance(first, Mapping):
        if columns is None:
            resolved = list(first.keys())
            expected = set(resolved)
            can_reuse = True
            for record in materialized:
                if not isinstance(record, Mapping):
                    msg = "load_from_records mapping records must all be mappings."
                    raise ImproperConfigurationError(msg)
                record_keys = list(record.keys())
                if set(record_keys) != expected:
                    msg = "load_from_records mapping records must all share the same keys."
                    raise ImproperConfigurationError(msg)
                if type(record) is not dict or record_keys != resolved:
                    can_reuse = False
            validated_records = cast("list[Mapping[str, Any]]", materialized)
            if can_reuse:
                return cast("list[dict[str, Any]]", validated_records)
            return [{column: record[column] for column in resolved} for record in validated_records]

        resolved = columns
        expected = set(resolved)
        rows: list[dict[str, Any]] = []
        for record in materialized:
            if not isinstance(record, Mapping):
                msg = "load_from_records mapping records must all be mappings."
                raise ImproperConfigurationError(msg)
            if set(record.keys()) != expected:
                msg = "load_from_records mapping records must all share the same keys."
                raise ImproperConfigurationError(msg)
            rows.append({column: record[column] for column in resolved})
        return rows

    if columns is None:
        msg = "load_from_records requires columns when records are positional sequences."
        raise ImproperConfigurationError(msg)

    rows = []
    for record in materialized:
        values = list(record)
        if len(values) != len(columns):
            msg = "load_from_records positional records must match the number of columns."
            raise ImproperConfigurationError(msg)
        rows.append(dict(zip(columns, values, strict=True)))
    return rows


def _is_non_gcs_multi_object_source(source: str | Path) -> bool:
    """Return True when a source names a glob, a prefix, or a local directory.

    Args:
        source: A storage path or URI that is not a GCS URI.

    Returns:
        True when the source can match more than one object.
    """
    source_str = source.as_posix() if isinstance(source, Path) else str(source)
    if any(char in source_str for char in ("*", "?", "[")) or source_str.endswith("/"):
        return True
    if "://" in source_str:
        return False
    try:
        return Path(source_str).expanduser().is_dir()
    except OSError:
        return False


def _normalize_bigquery_gcs_uri(source: "StorageDestination") -> str | None:
    if not isinstance(source, str):
        return None
    if source.startswith("gs://"):
        return source
    if source.startswith("gcs://"):
        return f"gs://{source.removeprefix('gcs://')}"
    return None
