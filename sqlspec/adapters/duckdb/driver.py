"""DuckDB driver implementation."""

import contextlib
import weakref
from time import perf_counter
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast, final

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.adapters.duckdb._typing import DuckDBCursor, DuckDBSessionContext
from sqlspec.adapters.duckdb._typing import duckdb_module as duckdb
from sqlspec.adapters.duckdb.core import (
    ARROW_MIN_ROWS,
    _build_storage_copy_sql,
    _build_storage_read_sql,
    _close_relation,
    _DuckDBStreamSource,
    _resolve_native_storage_target,
    _restore_uuid_columns,
    cleanup_duckdb_profile_path,
    collect_rows,
    configure_duckdb_statement_profiling,
    create_duckdb_profile_path,
    create_mapped_exception,
    default_statement_config,
    description_has_arrow_divergent_types,
    driver_profile,
    duckdb_copy_filename_follows_query,
    execute_cache_hit,
    execute_many_cache_hit,
    execute_raw_select_hit,
    format_identifier,
    normalize_execute_parameters,
    read_duckdb_profile_json,
    resolve_rowcount,
)
from sqlspec.adapters.duckdb.data_dictionary import DuckDBDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.core.result._base import DMLResult, build_arrow_result_from_reader, build_arrow_result_from_table
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.driver._common import cache_hit_hooks_unchanged, validate_load_from_storage_kwargs
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import SyncRowStream, rows_to_dicts
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import SQLSpecError, with_cause
from sqlspec.storage._utils import import_pyarrow
from sqlspec.typing import PYARROW_INSTALLED, ArrowReturnFormat, StatementParameters
from sqlspec.utils.arrow_helpers import arrow_reader_with_deferred_close
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import ensure_pyarrow
from sqlspec.utils.text import quote_identifier
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from pathlib import Path

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.duckdb._typing import DuckDBConnection
    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import ArrowResult, RowFormat, SQLResult
    from sqlspec.core.statement import Statement
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry

__all__ = ("DuckDBCursor", "DuckDBDriver", "DuckDBExceptionHandler", "DuckDBSessionContext")

logger = get_logger("sqlspec.adapters.duckdb")


@mypyc_attr(allow_interpreted_subclasses=True)
class DuckDBExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling DuckDB database exceptions.

    Maps DuckDB exception types and error messages to SQLSpec exceptions stored
    on ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, duckdb.Error):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class DuckDBDriver(SyncDriverAdapterBase):
    """Synchronous DuckDB database driver.

    Provides SQL statement execution, transaction management, and result handling
    for DuckDB databases. Supports multiple parameter styles including QMARK,
    NUMERIC, and NAMED_DOLLAR formats.

    The driver handles script execution, batch operations, and integrates with
    the sqlspec.core modules for statement processing and caching.
    """

    __slots__ = (
        "_created_profile_path",
        "_data_dictionary",
        "_migration_schema_restore",
        "_profile_finalizer",
        "_profile_guard",
        "_transaction_active",
    )
    dialect: "DialectType | None" = "duckdb"
    native_arrow_export: ClassVar[bool] = True

    def __init__(
        self,
        connection: "DuckDBConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._created_profile_path: Path | None = None
        self._profile_finalizer: weakref.finalize[..., Any] | None = None
        self._profile_guard: _ProfilePathGuard | None = None
        self._data_dictionary: DuckDBDataDictionary | None = None
        self._transaction_active = False
        self._migration_schema_restore: str | None = None
        if cache_hit_hooks_unchanged(type(self), DuckDBDriver):
            self._cache_hit_executor = execute_cache_hit
            self._raw_select_executor = execute_raw_select_hit
            self._execute_many_hit_executor = execute_many_cache_hit
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None
        self._cache_hit_state = (self.driver_features, self._cache_holder)

    @property
    def data_dictionary(self) -> "DuckDBDataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for metadata queries
        """
        if self._data_dictionary is None:
            self._data_dictionary = DuckDBDataDictionary()
        return self._data_dictionary

    def close(self) -> None:
        """Close driver and clean up temporary statement profile files."""
        finalizer = self._profile_finalizer
        profile_path = self._created_profile_path
        self._profile_finalizer = None
        self._profile_guard = None
        self._created_profile_path = None
        if finalizer is not None:
            finalizer()
        elif profile_path is not None:
            cleanup_duckdb_profile_path(profile_path)

    def dispatch_execute(self, cursor: "DuckDBConnection", statement: SQL) -> "ExecutionResult":
        """Execute single SQL statement with data handling.

        Executes a SQL statement with parameter binding and processes the results.
        Handles both data-returning queries and data modification operations.

        Args:
            cursor: DuckDB cursor object
            statement: SQL statement to execute

        Returns:
            ExecutionResult with execution metadata
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        profiling_enabled = bool(self.driver_features.get("enable_statement_profiling", False))
        if profiling_enabled:
            self._ensure_statement_profiling(cursor)

        if statement.returns_rows():
            data, column_names, row_count, row_format = self._execute_and_materialize_select(
                cursor, sql, prepared_parameters, sql, profiling_enabled=profiling_enabled
            )
            if profiling_enabled:
                self._capture_statement_profile(sql)
            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=column_names,
                data_row_count=row_count,
                is_select_result=True,
                row_format=row_format,
            )

        cursor.execute(sql, normalize_execute_parameters(prepared_parameters))
        if self._should_force_select(statement, cursor):
            data, column_names, row_count, row_format = self._materialize_fetched_rows(cursor, sql)
            if profiling_enabled:
                self._capture_statement_profile(sql)
            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=column_names,
                data_row_count=row_count,
                is_select_result=True,
                row_format=row_format,
            )

        row_count = resolve_rowcount(cursor)
        if profiling_enabled:
            with contextlib.suppress(Exception):
                cursor.fetchall()
            self._capture_statement_profile(sql)

        return self.create_execution_result(cursor, rowcount_override=row_count)

    def dispatch_execute_many(self, cursor: "DuckDBConnection", statement: SQL) -> "ExecutionResult":
        """Execute SQL with multiple parameter sets using batch processing.

        Uses DuckDB's Arrow bulk insert fast path for simple INSERT batches,
        falling back to executemany and calculating row counts for both data
        modification and query operations.

        Args:
            cursor: DuckDB cursor object
            statement: SQL statement with multiple parameter sets

        Returns:
            ExecutionResult with batch execution metadata
        """
        cached_statement, prepared_parameters = self._compiled_statement(statement, self.statement_config)
        sql = cached_statement.compiled_sql

        if prepared_parameters:
            parsed_expression = cached_statement.expression or statement._get_shared_expression()
            if isinstance(parsed_expression, exp.Insert) and not parsed_expression.args.get("returning"):
                try:
                    bulk_result = self._execute_bulk_insert_many(
                        parsed_expression, prepared_parameters, compiled_sql=sql
                    )
                except TypeError:
                    bulk_result = self._execute_bulk_insert_many(parsed_expression, prepared_parameters)
                if bulk_result is not None:
                    return self.create_execution_result(
                        cursor,
                        rowcount_override=bulk_result.rows_affected,
                        special_data={"dml_result": bulk_result},
                        is_many_result=True,
                    )
            parameter_sets = (
                prepared_parameters
                if isinstance(prepared_parameters, list)
                else list(cast("Sequence[Any]", prepared_parameters))
            )
            cursor.executemany(sql, parameter_sets)

            row_count = len(parameter_sets) if statement.is_modifying_operation() else resolve_rowcount(cursor)
        else:
            row_count = 0

        return self.create_execution_result(cursor, rowcount_override=row_count, is_many_result=True)

    def build_statement_result(self, statement: SQL, execution_result: "ExecutionResult") -> "SQLResult":
        """Build statement result, returning DMLResult when produced by bulk insert."""
        if execution_result.special_data and isinstance(execution_result.special_data.get("dml_result"), DMLResult):
            statement._pooled = False
            return cast("DMLResult", execution_result.special_data["dml_result"])
        return super().build_statement_result(statement, execution_result)

    def dispatch_execute_script(self, cursor: "DuckDBConnection", statement: SQL) -> "ExecutionResult":
        """Execute SQL script with statement splitting and parameter handling.

        Parses multi-statement scripts and executes each statement sequentially
        with the provided parameters.

        Args:
            cursor: DuckDB cursor object
            statement: SQL statement with script content

        Returns:
            ExecutionResult with script execution metadata
        """
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)

        statement_count = len(statements)
        successful_count = 0
        last_result = None
        runtime = self._observability
        has_observers = runtime is not None and runtime.has_statement_observers
        profiling_enabled = bool(self.driver_features.get("enable_statement_profiling", False))
        if profiling_enabled:
            self._ensure_statement_profiling(cursor)

        for idx, stmt in enumerate(statements):
            stmt_started = perf_counter() if has_observers else 0.0
            last_result = cursor.execute(stmt, normalize_execute_parameters(prepared_parameters))
            if profiling_enabled and last_result is not None:
                with contextlib.suppress(Exception):
                    last_result.fetchall()
            stmt_profile = self._capture_statement_profile(stmt) if profiling_enabled else None
            if has_observers:
                stmt_duration = perf_counter() - stmt_started
                single_stmt = self._sub_statement(stmt, prepared_parameters)
                try:
                    stmt_operation = single_stmt.operation_type
                finally:
                    self._release_pooled_statement(single_stmt)
                self._emit_script_statement_event(
                    sql=stmt,
                    parameters=prepared_parameters,
                    operation=stmt_operation,
                    rows_affected=None,
                    duration_s=stmt_duration,
                    started_at=stmt_started,
                    profile=stmt_profile,
                    script_ordinal=idx,
                    script_statement_count=statement_count,
                )
            successful_count += 1

        self._pending_statement_profile = None
        return self.create_execution_result(
            last_result, statement_count=statement_count, successful_statements=successful_count, is_script_result=True
        )

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native DuckDB row stream backed by Arrow record batches."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(_DuckDBStreamSource(self._open_stream_reader, sql, prepared_parameters, chunk_size))

    def begin(self) -> None:
        """Begin a database transaction."""
        handler = self.handle_database_exceptions()
        self._run_with_exception_handler(handler, self.connection.execute, "BEGIN TRANSACTION")
        self._check_pending_exception(handler)
        self._transaction_active = True

    def commit(self) -> None:
        """Commit the current transaction, ignoring idle connections."""
        if not self._transaction_active:
            self._end_transaction_if_active(commit=True)
            return
        handler = self.handle_database_exceptions()
        try:
            self._run_with_exception_handler(handler, self.connection.commit)
            self._check_pending_exception(handler)
        finally:
            self._transaction_active = False

    def rollback(self) -> None:
        """Roll back the current transaction, ignoring idle connections."""
        if not self._transaction_active:
            self._end_transaction_if_active(commit=False)
            return
        handler = self.handle_database_exceptions()
        try:
            self._run_with_exception_handler(handler, self.connection.rollback)
            self._check_pending_exception(handler)
        finally:
            self._transaction_active = False

    def create_savepoint(self, name: str) -> None:
        """Raise because DuckDB does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "DuckDB does not support savepoints."
        raise NotImplementedError(msg)

    def release_savepoint(self, name: str) -> None:
        """Raise because DuckDB does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "DuckDB does not support savepoints."
        raise NotImplementedError(msg)

    def rollback_to_savepoint(self, name: str) -> None:
        """Raise because DuckDB does not support savepoints.

        Raises:
            NotImplementedError: Always.
        """
        msg = "DuckDB does not support savepoints."
        raise NotImplementedError(msg)

    def set_migration_session_schema(self, schema: str) -> None:
        """Set DuckDB search_path for migration SQL, remembering the path in effect on the first switch.

        Args:
            schema: Schema to place on the search path.
        """
        handler = self.handle_database_exceptions()
        self._run_with_exception_handler(handler, self._switch_migration_search_path, schema)
        self._check_pending_exception(handler)

    def reset_migration_session_schema(self) -> None:
        """Restore the search path captured by ``set_migration_session_schema``."""
        previous_path = self._migration_schema_restore
        if previous_path is None:
            return
        literal = previous_path.replace("'", "''")
        handler = self.handle_database_exceptions()
        self._run_with_exception_handler(handler, self.connection.execute, f"SET search_path = '{literal}'")
        self._check_pending_exception(handler)
        self._migration_schema_restore = None

    def has_schema(self, schema: str) -> bool:
        """Return whether a DuckDB schema exists."""

        def _check_schema() -> bool:
            rows = self.connection.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name = ?", [schema]
            ).fetchall()
            return bool(rows)

        handler = self.handle_database_exceptions()
        res = self._run_with_exception_handler(handler, _check_schema)
        self._check_pending_exception(handler)
        return bool(res)

    def with_cursor(self, connection: "DuckDBConnection") -> "DuckDBCursor":
        """Create context manager for DuckDB cursor.

        Args:
            connection: DuckDB connection instance

        Returns:
            DuckDBCursor context manager instance
        """
        return DuckDBCursor(connection)

    def handle_database_exceptions(self) -> "DuckDBExceptionHandler":
        """Return a context manager that maps DuckDB errors to SQLSpec exceptions.

        Returns:
            Synchronous DuckDB exception handler exposing mapped errors via ``pending_exception``.
        """
        return DuckDBExceptionHandler()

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
        """Execute query and return results as Apache Arrow (DuckDB native path).

        DuckDB provides native Arrow support via cursor.arrow().
        This is the fastest path due to DuckDB's columnar architecture.

        Args:
            statement: SQL statement, string, or QueryBuilder
            *parameters: Query parameters or filters
            statement_config: Optional statement configuration override
            return_format: "table" for pyarrow.Table (default), "batch" for RecordBatch,
                "batches" for list of RecordBatch, "reader" for RecordBatchReader
            native_only: Ignored for DuckDB (always uses native path)
            batch_size: Batch size hint (for future streaming implementation)
            arrow_schema: Optional pyarrow.Schema for type casting
            **kwargs: Additional keyword arguments

        Returns:
            ArrowResult with native Arrow data
        """
        ensure_pyarrow()

        config = statement_config or self.statement_config
        prepared_statement = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)

        exc_handler = self.handle_database_exceptions()
        arrow_result: ArrowResult | None = None

        if return_format in {"reader", "batches"}:
            stream_cursor, close_cursor = self._acquire_stream_cursor()
            try:
                with exc_handler:
                    sql, driver_params = self._compiled_sql(prepared_statement, config)
                    sql_method = getattr(stream_cursor, "sql", None)
                    if callable(sql_method):
                        relation: Any = sql_method(sql, params=driver_params or None)
                        arrow_reader = (
                            None
                            if relation is None
                            else (
                                relation.to_arrow_reader(batch_size)
                                if batch_size is not None
                                else relation.to_arrow_reader()
                            )
                        )
                    else:
                        stream_cursor.execute(sql, driver_params or ())
                        arrow_reader = (
                            stream_cursor.to_arrow_reader(batch_size)
                            if batch_size is not None
                            else stream_cursor.to_arrow_reader()
                        )
                    arrow_reader = self._ensure_arrow_reader(arrow_reader)
                    if close_cursor:
                        arrow_reader = arrow_reader_with_deferred_close(arrow_reader, stream_cursor.close)
                    arrow_result = build_arrow_result_from_reader(
                        prepared_statement,
                        arrow_reader,
                        return_format=return_format,
                        batch_size=batch_size,
                        arrow_schema=arrow_schema,
                    )
                self._check_pending_exception(exc_handler)
            except BaseException:
                if close_cursor:
                    with contextlib.suppress(Exception):
                        stream_cursor.close()
                raise
        else:
            stream_cursor, close_cursor = self._acquire_stream_cursor()
            try:
                with exc_handler:
                    sql, driver_params = self._compiled_sql(prepared_statement, config)
                    sql_method = getattr(stream_cursor, "sql", None)
                    if callable(sql_method):
                        relation = sql_method(sql, params=driver_params or None)
                        try:
                            arrow_table = (
                                None
                                if relation is None
                                else (
                                    relation.to_arrow_table(batch_size)
                                    if batch_size is not None
                                    else relation.to_arrow_table()
                                )
                            )
                        finally:
                            _close_relation(relation)
                    else:
                        stream_cursor.execute(sql, driver_params or ())
                        arrow_table = stream_cursor.to_arrow_table()
                    if arrow_table is None:
                        msg = "DuckDB cursor did not produce an Arrow table"
                        raise SQLSpecError(msg)
                    arrow_result = build_arrow_result_from_table(
                        prepared_statement,
                        arrow_table,
                        return_format=return_format,
                        batch_size=batch_size,
                        arrow_schema=arrow_schema,
                    )
                self._check_pending_exception(exc_handler)
            finally:
                if close_cursor:
                    with contextlib.suppress(Exception):
                        stream_cursor.close()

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
        """Persist a query with native object-store COPY when settings are compatible."""

        self._require_capability("arrow_export_enabled")
        sync_pipeline = self._storage_pipeline()
        format_choice = format_hint or "parquet"
        if (
            self.storage_pipeline_factory is None
            and format_choice in {"parquet", "csv"}
            and not {"arrow_schema", "return_format", "batch_size", "native_only"}.intersection(kwargs)
        ):
            target = _resolve_native_storage_target(sync_pipeline, destination, self.driver_features, write=True)
            if target is not None:
                config = statement_config or self.statement_config
                config = config.replace(
                    parameter_config=config.parameter_config.replace(
                        default_execution_parameter_style=ParameterStyle.QMARK
                    )
                )
                prepared = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
                sql, driver_params = self._compiled_sql(prepared, config)
                copy_sql = _build_storage_copy_sql(sql, format_choice)
                if copy_sql is not None:
                    driver_params_seq = cast("Sequence[Any]", driver_params or ())
                    if duckdb_copy_filename_follows_query():
                        storage_params = [*driver_params_seq, target.uri]
                    else:
                        storage_params = [target.uri, *driver_params_seq]
                    return self._native_storage_job(
                        copy_sql,
                        storage_params,
                        destination=str(destination),
                        format_choice=format_choice,
                        operation="write",
                        partitioner=partitioner,
                        telemetry=telemetry,
                    )
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=sync_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into DuckDB using temporary table registration."""

        self._require_capability("arrow_import_enabled")
        if stage_table or conflict_keys or drop_indexes:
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
                drop_indexes=drop_indexes,
                concurrent_indexes=concurrent_indexes,
                type_casts=type_casts,
            )
        ensure_pyarrow()

        source_data = source.get_data() if hasattr(source, "get_data") else source
        arrow_table = None
        arrow_source: object
        is_reader = hasattr(source_data, "read_next_batch")
        if is_reader:
            arrow_source = source_data
            source_schema = getattr(source_data, "schema", None)
            source_columns: list[str] | None = list(source_schema.names) if source_schema is not None else None
        else:
            arrow_table = self._coerce_arrow_table(source_data)
            arrow_source = arrow_table
            source_columns = list(arrow_table.column_names)
        table_name = format_identifier(table)
        temp_view = f"_sqlspec_arrow_{uuid4().hex}"
        inserted_rows = 0
        manage_transaction = overwrite and not self._connection_in_transaction()
        columns_sql = ", ".join(format_identifier(col) for col in source_columns) if source_columns else None
        if columns_sql and source_columns:
            try:
                table_info_rows = self.connection.execute(f"PRAGMA table_info({table_name})").fetchall()
            except Exception:
                table_info_rows = []
            if table_info_rows:
                target_columns = {str(row[1]).lower() for row in table_info_rows if len(row) > 1}
                if len(table_info_rows) == len(source_columns) and any(
                    col.lower() not in target_columns for col in source_columns
                ):
                    columns_sql = None
        insert_sql = (
            f"INSERT INTO {table_name} ({columns_sql}) SELECT {columns_sql} FROM {temp_view}"
            if columns_sql
            else f"INSERT INTO {table_name} SELECT * FROM {temp_view}"
        )
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            if manage_transaction:
                self.connection.execute("BEGIN TRANSACTION")
            try:
                if overwrite:
                    self.connection.execute(f"TRUNCATE TABLE {table_name}")
                self.connection.register(temp_view, arrow_source)
                try:
                    insert_result = self.connection.execute(insert_sql)
                    inserted_rows = self._resolve_duckdb_inserted_rows(insert_result)
                finally:
                    with contextlib.suppress(Exception):
                        self.connection.unregister(temp_view)
                if manage_transaction:
                    self.connection.commit()
            except BaseException:
                if manage_transaction:
                    with contextlib.suppress(Exception):
                        self.connection.rollback()
                raise
        self._check_pending_exception(exc_handler)

        if is_reader:
            telemetry_payload: StorageTelemetry = {
                "rows_processed": inserted_rows,
                "bytes_processed": 0,
                "format": "arrow",
            }
        else:
            if arrow_table is None:
                msg = "DuckDB Arrow load did not resolve an Arrow table."
                raise SQLSpecError(msg)
            telemetry_payload = self._ingest_telemetry(arrow_table)
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "StorageFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Read an artifact from storage and load it into DuckDB."""

        self._require_capability("arrow_import_enabled")
        if not kwargs and not overwrite and file_format == "parquet" and self.storage_pipeline_factory is None:
            pipeline = self._storage_pipeline()
            target = _resolve_native_storage_target(pipeline, source, self.driver_features, write=False)
            if target is not None:
                read_sql = _build_storage_read_sql(table, target.uri, file_format)
                if read_sql is not None:
                    return self._native_storage_job(
                        read_sql,
                        [target.uri],
                        destination=table,
                        format_choice=file_format,
                        operation="read",
                        partitioner=partitioner,
                    )
        validate_load_from_storage_kwargs(kwargs)
        return super().load_from_storage(
            table,
            source,
            file_format=file_format,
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

    def collect_rows(self, cursor: "DuckDBConnection", fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect DuckDB rows for the direct execution path."""
        data, column_names = collect_rows(cast("list[Any] | None", fetched), cursor.description)
        return data, column_names, len(data)

    def resolve_rowcount(self, cursor: "DuckDBConnection") -> int:
        """Resolve rowcount from DuckDB cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    def _execute_cache_hit_with_cursor(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached query using DuckDB's unified row materializer."""
        profiling_enabled = bool(self.driver_features.get("enable_statement_profiling", False))
        with self.with_cursor(self.connection) as cursor:
            if profiling_enabled:
                self._ensure_statement_profiling(cursor)
            wire_sql = self._format_wire_sql(cached.compiled_sql)
            if cached.operation_profile.returns_rows:
                data, column_names, row_count, row_format = self._execute_and_materialize_select(
                    cursor, wire_sql, params, cached.compiled_sql, profiling_enabled=profiling_enabled
                )
                if profiling_enabled:
                    self._capture_statement_profile(wire_sql)
                return self.build_cached_select_result(
                    sql,
                    params,
                    cached,
                    selected_data=data,
                    column_names=column_names,
                    data_row_count=row_count,
                    row_format=row_format,
                    compiled_sql=wire_sql,
                )
            cursor.execute(wire_sql, normalize_execute_parameters(params))
            affected_rows = resolve_rowcount(cursor)
            if profiling_enabled:
                with contextlib.suppress(Exception):
                    cursor.fetchall()
                self._capture_statement_profile(wire_sql)
            return DMLResult(cached.operation_type, affected_rows)

    def _ensure_statement_profiling(self, cursor: Any) -> None:
        """Ensure per-connection DuckDB JSON statement profiling is configured."""
        if self.driver_features.get("_duckdb_profile_path"):
            return
        profile_path = create_duckdb_profile_path()
        try:
            configure_duckdb_statement_profiling(cursor, profile_path)
        except BaseException:
            cleanup_duckdb_profile_path(profile_path)
            raise
        self.driver_features = {**self.driver_features, "_duckdb_profile_path": str(profile_path)}
        if self._cache_hit_state is not None:
            self._cache_hit_state = (self.driver_features, self._cache_holder)
        self._created_profile_path = profile_path
        guard = _ProfilePathGuard()
        self._profile_guard = guard
        self._profile_finalizer = weakref.finalize(guard, cleanup_duckdb_profile_path, profile_path)

    def _capture_statement_profile(self, executed_sql: str) -> "dict[str, Any] | None":
        """Read the latest DuckDB JSON profile and stage it for StatementEvent emission."""
        profile_path = self.driver_features.get("_duckdb_profile_path")
        profile = read_duckdb_profile_json(profile_path, executed_sql)
        self._pending_statement_profile = profile
        return profile

    def _execute_and_materialize_select(
        self, cursor: Any, wire_sql: str, parameters: Any, cache_key: str, *, profiling_enabled: bool = False
    ) -> "tuple[list[Any], list[str], int, RowFormat]":
        """Execute a row-returning statement and materialize rows via Arrow or fetchall."""
        hint = self._cache_holder.get_row_count_hint(cache_key)
        sql_method = getattr(cursor, "sql", None)
        if (
            PYARROW_INSTALLED
            and (hint is None or hint >= ARROW_MIN_ROWS)
            and not profiling_enabled
            and callable(sql_method)
        ):
            relation: Any = sql_method(wire_sql, params=parameters or None)
            if relation is None:
                if hint != 0:
                    self._cache_holder.set_row_count_hint(cache_key, 0)
                return [], [], 0, "tuple"
            try:
                description = relation.description
                if description_has_arrow_divergent_types(description):
                    fetched_data = relation.fetchall()
                    data, column_names = collect_rows(fetched_data, description)
                    row_count = len(data)
                    if hint != row_count:
                        self._cache_holder.set_row_count_hint(cache_key, row_count)
                    return data, column_names, row_count, "tuple"
                arrow_table = relation.to_arrow_table()
                column_names = list(arrow_table.column_names)
                data = arrow_table.to_pylist()
                del arrow_table
                _restore_uuid_columns(data, description)
                row_count = len(data)
                if hint != row_count:
                    self._cache_holder.set_row_count_hint(cache_key, row_count)
                return data, column_names, row_count, "dict"
            finally:
                _close_relation(relation)

        cursor.execute(wire_sql, normalize_execute_parameters(parameters))
        if callable(sql_method) or profiling_enabled or (hint is not None and hint < ARROW_MIN_ROWS):
            return self._materialize_fetched_rows(cursor, cache_key)
        return self._materialize_select_rows(cursor, cache_key)

    def _materialize_fetched_rows(self, cursor: Any, cache_key: str) -> "tuple[list[Any], list[str], int, RowFormat]":
        """Materialize already-executed cursor rows via fetchall."""
        description = cursor.description
        hint = self._cache_holder.get_row_count_hint(cache_key)
        fetched_data = cursor.fetchall()
        data, column_names = collect_rows(fetched_data, description)
        row_count = len(data)
        if hint != row_count:
            self._cache_holder.set_row_count_hint(cache_key, row_count)
        return data, column_names, row_count, "tuple"

    def _materialize_select_rows(self, cursor: Any, compiled_sql: str) -> "tuple[list[Any], list[str], int, RowFormat]":
        """Materialize SELECT rows using DuckDB's native Python type contract."""
        description = cursor.description
        hint = self._cache_holder.get_row_count_hint(compiled_sql)
        if (
            not PYARROW_INSTALLED
            or (hint is not None and hint < ARROW_MIN_ROWS)
            or description_has_arrow_divergent_types(description)
            or not hasattr(cursor, "to_arrow_table")
            or bool(self.driver_features.get("enable_statement_profiling", False))
        ):
            return self._materialize_fetched_rows(cursor, compiled_sql)

        arrow_table = cursor.to_arrow_table()
        column_names = list(arrow_table.column_names)
        data = arrow_table.to_pylist()
        del arrow_table
        _restore_uuid_columns(data, description)
        row_count = len(data)
        if hint != row_count:
            self._cache_holder.set_row_count_hint(compiled_sql, row_count)
        return data, column_names, row_count, "dict"

    def _native_storage_job(
        self,
        sql: str,
        parameters: "list[Any]",
        *,
        destination: str,
        format_choice: "StorageFormat",
        operation: "Literal['read', 'write']",
        partitioner: "dict[str, object] | None",
        telemetry: "StorageTelemetry | None" = None,
    ) -> "StorageBridgeJob":
        runtime = self.observability
        span = runtime.start_storage_span(operation, destination=destination, format_label=format_choice)
        start = perf_counter()
        try:
            rows = self._execute_storage_sql(sql, parameters)
            path = destination
            if operation == "write":
                path = destination.partition("://")[2]
                if destination.startswith("alias://"):
                    path = path.partition("/")[2].strip().lstrip("/")
            payload: StorageTelemetry = {
                "destination": path,
                "rows_processed": rows,
                "duration_s": perf_counter() - start,
                "format": format_choice,
                "backend": "duckdb",
            }
            payload = runtime.annotate_storage_telemetry(payload)
        except Exception as exc:
            runtime.end_storage_span(span, error=exc)
            raise
        runtime.end_storage_span(span, telemetry=payload)
        self._attach_partition_telemetry(payload, partitioner)
        return self._storage_job(payload, telemetry)

    def _execute_storage_sql(self, sql: str, parameters: "list[Any]") -> int:
        handler = self.handle_database_exceptions()
        result = None
        with self.with_cursor(self.connection) as cursor, handler:
            cursor.execute(sql, parameters)
            result = cursor.fetchone()
        self._check_pending_exception(handler)
        if result is None:
            msg = "DuckDB storage transfer did not report its row count."
            raise SQLSpecError(msg)
        return int(result[0])

    def _execute_bulk_insert_many(
        self, expression: exp.Insert, prepared_parameters: Any, compiled_sql: str = ""
    ) -> "DMLResult | None":
        """Execute a batch INSERT via Arrow registration when the payload is simple."""
        if not self.driver_features.get("enable_arrow_ingest", True):
            return None
        if not isinstance(prepared_parameters, list) or len(prepared_parameters) < ARROW_MIN_ROWS:
            return None
        if not isinstance(expression.this, exp.Schema):
            return None

        if not self._is_plain_values_insert(expression, len(expression.this.expressions)):
            return None
        if not isinstance(prepared_parameters[0], (list, tuple)):
            return None

        table_expr = expression.this.this
        if not isinstance(table_expr, exp.Table):
            return None

        if table_expr.alias:
            return None

        rows = prepared_parameters
        column_names = [column.name for column in expression.this.expressions]
        if not PYARROW_INSTALLED or any(
            not isinstance(row, (list, tuple)) or len(row) != len(column_names) for row in rows
        ):
            return None
        try:
            pa = import_pyarrow()
            arrow_table = pa.Table.from_arrays([pa.array(col) for col in zip(*rows, strict=True)], names=column_names)
        except Exception:
            return None

        cache_key = compiled_sql or (str(expression._meta.get("compiled_sql", "")) if expression._meta else "")
        cached_sql_pair = self._cache_holder.get_bulk_insert_sql(cache_key) if cache_key else None
        if cached_sql_pair is not None:
            target_table, column_sql = cached_sql_pair
        else:
            target_table = table_expr.sql(dialect="duckdb", copy=False)
            column_sql = ", ".join(column.sql(dialect="duckdb", copy=False) for column in expression.this.expressions)
            if cache_key:
                self._cache_holder.set_bulk_insert_sql(cache_key, (target_table, column_sql))
        temp_view = f"_sqlspec_batch_{uuid4().hex}"
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            self.connection.register(temp_view, arrow_table)
            try:
                self.connection.execute(f"INSERT INTO {target_table} ({column_sql}) SELECT * FROM {temp_view}")
            finally:
                with contextlib.suppress(Exception):
                    self.connection.unregister(temp_view)
        self._check_pending_exception(exc_handler)

        return DMLResult("INSERT", len(rows))

    def _switch_migration_search_path(self, schema: str) -> None:
        if self._migration_schema_restore is None:
            rows = self.connection.execute("SELECT current_setting('search_path')").fetchall()
            self._migration_schema_restore = str(rows[0][0]) if rows else ""
        self.connection.execute(f"SET search_path = {quote_identifier(schema)}")

    def _end_transaction_if_active(self, *, commit: bool) -> None:
        """End a manually opened transaction or ignore DuckDB's idle transaction error."""
        action = self.connection.commit if commit else self.connection.rollback
        try:
            action()
        except duckdb.TransactionException as exc:
            if not str(exc) or "no transaction is active" in str(exc).lower():
                return
            raise with_cause(create_mapped_exception(exc), exc) from exc
        except duckdb.Error as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc

    def _connection_in_transaction(self) -> bool:
        """Check if connection is in transaction.

        DuckDB does not expose native transaction state, so it is tracked via a
        flag toggled in begin/commit/rollback.

        Returns:
            True when a transaction is active.
        """
        return self._transaction_active

    def _acquire_stream_cursor(self) -> "tuple[Any, bool]":
        """Acquire a dedicated cursor for Arrow streaming when not in an active transaction."""
        if not self._connection_in_transaction():
            cursor_factory = getattr(self.connection, "cursor", None)
            if callable(cursor_factory):
                stream_cursor = cursor_factory()
                if stream_cursor is not None and stream_cursor is not self.connection:
                    return stream_cursor, True
        return self.connection, False

    def _open_stream_reader(self, sql: str, parameters: Any, chunk_size: int) -> "tuple[Any, list[Any] | None]":
        """Open a native Arrow reader through DuckDB's exception boundary."""
        ensure_pyarrow()
        handler = self.handle_database_exceptions()
        stream_cursor, close_cursor = self._acquire_stream_cursor()
        close_cb = stream_cursor.close if close_cursor else None

        def _fetch_reader() -> "tuple[Any, list[Any] | None]":
            reader: Any = None
            sql_method = getattr(stream_cursor, "sql", None)
            if callable(sql_method):
                relation: Any = sql_method(sql, params=parameters or None)
                description = relation.description if relation is not None else None
                if description and description_has_arrow_divergent_types(description):
                    cursor_result = stream_cursor.execute(sql, normalize_execute_parameters(parameters))
                    reader = _DuckDBFetchManyReader(cursor_result, chunk_size, description, close_callback=close_cb)
                else:
                    reader = relation.to_arrow_reader(chunk_size) if relation is not None else None
            else:
                result = stream_cursor.execute(sql, normalize_execute_parameters(parameters))
                description = result.description
                if description and description_has_arrow_divergent_types(description):
                    reader = _DuckDBFetchManyReader(result, chunk_size, description, close_callback=close_cb)
                else:
                    reader = result.to_arrow_reader(chunk_size)
            return reader, description

        try:
            reader_result = self._run_with_exception_handler(handler, _fetch_reader)
            self._check_pending_exception(handler)
            reader, description = self._ensure_stream_reader_result(reader_result)
            reader = self._ensure_arrow_reader(reader)
            if close_cursor and not isinstance(reader, _DuckDBFetchManyReader):
                reader = arrow_reader_with_deferred_close(reader, stream_cursor.close)
        except BaseException:
            if close_cursor:
                with contextlib.suppress(Exception):
                    stream_cursor.close()
            raise
        return reader, description

    @staticmethod
    def _ensure_arrow_reader(reader: Any) -> Any:
        if reader is None:
            msg = "DuckDB did not return an Arrow record batch reader."
            raise SQLSpecError(msg)
        return reader

    @staticmethod
    def _ensure_stream_reader_result(result: "tuple[Any, list[Any] | None] | None") -> "tuple[Any, list[Any] | None]":
        if result is None:
            msg = "DuckDB did not return an Arrow record batch reader."
            raise SQLSpecError(msg)
        return result

    @staticmethod
    def _is_plain_values_insert(expression: exp.Insert, column_count: int) -> bool:
        if any(expression.args.get(key) for key in ("conflict", "alternative", "with_")):
            return False
        values = expression.expression
        if not isinstance(values, exp.Values) or len(values.expressions) != 1:
            return False
        row = values.expressions[0]
        if not isinstance(row, exp.Tuple) or not column_count or len(row.expressions) != column_count:
            return False
        for index, item in enumerate(row.expressions, 1):
            if isinstance(item, exp.Placeholder):
                if item.name not in ("", "?", str(index)):
                    return False
            elif not isinstance(item, exp.Parameter) or item.name != str(index):
                return False
        return True

    @staticmethod
    def _resolve_duckdb_inserted_rows(result: object) -> int:
        fetchall = getattr(result, "fetchall", None)
        if not callable(fetchall):
            return 0
        try:
            rows = fetchall()
        except Exception:
            return 0
        if not isinstance(rows, list) or not rows:
            return 0
        first_row = rows[0]
        if isinstance(first_row, (tuple, list)) and first_row and isinstance(first_row[0], int):
            return max(first_row[0], 0)
        if isinstance(first_row, int):
            return max(first_row, 0)
        return 0


register_driver_profile("duckdb", driver_profile)


@final
@mypyc_attr(allow_interpreted_subclasses=False, weakrefs=True, acyclic=True)
class _ProfilePathGuard:
    """Weakref-capable guard anchoring temporary DuckDB profile file cleanup."""

    __slots__ = ("__weakref__",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DuckDBFetchManyBatch:
    __slots__ = ("_rows",)

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def to_pylist(self) -> list[dict[str, Any]]:
        return self._rows


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DuckDBFetchManyReader:
    __slots__ = ("_chunk_size", "_close_callback", "_column_names", "_description", "_target")

    def __init__(
        self, target: Any, chunk_size: int, description: list[Any], close_callback: "Callable[[], None] | None" = None
    ) -> None:
        self._target = target
        self._chunk_size = chunk_size
        self._description = description
        self._column_names = [col[0] for col in description]
        self._close_callback = close_callback

    def read_next_batch(self) -> _DuckDBFetchManyBatch:
        target = self._target
        if target is None:
            raise StopIteration
        rows = target.fetchmany(self._chunk_size)
        if not rows:
            self.close()
            raise StopIteration
        dict_rows = rows_to_dicts(rows, self._column_names) if self._column_names else [{} for _ in rows]
        return _DuckDBFetchManyBatch(dict_rows)

    def close(self) -> None:
        """Close the reader or complete the DuckDB 2 execute result."""
        target = self._target
        self._target = None
        if self._close_callback is not None:
            callback = self._close_callback
            self._close_callback = None
            callback()
        elif target is not None:
            complete_method = getattr(target, "complete", None)
            if callable(complete_method):
                complete_method()
