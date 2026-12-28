"""PostgreSQL psycopg driver implementation."""

from collections.abc import Mapping, Sized
from contextlib import AsyncExitStack, ExitStack, suppress
from itertools import chain
from time import perf_counter
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, LiteralString, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.psycopg._typing import (
    PsycopgAsyncConnection,
    PsycopgAsyncCursor,
    PsycopgAsyncSessionContext,
    PsycopgComposed,
    PsycopgSQL,
    PsycopgSyncConnection,
    PsycopgSyncCursor,
    PsycopgSyncSessionContext,
)
from sqlspec.adapters.psycopg._typing import psycopg_module as psycopg
from sqlspec.adapters.psycopg._typing import psycopg_sql as pg_sql
from sqlspec.adapters.psycopg.core import (
    OPEN_TRANSACTION_STATUSES,
    TRANSACTION_STATUS_INERROR,
    PipelineCursorEntry,
    PreparedStackOperation,
    PsycopgAsyncStreamSource,
    PsycopgSyncStreamSource,
    _coerce_many_parameters_with_casts,  # pyright: ignore[reportPrivateUsage]
    _coerce_parameters_with_casts,  # pyright: ignore[reportPrivateUsage]
    build_async_pipeline_execution_result,
    build_copy_from_command,
    build_pipeline_execution_result,
    build_truncate_command,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    escape_literal_percent,
    execute_cache_hit,
    execute_cache_hit_async,
    execute_many_cache_hit,
    execute_many_cache_hit_async,
    execute_raw_select_hit,
    execute_raw_select_hit_async,
    execute_with_optional_parameters,
    execute_with_optional_parameters_async,
    pipeline_supported,
    resolve_many_rowcount,
    resolve_rowcount,
    source_uses_pyformat,
)
from sqlspec.adapters.psycopg.data_dictionary import PsycopgAsyncDataDictionary, PsycopgSyncDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.compiler import SQLProcessor, is_copy_from_operation, is_copy_operation, is_copy_to_operation
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.result._base import SQLResult, StackResult
from sqlspec.core.stack import StatementStack
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import StackExecutionObserver, cache_hit_hooks_unchanged, describe_stack_statement
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler, BaseSyncExceptionHandler
from sqlspec.driver._stream import AsyncRowStream, SyncRowStream
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.driver._wire_arrow import iter_pgcopy_binary_chunks
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError, StackExecutionError, with_cause
from sqlspec.typing import Empty
from sqlspec.utils.logging import get_logger
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.text import normalize_identifier
from sqlspec.utils.type_guards import is_readable, resolve_row_format

if TYPE_CHECKING:
    from collections import abc

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.psycopg._typing import PsycopgPipelineDriver
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.result._base import ArrowResult
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import ArrowRecordBatch


__all__ = (
    "PsycopgAsyncCursor",
    "PsycopgAsyncDriver",
    "PsycopgAsyncExceptionHandler",
    "PsycopgAsyncSessionContext",
    "PsycopgSyncCursor",
    "PsycopgSyncDriver",
    "PsycopgSyncExceptionHandler",
    "PsycopgSyncSessionContext",
)

logger = get_logger("sqlspec.adapters.psycopg")

_PSYCOPG_OID_TOKENS: "dict[int, str]" = {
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


def pipeline_operation_failed(cursor: Any, statement: "SQL") -> bool:
    """Return True when a synced pipeline cursor reflects a failed non-select operation.

    After a pipeline sync raises, the failing operation and every operation queued
    behind it report a negative rowcount, while operations that committed report a
    non-negative one. Row-returning operations surface their failure when the result
    is fetched, so they are excluded here.
    """
    if statement.returns_rows():
        return False
    try:
        rowcount = cursor.rowcount
    except Exception:
        return True
    return isinstance(rowcount, int) and rowcount < 0


def _psycopg_prepare_records_for_arrow(
    driver: "PsycopgPipelineDriver", records: "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]"
) -> "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]":
    return cast(
        "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]",
        driver.prepare_driver_parameters(records, driver.statement_config, is_many=True),
    )


def _psycopg_prepare_pipeline_operations(
    driver: "PsycopgPipelineDriver", stack: "StatementStack"
) -> "list[PreparedStackOperation] | None":
    prepared: list[PreparedStackOperation] = []
    for index, operation in enumerate(stack.operations):
        if operation.method != "execute":
            return None

        kwargs = dict(operation.keyword_arguments) if operation.keyword_arguments else {}
        statement_config = kwargs.pop("statement_config", None)
        config = statement_config or driver.statement_config

        sql_statement = driver.prepare_statement(
            operation.statement, operation.arguments, statement_config=config, kwargs=kwargs
        )

        if sql_statement.is_script or sql_statement.is_many:
            return None

        cached_statement, prepared_parameters = cast(
            "PsycopgSyncDriver | PsycopgAsyncDriver", driver
        )._compiled_statement(sql_statement, config)
        sql_text = cached_statement.compiled_sql
        if prepared_parameters:
            processed = sql_statement.get_processed_state()
            if processed is not Empty:
                if processed.parameter_casts:
                    prepared_parameters = _coerce_parameters_with_casts(
                        prepared_parameters,
                        processed.parameter_casts,
                        named_parameters=processed.parameter_profile.named_parameters,
                    )
            elif "::" in sql_text or "cast" in sql_text.lower():
                parameter_casts: Mapping[int, str]
                named_parameters: tuple[str, ...] | None
                if cached_statement.expression is not None:
                    parameter_casts = SQLProcessor._parameter_casts(cached_statement.expression)  # pyright: ignore[reportPrivateUsage]
                    named_parameters = (
                        cached_statement.parameter_profile.named_parameters
                        if cached_statement.parameter_profile is not None
                        else None
                    )
                else:
                    sql_statement.compile()
                    compiled_state = sql_statement.get_processed_state()
                    if compiled_state is not Empty:
                        parameter_casts = compiled_state.parameter_casts
                        named_parameters = compiled_state.parameter_profile.named_parameters
                    else:
                        parameter_casts = {}
                        named_parameters = None
                if parameter_casts:
                    prepared_parameters = _coerce_parameters_with_casts(
                        prepared_parameters, parameter_casts, named_parameters=named_parameters
                    )
        sql_text = escape_literal_percent(
            sql_text,
            prepared_parameters,
            config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(sql_statement.raw_sql, config.parameter_validator),
        )
        prepared.append(
            PreparedStackOperation(
                operation_index=index,
                operation=operation,
                statement=sql_statement,
                sql=cast("LiteralString | PsycopgSQL | PsycopgComposed", sql_text),
                parameters=cast("tuple[Any, ...] | list[Any] | dict[str, Any] | None", prepared_parameters),
            )
        )
    return prepared


@mypyc_attr(allow_interpreted_subclasses=True)
class PsycopgSyncExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling PostgreSQL psycopg database exceptions.

    Maps PostgreSQL SQLSTATE error codes to SQLSpec exceptions stored on
    ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, psycopg.Error):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class PsycopgSyncDriver(SyncDriverAdapterBase):
    """PostgreSQL psycopg synchronous driver.

    Provides synchronous database operations for PostgreSQL using psycopg3.
    Supports SQL statement execution with parameter binding, transaction
    management, result processing with column metadata, parameter style
    conversion, PostgreSQL arrays and JSON handling, COPY operations for
    bulk data transfer, and PostgreSQL-specific error handling.
    """

    __slots__ = ("_data_dictionary", "_restore_autocommit", "_transaction_active")
    dialect: "DialectType | None" = "postgres"
    cache_hit_function: "ClassVar[Any]" = staticmethod(execute_cache_hit)

    def __init__(
        self,
        connection: PsycopgSyncConnection,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: PsycopgSyncDataDictionary | None = None
        self._restore_autocommit = False
        self._transaction_active = False
        if cache_hit_hooks_unchanged(type(self), PsycopgSyncDriver):
            self._cache_hit_executor = execute_cache_hit
            self._raw_select_executor = execute_raw_select_hit
            self._execute_many_hit_executor = execute_many_cache_hit
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None

    @property
    def data_dictionary(self) -> "PsycopgSyncDataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for metadata queries
        """
        if self._data_dictionary is None:
            self._data_dictionary = PsycopgSyncDataDictionary()
        return self._data_dictionary

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute single SQL statement.

        Args:
            cursor: Database cursor
            statement: SQL statement to execute

        Returns:
            ExecutionResult with statement execution details
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )

        execute_with_optional_parameters(cursor, sql, prepared_parameters)

        if statement.returns_rows() or cursor.description is not None:
            fetched_data = cursor.fetchall()
            data = cast("list[Any] | None", fetched_data) or []
            description = cursor.description
            column_names = self._resolve_column_names(description)
            column_types = _resolve_column_types(description)
            row_format = resolve_row_format(data)

            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(data),
                is_select_result=True,
                row_format=row_format,
            )

        affected_rows = resolve_rowcount(cursor)
        return self.create_execution_result(cursor, rowcount_override=affected_rows)

    def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute SQL with multiple parameter sets.

        Args:
            cursor: Database cursor
            statement: SQL statement with parameter list

        Returns:
            ExecutionResult with batch execution details
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_many_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )

        if not prepared_parameters:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        cursor.executemany(sql, prepared_parameters)
        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)

        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute SQL script with multiple statements.

        Args:
            cursor: Database cursor
            statement: SQL statement containing multiple commands

        Returns:
            ExecutionResult with script execution details
        """
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)

        statement_count = len(statements)
        successful_count = 0
        runtime = self._observability
        has_observers = runtime is not None and runtime.has_statement_observers

        for idx, stmt in enumerate(statements):
            stmt_sql = escape_literal_percent(
                stmt,
                prepared_parameters,
                self.statement_config.parameter_validator,
                preserve_percent_escapes=source_uses_pyformat(
                    statement.raw_sql, self.statement_config.parameter_validator
                ),
            )
            stmt_started = perf_counter() if has_observers else 0.0
            self._pending_statement_profile = None
            execute_with_optional_parameters(cursor, stmt_sql, prepared_parameters)
            if has_observers:
                stmt_duration = perf_counter() - stmt_started
                stmt_profile: dict[str, Any] | None = self._pending_statement_profile
                self._pending_statement_profile = None
                self._emit_script_statement_event(
                    sql=stmt,
                    parameters=prepared_parameters,
                    operation="SCRIPT",
                    rows_affected=resolve_rowcount(cursor),
                    duration_s=stmt_duration,
                    started_at=stmt_started,
                    profile=stmt_profile,
                    script_ordinal=idx,
                    script_statement_count=statement_count,
                )
            successful_count += 1

        self._pending_statement_profile = None
        return self.create_execution_result(
            cursor, statement_count=statement_count, successful_statements=successful_count, is_script_result=True
        )

    def dispatch_special_handling(self, cursor: Any, statement: "SQL") -> "SQLResult | None":
        """Hook for PostgreSQL-specific special operations.

        Args:
            cursor: Psycopg cursor object
            statement: SQL statement to analyze

        Returns:
            SQLResult if special handling was applied, None otherwise
        """

        if not is_copy_operation(statement.operation_type):
            return None

        sql, _ = self._compiled_sql(statement, statement.statement_config)
        operation_type = statement.operation_type
        copy_data = statement.parameters
        if isinstance(copy_data, list) and len(copy_data) == 1:
            copy_data = copy_data[0]

        if is_copy_from_operation(operation_type):
            with cursor.copy(sql) as copy_ctx:
                if is_readable(copy_data):
                    chunk_size = 65536
                    while chunk := copy_data.read(chunk_size):
                        if isinstance(chunk, str):
                            chunk = chunk.encode("utf-8")
                        copy_ctx.write(chunk)
                else:
                    data_to_write = copy_data if isinstance(copy_data, (str, bytes)) else str(copy_data)
                    if isinstance(data_to_write, str):
                        data_to_write = data_to_write.encode("utf-8")
                    copy_ctx.write(data_to_write)

            rows_affected = max(cursor.rowcount, 0)

            return SQLResult(
                data=None,
                rows_affected=rows_affected,
                statement=statement,
                metadata={"copy_operation": "FROM_STDIN"},
                trusted_row_format=True,
            )

        if is_copy_to_operation(operation_type):
            output_data: list[str] = []
            with cursor.copy(sql) as copy_ctx:
                output_data.extend(
                    bytes(row).decode("utf-8") if isinstance(row, (bytes, bytearray, memoryview)) else str(row)
                    for row in copy_ctx
                )

            exported_data = "".join(output_data)

            return SQLResult(
                data=[{"copy_output": exported_data}],
                rows_affected=max(cursor.rowcount, 0),
                statement=statement,
                metadata={"copy_operation": "TO_STDOUT"},
                trusted_row_format=True,
            )

        cursor.execute(sql)
        rows_affected = max(cursor.rowcount, 0)

        return SQLResult(
            data=None,
            rows_affected=rows_affected,
            statement=statement,
            metadata={"copy_operation": "FILE"},
            trusted_row_format=True,
        )

    def begin(self) -> None:
        """Begin a database transaction on the current connection."""
        if getattr(getattr(self.connection, "info", None), "transaction_status", None) == TRANSACTION_STATUS_INERROR:
            self.connection.rollback()
        if self._connection_in_transaction():
            return
        restore_autocommit = False
        try:
            restore_autocommit = self.connection.autocommit
            if restore_autocommit:
                self.connection.autocommit = False
            if self._should_set_local_columnar():
                self.connection.execute("SET LOCAL google_columnar_engine.enable_columnar_scan = 'on'")
        except psycopg.Error as e:
            if restore_autocommit:
                with suppress(Exception):
                    self.connection.autocommit = True
            error = _transaction_error("begin transaction", e)
            raise error from e
        self._restore_autocommit = restore_autocommit
        self._transaction_active = True

    def commit(self) -> None:
        """Commit the current transaction on the current connection."""
        try:
            self.connection.commit()
        except psycopg.Error as e:
            error = _transaction_error("commit transaction", e)
            raise error from e
        self._transaction_active = False
        self._restore_original_autocommit()

    def rollback(self) -> None:
        """Rollback the current transaction on the current connection."""
        try:
            self.connection.rollback()
        except psycopg.Error as e:
            error = _transaction_error("rollback transaction", e)
            raise error from e
        self._transaction_active = False
        self._restore_original_autocommit()

    def set_migration_session_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        sql = PsycopgSQL('SET LOCAL search_path TO {}, "$user", public').format(pg_sql.Identifier(normalized_schema))
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(sql)

    def set_migration_non_transactional_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for non-transactional migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        sql = PsycopgSQL('SET search_path TO {}, "$user", public').format(pg_sql.Identifier(normalized_schema))
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(sql)

    def reset_migration_session_schema(self) -> None:
        """Reset the PostgreSQL search path after non-transactional migration SQL."""
        sql = "RESET search_path"
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(sql)

    def has_schema(self, schema: str) -> bool:
        """Return whether a PostgreSQL schema exists."""
        normalized_schema = normalize_identifier(schema, "postgres")
        with self.with_cursor(self.connection) as cursor:
            cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (normalized_schema,))
            return cursor.fetchone() is not None

    def with_cursor(self, connection: PsycopgSyncConnection) -> PsycopgSyncCursor:
        """Create context manager for PostgreSQL cursor."""
        return PsycopgSyncCursor(connection)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native psycopg row stream backed by a server-side named cursor."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )
        return SyncRowStream(
            PsycopgSyncStreamSource(
                self, sql, prepared_parameters, chunk_size, column_types_resolver=_resolve_column_types
            )
        )

    def current_wal_lsn(self) -> str:
        """Return the primary server's current write-ahead-log location."""
        row = None
        handler = self.handle_database_exceptions()
        with handler, self.with_cursor(self.connection) as cursor:
            cursor.execute("SELECT pg_current_wal_lsn()::text")
            row = cursor.fetchone()
        self._check_pending_exception(handler)
        value = next(iter(row.values())) if (type(row) is dict or isinstance(row, Mapping)) else row[0] if row else None
        if value is None:
            msg = "PostgreSQL returned no current WAL location"
            raise SQLSpecError(msg)
        return str(value)

    def has_replayed_wal_lsn(self, lsn: str) -> bool:
        """Check whether this server has replayed a bound WAL location."""
        if not isinstance(lsn, str) or not lsn.strip():
            msg = "WAL location must be a nonempty string"
            raise ImproperConfigurationError(msg)
        row = None
        handler = self.handle_database_exceptions()
        with handler, self.with_cursor(self.connection) as cursor:
            cursor.execute("SELECT COALESCE(pg_last_wal_replay_lsn() >= %s::pg_lsn, NOT pg_is_in_recovery())", (lsn,))
            row = cursor.fetchone()
        self._check_pending_exception(handler)
        value = next(iter(row.values())) if (type(row) is dict or isinstance(row, Mapping)) else row[0] if row else None
        return bool(value)

    def handle_database_exceptions(self) -> "PsycopgSyncExceptionHandler":
        """Handle database-specific exceptions and wrap them appropriately."""
        return PsycopgSyncExceptionHandler()

    def _prepare_records_for_arrow(
        self, records: "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]"
    ) -> "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]":
        return _psycopg_prepare_records_for_arrow(self, records)

    def _prepare_pipeline_operations(self, stack: "StatementStack") -> "list[PreparedStackOperation] | None":
        return _psycopg_prepare_pipeline_operations(self, stack)

    def execute_stack(self, stack: "StatementStack", *, continue_on_error: bool = False) -> "tuple[StackResult, ...]":
        """Execute a StatementStack using psycopg pipeline mode when supported."""

        if (
            not isinstance(stack, StatementStack)
            or not stack
            or self.stack_native_disabled
            or not pipeline_supported()
            or continue_on_error
        ):
            return super().execute_stack(stack, continue_on_error=continue_on_error)

        prepared_ops = self._prepare_pipeline_operations(stack)
        if prepared_ops is None:
            return super().execute_stack(stack, continue_on_error=continue_on_error)

        return self._execute_stack_pipeline(stack, prepared_ops)

    def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: Any,
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Execute a query and stream Arrow results to storage (sync)."""

        self._require_capability("arrow_export_enabled")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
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
        conflict_keys: "abc.Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "abc.Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "abc.Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into PostgreSQL using COPY."""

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
        if overwrite:
            truncate_sql = build_truncate_command(table)
            exc_handler = self.handle_database_exceptions()
            with self.with_cursor(self.connection) as cursor:
                self._run_with_exception_handler(exc_handler, cursor.execute, truncate_sql)
            self._check_pending_exception(exc_handler)
        columns, batch_iter = self._coerce_arrow_batches(source)
        first_batch = next((b for b in batch_iter if b.num_rows > 0), None)
        metrics: dict[str, int] = {"rows_processed": 0, "bytes_processed": 0}
        if first_batch is not None:
            use_binary = bool(self.driver_features.get("enable_pgcopy_binary", False))
            copy_sql = build_copy_from_command(table, columns, binary=use_binary)
            all_batches = chain((first_batch,), (b for b in batch_iter if b.num_rows > 0))
            exc_handler = self.handle_database_exceptions()
            self._run_with_exception_handler(
                exc_handler, self._copy_arrow_batches, copy_sql, all_batches, columns, metrics, use_binary
            )
            self._check_pending_exception(exc_handler)
        telemetry_payload = self._ingest_telemetry_from_batches(metrics["rows_processed"], metrics["bytes_processed"])
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def _copy_arrow_batches(
        self,
        copy_sql: "PsycopgComposed",
        batches: "abc.Iterable[ArrowRecordBatch]",
        columns: list[str],
        metrics: dict[str, int],
        use_binary: bool,
    ) -> None:
        with self.with_cursor(self.connection) as cursor, cursor.copy(copy_sql) as copy_ctx:
            if use_binary:
                for chunk in iter_pgcopy_binary_chunks(batches, columns=columns, metrics=metrics):
                    copy_ctx.write(chunk)
            else:
                for batch in batches:
                    metrics["rows_processed"] += int(batch.num_rows)
                    metrics["bytes_processed"] += int(batch.nbytes)
                    records = self._arrow_batch_to_rows(batch, columns)
                    if self._arrow_rows_need_preparation(batch):
                        records = cast(
                            "list[Any]", self.prepare_driver_parameters(records, self.statement_config, is_many=True)
                        )
                    for record in records:
                        copy_ctx.write_row(record)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect psycopg sync rows for the direct execution path."""
        data = cast("list[Any] | None", fetched) or []
        column_names = self._resolve_column_names(cursor.description)
        return data, column_names, len(data)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from psycopg cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        wire_sql = self._format_wire_sql(cached.compiled_sql)
        expected_percents = cached.parameter_profile.total_count if params else 0
        if wire_sql.count("%") != expected_percents:
            statement = self._build_cached_statement(
                sql, params, cached, params, params_are_simple=True, compiled_sql=wire_sql
            )
            return self._execute_cached_statement(statement)
        return super()._execute_cache_hit(sql, params, cached)

    def _execute_stack_pipeline(
        self, stack: "StatementStack", prepared_ops: "list[PreparedStackOperation]"
    ) -> "tuple[StackResult, ...]":
        results: list[StackResult] = []
        started_transaction = False

        with StackExecutionObserver(self, stack, continue_on_error=False, native_pipeline=True):
            try:
                if not self._connection_in_transaction():
                    self.begin()
                    started_transaction = True

                with ExitStack() as resource_stack:
                    pipeline = resource_stack.enter_context(self.connection.pipeline())
                    pending: list[PipelineCursorEntry] = []

                    for prepared in prepared_ops:
                        cursor = resource_stack.enter_context(self.with_cursor(self.connection))

                        try:
                            sql = prepared.sql
                            if prepared.parameters:
                                cursor.execute(sql, prepared.parameters)
                            else:
                                cursor.execute(sql)
                        except Exception as exc:
                            owner = _attribute_pipeline_failure(pending, prepared)
                            raise with_cause(_stack_operation_error(type(self).__name__, owner, exc), exc) from exc

                        pending.append(PipelineCursorEntry(prepared=prepared, cursor=cursor))

                    sync_error: Exception | None = None
                    try:
                        pipeline.sync()
                    except Exception as exc:
                        sync_error = exc

                    results = self._collect_pipeline_results(pending, sync_error)

                if started_transaction:
                    self.commit()
            except Exception:
                if started_transaction:
                    try:
                        self.rollback()
                    except Exception as rollback_error:  # pragma: no cover
                        logger.debug("Rollback after psycopg pipeline failure failed: %s", rollback_error)
                raise

        return tuple(results)

    def _collect_pipeline_results(
        self, pending: "list[PipelineCursorEntry]", sync_error: "Exception | None"
    ) -> "list[StackResult]":
        """Drain synced pipeline cursors, attributing any failure to its operation index."""
        results: list[StackResult] = []
        for entry in pending:
            statement = entry.prepared.statement
            cursor = entry.cursor
            if sync_error is not None and pipeline_operation_failed(cursor, statement):
                raise with_cause(
                    _stack_operation_error(type(self).__name__, entry.prepared, sync_error), sync_error
                ) from sync_error
            try:
                execution_result = build_pipeline_execution_result(
                    statement,
                    cursor,
                    column_name_resolver=self._resolve_column_names,
                    column_types_resolver=_resolve_column_types,
                )
            except Exception as exc:
                raise with_cause(_stack_operation_error(type(self).__name__, entry.prepared, exc), exc) from exc
            sql_result = self.build_statement_result(statement, execution_result)
            results.append(StackResult.from_sql_result(sql_result))

        if sync_error is not None:
            raise with_cause(_stack_pipeline_sync_error(type(self).__name__, sync_error), sync_error) from sync_error
        return results

    def _resolve_column_names(self, description: Any) -> list[str]:
        """Resolve psycopg column names for row materialization paths."""
        if not description:
            return []
        return [col.name for col in description]

    def _connection_in_transaction(self) -> bool:
        """Check if connection is in transaction."""
        info = getattr(self.connection, "info", None)
        status = getattr(info, "transaction_status", None)
        return self._transaction_active or status in OPEN_TRANSACTION_STATUSES

    def _restore_original_autocommit(self) -> None:
        """Restore autocommit after a completed SQLSpec-owned transaction."""
        if not self._restore_autocommit:
            return
        self._restore_autocommit = False
        try:
            self.connection.autocommit = True
        except psycopg.Error as e:
            error = _transaction_error("restore autocommit", e)
            raise error from e

    def _should_set_local_columnar(self) -> bool:
        """Return True when AlloyDB columnar GUC must be set transaction-locally."""
        if not self.driver_features.get("enable_alloydb_columnar"):
            return False
        return self.driver_features.get("pooler_mode") in {"transaction", "statement"}


@mypyc_attr(allow_interpreted_subclasses=True)
class PsycopgAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Async context manager for handling PostgreSQL psycopg database exceptions.

    Maps PostgreSQL SQLSTATE error codes to SQLSpec exceptions stored on
    ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, psycopg.Error):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class PsycopgAsyncDriver(AsyncDriverAdapterBase):
    """PostgreSQL psycopg asynchronous driver.

    Provides asynchronous database operations for PostgreSQL using psycopg3.
    Supports async SQL statement execution with parameter binding, async
    transaction management, async result processing with column metadata,
    parameter style conversion, PostgreSQL arrays and JSON handling, COPY
    operations for bulk data transfer, PostgreSQL-specific error handling,
    and async pub/sub support.
    """

    __slots__ = ("_data_dictionary", "_restore_autocommit", "_transaction_active")
    dialect: "DialectType | None" = "postgres"
    cache_hit_function: "ClassVar[Any]" = staticmethod(execute_cache_hit_async)

    def __init__(
        self,
        connection: "PsycopgAsyncConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: PsycopgAsyncDataDictionary | None = None
        self._restore_autocommit = False
        self._transaction_active = False
        if cache_hit_hooks_unchanged(type(self), PsycopgAsyncDriver):
            self._cache_hit_executor = execute_cache_hit_async
            self._raw_select_executor = execute_raw_select_hit_async
            self._execute_many_hit_executor = execute_many_cache_hit_async
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None

    @property
    def data_dictionary(self) -> "PsycopgAsyncDataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for metadata queries
        """
        if self._data_dictionary is None:
            self._data_dictionary = PsycopgAsyncDataDictionary()
        return self._data_dictionary

    async def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute single SQL statement (async).

        Args:
            cursor: Database cursor
            statement: SQL statement to execute

        Returns:
            ExecutionResult with statement execution details
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )

        await execute_with_optional_parameters_async(cursor, sql, prepared_parameters)

        if statement.returns_rows() or cursor.description is not None:
            fetched_data = await cursor.fetchall()
            data = cast("list[Any] | None", fetched_data) or []
            description = cursor.description
            column_names = self._resolve_column_names(description)
            column_types = _resolve_column_types(description)
            row_format = resolve_row_format(data)

            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(data),
                is_select_result=True,
                row_format=row_format,
            )

        affected_rows = resolve_rowcount(cursor)
        return self.create_execution_result(cursor, rowcount_override=affected_rows)

    async def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute SQL with multiple parameter sets (async).

        Args:
            cursor: Database cursor
            statement: SQL statement with parameter list

        Returns:
            ExecutionResult with batch execution details
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_many_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )

        if not prepared_parameters:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        await cursor.executemany(sql, prepared_parameters)
        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)

        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute SQL script with multiple statements (async).

        Args:
            cursor: Database cursor
            statement: SQL statement containing multiple commands

        Returns:
            ExecutionResult with script execution details
        """
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return await self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)

        statement_count = len(statements)
        successful_count = 0
        runtime = self._observability
        has_observers = runtime is not None and runtime.has_statement_observers

        for idx, stmt in enumerate(statements):
            stmt_sql = escape_literal_percent(
                stmt,
                prepared_parameters,
                self.statement_config.parameter_validator,
                preserve_percent_escapes=source_uses_pyformat(
                    statement.raw_sql, self.statement_config.parameter_validator
                ),
            )
            stmt_started = perf_counter() if has_observers else 0.0
            self._pending_statement_profile = None
            await execute_with_optional_parameters_async(cursor, stmt_sql, prepared_parameters)
            if has_observers:
                stmt_duration = perf_counter() - stmt_started
                stmt_profile: dict[str, Any] | None = self._pending_statement_profile
                self._pending_statement_profile = None
                self._emit_script_statement_event(
                    sql=stmt,
                    parameters=prepared_parameters,
                    operation="SCRIPT",
                    rows_affected=resolve_rowcount(cursor),
                    duration_s=stmt_duration,
                    started_at=stmt_started,
                    profile=stmt_profile,
                    script_ordinal=idx,
                    script_statement_count=statement_count,
                )
            successful_count += 1

        self._pending_statement_profile = None
        return self.create_execution_result(
            cursor, statement_count=statement_count, successful_statements=successful_count, is_script_result=True
        )

    async def dispatch_special_handling(self, cursor: Any, statement: "SQL") -> "SQLResult | None":
        """Hook for PostgreSQL-specific special operations.

        Args:
            cursor: Psycopg async cursor object
            statement: SQL statement to analyze

        Returns:
            SQLResult if special handling was applied, None otherwise
        """

        if not is_copy_operation(statement.operation_type):
            return None

        sql, _ = self._compiled_sql(statement, statement.statement_config)
        operation_type = statement.operation_type
        copy_data = statement.parameters
        if isinstance(copy_data, list) and len(copy_data) == 1:
            copy_data = copy_data[0]

        copy_error: BaseException | None = None
        if is_copy_from_operation(operation_type):
            copy_context = cursor.copy(sql)
            copy_ctx = await copy_context.__aenter__()
            try:
                if is_readable(copy_data):
                    chunk_size = 65536
                    while chunk := copy_data.read(chunk_size):
                        if isinstance(chunk, str):
                            chunk = chunk.encode("utf-8")
                        await copy_ctx.write(chunk)
                else:
                    data_to_write = copy_data if isinstance(copy_data, (str, bytes)) else str(copy_data)
                    if isinstance(data_to_write, str):
                        data_to_write = data_to_write.encode("utf-8")
                    await copy_ctx.write(data_to_write)
            except BaseException as exc:
                copy_error = exc
            await exit_async_context(copy_context, copy_error)

            rows_affected = max(cursor.rowcount, 0)

            return SQLResult(
                data=None,
                rows_affected=rows_affected,
                statement=statement,
                metadata={"copy_operation": "FROM_STDIN"},
                trusted_row_format=True,
            )

        if is_copy_to_operation(operation_type):
            output_data: list[str] = []
            copy_context = cursor.copy(sql)
            copy_ctx = await copy_context.__aenter__()
            try:
                output_data.extend([
                    bytes(row).decode("utf-8") if isinstance(row, (bytes, bytearray, memoryview)) else str(row)
                    async for row in copy_ctx
                ])
            except BaseException as exc:
                copy_error = exc
            await exit_async_context(copy_context, copy_error)

            exported_data = "".join(output_data)
            rows_affected = max(cursor.rowcount, 0)

            return SQLResult(
                data=[{"copy_output": exported_data}],
                rows_affected=rows_affected,
                statement=statement,
                metadata={"copy_operation": "TO_STDOUT"},
                trusted_row_format=True,
            )

        await cursor.execute(sql)
        rows_affected = max(cursor.rowcount, 0)

        return SQLResult(
            data=None,
            rows_affected=rows_affected,
            statement=statement,
            metadata={"copy_operation": "FILE"},
            trusted_row_format=True,
        )

    async def begin(self) -> None:
        """Begin a database transaction on the current connection."""
        if getattr(getattr(self.connection, "info", None), "transaction_status", None) == TRANSACTION_STATUS_INERROR:
            await self.connection.rollback()
        if self._connection_in_transaction():
            return
        restore_autocommit = False
        begin_error: psycopg.Error | None = None
        try:
            restore_autocommit = self.connection.autocommit
            if restore_autocommit:
                await self.connection.set_autocommit(False)
            if self._should_set_local_columnar():
                await self.connection.execute("SET LOCAL google_columnar_engine.enable_columnar_scan = 'on'")
        except psycopg.Error as e:
            begin_error = e
        if begin_error is not None:
            if restore_autocommit:
                with suppress(Exception):
                    await self.connection.set_autocommit(True)
            error = _transaction_error("begin transaction", begin_error)
            raise error from begin_error
        self._restore_autocommit = restore_autocommit
        self._transaction_active = True

    async def commit(self) -> None:
        """Commit the current transaction on the current connection."""
        try:
            await self.connection.commit()
        except psycopg.Error as e:
            error = _transaction_error("commit transaction", e)
            raise error from e
        self._transaction_active = False
        await self._restore_original_autocommit()

    async def rollback(self) -> None:
        """Rollback the current transaction on the current connection."""
        try:
            await self.connection.rollback()
        except psycopg.Error as e:
            error = _transaction_error("rollback transaction", e)
            raise error from e
        self._transaction_active = False
        await self._restore_original_autocommit()

    async def set_migration_session_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        sql = PsycopgSQL('SET LOCAL search_path TO {}, "$user", public').format(pg_sql.Identifier(normalized_schema))
        async with self.with_cursor(self.connection) as cursor:
            await cursor.execute(sql)

    async def set_migration_non_transactional_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for non-transactional migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        sql = PsycopgSQL('SET search_path TO {}, "$user", public').format(pg_sql.Identifier(normalized_schema))
        async with self.with_cursor(self.connection) as cursor:
            await cursor.execute(sql)

    async def reset_migration_session_schema(self) -> None:
        """Reset the PostgreSQL search path after non-transactional migration SQL."""
        sql = "RESET search_path"
        async with self.with_cursor(self.connection) as cursor:
            await cursor.execute(sql)

    async def has_schema(self, schema: str) -> bool:
        """Return whether a PostgreSQL schema exists."""
        normalized_schema = normalize_identifier(schema, "postgres")
        async with self.with_cursor(self.connection) as cursor:
            await cursor.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (normalized_schema,)
            )
            row = await cursor.fetchone()
            return row is not None

    def with_cursor(self, connection: "PsycopgAsyncConnection") -> "PsycopgAsyncCursor":
        """Create async context manager for PostgreSQL cursor."""
        return PsycopgAsyncCursor(connection)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native psycopg row stream backed by a server-side named cursor."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )
        return AsyncRowStream(
            PsycopgAsyncStreamSource(
                self, sql, prepared_parameters, chunk_size, column_types_resolver=_resolve_column_types
            )
        )

    async def current_wal_lsn(self) -> str:
        """Return the primary server's current write-ahead-log location."""
        row = None
        handler = self.handle_database_exceptions()
        async with handler, self.with_cursor(self.connection) as cursor:
            await cursor.execute("SELECT pg_current_wal_lsn()::text")
            row = await cursor.fetchone()
        self._check_pending_exception(handler)
        value = next(iter(row.values())) if (type(row) is dict or isinstance(row, Mapping)) else row[0] if row else None
        if value is None:
            msg = "PostgreSQL returned no current WAL location"
            raise SQLSpecError(msg)
        return str(value)

    async def has_replayed_wal_lsn(self, lsn: str) -> bool:
        """Check whether this server has replayed a bound WAL location."""
        if not isinstance(lsn, str) or not lsn.strip():
            msg = "WAL location must be a nonempty string"
            raise ImproperConfigurationError(msg)
        row = None
        handler = self.handle_database_exceptions()
        async with handler, self.with_cursor(self.connection) as cursor:
            await cursor.execute(
                "SELECT COALESCE(pg_last_wal_replay_lsn() >= %s::pg_lsn, NOT pg_is_in_recovery())", (lsn,)
            )
            row = await cursor.fetchone()
        self._check_pending_exception(handler)
        value = next(iter(row.values())) if (type(row) is dict or isinstance(row, Mapping)) else row[0] if row else None
        return bool(value)

    def handle_database_exceptions(self) -> "PsycopgAsyncExceptionHandler":
        """Handle database-specific exceptions and wrap them appropriately."""
        return PsycopgAsyncExceptionHandler()

    async def execute_stack(
        self, stack: "StatementStack", *, continue_on_error: bool = False
    ) -> "tuple[StackResult, ...]":
        """Execute a StatementStack using psycopg async pipeline when supported."""

        if (
            not isinstance(stack, StatementStack)
            or not stack
            or self.stack_native_disabled
            or not pipeline_supported()
            or continue_on_error
        ):
            return await super().execute_stack(stack, continue_on_error=continue_on_error)

        prepared_ops = self._prepare_pipeline_operations(stack)
        if prepared_ops is None:
            return await super().execute_stack(stack, continue_on_error=continue_on_error)

        return await self._execute_stack_pipeline(stack, prepared_ops)

    async def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: Any,
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Execute a query and stream Arrow data to storage asynchronously."""

        self._require_capability("arrow_export_enabled")
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=async_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    async def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "abc.Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "abc.Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "abc.Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into PostgreSQL asynchronously via COPY."""

        self._require_capability("arrow_import_enabled")
        if stage_table or conflict_keys or drop_indexes:
            return await self._execute_staged_load_async(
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
        if overwrite:
            truncate_sql = build_truncate_command(table)
            exc_handler = self.handle_database_exceptions()
            async with self.with_cursor(self.connection) as cursor:
                await self._run_with_exception_handler(exc_handler, cursor.execute, truncate_sql)
            self._check_pending_exception(exc_handler)
        columns, batch_iter = self._coerce_arrow_batches(source)
        first_batch = next((b for b in batch_iter if b.num_rows > 0), None)
        metrics: dict[str, int] = {"rows_processed": 0, "bytes_processed": 0}
        if first_batch is not None:
            use_binary = bool(self.driver_features.get("enable_pgcopy_binary", False))
            copy_sql = build_copy_from_command(table, columns, binary=use_binary)
            all_batches = chain((first_batch,), (b for b in batch_iter if b.num_rows > 0))
            exc_handler = self.handle_database_exceptions()
            await self._run_with_exception_handler(
                exc_handler, self._copy_arrow_batches, copy_sql, all_batches, columns, metrics, use_binary
            )
            self._check_pending_exception(exc_handler)
        telemetry_payload = self._ingest_telemetry_from_batches(metrics["rows_processed"], metrics["bytes_processed"])
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    async def _copy_arrow_batches(
        self,
        copy_sql: "PsycopgComposed",
        batches: "abc.Iterable[ArrowRecordBatch]",
        columns: list[str],
        metrics: dict[str, int],
        use_binary: bool,
    ) -> None:
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            copy_context = cursor.copy(copy_sql)
            copy_ctx = await copy_context.__aenter__()
            copy_error: BaseException | None = None
            try:
                if use_binary:
                    for chunk in iter_pgcopy_binary_chunks(batches, columns=columns, metrics=metrics):
                        await copy_ctx.write(chunk)
                else:
                    for batch in batches:
                        metrics["rows_processed"] += int(batch.num_rows)
                        metrics["bytes_processed"] += int(batch.nbytes)
                        records = self._arrow_batch_to_rows(batch, columns)
                        if self._arrow_rows_need_preparation(batch):
                            records = cast(
                                "list[Any]",
                                self.prepare_driver_parameters(records, self.statement_config, is_many=True),
                            )
                        for record in records:
                            await copy_ctx.write_row(record)
            except BaseException as exc:
                copy_error = exc
            await exit_async_context(copy_context, copy_error)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect psycopg async rows for the direct execution path."""
        data = cast("list[Any] | None", fetched) or []
        column_names = self._resolve_column_names(cursor.description)
        return data, column_names, len(data)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from psycopg cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    async def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        wire_sql = self._format_wire_sql(cached.compiled_sql)
        expected_percents = cached.parameter_profile.total_count if params else 0
        if wire_sql.count("%") != expected_percents:
            statement = self._build_cached_statement(
                sql, params, cached, params, params_are_simple=True, compiled_sql=wire_sql
            )
            return await self._execute_cached_statement(statement)
        return await super()._execute_cache_hit(sql, params, cached)

    def _prepare_records_for_arrow(
        self, records: "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]"
    ) -> "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]":
        return _psycopg_prepare_records_for_arrow(self, records)

    def _prepare_pipeline_operations(self, stack: "StatementStack") -> "list[PreparedStackOperation] | None":
        return _psycopg_prepare_pipeline_operations(self, stack)

    async def _execute_stack_pipeline(
        self, stack: "StatementStack", prepared_ops: "list[PreparedStackOperation]"
    ) -> "tuple[StackResult, ...]":
        results: list[StackResult] = []
        started_transaction = False

        with StackExecutionObserver(self, stack, continue_on_error=False, native_pipeline=True):
            pipeline_error: Exception | None = None
            try:
                if not self._connection_in_transaction():
                    await self.begin()
                    started_transaction = True

                resource_stack = AsyncExitStack()
                await resource_stack.__aenter__()
                resource_error: BaseException | None = None
                try:
                    pipeline = await resource_stack.enter_async_context(self.connection.pipeline())
                    pending: list[PipelineCursorEntry] = []

                    for prepared in prepared_ops:
                        cursor = await resource_stack.enter_async_context(self.with_cursor(self.connection))

                        try:
                            sql = prepared.sql
                            if prepared.parameters:
                                await cursor.execute(sql, prepared.parameters)
                            else:
                                await cursor.execute(sql)
                        except Exception as exc:
                            owner = _attribute_pipeline_failure(pending, prepared)
                            raise with_cause(_stack_operation_error(type(self).__name__, owner, exc), exc) from exc

                        pending.append(PipelineCursorEntry(prepared=prepared, cursor=cursor))

                    sync_error: Exception | None = None
                    try:
                        await pipeline.sync()
                    except Exception as exc:
                        sync_error = exc

                    results = await self._collect_pipeline_results(pending, sync_error)
                except BaseException as caught:
                    resource_error = caught
                await exit_async_context(resource_stack, resource_error)

                if started_transaction:
                    await self.commit()
            except Exception as exc:
                pipeline_error = exc
            if pipeline_error is not None:
                if started_transaction:
                    try:
                        await self.rollback()
                    except Exception as rollback_error:
                        logger.debug("Rollback after psycopg pipeline failure failed: %s", rollback_error)
                raise pipeline_error

        return tuple(results)

    async def _collect_pipeline_results(
        self, pending: "list[PipelineCursorEntry]", sync_error: "Exception | None"
    ) -> "list[StackResult]":
        """Drain synced pipeline cursors, attributing any failure to its operation index."""
        results: list[StackResult] = []
        for entry in pending:
            statement = entry.prepared.statement
            cursor = entry.cursor
            if sync_error is not None and pipeline_operation_failed(cursor, statement):
                raise with_cause(
                    _stack_operation_error(type(self).__name__, entry.prepared, sync_error), sync_error
                ) from sync_error
            try:
                execution_result = await build_async_pipeline_execution_result(
                    statement,
                    cursor,
                    column_name_resolver=self._resolve_column_names,
                    column_types_resolver=_resolve_column_types,
                )
            except Exception as exc:
                raise with_cause(_stack_operation_error(type(self).__name__, entry.prepared, exc), exc) from exc
            sql_result = self.build_statement_result(statement, execution_result)
            results.append(StackResult.from_sql_result(sql_result))

        if sync_error is not None:
            raise with_cause(_stack_pipeline_sync_error(type(self).__name__, sync_error), sync_error) from sync_error
        return results

    def _resolve_column_names(self, description: Any) -> list[str]:
        """Resolve psycopg column names for row materialization paths."""
        if not description:
            return []
        return [col.name for col in description]

    def _connection_in_transaction(self) -> bool:
        """Check if connection is in transaction."""
        info = getattr(self.connection, "info", None)
        status = getattr(info, "transaction_status", None)
        return self._transaction_active or status in OPEN_TRANSACTION_STATUSES

    async def _restore_original_autocommit(self) -> None:
        """Restore autocommit after a completed SQLSpec-owned transaction."""
        if not self._restore_autocommit:
            return
        self._restore_autocommit = False
        try:
            await self.connection.set_autocommit(True)
        except psycopg.Error as e:
            error = _transaction_error("restore autocommit", e)
            raise error from e

    def _should_set_local_columnar(self) -> bool:
        """Return True when AlloyDB columnar GUC must be set transaction-locally."""
        if not self.driver_features.get("enable_alloydb_columnar"):
            return False
        return self.driver_features.get("pooler_mode") in {"transaction", "statement"}


def _transaction_error(action: str, cause: "psycopg.Error") -> SQLSpecError:
    """Map a psycopg transaction-control failure, falling back to a generic error naming the action."""
    mapped = create_mapped_exception(cause)
    if type(mapped) is not SQLSpecError:
        mapped.__cause__ = cause
        return mapped
    msg = f"Failed to {action}: {cause}"
    return with_cause(SQLSpecError(msg), cause)


def _attribute_pipeline_failure(
    pending: "list[PipelineCursorEntry]", current: "PreparedStackOperation"
) -> "PreparedStackOperation":
    """Resolve which prepared operation owns an error raised while queueing pipeline commands.

    Cursor execute calls in pipeline mode only queue commands, so an exception
    raised there can belong to an earlier queued operation whose error result
    was processed while the current command was being sent. The first queued
    cursor that reports failure owns the error; when none does, the error is a
    client-side failure belonging to the current operation.
    """
    for entry in pending:
        if pipeline_operation_failed(entry.cursor, entry.prepared.statement):
            return entry.prepared
    return current


def _stack_operation_error(
    adapter: str, prepared: "PreparedStackOperation", cause: "Exception"
) -> "StackExecutionError":
    """Build a fail-fast StackExecutionError attributed to a specific pipeline operation."""
    mapped_cause = create_mapped_exception(cause) if isinstance(cause, psycopg.Error) else cause
    wrapped = StackExecutionError(
        prepared.operation_index,
        describe_stack_statement(prepared.operation.statement),
        mapped_cause,
        adapter=adapter,
        mode="fail-fast",
        native_pipeline=True,
    )
    wrapped.__cause__ = cause
    return wrapped


def _stack_pipeline_sync_error(adapter: str, cause: "Exception") -> "StackExecutionError":
    """Build a fail-fast StackExecutionError for an unattributed pipeline sync failure."""
    mapped_cause = create_mapped_exception(cause) if isinstance(cause, psycopg.Error) else cause
    wrapped = StackExecutionError(
        -1, "psycopg pipeline sync failed", mapped_cause, adapter=adapter, mode="fail-fast", native_pipeline=True
    )
    wrapped.__cause__ = cause
    return wrapped


register_driver_profile("psycopg", driver_profile)


_PSYCOPG_NUMERIC_OID: Final[int] = 1700
_DECIMAL_MAX_PRECISION: Final[int] = 76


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


def _resolve_column_types(description: Any) -> "dict[str, str] | None":
    """Map psycopg cursor column OIDs to neutral Arrow type tokens.

    Returns ``None`` when the cursor has no description or reports no
    recognizable OIDs, so callers can pass the result straight through
    without adding a code path for the empty case.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        if col.type_code == _PSYCOPG_NUMERIC_OID:
            column_types[col.name] = _numeric_token(col)
        else:
            token = _PSYCOPG_OID_TOKENS.get(col.type_code)
            if token is not None:
                column_types[col.name] = token
    return column_types or None
