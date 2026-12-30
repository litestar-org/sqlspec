"""Pure-Python PostgreSQL pg8000 driver implementation."""

import io
import re
from collections.abc import Mapping, Sized
from contextlib import suppress
from time import perf_counter
from typing import TYPE_CHECKING, Any, ClassVar, Final, NoReturn

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import PG8000_DRIVER_ERRORS, Pg8000Cursor, Pg8000SessionContext
from sqlspec.adapters.pg8000.core import (
    Pg8000StreamSource,
    _coerce_many_parameters_with_casts,  # pyright: ignore[reportPrivateUsage]
    _coerce_parameters_with_casts,  # pyright: ignore[reportPrivateUsage]
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    escape_literal_percent,
    execute_cache_hit,
    execute_with_optional_parameters,
    resolve_many_rowcount,
    resolve_rowcount,
    source_uses_pyformat,
)
from sqlspec.adapters.pg8000.data_dictionary import Pg8000DataDictionary
from sqlspec.adapters.pg8000.type_converter import resolve_column_types
from sqlspec.core.cache import get_cache_config
from sqlspec.core.compiler import is_copy_from_operation, is_copy_operation, is_copy_to_operation
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.result._base import SQLResult
from sqlspec.driver._common import cache_hit_hooks_unchanged
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import SyncRowStream
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError, redact_connection_secrets
from sqlspec.typing import Empty
from sqlspec.utils.serializers._json import to_json
from sqlspec.utils.text import normalize_identifier, quote_identifier
from sqlspec.utils.type_guards import is_readable, resolve_row_format

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.pg8000._typing import Pg8000Connection
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry

__all__ = ("Pg8000Cursor", "Pg8000Driver", "Pg8000ExceptionHandler", "Pg8000SessionContext")

_COPY_FROM_STDIN_RE: Final[re.Pattern[str]] = re.compile(r"\bFROM\s+STDIN\b", re.IGNORECASE)
_COPY_TO_STDOUT_RE: Final[re.Pattern[str]] = re.compile(r"\bTO\s+STDOUT\b", re.IGNORECASE)


@mypyc_attr(allow_interpreted_subclasses=True)
class Pg8000ExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling PostgreSQL pg8000 database exceptions.

    Maps PostgreSQL SQLSTATE error codes and transport errors to SQLSpec
    exceptions stored on ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, PG8000_DRIVER_ERRORS):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class Pg8000Driver(SyncDriverAdapterBase):
    """Pure-Python PostgreSQL synchronous driver using pg8000.

    Provides synchronous database operations for PostgreSQL via ``pg8000.dbapi``
    supporting single, batch, and script execution, lazy-begin transactions and
    savepoints, ``COPY`` streaming, chunked row streaming, Arrow export, and
    PostgreSQL migration schema hooks.
    """

    __slots__ = ("_data_dictionary", "_restore_autocommit", "_transaction_active")
    dialect: "DialectType | None" = "postgres"
    cache_hit_function: "ClassVar[Any]" = staticmethod(execute_cache_hit)

    def __init__(
        self,
        connection: "Pg8000Connection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: Pg8000DataDictionary | None = None
        self._restore_autocommit = False
        self._transaction_active = False
        self._cache_hit_executor = execute_cache_hit if cache_hit_hooks_unchanged(type(self), Pg8000Driver) else None

    @property
    def data_dictionary(self) -> "Pg8000DataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for PostgreSQL metadata queries.
        """
        if self._data_dictionary is None:
            self._data_dictionary = Pg8000DataDictionary()
        return self._data_dictionary

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a single SQL statement.

        Args:
            cursor: pg8000 database cursor.
            statement: SQL statement to execute.

        Returns:
            ExecutionResult containing rows or affected row count.
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                self.statement_config.parameter_config.json_serializer or to_json,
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
            description = cursor.description
            if description:
                data, column_names = collect_rows(fetched_data, description)
            else:
                data = [tuple(row) if type(row) is list else row for row in fetched_data] if fetched_data else []
                column_names = []
            column_types = resolve_column_types(description)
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
        """Execute a SQL statement with multiple parameter sets.

        Args:
            cursor: pg8000 database cursor.
            statement: SQL statement with batch parameters.

        Returns:
            ExecutionResult with batch execution details.
        """
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_many_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                self.statement_config.parameter_config.json_serializer or to_json,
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
        """Execute a SQL script containing multiple statements.

        Args:
            cursor: pg8000 database cursor.
            statement: SQL script statement.

        Returns:
            ExecutionResult with script execution statistics.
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
        validator = self.statement_config.parameter_validator
        preserve_percent_escapes = source_uses_pyformat(statement.raw_sql, validator)

        for idx, stmt in enumerate(statements):
            stmt_sql = escape_literal_percent(
                stmt, prepared_parameters, validator, preserve_percent_escapes=preserve_percent_escapes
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
        """Handle PostgreSQL ``COPY`` operations via pg8000 stream arguments.

        Args:
            cursor: pg8000 database cursor.
            statement: SQL statement to inspect.

        Returns:
            SQLResult if ``COPY`` handling ran, otherwise ``None``.
        """
        if not is_copy_operation(statement.operation_type):
            return None

        sql, _ = self._compiled_sql(statement, statement.statement_config)
        operation_type = statement.operation_type
        copy_data = statement.parameters
        if isinstance(copy_data, (list, tuple)) and len(copy_data) == 1:
            copy_data = copy_data[0]

        if is_copy_from_operation(operation_type) and _COPY_FROM_STDIN_RE.search(sql) is not None:
            validator = self.statement_config.parameter_validator
            sql = escape_literal_percent(
                sql,
                None,
                validator,
                preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, validator),
                force=True,
            )
            if is_readable(copy_data):
                cursor.execute(sql, stream=copy_data)
            else:
                if copy_data is None or (isinstance(copy_data, (list, tuple)) and not copy_data):
                    payload = b""
                elif isinstance(copy_data, bytes):
                    payload = copy_data
                elif isinstance(copy_data, (bytearray, memoryview)):
                    payload = bytes(copy_data)
                elif isinstance(copy_data, str):
                    payload = copy_data.encode("utf-8")
                else:
                    payload = str(copy_data).encode("utf-8")
                with io.BytesIO(payload) as stream_buffer:
                    cursor.execute(sql, stream=stream_buffer)

            return SQLResult(
                data=None,
                rows_affected=max(resolve_rowcount(cursor), 0),
                statement=statement,
                metadata={"copy_operation": "FROM_STDIN"},
                trusted_row_format=True,
            )

        if is_copy_to_operation(operation_type) and _COPY_TO_STDOUT_RE.search(sql) is not None:
            validator = self.statement_config.parameter_validator
            sql = escape_literal_percent(
                sql,
                None,
                validator,
                preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, validator),
                force=True,
            )
            with io.BytesIO() as output_buffer:
                cursor.execute(sql, stream=output_buffer)
                exported_data = output_buffer.getvalue().decode("utf-8")

            return SQLResult(
                data=[{"copy_output": exported_data}],
                rows_affected=max(resolve_rowcount(cursor), 0),
                statement=statement,
                metadata={"copy_operation": "TO_STDOUT"},
                trusted_row_format=True,
            )

        cursor.execute(sql)
        return SQLResult(
            data=None,
            rows_affected=max(resolve_rowcount(cursor), 0),
            statement=statement,
            metadata={"copy_operation": "FILE"},
            trusted_row_format=True,
        )

    def begin(self) -> None:
        """Begin a database transaction on the current connection."""
        if getattr(self.connection, "_transaction_status", None) == b"E":
            self.rollback()
        if self._connection_in_transaction():
            return
        restore_autocommit = False
        try:
            restore_autocommit = bool(getattr(self.connection, "autocommit", False))
            if restore_autocommit:
                self.connection.autocommit = False
            self._execute_transaction_control("BEGIN")
            if self._should_set_local_columnar():
                self._execute_transaction_control("SET LOCAL google_columnar_engine.enable_columnar_scan = 'on'")
        except PG8000_DRIVER_ERRORS as e:
            if getattr(self.connection, "_in_transaction", False):
                with suppress(Exception):
                    self.connection.rollback()
            if restore_autocommit:
                with suppress(Exception):
                    self.connection.autocommit = True
            _raise_driver_error(e, "begin transaction")
        self._restore_autocommit = restore_autocommit
        self._transaction_active = True

    def commit(self) -> None:
        """Commit the current transaction on the current connection."""
        try:
            self.connection.commit()
        except PG8000_DRIVER_ERRORS as e:
            _raise_driver_error(e, "commit transaction")
        self._transaction_active = False
        self._restore_original_autocommit()

    def rollback(self) -> None:
        """Roll back the current transaction on the current connection."""
        try:
            self.connection.rollback()
        except PG8000_DRIVER_ERRORS as e:
            _raise_driver_error(e, "rollback transaction")
        self._transaction_active = False
        self._restore_original_autocommit()

    def set_migration_session_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for transactional migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        quoted_schema = quote_identifier(normalized_schema)
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(f'SET LOCAL search_path TO {quoted_schema}, "$user", public')

    def set_migration_non_transactional_schema(self, schema: str) -> None:
        """Set the PostgreSQL search path for non-transactional migration SQL."""
        normalized_schema = normalize_identifier(schema, "postgres")
        quoted_schema = quote_identifier(normalized_schema)
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(f'SET search_path TO {quoted_schema}, "$user", public')

    def reset_migration_session_schema(self) -> None:
        """Reset the PostgreSQL search path after non-transactional migration SQL."""
        with self.with_cursor(self.connection) as cursor:
            cursor.execute("RESET search_path")

    def has_schema(self, schema: str) -> bool:
        """Return whether a PostgreSQL schema exists."""
        normalized_schema = normalize_identifier(schema, "postgres")
        with self.with_cursor(self.connection) as cursor:
            cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (normalized_schema,))
            return cursor.fetchone() is not None

    def with_cursor(self, connection: "Pg8000Connection") -> "Pg8000Cursor":
        """Create a context manager for a pg8000 cursor."""
        return Pg8000Cursor(connection)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a chunked pg8000 row stream for row-returning statements."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        processed = statement.get_processed_state()
        if processed is not Empty and processed.parameter_casts and prepared_parameters:
            prepared_parameters = _coerce_parameters_with_casts(
                prepared_parameters,
                processed.parameter_casts,
                self.statement_config.parameter_config.json_serializer or to_json,
                named_parameters=processed.parameter_profile.named_parameters,
            )
        sql = escape_literal_percent(
            sql,
            prepared_parameters,
            self.statement_config.parameter_validator,
            preserve_percent_escapes=source_uses_pyformat(statement.raw_sql, self.statement_config.parameter_validator),
        )
        return SyncRowStream(
            Pg8000StreamSource(self, sql, prepared_parameters, chunk_size, column_types_resolver=resolve_column_types)
        )

    def current_wal_lsn(self) -> str:
        """Return the primary server's current write-ahead-log location."""
        handler = self.handle_database_exceptions()
        row = self._run_with_exception_handler(handler, self._fetch_single_row, "SELECT pg_current_wal_lsn()::text")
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
        handler = self.handle_database_exceptions()
        row = self._run_with_exception_handler(
            handler,
            self._fetch_single_row,
            "SELECT COALESCE(pg_last_wal_replay_lsn() >= %s::pg_lsn, NOT pg_is_in_recovery())",
            (lsn,),
        )
        self._check_pending_exception(handler)
        value = next(iter(row.values())) if (type(row) is dict or isinstance(row, Mapping)) else row[0] if row else None
        return bool(value)

    def handle_database_exceptions(self) -> "Pg8000ExceptionHandler":
        """Create a context manager that maps pg8000 exceptions."""
        return Pg8000ExceptionHandler()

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
        """Execute a query and stream Arrow results to storage."""
        self._require_capability("arrow_export_enabled")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=sync_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect pg8000 rows for the direct execution path."""
        description = cursor.description
        if description:
            data, column_names = collect_rows(fetched, description)
        else:
            data = [tuple(row) if type(row) is list else row for row in fetched] if fetched else []
            column_names = []
        return data, column_names, len(data)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from a pg8000 cursor for the direct execution path."""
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

    def _connection_in_transaction(self) -> bool:
        return self._transaction_active or bool(getattr(self.connection, "_in_transaction", False))

    def _restore_original_autocommit(self) -> None:
        if not self._restore_autocommit:
            return
        self._restore_autocommit = False
        try:
            self.connection.autocommit = True
        except PG8000_DRIVER_ERRORS as e:
            _raise_driver_error(e, "restore autocommit")

    def _should_set_local_columnar(self) -> bool:
        if not self.driver_features.get("enable_alloydb_columnar"):
            return False
        return self.driver_features.get("pooler_mode") in {"transaction", "statement"}

    def _execute_transaction_control(self, sql: str) -> None:
        if hasattr(self.connection, "execute_simple"):
            self.connection.execute_simple(sql)
            return
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(sql)

    def _fetch_single_row(self, sql: str, params: "tuple[Any, ...] | None" = None) -> Any:
        with self.with_cursor(self.connection) as cursor:
            execute_with_optional_parameters(cursor, sql, params)
            return cursor.fetchone()


def _raise_driver_error(exc: BaseException, action: str) -> NoReturn:
    mapped = create_mapped_exception(exc)
    if type(mapped) is not SQLSpecError:
        raise mapped from exc
    msg = f"Failed to {action}: {redact_connection_secrets(str(exc))}"
    error = SQLSpecError(msg)
    error.__cause__ = exc
    raise error from exc


register_driver_profile("pg8000", driver_profile)
