"""pymssql SQL Server driver implementation."""

import contextlib
import sys
from collections.abc import Sized
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pymssql._typing import (
    PymssqlConnection,
    PymssqlCursor,
    PymssqlError,
    PymssqlRawCursor,
    PymssqlSessionContext,
)
from sqlspec.adapters.pymssql.core import (
    build_insert_statement,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    describe_tsql_column_types,
    driver_profile,
    execute_cache_hit,
    format_identifier,
    has_literal_percent,
    normalize_execute_parameters,
    prepare_execute_many_statement,
    prepare_execution_statement,
    quote_bracket_identifier,
    resolve_column_names,
    resolve_column_types,
    resolve_many_rowcount,
    resolve_rowcount,
)
from sqlspec.adapters.pymssql.data_dictionary import PymssqlSyncDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.result._base import create_arrow_result
from sqlspec.driver._common import (
    ExecutionResult,
    cache_hit_hooks_unchanged,
    validate_load_from_storage_kwargs,
    validate_savepoint_name,
)
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import SyncRowStream, rows_to_dicts
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import redact_connection_secrets
from sqlspec.utils.arrow_helpers import convert_dict_to_arrow_with_schema
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.pymssql._typing import PymssqlQueryParams as QueryParams
    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import ArrowResult, SQLResult
    from sqlspec.core.statement import SQL, Statement, StatementConfig
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import ArrowReturnFormat, StatementParameters

__all__ = ("PymssqlCursor", "PymssqlDriver", "PymssqlExceptionHandler", "PymssqlSessionContext")

logger: Final = get_logger("sqlspec.adapters.pymssql")


@mypyc_attr(allow_interpreted_subclasses=True)
class PymssqlExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling pymssql exceptions."""

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, PymssqlError):
            self.pending_exception = create_mapped_exception(cast("Exception", exc_val), logger=logger)
            return True
        return False


class PymssqlStreamSource:
    """Native pymssql chunk source backed by ``cursor.fetchmany()``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql", "column_types")

    def __init__(self, driver: "PymssqlDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: PymssqlCursor | None = None
        self._column_names: list[str] | None = None
        self.column_types: dict[str, str] | None = None

    def start(self) -> None:
        cursor_manager = self._driver.with_cursor(self._driver.connection)
        try:
            cursor = cursor_manager.__enter__()
            handler = self._driver.handle_database_exceptions()
            sql, exec_params = prepare_execution_statement(
                self._sql, self._parameters, self._driver.statement_config.parameter_validator
            )
            if sys.exc_info()[1] is None:
                with handler:
                    if exec_params is None:
                        cursor.execute(sql)
                    else:
                        cursor.execute(sql, exec_params)
            elif exec_params is None:
                self._driver._run_with_exception_handler(handler, cursor.execute, sql)
            else:
                self._driver._run_with_exception_handler(handler, cursor.execute, sql, exec_params)
            self._driver._check_pending_exception(handler)
            self.column_types = resolve_column_types(cursor.description or None)
        except BaseException:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)
            raise
        self._cursor_manager = cursor_manager

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        cursor_manager = self._cursor_manager
        if cursor_manager is None or cursor_manager.cursor is None:
            return []
        cursor = cursor_manager.cursor
        handler = self._driver.handle_database_exceptions()
        rows: Any = []
        if sys.exc_info()[1] is None:
            with handler:
                rows = cursor.fetchmany(self._chunk_size)
        else:
            rows = self._driver._run_with_exception_handler(handler, cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        column_names = self._column_names
        if column_names is None:
            column_names = resolve_column_names(cursor.description or None, self._driver._column_name_cache)
            self._column_names = column_names
        return rows_to_dicts(rows, column_names)

    def close(self, error: bool = False) -> None:
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class PymssqlDriver(SyncDriverAdapterBase):
    """SQL Server database driver using pymssql."""

    __slots__ = (
        "_column_name_cache",
        "_data_dictionary",
        "_explicit_transaction",
        "_migration_schema_restore",
        "_transaction_active",
    )
    dialect: "DialectType | None" = "tsql"

    def __init__(
        self,
        connection: "PymssqlConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: PymssqlSyncDataDictionary | None = None
        self._column_name_cache: dict[tuple[Any, ...], list[str]] = {}
        self._cache_hit_executor = execute_cache_hit if cache_hit_hooks_unchanged(type(self), PymssqlDriver) else None
        self._cache_hit_state = self._column_name_cache
        self._migration_schema_restore: tuple[str, str] | None = None
        self._transaction_active = False
        self._explicit_transaction = False

    @property
    def data_dictionary(self) -> "PymssqlSyncDataDictionary":
        if self._data_dictionary is None:
            self._data_dictionary = PymssqlSyncDataDictionary()
        return self._data_dictionary

    def dispatch_execute(self, cursor: "PymssqlRawCursor", statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        sql, exec_params = prepare_execution_statement(
            sql, prepared_parameters, self.statement_config.parameter_validator
        )
        if exec_params is None:
            cursor.execute(sql)
        else:
            cursor.execute(sql, exec_params)

        if statement.returns_rows():
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(fetched_data, description, self._column_name_cache)
            column_types = resolve_column_types(description)
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
                column_types=column_types,
            )

        return self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))

    def dispatch_execute_many(self, cursor: "PymssqlRawCursor", statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)

        sql, prepared_parameters = prepare_execute_many_statement(
            sql, prepared_parameters, self.statement_config.parameter_validator
        )
        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        cursor.executemany(sql, cast("Sequence[QueryParams]", prepared_parameters))

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def dispatch_execute_script(self, cursor: "PymssqlRawCursor", statement: "SQL") -> "ExecutionResult":
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, statement.statement_config, strip_trailing_semicolon=True)
        normalized_params = normalize_execute_parameters(prepared_parameters)

        successful_count = 0
        for stmt in statements:
            stmt_sql, stmt_params = prepare_execution_statement(
                stmt, normalized_params, self.statement_config.parameter_validator
            )
            if stmt_params is None:
                cursor.execute(stmt_sql)
            else:
                cursor.execute(stmt_sql, stmt_params)
            successful_count += 1
        return self.create_execution_result(
            cursor, statement_count=len(statements), successful_statements=successful_count, is_script_result=True
        )

    def begin(self) -> None:
        """Begin a transaction on the connection.

        A connection with autocommit disabled already holds an open transaction that
        ``commit()`` and ``rollback()`` end. An autocommit connection issues
        ``BEGIN TRANSACTION``, and the matching ``commit()`` or ``rollback()`` ends it
        with T-SQL because pymssql ignores those calls under autocommit.
        """
        if self._transaction_active:
            return
        try:
            explicit = bool(self.connection.autocommit_state)
            if explicit:
                with PymssqlCursor(self.connection) as cursor:
                    cursor.execute("BEGIN TRANSACTION")
            self._explicit_transaction = explicit
            self._transaction_active = True
        except PymssqlError as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to begin SQL Server transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc

    def commit(self) -> None:
        try:
            if self._explicit_transaction:
                with PymssqlCursor(self.connection) as cursor:
                    cursor.execute("IF @@TRANCOUNT > 0 COMMIT TRANSACTION")
            else:
                self.connection.commit()
            self._explicit_transaction = False
            self._transaction_active = False
        except PymssqlError as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to commit SQL Server transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc

    def rollback(self) -> None:
        try:
            if self._explicit_transaction:
                with PymssqlCursor(self.connection) as cursor:
                    cursor.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
            else:
                self.connection.rollback()
        except PymssqlError as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to rollback SQL Server transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        finally:
            self._explicit_transaction = False
            self._transaction_active = False

    def with_cursor(self, connection: "PymssqlConnection") -> "PymssqlCursor":
        return PymssqlCursor(connection)

    def handle_database_exceptions(self) -> "PymssqlExceptionHandler":
        return PymssqlExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native pymssql row stream backed by ``fetchmany()``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(PymssqlStreamSource(self, sql, prepared_parameters, chunk_size))

    def create_savepoint(self, name: str) -> None:
        self.execute_script(f"SAVE TRANSACTION {validate_savepoint_name(name)}")

    def release_savepoint(self, name: str) -> None:
        validate_savepoint_name(name)

    def rollback_to_savepoint(self, name: str) -> None:
        self.execute_script(f"ROLLBACK TRANSACTION {validate_savepoint_name(name)}")

    def set_migration_session_schema(self, schema: str) -> None:
        """Point the database user's default schema at the migration schema, remembering the prior one."""

        def _set_schema() -> None:
            with self.with_cursor(self.connection) as cursor:
                if self._migration_schema_restore is None:
                    cursor.execute("SELECT USER_NAME() AS user_name, SCHEMA_NAME() AS schema_name;")
                    row: Any = cursor.fetchone()
                    if row is not None:
                        user_name, current_schema = (
                            (row["user_name"], row["schema_name"]) if isinstance(row, dict) else (row[0], row[1])
                        )
                        resolved_schema = str(current_schema or "dbo")
                        cursor.execute(_alter_default_schema_sql(str(user_name), schema))
                        self._migration_schema_restore = (str(user_name), resolved_schema)
                else:
                    cursor.execute(_alter_default_schema_sql(self._migration_schema_restore[0], schema))

        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                _set_schema()
        else:
            self._run_with_exception_handler(exc_handler, _set_schema)
        self._check_pending_exception(exc_handler)

    def reset_migration_session_schema(self) -> None:
        """Restore the user's default schema captured by set_migration_session_schema and commit it."""
        if self._migration_schema_restore is None:
            return
        user_name, previous_schema = self._migration_schema_restore

        def _reset_schema() -> None:
            with self.with_cursor(self.connection) as cursor:
                cursor.execute(_alter_default_schema_sql(user_name, previous_schema))
            self.connection.commit()

        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                _reset_schema()
        else:
            self._run_with_exception_handler(exc_handler, _reset_schema)
        self._check_pending_exception(exc_handler)
        self._migration_schema_restore = None

    def has_schema(self, schema: str) -> bool:
        """Return whether the specified schema exists."""

        def _check_schema() -> bool:
            with self.with_cursor(self.connection) as cursor:
                cursor.execute("SELECT 1 FROM sys.schemas WHERE name = %s", (schema,))
                return cursor.fetchone() is not None

        result = False
        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                result = _check_schema()
        else:
            result = bool(self._run_with_exception_handler(exc_handler, _check_schema))
        self._check_pending_exception(exc_handler)
        return result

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
        """Execute a query and convert results to Arrow, disambiguating all-NULL columns.

        When ``arrow_schema`` is omitted and at least one returned column has an
        ambiguous ``pymssql`` ``BINARY`` or ``NUMBER`` type code with ``None`` in
        every row, queries ``sys.dm_exec_describe_first_result_set`` once to
        recover the declared SQL Server column types. Falls back to Arrow
        ``null`` whenever metadata lookup is unsupported (such as ``#temp``
        tables or multi-statement batches) so permissive concatenation still
        succeeds.
        """
        if native_only:
            return super().select_to_arrow(statement, native_only=True)

        result = self.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        data = result.get_data()
        column_types: dict[str, str] | None = result.get_metadata("column_types")
        if arrow_schema is None and data and column_types:
            ambiguous = [
                col_name
                for col_name, col_type in column_types.items()
                if col_type == "null" and all(row.get(col_name) is None for row in data)
            ]
            if ambiguous:
                config = statement_config or self.statement_config
                compiled_sql, prepared_parameters = self._compiled_sql(result.statement, config)
                try:
                    with self.with_cursor(self.connection) as cursor:
                        described = describe_tsql_column_types(
                            cursor, compiled_sql, prepared_parameters, config.parameter_validator
                        )
                except Exception:
                    described = {}
                updates = {
                    col_name: described[col_name]
                    for col_name in ambiguous
                    if col_name in described and described[col_name] != "null"
                }
                if updates:
                    column_types = {**column_types, **updates}
                    result.set_metadata("column_types", column_types)

        arrow_data = convert_dict_to_arrow_with_schema(
            data,
            return_format=return_format,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            column_types=column_types,
            column_names=result.column_names,
        )

        return create_arrow_result(
            statement=result.statement,
            data=arrow_data,
            rows_affected=result.rows_affected,
            last_inserted_id=result.last_inserted_id,
            execution_time=result.execution_time,
            metadata=result.metadata,
        )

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
        """Execute a query and write the Arrow result to storage."""
        self._require_capability("arrow_export_enabled")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=pipeline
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
        stage_table: "bool | str | None" = False,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = True,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into the target table via executemany."""
        self._require_capability("arrow_import_enabled")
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
        if overwrite:
            statement = f"DELETE FROM {format_identifier(table)}"
            exc_handler = self.handle_database_exceptions()
            with self.with_cursor(self.connection) as cursor:
                if sys.exc_info()[1] is None:
                    with exc_handler:
                        cursor.execute(statement)
                else:
                    self._run_with_exception_handler(exc_handler, cursor.execute, statement)
            self._check_pending_exception(exc_handler)

        columns, records = self._arrow_table_to_rows(arrow_table)
        if records:
            needs_preparation = self._arrow_rows_need_preparation(arrow_table)
            prepared_records = (
                self.prepare_driver_parameters(records, self.statement_config, is_many=True)
                if needs_preparation
                else records
            )
            insert_sql, normalized_records = prepare_execute_many_statement(
                build_insert_statement(table, columns), prepared_records, self.statement_config.parameter_validator
            )
            exc_handler = self.handle_database_exceptions()
            with self.with_cursor(self.connection) as cursor:
                if sys.exc_info()[1] is None:
                    with exc_handler:
                        cursor.executemany(insert_sql, cast("Sequence[QueryParams]", normalized_records))
                else:
                    self._run_with_exception_handler(
                        exc_handler, cursor.executemany, insert_sql, cast("Sequence[QueryParams]", normalized_records)
                    )
            self._check_pending_exception(exc_handler)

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
        """Load staged artifacts from storage into the target SQL Server table."""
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

    def collect_rows(self, cursor: "PymssqlRawCursor", fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        rows, column_names, _row_format = collect_rows(fetched, cursor.description or None, self._column_name_cache)
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: "PymssqlRawCursor") -> int:
        return resolve_rowcount(cursor)

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return ``None`` without reading ``cursor.lastrowid``.

        ``pymssql.Cursor.lastrowid`` delegates to
        ``_mssql.MSSQLConnection.identity``, which executes a live
        ``SELECT SCOPE_IDENTITY()`` query on every access. That query is an
        extra server round-trip on SQL Server (and unsupported on SAP ASE /
        Sybase), so returning ``None`` avoids doubling DML latency and stays
        aligned with ``dispatch_execute`` and compiled cache hits.

        Args:
            cursor: Unused ``pymssql`` cursor with optional ``lastrowid`` metadata.

        Returns:
            Always ``None``.
        """
        _ = cursor
        return None

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        normalized_params = normalize_execute_parameters(params) if isinstance(params, list) else params
        wire_sql = self._format_wire_sql(cached.compiled_sql)
        if not normalized_params or has_literal_percent(
            wire_sql, normalized_params, self.statement_config.parameter_validator
        ):
            statement = self._build_cached_statement(
                sql, normalized_params, cached, normalized_params or None, params_are_simple=True, compiled_sql=wire_sql
            )
            return self._execute_cached_statement(statement)
        return super()._execute_cache_hit(sql, normalized_params, cached)

    def _connection_in_transaction(self) -> bool:
        """Return whether a transaction opened by this driver remains active."""
        return self._transaction_active


def _alter_default_schema_sql(user_name: str, schema: str) -> str:
    return f"ALTER USER {quote_bracket_identifier(user_name)} WITH DEFAULT_SCHEMA = {quote_bracket_identifier(schema)};"


register_driver_profile("pymssql", driver_profile)
