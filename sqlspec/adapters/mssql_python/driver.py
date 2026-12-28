"""mssql-python sync driver."""

import contextlib
import sys
from collections.abc import Sized
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.mssql_python._typing import (
    MssqlPythonConnection,
    MssqlPythonCursor,
    MssqlPythonError,
    MssqlPythonRawCursor,
)
from sqlspec.adapters.mssql_python.core import (
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    execute_cache_hit,
    format_identifier,
    materialize_tuple_rows,
    quote_bracket_identifier,
    resolve_column_names,
    resolve_many_rowcount,
    resolve_rowcount,
    validate_bulk_identifier,
)
from sqlspec.adapters.mssql_python.data_dictionary import MssqlPythonSyncDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.result._base import build_arrow_result_from_reader, build_arrow_result_from_table
from sqlspec.driver._common import cache_hit_hooks_unchanged, validate_savepoint_name
from sqlspec.driver._exception_handler import BaseSyncExceptionHandler
from sqlspec.driver._stream import SyncRowStream, rows_to_dicts
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.arrow_helpers import arrow_reader_with_deferred_close
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import ensure_pyarrow, import_optional

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import ArrowResult, SQLResult
    from sqlspec.core.statement import SQL, Statement, StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import ArrowRecordBatchReader, ArrowReturnFormat, StatementParameters


__all__ = ("MssqlPythonBulkCopyResult", "MssqlPythonDriver", "MssqlPythonExceptionHandler")

logger: Final = get_logger("sqlspec.adapters.mssql_python")
_BULK_MAPPING_PAIR_LEN: Final = 2


class MssqlPythonBulkCopyResult(TypedDict):
    """BulkCopy statistics returned by mssql-python."""

    rows_copied: int
    """Total number of rows inserted via TDS ``bcp`` bulk copy."""
    batch_count: NotRequired[int]
    """Number of bulk-copy batches committed during the transfer."""
    elapsed_time: NotRequired[float]
    """Wall-clock bulk-copy execution time in seconds."""


@mypyc_attr(allow_interpreted_subclasses=True)
class MssqlPythonExceptionHandler(BaseSyncExceptionHandler):
    """Sync context manager handling mssql-python exceptions."""

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, MssqlPythonError):
            self.pending_exception = create_mapped_exception(cast("Exception", exc_val), logger=logger)
            return True
        return False


class MssqlPythonStreamSource:
    """Native mssql-python chunk source backed by ``cursor.fetchmany()``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql")

    def __init__(self, driver: "MssqlPythonDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: MssqlPythonCursor | None = None
        self._column_names: list[str] | None = None

    def start(self) -> None:
        cursor_manager = self._driver.with_cursor(self._driver.connection)
        try:
            cursor = cursor_manager.__enter__()
            handler = self._driver.handle_database_exceptions()
            if sys.exc_info()[1] is None:
                with handler:
                    _execute_cursor(cursor, self._sql, self._parameters)
            else:
                self._driver._run_with_exception_handler(handler, _execute_cursor, cursor, self._sql, self._parameters)
            self._driver._check_pending_exception(handler)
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
            column_names = resolve_column_names(cursor.description, self._driver._column_name_cache)
            self._column_names = column_names
        return rows_to_dicts(rows, column_names)

    def close(self, error: bool = False) -> None:
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class MssqlPythonDriver(SyncDriverAdapterBase):
    """mssql-python sync driver."""

    __slots__ = (
        "_column_name_cache",
        "_data_dictionary",
        "_implicit_tx_box",
        "_migration_schema_restore",
        "_restore_autocommit",
        "_transaction_active",
    )
    dialect: "DialectType | None" = "tsql"
    native_arrow_export: ClassVar[bool] = True

    def __init__(
        self,
        connection: "MssqlPythonConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )
        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: MssqlPythonSyncDataDictionary | None = None
        self._column_name_cache: dict[tuple[str, ...], list[str]] = {}
        self._implicit_tx_box: list[bool] = [False]
        self._cache_hit_executor = (
            execute_cache_hit if cache_hit_hooks_unchanged(type(self), MssqlPythonDriver) else None
        )
        self._cache_hit_state = (self._column_name_cache, self._implicit_tx_box)
        self._migration_schema_restore: tuple[str, str] | None = None
        self._restore_autocommit = False
        self._transaction_active = False

    @property
    def data_dictionary(self) -> "MssqlPythonSyncDataDictionary":
        if self._data_dictionary is None:
            self._data_dictionary = MssqlPythonSyncDataDictionary()
        return self._data_dictionary

    @property
    def _implicit_transaction(self) -> bool:
        return self._implicit_tx_box[0]

    @_implicit_transaction.setter
    def _implicit_transaction(self, value: bool) -> None:
        self._implicit_tx_box[0] = value

    def dispatch_execute(self, cursor: "MssqlPythonRawCursor", statement: "SQL") -> "ExecutionResult":
        if not self._transaction_active and not bool(getattr(self.connection, "autocommit", True)):
            self._implicit_transaction = True
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        _execute_cursor(cursor, sql, prepared_parameters)

        if cursor.description is not None:
            fetched, column_names, row_format = collect_rows(
                cursor.fetchall(), cursor.description, self._column_name_cache
            )
            return self.create_execution_result(
                cursor,
                selected_data=fetched,
                column_names=column_names,
                data_row_count=len(fetched),
                is_select_result=True,
                row_format=row_format,
            )

        return self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))

    def dispatch_execute_many(self, cursor: "MssqlPythonRawCursor", statement: "SQL") -> "ExecutionResult":
        if not self._transaction_active and not bool(getattr(self.connection, "autocommit", True)):
            self._implicit_transaction = True
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        cursor.executemany(sql, cast("Any", prepared_parameters))
        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def collect_rows(self, cursor: "MssqlPythonRawCursor", fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        column_names = resolve_column_names(cursor.description, self._column_name_cache)
        rows = materialize_tuple_rows(fetched)
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: "MssqlPythonRawCursor") -> int:
        return resolve_rowcount(cursor)

    def begin(self) -> None:
        if self._transaction_active:
            return
        try:
            restore_autocommit = bool(self.connection.autocommit)
            if restore_autocommit:
                self.connection.autocommit = False
        except MssqlPythonError as exc:
            mapped = create_mapped_exception(exc)
            msg = f"Failed to begin transaction: {mapped}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._restore_autocommit = restore_autocommit
        self._transaction_active = True

    def commit(self) -> None:
        try:
            self.connection.commit()
        except MssqlPythonError as exc:
            mapped = create_mapped_exception(exc)
            msg = f"Failed to commit transaction: {mapped}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._transaction_active = False
        self._implicit_transaction = False
        self._restore_connection_autocommit()

    def rollback(self) -> None:
        try:
            self.connection.rollback()
        except MssqlPythonError as exc:
            mapped = create_mapped_exception(exc)
            msg = f"Failed to rollback transaction: {mapped}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        finally:
            self._transaction_active = False
            self._implicit_transaction = False
            self._restore_connection_autocommit()

    def with_cursor(self, connection: "MssqlPythonConnection") -> "MssqlPythonCursor":
        return MssqlPythonCursor(connection)

    def handle_database_exceptions(self) -> "MssqlPythonExceptionHandler":
        return MssqlPythonExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native mssql-python row stream backed by ``fetchmany()``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(MssqlPythonStreamSource(self, sql, prepared_parameters, chunk_size))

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
                    _execute_cursor(cursor, "SELECT USER_NAME() AS user_name, SCHEMA_NAME() AS schema_name;", None)
                    row: Any = cursor.fetchone()
                    if row is None:
                        return
                    user_name, current_schema = (
                        (row["user_name"], row["schema_name"]) if isinstance(row, dict) else (row[0], row[1])
                    )
                    resolved_schema = str(current_schema or "dbo")
                    _execute_cursor(cursor, _alter_default_schema_sql(str(user_name), schema), None)
                    self._migration_schema_restore = (str(user_name), resolved_schema)
                else:
                    _execute_cursor(cursor, _alter_default_schema_sql(self._migration_schema_restore[0], schema), None)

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
                _execute_cursor(cursor, _alter_default_schema_sql(user_name, previous_schema), None)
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
                _execute_cursor(cursor, "SELECT 1 FROM sys.schemas WHERE name = ?", (schema,))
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
        """Execute a query and return native mssql-python Arrow results."""
        ensure_pyarrow()
        config = statement_config or self.statement_config
        prepared_statement = self.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
        prepared_statement.compile()
        sql, prepared_parameters = self._compiled_sql(prepared_statement, config)
        arrow_kwargs: dict[str, int] = {"batch_size": batch_size} if batch_size is not None else {}
        table: Any | None = None

        if return_format == "reader":
            cursor_manager = self.with_cursor(self.connection)
            cursor = None
            reader: object | None = None
            exc_handler = self.handle_database_exceptions()

            def _open_reader() -> None:
                nonlocal cursor, reader, table
                cursor = cursor_manager.__enter__()
                try:
                    _execute_cursor(cursor, sql, prepared_parameters)
                    reader = _cursor_arrow_reader(cursor, arrow_kwargs)
                    if reader is None:
                        table = cursor.arrow(**arrow_kwargs)
                        cursor_manager.__exit__(None, None, None)
                        cursor = None
                except BaseException:
                    cursor_manager.__exit__(None, None, None)
                    cursor = None
                    raise

            if sys.exc_info()[1] is None:
                with exc_handler:
                    _open_reader()
            else:
                self._run_with_exception_handler(exc_handler, _open_reader)
            self._check_pending_exception(exc_handler)
            if table is not None:
                return build_arrow_result_from_table(
                    prepared_statement,
                    table,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
            if cursor is None or reader is None:
                if cursor is not None:
                    cursor_manager.__exit__(None, None, None)
                msg = "mssql-python did not return an Arrow reader."
                raise SQLSpecError(msg)
            try:
                return build_arrow_result_from_reader(
                    prepared_statement,
                    arrow_reader_with_deferred_close(reader, cursor.close),
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
            except BaseException:
                cursor_manager.__exit__(None, None, None)
                raise

        def _fetch_arrow() -> "ArrowResult":
            with self.with_cursor(self.connection) as cursor:
                _execute_cursor(cursor, sql, prepared_parameters)
                if return_format == "batches":
                    reader = _cursor_arrow_reader(cursor, arrow_kwargs)
                    if reader is not None:
                        return build_arrow_result_from_reader(
                            prepared_statement,
                            arrow_reader_with_deferred_close(reader, cursor.close),
                            return_format=return_format,
                            batch_size=batch_size,
                            arrow_schema=arrow_schema,
                        )
                table = cursor.arrow(**arrow_kwargs)
                if table is None:
                    msg = "mssql-python did not return an Arrow table."
                    raise SQLSpecError(msg)
                return build_arrow_result_from_table(
                    prepared_statement,
                    table,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )

        result: ArrowResult | None = None
        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                result = _fetch_arrow()
        else:
            result = self._run_with_exception_handler(exc_handler, _fetch_arrow)
        self._check_pending_exception(exc_handler)
        return cast("ArrowResult", result)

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
        """Execute a query and stream the Arrow result to storage."""
        self._require_capability("arrow_export_enabled")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def bulk_copy(
        self,
        target_table: str,
        rows: "Iterable[tuple[Any, ...]]",
        *,
        batch_size: int = 0,
        timeout: int = 30,
        column_mappings: list[str] | list[tuple[int, str]] | None = None,
        keep_identity: bool = False,
        check_constraints: bool = False,
        table_lock: bool = False,
        keep_nulls: bool = False,
        fire_triggers: bool = False,
        use_internal_transaction: bool = False,
    ) -> MssqlPythonBulkCopyResult:
        """Bulk insert rows via mssql-python cursor.bulkcopy()."""
        validate_bulk_identifier(target_table, allow_schema=True)
        self._validate_bulk_column_mappings(column_mappings)

        def _do_bulkcopy() -> Any:
            with self.with_cursor(self.connection) as cursor:
                raw_result = cursor.bulkcopy(
                    target_table,
                    rows,
                    batch_size=batch_size,
                    timeout=timeout,
                    column_mappings=column_mappings,
                    keep_identity=keep_identity,
                    check_constraints=check_constraints,
                    table_lock=table_lock,
                    keep_nulls=keep_nulls,
                    fire_triggers=fire_triggers,
                    use_internal_transaction=use_internal_transaction,
                )
                return _coerce_bulk_copy_result(raw_result, cursor)

        result: MssqlPythonBulkCopyResult | None = None
        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                result = _do_bulkcopy()
        else:
            result = self._run_with_exception_handler(exc_handler, _do_bulkcopy)
        self._check_pending_exception(exc_handler)
        return cast("MssqlPythonBulkCopyResult", result)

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
        batch_size: int = 0,
        timeout: int = 30,
        table_lock: bool = False,
        check_constraints: bool = False,
        fire_triggers: bool = False,
        keep_identity: bool = False,
        keep_nulls: bool = False,
        use_internal_transaction: bool = False,
        column_mappings: "list[str] | list[tuple[int, str]] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow tables or streams using native BulkCopy options.

        Stream sources without schema metadata require explicit column mappings.
        Overwrite deletes existing rows after validating the source shape; errors
        while consuming a stream can still leave a partially completed load.
        """
        self._require_capability("arrow_import_enabled")
        validate_bulk_identifier(table, allow_schema=True)
        self._validate_bulk_column_mappings(column_mappings)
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
                    batch_size=batch_size,
                    timeout=timeout,
                    table_lock=table_lock,
                    check_constraints=check_constraints,
                    fire_triggers=fire_triggers,
                    keep_identity=keep_identity,
                    keep_nulls=keep_nulls,
                    use_internal_transaction=use_internal_transaction,
                    column_mappings=column_mappings,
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
        ensure_pyarrow()
        pa = cast("Any", import_optional("pyarrow"))

        if batch_size < 0 or timeout < 0:
            msg = "batch_size and timeout must be non-negative"
            raise ValueError(msg)
        is_stream = not isinstance(source, pa.Table) and (
            isinstance(source, (pa.RecordBatchReader, pa.RecordBatch)) or hasattr(source, "__arrow_c_stream__")
        )
        if is_stream:
            arrow_source = source
            has_rows = True
            schema = getattr(source, "schema", None)
            schema_names = getattr(schema, "names", None)
            if column_mappings is None and schema_names is None:
                msg = "Arrow stream sources without schema metadata require column_mappings"
                raise ValueError(msg)
            columns = column_mappings if column_mappings is not None else list(cast("Iterable[str]", schema_names))
            telemetry_payload = cast("StorageTelemetry", {"format": "arrow", "extra": {}})
        else:
            arrow_source = self._coerce_arrow_table(source)
            has_rows = bool(arrow_source.num_rows)
            columns = column_mappings if column_mappings is not None else list(arrow_source.column_names)
            telemetry_payload = self._ingest_telemetry(arrow_source)
        self._validate_bulk_column_mappings(columns)

        options = {
            "batch_size": batch_size,
            "timeout": timeout,
            "table_lock": table_lock,
            "check_constraints": check_constraints,
            "fire_triggers": fire_triggers,
            "keep_identity": keep_identity,
            "keep_nulls": keep_nulls,
            "use_internal_transaction": use_internal_transaction,
            "column_mappings": columns,
        }
        raw_result: Any = None
        use_fallback = False

        def _do_bulkcopy_arrow() -> Any:
            nonlocal use_fallback
            with self.with_cursor(self.connection) as cursor:
                native_bulkcopy = getattr(cursor, "bulkcopy_arrow", None)
                if is_stream and not callable(native_bulkcopy):
                    msg = "This mssql-python version does not support native Arrow stream bulk copy"
                    raise SQLSpecError(msg)
                if overwrite:
                    cursor.execute(f"DELETE FROM {format_identifier(table)}")
                if has_rows:
                    if callable(native_bulkcopy):
                        return native_bulkcopy(table, arrow_source, **options)
                    use_fallback = True
                return None

        exc_handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with exc_handler:
                raw_result = _do_bulkcopy_arrow()
        else:
            raw_result = self._run_with_exception_handler(exc_handler, _do_bulkcopy_arrow)
        self._check_pending_exception(exc_handler)
        if use_fallback:
            _, records = self._arrow_table_to_rows(cast("Any", arrow_source))
            raw_result = self.bulk_copy(
                table,
                records,
                batch_size=batch_size,
                timeout=timeout,
                table_lock=table_lock,
                check_constraints=check_constraints,
                fire_triggers=fire_triggers,
                keep_identity=keep_identity,
                keep_nulls=keep_nulls,
                use_internal_transaction=use_internal_transaction,
                column_mappings=columns,
            )
        if isinstance(raw_result, dict):
            extra = telemetry_payload.setdefault("extra", {})
            if "rows_copied" in raw_result:
                telemetry_payload["rows_processed"] = raw_result["rows_copied"]
                extra["rows_ingested"] = raw_result["rows_copied"]
            for key in ("elapsed_time", "rows_per_second", "batch_count"):
                if key in raw_result:
                    extra[key] = raw_result[key]
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached statement through the compiled mssql-python cache-hit executor."""
        if (
            self._auto_begin_on_write
            and not cached.operation_profile.is_read_only
            and not self._connection_in_transaction()
        ):
            self.begin()
        elif not self._transaction_active and not bool(getattr(self.connection, "autocommit", True)):
            self._implicit_transaction = True
        wire_sql = self._format_wire_sql(cached.compiled_sql) if self.statement_config.enable_sqlcommenter else None
        result = execute_cache_hit(
            self.connection, sql, params, cached, self.statement_config, self._cache_hit_state, wire_sql
        )
        if result is None:
            statement = self._build_cached_statement(
                sql, params, cached, params, params_are_simple=True, compiled_sql=wire_sql or cached.compiled_sql
            )
            return self._execute_cached_statement(statement)
        return result

    @staticmethod
    def _validate_bulk_column_mappings(column_mappings: "Sequence[str] | Sequence[tuple[int, str]] | None") -> None:
        if column_mappings is None:
            return
        for entry in column_mappings:
            if isinstance(entry, tuple):
                if (
                    len(entry) != _BULK_MAPPING_PAIR_LEN
                    or isinstance(entry[0], bool)
                    or not isinstance(entry[0], int)
                    or entry[0] < 0
                ):
                    msg = f"Invalid SQL Server bulk column mapping: {entry!r}."
                    raise SQLSpecError(msg)
                validate_bulk_identifier(entry[1], allow_schema=False)
            else:
                validate_bulk_identifier(entry, allow_schema=False)

    def _connection_in_transaction(self) -> bool:
        """Return True for explicit transactions and for open implicit transactions."""
        return self._transaction_active or self._implicit_transaction

    def _restore_connection_autocommit(self) -> None:
        restore_autocommit = self._restore_autocommit
        self._restore_autocommit = False
        if not restore_autocommit:
            return
        try:
            self.connection.autocommit = True
        except MssqlPythonError as exc:
            mapped = create_mapped_exception(exc)
            msg = f"Failed to restore autocommit: {mapped}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc


def _execute_cursor(cursor: "MssqlPythonRawCursor", sql: str, parameters: Any) -> None:
    if parameters is None or parameters == ():
        cursor.execute(sql)
    else:
        cursor.execute(sql, parameters)


def _cursor_arrow_reader(
    cursor: "MssqlPythonRawCursor", arrow_kwargs: "dict[str, int]"
) -> "ArrowRecordBatchReader | None":
    arrow_reader = getattr(cursor, "arrow_reader", None)
    if not callable(arrow_reader):
        return None
    return cast("ArrowRecordBatchReader", arrow_reader(**arrow_kwargs))


def _coerce_bulk_copy_result(result: Any, cursor: "MssqlPythonRawCursor") -> MssqlPythonBulkCopyResult:
    if isinstance(result, dict):
        return cast("MssqlPythonBulkCopyResult", dict(result))
    return {"rows_copied": resolve_rowcount(cursor)}


def _alter_default_schema_sql(user_name: str, schema: str) -> str:
    return f"ALTER USER {quote_bracket_identifier(user_name)} WITH DEFAULT_SCHEMA = {quote_bracket_identifier(schema)};"


register_driver_profile("mssql_python", driver_profile)
