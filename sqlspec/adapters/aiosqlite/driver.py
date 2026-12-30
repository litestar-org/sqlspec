"""AIOSQLite driver implementation for async SQLite operations."""

import asyncio
import contextlib
import inspect
import secrets
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.aiosqlite._typing import AiosqliteCursor, AiosqliteRawCursor, AiosqliteSessionContext
from sqlspec.adapters.aiosqlite._typing import aiosqlite_module as aiosqlite
from sqlspec.adapters.aiosqlite._typing import aiosqlite_sqlite_module as sqlite3
from sqlspec.adapters.aiosqlite.core import (
    ROWID_SAFE_OPERATIONS,
    AiosqliteStreamSource,
    build_insert_statement,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    end_transaction,
    execute_and_resolve_metadata,
    execute_cache_hit,
    execute_fetchall_with_metadata,
    execute_many_cache_hit,
    execute_many_on_worker_thread,
    execute_raw_select_hit,
    format_identifier,
    normalize_execute_parameters,
    resolve_rowcount,
    run_on_worker_thread,
)
from sqlspec.adapters.aiosqlite.data_dictionary import AiosqliteDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.result._base import ArrowResult, DMLResult
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import cache_hit_hooks_unchanged
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler
from sqlspec.driver._stream import AsyncRowStream
from sqlspec.exceptions import DeadlockError, ImproperConfigurationError, with_cause
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.type_guards import resolve_row_format

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.aiosqlite._typing import AiosqliteConnection
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.compiler import OperationType
    from sqlspec.core.result._base import SQLResult
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry

__all__ = (
    "AiosqliteCursor",
    "AiosqliteDriver",
    "AiosqliteExceptionHandler",
    "AiosqliteRawCursor",
    "AiosqliteSessionContext",
)

_SYSTEM_RANDOM: Final = secrets.SystemRandom()
_NO_CURSOR: Final[Any] = None
_DISPATCH_HOOKS: Final[tuple[str, ...]] = (
    "with_cursor",
    "dispatch_special_handling",
    "dispatch_execute",
    "dispatch_execute_many",
    "dispatch_execute_script",
    "create_execution_result",
    "build_statement_result",
)


@mypyc_attr(allow_interpreted_subclasses=True)
class AiosqliteExceptionHandler(BaseAsyncExceptionHandler):
    """Async context manager for handling aiosqlite database exceptions.

    Maps SQLite extended result codes to SQLSpec exceptions stored on
    ``pending_exception``.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        _ = exc_type
        if isinstance(exc_val, (aiosqlite.Error, sqlite3.Error)):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class AiosqliteDriver(AsyncDriverAdapterBase):
    """AIOSQLite driver for async SQLite database operations."""

    __slots__ = ("_data_dictionary", "_dispatches_without_cursor", "_rowid_target_cache", "_transaction_active")
    dialect: "DialectType | None" = "sqlite"
    export_integers_may_widen: ClassVar[bool] = True

    def __init__(
        self,
        connection: "AiosqliteConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: AiosqliteDataDictionary | None = None
        self._rowid_target_cache: dict[Any, bool] = {}
        self._transaction_active = False
        self._dispatches_without_cursor = _dispatch_hooks_unchanged(type(self))
        if cache_hit_hooks_unchanged(type(self), AiosqliteDriver):
            self._cache_hit_executor = execute_cache_hit
            self._raw_select_executor = execute_raw_select_hit
            self._execute_many_hit_executor = execute_many_cache_hit if self._dispatches_without_cursor else None
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None
        self._cache_hit_state = self._rowid_target_cache

    @property
    def data_dictionary(self) -> "AiosqliteDataDictionary":
        """Get the data dictionary for this driver.

        Returns:
            Data dictionary instance for metadata queries
        """
        if self._data_dictionary is None:
            self._data_dictionary = AiosqliteDataDictionary()
        return self._data_dictionary

    async def dispatch_execute(self, cursor: "AiosqliteRawCursor", statement: "SQL") -> "ExecutionResult":
        """Execute single SQL statement."""
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        self._invalidate_rowid_target_cache(statement.operation_type)
        normalized_parameters = normalize_execute_parameters(prepared_parameters)

        if statement.returns_rows():
            fetched_data, description, _affected_rows, last_inserted_id = await run_on_worker_thread(
                self.connection,
                execute_fetchall_with_metadata,
                self.connection,
                sql,
                normalized_parameters,
                statement.operation_type,
                statement._get_shared_expression(),
                self._rowid_target_cache,
                sql,
            )
            data, column_names, row_count = collect_rows(fetched_data, description)
            row_format = resolve_row_format(data)

            return self.create_execution_result(
                cursor,
                selected_data=data,
                column_names=column_names,
                data_row_count=row_count,
                is_select_result=True,
                row_format=row_format,
                last_inserted_id=last_inserted_id,
            )

        affected_rows, last_inserted_id = await run_on_worker_thread(
            self.connection,
            execute_and_resolve_metadata,
            self.connection,
            sql,
            normalized_parameters,
            statement.operation_type,
            statement._get_shared_expression(),
            self._rowid_target_cache,
            sql,
        )
        return self.create_execution_result(cursor, rowcount_override=affected_rows, last_inserted_id=last_inserted_id)

    async def dispatch_execute_many(self, cursor: "AiosqliteRawCursor", statement: "SQL") -> "ExecutionResult":
        """Execute SQL with multiple parameter sets."""
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        self._invalidate_rowid_target_cache(statement.operation_type)
        affected_rows = await run_on_worker_thread(
            self.connection, execute_many_on_worker_thread, self.connection, sql, prepared_parameters
        )
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    async def dispatch_execute_script(self, cursor: "AiosqliteRawCursor", statement: "SQL") -> "ExecutionResult":
        """Execute SQL script."""
        self._rowid_target_cache.clear()
        try:
            return await super().dispatch_execute_script(cursor, statement)
        finally:
            self._rowid_target_cache.clear()

    async def begin(self, mode: "Literal['DEFERRED', 'IMMEDIATE', 'EXCLUSIVE'] | None" = None) -> None:
        """Begin a database transaction.

        Args:
            mode: Transaction locking mode (DEFERRED, IMMEDIATE, EXCLUSIVE).
                Falls back to ``driver_features['default_transaction_mode']``,
                or ``IMMEDIATE`` when neither is set.
        """
        transaction_mode = (
            mode if mode is not None else self.driver_features.get("default_transaction_mode", "IMMEDIATE")
        )
        stmt = f"BEGIN {transaction_mode}" if transaction_mode else "BEGIN"
        if transaction_mode is not None and transaction_mode not in {"DEFERRED", "IMMEDIATE", "EXCLUSIVE"}:
            msg = "Transaction mode must be DEFERRED, IMMEDIATE, or EXCLUSIVE"
            raise ImproperConfigurationError(msg)
        begin_error: aiosqlite.Error | sqlite3.Error | None = None
        try:
            raw_conn = getattr(self.connection, "_conn", None)
            if _executes_on_worker_thread(self.connection, raw_conn):
                await run_on_worker_thread(self.connection, _begin_on_worker, raw_conn, stmt)
            elif not await _check_in_transaction(self.connection):
                cursor = await self.connection.execute(stmt)
                if cursor is not None:
                    with contextlib.suppress(Exception):
                        close_result = cursor.close()
                        if inspect.isawaitable(close_result):
                            await close_result
        except (aiosqlite.Error, sqlite3.Error) as e:
            begin_error = e
        if begin_error is not None:
            await _retry_begin_with_backoff(self.connection, begin_error, statement=stmt)
        self._transaction_active = True

    async def commit(self) -> None:
        """Commit the current transaction."""
        try:
            await end_transaction(self.connection, commit=True)
        except (aiosqlite.Error, sqlite3.Error) as e:
            raise with_cause(create_mapped_exception(e), e) from e
        self._transaction_active = False

    async def rollback(self) -> None:
        """Rollback the current transaction."""
        try:
            await end_transaction(self.connection, commit=False)
            self._rowid_target_cache.clear()
        except (aiosqlite.Error, sqlite3.Error) as e:
            self._rowid_target_cache.clear()
            raise with_cause(create_mapped_exception(e), e) from e
        self._transaction_active = False

    def with_cursor(self, connection: "AiosqliteConnection") -> "AiosqliteCursor":
        """Create async context manager for AIOSQLite cursor."""
        return AiosqliteCursor(connection)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native aiosqlite row stream backed by chunked ``fetchmany``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        return AsyncRowStream(AiosqliteStreamSource(self, sql, prepared_parameters, chunk_size))

    def handle_database_exceptions(self) -> "AiosqliteExceptionHandler":
        """Handle AIOSQLite-specific exceptions."""
        return AiosqliteExceptionHandler()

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
        """Execute a query and stream Arrow results into storage."""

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
        batch_size: int = 10000,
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
        """Load Arrow data into SQLite using batched inserts."""
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            msg = "batch_size must be a positive integer"
            raise ValueError(msg)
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
        arrow_table = self._coerce_arrow_table(source)
        columns = arrow_table.column_names
        insert_sql = build_insert_statement(table, columns)
        needs_prep = self._arrow_rows_need_preparation(arrow_table)

        owns_transaction = not await _check_in_transaction(self.connection)
        load_error: BaseException | None = None
        try:
            if owns_transaction:
                await self.begin()
            cursor_context = self.with_cursor(self.connection)
            cursor = await cursor_context.__aenter__()
            cursor_error: BaseException | None = None
            try:
                if overwrite:
                    statement = f"DELETE FROM {format_identifier(table)}"
                    await cursor.execute(statement)
                for batch in arrow_table.to_batches(max_chunksize=batch_size):
                    pydict = batch.to_pydict()
                    records = list(zip(*(pydict[col] for col in columns), strict=False))
                    if records:
                        prepared_records = (
                            self.prepare_driver_parameters(records, self.statement_config, is_many=True)
                            if needs_prep
                            else records
                        )
                        await cursor.executemany(insert_sql, cast("Any", prepared_records))
            except BaseException as exc:
                cursor_error = exc
            await exit_async_context(cursor_context, cursor_error)
            if owns_transaction:
                await self.commit()
        except BaseException as exc:
            load_error = exc
        if load_error is not None:
            if owns_transaction:
                await self.rollback()
            if isinstance(load_error, (aiosqlite.Error, sqlite3.Error)):
                raise with_cause(create_mapped_exception(load_error), load_error) from load_error
            raise load_error

        telemetry_payload = self._ingest_telemetry(arrow_table)
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect aiosqlite rows for the direct execution path."""
        return collect_rows(fetched, cursor.description)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from aiosqlite cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    async def _execute_cache_hit_with_cursor(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute cached queries through the aiosqlite worker thread fast path."""
        wire_sql = self._format_wire_sql(cached.compiled_sql)
        normalized_parameters = normalize_execute_parameters(params)
        self._invalidate_rowid_target_cache(cached.operation_type)
        if cached.operation_profile.returns_rows:
            fetched_data, description, _affected_rows, last_inserted_id = await run_on_worker_thread(
                self.connection,
                execute_fetchall_with_metadata,
                self.connection,
                wire_sql,
                normalized_parameters,
                cached.operation_type,
                cached.processed_state.parsed_expression,
                self._rowid_target_cache,
                cached.compiled_sql,
            )
            data, column_names, row_count = collect_rows(fetched_data, description)
            return self.build_cached_select_result(
                sql,
                params,
                cached,
                selected_data=data,
                column_names=column_names,
                data_row_count=row_count,
                row_format=resolve_row_format(data),
                last_inserted_id=last_inserted_id,
                compiled_sql=wire_sql,
            )
        affected_rows, last_inserted_id = await run_on_worker_thread(
            self.connection,
            execute_and_resolve_metadata,
            self.connection,
            wire_sql,
            normalized_parameters,
            cached.operation_type,
            cached.processed_state.parsed_expression,
            self._rowid_target_cache,
            cached.compiled_sql,
        )
        return DMLResult(cached.operation_type, affected_rows, last_inserted_id)

    async def _dispatch_statement_with_cursor(
        self, connection: Any, statement: "SQL", *, has_execution_parameters: bool
    ) -> "SQLResult":
        """Dispatch a statement, opening a cursor only when a dispatch hook is overridden.

        The driver's own dispatch methods run each statement on the worker thread with a
        cursor they open and close there, so no cursor is created on the event-loop side.
        """
        if not self._dispatches_without_cursor:
            return await super()._dispatch_statement_with_cursor(
                connection, statement, has_execution_parameters=has_execution_parameters
            )
        if statement.is_script:
            execution_result = await self.dispatch_execute_script(_NO_CURSOR, statement)
        elif statement.is_many:
            if has_execution_parameters:
                execution_result = await self.dispatch_execute_many(_NO_CURSOR, statement)
            else:
                execution_result = self.create_execution_result(_NO_CURSOR, rowcount_override=0, is_many_result=True)
        else:
            execution_result = await self.dispatch_execute(_NO_CURSOR, statement)
        return self.build_statement_result(statement, execution_result)

    async def _execute_cached_statement_with_cursor(self, statement: "SQL") -> "SQLResult":
        """Execute a prepared statement, opening a cursor only when a dispatch hook is overridden."""
        if not self._dispatches_without_cursor:
            return await super()._execute_cached_statement_with_cursor(statement)
        execution_result = await self.dispatch_execute(_NO_CURSOR, statement)
        return self.build_statement_result(statement, execution_result)

    def _invalidate_rowid_target_cache(self, operation_type: "OperationType") -> None:
        if operation_type not in ROWID_SAFE_OPERATIONS:
            self._rowid_target_cache.clear()

    def _connection_in_transaction(self) -> bool:
        """Return whether ``begin()`` opened a transaction not yet ended.

        Tracks transaction state without touching the underlying
        ``sqlite3.Connection`` from the event-loop thread.

        Returns:
            True if the driver tracks an active transaction.
        """
        return self._transaction_active

    async def _connection_in_transaction_async(self) -> bool:
        """Return whether the driver or underlying connection holds an open transaction."""
        return await _check_in_transaction(self.connection)


def _dispatch_hooks_unchanged(driver_type: type) -> bool:
    """Return whether ``driver_type`` dispatches statements exactly as ``AiosqliteDriver`` does."""
    if driver_type is AiosqliteDriver:
        return True
    return all(getattr(driver_type, name, None) is getattr(AiosqliteDriver, name, None) for name in _DISPATCH_HOOKS)


def _read_in_transaction_on_worker(raw_conn: Any) -> bool:
    return bool(getattr(raw_conn, "in_transaction", False))


def _begin_on_worker(raw_conn: Any, statement: str) -> None:
    """Start a transaction on the worker thread unless the connection already holds one."""
    if _read_in_transaction_on_worker(raw_conn):
        return
    cursor = raw_conn.execute(statement)
    with contextlib.suppress(Exception):
        cursor.close()


def _executes_on_worker_thread(connection: Any, raw_conn: Any) -> bool:
    """Return whether statements can run directly on the connection's worker thread.

    A connection whose ``execute`` is replaced on the instance keeps running through that method.
    """
    if not isinstance(raw_conn, sqlite3.Connection) or not callable(getattr(connection, "_execute", None)):
        return False
    conn_dict = getattr(connection, "__dict__", None)
    return not (isinstance(conn_dict, dict) and "execute" in conn_dict)


async def _check_in_transaction(connection: "AiosqliteConnection") -> bool:
    raw_conn = getattr(connection, "_conn", None)
    if isinstance(raw_conn, sqlite3.Connection) and callable(getattr(connection, "_execute", None)):
        return await run_on_worker_thread(connection, _read_in_transaction_on_worker, raw_conn)
    return bool(getattr(connection, "in_transaction", False))


def _is_busy_or_locked_error(error: BaseException) -> bool:
    code = getattr(error, "sqlite_errorcode", None)
    if isinstance(code, int) and code in {5, 6}:
        return True
    message = str(error).lower()
    return "locked" in message or "busy" in message


async def _retry_begin_with_backoff(
    connection: "AiosqliteConnection",
    initial_error: "aiosqlite.Error | sqlite3.Error",
    max_retries: int = 3,
    *,
    statement: str = "BEGIN IMMEDIATE",
) -> None:
    """Retry transaction start after SQLite reports a busy or locked connection.

    Args:
        connection: Aiosqlite connection used to retry the transaction start.
        initial_error: Error raised by the first transaction-start attempt.
        max_retries: Maximum number of retry attempts.
        statement: SQL statement used to start the transaction.

    Raises:
        SQLSpecError: If a non-transient error occurs or every retry attempt fails.
    """
    if not _is_busy_or_locked_error(initial_error):
        raise with_cause(create_mapped_exception(initial_error), initial_error) from initial_error

    for attempt in range(max_retries):
        delay = 0.01 * (2**attempt) + _SYSTEM_RANDOM.uniform(0, 0.01)
        await asyncio.sleep(delay)
        try:
            cursor = await connection.execute(statement)
            if cursor is not None:
                with contextlib.suppress(Exception):
                    close_result = cursor.close()
                    if inspect.isawaitable(close_result):
                        await close_result
        except (aiosqlite.Error, sqlite3.Error) as exc:
            if not _is_busy_or_locked_error(exc):
                raise with_cause(create_mapped_exception(exc), exc) from exc
            if attempt == max_retries - 1:
                break
        else:
            return
    msg = f"Failed to begin transaction after retries: {initial_error}"
    error = DeadlockError(msg)
    error.__cause__ = initial_error
    raise error from initial_error


register_driver_profile("aiosqlite", driver_profile)
