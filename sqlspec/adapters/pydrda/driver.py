"""IBM Db2 DRDA (pydrda) database driver implementation."""

import contextlib
import logging
import sys
from typing import TYPE_CHECKING, Any, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pydrda._typing import (
    PYDRDA_DRIVER_ERRORS,
    PydrdaAsyncCursor,
    PydrdaAsyncSessionContext,
    PydrdaSyncCursor,
    PydrdaSyncSessionContext,
)
from sqlspec.adapters.pydrda.core import (
    build_set_schema_sql,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    execute_cache_hit,
    execute_cache_hit_async,
    force_close_async_connection,
    force_close_sync_connection,
    normalize_execute_many_parameters,
    normalize_execute_parameters,
    resolve_column_names,
    resolve_many_rowcount,
    resolve_rowcount,
    should_autocommit_statement,
)
from sqlspec.adapters.pydrda.data_dictionary import PydrdaAsyncDataDictionary, PydrdaSyncDataDictionary
from sqlspec.adapters.pydrda.type_converter import coerce_pydrda_row, extract_arrow_column_types
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import ExecutionResult, cache_hit_hooks_unchanged, validate_savepoint_name
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler, BaseSyncExceptionHandler
from sqlspec.driver._stream import AsyncRowStream, SyncRowStream, rows_to_dicts
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.text import normalize_identifier, quote_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.result._base import SQLResult
    from sqlspec.core.statement import SQL, Statement, StatementConfig
    from sqlspec.driver._common import CachedQuery
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.typing import StatementParameters

__all__ = (
    "PydrdaAsyncCursor",
    "PydrdaAsyncDriver",
    "PydrdaAsyncExceptionHandler",
    "PydrdaAsyncSessionContext",
    "PydrdaAsyncStreamSource",
    "PydrdaSyncCursor",
    "PydrdaSyncDriver",
    "PydrdaSyncExceptionHandler",
    "PydrdaSyncSessionContext",
    "PydrdaSyncStreamSource",
)

logger = get_logger("sqlspec.adapters.pydrda")


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaSyncExceptionHandler(BaseSyncExceptionHandler):
    """Context manager that maps pyDRDA errors to SQLSpec exceptions.

    Catches ``PydrdaError``, ``PydrdaDisconnectByPeer``, and ``OSError``. Exceptions outside
    ``PYDRDA_DRIVER_ERRORS`` propagate unchanged.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, PYDRDA_DRIVER_ERRORS):
            self.pending_exception = create_mapped_exception(exc_val, logger=logger)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaSyncStreamSource:
    """Native pyDRDA chunk source backed by ``cursor.fetchmany()``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql", "column_types")

    def __init__(self, driver: "PydrdaSyncDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        """Initialize the synchronous pyDRDA stream source.

        Args:
            driver: Owning pyDRDA sync driver.
            sql: Compiled SQL query text.
            parameters: Compiled query parameters.
            chunk_size: Number of rows requested per ``fetchmany()`` call.
        """
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: PydrdaSyncCursor | None = None
        self._column_names: list[str] | None = None
        self.column_types: dict[str, str] = {}

    def start(self) -> None:
        """Open a cursor and execute the streaming query."""
        cursor_manager = self._driver.with_cursor(self._driver.connection)
        try:
            cursor = cursor_manager.__enter__()
            handler = self._driver.handle_database_exceptions()
            params = normalize_execute_parameters(self._parameters)
            if sys.exc_info()[1] is None:
                with handler:
                    cursor.execute(self._sql, params)
            else:
                self._driver._run_with_exception_handler(handler, cursor.execute, self._sql, params)
            self._driver._check_pending_exception(handler)
        except BaseException:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)
            raise
        self._cursor_manager = cursor_manager

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        """Fetch, coerce, and map the next chunk of rows to dictionaries."""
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
        description = cursor.description or None
        column_names = self._column_names
        if column_names is None:
            column_names = resolve_column_names(
                description, self._driver._column_name_cache, lowercase=self._driver._lowercase_columns
            )
            self._column_names = column_names
            self.column_types = extract_arrow_column_types(description, column_names=column_names)
        coerced_rows = [coerce_pydrda_row(row, description=description) for row in rows]
        return rows_to_dicts(coerced_rows, column_names)

    def close(self, error: bool = False) -> None:
        """Close the active cursor manager, suppressing cleanup errors."""
        del error
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaSyncDriver(SyncDriverAdapterBase):
    """IBM Db2 DRDA (pydrda) synchronous database driver."""

    __slots__ = (
        "_autocommit",
        "_autocommit_box",
        "_column_name_cache",
        "_data_dictionary",
        "_in_transaction",
        "_lowercase_columns",
        "_migration_schema_restore",
    )
    dialect: "DialectType | None" = "db2"

    def __init__(
        self,
        connection: Any,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
        *,
        autocommit: bool = True,
    ) -> None:
        """Initialize the synchronous pyDRDA driver adapter.

        Args:
            connection: Synchronous ``drda.connection.Connection`` instance.
            statement_config: Optional SQL compilation configuration override.
            driver_features: Optional adapter feature flags.
            autocommit: Whether statements auto-commit outside explicit transactions.
        """
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: PydrdaSyncDataDictionary | None = None
        self._column_name_cache: dict[int, tuple[Any, list[str]]] = {}
        self._lowercase_columns = bool(self.driver_features.get("enable_lowercase_column_names", True))
        self._autocommit = autocommit
        self._in_transaction = False
        self._autocommit_box: list[bool] = [autocommit]
        self._cache_hit_executor = (
            execute_cache_hit if cache_hit_hooks_unchanged(type(self), PydrdaSyncDriver) else None
        )
        self._cache_hit_state = (self._column_name_cache, self._lowercase_columns, self._autocommit_box)
        self._migration_schema_restore: str | None = None

    @property
    def data_dictionary(self) -> "PydrdaSyncDataDictionary":
        """Return the Db2 data dictionary bound to this driver.

        Returns:
            The lazily created data dictionary instance.
        """
        if self._data_dictionary is None:
            self._data_dictionary = PydrdaSyncDataDictionary()
        return self._data_dictionary

    def prepare_driver_parameters(
        self,
        parameters: Any,
        statement_config: "StatementConfig",
        is_many: bool = False,
        prepared_statement: "SQL | None" = None,
    ) -> Any:
        """Prepare parameters and normalize non-many sequence parameters to tuples for pyDRDA."""
        prepared = super().prepare_driver_parameters(parameters, statement_config, is_many, prepared_statement)
        if not is_many:
            return normalize_execute_parameters(prepared)
        return prepared

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a single statement, emulating autocommit on manual-UOW DRDA connections."""
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        cursor.execute(sql, normalize_execute_parameters(prepared_parameters))

        if statement.returns_rows():
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(
                fetched_data, description, self._column_name_cache, lowercase=self._lowercase_columns
            )
            column_types = extract_arrow_column_types(description, column_names=column_names)
            if self._should_autocommit() and should_autocommit_statement(sql, is_read_only=statement.is_read_only()):
                self.connection.commit()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        rowcount = resolve_rowcount(cursor)
        if self._should_autocommit() and should_autocommit_statement(sql, is_read_only=statement.is_read_only()):
            self.connection.commit()
        return self.create_execution_result(cursor, rowcount_override=rowcount)

    def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a batch statement, normalizing pyDRDA's negative ``-N`` rowcount quirk."""
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)

        prepared_parameters = normalize_execute_many_parameters(prepared_parameters)
        batch = cast("Sequence[Any]", prepared_parameters) if prepared_parameters else ()
        should_autocommit = (
            bool(batch)
            and self._should_autocommit()
            and should_autocommit_statement(sql, is_read_only=statement.is_read_only())
        )
        try:
            cursor.executemany(sql, batch)
        except BaseException:
            if should_autocommit:
                with contextlib.suppress(Exception):
                    self.connection.rollback()
            raise

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters)
        if should_autocommit:
            self.connection.commit()
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a SQL script and commit once on success when autocommit writes occur."""
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            try:
                return self._dispatch_bound_script(cursor, bound_statements)
            except BaseException:
                if self._should_autocommit():
                    with contextlib.suppress(Exception):
                        self.connection.rollback()
                raise

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, self.statement_config, strip_trailing_semicolon=True)
        script_params = normalize_execute_parameters(prepared_parameters)

        successful_count = 0
        needs_commit = False
        try:
            for stmt in statements:
                if not needs_commit and should_autocommit_statement(stmt, is_read_only=False):
                    needs_commit = True
                cursor.execute(stmt, script_params)
                successful_count += 1
        except BaseException:
            if needs_commit and self._should_autocommit():
                with contextlib.suppress(Exception):
                    self.connection.rollback()
            raise
        if needs_commit and self._should_autocommit():
            self.connection.commit()
        return self.create_execution_result(
            cursor, statement_count=len(statements), successful_statements=successful_count, is_script_result=True
        )

    def begin(self) -> None:
        """Begin a transaction without sending SQL since DRDA opens units of work implicitly."""
        if self._in_transaction:
            return
        self._in_transaction = True
        self._sync_autocommit_state()

    def commit(self) -> None:
        """Commit the current unit of work and restore the autocommit state.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        try:
            self.connection.commit()
        except PYDRDA_DRIVER_ERRORS as exc:
            mapped_error = create_mapped_exception(exc, logger=logger)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        self._in_transaction = False
        self._sync_autocommit_state()

    def rollback(self) -> None:
        """Roll back the current unit of work and restore the autocommit state.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        try:
            self.connection.rollback()
        except PYDRDA_DRIVER_ERRORS as exc:
            mapped_error = create_mapped_exception(exc, logger=logger)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        finally:
            self._in_transaction = False
            self._sync_autocommit_state()

    def with_cursor(self, connection: Any) -> "PydrdaSyncCursor":
        """Wrap the connection in a synchronous pyDRDA cursor context manager."""
        return PydrdaSyncCursor(connection)

    def handle_database_exceptions(self) -> "PydrdaSyncExceptionHandler":
        """Return an exception handler mapping pyDRDA errors to SQLSpec exceptions."""
        return PydrdaSyncExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native pyDRDA row stream backed by ``cursor.fetchmany()``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(PydrdaSyncStreamSource(self, sql, prepared_parameters, chunk_size))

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

    def create_savepoint(self, name: str) -> None:
        """Create a Db2 transaction savepoint retaining open cursors."""
        self.execute_script(f"SAVEPOINT {validate_savepoint_name(name)} ON ROLLBACK RETAIN CURSORS")

    def set_migration_session_schema(self, schema: str) -> None:
        """Switch the session's current schema, remembering the schema in effect on the first switch.

        Args:
            schema: Schema to make current. Unquoted all-lowercase names fold to uppercase.
        """
        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                self._set_migration_session_schema_with_cursor(schema)
        else:
            self._run_with_exception_handler(handler, self._set_migration_session_schema_with_cursor, schema)
        self._check_pending_exception(handler)

    def reset_migration_session_schema(self) -> None:
        """Restore the current schema captured by ``set_migration_session_schema``.

        The captured schema is quoted before passing to ``build_set_schema_sql`` so lowercase or
        mixed-case catalog schema names are not folded to uppercase.
        """
        previous_schema = self._migration_schema_restore
        if previous_schema is None:
            return
        self._migration_schema_restore = None
        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                self._reset_migration_session_schema_with_cursor(previous_schema)
        else:
            self._run_with_exception_handler(handler, self._reset_migration_session_schema_with_cursor, previous_schema)
        self._check_pending_exception(handler)

    def has_schema(self, schema: str) -> bool:
        """Return whether the schema exists in ``SYSCAT.SCHEMATA``.

        Args:
            schema: Schema name. Unquoted all-lowercase names fold to uppercase.

        Returns:
            True when ``SYSCAT.SCHEMATA`` lists the schema.
        """
        exists: bool | None = False
        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                exists = self._has_schema_with_cursor(schema)
        else:
            exists = self._run_with_exception_handler(handler, self._has_schema_with_cursor, schema)
        self._check_pending_exception(handler)
        return bool(exists)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Coerce fetched rows and resolve column names for base driver hooks."""
        description = cursor.description or None
        rows, column_names, _ = collect_rows(
            fetched, description, self._column_name_cache, lowercase=self._lowercase_columns
        )
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Return the normalized affected rowcount from a cursor."""
        return resolve_rowcount(cursor)

    def _should_autocommit(self) -> bool:
        """Return whether statements should auto-commit outside an explicit transaction."""
        return self._autocommit and not self._in_transaction

    def _sync_autocommit_state(self) -> None:
        """Synchronize the mutable cache-hit autocommit box with live transaction state."""
        self._autocommit_box[0] = self._should_autocommit()

    def _set_autocommit_baseline(self, autocommit: bool) -> None:
        """Update the driver's autocommit baseline and refresh the shared cache-hit box."""
        self._autocommit = autocommit
        self._sync_autocommit_state()

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached statement through the compiled pyDRDA cache-hit executor."""
        wire_sql = self._format_wire_sql(cached.compiled_sql) if self.statement_config.enable_sqlcommenter else None
        if self._cache_hit_executor is None or self._cache_hit_state is None:
            prepared = self._cached_statement(
                sql, params, cached, params, params_are_simple=True, compiled_sql=wire_sql or cached.compiled_sql
            )
            return self._execute_cached_statement(prepared)
        return execute_cache_hit(
            self.connection, sql, params, cached, self.statement_config, self._cache_hit_state, wire_sql
        )

    def _set_migration_session_schema_with_cursor(self, schema: str) -> None:
        with self.with_cursor(self.connection) as cursor:
            if self._migration_schema_restore is None:
                cursor.execute("VALUES CURRENT SCHEMA")
                row = cursor.fetchone()
                if row is not None:
                    self._migration_schema_restore = str(row[0])
            cursor.execute(build_set_schema_sql(schema))

    def _reset_migration_session_schema_with_cursor(self, previous_schema: str) -> None:
        with self.with_cursor(self.connection) as cursor:
            cursor.execute(build_set_schema_sql(quote_identifier(previous_schema)))

    def _has_schema_with_cursor(self, schema: str) -> bool:
        with self.with_cursor(self.connection) as cursor:
            cursor.execute("SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?", (normalize_identifier(schema, "db2"),))
            return cursor.fetchone() is not None

    def _release_open_work(self, *, autocommit_baseline: bool) -> None:
        """Roll back work left open before the connection is returned to its pool.

        A transaction started by this driver is always rolled back; on a connection whose
        autocommit baseline is off, any pending unit of work is rolled back as well. A rollback
        failure is logged, closes the connection handle so the pool retires it, and is not raised
        so it never masks an error from the session body.

        Args:
            autocommit_baseline: Autocommit mode the connection was opened in.
        """
        if not self._in_transaction and autocommit_baseline:
            return
        try:
            self.rollback()
        except Exception as exc:
            log_with_context(logger, logging.DEBUG, "pydrda.session.rollback_failed", error=str(exc))
            force_close_sync_connection(self.connection)

    def _connection_in_transaction(self) -> bool:
        """Return whether a transaction remains active on the connection."""
        return self._in_transaction or not self._autocommit


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Async context manager that maps pyDRDA errors to SQLSpec exceptions.

    Catches ``PydrdaError``, ``PydrdaDisconnectByPeer``, and ``OSError``. Exceptions outside
    ``PYDRDA_DRIVER_ERRORS`` propagate unchanged.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, PYDRDA_DRIVER_ERRORS):
            self.pending_exception = create_mapped_exception(exc_val, logger=logger)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaAsyncStreamSource:
    """Native async pyDRDA chunk source backed by ``AsyncCursor.fetchmany()``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql", "column_types")

    def __init__(self, driver: "PydrdaAsyncDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        """Initialize the asynchronous pyDRDA stream source.

        Args:
            driver: Owning pyDRDA async driver.
            sql: Compiled SQL query text.
            parameters: Compiled query parameters.
            chunk_size: Number of rows requested per ``fetchmany()`` call.
        """
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: PydrdaAsyncCursor | None = None
        self._column_names: list[str] | None = None
        self.column_types: dict[str, str] = {}

    async def start(self) -> None:
        """Open an async cursor and execute the streaming query.

        Exits ``PydrdaAsyncCursor`` outside the ``except`` block so coroutine cleanup
        remains predictable when startup fails.
        """
        cursor_manager = self._driver.with_cursor(self._driver.connection)
        start_error: BaseException | None = None
        try:
            cursor = await cursor_manager.__aenter__()
            handler = self._driver.handle_database_exceptions()
            await self._driver._run_with_exception_handler(
                handler, cursor.execute, self._sql, normalize_execute_parameters(self._parameters)
            )
            self._driver._check_pending_exception(handler)
        except BaseException as exc:
            start_error = exc
        if start_error is not None:
            with contextlib.suppress(Exception):
                await cursor_manager.__aexit__(None, None, None)
            raise start_error
        self._cursor_manager = cursor_manager

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        """Fetch, coerce, and map the next chunk of rows to dictionaries."""
        cursor_manager = self._cursor_manager
        if cursor_manager is None or cursor_manager.cursor is None:
            return []
        cursor = cursor_manager.cursor
        handler = self._driver.handle_database_exceptions()
        rows = await self._driver._run_with_exception_handler(handler, cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        description = cursor.description or None
        column_names = self._column_names
        if column_names is None:
            column_names = resolve_column_names(
                description, self._driver._column_name_cache, lowercase=self._driver._lowercase_columns
            )
            self._column_names = column_names
            self.column_types = extract_arrow_column_types(description, column_names=column_names)
        coerced_rows = [coerce_pydrda_row(row, description=description) for row in rows]
        return rows_to_dicts(coerced_rows, column_names)

    async def close(self, error: bool = False) -> None:
        """Close the active async cursor manager, suppressing cleanup errors."""
        del error
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                await cursor_manager.__aexit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaAsyncDriver(AsyncDriverAdapterBase):
    """IBM Db2 DRDA (pydrda) native asynchronous database driver."""

    __slots__ = (
        "_autocommit",
        "_autocommit_box",
        "_column_name_cache",
        "_data_dictionary",
        "_in_transaction",
        "_lowercase_columns",
        "_migration_schema_restore",
    )
    dialect: "DialectType | None" = "db2"

    def __init__(
        self,
        connection: Any,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
        *,
        autocommit: bool = True,
    ) -> None:
        """Initialize the native asynchronous pyDRDA driver adapter.

        Args:
            connection: Asynchronous ``drda.aio.connection.AsyncConnection`` instance.
            statement_config: Optional SQL compilation configuration override.
            driver_features: Optional adapter feature flags.
            autocommit: Whether statements auto-commit outside explicit transactions.
        """
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: PydrdaAsyncDataDictionary | None = None
        self._column_name_cache: dict[int, tuple[Any, list[str]]] = {}
        self._lowercase_columns = bool(self.driver_features.get("enable_lowercase_column_names", True))
        self._autocommit = autocommit
        self._in_transaction = False
        self._autocommit_box: list[bool] = [autocommit]
        self._cache_hit_executor = (
            execute_cache_hit_async if cache_hit_hooks_unchanged(type(self), PydrdaAsyncDriver) else None
        )
        self._cache_hit_state = (self._column_name_cache, self._lowercase_columns, self._autocommit_box)
        self._migration_schema_restore: str | None = None

    @property
    def data_dictionary(self) -> "PydrdaAsyncDataDictionary":
        """Return the Db2 async data dictionary bound to this driver.

        Returns:
            The lazily created data dictionary instance.
        """
        if self._data_dictionary is None:
            self._data_dictionary = PydrdaAsyncDataDictionary()
        return self._data_dictionary

    def prepare_driver_parameters(
        self,
        parameters: Any,
        statement_config: "StatementConfig",
        is_many: bool = False,
        prepared_statement: "SQL | None" = None,
    ) -> Any:
        """Prepare parameters and normalize non-many sequence parameters to tuples for pyDRDA."""
        prepared = super().prepare_driver_parameters(parameters, statement_config, is_many, prepared_statement)
        if not is_many:
            return normalize_execute_parameters(prepared)
        return prepared

    async def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a single statement natively, emulating autocommit on manual-UOW DRDA connections."""
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        await cursor.execute(sql, normalize_execute_parameters(prepared_parameters))

        if statement.returns_rows():
            fetched_data = await cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(
                fetched_data, description, self._column_name_cache, lowercase=self._lowercase_columns
            )
            column_types = extract_arrow_column_types(description, column_names=column_names)
            if self._should_autocommit() and should_autocommit_statement(sql, is_read_only=statement.is_read_only()):
                await self.connection.commit()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        rowcount = resolve_rowcount(cursor)
        if self._should_autocommit() and should_autocommit_statement(sql, is_read_only=statement.is_read_only()):
            await self.connection.commit()
        return self.create_execution_result(cursor, rowcount_override=rowcount)

    async def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a batch statement natively, normalizing pyDRDA's negative ``-N`` rowcount quirk."""
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)

        prepared_parameters = normalize_execute_many_parameters(prepared_parameters)
        batch = cast("Sequence[Any]", prepared_parameters) if prepared_parameters else ()
        should_autocommit = (
            bool(batch)
            and self._should_autocommit()
            and should_autocommit_statement(sql, is_read_only=statement.is_read_only())
        )
        exec_error: BaseException | None = None
        try:
            await cursor.executemany(sql, batch)
        except BaseException as exc:
            exec_error = exc
        if exec_error is not None:
            if should_autocommit:
                with contextlib.suppress(Exception):
                    await self.connection.rollback()
            raise exec_error

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters)
        if should_autocommit:
            await self.connection.commit()
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        """Execute a SQL script natively and commit once on success when autocommit writes occur."""
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            bound_error: BaseException | None = None
            bound_result: ExecutionResult | None = None
            try:
                bound_result = await self._dispatch_bound_script(cursor, bound_statements)
            except BaseException as exc:
                bound_error = exc
            if bound_error is not None:
                if self._should_autocommit():
                    with contextlib.suppress(Exception):
                        await self.connection.rollback()
                raise bound_error
            assert bound_result is not None
            return bound_result

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, self.statement_config, strip_trailing_semicolon=True)
        script_params = normalize_execute_parameters(prepared_parameters)

        successful_count = 0
        needs_commit = False
        script_error: BaseException | None = None
        try:
            for stmt in statements:
                if not needs_commit and should_autocommit_statement(stmt, is_read_only=False):
                    needs_commit = True
                await cursor.execute(stmt, script_params)
                successful_count += 1
        except BaseException as exc:
            script_error = exc
        if script_error is not None:
            if needs_commit and self._should_autocommit():
                with contextlib.suppress(Exception):
                    await self.connection.rollback()
            raise script_error
        if needs_commit and self._should_autocommit():
            await self.connection.commit()
        return self.create_execution_result(
            cursor, statement_count=len(statements), successful_statements=successful_count, is_script_result=True
        )

    async def begin(self) -> None:
        """Begin a transaction without sending SQL since DRDA opens units of work implicitly."""
        if self._in_transaction:
            return
        self._in_transaction = True
        self._sync_autocommit_state()

    async def commit(self) -> None:
        """Commit the current unit of work and restore the autocommit state.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        try:
            await self.connection.commit()
        except PYDRDA_DRIVER_ERRORS as exc:
            mapped_error = create_mapped_exception(exc, logger=logger)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        self._in_transaction = False
        self._sync_autocommit_state()

    async def rollback(self) -> None:
        """Roll back the current unit of work and restore the autocommit state.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        rollback_error: BaseException | None = None
        try:
            await self.connection.rollback()
        except PYDRDA_DRIVER_ERRORS as exc:
            rollback_error = exc
        finally:
            self._in_transaction = False
            self._sync_autocommit_state()
        if rollback_error is not None:
            mapped_error = create_mapped_exception(rollback_error, logger=logger)
            mapped_error.__cause__ = rollback_error
            raise mapped_error from rollback_error

    def with_cursor(self, connection: Any) -> "PydrdaAsyncCursor":
        """Wrap the connection in an asynchronous pyDRDA cursor context manager."""
        return PydrdaAsyncCursor(connection)

    def handle_database_exceptions(self) -> "PydrdaAsyncExceptionHandler":
        """Return an async exception handler mapping pyDRDA errors to SQLSpec exceptions."""
        return PydrdaAsyncExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native async pyDRDA row stream backed by ``AsyncCursor.fetchmany()``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return AsyncRowStream(PydrdaAsyncStreamSource(self, sql, prepared_parameters, chunk_size))

    async def select_to_storage(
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
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=async_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    async def create_savepoint(self, name: str) -> None:
        """Create a Db2 transaction savepoint retaining open cursors."""
        await self.execute_script(f"SAVEPOINT {validate_savepoint_name(name)} ON ROLLBACK RETAIN CURSORS")

    async def set_migration_session_schema(self, schema: str) -> None:
        """Switch the session's current schema, remembering the schema in effect on the first switch.

        Args:
            schema: Schema to make current. Unquoted all-lowercase names fold to uppercase.
        """
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            handler = self.handle_database_exceptions()
            if self._migration_schema_restore is None:
                await self._run_with_exception_handler(handler, cursor.execute, "VALUES CURRENT SCHEMA")
                self._check_pending_exception(handler)
                row = await self._run_with_exception_handler(handler, cursor.fetchone)
                self._check_pending_exception(handler)
                if row is not None:
                    self._migration_schema_restore = str(row[0])
            await self._run_with_exception_handler(handler, cursor.execute, build_set_schema_sql(schema))
            self._check_pending_exception(handler)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def reset_migration_session_schema(self) -> None:
        """Restore the current schema captured by ``set_migration_session_schema``.

        The captured schema is quoted before passing to ``build_set_schema_sql`` so lowercase or
        mixed-case catalog schema names are not folded to uppercase.
        """
        previous_schema = self._migration_schema_restore
        if previous_schema is None:
            return
        self._migration_schema_restore = None
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            handler = self.handle_database_exceptions()
            await self._run_with_exception_handler(
                handler, cursor.execute, build_set_schema_sql(quote_identifier(previous_schema))
            )
            self._check_pending_exception(handler)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def has_schema(self, schema: str) -> bool:
        """Return whether the schema exists in ``SYSCAT.SCHEMATA``.

        Args:
            schema: Schema name. Unquoted all-lowercase names fold to uppercase.

        Returns:
            True when ``SYSCAT.SCHEMATA`` lists the schema.
        """
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        schema_exists = False
        try:
            handler = self.handle_database_exceptions()
            await self._run_with_exception_handler(
                handler,
                cursor.execute,
                "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?",
                (normalize_identifier(schema, "db2"),),
            )
            self._check_pending_exception(handler)
            row = await self._run_with_exception_handler(handler, cursor.fetchone)
            self._check_pending_exception(handler)
            schema_exists = row is not None
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)
        return schema_exists

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Coerce fetched rows and resolve column names for base driver hooks."""
        description = cursor.description or None
        rows, column_names, _ = collect_rows(
            fetched, description, self._column_name_cache, lowercase=self._lowercase_columns
        )
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Return the normalized affected rowcount from a cursor."""
        return resolve_rowcount(cursor)

    def _should_autocommit(self) -> bool:
        """Return whether statements should auto-commit outside an explicit transaction."""
        return self._autocommit and not self._in_transaction

    def _sync_autocommit_state(self) -> None:
        """Synchronize the mutable cache-hit autocommit box with live transaction state."""
        self._autocommit_box[0] = self._should_autocommit()

    def _set_autocommit_baseline(self, autocommit: bool) -> None:
        """Update the driver's autocommit baseline and refresh the shared cache-hit box."""
        self._autocommit = autocommit
        self._sync_autocommit_state()

    async def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached statement through the compiled pyDRDA async cache-hit executor."""
        wire_sql = self._format_wire_sql(cached.compiled_sql) if self.statement_config.enable_sqlcommenter else None
        if self._cache_hit_executor is None or self._cache_hit_state is None:
            prepared = self._cached_statement(
                sql, params, cached, params, params_are_simple=True, compiled_sql=wire_sql or cached.compiled_sql
            )
            return await self._execute_cached_statement(prepared)
        return await execute_cache_hit_async(
            self.connection, sql, params, cached, self.statement_config, self._cache_hit_state, wire_sql
        )

    async def _release_open_work(self, *, autocommit_baseline: bool) -> None:
        """Roll back work left open before the connection is returned to its pool.

        A transaction started by this driver is always rolled back; on a connection whose
        autocommit baseline is off, any pending unit of work is rolled back as well. A rollback
        failure is logged, closes the connection handle so the pool retires it, and is not raised
        so it never masks an error from the session body.

        Args:
            autocommit_baseline: Autocommit mode the connection was opened in.
        """
        if not self._in_transaction and autocommit_baseline:
            return
        release_error: Exception | None = None
        try:
            await self.rollback()
        except Exception as exc:
            release_error = exc
        if release_error is not None:
            log_with_context(logger, logging.DEBUG, "pydrda.session.rollback_failed", error=str(release_error))
            await force_close_async_connection(self.connection)

    def _connection_in_transaction(self) -> bool:
        """Return whether a transaction remains active on the connection."""
        return self._in_transaction or not self._autocommit


register_driver_profile("pydrda", driver_profile)
