"""IBM Db2 database driver implementation."""

import contextlib
import logging
import sys
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.db2._typing import (
    Db2AsyncCursor,
    Db2AsyncSessionContext,
    Db2Error,
    Db2SyncCursor,
    Db2SyncSessionContext,
    connection_autocommit_enabled,
)
from sqlspec.adapters.db2.core import (
    build_set_schema_sql,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    execute_cache_hit,
    execute_cache_hit_async,
    normalize_execute_many_parameters,
    normalize_execute_parameters,
    resolve_column_names,
    resolve_many_rowcount,
    resolve_rowcount,
)
from sqlspec.adapters.db2.data_dictionary import Db2AsyncDataDictionary, Db2SyncDataDictionary
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import ExecutionResult, cache_hit_hooks_unchanged, validate_savepoint_name
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler, BaseSyncExceptionHandler
from sqlspec.driver._stream import AsyncRowStream, SyncRowStream, rows_to_dicts
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import MissingDependencyError, SQLSpecError, redact_connection_secrets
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
    "Db2AsyncCursor",
    "Db2AsyncDriver",
    "Db2AsyncExceptionHandler",
    "Db2AsyncSessionContext",
    "Db2SyncCursor",
    "Db2SyncDriver",
    "Db2SyncExceptionHandler",
    "Db2SyncSessionContext",
)

logger: Final = get_logger("sqlspec.adapters.db2")


@mypyc_attr(allow_interpreted_subclasses=True)
class Db2SyncExceptionHandler(BaseSyncExceptionHandler):
    """Context manager that maps ``ibm_db_dbi`` errors to SQLSpec exceptions.

    Exceptions that do not come from the driver propagate unchanged.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, cast("type[Exception]", Db2Error)):
            self.pending_exception = create_mapped_exception(exc_val, logger=logger)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=False)
class Db2SyncStreamSource:
    """Native Db2 chunk source backed by cursor.fetchmany()."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql")

    def __init__(self, driver: "Db2SyncDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: Db2SyncCursor | None = None
        self._column_names: list[str] | None = None

    def start(self) -> None:
        cursor_manager = self._driver.with_cursor(self._driver.connection)
        try:
            cursor = cursor_manager.__enter__()
            handler = self._driver.handle_database_exceptions()
            if sys.exc_info()[1] is None:
                with handler:
                    cursor.execute(self._sql, normalize_execute_parameters(self._parameters))
            else:
                self._driver._run_with_exception_handler(
                    handler, cursor.execute, self._sql, normalize_execute_parameters(self._parameters)
                )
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
            column_names = resolve_column_names(
                cursor.description or None, self._driver._column_name_cache, lowercase=self._driver._lowercase_columns
            )
            self._column_names = column_names
        return rows_to_dicts(rows, column_names)

    def close(self, error: bool = False) -> None:
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                cursor_manager.__exit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class Db2SyncDriver(SyncDriverAdapterBase):
    """IBM Db2 database driver."""

    __slots__ = (
        "_column_name_cache",
        "_data_dictionary",
        "_lowercase_columns",
        "_migration_schema_restore",
        "_restore_autocommit",
        "_transaction_active",
    )
    dialect: "DialectType | None" = "db2"

    def __init__(
        self,
        connection: Any,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: Db2SyncDataDictionary | None = None
        self._column_name_cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
        self._lowercase_columns = bool(self.driver_features.get("enable_lowercase_column_names", True))
        self._cache_hit_executor = execute_cache_hit if cache_hit_hooks_unchanged(type(self), Db2SyncDriver) else None
        self._cache_hit_state = (self._column_name_cache, self._lowercase_columns)
        self._transaction_active = False
        self._restore_autocommit = False
        self._migration_schema_restore: str | None = None

    @property
    def data_dictionary(self) -> "Db2SyncDataDictionary":
        """Return the Db2 data dictionary bound to this driver.

        Returns:
            The lazily created data dictionary instance.
        """
        if self._data_dictionary is None:
            self._data_dictionary = Db2SyncDataDictionary()
        return self._data_dictionary

    def prepare_driver_parameters(
        self,
        parameters: Any,
        statement_config: "StatementConfig",
        is_many: bool = False,
        prepared_statement: "SQL | None" = None,
    ) -> Any:
        """Prepare parameters and normalize non-many sequence parameters to tuples for ibm_db_dbi."""
        prepared = super().prepare_driver_parameters(parameters, statement_config, is_many, prepared_statement)
        if not is_many:
            return normalize_execute_parameters(prepared)
        return prepared

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        cursor.execute(sql, normalize_execute_parameters(prepared_parameters))

        if statement.returns_rows():
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(
                fetched_data, description, self._column_name_cache, lowercase=self._lowercase_columns
            )
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        return self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))

    def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)

        prepared_parameters = normalize_execute_many_parameters(prepared_parameters)
        cursor.executemany(sql, cast("Sequence[Any]", prepared_parameters))

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, self.statement_config, strip_trailing_semicolon=True)
        script_params = normalize_execute_parameters(prepared_parameters)

        successful_count = 0
        for stmt in statements:
            cursor.execute(stmt, script_params)
            successful_count += 1
        return self.create_execution_result(
            cursor, statement_count=len(statements), successful_statements=successful_count, is_script_result=True
        )

    def begin(self) -> None:
        """Begin a transaction by turning autocommit off for its duration.

        Does nothing while a transaction started by this driver is active. When the connection
        was in autocommit mode, ``commit()`` and ``rollback()`` switch it back on.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        if self._transaction_active:
            return
        try:
            enabled = connection_autocommit_enabled(self.connection)
            if enabled:
                self.connection.set_autocommit(False)
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to begin Db2 transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._restore_autocommit = enabled
        self._transaction_active = True

    def commit(self) -> None:
        """Commit the current unit of work and restore the autocommit baseline.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        try:
            self.connection.commit()
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to commit Db2 transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._transaction_active = False
        self._restore_connection_autocommit()

    def rollback(self) -> None:
        """Roll back the current unit of work and restore the autocommit baseline.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        rollback_error: BaseException | None = None
        try:
            self.connection.rollback()
        except BaseException as exc:
            rollback_error = exc
        self._transaction_active = False
        if rollback_error is not None:
            try:
                self._restore_connection_autocommit()
            except Exception:
                self._restore_autocommit = False
            if isinstance(rollback_error, Db2Error):
                mapped = create_mapped_exception(rollback_error, logger=logger)
                msg = f"Failed to rollback Db2 transaction: {redact_connection_secrets(str(rollback_error))}"
                error = type(mapped)(msg)
                error.__cause__ = rollback_error
                raise error from rollback_error
            raise rollback_error
        self._restore_connection_autocommit()

    def with_cursor(self, connection: Any) -> "Db2SyncCursor":
        return Db2SyncCursor(connection)

    def handle_database_exceptions(self) -> "Db2SyncExceptionHandler":
        return Db2SyncExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native Db2 row stream backed by cursor.fetchmany()."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return SyncRowStream(Db2SyncStreamSource(self, sql, prepared_parameters, chunk_size))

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
        """Create a transaction savepoint retaining open cursors."""
        self.execute_script(f"SAVEPOINT {validate_savepoint_name(name)} ON ROLLBACK RETAIN CURSORS")

    def set_migration_session_schema(self, schema: str) -> None:
        """Switch the session's current schema, remembering the schema in effect on the first switch.

        Args:
            schema: Schema to make current. Unquoted all-lowercase names fold to uppercase.
        """

        def _set_schema() -> None:
            with self.with_cursor(self.connection) as cursor:
                if self._migration_schema_restore is None:
                    cursor.execute("VALUES CURRENT SCHEMA")
                    row = cursor.fetchone()
                    if row is not None and row[0] is not None:
                        self._migration_schema_restore = str(row[0])
                cursor.execute(build_set_schema_sql(schema))

        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                _set_schema()
        else:
            self._run_with_exception_handler(handler, _set_schema)
        self._check_pending_exception(handler)

    def reset_migration_session_schema(self) -> None:
        """Restore the current schema captured by ``set_migration_session_schema``.

        The captured schema is quoted before passing to ``build_set_schema_sql``
        to preserve lowercase or mixed-case catalog schema names from being folded
        to uppercase.
        """
        previous_schema = self._migration_schema_restore
        if previous_schema is None:
            return
        self._migration_schema_restore = None

        def _reset_schema() -> None:
            with self.with_cursor(self.connection) as cursor:
                cursor.execute(build_set_schema_sql(quote_identifier(previous_schema)))

        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                _reset_schema()
        else:
            self._run_with_exception_handler(handler, _reset_schema)
        self._check_pending_exception(handler)

    def has_schema(self, schema: str) -> bool:
        """Return whether the schema exists in the catalog.

        Args:
            schema: Schema name. Unquoted all-lowercase names fold to uppercase.

        Returns:
            True when ``SYSCAT.SCHEMATA`` lists the schema.
        """

        def _check_schema() -> bool:
            with self.with_cursor(self.connection) as cursor:
                cursor.execute(
                    "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?", (normalize_identifier(schema, "db2"),)
                )
                return cursor.fetchone() is not None

        exists = False
        handler = self.handle_database_exceptions()
        if sys.exc_info()[1] is None:
            with handler:
                exists = _check_schema()
        else:
            exists = bool(self._run_with_exception_handler(handler, _check_schema))
        self._check_pending_exception(handler)
        return exists

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        column_names = resolve_column_names(
            cursor.description or None, self._column_name_cache, lowercase=self._lowercase_columns
        )
        return fetched, column_names, len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached statement through the compiled Db2 cache-hit executor."""
        wire_sql = self._format_wire_sql(cached.compiled_sql) if self.statement_config.enable_sqlcommenter else None
        return execute_cache_hit(
            self.connection, sql, params, cached, self.statement_config, self._cache_hit_state, wire_sql
        )

    def _release_open_work(self, *, autocommit_baseline: bool) -> None:
        """Roll back work left open before the connection is returned to its pool.

        A transaction started by this driver is always rolled back; on a connection whose
        autocommit baseline is off, any pending unit of work is rolled back as well. A rollback
        failure is logged, closes the connection handle so the pool retires it, and is not raised
        so it never masks an error from the session body.

        Args:
            autocommit_baseline: Autocommit mode the connection was opened in.
        """
        if not self._transaction_active and autocommit_baseline:
            return
        try:
            self.rollback()
        except SQLSpecError as exc:
            log_with_context(logger, logging.DEBUG, "db2.session.rollback_failed", error=str(exc))
            with contextlib.suppress(Exception):
                self.connection.close()

    def _restore_connection_autocommit(self) -> None:
        """Switch autocommit back on when ``begin()`` turned it off.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        if not self._restore_autocommit:
            return
        try:
            self.connection.set_autocommit(True)
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to restore Db2 autocommit: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._restore_autocommit = False

    def _connection_in_transaction(self) -> bool:
        """Return whether a transaction remains active on the connection."""
        if self._transaction_active:
            return True
        if self._restore_autocommit:
            return False
        try:
            return not connection_autocommit_enabled(self.connection)
        except (MissingDependencyError, Db2Error, AttributeError, KeyError, TypeError, ValueError):
            return False


@mypyc_attr(allow_interpreted_subclasses=True)
class Db2AsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Async context manager that maps ``ibm_db_dbi`` errors to SQLSpec exceptions.

    Exceptions that do not come from the driver propagate unchanged.
    """

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if isinstance(exc_val, cast("type[Exception]", Db2Error)):
            self.pending_exception = create_mapped_exception(exc_val, logger=logger)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=False)
class Db2AsyncStreamSource:
    """Native async Db2 chunk source backed by ``AsyncCursor.fetchmany()``."""

    __slots__ = ("_chunk_size", "_column_names", "_cursor_manager", "_driver", "_parameters", "_sql")

    def __init__(self, driver: "Db2AsyncDriver", sql: str, parameters: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._cursor_manager: Db2AsyncCursor | None = None
        self._column_names: list[str] | None = None

    async def start(self) -> None:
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
        cursor_manager = self._cursor_manager
        if cursor_manager is None or cursor_manager.cursor is None:
            return []
        cursor = cursor_manager.cursor
        handler = self._driver.handle_database_exceptions()
        rows = await self._driver._run_with_exception_handler(handler, cursor.fetchmany, self._chunk_size)
        self._driver._check_pending_exception(handler)
        if not rows:
            return []
        column_names = self._column_names
        if column_names is None:
            column_names = resolve_column_names(
                cursor.description or None, self._driver._column_name_cache, lowercase=self._driver._lowercase_columns
            )
            self._column_names = column_names
        return rows_to_dicts(rows, column_names)

    async def close(self, error: bool = False) -> None:
        cursor_manager = self._cursor_manager
        self._cursor_manager = None
        if cursor_manager is not None:
            with contextlib.suppress(Exception):
                await cursor_manager.__aexit__(None, None, None)


@mypyc_attr(allow_interpreted_subclasses=True)
class Db2AsyncDriver(AsyncDriverAdapterBase):
    """IBM Db2 async database driver over ``ibm_db_dbi.AsyncConnection``."""

    __slots__ = (
        "_column_name_cache",
        "_data_dictionary",
        "_lowercase_columns",
        "_migration_schema_restore",
        "_restore_autocommit",
        "_transaction_active",
    )
    dialect: "DialectType | None" = "db2"

    def __init__(
        self,
        connection: Any,
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: Db2AsyncDataDictionary | None = None
        self._column_name_cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
        self._lowercase_columns = bool(self.driver_features.get("enable_lowercase_column_names", True))
        self._cache_hit_executor = (
            execute_cache_hit_async if cache_hit_hooks_unchanged(type(self), Db2AsyncDriver) else None
        )
        self._cache_hit_state = (self._column_name_cache, self._lowercase_columns)
        self._transaction_active = False
        self._restore_autocommit = False
        self._migration_schema_restore: str | None = None

    @property
    def data_dictionary(self) -> "Db2AsyncDataDictionary":
        """Return the Db2 async data dictionary bound to this driver.

        Returns:
            The lazily created data dictionary instance.
        """
        if self._data_dictionary is None:
            self._data_dictionary = Db2AsyncDataDictionary()
        return self._data_dictionary

    def prepare_driver_parameters(
        self,
        parameters: Any,
        statement_config: "StatementConfig",
        is_many: bool = False,
        prepared_statement: "SQL | None" = None,
    ) -> Any:
        """Prepare parameters and normalize non-many sequence parameters to tuples for ibm_db_dbi."""
        prepared = super().prepare_driver_parameters(parameters, statement_config, is_many, prepared_statement)
        if not is_many:
            return normalize_execute_parameters(prepared)
        return prepared

    async def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        await cursor.execute(sql, normalize_execute_parameters(prepared_parameters))

        if statement.returns_rows():
            fetched_data = await cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(
                fetched_data, description, self._column_name_cache, lowercase=self._lowercase_columns
            )
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        return self.create_execution_result(cursor, rowcount_override=resolve_rowcount(cursor))

    async def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)

        prepared_parameters = normalize_execute_many_parameters(prepared_parameters)
        await cursor.executemany(sql, cast("Sequence[Any]", prepared_parameters))

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        bound_statements = self._bound_script_statements(statement)
        if bound_statements is not None:
            return await self._dispatch_bound_script(cursor, bound_statements)

        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        statements = self.split_script_statements(sql, self.statement_config, strip_trailing_semicolon=True)
        script_params = normalize_execute_parameters(prepared_parameters)

        successful_count = 0
        for stmt in statements:
            await cursor.execute(stmt, script_params)
            successful_count += 1
        return self.create_execution_result(
            cursor, statement_count=len(statements), successful_statements=successful_count, is_script_result=True
        )

    async def begin(self) -> None:
        """Begin a transaction by turning autocommit off for its duration.

        Does nothing while a transaction started by this driver is active. When the connection
        was in autocommit mode, ``commit()`` and ``rollback()`` switch it back on.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        if self._transaction_active:
            return
        try:
            enabled = connection_autocommit_enabled(self.connection)
            if enabled:
                await self.connection.set_autocommit(False)
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to begin Db2 transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._restore_autocommit = enabled
        self._transaction_active = True

    async def commit(self) -> None:
        """Commit the current unit of work and restore the autocommit baseline.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        try:
            await self.connection.commit()
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to commit Db2 transaction: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._transaction_active = False
        await self._restore_connection_autocommit()

    async def rollback(self) -> None:
        """Roll back the current unit of work and restore the autocommit baseline.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        rollback_error: BaseException | None = None
        try:
            await self.connection.rollback()
        except BaseException as exc:
            rollback_error = exc
        self._transaction_active = False
        if rollback_error is not None:
            try:
                await self._restore_connection_autocommit()
            except Exception:
                self._restore_autocommit = False
            if isinstance(rollback_error, Db2Error):
                mapped = create_mapped_exception(rollback_error, logger=logger)
                msg = f"Failed to rollback Db2 transaction: {redact_connection_secrets(str(rollback_error))}"
                error = type(mapped)(msg)
                error.__cause__ = rollback_error
                raise error from rollback_error
            raise rollback_error
        await self._restore_connection_autocommit()

    def with_cursor(self, connection: Any) -> "Db2AsyncCursor":
        return Db2AsyncCursor(connection)

    def handle_database_exceptions(self) -> "Db2AsyncExceptionHandler":
        return Db2AsyncExceptionHandler()

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native Db2 row stream backed by ``AsyncCursor.fetchmany()``."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, self.statement_config)
        return AsyncRowStream(Db2AsyncStreamSource(self, sql, prepared_parameters, chunk_size))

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
        """Create a transaction savepoint retaining open cursors."""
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
                if row is not None and row[0] is not None:
                    self._migration_schema_restore = str(row[0])
            await self._run_with_exception_handler(handler, cursor.execute, build_set_schema_sql(schema))
            self._check_pending_exception(handler)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def reset_migration_session_schema(self) -> None:
        """Restore the current schema captured by ``set_migration_session_schema``.

        The captured schema is quoted before passing to ``build_set_schema_sql``
        to preserve lowercase or mixed-case catalog schema names from being folded
        to uppercase.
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
        """Return whether the schema exists in the catalog.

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
        column_names = resolve_column_names(
            cursor.description or None, self._column_name_cache, lowercase=self._lowercase_columns
        )
        return fetched, column_names, len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    async def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        """Execute a cached statement through the compiled Db2 async cache-hit executor."""
        wire_sql = self._format_wire_sql(cached.compiled_sql) if self.statement_config.enable_sqlcommenter else None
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
        if not self._transaction_active and autocommit_baseline:
            return
        release_error: SQLSpecError | None = None
        try:
            await self.rollback()
        except SQLSpecError as exc:
            release_error = exc
        if release_error is not None:
            log_with_context(logger, logging.DEBUG, "db2.session.rollback_failed", error=str(release_error))
            with contextlib.suppress(Exception):
                await self.connection.close()

    async def _restore_connection_autocommit(self) -> None:
        """Switch autocommit back on when ``begin()`` turned it off.

        Raises:
            SQLSpecError: When the driver reports an error.
        """
        if not self._restore_autocommit:
            return
        try:
            await self.connection.set_autocommit(True)
        except Db2Error as exc:
            mapped = create_mapped_exception(exc, logger=logger)
            msg = f"Failed to restore Db2 autocommit: {redact_connection_secrets(str(exc))}"
            error = type(mapped)(msg)
            error.__cause__ = exc
            raise error from exc
        self._restore_autocommit = False

    def _connection_in_transaction(self) -> bool:
        """Return whether a transaction remains active on the connection."""
        if self._transaction_active:
            return True
        if self._restore_autocommit:
            return False
        try:
            return not connection_autocommit_enabled(self.connection)
        except (MissingDependencyError, Db2Error, AttributeError, KeyError, TypeError, ValueError):
            return False


register_driver_profile("db2", driver_profile)
