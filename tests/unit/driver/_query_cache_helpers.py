"""Shared helpers and test doubles for SQL query cache unit tests."""

from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.core import (
    SQL,
    OperationProfile,
    OperationType,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
)
from sqlspec.core.cache import CachedQuery
from sqlspec.driver import BaseAsyncExceptionHandler, BaseSyncExceptionHandler, ExecutionResult
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._sync import SyncDriverAdapterBase

__all__ = (
    "BaseAsyncRawSelectDriver",
    "BaseSyncRawSelectDriver",
    "ExternalAsyncCursor",
    "ExternalAsyncDriver",
    "ExternalSyncCursor",
    "ExternalSyncDriver",
    "NoopAsyncExceptionHandler",
    "NoopSyncExceptionHandler",
    "cached_async_cursor_ctx",
    "cached_sync_cursor_ctx",
    "make_cached",
    "make_raw_async_driver",
    "make_raw_sync_driver",
)


class NoopSyncExceptionHandler(BaseSyncExceptionHandler):
    """Minimal sync exception handler that never suppresses errors."""

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = (exc_type, exc_val)
        return False


class NoopAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Minimal async exception handler that never suppresses errors."""

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = (exc_type, exc_val)
        return False


class ExternalSyncCursor:
    """Minimal recording synchronous DB-API cursor double."""

    def __init__(self, rowcount: int, lastrowid: Any, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self._rows = rows or []
        self.executed: list[tuple[str, Any]] = []

    def execute(self, sql: str, params: Any = None) -> None:
        """Record an executed SQL statement and parameters."""
        self.executed.append((sql, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return a copy of the configured rows."""
        return list(self._rows)


class ExternalAsyncCursor:
    """Minimal recording asynchronous DB-API cursor double."""

    def __init__(self, rowcount: int, lastrowid: Any, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self._rows = rows or []
        self.executed: list[tuple[str, Any]] = []

    async def execute(self, sql: str, params: Any = None) -> None:
        """Record an executed SQL statement and parameters."""
        self.executed.append((sql, params))

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return a copy of the configured rows."""
        return list(self._rows)


class ExternalSyncDriver(SyncDriverAdapterBase):
    """Minimal synchronous external adapter implementing the abstract driver surface."""

    dialect = "sqlite"

    def __init__(
        self,
        connection: Any,
        *,
        cursor: Any | None = None,
        fallback_rowcount: int = 1,
        fallback_last_id: int | str | None = None,
    ) -> None:
        config = StatementConfig(
            dialect="sqlite",
            enable_caching=True,
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.QMARK,
                supported_execution_parameter_styles={ParameterStyle.QMARK},
            ),
        )
        super().__init__(connection=connection, statement_config=config)
        self._cursor = cursor
        self._fallback_rowcount = fallback_rowcount
        self._fallback_last_id = fallback_last_id
        self.cursor_used = 0
        self.dispatch_calls = 0

    @property
    def data_dictionary(self) -> Any:
        """Return a placeholder data dictionary."""
        return cast("Any", None)

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any, None, None]:
        """Yield the configured cursor or connection double."""
        self.cursor_used += 1
        yield connection if self._cursor is None else self._cursor

    def handle_database_exceptions(self) -> NoopSyncExceptionHandler:
        """Return a non-suppressing exception handler."""
        return NoopSyncExceptionHandler()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Return fetched rows with a single ``v`` column."""
        _ = cursor
        return fetched, ["v"], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Return non-negative cursor rowcount or zero."""
        return int(cursor.rowcount) if isinstance(cursor.rowcount, int) and cursor.rowcount >= 0 else 0

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return synthetic SELECT or DML execution results."""
        self.dispatch_calls += 1
        self._compiled_sql(statement, self.statement_config)
        if statement.returns_rows():
            return self.create_execution_result(
                cursor,
                selected_data=[(1,)],
                column_names=["v"],
                data_row_count=1,
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=self._fallback_rowcount, last_inserted_id=self._fallback_last_id
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return a synthetic execute-many execution result."""
        _ = statement
        return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return a synthetic script execution result."""
        _ = statement
        return self.create_execution_result(cursor, statement_count=1, successful_statements=1, is_script_result=True)

    def begin(self) -> None:
        """No-op transaction begin."""

    def commit(self) -> None:
        """No-op transaction commit."""

    def rollback(self) -> None:
        """No-op transaction rollback."""

    def _connection_in_transaction(self) -> bool:
        return False


class ExternalAsyncDriver(AsyncDriverAdapterBase):
    """Minimal asynchronous external adapter implementing the abstract driver surface."""

    dialect = "sqlite"

    def __init__(
        self,
        connection: Any,
        *,
        cursor: Any | None = None,
        fallback_rowcount: int = 1,
        fallback_last_id: int | str | None = None,
    ) -> None:
        config = StatementConfig(
            dialect="sqlite",
            enable_caching=True,
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.QMARK,
                supported_execution_parameter_styles={ParameterStyle.QMARK},
            ),
        )
        super().__init__(connection=connection, statement_config=config)
        self._cursor = cursor
        self._fallback_rowcount = fallback_rowcount
        self._fallback_last_id = fallback_last_id
        self.cursor_used = 0
        self.dispatch_calls = 0

    @property
    def data_dictionary(self) -> Any:
        """Return a placeholder data dictionary."""
        return cast("Any", None)

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any, None]:
        """Yield the configured cursor or connection double."""
        self.cursor_used += 1
        yield connection if self._cursor is None else self._cursor

    def handle_database_exceptions(self) -> NoopAsyncExceptionHandler:
        """Return a non-suppressing exception handler."""
        return NoopAsyncExceptionHandler()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Return fetched rows with a single ``v`` column."""
        _ = cursor
        return fetched, ["v"], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Return non-negative cursor rowcount or zero."""
        return int(cursor.rowcount) if isinstance(cursor.rowcount, int) and cursor.rowcount >= 0 else 0

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return synthetic SELECT or DML execution results."""
        self.dispatch_calls += 1
        self._compiled_sql(statement, self.statement_config)
        if statement.returns_rows():
            return self.create_execution_result(
                cursor,
                selected_data=[(1,)],
                column_names=["v"],
                data_row_count=1,
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=self._fallback_rowcount, last_inserted_id=self._fallback_last_id
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return a synthetic execute-many execution result."""
        _ = statement
        return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Return a synthetic script execution result."""
        _ = statement
        return self.create_execution_result(cursor, statement_count=1, successful_statements=1, is_script_result=True)

    async def begin(self) -> None:
        """No-op transaction begin."""

    async def commit(self) -> None:
        """No-op transaction commit."""

    async def rollback(self) -> None:
        """No-op transaction rollback."""

    def _connection_in_transaction(self) -> bool:
        return False


class BaseSyncRawSelectDriver(SqliteDriver):
    """SQLite sync driver subclass exercising base raw-select dispatch without adapter executors."""

    _execute_cache_hit = SyncDriverAdapterBase._execute_cache_hit
    _execute_cache_hit_with_cursor = SyncDriverAdapterBase._execute_cache_hit_with_cursor

    def __init__(self, connection: Any, statement_config: StatementConfig) -> None:
        super().__init__(connection=connection, statement_config=statement_config)
        self._cache_hit_executor = None
        self._raw_select_executor = None


class BaseAsyncRawSelectDriver(AiosqliteDriver):
    """Aiosqlite driver subclass exercising base raw-select dispatch without adapter executors."""

    _execute_cache_hit = AsyncDriverAdapterBase._execute_cache_hit
    _execute_cache_hit_with_cursor = AsyncDriverAdapterBase._execute_cache_hit_with_cursor

    def __init__(self, connection: Any, statement_config: StatementConfig) -> None:
        super().__init__(connection=connection, statement_config=statement_config)
        self._cache_hit_executor = None
        self._raw_select_executor = None


def make_cached(
    compiled_sql: str = "SELECT 1",
    param_count: int = 0,
    operation_type: OperationType = "SELECT",
    operation_profile: OperationProfile | None = None,
    parameter_profile: ParameterProfile | None = None,
    processed_state: ProcessedState | None = None,
    input_named_parameters: tuple[str, ...] = (),
) -> CachedQuery:
    """Build a ``CachedQuery`` fixture entry with sensible defaults."""
    if operation_profile is None:
        operation_profile = OperationProfile(returns_rows=True, modifies_rows=False)
    if processed_state is None:
        processed_state = ProcessedState(
            compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type
        )
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=parameter_profile or ParameterProfile(),
        input_named_parameters=input_named_parameters,
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=operation_profile,
        param_count=param_count,
        processed_state=processed_state,
    )


@contextmanager
def cached_sync_cursor_ctx(
    sqlite_sync_driver: Any, monkeypatch: Any
) -> Generator[tuple[Any, Any, list[str], Mock], None, None]:
    """Patch a sync SQLite driver with a traceable cursor double for cache-hit tests."""
    raw_cursor = sqlite_sync_driver.connection.cursor()
    cursor = Mock(spec=["execute", "fetchall", "rowcount", "description"])
    cursor.rowcount = 0

    def execute(sql: str, params: Any = ()) -> None:
        raw_cursor.execute(sql, params)
        cursor.description = raw_cursor.description
        cursor.rowcount = raw_cursor.rowcount

    cursor.execute = Mock(side_effect=execute)
    cursor.fetchall = raw_cursor.fetchall

    @contextmanager
    def with_cursor(_connection: Any) -> Generator[Any, None, None]:
        yield cursor

    dispatch = sqlite_sync_driver.dispatch_execute
    fallback = Mock(side_effect=lambda _cursor, statement: dispatch(raw_cursor, statement))
    monkeypatch.setattr(sqlite_sync_driver, "with_cursor", with_cursor)
    monkeypatch.setattr(sqlite_sync_driver, "dispatch_execute", fallback)
    statements: list[str] = []
    sqlite_sync_driver.connection.set_trace_callback(statements.append)
    try:
        yield sqlite_sync_driver, cursor, statements, fallback
    finally:
        sqlite_sync_driver.connection.set_trace_callback(None)
        raw_cursor.close()


@contextmanager
def cached_async_cursor_ctx(
    sqlite_sync_driver: Any, aiosqlite_async_driver: Any, monkeypatch: Any
) -> Generator[tuple[Any, Any, list[str], AsyncMock], None, None]:
    """Patch an async SQLite driver with a traceable cursor double for cache-hit tests."""
    raw_cursor = sqlite_sync_driver.connection.cursor()
    cursor = Mock(spec=["execute", "fetchall", "rowcount", "description"])
    cursor.rowcount = 0

    def execute(sql: str, params: Any = ()) -> None:
        raw_cursor.execute(sql, params)
        cursor.description = raw_cursor.description
        cursor.rowcount = raw_cursor.rowcount

    cursor.execute = Mock(side_effect=execute)
    cursor.fetchall = raw_cursor.fetchall

    @asynccontextmanager
    async def with_cursor(_connection: Any) -> AsyncGenerator[Any, None]:
        yield cursor

    async def dispatch(_cursor: Any, statement: SQL) -> Any:
        return sqlite_sync_driver.dispatch_execute(raw_cursor, statement)

    fallback = AsyncMock(side_effect=dispatch)
    monkeypatch.setattr(aiosqlite_async_driver, "with_cursor", with_cursor)
    monkeypatch.setattr(aiosqlite_async_driver, "dispatch_execute", fallback)
    statements: list[str] = []
    sqlite_sync_driver.connection.set_trace_callback(statements.append)
    try:
        yield aiosqlite_async_driver, cursor, statements, fallback
    finally:
        sqlite_sync_driver.connection.set_trace_callback(None)
        raw_cursor.close()


def make_raw_sync_driver(base_driver: SqliteDriver) -> BaseSyncRawSelectDriver:
    """Create a seeded sync driver configured to test base raw-select dispatch."""
    driver = BaseSyncRawSelectDriver(connection=base_driver.connection, statement_config=base_driver.statement_config)
    driver._stmt_cache_enabled = True
    driver.execute("CREATE TABLE raw_items (id INTEGER PRIMARY KEY, name TEXT, score TEXT)")
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", "42"))
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (2, "beta", None))
    driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (3, "gamma", "99"))
    return driver


async def make_raw_async_driver(base_driver: AiosqliteDriver) -> BaseAsyncRawSelectDriver:
    """Create a seeded async driver configured to test base raw-select dispatch."""
    driver = BaseAsyncRawSelectDriver(connection=base_driver.connection, statement_config=base_driver.statement_config)
    driver._stmt_cache_enabled = True
    await driver.execute("CREATE TABLE raw_items (id INTEGER PRIMARY KEY, name TEXT, score TEXT)")
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", "42"))
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (2, "beta", None))
    await driver.execute("INSERT INTO raw_items (id, name, score) VALUES (?, ?, ?)", (3, "gamma", "99"))
    return driver
