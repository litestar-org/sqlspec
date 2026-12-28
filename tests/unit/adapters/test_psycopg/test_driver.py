"""Unit tests for psycopg driver transaction behavior."""

import inspect
from asyncio import CancelledError
from contextlib import nullcontext
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock

import psycopg
import pytest
from psycopg.types.json import Json, Jsonb

from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.psycopg.driver import (
    PsycopgAsyncDriver,
    PsycopgSyncDriver,
    _psycopg_prepare_pipeline_operations,  # pyright: ignore[reportPrivateUsage]
)
from sqlspec.core import SQL
from sqlspec.core.cache import clear_all_caches
from sqlspec.core.stack import StatementStack
from sqlspec.exceptions import SerializationConflictError, SQLSpecError, UniqueViolationError
from sqlspec.typing import Empty

if TYPE_CHECKING:
    from sqlspec.adapters.psycopg._typing import PsycopgAsyncConnection, PsycopgSyncConnection


@pytest.mark.parametrize("error", [None, ValueError("session failed"), CancelledError("session cancelled")])
def test_psycopg_sync_session_forwards_pool_exit_exception(error: BaseException | None) -> None:
    pool = MagicMock()
    pool_context = pool.connection.return_value
    pool_context.__exit__.return_value = False
    config = PsycopgSyncConfig(connection_instance=pool)

    with pytest.raises(type(error)) if error is not None else nullcontext():
        with config.provide_session():
            if error is not None:
                raise error

    pool_context.__exit__.assert_called_once_with(
        type(error) if error is not None else None, error, error.__traceback__ if error is not None else None
    )


@pytest.mark.parametrize("error", [None, ValueError("session failed"), CancelledError("session cancelled")])
async def test_psycopg_async_session_forwards_pool_exit_exception(error: BaseException | None) -> None:
    pool = MagicMock()
    pool_context = pool.connection.return_value
    pool_context.__aenter__ = AsyncMock(return_value=MagicMock())
    pool_context.__aexit__ = AsyncMock(return_value=False)
    config = PsycopgAsyncConfig(connection_instance=pool)

    with pytest.raises(type(error)) if error is not None else nullcontext():
        async with config.provide_session():
            if error is not None:
                raise error

    pool_context.__aexit__.assert_awaited_once_with(
        type(error) if error is not None else None, error, error.__traceback__ if error is not None else None
    )


def test_psycopg_sync_session_in_except_handler_exits_successfully() -> None:
    pool = MagicMock()
    config = PsycopgSyncConfig(connection_instance=pool)

    try:
        raise ValueError("previous operation failed")
    except ValueError:
        with config.provide_session():
            pass

    pool.connection.return_value.__exit__.assert_called_once_with(None, None, None)


async def test_psycopg_async_session_in_except_handler_exits_successfully() -> None:
    pool = MagicMock()
    config = PsycopgAsyncConfig(connection_instance=pool)

    try:
        raise ValueError("previous operation failed")
    except ValueError:
        async with config.provide_session():
            pass

    pool.connection.return_value.__aexit__.assert_awaited_once_with(None, None, None)


class _SyncTransactionConnection:
    def __init__(
        self,
        *,
        autocommit: bool = True,
        begin_error: Exception | None = None,
        commit_error: Exception | None = None,
        rollback_error: Exception | None = None,
        restore_error: Exception | None = None,
        transaction_status: int = 0,
    ) -> None:
        self._autocommit = autocommit
        self.autocommit_calls: list[bool] = []
        self.begin_error = begin_error
        self.commit_calls = 0
        self.commit_error = commit_error
        self.info = SimpleNamespace(transaction_status=transaction_status)
        self.restore_error = restore_error
        self.rollback_calls = 0
        self.rollback_error = rollback_error

    @property
    def autocommit(self) -> bool:
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self.autocommit_calls.append(value)
        error = self.begin_error if value is False else self.restore_error
        if error is not None:
            raise error
        self._autocommit = value

    def commit(self) -> None:
        self.commit_calls += 1
        if self.commit_error is not None:
            raise self.commit_error

    def rollback(self) -> None:
        self.rollback_calls += 1
        self.info.transaction_status = 0
        if self.rollback_error is not None:
            raise self.rollback_error


class _AsyncTransactionConnection:
    def __init__(
        self,
        *,
        autocommit: bool = True,
        begin_error: Exception | None = None,
        commit_error: Exception | None = None,
        rollback_error: Exception | None = None,
        restore_error: Exception | None = None,
        transaction_status: int = 0,
    ) -> None:
        self.autocommit = autocommit
        self.autocommit_calls: list[bool] = []
        self.begin_error = begin_error
        self.commit_calls = 0
        self.commit_error = commit_error
        self.info = SimpleNamespace(transaction_status=transaction_status)
        self.restore_error = restore_error
        self.rollback_calls = 0
        self.rollback_error = rollback_error

    async def set_autocommit(self, value: bool) -> None:
        self.autocommit_calls.append(value)
        error = self.begin_error if value is False else self.restore_error
        if error is not None:
            raise error
        self.autocommit = value

    async def commit(self) -> None:
        self.commit_calls += 1
        if self.commit_error is not None:
            raise self.commit_error

    async def rollback(self) -> None:
        self.rollback_calls += 1
        self.info.transaction_status = 0
        if self.rollback_error is not None:
            raise self.rollback_error


def _sync_driver(connection: _SyncTransactionConnection) -> PsycopgSyncDriver:
    return PsycopgSyncDriver(cast("PsycopgSyncConnection", connection))


def _async_driver(connection: _AsyncTransactionConnection) -> PsycopgAsyncDriver:
    return PsycopgAsyncDriver(cast("PsycopgAsyncConnection", connection))


def test_sync_transaction_state_is_inactive_initially() -> None:
    driver = _sync_driver(_SyncTransactionConnection())

    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]


async def test_async_transaction_state_is_inactive_initially() -> None:
    driver = _async_driver(_AsyncTransactionConnection())

    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("method_name", ["begin", "commit", "rollback"])
def test_sync_transaction_control_propagates_non_native_errors(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": RuntimeError("internal bug")}
    driver = _sync_driver(_SyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="internal bug"):
        getattr(driver, method_name)()


@pytest.mark.parametrize("method_name", ["begin", "commit", "rollback"])
def test_sync_transaction_control_wraps_native_errors(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": psycopg.Error("native failure")}
    driver = _sync_driver(_SyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]

    with pytest.raises(SQLSpecError, match=f"Failed to {method_name} transaction"):
        getattr(driver, method_name)()


@pytest.mark.parametrize("method_name", ["begin", "commit", "rollback"])
async def test_async_transaction_control_propagates_non_native_errors(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": RuntimeError("internal bug")}
    driver = _async_driver(_AsyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="internal bug"):
        await getattr(driver, method_name)()


@pytest.mark.parametrize("method_name", ["begin", "commit", "rollback"])
async def test_async_transaction_control_wraps_native_errors(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": psycopg.Error("native failure")}
    driver = _async_driver(_AsyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]

    with pytest.raises(SQLSpecError, match=f"Failed to {method_name} transaction"):
        await getattr(driver, method_name)()


@pytest.mark.parametrize("autocommit", [True, False])
def test_sync_commit_restores_only_changed_autocommit(autocommit: bool) -> None:
    connection = _SyncTransactionConnection(autocommit=autocommit)
    driver = _sync_driver(connection)

    driver.begin()
    driver.commit()

    assert connection.autocommit_calls == ([False, True] if autocommit else [])
    assert connection.autocommit is autocommit
    assert driver._connection_in_transaction() is False  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("autocommit", [True, False])
async def test_async_commit_restores_only_changed_autocommit(autocommit: bool) -> None:
    connection = _AsyncTransactionConnection(autocommit=autocommit)
    driver = _async_driver(connection)

    await driver.begin()
    await driver.commit()

    assert connection.autocommit_calls == ([False, True] if autocommit else [])
    assert connection.autocommit is autocommit
    assert driver._connection_in_transaction() is False  # pyright: ignore[reportPrivateUsage]


def test_sync_rollback_restores_changed_autocommit() -> None:
    connection = _SyncTransactionConnection()
    driver = _sync_driver(connection)

    driver.begin()
    driver.rollback()

    assert connection.autocommit_calls == [False, True]
    assert connection.autocommit is True


async def test_async_rollback_restores_changed_autocommit() -> None:
    connection = _AsyncTransactionConnection()
    driver = _async_driver(connection)

    await driver.begin()
    await driver.rollback()

    assert connection.autocommit_calls == [False, True]
    assert connection.autocommit is True


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    ("query", "parameters", "wire_sql"),
    [
        ("SELECT '100%' AS value", (), "SELECT '100%' AS value"),
        ("SELECT 10 % 3 AS value", (), "SELECT 10 % 3 AS value"),
        ("SELECT %s AS value WHERE '100%' LIKE '100%'", (1,), "SELECT %s AS value WHERE '100%%' LIKE '100%%'"),
        ("SELECT %s AS value WHERE 'a%%b' LIKE 'a%%b'", (1,), "SELECT %s AS value WHERE 'a%%b' LIKE 'a%%b'"),
        ("SELECT ? AS value WHERE 'a%%b' LIKE 'a%%b'", (1,), "SELECT %s AS value WHERE 'a%%%%b' LIKE 'a%%%%b'"),
        ("SELECT $1 AS value WHERE 'axb' LIKE '%x%'", (1,), "SELECT %s AS value WHERE 'axb' LIKE '%%x%%'"),
        ("SELECT $1 AS value WHERE 10 % 3 = 1", (1,), "SELECT %s AS value WHERE 10 %% 3 = 1"),
        (
            "SELECT %s AS value WHERE 10 %% 3 = 1 AND 'a%' <> '%s'",
            (1,),
            "SELECT %s AS value WHERE 10 %% 3 = 1 AND 'a%%' <> '%%s'",
        ),
    ],
)
async def test_cached_percent_sql_preserves_native_binding(
    is_async: bool, query: str, parameters: tuple[int, ...], wire_sql: str
) -> None:
    """Cached and uncached execution apply percent escaping only with native parameters."""
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="value", type_code=23)]
    cursor.rowcount = 1
    if is_async:
        cursor.execute = AsyncMock()
        cursor.fetchall = AsyncMock(return_value=[(1,)])
        cursor.close = AsyncMock()
    else:
        cursor.fetchall.return_value = [(1,)]
    connection = MagicMock()
    connection.cursor.return_value = cursor
    driver = PsycopgAsyncDriver(connection) if is_async else PsycopgSyncDriver(connection)

    for _ in range(2):
        result = driver.execute(query, *parameters)
        if inspect.isawaitable(result):
            result = await result
        assert result.get_data() == [{"value": 1}]

    assert [call.args[0] for call in cursor.execute.call_args_list] == [wire_sql, wire_sql]
    bound = [tuple(call.args[1]) if len(call.args) > 1 else () for call in cursor.execute.call_args_list]
    assert bound == [parameters, parameters]


def test_psycopg_sync_stream_source_runs_with_exception_handler() -> None:
    """PsycopgSyncStreamSource delegates to _run_with_exception_handler inside active except block."""
    from sqlspec.adapters.psycopg.core import PsycopgSyncStreamSource

    connection = MagicMock()
    driver = PsycopgSyncDriver(connection=connection)
    source = PsycopgSyncStreamSource(driver, "SELECT 1", (), 10)

    try:
        raise ValueError("ambient error")
    except ValueError:
        source.start()

    assert source._cursor is not None
    assert driver._connection_in_transaction() is False  # pyright: ignore[reportPrivateUsage]


def test_sync_begin_is_idempotent_for_logically_owned_transaction() -> None:
    connection = _SyncTransactionConnection()
    driver = _sync_driver(connection)

    driver.begin()
    driver.begin()

    assert connection.autocommit_calls == [False]
    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


async def test_async_begin_is_idempotent_for_logically_owned_transaction() -> None:
    connection = _AsyncTransactionConnection()
    driver = _async_driver(connection)

    await driver.begin()
    await driver.begin()

    assert connection.autocommit_calls == [False]
    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


def test_sync_begin_is_idempotent_for_libpq_owned_transaction() -> None:
    connection = _SyncTransactionConnection(transaction_status=2)
    driver = _sync_driver(connection)

    driver.begin()

    assert connection.autocommit_calls == []
    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]


async def test_async_begin_is_idempotent_for_libpq_owned_transaction() -> None:
    connection = _AsyncTransactionConnection(transaction_status=2)
    driver = _async_driver(connection)

    await driver.begin()

    assert connection.autocommit_calls == []
    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]


def test_sync_begin_failure_preserves_inactive_state() -> None:
    driver = _sync_driver(_SyncTransactionConnection(begin_error=psycopg.Error("setter failed")))

    with pytest.raises(SQLSpecError, match="Failed to begin transaction"):
        driver.begin()

    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]


async def test_async_begin_failure_preserves_inactive_state() -> None:
    driver = _async_driver(_AsyncTransactionConnection(begin_error=psycopg.Error("setter failed")))

    with pytest.raises(SQLSpecError, match="Failed to begin transaction"):
        await driver.begin()

    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("method_name", ["commit", "rollback"])
def test_sync_native_completion_failure_preserves_transaction_state(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": psycopg.Error("native failure")}
    driver = _sync_driver(_SyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]
    driver.begin()

    with pytest.raises(SQLSpecError, match=f"Failed to {method_name} transaction"):
        getattr(driver, method_name)()

    assert driver._transaction_active is True  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is True  # pyright: ignore[reportPrivateUsage]
    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("method_name", ["commit", "rollback"])
async def test_async_native_completion_failure_preserves_transaction_state(method_name: str) -> None:
    error_kwargs = {f"{method_name}_error": psycopg.Error("native failure")}
    driver = _async_driver(_AsyncTransactionConnection(**error_kwargs))  # type: ignore[arg-type]
    await driver.begin()

    with pytest.raises(SQLSpecError, match=f"Failed to {method_name} transaction"):
        await getattr(driver, method_name)()

    assert driver._transaction_active is True  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is True  # pyright: ignore[reportPrivateUsage]
    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("method_name", ["commit", "rollback"])
def test_sync_restoration_failure_reports_completed_transaction(method_name: str) -> None:
    connection = _SyncTransactionConnection(restore_error=psycopg.Error("restore failed"))
    driver = _sync_driver(connection)
    driver.begin()

    with pytest.raises(SQLSpecError, match="Failed to restore autocommit: restore failed"):
        getattr(driver, method_name)()

    assert connection.commit_calls == (1 if method_name == "commit" else 0)
    assert connection.rollback_calls == (1 if method_name == "rollback" else 0)
    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]
    assert driver._connection_in_transaction() is False  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("method_name", ["commit", "rollback"])
async def test_async_restoration_failure_reports_completed_transaction(method_name: str) -> None:
    connection = _AsyncTransactionConnection(restore_error=psycopg.Error("restore failed"))
    driver = _async_driver(connection)
    await driver.begin()

    with pytest.raises(SQLSpecError, match="Failed to restore autocommit: restore failed"):
        await getattr(driver, method_name)()

    assert connection.commit_calls == (1 if method_name == "commit" else 0)
    assert connection.rollback_calls == (1 if method_name == "rollback" else 0)
    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]
    assert driver._restore_autocommit is False  # pyright: ignore[reportPrivateUsage]
    assert driver._connection_in_transaction() is False  # pyright: ignore[reportPrivateUsage]


def test_sync_logical_transaction_is_reported_while_libpq_is_idle() -> None:
    driver = _sync_driver(_SyncTransactionConnection(transaction_status=0))

    driver.begin()

    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


async def test_async_logical_transaction_is_reported_while_libpq_is_idle() -> None:
    driver = _async_driver(_AsyncTransactionConnection(transaction_status=0))

    await driver.begin()

    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]


def test_sync_inerror_status_is_not_active_transaction_and_rolls_back_on_begin() -> None:
    """TRANSACTION_STATUS_INERROR (3) is reported in transaction state and rolls back on begin()."""
    connection = _SyncTransactionConnection(transaction_status=3)
    driver = _sync_driver(connection)

    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]
    driver.begin()

    assert connection.rollback_calls == 1
    assert connection.autocommit_calls == [False]
    assert driver._transaction_active is True  # pyright: ignore[reportPrivateUsage]


async def test_async_inerror_status_is_not_active_transaction_and_rolls_back_on_begin() -> None:
    """TRANSACTION_STATUS_INERROR (3) is reported in transaction state and rolls back on async begin()."""
    connection = _AsyncTransactionConnection(transaction_status=3)
    driver = _async_driver(connection)

    assert driver._connection_in_transaction() is True  # pyright: ignore[reportPrivateUsage]
    await driver.begin()

    assert connection.rollback_calls == 1
    assert connection.autocommit_calls == [False]
    assert driver._transaction_active is True  # pyright: ignore[reportPrivateUsage]


def test_sync_commit_maps_typed_psycopg_exception() -> None:
    """commit() should preserve typed SQLSpec exceptions mapped from psycopg errors."""
    connection = _SyncTransactionConnection(commit_error=psycopg.errors.SerializationFailure("could not serialize"))
    driver = _sync_driver(connection)
    driver.begin()

    with pytest.raises(SerializationConflictError, match="serialization failure"):
        driver.commit()


def test_sync_copy_to_stdout_decodes_memoryview_chunks_and_reports_rowcount() -> None:
    """COPY ... TO STDOUT should decode memoryview chunks without str(memoryview) corruption."""
    driver = _sync_driver(_SyncTransactionConnection())
    cursor = MagicMock()
    cursor.rowcount = 2
    copy_ctx = MagicMock()
    copy_ctx.__enter__.return_value = [memoryview(b"1\talice\n"), memoryview(b"2\tbob\n")]
    copy_ctx.__exit__.return_value = False
    cursor.copy.return_value = copy_ctx

    statement = SQL("COPY users TO STDOUT")
    statement.compile()
    result = driver.dispatch_special_handling(cursor, statement)
    assert result is not None
    assert result.get_data() == [{"copy_output": "1\talice\n2\tbob\n"}]
    assert result.rows_affected == 2


def test_sync_session_exit_rolls_back_uncommitted_implicit_transaction() -> None:
    """Session exit rolls back uncommitted implicit autocommit=False transactions."""
    connection = _SyncTransactionConnection(transaction_status=2)
    config = PsycopgSyncConfig()
    context = config.provide_session()
    object.__setattr__(context, "_acquire_connection", lambda: connection)
    with context:
        pass
    assert connection.rollback_calls == 1


async def test_async_session_exit_rolls_back_uncommitted_implicit_transaction() -> None:
    """Async session exit rolls back uncommitted implicit autocommit=False transactions."""
    connection = _AsyncTransactionConnection(transaction_status=2)
    config = PsycopgAsyncConfig()
    context = config.provide_session()
    object.__setattr__(context, "_acquire_connection", AsyncMock(return_value=connection))
    async with context:
        pass
    assert connection.rollback_calls == 1


async def test_psycopg_async_load_from_arrow_runs_with_exception_handler() -> None:
    """PsycopgAsyncDriver.load_from_arrow routes operations through exception handler inside active except block."""
    import pyarrow as pa

    connection = MagicMock()
    cursor_mock = MagicMock()
    cursor_mock.execute = AsyncMock()
    copy_ctx = AsyncMock()
    cursor_mock.copy.return_value = copy_ctx
    connection.cursor.return_value = cursor_mock

    driver = PsycopgAsyncDriver(
        connection=connection, driver_features={"storage_capabilities": {"arrow_import_enabled": True}}
    )
    table = pa.table({"id": [1, 2], "val": ["a", "b"]})

    try:
        raise ValueError("ambient error")
    except ValueError:
        job = await driver.load_from_arrow("test_table", table, overwrite=True)

    assert job.telemetry["rows_processed"] == 2


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("binary", [False, True])
@pytest.mark.parametrize("failure_phase", ["enter", "exit"])
async def test_copy_lifecycle_maps_native_errors(is_async: bool, binary: bool, failure_phase: str) -> None:
    """COPY setup and finalization errors retain SQLSpec mapping even inside an except block."""
    import pyarrow as pa

    native_error = psycopg.errors.UniqueViolation("duplicate key value violates unique constraint items_pk")
    copy_context = AsyncMock() if is_async else MagicMock()
    enter = copy_context.__aenter__ if is_async else copy_context.__enter__
    exit_ = copy_context.__aexit__ if is_async else copy_context.__exit__
    enter.return_value = copy_context
    if failure_phase == "enter":
        enter.side_effect = native_error
    else:
        exit_.side_effect = native_error
    cursor = MagicMock()
    cursor.copy.return_value = copy_context
    if is_async:
        cursor.close = AsyncMock()
    connection = MagicMock()
    connection.cursor.return_value = cursor
    features = {"storage_capabilities": {"arrow_import_enabled": True}, "enable_pgcopy_binary": binary}
    driver = (
        PsycopgAsyncDriver(connection, driver_features=features)
        if is_async
        else PsycopgSyncDriver(connection, driver_features=features)
    )

    try:
        raise ValueError("ambient exception")
    except ValueError:
        with pytest.raises(UniqueViolationError) as error:
            result = driver.load_from_arrow("items", pa.table({"id": [1, 1]}))
            if inspect.isawaitable(result):
                await result
    assert error.value.__cause__ is native_error


def test_sync_dispatch_execute_script_emits_statement_observer_events() -> None:
    """PsycopgSyncDriver.dispatch_execute_script emits script statement events to observers."""
    from sqlspec.core import SQL
    from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime

    events: list[Any] = []
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor

    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = PsycopgSyncDriver(connection=connection)
    driver._observability = runtime

    stmt = SQL("SELECT 1; SELECT 2;")
    result = driver.dispatch_execute_script(cursor, stmt)

    assert result.statement_count == 2
    assert len(events) == 2
    assert events[0].script_ordinal == 0
    assert events[1].script_ordinal == 1


async def test_async_dispatch_execute_script_emits_statement_observer_events() -> None:
    """PsycopgAsyncDriver.dispatch_execute_script emits script statement events to observers."""
    from sqlspec.core import SQL
    from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime

    events: list[Any] = []
    connection = MagicMock()
    cursor = AsyncMock()
    connection.cursor.return_value = cursor

    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = PsycopgAsyncDriver(connection=connection)
    driver._observability = runtime

    stmt = SQL("SELECT 1; SELECT 2;")
    result = await driver.dispatch_execute_script(cursor, stmt)

    assert result.statement_count == 2
    assert len(events) == 2
    assert events[0].script_ordinal == 0
    assert events[1].script_ordinal == 1


def test_sync_load_from_arrow_preserves_cause_on_failure() -> None:
    """PsycopgSyncDriver.load_from_arrow preserves underlying __cause__ on execution failure."""
    import psycopg
    import pyarrow as pa

    connection = MagicMock()
    cursor_mock = MagicMock()
    cursor_mock.execute.side_effect = psycopg.OperationalError("db error")
    connection.cursor.return_value = cursor_mock

    driver = PsycopgSyncDriver(
        connection=connection, driver_features={"storage_capabilities": {"arrow_import_enabled": True}}
    )
    table = pa.table({"id": [1, 2]})

    with pytest.raises(Exception) as exc_info:
        driver.load_from_arrow("test_table", table, overwrite=True)

    assert exc_info.value.__cause__ is not None


class _CountingDescriptionCursor:
    """Cursor whose description builds its column list on every read, as psycopg does."""

    rowcount = 1

    def __init__(self) -> None:
        self.description_reads = 0

    @property
    def description(self) -> "list[SimpleNamespace]":
        self.description_reads += 1
        return [SimpleNamespace(name="id", type_code=23), SimpleNamespace(name="name", type_code=25)]


@pytest.mark.parametrize("is_async", [False, True])
async def test_select_dispatch_resolves_names_and_types_from_one_description_read(is_async: bool) -> None:
    """A row-returning statement resolves column names and types from a single cursor description."""
    cursor: Any = _CountingDescriptionCursor()
    if is_async:
        cursor.execute = AsyncMock()
        cursor.fetchall = AsyncMock(return_value=[(1, "a")])
    else:
        cursor.execute = MagicMock()
        cursor.fetchall = MagicMock(return_value=[(1, "a")])
    driver = PsycopgAsyncDriver(MagicMock()) if is_async else PsycopgSyncDriver(MagicMock())
    statement = SQL("SELECT id, name FROM users WHERE id = $1", 1, statement_config=driver.statement_config)
    statement.compile()

    result = driver.dispatch_execute(cursor, statement)
    if inspect.isawaitable(result):
        result = await result

    assert result.column_names == ["id", "name"]
    assert result.column_types == {"id": "int32", "name": "string"}
    assert cursor.description_reads == 1


@pytest.mark.parametrize(
    ("decl_type", "value", "expected_wrapper", "expected_inner"),
    [
        ("jsonb", [], "Jsonb", []),
        ("jsonb", (), "Jsonb", ()),
        ("jsonb", [1, 2], "Jsonb", [1, 2]),
        ("jsonb", (1, 2), "Jsonb", (1, 2)),
        ("jsonb", {"a": 1}, "Jsonb", {"a": 1}),
        ("jsonb", 1, "Jsonb", 1),
        ("jsonb", True, "Jsonb", True),
        ("jsonb", "raw", None, "raw"),
        ("jsonb", None, None, None),
        ("json", [], "Json", []),
        ("json", (), "Json", ()),
        ("json", {"a": 1}, "Json", {"a": 1}),
        ("json", "raw", None, "raw"),
        ("json", None, None, None),
    ],
)
def test_declared_json_parameters_coerce_on_psycopg(
    tmp_path: Any, decl_type: str, value: Any, expected_wrapper: "str | None", expected_inner: Any
) -> None:
    """SQLFileLoader declared json/jsonb params wrap non-string values in Psycopg Json/Jsonb."""
    from sqlspec.loader import SQLFileLoader

    sql_file = tmp_path / "declared_json.sql"
    sql_file.write_text(f"-- name: get_val\n-- param: arg {decl_type}\nSELECT :arg AS v\n")
    loader = SQLFileLoader()
    loader.load_sql(sql_file)

    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="v", type_code=3802)]
    cursor.fetchall.return_value = [(None,)]
    connection.cursor.return_value = cursor
    driver = PsycopgSyncDriver(connection=connection)

    driver.execute(loader.get_sql("get_val"), {"arg": value})
    bound = cursor.execute.call_args.args[1][0]
    if expected_wrapper is None:
        assert bound == expected_inner
        assert type(bound).__name__ not in {"Json", "Jsonb"}
    else:
        assert type(bound).__name__ == expected_wrapper
        assert bound.obj == expected_inner


@pytest.mark.parametrize("wrapper_name", ["Jsonb", "Json"])
@pytest.mark.parametrize("inner", [[], (), {"a": 1}, None])
def test_declared_json_parameters_preserve_prewrapped_psycopg_values(
    tmp_path: Any, wrapper_name: str, inner: Any
) -> None:
    """Pre-wrapped psycopg Json/Jsonb values pass through declared jsonb validation unchanged."""
    from psycopg.types.json import Json, Jsonb

    from sqlspec.loader import SQLFileLoader

    wrapper_cls = Jsonb if wrapper_name == "Jsonb" else Json
    wrapped = wrapper_cls(inner)
    sql_file = tmp_path / "declared_wrapped.sql"
    sql_file.write_text("-- name: get_val\n-- param: arg jsonb?\nSELECT :arg AS v\n")
    loader = SQLFileLoader()
    loader.load_sql(sql_file)

    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="v", type_code=3802)]
    cursor.fetchall.return_value = [(None,)]
    connection.cursor.return_value = cursor
    driver = PsycopgSyncDriver(connection=connection)

    driver.execute(loader.get_sql("get_val"), {"arg": wrapped})
    bound = cursor.execute.call_args.args[1][0]
    assert bound is wrapped


@pytest.mark.parametrize(
    ("status", "rowcount", "expected"),
    [
        (psycopg.pq.ExecStatus.COMMAND_OK, -1, False),
        (psycopg.pq.ExecStatus.TUPLES_OK, -1, False),
        (psycopg.pq.ExecStatus.FATAL_ERROR, 0, True),
        (psycopg.pq.ExecStatus.NONFATAL_ERROR, 0, True),
        (psycopg.pq.ExecStatus.PIPELINE_ABORTED, -1, True),
        (psycopg.pq.ExecStatus.BAD_RESPONSE, -1, True),
        (None, -1, True),
        (None, 0, False),
    ],
)
def test_pipeline_operation_failed_prefers_pgresult_status(status: Any, rowcount: int, expected: bool) -> None:
    """pipeline_operation_failed checks cursor.pgresult.status before falling back to rowcount."""
    from sqlspec.adapters.psycopg.driver import pipeline_operation_failed

    cursor = (
        SimpleNamespace(pgresult=SimpleNamespace(status=status), rowcount=rowcount)
        if status is not None
        else SimpleNamespace(rowcount=rowcount)
    )
    stmt = SQL("CREATE TABLE t (id INT)")
    stmt.compile()
    assert pipeline_operation_failed(cursor, stmt) is expected


def test_pipeline_prepare_operations_declines_copy() -> None:
    """COPY operations are declined from psycopg pipeline mode so special handling executes them."""
    driver = PsycopgSyncDriver(connection=MagicMock())
    stack = StatementStack().push_execute("COPY users TO STDOUT")
    assert _psycopg_prepare_pipeline_operations(driver, stack) is None


def test_sync_execute_stack_pipeline_rolls_back_on_base_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync pipeline execution rolls back its transaction when a BaseException is raised."""
    connection = MagicMock()
    connection.autocommit = False
    connection.info = SimpleNamespace(transaction_status=0)
    pipeline_ctx = MagicMock()
    pipeline_obj = MagicMock()
    pipeline_obj.sync.side_effect = KeyboardInterrupt("stop")
    pipeline_ctx.__enter__.return_value = pipeline_obj
    pipeline_ctx.__exit__.return_value = False
    connection.pipeline.return_value = pipeline_ctx
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = False
    connection.cursor.return_value = cursor

    monkeypatch.setattr("sqlspec.adapters.psycopg.driver.pipeline_supported", lambda: True)
    driver = PsycopgSyncDriver(connection=connection)
    stack = StatementStack().push_execute("INSERT INTO items (id) VALUES (1)")

    with pytest.raises(KeyboardInterrupt, match="stop"):
        driver.execute_stack(stack)

    connection.rollback.assert_called_once()


def test_psycopg_sync_listener_hub_subscribe_preregisters_thread_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    """Notifications arriving between subscribe() and first dequeue() are buffered for the calling thread."""
    from sqlspec.adapters.psycopg.events._hub import PsycopgSyncListenerHub

    config = PsycopgSyncConfig(connection_config={"conninfo": "postgresql://localhost/test"})
    hub = PsycopgSyncListenerHub(config)
    monkeypatch.setattr(PsycopgSyncListenerHub, "_ensure_connection_locked", lambda _self: None)
    monkeypatch.setattr(PsycopgSyncListenerHub, "_submit", lambda _self, _op, _channel, **_kw: None)

    hub.subscribe("events")
    hub._dispatch("events", '{"event_id": "abc"}')

    assert hub.dequeue("events", poll_interval=0.1) == '{"event_id": "abc"}'


@pytest.mark.parametrize("backend_kind", ["native", "hybrid"])
def test_psycopg_sync_events_backends_expose_subscribe(backend_kind: str) -> None:
    """PsycopgSyncEventsBackend and PsycopgSyncHybridEventsBackend delegate subscribe() to the hub."""
    from sqlspec.adapters.psycopg.events.backend import PsycopgSyncEventsBackend, PsycopgSyncHybridEventsBackend

    config = PsycopgSyncConfig(connection_config={"conninfo": "postgresql://localhost/test"})
    hub = MagicMock()
    backend: Any = (
        PsycopgSyncEventsBackend(config)
        if backend_kind == "native"
        else PsycopgSyncHybridEventsBackend(config, MagicMock())
    )
    backend._hub = hub

    backend.subscribe("orders")

    hub.subscribe.assert_called_once_with("orders")


def test_declared_optional_jsonb_missing_binds_none(tmp_path: Any) -> None:
    """Optional declared jsonb? parameter binds None when omitted from mapping."""
    from sqlspec.loader import SQLFileLoader

    sql_file = tmp_path / "declared_opt.sql"
    sql_file.write_text("-- name: get_opt\n-- param: arg jsonb?\nSELECT :arg AS v\n")
    loader = SQLFileLoader()
    loader.load_sql(sql_file)

    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="v", type_code=3802)]
    cursor.fetchall.return_value = [(None,)]
    connection.cursor.return_value = cursor
    driver = PsycopgSyncDriver(connection=connection)

    driver.execute(loader.get_sql("get_opt"), {})
    assert cursor.execute.call_args.args[1][0] is None


@pytest.mark.parametrize("proxy_first", [False, True])
def test_declared_jsonb_execute_many_mixed_dict_and_mapping_proxy(tmp_path: Any, proxy_first: bool) -> None:
    """prepare_statement validates and coerces mixed dict and MappingProxyType execute_many rows without mutating callers."""
    from types import MappingProxyType

    from psycopg.types.json import Jsonb

    from sqlspec.loader import SQLFileLoader

    sql_file = tmp_path / "declared_many.sql"
    sql_file.write_text("-- name: ins\n-- param: arg jsonb\nINSERT INTO t (payload) VALUES (:arg)\n")
    loader = SQLFileLoader()
    loader.load_sql(sql_file)

    row_dict: dict[str, list[Any]] = {"arg": []}
    row_proxy = MappingProxyType({"arg": ()})
    rows: list[Any] = [row_proxy, row_dict] if proxy_first else [row_dict, row_proxy]
    expected_first: Any = () if proxy_first else []
    expected_second: Any = [] if proxy_first else ()

    connection = MagicMock()
    cursor = MagicMock()
    cursor.rowcount = 2
    connection.cursor.return_value = cursor
    driver = PsycopgSyncDriver(connection=connection)

    base = loader.get_sql("ins")
    stmt = SQL(
        base.raw_sql,
        rows,
        is_many=True,
        declared_parameters=base.declared_parameters,
        statement_config=driver.statement_config,
    )
    prepared = driver.prepare_statement(stmt, ())
    driver.dispatch_execute_many(cursor, prepared)
    rows_bound = cursor.executemany.call_args.args[1]
    assert isinstance(rows_bound[0][0], Jsonb)
    assert rows_bound[0][0].obj == expected_first
    assert isinstance(rows_bound[1][0], Jsonb)
    assert rows_bound[1][0].obj == expected_second
    assert row_dict["arg"] == []


def test_declared_jsonb_warm_cache_isolation_from_untyped_empty_list(tmp_path: Any) -> None:
    """Warm statement cache keeps declared jsonb [] wrapped and untyped [] unwrapped."""
    from psycopg.types.json import Jsonb

    from sqlspec.loader import SQLFileLoader

    sql_file = tmp_path / "cache_iso.sql"
    sql_file.write_text("-- name: get_val\n-- param: arg jsonb\nSELECT :arg AS v\n")
    loader = SQLFileLoader()
    loader.load_sql(sql_file)

    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="v", type_code=3802)]
    cursor.fetchall.return_value = [(None,)]
    connection.cursor.return_value = cursor
    driver = PsycopgSyncDriver(connection=connection)

    driver.execute(loader.get_sql("get_val"), {"arg": []})
    first_bound = cursor.execute.call_args_list[-1].args[1][0]
    driver.execute("SELECT :arg AS v", {"arg": []})
    second_bound = cursor.execute.call_args_list[-1].args[1][0]
    driver.execute(loader.get_sql("get_val"), {"arg": []})
    third_bound = cursor.execute.call_args_list[-1].args[1][0]

    assert isinstance(first_bound, Jsonb)
    assert first_bound.obj == []
    assert type(second_bound) is list
    assert second_bound == []
    assert isinstance(third_bound, Jsonb)
    assert third_bound.obj == []


@pytest.mark.parametrize("payload", [[], ()])
@pytest.mark.parametrize("is_async", [False, True])
async def test_inline_jsonb_cast_wraps_empty_containers(payload: Any, is_async: bool) -> None:
    """Inline :arg::jsonb casts wrap empty list and tuple parameters in psycopg Jsonb."""
    from psycopg.types.json import Jsonb

    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="v", type_code=3802)]
    if is_async:
        cursor.execute = AsyncMock()
        cursor.fetchall = AsyncMock(return_value=[(None,)])
        driver: Any = PsycopgAsyncDriver(connection=connection)
    else:
        cursor.execute = MagicMock()
        cursor.fetchall = MagicMock(return_value=[(None,)])
        driver = PsycopgSyncDriver(connection=connection)
    connection.cursor.return_value = cursor

    stmt = SQL("SELECT :arg::jsonb AS v", {"arg": payload}, statement_config=driver.statement_config)
    stmt.compile()
    result = driver.dispatch_execute(cursor, stmt)
    if inspect.isawaitable(result):
        await result

    bound = cursor.execute.call_args.args[1][0]
    assert isinstance(bound, Jsonb)
    assert bound.obj == payload


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("proxy_first", [False, True])
async def test_execute_many_forwards_declared_jsonb_parameters(is_async: bool, proxy_first: bool) -> None:
    """driver.execute_many validates and coerces declared jsonb parameters for dict and MappingProxyType rows."""
    from types import MappingProxyType

    from psycopg.types.json import Jsonb

    from sqlspec.core import ParameterDeclaration
    from sqlspec.exceptions import SQLSpecError

    row_dict: dict[str, Any] = {"arg": []}
    row_proxy = MappingProxyType({"arg": ()})
    rows: list[Any] = [row_proxy, row_dict] if proxy_first else [row_dict, row_proxy]
    expected_first: Any = () if proxy_first else []
    expected_second: Any = [] if proxy_first else ()

    connection = MagicMock()
    if is_async:
        cursor = AsyncMock()
        cursor.rowcount = 2
        driver: Any = PsycopgAsyncDriver(connection=connection)
    else:
        cursor = MagicMock()
        cursor.rowcount = 2
        driver = PsycopgSyncDriver(connection=connection)
    connection.cursor.return_value = cursor

    sql_obj = SQL("INSERT INTO t (payload) VALUES (:arg)", declared_parameters=(ParameterDeclaration("arg", "jsonb"),))

    result = driver.execute_many(sql_obj, rows)
    if inspect.isawaitable(result):
        await result

    rows_bound = cursor.executemany.call_args.args[1]
    assert isinstance(rows_bound[0][0], Jsonb)
    assert rows_bound[0][0].obj == expected_first
    assert isinstance(rows_bound[1][0], Jsonb)
    assert rows_bound[1][0].obj == expected_second
    assert row_dict["arg"] == []

    cursor.executemany.reset_mock()
    with pytest.raises(SQLSpecError, match="expected type 'jsonb'"):
        invalid = driver.execute_many(sql_obj, [{"arg": object()}])
        if inspect.isawaitable(invalid):
            await invalid
    cursor.executemany.assert_not_called()


@pytest.mark.parametrize(("cast_type", "wrapper_cls_name"), [("jsonb", "Jsonb"), ("json", "Json")])
@pytest.mark.parametrize("is_async", [False, True])
async def test_repeated_named_placeholder_before_json_cast_preserves_earlier_param(
    cast_type: str, wrapper_cls_name: str, is_async: bool
) -> None:
    """Repeated %(a)s placeholders before %(b)s::json/jsonb leave a unwrapped and wrap b."""
    wrapper_cls: Any = Jsonb if wrapper_cls_name == "Jsonb" else Json
    connection = MagicMock()
    cursor = MagicMock()
    cursor.description = [
        SimpleNamespace(name="first", type_code=25),
        SimpleNamespace(name="second", type_code=25),
        SimpleNamespace(name="payload", type_code=3802 if cast_type == "jsonb" else 114),
    ]
    if is_async:
        cursor.execute = AsyncMock()
        cursor.fetchall = AsyncMock(return_value=[([1, 2], [1, 2], [])])
        driver: Any = PsycopgAsyncDriver(connection=connection)
    else:
        cursor.execute = MagicMock()
        cursor.fetchall = MagicMock(return_value=[([1, 2], [1, 2], [])])
        driver = PsycopgSyncDriver(connection=connection)
    connection.cursor.return_value = cursor

    sql_text = f"SELECT %(a)s, %(a)s, %(b)s::{cast_type}"
    stmt = SQL(sql_text, {"a": [1, 2], "b": []}, statement_config=driver.statement_config)
    stmt.compile()
    result = driver.dispatch_execute(cursor, stmt)
    if inspect.isawaitable(result):
        await result

    bound = cursor.execute.call_args.args[1]
    assert bound["a"] == [1, 2]
    assert type(bound["a"]) is list
    assert isinstance(bound["b"], wrapper_cls)
    assert bound["b"].obj == []


@pytest.mark.parametrize("payload", [[], ()])
@pytest.mark.parametrize("is_async", [False, True])
def test_dispatch_select_stream_wraps_inline_jsonb_cast(payload: Any, is_async: bool) -> None:
    """dispatch_select_stream wraps inline :arg::jsonb empty list and tuple parameters in Jsonb."""
    driver: Any = PsycopgAsyncDriver(connection=MagicMock()) if is_async else PsycopgSyncDriver(connection=MagicMock())
    stmt = SQL("SELECT :arg::jsonb AS v", {"arg": payload}, statement_config=driver.statement_config)
    stmt.compile()
    stream = driver.dispatch_select_stream(stmt, 10)
    assert stream is not None
    bound = stream._source._parameters[0]  # pyright: ignore[reportPrivateUsage]
    assert isinstance(bound, Jsonb)
    assert bound.obj == payload


@pytest.mark.parametrize("payload", [[], ()])
def test_pipeline_prepare_operations_wraps_inline_jsonb_cast_cold_and_warm(payload: Any) -> None:
    """_psycopg_prepare_pipeline_operations wraps :arg::jsonb on cold compile and warm statement cache hits."""
    clear_all_caches()
    driver = PsycopgSyncDriver(connection=MagicMock())
    driver.statement_config = driver.statement_config.replace(enable_caching=True)

    stack = StatementStack().push_execute(
        "SELECT %(a)s, %(a)s, %(b)s::jsonb AS v_pipeline_b, %(c)s::json AS v_pipeline_c",
        {"a": [1, 2], "b": payload, "c": payload},
    )

    cold_ops = _psycopg_prepare_pipeline_operations(driver, stack)
    assert cold_ops is not None
    cold_params = cast("dict[str, Any]", cold_ops[0].parameters)
    assert cold_params["a"] == [1, 2]
    assert type(cold_params["a"]) is list
    assert isinstance(cold_params["b"], Jsonb)
    assert cold_params["b"].obj == payload
    assert isinstance(cold_params["c"], Json)
    assert cold_params["c"].obj == payload

    warm_ops = _psycopg_prepare_pipeline_operations(driver, stack)
    assert warm_ops is not None
    warm_params = cast("dict[str, Any]", warm_ops[0].parameters)
    assert warm_params["a"] == [1, 2]
    assert type(warm_params["a"]) is list
    assert isinstance(warm_params["b"], Jsonb)
    assert warm_params["b"].obj == payload
    assert isinstance(warm_params["c"], Json)
    assert warm_params["c"].obj == payload

    fresh_sql = SQL(
        "SELECT %(a)s, %(a)s, %(b)s::jsonb AS v_pipeline_b, %(c)s::json AS v_pipeline_c",
        {"a": [1, 2], "b": payload, "c": payload},
        statement_config=driver.statement_config,
    )
    stmt_cache_ops = _psycopg_prepare_pipeline_operations(driver, StatementStack().push_execute(fresh_sql))
    assert stmt_cache_ops is not None
    assert stmt_cache_ops[0].statement.get_processed_state() is Empty
    stmt_cache_params = cast("dict[str, Any]", stmt_cache_ops[0].parameters)
    assert stmt_cache_params["a"] == [1, 2]
    assert type(stmt_cache_params["a"]) is list
    assert isinstance(stmt_cache_params["b"], Jsonb)
    assert stmt_cache_params["b"].obj == payload
    assert isinstance(stmt_cache_params["c"], Json)
    assert stmt_cache_params["c"].obj == payload

    clear_all_caches()


@pytest.mark.parametrize("payload", [[], ()])
def test_pipeline_prepare_operations_wraps_colon_jsonb_cast_cold_and_warm(payload: Any) -> None:
    """_psycopg_prepare_pipeline_operations wraps inline :arg::jsonb on cold and warm cache hits."""
    clear_all_caches()
    driver = PsycopgSyncDriver(connection=MagicMock())
    driver.statement_config = driver.statement_config.replace(enable_caching=True)

    stack = StatementStack().push_execute("SELECT :arg::jsonb AS v_pipeline_inline", {"arg": payload})

    cold_ops = _psycopg_prepare_pipeline_operations(driver, stack)
    assert cold_ops is not None
    cold_bound = cast("tuple[Any, ...]", cold_ops[0].parameters)[0]
    assert isinstance(cold_bound, Jsonb)
    assert cold_bound.obj == payload

    warm_ops = _psycopg_prepare_pipeline_operations(driver, stack)
    assert warm_ops is not None
    warm_bound = cast("tuple[Any, ...]", warm_ops[0].parameters)[0]
    assert isinstance(warm_bound, Jsonb)
    assert warm_bound.obj == payload

    clear_all_caches()
