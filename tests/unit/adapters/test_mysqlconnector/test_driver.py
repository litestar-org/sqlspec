"""Unit tests for mysql-connector driver transaction behavior."""

from types import SimpleNamespace
from typing import Any, cast

import pytest

from sqlspec.adapters.mysqlconnector._typing import MysqlConnectorError
from sqlspec.adapters.mysqlconnector.core import create_mapped_exception
from sqlspec.adapters.mysqlconnector.driver import MysqlConnectorAsyncDriver, MysqlConnectorSyncDriver
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, DeadlockError, OperationalError


class _InvalidBoolean:
    def __bool__(self) -> bool:
        raise RuntimeError("invalid boolean")


@pytest.mark.parametrize("driver_cls", [MysqlConnectorSyncDriver, MysqlConnectorAsyncDriver])
def test_connection_in_transaction_propagates_invalid_boolean(driver_cls: type[Any]) -> None:
    connection = SimpleNamespace(in_transaction=_InvalidBoolean())
    driver = driver_cls(cast(Any, connection))

    with pytest.raises(RuntimeError, match="invalid boolean"):
        driver._connection_in_transaction()


@pytest.mark.parametrize("driver_cls", [MysqlConnectorSyncDriver, MysqlConnectorAsyncDriver])
def test_connection_in_transaction_does_not_infer_from_autocommit(driver_cls: type[Any]) -> None:
    """Disabled autocommit suggests a transaction, but only the connector's own flag decides."""
    connection = SimpleNamespace(autocommit=False, in_transaction=False)
    driver = driver_cls(cast(Any, connection))

    assert driver._connection_in_transaction() is False


def test_sync_commit_maps_mysqlconnector_deadlock_error() -> None:
    def _fail_commit() -> None:
        raise MysqlConnectorError(errno=1213, msg="Deadlock found when trying to get lock")

    connection = SimpleNamespace(commit=_fail_commit, in_transaction=True)
    driver = MysqlConnectorSyncDriver(cast(Any, connection))
    with pytest.raises(DeadlockError):
        driver.commit()


def test_mysqlconnector_pool_error_and_connection_error_mapping() -> None:
    """PoolError maps to ConnectionTimeoutError and 2055 maps to DatabaseConnectionError."""
    from sqlspec.adapters.mysqlconnector.core import create_mapped_exception
    from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError

    class PoolError(Exception):
        pass

    class InterfaceError(Exception):
        errno = -1

    assert isinstance(create_mapped_exception(PoolError("connection pool exhausted")), ConnectionTimeoutError)
    assert isinstance(create_mapped_exception(InterfaceError("Connection disconnected")), DatabaseConnectionError)
    assert isinstance(
        create_mapped_exception(MysqlConnectorError(errno=2055, msg="Lost connection")), DatabaseConnectionError
    )


def test_mysqlconnector_sync_stream_source_in_active_except_block() -> None:
    """MysqlConnectorSyncStreamSource safely handles execution inside an active except block."""
    from unittest.mock import MagicMock

    from sqlspec.adapters.mysqlconnector.core import MysqlConnectorSyncStreamSource

    cursor = MagicMock()
    cursor.fetchmany.return_value = [{"id": 1}]
    cursor.description = [("id", 3, None, None, None, None, None)]
    connection = MagicMock()
    connection.cursor.return_value = cursor
    driver = MysqlConnectorSyncDriver(connection)

    try:
        raise ValueError("simulated active exception")
    except ValueError:
        source = MysqlConnectorSyncStreamSource(driver, "SELECT 1", (), 10, set())
        source.start()
        chunk = source.fetch_chunk()
        assert len(chunk) == 1
        source.close()


def test_mysqlconnector_data_dictionary_cached_property() -> None:
    """MysqlConnectorSyncDriver and MysqlConnectorAsyncDriver cache the data dictionary instance."""
    from unittest.mock import MagicMock

    sync_driver = MysqlConnectorSyncDriver(connection=MagicMock())
    assert sync_driver.data_dictionary is sync_driver.data_dictionary

    async_driver = MysqlConnectorAsyncDriver(connection=MagicMock())
    assert async_driver.data_dictionary is async_driver.data_dictionary


def test_with_cursor_avoids_dictionary_allocation() -> None:
    """with_cursor passes None options when cursor_options is not configured."""
    from unittest.mock import MagicMock

    conn = MagicMock()
    driver = MysqlConnectorSyncDriver(connection=conn)
    cursor_cm = driver.with_cursor(conn)
    assert cursor_cm.cursor_options is None


def test_mysqlconnector_table_and_column_not_found_map_to_operational_error() -> None:
    """Errno 1146 and 1054 map to OperationalError rather than SQLParsingError."""
    from sqlspec.adapters.mysqlconnector.core import create_mapped_exception
    from sqlspec.exceptions import OperationalError

    class _Err(Exception):
        pass

    assert isinstance(create_mapped_exception(_Err(1146, "Table doesn't exist")), OperationalError)
    assert isinstance(create_mapped_exception(_Err(1054, "Unknown column")), OperationalError)


def test_mysqlconnector_dispatch_execute_script_delegates_to_super() -> None:
    """dispatch_execute_script delegates to base driver and emits telemetry."""
    from unittest.mock import MagicMock

    from sqlspec import SQL

    cursor = MagicMock(with_rows=False)
    conn = MagicMock()
    conn.cursor.return_value = cursor
    driver = MysqlConnectorSyncDriver(connection=conn)
    statement = SQL("SELECT 1; SELECT 2").as_script()
    result = driver.dispatch_execute_script(cursor, statement)
    assert result.statement_count == 2
    assert result.successful_statements == 2


def test_mysqlconnector_pool_and_interface_errors_preserve_cause() -> None:
    """PoolError and InterfaceError retain their original exception as __cause__."""

    class PoolError(Exception):
        pass

    class InterfaceError(Exception):
        errno = -1

    pool_error = PoolError("connection pool exhausted")
    interface_error = InterfaceError("Connection disconnected")

    mapped_pool = create_mapped_exception(pool_error)
    mapped_interface = create_mapped_exception(interface_error)

    assert isinstance(mapped_pool, ConnectionTimeoutError)
    assert mapped_pool.__cause__ is pool_error
    assert isinstance(mapped_interface, DatabaseConnectionError)
    assert mapped_interface.__cause__ is interface_error


def test_mysqlconnector_maps_1040_and_bare_operational_error() -> None:
    """Errno 1040 maps to DatabaseConnectionError and bare OperationalError maps to OperationalError."""

    class _FakeOperationalError(Exception):
        pass

    _FakeOperationalError.__name__ = "OperationalError"

    too_many = MysqlConnectorError(errno=1040, msg="Too many connections")
    bare_op = _FakeOperationalError("Lost connection to server")

    mapped_too_many = create_mapped_exception(too_many)
    mapped_op = create_mapped_exception(bare_op)

    assert isinstance(mapped_too_many, DatabaseConnectionError)
    assert mapped_too_many.__cause__ is too_many
    assert type(mapped_op) is OperationalError
    assert mapped_op.__cause__ is bare_op


@pytest.mark.parametrize(
    ("sql_text", "rowcount", "lastrowid", "expected_id"),
    [
        ("INSERT INTO t (a) VALUES (1)", 1, 7, 7),
        ("INSERT INTO t (a) VALUES (1)", 0, 7, None),
        ("UPDATE t SET a = 2", 1, 0, None),
        ("DELETE FROM t WHERE id = 1", 1, 9, None),
    ],
)
def test_mysqlconnector_sync_dispatch_execute_last_inserted_id_matches_cache_hit(
    sql_text: str, rowcount: int, lastrowid: int, expected_id: int | None
) -> None:
    from unittest.mock import MagicMock

    from sqlspec import SQL

    cursor = MagicMock(with_rows=False, description=None, rowcount=rowcount, lastrowid=lastrowid)
    driver = MysqlConnectorSyncDriver(connection=MagicMock())
    result = driver.dispatch_execute(cursor, SQL(sql_text, statement_config=driver.statement_config))
    assert result.last_inserted_id == expected_id


@pytest.mark.parametrize(
    ("sql_text", "rowcount", "lastrowid", "expected_id"),
    [
        ("INSERT INTO t (a) VALUES (1)", 1, 7, 7),
        ("INSERT INTO t (a) VALUES (1)", 0, 7, None),
        ("UPDATE t SET a = 2", 1, 0, None),
        ("DELETE FROM t WHERE id = 1", 1, 9, None),
    ],
)
async def test_mysqlconnector_async_dispatch_execute_last_inserted_id_matches_cache_hit(
    sql_text: str, rowcount: int, lastrowid: int, expected_id: int | None
) -> None:
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec import SQL

    cursor = MagicMock(with_rows=False, description=None, rowcount=rowcount, lastrowid=lastrowid)
    cursor.execute = AsyncMock()
    driver = MysqlConnectorAsyncDriver(connection=MagicMock())
    result = await driver.dispatch_execute(cursor, SQL(sql_text, statement_config=driver.statement_config))
    assert result.last_inserted_id == expected_id


def test_mysqlconnector_sync_execute_cache_hit_preserves_column_types() -> None:
    from unittest.mock import MagicMock

    from sqlspec.adapters.mysqlconnector.core import execute_cache_hit
    from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
    from sqlspec.core.cache import CachedQuery

    cursor = MagicMock(description=[("id", 3, None, None, None, None, True)], rowcount=1)
    cursor.fetchall.return_value = [(1,)]
    conn = MagicMock(unread_result=False)
    conn.cursor.return_value = cursor
    driver = MysqlConnectorSyncDriver(connection=conn)
    cached = CachedQuery(
        compiled_sql="SELECT id FROM t",
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=0,
        processed_state=ProcessedState(
            compiled_sql="SELECT id FROM t", execution_parameters=[], operation_type="SELECT"
        ),
    )
    result = execute_cache_hit(conn, "SELECT id FROM t", (), cached, driver.statement_config, driver._cache_hit_state)
    assert result.get_metadata("column_types") == {"id": "int64"}


async def test_mysqlconnector_async_execute_cache_hit_preserves_column_types() -> None:
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec.adapters.mysqlconnector.core import execute_cache_hit_async
    from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
    from sqlspec.core.cache import CachedQuery

    cursor = MagicMock(description=[("id", 3, None, None, None, None, True)], rowcount=1)
    cursor.execute = AsyncMock()
    cursor.fetchall = AsyncMock(return_value=[(1,)])
    cursor.close = AsyncMock()
    conn = MagicMock(unread_result=False)
    conn.cursor = AsyncMock(return_value=cursor)
    driver = MysqlConnectorAsyncDriver(connection=conn)
    cached = CachedQuery(
        compiled_sql="SELECT id FROM t",
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=0,
        processed_state=ProcessedState(
            compiled_sql="SELECT id FROM t", execution_parameters=[], operation_type="SELECT"
        ),
    )
    result = await execute_cache_hit_async(
        conn, "SELECT id FROM t", (), cached, driver.statement_config, driver._cache_hit_state
    )
    assert result.get_metadata("column_types") == {"id": "int64"}


def test_mysqlconnector_dispatch_select_stream_forwards_statement_config() -> None:
    from unittest.mock import MagicMock

    from sqlspec import SQL
    from sqlspec.core import StatementConfig

    custom_config = StatementConfig(dialect="mysql", enable_caching=False)
    stmt = SQL("SELECT 1", statement_config=custom_config)

    sync_driver = MysqlConnectorSyncDriver(connection=MagicMock())
    sync_stream = sync_driver.dispatch_select_stream(stmt, chunk_size=10)
    assert sync_stream is not None
    assert getattr(sync_stream._source, "_statement_config", None) is custom_config

    async_driver = MysqlConnectorAsyncDriver(connection=MagicMock())
    async_stream = async_driver.dispatch_select_stream(stmt, chunk_size=10)
    assert async_stream is not None
    assert getattr(async_stream._source, "_statement_config", None) is custom_config
