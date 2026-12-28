"""Unit tests for the PyMySQL driver."""

from typing import Any, cast

import pymysql
import pytest
from pymysql.constants import SERVER_STATUS

from sqlspec import SQL, StatementStack
from sqlspec.adapters.pymysql import PyMysqlDriver
from sqlspec.adapters.pymysql._typing import PyMysqlMySQLError
from sqlspec.adapters.pymysql.core import create_mapped_exception
from sqlspec.exceptions import DatabaseConnectionError, DeadlockError, OperationalError


class _FakeCursor:
    description = None
    lastrowid = 1
    rowcount = 1

    def __init__(self, connection: "_FakeConnection") -> None:
        self.connection = connection

    def close(self) -> None:
        self.connection.closed_cursors += 1

    def execute(self, statement: str, parameters: Any = None) -> None:
        self.connection.executed.append((statement, parameters))

    def executemany(self, statement: str, parameters: Any = None) -> None:
        self.connection.executed.append((statement, parameters))

    def fetchall(self) -> "tuple[Any, ...]":
        return ()


class _FakeConnection:
    def __init__(self, *, server_status: int | None = 0, autocommit: bool = False) -> None:
        self._autocommit = autocommit
        self._server_status = server_status
        self.closed_cursors = 0
        self.commits = 0
        self.executed: list[tuple[str, Any]] = []
        self.rollbacks = 0
        self.begins = 0

    @property
    def server_status(self) -> int:
        if self._server_status is None:
            raise RuntimeError("server status unavailable")
        return self._server_status

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def get_autocommit(self) -> bool:
        return self._autocommit

    def begin(self) -> None:
        self.begins += 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


def _driver(connection: _FakeConnection) -> PyMysqlDriver:
    return PyMysqlDriver(cast("Any", connection))


def test_execute_stack_commits_when_autocommit_disabled_without_server_transaction() -> None:
    connection = _FakeConnection(server_status=0, autocommit=False)
    stack = StatementStack().push_execute("INSERT INTO demo (name) VALUES (?)", ("owned",))

    _driver(connection).execute_stack(stack)

    assert connection.begins == 1
    assert all(statement != "BEGIN" for statement, _ in connection.executed)


def test_pymysql_sync_stream_source_in_active_except_block() -> None:
    """PyMysqlStreamSource safely handles execution inside an active except block."""
    from unittest.mock import MagicMock

    from sqlspec.adapters.pymysql.core import PyMysqlStreamSource

    cursor = MagicMock()
    cursor.fetchmany.return_value = [{"id": 1}]
    cursor.description = [("id", 3, None, None, None, None, None)]
    connection = MagicMock()
    connection.cursor.return_value = cursor
    driver = PyMysqlDriver(connection)

    try:
        raise ValueError("simulated active exception")
    except ValueError:
        source = PyMysqlStreamSource(driver, "SELECT 1", (), 10, set())
        source.start()
        chunk = source.fetch_chunk()
        assert len(chunk) == 1
        source.close()
    connection.rollback.assert_not_called()


def test_execute_stack_preserves_caller_transaction_when_server_status_reports_transaction() -> None:
    connection = _FakeConnection(server_status=SERVER_STATUS.SERVER_STATUS_IN_TRANS, autocommit=False)
    stack = StatementStack().push_execute("INSERT INTO demo (name) VALUES (?)", ("caller",))

    _driver(connection).execute_stack(stack)

    assert connection.begins == 0
    assert all(statement != "BEGIN" for statement, _ in connection.executed)
    assert connection.commits == 0
    assert connection.rollbacks == 0


def test_connection_in_transaction_returns_false_when_server_status_unreadable() -> None:
    connection = _FakeConnection(server_status=None, autocommit=False)

    assert _driver(connection)._connection_in_transaction() is False


def test_commit_maps_pymysql_deadlock_error() -> None:
    connection = _FakeConnection()

    def _fail_commit() -> None:
        raise PyMysqlMySQLError(1213, "Deadlock found when trying to get lock")

    setattr(connection, "commit", _fail_commit)
    driver = _driver(connection)
    with pytest.raises(DeadlockError):
        driver.commit()


def test_pymysql_stream_source_caches_deserializer() -> None:
    """PyMysqlStreamSource caches deserializer in __init__."""
    from unittest.mock import MagicMock

    from sqlspec.adapters.pymysql.core import PyMysqlStreamSource

    def custom_deserializer(v: Any) -> Any:
        return v

    driver = MagicMock(
        _json_deserializer=custom_deserializer, driver_features={"json_deserializer": custom_deserializer}
    )

    source = PyMysqlStreamSource(driver, "SELECT 1", (), 10, set())
    assert source._deserializer is custom_deserializer


def test_pymysql_dispatch_execute_many_escapes_entire_sql() -> None:
    """dispatch_execute_many escapes % across the entire SQL statement."""
    conn = _FakeConnection()
    cursor = conn.cursor()
    driver = PyMysqlDriver(cast("Any", conn))
    statement = SQL(
        "INSERT INTO demo (val) VALUES (%s) ON DUPLICATE KEY UPDATE val = val % 2",
        [(1,)],
        statement_config=driver.statement_config,
        is_many=True,
    )
    driver.dispatch_execute_many(cursor, statement)
    assert len(conn.executed) == 1


def test_pymysql_dispatch_execute_uses_statement_config() -> None:
    """dispatch_execute respects statement.statement_config."""
    from sqlspec.core import StatementConfig

    conn = _FakeConnection()
    cursor = conn.cursor()
    driver = PyMysqlDriver(cast("Any", conn))
    custom_config = StatementConfig(enable_caching=False)
    statement = SQL("SELECT 1", statement_config=custom_config)
    result = driver.dispatch_execute(cursor, statement)
    assert result is not None


def test_pymysql_dispatch_execute_script_delegates_to_super() -> None:
    """dispatch_execute_script emits script statement events via super()."""
    conn = _FakeConnection()
    cursor = conn.cursor()
    driver = PyMysqlDriver(cast("Any", conn))
    statement = SQL("SELECT 1; SELECT 2").as_script()
    result = driver.dispatch_execute_script(cursor, statement)
    assert result.statement_count == 2
    assert result.successful_statements == 2


@pytest.mark.parametrize(
    ("column_descriptor", "expected"),
    [
        (("amount", 246, None, 12, 12, 2, True), {"amount": "decimal(11,2)"}),
        (("n", 246, None, 11, 11, 0, True), {"n": "decimal(11,0)"}),
        (("n", 0, None, 11, 11, 2, True), {"n": "decimal"}),
        (("n", 246, None, None, None, 2, True), {"n": "decimal"}),
        (("n", 246, None, 90, 90, 2, True), {"n": "decimal"}),
    ],
)
def test_pymysql_resolve_column_types_decimals(column_descriptor: tuple[Any, ...], expected: dict[str, str]) -> None:
    """_resolve_column_types in pymysql.core emits exact decimal(P,S) tokens for NEWDECIMAL metadata."""
    from sqlspec.adapters.pymysql.core import _resolve_column_types

    assert _resolve_column_types([column_descriptor]) == expected


def test_pymysql_stream_source_exposes_column_types_to_arrow_batches() -> None:
    """PyMysqlStreamSource sets column_types on start() so all-NULL streamed columns keep declared Arrow types."""
    import pyarrow as pa

    from sqlspec.adapters.pymysql.core import PyMysqlStreamSource
    from sqlspec.driver import SyncRowStream
    from sqlspec.utils.arrow_helpers import arrow_batches_from_rows

    class _StreamCursor:
        def __init__(self, description: list[tuple[Any, ...]], chunks: list[list[tuple[Any, ...]]]) -> None:
            self.description = description
            self._chunks = list(chunks)
            self.closed = False

        def execute(self, statement: str, parameters: Any = None) -> None:
            _ = (statement, parameters)

        def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
            _ = size
            return self._chunks.pop(0) if self._chunks else []

        def close(self) -> None:
            self.closed = True

    class _StreamConnection(_FakeConnection):
        def __init__(self, stream_cursor: _StreamCursor) -> None:
            super().__init__()
            self._stream_cursor = stream_cursor

        def cursor(self, cursor_type: Any = None) -> Any:
            _ = cursor_type
            return self._stream_cursor

    cursor = _StreamCursor(description=[("id", 3, None, None, None, None, True)], chunks=[[(None,), (None,)]])
    driver = PyMysqlDriver(cast("Any", _StreamConnection(cursor)))
    source = PyMysqlStreamSource(driver, "SELECT id FROM demo", (), 10, set())
    source.start()
    assert source.column_types == {"id": "int64"}
    source.close()

    cursor_for_arrow = _StreamCursor(description=[("id", 3, None, None, None, None, True)], chunks=[[(None,), (None,)]])
    driver_for_arrow = PyMysqlDriver(cast("Any", _StreamConnection(cursor_for_arrow)))
    stream: SyncRowStream[dict[str, Any]] = SyncRowStream(
        PyMysqlStreamSource(driver_for_arrow, "SELECT id FROM demo", (), 10, set())
    )
    reader = arrow_batches_from_rows(stream, batch_size=10)
    batches = list(reader) if reader is not None else []
    assert len(batches) == 1
    assert batches[0].schema.field("id").type == pa.int64()
    assert batches[0].column("id").to_pylist() == [None, None]


def test_pymysql_maps_1040_and_bare_connection_error_classes() -> None:
    """Errno 1040 and uncoded InterfaceError/OperationalError map to failover-safe SQLSpec exceptions."""
    too_many = PyMysqlMySQLError(1040, "Too many connections")
    iface_err = pymysql.err.InterfaceError("Socket disconnected")
    op_err = pymysql.err.OperationalError("Server lost")

    mapped_too_many = create_mapped_exception(too_many)
    mapped_iface = create_mapped_exception(iface_err)
    mapped_op = create_mapped_exception(op_err)

    assert type(mapped_too_many) is DatabaseConnectionError
    assert mapped_too_many.__cause__ is too_many
    assert type(mapped_iface) is DatabaseConnectionError
    assert mapped_iface.__cause__ is iface_err
    assert type(mapped_op) is OperationalError
    assert mapped_op.__cause__ is op_err


@pytest.mark.parametrize(
    ("sql_text", "rowcount", "lastrowid", "expected_id"),
    [
        ("INSERT INTO t (a) VALUES (1)", 1, 7, 7),
        ("INSERT INTO t (a) VALUES (1)", 0, 7, None),
        ("UPDATE t SET a = 2", 1, 0, None),
        ("DELETE FROM t WHERE id = 1", 1, 9, None),
    ],
)
def test_pymysql_dispatch_execute_last_inserted_id_matches_cache_hit(
    sql_text: str, rowcount: int, lastrowid: int, expected_id: int | None
) -> None:
    from unittest.mock import MagicMock

    cursor = MagicMock(description=None, rowcount=rowcount, lastrowid=lastrowid)
    driver = PyMysqlDriver(connection=MagicMock())
    result = driver.dispatch_execute(cursor, SQL(sql_text, statement_config=driver.statement_config))
    assert result.last_inserted_id == expected_id


def test_pymysql_execute_cache_hit_preserves_column_types() -> None:
    from unittest.mock import MagicMock

    from sqlspec.adapters.pymysql.core import execute_cache_hit
    from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
    from sqlspec.core.cache import CachedQuery

    cursor = MagicMock(description=[("id", 3, None, None, None, None, True)], rowcount=1)
    cursor.fetchall.return_value = [(1,)]
    conn = MagicMock()
    conn.cursor.return_value = cursor
    driver = PyMysqlDriver(connection=cast("Any", conn))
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
    assert result is not None
    assert result.get_metadata("column_types") == {"id": "int64"}
