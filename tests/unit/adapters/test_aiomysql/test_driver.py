"""Unit tests for the aiomysql driver transaction-state contract."""

from typing import Any, Self, cast

import pytest

from sqlspec.adapters.aiomysql._typing import AiomysqlPymysqlMySQLError
from sqlspec.adapters.aiomysql.core import create_mapped_exception
from sqlspec.adapters.aiomysql.driver import AiomysqlDriver
from sqlspec.exceptions import DatabaseConnectionError, OperationalError

pytest.importorskip("aiomysql", reason="aiomysql adapter requires the aiomysql package")

import aiomysql  # pyright: ignore


class _FakeConnection:
    def __init__(self, in_transaction: bool) -> None:
        self._in_transaction = in_transaction

    def get_transaction_status(self) -> bool:
        return self._in_transaction


@pytest.mark.parametrize("in_transaction", [True, False])
def test_connection_in_transaction_reflects_driver_state(in_transaction: bool) -> None:
    """_connection_in_transaction() must reflect the connection's real transaction status."""
    driver = AiomysqlDriver(connection=cast("Any", _FakeConnection(in_transaction)))
    assert driver._connection_in_transaction() is in_transaction


class _TransactionConnection:
    """Records native transaction calls and any statement executed through a cursor."""

    def __init__(self) -> None:
        self.begins = 0
        self.executed: list[str] = []

    async def begin(self) -> None:
        self.begins += 1

    def cursor(self, *_args: Any, **_kwargs: Any) -> "_TransactionCursor":
        return _TransactionCursor(self)

    def get_transaction_status(self) -> bool:
        return self.begins > 0


class _TransactionCursor:
    def __init__(self, connection: _TransactionConnection) -> None:
        self._connection = connection

    async def __aenter__(self) -> "Self":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def execute(self, sql: str, parameters: Any = None) -> None:
        _ = parameters
        self._connection.executed.append(sql)

    async def close(self) -> None:
        return None


async def test_begin_uses_the_native_call_instead_of_a_cursor_statement() -> None:
    """The driver's own begin avoids allocating a cursor for a single command."""
    connection = _TransactionConnection()
    driver = AiomysqlDriver(connection=cast("Any", connection))

    await driver.begin()

    assert connection.begins == 1
    assert connection.executed == []


async def test_aiomysql_create_pool_resolves_database_and_db_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    """AiomysqlConfig._create_pool normalizes database to db without raising duplicate keyword conflicts."""
    import aiomysql

    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    captured_kwargs: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> Any:
        captured_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(aiomysql, "create_pool", _fake_create_pool)
    config = AiomysqlConfig(connection_config={"host": "localhost", "database": "canonical_db", "db": "legacy_db"})
    await config._create_pool()
    assert captured_kwargs["db"] == "legacy_db"
    assert "database" not in captured_kwargs


def test_aiomysql_signature_namespace_includes_cursors() -> None:
    """AiomysqlConfig.get_signature_namespace includes AiomysqlDictCursor and AiomysqlRawCursor."""
    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    config = AiomysqlConfig(connection_config={"host": "localhost", "db": "test"})
    ns = config.get_signature_namespace()
    assert "AiomysqlDictCursor" in ns
    assert "AiomysqlRawCursor" in ns


async def test_aiomysql_execute_cache_hit_invokes_collect_rows_on_clean_query(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cached query without unescaped literal percent delegates to fast path and invokes collect_rows."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
    from sqlspec.core.cache import CachedQuery

    cursor = MagicMock()
    cursor.description = [("id", 3, None, None, None, None, None)]
    cursor.fetchall = AsyncMock(return_value=((1,),))
    cursor.execute = AsyncMock(return_value=None)

    conn = MagicMock()
    conn.cursor = AsyncMock(return_value=cursor)

    driver = AiomysqlDriver(connection=cast("Any", conn))
    collect_called: list[bool] = []
    original_collect_rows = AiomysqlDriver.collect_rows

    def _spy_collect_rows(*args: Any, **kwargs: Any) -> Any:
        collect_called.append(True)
        return original_collect_rows(*args, **kwargs)

    monkeypatch.setattr(AiomysqlDriver, "collect_rows", _spy_collect_rows)

    cached = CachedQuery(
        compiled_sql="SELECT 1",
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=0,
        processed_state=ProcessedState(compiled_sql="SELECT 1", execution_parameters=[], operation_type="SELECT"),
    )

    result = await driver._execute_cache_hit("SELECT 1", (), cached)
    assert bool(collect_called) is True
    assert result.data == [(1,)]


async def test_aiomysql_dispatch_execute_uses_statement_statement_config() -> None:
    """dispatch_execute compiles using statement.statement_config."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec import SQL
    from sqlspec.core import StatementConfig

    custom_config = StatementConfig(enable_caching=False)
    statement = SQL("SELECT 1", statement_config=custom_config)
    cursor = MagicMock()
    cursor.description = [("1", 3, None, None, None, None, None)]
    cursor.execute = AsyncMock()
    cursor.fetchall = AsyncMock(return_value=((1,),))
    cursor.rowcount = 1
    cursor.lastrowid = None

    driver = AiomysqlDriver(connection=MagicMock())
    result = await driver.dispatch_execute(cursor, statement)
    assert cursor.execute.called
    assert result.data_row_count == 1


async def test_aiomysql_dispatch_select_stream_uses_statement_config() -> None:
    """dispatch_select_stream compiles using statement.statement_config."""
    from unittest.mock import MagicMock

    from sqlspec import SQL
    from sqlspec.core import StatementConfig

    custom_config = StatementConfig(enable_caching=False)
    statement = SQL("SELECT 1", statement_config=custom_config)
    driver = AiomysqlDriver(connection=MagicMock())
    stream = driver.dispatch_select_stream(statement, chunk_size=10)
    assert stream is not None


async def test_aiomysql_dispatch_execute_script_delegates_to_super() -> None:
    """dispatch_execute_script emits script statement events via super()."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec import SQL

    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.description = None
    cursor.rowcount = 0
    cursor.lastrowid = None

    driver = AiomysqlDriver(connection=MagicMock())
    statement = SQL("SELECT 1; SELECT 2").as_script()
    result = await driver.dispatch_execute_script(cursor, statement)
    assert result.statement_count == 2
    assert result.successful_statements == 2


async def test_aiomysql_transaction_methods_catch_pymysql_error() -> None:
    """begin, commit, and rollback catch AiomysqlPymysqlError and raise mapped exception."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec.adapters.aiomysql._typing import AiomysqlPymysqlError
    from sqlspec.exceptions import SQLSpecError

    conn = MagicMock()
    conn.begin = AsyncMock(side_effect=AiomysqlPymysqlError(1045, "Access denied"))
    conn.commit = AsyncMock(side_effect=AiomysqlPymysqlError(1045, "Access denied"))
    conn.rollback = AsyncMock(side_effect=AiomysqlPymysqlError(1045, "Access denied"))

    driver = AiomysqlDriver(connection=conn)
    with pytest.raises(SQLSpecError):
        await driver.begin()
    with pytest.raises(SQLSpecError):
        await driver.commit()
    with pytest.raises(SQLSpecError):
        await driver.rollback()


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
def test_aiomysql_resolve_column_types_decimals(column_descriptor: tuple[Any, ...], expected: dict[str, str]) -> None:
    """_resolve_column_types in aiomysql.core emits exact decimal(P,S) tokens for NEWDECIMAL metadata."""
    from sqlspec.adapters.aiomysql.core import _resolve_column_types

    assert _resolve_column_types([column_descriptor]) == expected


async def test_aiomysql_stream_source_exposes_column_types_to_arrow_batches() -> None:
    """AiomysqlStreamSource sets column_types on start() so all-NULL streamed columns keep declared Arrow types."""
    import pyarrow as pa

    from sqlspec.adapters.aiomysql.core import AiomysqlStreamSource
    from sqlspec.driver import AsyncRowStream
    from sqlspec.utils.arrow_helpers import arrow_batches_from_async_rows

    class _StreamCursor:
        def __init__(self, description: list[tuple[Any, ...]], chunks: list[list[tuple[Any, ...]]]) -> None:
            self.description = description
            self._chunks = list(chunks)
            self.closed = False

        async def execute(self, statement: str, parameters: Any = None) -> None:
            _ = (statement, parameters)

        async def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
            _ = size
            return self._chunks.pop(0) if self._chunks else []

        async def close(self) -> None:
            self.closed = True

    class _StreamConnection:
        def __init__(self, stream_cursor: _StreamCursor) -> None:
            self._stream_cursor = stream_cursor

        async def cursor(self, cursor_type: Any = None) -> Any:
            _ = cursor_type
            return self._stream_cursor

        def get_transaction_status(self) -> bool:
            return False

    cursor = _StreamCursor(description=[("id", 3, None, None, None, None, True)], chunks=[[(None,), (None,)]])
    driver = AiomysqlDriver(connection=cast("Any", _StreamConnection(cursor)))
    source = AiomysqlStreamSource(driver, "SELECT id FROM demo", (), 10, set())
    await source.start()
    assert source.column_types == {"id": "int64"}
    await source.close()

    cursor_for_arrow = _StreamCursor(description=[("id", 3, None, None, None, None, True)], chunks=[[(None,), (None,)]])
    driver_for_arrow = AiomysqlDriver(connection=cast("Any", _StreamConnection(cursor_for_arrow)))
    stream: AsyncRowStream[dict[str, Any]] = AsyncRowStream(
        AiomysqlStreamSource(driver_for_arrow, "SELECT id FROM demo", (), 10, set())
    )
    resolved = await arrow_batches_from_async_rows(stream, batch_size=10)
    batches = [batch async for batch in resolved] if resolved is not None else []
    assert len(batches) == 1
    assert batches[0].schema.field("id").type == pa.int64()
    assert batches[0].column("id").to_pylist() == [None, None]


def test_aiomysql_maps_1040_and_bare_connection_error_classes() -> None:
    """Errno 1040 and uncoded InterfaceError/OperationalError map to failover-safe SQLSpec exceptions."""
    too_many = AiomysqlPymysqlMySQLError(1040, "Too many connections")
    iface_err = aiomysql.InterfaceError("Socket disconnected")
    op_err = aiomysql.OperationalError("Server lost")

    mapped_too_many = create_mapped_exception(too_many)
    mapped_iface = create_mapped_exception(iface_err)
    mapped_op = create_mapped_exception(op_err)

    assert type(mapped_too_many) is DatabaseConnectionError
    assert mapped_too_many.__cause__ is too_many
    assert type(mapped_iface) is DatabaseConnectionError
    assert mapped_iface.__cause__ is iface_err
    assert type(mapped_op) is OperationalError
    assert mapped_op.__cause__ is op_err


async def test_aiomysql_maps_client_bind_type_error_to_data_error() -> None:
    """A TypeError raised by the client while binding parameters maps to DataError."""
    from pymysql.converters import escape_item

    from sqlspec.adapters.aiomysql.driver import AiomysqlExceptionHandler
    from sqlspec.exceptions import DataError

    handler = AiomysqlExceptionHandler()
    async with handler:
        escape_item({"nested": 1}, "utf8mb4")

    assert type(handler.pending_exception) is DataError
    assert isinstance(handler.pending_exception.__cause__, TypeError)


async def test_aiomysql_does_not_map_type_error_raised_outside_the_client() -> None:
    """A TypeError that does not originate in the client propagates unchanged."""
    from sqlspec.adapters.aiomysql.driver import AiomysqlExceptionHandler

    handler = AiomysqlExceptionHandler()
    with pytest.raises(TypeError, match="list object expected; got tuple"):
        async with handler:
            raise TypeError("list object expected; got tuple")

    assert handler.pending_exception is None


@pytest.mark.parametrize(
    ("sql_text", "rowcount", "lastrowid", "expected_id"),
    [
        ("INSERT INTO t (a) VALUES (1)", 1, 7, 7),
        ("INSERT INTO t (a) VALUES (1)", 0, 7, None),
        ("UPDATE t SET a = 2", 1, 0, None),
        ("DELETE FROM t WHERE id = 1", 1, 9, None),
    ],
)
async def test_aiomysql_dispatch_execute_last_inserted_id_matches_cache_hit(
    sql_text: str, rowcount: int, lastrowid: int, expected_id: int | None
) -> None:
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec import SQL

    cursor = MagicMock(description=None, rowcount=rowcount, lastrowid=lastrowid)
    cursor.execute = AsyncMock()
    driver = AiomysqlDriver(connection=MagicMock())
    result = await driver.dispatch_execute(cursor, SQL(sql_text, statement_config=driver.statement_config))
    assert result.last_inserted_id == expected_id


async def test_aiomysql_execute_cache_hit_preserves_column_types() -> None:
    from unittest.mock import AsyncMock, MagicMock

    from sqlspec.adapters.aiomysql.core import execute_cache_hit
    from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
    from sqlspec.core.cache import CachedQuery

    cursor = MagicMock(description=[("id", 3, None, None, None, None, True)], rowcount=1)
    cursor.execute = AsyncMock()
    cursor.fetchall = AsyncMock(return_value=[(1,)])
    cursor.close = AsyncMock()
    conn = MagicMock()
    conn.cursor = AsyncMock(return_value=cursor)
    driver = AiomysqlDriver(connection=cast("Any", conn))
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
    result = await execute_cache_hit(
        conn, "SELECT id FROM t", (), cached, driver.statement_config, driver._cache_hit_state
    )
    assert result is not None
    assert result.get_metadata("column_types") == {"id": "int64"}
