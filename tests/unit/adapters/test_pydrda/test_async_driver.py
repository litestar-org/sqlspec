"""Unit tests for the compiled native async pyDRDA driver, streaming, and Arrow export."""

import logging
from typing import Any

import pyarrow as pa
import pytest

from sqlspec.adapters.pydrda.core import default_statement_config
from sqlspec.adapters.pydrda.data_dictionary import PydrdaAsyncDataDictionary
from sqlspec.adapters.pydrda.driver import PydrdaAsyncDriver, PydrdaAsyncExceptionHandler, PydrdaAsyncStreamSource
from sqlspec.adapters.pydrda.pool import _is_async_connection_open
from sqlspec.core.statement import SQL
from sqlspec.driver._stream import AsyncRowStream
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, SQLSpecError, UniqueViolationError
from tests.unit.adapters.test_pydrda._fakes import (
    FakePydrdaAsyncConnection,
    FakePydrdaAsyncCursor,
    FakePydrdaDisconnectByPeer,
    FakePydrdaError,
    pydrda_error,
)

pytestmark = pytest.mark.anyio

UNSAFE_SAVEPOINT_NAMES = ("sp; DROP TABLE t", "", "1invalid", "sp name", "sp-1")


def _cached_config() -> Any:
    return default_statement_config.replace(enable_caching=True)


def _driver(
    connection: FakePydrdaAsyncConnection,
    *,
    autocommit: bool = True,
    enable_caching: bool = True,
    driver_features: dict[str, Any] | None = None,
) -> PydrdaAsyncDriver:
    config = default_statement_config.replace(enable_caching=enable_caching)
    return PydrdaAsyncDriver(
        connection=connection, statement_config=config, driver_features=driver_features, autocommit=autocommit
    )


async def test_async_driver_metadata_and_data_dictionary() -> None:
    """Async driver exposes the Db2 dialect and lazily caches PydrdaAsyncDataDictionary."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn)

    assert driver.dialect == "db2"
    dd = driver.data_dictionary
    assert isinstance(dd, PydrdaAsyncDataDictionary)
    assert driver.data_dictionary is dd


async def test_async_autocommit_insert_commits_on_cache_miss_and_cache_hit() -> None:
    """Executing the same INSERT twice under autocommit=True commits on both miss and cache hit."""
    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(rowcount=1), FakePydrdaAsyncCursor(rowcount=1)])
    driver = _driver(conn, autocommit=True, enable_caching=True)
    sql = "INSERT INTO items (name) VALUES (?)"

    first = await driver.execute(sql, ("alpha",))
    second = await driver.execute(sql, ("beta",))

    assert first.rows_affected == 1
    assert second.rows_affected == 1
    assert conn.commits == 2
    assert conn.uncommitted_writes == 0
    assert driver._connection_in_transaction() is False


async def test_async_autocommit_select_never_commits_on_cache_miss_or_hit() -> None:
    """Plain SELECT statements emit zero commits on both cache miss and cache hit."""
    description = [("ID", 492, None, None, None, None, False), ("NAME", 448, None, None, None, None, True)]
    conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rows=[(1, "alpha")], description=description),
            FakePydrdaAsyncCursor(rows=[(2, "beta")], description=description),
        ]
    )
    driver = _driver(conn, autocommit=True, enable_caching=True)
    sql = "SELECT id, name FROM items WHERE id = ?"

    first = await driver.execute(sql, (1,))
    second = await driver.execute(sql, (2,))

    assert first.get_data() == [{"id": 1, "name": "alpha"}]
    assert second.get_data() == [{"id": 2, "name": "beta"}]
    assert conn.commits == 0


async def test_async_autocommit_final_table_insert_commits_on_miss_and_hit() -> None:
    """FINAL TABLE (INSERT ...) returns rows and commits under autocommit=True on miss and hit."""
    description = [("ID", 492, None, None, None, None, False)]
    conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rows=[(10,)], description=description),
            FakePydrdaAsyncCursor(rows=[(11,)], description=description),
        ]
    )
    driver = _driver(conn, autocommit=True, enable_caching=True)
    sql = "SELECT id FROM FINAL TABLE (INSERT INTO items (name) VALUES (?))"

    first = await driver.execute(sql, ("alpha",))
    second = await driver.execute(sql, ("beta",))

    assert first.get_data() == [{"id": 10}]
    assert second.get_data() == [{"id": 11}]
    assert conn.commits == 2


@pytest.mark.parametrize(("finish", "expected_commits", "expected_rollbacks"), [("commit", 1, 0), ("rollback", 0, 1)])
async def test_async_explicit_transaction_defers_commits_for_miss_and_cache_hit(
    finish: str, expected_commits: int, expected_rollbacks: int
) -> None:
    """Writes inside begin() defer commits on both cache miss and hit, then restore autocommit."""
    conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rowcount=1),
            FakePydrdaAsyncCursor(rowcount=1),
            FakePydrdaAsyncCursor(rowcount=1),
        ]
    )
    driver = _driver(conn, autocommit=True, enable_caching=True)
    sql = "INSERT INTO items (name) VALUES (?)"

    await driver.begin()
    await driver.begin()
    assert driver._connection_in_transaction() is True
    assert driver._autocommit_box == [False]

    await driver.execute(sql, ("first",))
    await driver.execute(sql, ("second",))
    assert conn.commits == 0

    await getattr(driver, finish)()
    assert conn.commits == expected_commits
    assert conn.rollbacks == expected_rollbacks
    assert driver._connection_in_transaction() is False
    assert driver._autocommit_box == [True]

    await driver.execute(sql, ("after",))
    assert conn.commits == expected_commits + 1


async def test_async_autocommit_false_never_auto_commits_and_tracks_baseline_changes() -> None:
    """Drivers with autocommit=False defer commits on miss, cache hit, and FINAL TABLE writes."""
    description = [("ID", 492, None, None, None, None, False)]
    conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rowcount=1),
            FakePydrdaAsyncCursor(rowcount=1),
            FakePydrdaAsyncCursor(rows=[(7,)], description=description),
            FakePydrdaAsyncCursor(rowcount=1),
        ]
    )
    driver = _driver(conn, autocommit=False, enable_caching=True)
    insert_sql = "INSERT INTO items (name) VALUES (?)"

    assert driver._connection_in_transaction() is True
    await driver.execute(insert_sql, ("one",))
    await driver.execute(insert_sql, ("two",))
    await driver.execute("SELECT id FROM FINAL TABLE (INSERT INTO items (name) VALUES (?))", ("three",))
    assert conn.commits == 0

    driver._set_autocommit_baseline(True)
    assert driver._autocommit_box == [True]
    assert driver._connection_in_transaction() is False
    await driver.execute(insert_sql, ("four",))
    assert conn.commits == 1


@pytest.mark.parametrize(
    ("autocommit", "in_tx", "expected_commits"),
    [(True, False, 1), (True, True, 0), (False, False, 0)],
    ids=["autocommit", "explicit_tx", "autocommit_off"],
)
async def test_async_execute_many_normalizes_negative_rowcount_and_autocommit(
    autocommit: bool, in_tx: bool, expected_commits: int
) -> None:
    """execute_many normalizes negative -N rowcount totals to -1 and commits once when appropriate."""
    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(rowcount=-1)])
    driver = _driver(conn, autocommit=autocommit)
    if in_tx:
        await driver.begin()

    result = await driver.execute_many("INSERT INTO items (name) VALUES (?)", [("a",), ("b",), ("c",)])

    assert result.rows_affected == -1
    assert conn.commits == expected_commits


async def test_async_execute_many_empty_batch_returns_zero_without_commit() -> None:
    """An empty execute_many batch reports 0 affected rows and does not commit."""
    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(rowcount=-1)])
    driver = _driver(conn, autocommit=True)

    result = await driver.execute_many("INSERT INTO items (name) VALUES (?)", [])

    assert result.rows_affected == 0
    assert conn.commits == 0


@pytest.mark.parametrize(
    ("autocommit", "in_tx", "expected_commits"),
    [(True, False, 1), (True, True, 0), (False, False, 0)],
    ids=["autocommit", "explicit_tx", "autocommit_off"],
)
async def test_async_execute_script_ddl_commits_once_on_completion(
    autocommit: bool, in_tx: bool, expected_commits: int
) -> None:
    """Multi-statement DDL/DML scripts commit once after all statements succeed under autocommit."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn, autocommit=autocommit)
    if in_tx:
        await driver.begin()

    result = await driver.execute_script(
        "CREATE TABLE items (id INT); INSERT INTO items (id) VALUES (1); INSERT INTO items (id) VALUES (2)"
    )

    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert conn.commits == expected_commits


async def test_async_execute_script_bound_statements_dispatch_individually() -> None:
    """Bound script statements execute through _dispatch_bound_script and commit writes."""
    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(rowcount=1)])
    driver = _driver(conn, autocommit=True)
    script_sql = SQL("INSERT INTO items (name) VALUES (?); INSERT INTO items (name) VALUES (?)", "a", "b")

    result = await driver.execute_script(script_sql)

    assert result.total_statements == 2
    assert result.successful_statements == 2
    assert conn.commits == 2


async def test_async_savepoint_valid_emits_retain_cursors_without_commit() -> None:
    """create_savepoint emits SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS without committing."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn, autocommit=True)

    await driver.create_savepoint("sp_valid_1")

    assert conn.executed == [("SAVEPOINT sp_valid_1 ON ROLLBACK RETAIN CURSORS", ())]
    assert conn.commits == 0


@pytest.mark.parametrize("bad_name", UNSAFE_SAVEPOINT_NAMES)
async def test_async_savepoint_rejects_unsafe_names(bad_name: str) -> None:
    """Unsafe savepoint identifiers raise SQLSpecError before hitting the wire."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn)

    with pytest.raises(SQLSpecError):
        await driver.create_savepoint(bad_name)

    assert conn.executed == []


@pytest.mark.parametrize(
    "driver_error",
    [FakePydrdaDisconnectByPeer("peer reset"), OSError("connection reset by peer")],
    ids=["disconnect_by_peer", "os_error"],
)
async def test_async_disconnect_and_socket_errors_map_to_connection_error(driver_error: BaseException) -> None:
    """DisconnectByPeer and OSError map to DatabaseConnectionError across execute, commit, and rollback."""
    exec_conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(error=driver_error)])
    exec_driver = _driver(exec_conn)
    with pytest.raises(DatabaseConnectionError):
        await exec_driver.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")

    commit_conn = FakePydrdaAsyncConnection(commit_error=driver_error)
    commit_driver = _driver(commit_conn)
    await commit_driver.begin()
    with pytest.raises(DatabaseConnectionError):
        await commit_driver.commit()

    rollback_conn = FakePydrdaAsyncConnection(rollback_error=driver_error)
    rollback_driver = _driver(rollback_conn)
    await rollback_driver.begin()
    with pytest.raises(DatabaseConnectionError):
        await rollback_driver.rollback()
    assert rollback_driver._in_transaction is False
    assert rollback_driver._autocommit_box == [True]


async def test_async_exception_handler_maps_driver_errors_and_passes_other_errors() -> None:
    """PydrdaAsyncExceptionHandler maps driver SQLSTATE errors and lets unrelated errors propagate."""
    handler = PydrdaAsyncExceptionHandler()
    async with handler:
        raise FakePydrdaError("SQLSTATE=23505 SQLCODE=-803 duplicate key")
    assert isinstance(handler.pending_exception, UniqueViolationError)

    passthrough = PydrdaAsyncExceptionHandler()
    with pytest.raises(ValueError, match="unrelated"):
        async with passthrough:
            raise ValueError("unrelated")
    assert passthrough.pending_exception is None


@pytest.mark.parametrize("cached_hit", [False, True], ids=["cache_miss", "cache_hit"])
async def test_async_select_to_arrow_preserves_declared_column_types_on_all_null_rows(cached_hit: bool) -> None:
    """select_to_arrow preserves declared Arrow types even when every column value is NULL."""
    description = [
        ("ID", 492, None, None, None, None, True),
        ("COUNT_VAL", 496, None, None, None, None, True),
        ("AMOUNT", 484, None, None, 10, 2, True),
        ("CREATED_AT", 392, None, None, None, None, True),
        ("ACTIVE", 2436, None, None, None, None, True),
        ("LABEL", 448, None, None, None, None, True),
    ]
    all_null_row = (None, None, None, None, None, None)
    cursors = [
        FakePydrdaAsyncCursor(rows=[all_null_row], description=description),
        FakePydrdaAsyncCursor(rows=[all_null_row], description=description),
    ]
    conn = FakePydrdaAsyncConnection(cursors=cursors)
    driver = _driver(conn, enable_caching=True)
    sql = "SELECT id, count_val, amount, created_at, active, label FROM typed_items WHERE id IS NULL"

    if cached_hit:
        await driver.execute(sql)

    arrow_result = await driver.select_to_arrow(sql)
    table = arrow_result.data
    assert isinstance(table, pa.Table)
    assert table.num_rows == 1
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("count_val").type == pa.int32()
    assert table.schema.field("amount").type == pa.decimal128(10, 2)
    assert pa.types.is_timestamp(table.schema.field("created_at").type)
    assert table.schema.field("active").type == pa.bool_()
    assert table.schema.field("label").type == pa.string()


async def test_async_select_to_arrow_native_only_raises_configuration_error() -> None:
    """select_to_arrow(..., native_only=True) raises ImproperConfigurationError."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn)

    with pytest.raises(ImproperConfigurationError):
        await driver.select_to_arrow("SELECT 1 FROM SYSIBM.SYSDUMMY1", native_only=True)


async def test_async_stream_yields_lowercase_dict_rows_and_closes_cursor() -> None:
    """AsyncRowStream iterates chunks as coerced lowercase dicts and closes its cursor on exit."""
    description = [("ID", 492, None, None, None, None, False), ("PAYLOAD", 404, None, None, None, None, True)]
    cursor = FakePydrdaAsyncCursor(
        rows=[(1, bytearray(b"ab")), (2, bytearray(b"cd")), (3, bytearray(b"ef"))], description=description
    )
    conn = FakePydrdaAsyncConnection(cursors=[cursor])
    driver = _driver(conn)

    stream = driver.select_stream("SELECT id, payload FROM items", chunk_size=2)
    assert isinstance(stream, AsyncRowStream)
    collected: list[dict[str, Any]] = []
    async with stream:
        collected = [row async for row in stream]

    assert collected == [{"id": 1, "payload": b"ab"}, {"id": 2, "payload": b"cd"}, {"id": 3, "payload": b"ef"}]
    assert cursor.closed is True


async def test_async_stream_source_populates_column_types_and_closes_on_start_error() -> None:
    """PydrdaAsyncStreamSource populates column_types and closes its cursor when start() fails."""
    description = [("ID", 492, None, None, None, None, False), ("NAME", 448, None, None, None, None, True)]
    good_cursor = FakePydrdaAsyncCursor(rows=[(1, "alpha")], description=description)
    good_conn = FakePydrdaAsyncConnection(cursors=[good_cursor])
    good_driver = _driver(good_conn)
    source = PydrdaAsyncStreamSource(good_driver, "SELECT id, name FROM items", None, chunk_size=10)

    await source.start()
    chunk = await source.fetch_chunk()
    empty_chunk = await source.fetch_chunk()
    await source.close()

    assert chunk == [{"id": 1, "name": "alpha"}]
    assert empty_chunk == []
    assert source.column_types == {"id": "int64", "name": "string"}
    assert good_cursor.closed is True

    bad_cursor = FakePydrdaAsyncCursor(error=FakePydrdaDisconnectByPeer("dropped"))
    bad_conn = FakePydrdaAsyncConnection(cursors=[bad_cursor])
    bad_driver = _driver(bad_conn)
    failing_source = PydrdaAsyncStreamSource(bad_driver, "SELECT 1 FROM SYSIBM.SYSDUMMY1", None, chunk_size=10)

    with pytest.raises(DatabaseConnectionError):
        await failing_source.start()
    assert bad_cursor.closed is True


async def test_async_dispatch_select_stream_returns_none_for_dml() -> None:
    """dispatch_select_stream returns None for non-row-returning statements."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn)
    stmt = SQL("INSERT INTO items (name) VALUES (?)", "alpha", statement_config=_cached_config())

    assert driver.dispatch_select_stream(stmt, chunk_size=10) is None


async def test_async_migration_session_schema_captures_restores_and_quotes_mixed_case() -> None:
    """set_migration_session_schema captures initial schema once and reset restores it quoted."""
    capture_cursor = FakePydrdaAsyncCursor(rows=[("MixedSchema",)], description=[("1", 448)])
    second_cursor = FakePydrdaAsyncCursor()
    restore_cursor = FakePydrdaAsyncCursor()
    conn = FakePydrdaAsyncConnection(cursors=[capture_cursor, second_cursor, restore_cursor])
    driver = _driver(conn)

    await driver.set_migration_session_schema("app_schema")
    await driver.set_migration_session_schema("other_schema")
    await driver.reset_migration_session_schema()
    await driver.reset_migration_session_schema()

    assert conn.executed == [
        ("VALUES CURRENT SCHEMA", None),
        ('SET CURRENT SCHEMA "APP_SCHEMA"', None),
        ('SET CURRENT SCHEMA "OTHER_SCHEMA"', None),
        ('SET CURRENT SCHEMA "MixedSchema"', None),
    ]
    assert capture_cursor.closed is True
    assert second_cursor.closed is True
    assert restore_cursor.closed is True


@pytest.mark.parametrize(("rows", "expected"), [([(1,)], True), ([], False)], ids=["exists", "missing"])
async def test_async_has_schema_normalizes_identifier_and_closes_cursor(rows: list[tuple[int]], expected: bool) -> None:
    """has_schema queries SYSCAT.SCHEMATA with normalized identifier and closes cursor."""
    cursor = FakePydrdaAsyncCursor(rows=rows, description=[("1", 496)])
    conn = FakePydrdaAsyncConnection(cursors=[cursor])
    driver = _driver(conn)

    exists = await driver.has_schema("app_schema")

    assert exists is expected
    assert conn.executed == [("SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?", ("APP_SCHEMA",))]
    assert cursor.closed is True


@pytest.mark.parametrize(
    ("autocommit_baseline", "in_tx", "expected_rollbacks"),
    [(True, False, 0), (True, True, 1), (False, False, 1), (False, True, 1)],
    ids=["autocommit_clean", "autocommit_in_tx", "manual_clean", "manual_in_tx"],
)
async def test_async_release_open_work_rolls_back_only_when_needed(
    autocommit_baseline: bool, in_tx: bool, expected_rollbacks: int
) -> None:
    """_release_open_work skips clean autocommit sessions and rolls back open or manual UOWs."""
    conn = FakePydrdaAsyncConnection()
    driver = _driver(conn, autocommit=autocommit_baseline)
    if in_tx:
        await driver.begin()

    await driver._release_open_work(autocommit_baseline=autocommit_baseline)

    assert conn.rollbacks == expected_rollbacks
    assert conn.closed is False
    assert driver._in_transaction is False


@pytest.mark.parametrize(
    "rollback_error",
    [FakePydrdaDisconnectByPeer("peer closed"), OSError("broken pipe")],
    ids=["disconnect", "os_error"],
)
async def test_async_release_open_work_logs_closes_and_suppresses_rollback_failure(
    rollback_error: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    """When rollback fails during release, _release_open_work logs, closes connection, and does not raise."""
    conn = FakePydrdaAsyncConnection(rollback_error=rollback_error)
    driver = _driver(conn, autocommit=True)
    await driver.begin()

    with caplog.at_level(logging.DEBUG, logger="sqlspec.adapters.pydrda"):
        await driver._release_open_work(autocommit_baseline=True)

    assert conn.closed is True
    assert driver._in_transaction is False
    assert any("pydrda.session.rollback_failed" in record.getMessage() for record in caplog.records)


async def test_async_uppercase_column_names_when_lowercase_disabled() -> None:
    """Setting enable_lowercase_column_names=False preserves uppercase DB2 column names."""
    description = [("USER_ID", 492, None, None, None, None, False)]
    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(rows=[(42,)], description=description)])
    driver = _driver(conn, driver_features={"enable_lowercase_column_names": False})

    result = await driver.execute("SELECT user_id FROM users")

    assert result.get_data() == [{"USER_ID": 42}]


async def test_async_cache_hit_fallback_when_executor_cleared_or_hook_overridden() -> None:
    """Async cache hits fall back cleanly when ``set_cached_statement_executor(None)`` or a hook override is active."""
    description = [("ID", 492, None, None, None, None, False)]
    conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rows=[(1,)], description=description),
            FakePydrdaAsyncCursor(rows=[(2,)], description=description),
        ]
    )
    driver = _driver(conn, enable_caching=True)
    driver.set_cached_statement_executor(None)
    assert driver._cache_hit_executor is None
    assert driver._cache_hit_state is None

    first = await driver.execute("SELECT id FROM items WHERE id = ?", (1,))
    second = await driver.execute("SELECT id FROM items WHERE id = ?", (2,))
    assert first.get_data() == [{"id": 1}]
    assert second.get_data() == [{"id": 2}]

    with_cursor_calls: list[int] = []

    class _HookedAsyncDriver(PydrdaAsyncDriver):
        def with_cursor(self, connection: Any) -> Any:
            with_cursor_calls.append(1)
            return super().with_cursor(connection)

    sub_conn = FakePydrdaAsyncConnection(
        cursors=[
            FakePydrdaAsyncCursor(rows=[(10,)], description=description),
            FakePydrdaAsyncCursor(rows=[(20,)], description=description),
        ]
    )
    sub_driver = _HookedAsyncDriver(sub_conn, statement_config=_cached_config())
    assert sub_driver._cache_hit_executor is None

    sub_first = await sub_driver.execute("SELECT id FROM items WHERE id = ?", (10,))
    sub_second = await sub_driver.execute("SELECT id FROM items WHERE id = ?", (20,))
    assert sub_first.get_data() == [{"id": 10}]
    assert sub_second.get_data() == [{"id": 20}]
    assert len(with_cursor_calls) == 2


@pytest.mark.parametrize(
    ("autocommit", "in_tx", "expected_rollbacks"),
    [(True, False, 1), (True, True, 0), (False, False, 0)],
    ids=["autocommit", "explicit_tx", "manual"],
)
async def test_async_execute_many_mid_batch_failure_rolls_back_under_autocommit(
    autocommit: bool, in_tx: bool, expected_rollbacks: int
) -> None:
    """Async mid-batch failure rolls back uncommitted writes only under emulated autocommit."""
    calls = 0

    def fail_on_second(query: str, args: Any) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]] | None, int]:
        nonlocal calls
        del query, args
        calls += 1
        if calls == 2:
            raise pydrda_error(-803, "23505", "duplicate key on second row")
        return [], None, 1

    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(responder=fail_on_second)])
    driver = _driver(conn, autocommit=autocommit)
    if in_tx:
        await driver.begin()

    with pytest.raises(UniqueViolationError):
        await driver.execute_many("INSERT INTO items (id) VALUES (?)", [(1,), (2,), (3,)])

    assert conn.commits == 0
    assert conn.rollbacks == expected_rollbacks
    if expected_rollbacks:
        assert conn.uncommitted_writes == 0


@pytest.mark.parametrize(
    ("autocommit", "in_tx", "expected_rollbacks"),
    [(True, False, 1), (True, True, 0), (False, False, 0)],
    ids=["autocommit", "explicit_tx", "manual"],
)
async def test_async_execute_script_mid_script_failure_rolls_back_under_autocommit(
    autocommit: bool, in_tx: bool, expected_rollbacks: int
) -> None:
    """Async mid-script failure rolls back uncommitted writes under autocommit (both raw and bound)."""
    calls = 0

    def fail_on_second(query: str, args: Any) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]] | None, int]:
        nonlocal calls
        del query, args
        calls += 1
        if calls == 2:
            raise pydrda_error(-803, "23505", "duplicate key on second statement")
        return [], None, 1

    conn = FakePydrdaAsyncConnection(cursors=[FakePydrdaAsyncCursor(responder=fail_on_second)])
    driver = _driver(conn, autocommit=autocommit)
    if in_tx:
        await driver.begin()

    with pytest.raises(UniqueViolationError):
        await driver.execute_script("INSERT INTO items (id) VALUES (1); INSERT INTO items (id) VALUES (2)")

    assert conn.commits == 0
    assert conn.rollbacks == expected_rollbacks

    bound_calls = 0

    def fail_bound_second(query: str, args: Any) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]] | None, int]:
        nonlocal bound_calls
        del query, args
        bound_calls += 1
        if bound_calls == 2:
            raise pydrda_error(-803, "23505", "duplicate key on second bound stmt")
        return [], None, 1

    bound_conn = FakePydrdaAsyncConnection(
        cursors=[FakePydrdaAsyncCursor(responder=fail_bound_second)],
        rollback_error=OSError("rollback failed") if autocommit and not in_tx else None,
    )
    bound_driver = _driver(bound_conn, autocommit=autocommit)
    if in_tx:
        await bound_driver.begin()

    with pytest.raises(UniqueViolationError):
        await bound_driver.execute_script(
            SQL("INSERT INTO items (id) VALUES (?); INSERT INTO items (id) VALUES (?)", 1, 2)
        )


async def test_async_release_open_work_forces_socket_close_when_close_raises() -> None:
    """Async ``_release_open_work`` still closes ``sock`` if ``connection.close()`` raises after rollback failure."""

    class _EarlyRaisingAsyncConn(FakePydrdaAsyncConnection):
        async def close(self) -> None:
            msg = "RDBRLLBCK send failed"
            raise BrokenPipeError(msg)

    conn = _EarlyRaisingAsyncConn(rollback_error=FakePydrdaDisconnectByPeer("lost"))
    driver = _driver(conn, autocommit=False)
    assert _is_async_connection_open(conn) is True

    await driver._release_open_work(autocommit_baseline=False)

    assert conn.sock.closed is True
    assert _is_async_connection_open(conn) is False
