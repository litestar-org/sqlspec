"""Core IBM Db2 LUW integration tests for the pure-Python pyDRDA adapter."""

import asyncio
from collections.abc import Generator
from typing import Any

import pytest

pytest.importorskip("drda")

from sqlspec.adapters.pydrda import (
    PydrdaAsyncConfig,
    PydrdaAsyncDriver,
    PydrdaConnectionParams,
    PydrdaSyncConfig,
    PydrdaSyncDriver,
)
from sqlspec.adapters.pydrda.core import extract_sqlstate
from sqlspec.exceptions import ConnectionTimeoutError, NotNullViolationError, SQLParsingError, UniqueViolationError

pytestmark = [pytest.mark.pydrda, pytest.mark.integration, pytest.mark.xdist_group("db2")]

_ITEMS_TABLE_EXISTS_SQL = (
    "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = 'TEST_PYDRDA_ITEMS'"
)
_LOBS_TABLE_EXISTS_SQL = (
    "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = 'TEST_PYDRDA_LOBS'"
)
_LOB_PAYLOAD_BYTES = 8192
_PYDRDA_PARAM_LOB_XFAIL_REASON = (
    "Upstream pydrda omits EXTDTA on parameterized SELECT (packOPNQRY_with_params sends DYNDTAFMT=0xF1 separately)"
)


@pytest.fixture
def clean_items_table(pydrda_session: PydrdaSyncDriver) -> Generator[None, None, None]:
    """Create ``TEST_PYDRDA_ITEMS`` fresh and drop it after each test."""
    _drop_table_if_exists(pydrda_session, _ITEMS_TABLE_EXISTS_SQL, "TEST_PYDRDA_ITEMS")
    pydrda_session.execute_script(
        "CREATE TABLE TEST_PYDRDA_ITEMS (id INT NOT NULL PRIMARY KEY, name VARCHAR(64) NOT NULL)"
    )
    pydrda_session.commit()
    yield
    pydrda_session.rollback()
    _drop_table_if_exists(pydrda_session, _ITEMS_TABLE_EXISTS_SQL, "TEST_PYDRDA_ITEMS")


@pytest.fixture
def clean_lobs_table(pydrda_session: PydrdaSyncDriver) -> Generator[None, None, None]:
    """Create ``TEST_PYDRDA_LOBS`` fresh and drop it after each test."""
    _drop_table_if_exists(pydrda_session, _LOBS_TABLE_EXISTS_SQL, "TEST_PYDRDA_LOBS")
    pydrda_session.execute_script(
        "CREATE TABLE TEST_PYDRDA_LOBS (id INT NOT NULL PRIMARY KEY, payload_blob BLOB(2M), payload_clob CLOB(2M))"
    )
    pydrda_session.commit()
    yield
    pydrda_session.rollback()
    _drop_table_if_exists(pydrda_session, _LOBS_TABLE_EXISTS_SQL, "TEST_PYDRDA_LOBS")


def test_pydrda_sync_connection_ping(pydrda_session: PydrdaSyncDriver) -> None:
    """A synchronous pyDRDA session answers a query against ``SYSIBM.SYSDUMMY1``."""
    assert pydrda_session.select_value("SELECT 1 FROM SYSIBM.SYSDUMMY1") == 1


@pytest.mark.anyio
async def test_pydrda_async_connection_ping(pydrda_async_session: PydrdaAsyncDriver) -> None:
    """A native asynchronous pyDRDA session answers a query against ``SYSIBM.SYSDUMMY1``."""
    assert await pydrda_async_session.select_value("SELECT 1 FROM SYSIBM.SYSDUMMY1") == 1


def test_pydrda_sync_special_registers(
    pydrda_session: PydrdaSyncDriver, pydrda_connection_config: PydrdaConnectionParams
) -> None:
    """Special registers report the connected database and user default schema in sync mode."""
    row = pydrda_session.select_one(
        "SELECT CURRENT SERVER AS server, CURRENT SCHEMA AS current_schema FROM SYSIBM.SYSDUMMY1"
    )
    assert str(row["server"]).strip() == str(pydrda_connection_config["database"]).upper()
    assert str(row["current_schema"]).strip() == str(pydrda_connection_config["user"]).upper()


@pytest.mark.anyio
async def test_pydrda_async_special_registers(
    pydrda_async_session: PydrdaAsyncDriver, pydrda_connection_config: PydrdaConnectionParams
) -> None:
    """Special registers report the connected database and user default schema in async mode."""
    row = await pydrda_async_session.select_one(
        "SELECT CURRENT SERVER AS server, CURRENT SCHEMA AS current_schema FROM SYSIBM.SYSDUMMY1"
    )
    assert str(row["server"]).strip() == str(pydrda_connection_config["database"]).upper()
    assert str(row["current_schema"]).strip() == str(pydrda_connection_config["user"]).upper()


def test_pydrda_sync_autocommit_and_explicit_rollback(
    pydrda_sync_config: PydrdaSyncConfig, pydrda_session: PydrdaSyncDriver, clean_items_table: None
) -> None:
    """Autocommit persists inserts across sessions while explicit ``begin()`` + ``rollback()`` discards them."""
    pydrda_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (1, "autocommitted"))

    with pydrda_sync_config.provide_session() as reader:
        assert reader.select_one("SELECT id, name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (1,)) == {
            "id": 1,
            "name": "autocommitted",
        }

    pydrda_session.begin()
    pydrda_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (2, "rolled_back"))
    pydrda_session.rollback()

    with pydrda_sync_config.provide_session() as reader:
        assert reader.select_value("SELECT COUNT(*) FROM TEST_PYDRDA_ITEMS WHERE id = ?", (2,)) == 0


@pytest.mark.anyio
async def test_pydrda_async_autocommit_and_explicit_rollback(
    clean_items_table: None, pydrda_async_config: PydrdaAsyncConfig, pydrda_async_session: PydrdaAsyncDriver
) -> None:
    """Async autocommit persists writes across sessions while explicit ``begin()`` + ``rollback()`` discards them."""
    await pydrda_async_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (11, "async_auto"))

    async with pydrda_async_config.provide_session() as reader:
        assert await reader.select_one("SELECT id, name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (11,)) == {
            "id": 11,
            "name": "async_auto",
        }

    await pydrda_async_session.begin()
    await pydrda_async_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (12, "async_rollback"))
    await pydrda_async_session.rollback()

    async with pydrda_async_config.provide_session() as reader:
        assert await reader.select_value("SELECT COUNT(*) FROM TEST_PYDRDA_ITEMS WHERE id = ?", (12,)) == 0


def test_pydrda_sync_savepoint_rollback_retains_open_cursor(
    pydrda_session: PydrdaSyncDriver, clean_items_table: None
) -> None:
    """Rolling back to a sync savepoint discards later inserts while keeping an earlier open cursor readable."""
    pydrda_session.execute_many(
        "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", [(30, "first"), (31, "second")]
    )
    pydrda_session.commit()

    pydrda_session.begin()
    with pydrda_session.with_cursor(pydrda_session.connection) as cursor:
        cursor.execute("SELECT id FROM TEST_PYDRDA_ITEMS ORDER BY id")
        first = cursor.fetchone()
        pydrda_session.create_savepoint("sp_sync_partial")
        pydrda_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (32, "discarded"))
        pydrda_session.rollback_to_savepoint("sp_sync_partial")
        second = cursor.fetchone()
    pydrda_session.commit()

    assert [first[0], second[0]] == [30, 31]
    assert pydrda_session.select_value("SELECT COUNT(*) FROM TEST_PYDRDA_ITEMS WHERE id = ?", (32,)) == 0


@pytest.mark.anyio
async def test_pydrda_async_savepoint_rollback_retains_open_cursor(
    clean_items_table: None, pydrda_async_session: PydrdaAsyncDriver
) -> None:
    """Rolling back to an async savepoint discards later inserts while keeping an earlier open cursor readable."""
    await pydrda_async_session.execute_many(
        "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", [(40, "first"), (41, "second")]
    )
    await pydrda_async_session.commit()

    await pydrda_async_session.begin()
    async with pydrda_async_session.with_cursor(pydrda_async_session.connection) as cursor:
        await cursor.execute("SELECT id FROM TEST_PYDRDA_ITEMS ORDER BY id")
        first = await cursor.fetchone()
        await pydrda_async_session.create_savepoint("sp_async_partial")
        await pydrda_async_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (42, "discarded"))
        await pydrda_async_session.rollback_to_savepoint("sp_async_partial")
        second = await cursor.fetchone()
    await pydrda_async_session.commit()

    assert [first[0], second[0]] == [40, 41]
    assert await pydrda_async_session.select_value("SELECT COUNT(*) FROM TEST_PYDRDA_ITEMS WHERE id = ?", (42,)) == 0


@pytest.mark.xfail(reason=_PYDRDA_PARAM_LOB_XFAIL_REASON, strict=False)
@pytest.mark.parametrize(
    ("row_id", "blob_payload", "clob_payload"),
    [(1, b"x" * _LOB_PAYLOAD_BYTES, "a" * _LOB_PAYLOAD_BYTES)],
    ids=["extdta-8kb"],
)
def test_pydrda_sync_large_lob_round_trip(
    pydrda_session: PydrdaSyncDriver, clean_lobs_table: None, row_id: int, blob_payload: bytes, clob_payload: str
) -> None:
    """Synchronous execution round-trips multi-kilobyte BLOB and CLOB payloads over DRDA EXTDTA."""
    pydrda_session.execute(
        "INSERT INTO TEST_PYDRDA_LOBS (id, payload_blob, payload_clob) VALUES (?, ?, ?)",
        (row_id, blob_payload, clob_payload),
    )

    row = pydrda_session.select_one("SELECT payload_blob, payload_clob FROM TEST_PYDRDA_LOBS WHERE id = ?", (row_id,))

    assert bytes(row["payload_blob"]) == blob_payload
    assert row["payload_clob"] == clob_payload


@pytest.mark.anyio
@pytest.mark.xfail(reason=_PYDRDA_PARAM_LOB_XFAIL_REASON, strict=False)
@pytest.mark.parametrize(
    ("row_id", "blob_payload", "clob_payload"),
    [(2, b"x" * _LOB_PAYLOAD_BYTES, "a" * _LOB_PAYLOAD_BYTES)],
    ids=["extdta-8kb"],
)
async def test_pydrda_async_large_lob_round_trip(
    clean_lobs_table: None, pydrda_async_session: PydrdaAsyncDriver, row_id: int, blob_payload: bytes, clob_payload: str
) -> None:
    """Native async execution round-trips multi-kilobyte BLOB and CLOB payloads over DRDA EXTDTA."""
    await pydrda_async_session.execute(
        "INSERT INTO TEST_PYDRDA_LOBS (id, payload_blob, payload_clob) VALUES (?, ?, ?)",
        (row_id, blob_payload, clob_payload),
    )

    row = await pydrda_async_session.select_one(
        "SELECT payload_blob, payload_clob FROM TEST_PYDRDA_LOBS WHERE id = ?", (row_id,)
    )

    assert bytes(row["payload_blob"]) == blob_payload
    assert row["payload_clob"] == clob_payload


def test_pydrda_sync_final_table_insert(pydrda_session: PydrdaSyncDriver, clean_items_table: None) -> None:
    """``SELECT ... FROM FINAL TABLE (INSERT ...)`` returns the inserted row in sync mode."""
    row = pydrda_session.select_one(
        "SELECT id, name FROM FINAL TABLE (INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?))", (50, "final_sync")
    )

    assert row == {"id": 50, "name": "final_sync"}
    assert pydrda_session.select_value("SELECT name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (50,)) == "final_sync"


@pytest.mark.anyio
async def test_pydrda_async_final_table_insert(
    clean_items_table: None, pydrda_async_session: PydrdaAsyncDriver
) -> None:
    """``SELECT ... FROM FINAL TABLE (INSERT ...)`` returns the inserted row in native async mode."""
    row = await pydrda_async_session.select_one(
        "SELECT id, name FROM FINAL TABLE (INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?))", (51, "final_async")
    )

    assert row == {"id": 51, "name": "final_async"}
    assert await pydrda_async_session.select_value("SELECT name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (51,)) == (
        "final_async"
    )


def test_pydrda_sync_select_to_arrow(pydrda_session: PydrdaSyncDriver, clean_items_table: None) -> None:
    """Sync ``select_to_arrow`` exports Db2 rows into a ``pyarrow.Table`` with lowercase column names."""
    pa = pytest.importorskip("pyarrow")

    pydrda_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (60, "ArrowSync"))

    result = pydrda_session.select_to_arrow("SELECT id, name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (60,))
    table = result.get_data()

    assert isinstance(table, pa.Table)
    assert table.to_pydict() == {"id": [60], "name": ["ArrowSync"]}


@pytest.mark.anyio
async def test_pydrda_async_select_to_arrow(clean_items_table: None, pydrda_async_session: PydrdaAsyncDriver) -> None:
    """Native async ``select_to_arrow`` exports Db2 rows into a ``pyarrow.Table`` with lowercase column names."""
    pa = pytest.importorskip("pyarrow")

    await pydrda_async_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (61, "ArrowAsync"))

    result = await pydrda_async_session.select_to_arrow("SELECT id, name FROM TEST_PYDRDA_ITEMS WHERE id = ?", (61,))
    table = result.get_data()

    assert isinstance(table, pa.Table)
    assert table.to_pydict() == {"id": [61], "name": ["ArrowAsync"]}


@pytest.mark.parametrize(
    ("statement", "parameters", "error_type", "expected_sqlstate"),
    [
        (
            "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (:id, :name)",
            {"id": 1, "name": "duplicate"},
            UniqueViolationError,
            "23505",
        ),
        (
            "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (:id, :name)",
            {"id": 2, "name": None},
            NotNullViolationError,
            "23502",
        ),
        ("SELECT * INVALID_FROM TEST_PYDRDA_ITEMS", None, SQLParsingError, "42601"),
    ],
    ids=["unique-23505", "not-null-23502", "syntax-42601"],
)
def test_pydrda_sync_exception_mapping(
    pydrda_session: PydrdaSyncDriver,
    clean_items_table: None,
    statement: str,
    parameters: dict[str, Any] | None,
    error_type: type[Exception],
    expected_sqlstate: str,
) -> None:
    """Sync pyDRDA SQLSTATE errors map to specific SQLSpec exception types."""
    pydrda_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (1, "seed"))

    with pytest.raises(error_type) as exc_info:
        if parameters is None:
            pydrda_session.execute(statement)
        else:
            pydrda_session.execute(statement, parameters)

    assert extract_sqlstate(exc_info.value) == expected_sqlstate


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("statement", "parameters", "error_type", "expected_sqlstate"),
    [
        (
            "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (:id, :name)",
            {"id": 1, "name": "duplicate"},
            UniqueViolationError,
            "23505",
        ),
        (
            "INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (:id, :name)",
            {"id": 2, "name": None},
            NotNullViolationError,
            "23502",
        ),
        ("SELECT * INVALID_FROM TEST_PYDRDA_ITEMS", None, SQLParsingError, "42601"),
    ],
    ids=["unique-23505", "not-null-23502", "syntax-42601"],
)
async def test_pydrda_async_exception_mapping(
    clean_items_table: None,
    pydrda_async_session: PydrdaAsyncDriver,
    statement: str,
    parameters: dict[str, Any] | None,
    error_type: type[Exception],
    expected_sqlstate: str,
) -> None:
    """Native async pyDRDA SQLSTATE errors map to specific SQLSpec exception types."""
    await pydrda_async_session.execute("INSERT INTO TEST_PYDRDA_ITEMS (id, name) VALUES (?, ?)", (1, "seed"))

    with pytest.raises(error_type) as exc_info:
        if parameters is None:
            await pydrda_async_session.execute(statement)
        else:
            await pydrda_async_session.execute(statement, parameters)

    assert extract_sqlstate(exc_info.value) == expected_sqlstate


@pytest.mark.anyio
async def test_pydrda_async_pool_bounds_contention_and_recovery(
    pydrda_connection_config: PydrdaConnectionParams,
) -> None:
    """Bounded ``PydrdaAsyncConfig`` raises ``ConnectionTimeoutError`` under contention and recovers on release."""
    config = PydrdaAsyncConfig(connection_config={**pydrda_connection_config, "max_size": 2, "acquire_timeout": 0.1})
    entered: asyncio.Queue[int] = asyncio.Queue()
    release = asyncio.Event()

    async def hold(value: int) -> None:
        async with config.provide_session() as session:
            observed = await session.select_value("SELECT CAST(:value AS INTEGER) FROM SYSIBM.SYSDUMMY1", value=value)
            await entered.put(observed)
            await release.wait()

    workers = [asyncio.create_task(hold(1)), asyncio.create_task(hold(2))]
    try:
        values = await asyncio.wait_for(asyncio.gather(entered.get(), entered.get()), timeout=10)
        assert set(values) == {1, 2}
        pool = await config.provide_pool()
        assert (pool.size(), pool.checked_out()) == (2, 2)
        with pytest.raises(ConnectionTimeoutError):
            async with config.provide_session():
                pytest.fail("A third session exceeded max_size while both async borrowers were held.")
        release.set()
        await asyncio.wait_for(asyncio.gather(*workers), timeout=10)
        assert (pool.size(), pool.checked_out()) == (2, 0)
        async with config.provide_session() as session:
            assert await session.select_value("SELECT 42 FROM SYSIBM.SYSDUMMY1") == 42
    finally:
        release.set()
        try:
            await asyncio.gather(*workers)
        finally:
            await config.close_pool()


def _drop_table_if_exists(session: PydrdaSyncDriver, exists_sql: str, table_name: str) -> None:
    if session.select_value(exists_sql):
        session.execute_script(f"DROP TABLE {table_name}")
        session.commit()
