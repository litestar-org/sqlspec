"""Unit tests for the driver execute_stack and savepoint implementations."""

from collections.abc import AsyncGenerator, Generator

import pytest

from sqlspec import StatementStack
from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import IntegrityError, SQLSpecError, StackExecutionError, TransactionError
from sqlspec.typing import PYARROW_INSTALLED


@pytest.fixture
def sync_session() -> Generator[SqliteDriver, None, None]:
    """Provide a real in-memory SQLite session seeded with a users table."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            session.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
            session.commit()
            yield session
    finally:
        config.close_pool()


@pytest.fixture
async def async_session() -> AsyncGenerator[AiosqliteDriver, None]:
    """Provide a real in-memory aiosqlite session seeded with a users table."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            await session.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
            await session.commit()
            yield session
    finally:
        await config.close_pool()


async def test_async_execute_stack_fail_fast_rolls_back(async_session: AiosqliteDriver) -> None:
    """Async execute_stack rolls back prior operations when an operation fails in fail-fast mode."""
    await async_session.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    await async_session.commit()

    stack = StatementStack().push_execute("INSERT INTO t (id) VALUES (1)").push_execute("INSERT INTO t (id) VALUES (1)")

    with pytest.raises(StackExecutionError) as excinfo:
        await async_session.execute_stack(stack)

    assert excinfo.value.operation_index == 1
    assert async_session.connection.in_transaction is False
    assert await async_session.select_value("SELECT COUNT(*) FROM t") == 0


async def test_async_execute_stack_continue_on_error(async_session: AiosqliteDriver) -> None:
    """Async execute_stack records operation failures and continues when continue_on_error=True."""
    await async_session.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    await async_session.commit()

    stack = (
        StatementStack()
        .push_execute("INSERT INTO t (id) VALUES (1)")
        .push_execute("SELECT * FROM nonexistent_stack_table")
        .push_execute("INSERT INTO t (id) VALUES (2)")
    )

    results = await async_session.execute_stack(stack, continue_on_error=True)

    assert len(results) == 3
    assert results[0].error is None
    assert isinstance(results[1].error, StackExecutionError)
    assert results[2].error is None
    assert async_session.connection.in_transaction is False
    assert await async_session.select("SELECT id FROM t ORDER BY id") == [{"id": 1}, {"id": 2}]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
async def test_async_execute_stack_execute_arrow(async_session: AiosqliteDriver) -> None:
    """Async execute_stack executes push_execute_arrow against a real aiosqlite table."""
    stack = StatementStack().push_execute_arrow("SELECT id, name FROM users ORDER BY id")

    results = await async_session.execute_stack(stack)

    assert len(results) == 1
    assert results[0].error is None
    arrow_table = results[0].result.get_data()
    assert arrow_table.num_rows == 2
    assert arrow_table.column_names == ["id", "name"]


def test_sync_execute_stack_fail_fast_rolls_back(sync_session: SqliteDriver) -> None:
    """Sync execute_stack rolls back prior operations when an operation fails in fail-fast mode."""
    sync_session.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    sync_session.commit()

    stack = StatementStack().push_execute("INSERT INTO t (id) VALUES (1)").push_execute("INSERT INTO t (id) VALUES (1)")

    with pytest.raises(StackExecutionError) as excinfo:
        sync_session.execute_stack(stack)

    assert excinfo.value.operation_index == 1
    assert sync_session.connection.in_transaction is False
    assert sync_session.select_value("SELECT COUNT(*) FROM t") == 0


def test_sync_execute_stack_continue_on_error(sync_session: SqliteDriver) -> None:
    """Sync execute_stack records operation failures and continues when continue_on_error=True."""
    sync_session.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    sync_session.commit()

    stack = (
        StatementStack()
        .push_execute("INSERT INTO t (id) VALUES (1)")
        .push_execute("SELECT * FROM nonexistent_stack_table")
        .push_execute("INSERT INTO t (id) VALUES (2)")
    )

    results = sync_session.execute_stack(stack, continue_on_error=True)

    assert len(results) == 3
    assert results[0].error is None
    assert isinstance(results[1].error, StackExecutionError)
    assert results[2].error is None
    assert sync_session.connection.in_transaction is False
    assert sync_session.select("SELECT id FROM t ORDER BY id") == [{"id": 1}, {"id": 2}]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_sync_execute_stack_execute_arrow(sync_session: SqliteDriver) -> None:
    """Sync execute_stack executes push_execute_arrow against a real SQLite table."""
    stack = StatementStack().push_execute_arrow("SELECT id, name FROM users ORDER BY id")

    results = sync_session.execute_stack(stack)

    assert len(results) == 1
    assert results[0].error is None
    arrow_table = results[0].result.get_data()
    assert arrow_table.num_rows == 2
    assert arrow_table.column_names == ["id", "name"]


def test_base_drivers_expose_savepoint_contract() -> None:
    """Both base driver classes must expose the savepoint methods."""
    for method in ("create_savepoint", "release_savepoint", "rollback_to_savepoint"):
        assert callable(getattr(SyncDriverAdapterBase, method))
        assert callable(getattr(AsyncDriverAdapterBase, method))


@pytest.mark.parametrize("bad_name", ["1; DROP TABLE users", "sp1; DROP TABLE t", "sp-1", "sp 1", "", '"sp"'])
def test_sync_savepoint_rejects_unsafe_names(sync_session: SqliteDriver, bad_name: str) -> None:
    """Savepoint helpers must reject names that are not safe SQL identifiers."""
    with pytest.raises(TransactionError):
        sync_session.create_savepoint(bad_name)
    with pytest.raises(TransactionError):
        sync_session.release_savepoint(bad_name)
    with pytest.raises(TransactionError):
        sync_session.rollback_to_savepoint(bad_name)


@pytest.mark.parametrize("bad_name", ["1; DROP TABLE users", "sp1; DROP TABLE t", "sp-1", "sp 1", "", '"sp"'])
async def test_async_savepoint_rejects_unsafe_names(async_session: AiosqliteDriver, bad_name: str) -> None:
    """Async savepoint helpers must reject names that are not safe SQL identifiers."""
    with pytest.raises(TransactionError):
        await async_session.create_savepoint(bad_name)
    with pytest.raises(TransactionError):
        await async_session.release_savepoint(bad_name)
    with pytest.raises(TransactionError):
        await async_session.rollback_to_savepoint(bad_name)


def test_sync_savepoint_round_trip(sync_session: SqliteDriver) -> None:
    """Default savepoint DDL should roll back only the work after the savepoint."""
    sync_session.execute("CREATE TABLE sp (id INTEGER)")
    sync_session.begin()
    sync_session.execute("INSERT INTO sp (id) VALUES (1)")
    sync_session.create_savepoint("sp1")
    sync_session.execute("INSERT INTO sp (id) VALUES (2)")
    sync_session.rollback_to_savepoint("sp1")
    sync_session.release_savepoint("sp1")
    sync_session.commit()

    rows = sync_session.execute("SELECT id FROM sp ORDER BY id")
    assert [row["id"] for row in rows.get_data()] == [1]


async def test_async_savepoint_round_trip(async_session: AiosqliteDriver) -> None:
    """Default async savepoint DDL should roll back only the work after the savepoint."""
    await async_session.execute("CREATE TABLE sp (id INTEGER)")
    await async_session.begin()
    await async_session.execute("INSERT INTO sp (id) VALUES (1)")
    await async_session.create_savepoint("sp1")
    await async_session.execute("INSERT INTO sp (id) VALUES (2)")
    await async_session.rollback_to_savepoint("sp1")
    await async_session.release_savepoint("sp1")
    await async_session.commit()

    rows = await async_session.execute("SELECT id FROM sp ORDER BY id")
    assert [row["id"] for row in rows.get_data()] == [1]


def test_sync_execute_stack_preserves_caller_transaction(sync_session: SqliteDriver) -> None:
    """Sync execute_stack should not commit or rollback a caller-managed transaction."""
    sync_session.execute("CREATE TABLE t_caller (id INTEGER)")
    sync_session.commit()
    sync_session.begin()
    sync_session.execute("INSERT INTO t_caller (id) VALUES (1)")

    stack = StatementStack().push_execute("INSERT INTO t_caller (id) VALUES (2)")
    sync_session.execute_stack(stack, continue_on_error=True)

    assert sync_session.connection.in_transaction is True
    sync_session.rollback()

    rows = sync_session.execute("SELECT id FROM t_caller")
    assert rows.get_data() == []


async def test_async_execute_stack_preserves_caller_transaction(async_session: AiosqliteDriver) -> None:
    """Async execute_stack should not commit or rollback a caller-managed transaction."""
    await async_session.execute("CREATE TABLE t_caller (id INTEGER)")
    await async_session.commit()
    await async_session.begin()
    await async_session.execute("INSERT INTO t_caller (id) VALUES (1)")

    stack = StatementStack().push_execute("INSERT INTO t_caller (id) VALUES (2)")
    await async_session.execute_stack(stack, continue_on_error=True)

    assert async_session.connection.in_transaction is True
    await async_session.rollback()

    rows = await async_session.execute("SELECT id FROM t_caller")
    assert rows.get_data() == []


@pytest.mark.parametrize("continue_on_error", [True, False], ids=["continue-on-error", "fail-fast"])
def test_sync_execute_stack_commit_error_raises_mapped_exception(
    sync_session: SqliteDriver, continue_on_error: bool
) -> None:
    """Sync execute_stack maps deferred foreign-key commit failures to SQLSpecError."""
    sync_session.execute("PRAGMA foreign_keys = ON")
    sync_session.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
    sync_session.execute("CREATE TABLE child (parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)")
    sync_session.commit()

    stack = StatementStack().push_execute("INSERT INTO child (parent_id) VALUES (999)")

    with pytest.raises((IntegrityError, SQLSpecError)):
        sync_session.execute_stack(stack, continue_on_error=continue_on_error)
    if sync_session.connection.in_transaction:
        sync_session.rollback()


@pytest.mark.parametrize("continue_on_error", [True, False], ids=["continue-on-error", "fail-fast"])
async def test_async_execute_stack_commit_error_raises_mapped_exception(
    async_session: AiosqliteDriver, continue_on_error: bool
) -> None:
    """Async execute_stack maps deferred foreign-key commit failures to SQLSpecError."""
    await async_session.execute("PRAGMA foreign_keys = ON")
    await async_session.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
    await async_session.execute(
        "CREATE TABLE child (parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)"
    )
    await async_session.commit()

    stack = StatementStack().push_execute("INSERT INTO child (parent_id) VALUES (999)")

    with pytest.raises((IntegrityError, SQLSpecError)):
        await async_session.execute_stack(stack, continue_on_error=continue_on_error)
    if async_session.connection.in_transaction:
        await async_session.rollback()


def test_sync_execute_stack_execute_many_and_script(sync_session: SqliteDriver) -> None:
    """Sync execute_stack supports push_execute_many and push_execute_script in one stack."""
    stack = (
        StatementStack()
        .push_execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        .push_execute_many("INSERT INTO items (id, label) VALUES (?, ?)", [(1, "a"), (2, "b")])
        .push_execute_script("UPDATE items SET label = 'a1' WHERE id = 1; UPDATE items SET label = 'b1' WHERE id = 2;")
    )

    results = sync_session.execute_stack(stack)

    assert len(results) == 3
    assert all(r.error is None for r in results)
    assert sync_session.select("SELECT id, label FROM items ORDER BY id") == [
        {"id": 1, "label": "a1"},
        {"id": 2, "label": "b1"},
    ]


async def test_async_execute_stack_execute_many_and_script(async_session: AiosqliteDriver) -> None:
    """Async execute_stack supports push_execute_many and push_execute_script in one stack."""
    stack = (
        StatementStack()
        .push_execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        .push_execute_many("INSERT INTO items (id, label) VALUES (?, ?)", [(1, "a"), (2, "b")])
        .push_execute_script("UPDATE items SET label = 'a1' WHERE id = 1; UPDATE items SET label = 'b1' WHERE id = 2;")
    )

    results = await async_session.execute_stack(stack)

    assert len(results) == 3
    assert all(r.error is None for r in results)
    assert await async_session.select("SELECT id, label FROM items ORDER BY id") == [
        {"id": 1, "label": "a1"},
        {"id": 2, "label": "b1"},
    ]


def test_sync_execute_stack_empty_raises_value_error(sync_session: SqliteDriver) -> None:
    """Sync execute_stack raises ValueError when given an empty StatementStack."""
    with pytest.raises(ValueError, match="Cannot execute an empty StatementStack"):
        sync_session.execute_stack(StatementStack())


async def test_async_execute_stack_empty_raises_value_error(async_session: AiosqliteDriver) -> None:
    """Async execute_stack raises ValueError when given an empty StatementStack."""
    with pytest.raises(ValueError, match="Cannot execute an empty StatementStack"):
        await async_session.execute_stack(StatementStack())
