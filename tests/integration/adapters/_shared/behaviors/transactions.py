"""Transaction, savepoint, row-locking, and nested transaction contract behaviors."""

import contextlib
from collections.abc import AsyncGenerator, Generator
from typing import Any, cast

import pytest

from sqlspec import StatementStack, sql
from sqlspec.exceptions import ImproperConfigurationError, TransactionError
from sqlspec.service import SQLSpecAsyncService, SQLSpecSyncService
from tests.integration.adapters._shared._assertions import assert_result_data
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _delete_by_name_sql,
)

_FOR_UPDATE_LOCK_ROW = ("lock-row", 100, None)


def assert_sync_for_update_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers honor FOR UPDATE, FOR UPDATE SKIP LOCKED, and FOR SHARE row locking."""
    if not case.supports_for_update:
        pytest.skip(f"{case.adapter} has no verified row-locking support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    sync_driver.execute(table.insert_qmark_sql, _FOR_UPDATE_LOCK_ROW)
    sync_driver.commit()
    builders = [
        sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_update(),
        sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_update(skip_locked=True),
    ]
    if case.supports_for_share:
        builders.append(sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_share())
    try:
        for builder in builders:
            sync_driver.begin()
            locked = sync_driver.select_one(builder)
            assert locked["name"] == "lock-row"
            assert locked["value"] == 100
            sync_driver.commit()
    finally:
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        sync_driver.execute(_delete_by_name_sql(table), ("lock-row",))
        sync_driver.commit()


async def assert_async_for_update_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers honor FOR UPDATE, FOR UPDATE SKIP LOCKED, and FOR SHARE row locking."""
    if not case.supports_for_update:
        pytest.skip(f"{case.adapter} has no verified row-locking support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    await async_driver.execute(table.insert_qmark_sql, _FOR_UPDATE_LOCK_ROW)
    await async_driver.commit()
    builders = [
        sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_update(),
        sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_update(skip_locked=True),
    ]
    if case.supports_for_share:
        builders.append(sql.select("name", "value").from_(table.name).where_eq("name", "lock-row").for_share())
    try:
        for builder in builders:
            await async_driver.begin()
            locked = await async_driver.select_one(builder)
            assert locked["name"] == "lock-row"
            assert locked["value"] == 100
            await async_driver.commit()
    finally:
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        await async_driver.execute(_delete_by_name_sql(table), ("lock-row",))
        await async_driver.commit()


def assert_sync_transaction_semantics_contract(driver: object, case: DriverCase) -> None:
    """Assert sync transaction rollback, commit, and caller-owned stack boundaries."""
    if not case.supports_transactions:
        pytest.skip(f"{case.adapter} has no verified transaction support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    try:
        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, ("transaction-rollback", 10, None))
        sync_driver.rollback()
        assert sync_driver.select_value(table.select_count_sql) == 0
        sync_driver.commit()

        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, ("transaction-commit", 20, None))
        sync_driver.commit()
        assert sync_driver.select_value(table.select_count_sql) == 1
        sync_driver.commit()

        sync_driver.execute(table.delete_sql)
        sync_driver.commit()
        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, ("transaction-outer-direct", 30, None))
        stack = StatementStack().push_execute(table.insert_qmark_sql, ("transaction-outer-stack", 40, None))
        stack_results = sync_driver.execute_stack(stack)
        assert len(stack_results) == 1
        assert stack_results[0].error is None
        sync_driver.rollback()
        assert sync_driver.select_value(table.select_count_sql) == 0
        sync_driver.commit()

        owned_stack = StatementStack().push_execute(table.insert_qmark_sql, ("transaction-owned-stack", 50, None))
        owned_results = sync_driver.execute_stack(owned_stack)
        assert len(owned_results) == 1
        assert owned_results[0].error is None
        assert sync_driver.select_value(table.select_count_sql) == 1
        sync_driver.commit()
    finally:
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        sync_driver.execute(table.delete_sql)
        sync_driver.commit()


async def assert_async_transaction_semantics_contract(driver: object, case: DriverCase) -> None:
    """Assert async transaction rollback, commit, and caller-owned stack boundaries."""
    if not case.supports_transactions:
        pytest.skip(f"{case.adapter} has no verified transaction support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    try:
        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, ("transaction-rollback", 10, None))
        await async_driver.rollback()
        assert await async_driver.select_value(table.select_count_sql) == 0
        await async_driver.commit()

        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, ("transaction-commit", 20, None))
        await async_driver.commit()
        assert await async_driver.select_value(table.select_count_sql) == 1
        await async_driver.commit()

        await async_driver.execute(table.delete_sql)
        await async_driver.commit()
        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, ("transaction-outer-direct", 30, None))
        stack = StatementStack().push_execute(table.insert_qmark_sql, ("transaction-outer-stack", 40, None))
        stack_results = await async_driver.execute_stack(stack)
        assert len(stack_results) == 1
        assert stack_results[0].error is None
        await async_driver.rollback()
        assert await async_driver.select_value(table.select_count_sql) == 0
        await async_driver.commit()

        owned_stack = StatementStack().push_execute(table.insert_qmark_sql, ("transaction-owned-stack", 50, None))
        owned_results = await async_driver.execute_stack(owned_stack)
        assert len(owned_results) == 1
        assert owned_results[0].error is None
        assert await async_driver.select_value(table.select_count_sql) == 1
        await async_driver.commit()
    finally:
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        await async_driver.execute(table.delete_sql)
        await async_driver.commit()


_UNSAFE_SAVEPOINT_NAME = "sp1; SELECT 1"


_SAVEPOINT_ROWS = (("savepoint-a", 10, None), ("savepoint-b", 20, None), ("savepoint-c", 30, None))


def assert_sync_savepoint_unsafe_name_contract(driver: object, case: DriverCase) -> None:
    """Assert sync savepoint operations reject unsafe SQL identifiers before execution."""
    if not case.supports_savepoints:
        pytest.skip(f"{case.adapter} has no verified savepoint support")
    sync_driver = cast("SyncContractDriver", driver)

    with pytest.raises(TransactionError):
        sync_driver.create_savepoint(_UNSAFE_SAVEPOINT_NAME)
    with pytest.raises(TransactionError):
        sync_driver.rollback_to_savepoint(_UNSAFE_SAVEPOINT_NAME)
    with pytest.raises(TransactionError):
        sync_driver.release_savepoint(_UNSAFE_SAVEPOINT_NAME)


async def assert_async_savepoint_unsafe_name_contract(driver: object, case: DriverCase) -> None:
    """Assert async savepoint operations reject unsafe SQL identifiers before execution."""
    if not case.supports_savepoints:
        pytest.skip(f"{case.adapter} has no verified savepoint support")
    async_driver = cast("AsyncContractDriver", driver)

    with pytest.raises(TransactionError):
        await async_driver.create_savepoint(_UNSAFE_SAVEPOINT_NAME)
    with pytest.raises(TransactionError):
        await async_driver.rollback_to_savepoint(_UNSAFE_SAVEPOINT_NAME)
    with pytest.raises(TransactionError):
        await async_driver.release_savepoint(_UNSAFE_SAVEPOINT_NAME)


def assert_sync_savepoint_round_trip_contract(driver: object, case: DriverCase) -> None:
    """Assert sync savepoints retain A/C while rolling back post-savepoint row B."""
    if not case.supports_savepoints:
        pytest.skip(f"{case.adapter} has no verified savepoint support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    row_a, row_b, row_c = _SAVEPOINT_ROWS

    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    try:
        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, row_a)
        sync_driver.create_savepoint("sp1")
        sync_driver.execute(table.insert_qmark_sql, row_b)
        sync_driver.rollback_to_savepoint("sp1")

        assert sync_driver.select_one_or_none(table.select_by_name_qmark_sql, (row_a[0],)) is not None
        assert sync_driver.select_one_or_none(table.select_by_name_qmark_sql, (row_b[0],)) is None

        sync_driver.execute(table.insert_qmark_sql, row_c)
        sync_driver.release_savepoint("sp1")
        sync_driver.commit()

        assert_result_data(
            sync_driver.execute(table.select_ordered_sql),
            (
                {"name": row_a[0], "value": row_a[1], "note": row_a[2]},
                {"name": row_c[0], "value": row_c[1], "note": row_c[2]},
            ),
        )
    finally:
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        with contextlib.suppress(Exception):
            sync_driver.execute(table.delete_sql)
            sync_driver.commit()


async def assert_async_savepoint_round_trip_contract(driver: object, case: DriverCase) -> None:
    """Assert async savepoints retain A/C while rolling back post-savepoint row B."""
    if not case.supports_savepoints:
        pytest.skip(f"{case.adapter} has no verified savepoint support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    row_a, row_b, row_c = _SAVEPOINT_ROWS

    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    try:
        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, row_a)
        await async_driver.create_savepoint("sp1")
        await async_driver.execute(table.insert_qmark_sql, row_b)
        await async_driver.rollback_to_savepoint("sp1")

        assert await async_driver.select_one_or_none(table.select_by_name_qmark_sql, (row_a[0],)) is not None
        assert await async_driver.select_one_or_none(table.select_by_name_qmark_sql, (row_b[0],)) is None

        await async_driver.execute(table.insert_qmark_sql, row_c)
        await async_driver.release_savepoint("sp1")
        await async_driver.commit()

        assert_result_data(
            await async_driver.execute(table.select_ordered_sql),
            (
                {"name": row_a[0], "value": row_a[1], "note": row_a[2]},
                {"name": row_c[0], "value": row_c[1], "note": row_c[2]},
            ),
        )
    finally:
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        with contextlib.suppress(Exception):
            await async_driver.execute(table.delete_sql)
            await async_driver.commit()


_ROWS = {
    name: (f"nested-{name}", value, None) for name, value in zip("abcdefghijklmnop", range(10, 170, 10), strict=True)
}


class NestedBlockError(Exception):
    """Raised inside a nested block to trigger its rollback."""


class _SyncSessionConfig:
    """Config stand-in that lends one live driver to a config-built service."""

    is_async = False

    def __init__(self, driver: Any) -> None:
        self.driver = driver
        self.bind_key = driver.observability.bind_key
        self.sessions = 0

    @contextlib.contextmanager
    def provide_session(self) -> Generator[Any, None, None]:
        self.sessions += 1
        yield self.driver


class _AsyncSessionConfig:
    """Config stand-in that lends one live driver to a config-built service."""

    is_async = True

    def __init__(self, driver: Any) -> None:
        self.driver = driver
        self.bind_key = driver.observability.bind_key
        self.sessions = 0

    @contextlib.asynccontextmanager
    async def provide_session(self) -> AsyncGenerator[Any, None]:
        self.sessions += 1
        yield self.driver


def _sync_names(driver: Any, case: DriverCase) -> list[str]:
    return [
        row[0] for row in _ROWS.values() if driver.select_one_or_none(case.table.select_by_name_qmark_sql, (row[0],))
    ]


async def _async_names(driver: Any, case: DriverCase) -> list[str]:
    return [
        row[0]
        for row in _ROWS.values()
        if await driver.select_one_or_none(case.table.select_by_name_qmark_sql, (row[0],))
    ]


def _sync_committed_names(driver: Any, case: DriverCase) -> list[str]:
    names = _sync_names(driver, case)
    driver.commit()
    return names


async def _async_committed_names(driver: Any, case: DriverCase) -> list[str]:
    names = await _async_names(driver, case)
    await driver.commit()
    return names


def _expected(*keys: str) -> list[str]:
    return [_ROWS[key][0] for key in keys]


def assert_sync_nested_transaction_contract(driver: object, case: DriverCase) -> None:
    """Assert nested service and driver transaction blocks on a sync adapter."""
    if not case.supports_transactions:
        pytest.skip(f"{case.adapter} has no verified transaction support")
    sync_driver = cast("Any", driver)
    table = case.table
    service = SQLSpecSyncService(sync_driver)
    session_config = _SyncSessionConfig(sync_driver)
    config_service = SQLSpecSyncService(config=cast("Any", session_config))

    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    try:
        sync_driver.execute(table.insert_qmark_sql, _ROWS["a"])
        with sync_driver.transaction():
            sync_driver.execute(table.insert_qmark_sql, _ROWS["b"])
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b")

        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, _ROWS["n"])
        with pytest.raises(NestedBlockError):
            with sync_driver.transaction():
                sync_driver.execute(table.insert_qmark_sql, _ROWS["d"])
                raise NestedBlockError
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b")

        sync_driver.execute(table.insert_qmark_sql, _ROWS["o"])
        with service.begin_transaction():
            sync_driver.execute(table.insert_qmark_sql, _ROWS["p"])
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "o", "p")

        sync_driver.begin()
        sync_driver.execute(table.insert_qmark_sql, _ROWS["n"])
        with pytest.raises(NestedBlockError):
            with service.begin_transaction():
                sync_driver.execute(table.insert_qmark_sql, _ROWS["d"])
                raise NestedBlockError
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "o", "p")

        if not case.supports_savepoints:
            with service.begin_transaction() as session:
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    with service.begin_transaction():
                        pytest.fail("nested block entered without savepoint support")
                session.execute(table.insert_qmark_sql, _ROWS["c"])
            with sync_driver.transaction():
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    with sync_driver.transaction():
                        pytest.fail("nested block entered without savepoint support")
            with config_service.begin_transaction():
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    with config_service.begin_transaction():
                        pytest.fail("nested block entered without savepoint support")
            assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "o", "p")
            return

        with service.begin_transaction() as session:
            with service.begin_transaction():
                session.execute(table.insert_qmark_sql, _ROWS["c"])
            with pytest.raises(NestedBlockError):
                with service.begin_transaction():
                    session.execute(table.insert_qmark_sql, _ROWS["d"])
                    raise NestedBlockError
            with service.begin_transaction():
                session.execute(table.insert_qmark_sql, _ROWS["e"])
            assert _sync_names(session, case) == _expected("a", "b", "c", "e", "o", "p")
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "e", "o", "p")

        with pytest.raises(NestedBlockError):
            with service.begin_transaction() as session:
                with service.begin_transaction():
                    session.execute(table.insert_qmark_sql, _ROWS["f"])
                raise NestedBlockError
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "e", "o", "p")

        with sync_driver.transaction():
            with sync_driver.transaction():
                sync_driver.execute(table.insert_qmark_sql, _ROWS["g"])
            with pytest.raises(NestedBlockError):
                with sync_driver.transaction():
                    sync_driver.execute(table.insert_qmark_sql, _ROWS["h"])
                    raise NestedBlockError
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "e", "g", "o", "p")

        with pytest.raises(NestedBlockError):
            with service.begin_transaction():
                with sync_driver.transaction():
                    sync_driver.execute(table.insert_qmark_sql, _ROWS["i"])
                raise NestedBlockError
        with pytest.raises(NestedBlockError):
            with sync_driver.transaction():
                with service.begin_transaction():
                    sync_driver.execute(table.insert_qmark_sql, _ROWS["j"])
                raise NestedBlockError
        with sync_driver.transaction():
            with pytest.raises(NestedBlockError):
                with service.begin_transaction():
                    sync_driver.execute(table.insert_qmark_sql, _ROWS["k"])
                    raise NestedBlockError
            sync_driver.execute(table.insert_qmark_sql, _ROWS["l"])
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "e", "g", "l", "o", "p")

        with config_service.begin_transaction() as session:
            with config_service.begin_transaction() as inner:
                assert inner is session
                session.execute(table.insert_qmark_sql, _ROWS["m"])
            with pytest.raises(NestedBlockError):
                with config_service.begin_transaction():
                    session.execute(table.insert_qmark_sql, _ROWS["n"])
                    raise NestedBlockError
        assert session_config.sessions == 1
        assert _sync_committed_names(sync_driver, case) == _expected("a", "b", "c", "e", "g", "l", "m", "o", "p")
    finally:
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        with contextlib.suppress(Exception):
            sync_driver.execute(table.delete_sql)
            sync_driver.commit()


async def assert_async_nested_transaction_contract(driver: object, case: DriverCase) -> None:
    """Assert nested service and driver transaction blocks on an async adapter."""
    if not case.supports_transactions:
        pytest.skip(f"{case.adapter} has no verified transaction support")
    async_driver = cast("Any", driver)
    table = case.table
    service = SQLSpecAsyncService(async_driver)
    session_config = _AsyncSessionConfig(async_driver)
    config_service = SQLSpecAsyncService(config=cast("Any", session_config))

    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    try:
        await async_driver.execute(table.insert_qmark_sql, _ROWS["a"])
        async with async_driver.transaction():
            await async_driver.execute(table.insert_qmark_sql, _ROWS["b"])
        assert await _async_committed_names(async_driver, case) == _expected("a", "b")

        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, _ROWS["n"])
        with pytest.raises(NestedBlockError):
            async with async_driver.transaction():
                await async_driver.execute(table.insert_qmark_sql, _ROWS["d"])
                raise NestedBlockError
        assert await _async_committed_names(async_driver, case) == _expected("a", "b")

        await async_driver.execute(table.insert_qmark_sql, _ROWS["o"])
        async with service.begin_transaction():
            await async_driver.execute(table.insert_qmark_sql, _ROWS["p"])
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "o", "p")

        await async_driver.begin()
        await async_driver.execute(table.insert_qmark_sql, _ROWS["n"])
        with pytest.raises(NestedBlockError):
            async with service.begin_transaction():
                await async_driver.execute(table.insert_qmark_sql, _ROWS["d"])
                raise NestedBlockError
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "o", "p")

        if not case.supports_savepoints:
            async with service.begin_transaction() as session:
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    async with service.begin_transaction():
                        pytest.fail("nested block entered without savepoint support")
                await session.execute(table.insert_qmark_sql, _ROWS["c"])
            async with async_driver.transaction():
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    async with async_driver.transaction():
                        pytest.fail("nested block entered without savepoint support")
            async with config_service.begin_transaction():
                with pytest.raises(ImproperConfigurationError, match="savepoint"):
                    async with config_service.begin_transaction():
                        pytest.fail("nested block entered without savepoint support")
            assert await _async_committed_names(async_driver, case) == _expected("a", "b", "c", "o", "p")
            return

        async with service.begin_transaction() as session:
            async with service.begin_transaction():
                await session.execute(table.insert_qmark_sql, _ROWS["c"])
            with pytest.raises(NestedBlockError):
                async with service.begin_transaction():
                    await session.execute(table.insert_qmark_sql, _ROWS["d"])
                    raise NestedBlockError
            async with service.begin_transaction():
                await session.execute(table.insert_qmark_sql, _ROWS["e"])
            assert await _async_names(session, case) == _expected("a", "b", "c", "e", "o", "p")
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "c", "e", "o", "p")

        with pytest.raises(NestedBlockError):
            async with service.begin_transaction() as session:
                async with service.begin_transaction():
                    await session.execute(table.insert_qmark_sql, _ROWS["f"])
                raise NestedBlockError
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "c", "e", "o", "p")

        async with async_driver.transaction():
            async with async_driver.transaction():
                await async_driver.execute(table.insert_qmark_sql, _ROWS["g"])
            with pytest.raises(NestedBlockError):
                async with async_driver.transaction():
                    await async_driver.execute(table.insert_qmark_sql, _ROWS["h"])
                    raise NestedBlockError
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "c", "e", "g", "o", "p")

        with pytest.raises(NestedBlockError):
            async with service.begin_transaction():
                async with async_driver.transaction():
                    await async_driver.execute(table.insert_qmark_sql, _ROWS["i"])
                raise NestedBlockError
        with pytest.raises(NestedBlockError):
            async with async_driver.transaction():
                async with service.begin_transaction():
                    await async_driver.execute(table.insert_qmark_sql, _ROWS["j"])
                raise NestedBlockError
        async with async_driver.transaction():
            with pytest.raises(NestedBlockError):
                async with service.begin_transaction():
                    await async_driver.execute(table.insert_qmark_sql, _ROWS["k"])
                    raise NestedBlockError
            await async_driver.execute(table.insert_qmark_sql, _ROWS["l"])
        assert await _async_committed_names(async_driver, case) == _expected("a", "b", "c", "e", "g", "l", "o", "p")

        async with config_service.begin_transaction() as session:
            async with config_service.begin_transaction() as inner:
                assert inner is session
                await session.execute(table.insert_qmark_sql, _ROWS["m"])
            with pytest.raises(NestedBlockError):
                async with config_service.begin_transaction():
                    await session.execute(table.insert_qmark_sql, _ROWS["n"])
                    raise NestedBlockError
        assert session_config.sessions == 1
        assert await _async_committed_names(async_driver, case) == _expected(
            "a", "b", "c", "e", "g", "l", "m", "o", "p"
        )
    finally:
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        with contextlib.suppress(Exception):
            await async_driver.execute(table.delete_sql)
            await async_driver.commit()


__all__ = (
    "NestedBlockError",
    "assert_async_for_update_contract",
    "assert_async_nested_transaction_contract",
    "assert_async_savepoint_round_trip_contract",
    "assert_async_savepoint_unsafe_name_contract",
    "assert_async_transaction_semantics_contract",
    "assert_sync_for_update_contract",
    "assert_sync_nested_transaction_contract",
    "assert_sync_savepoint_round_trip_contract",
    "assert_sync_savepoint_unsafe_name_contract",
    "assert_sync_transaction_semantics_contract",
)
