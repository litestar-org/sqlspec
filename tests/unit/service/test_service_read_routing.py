"""Services preserve writer causality with a dedicated reader configuration."""

import sqlite3
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from pathlib import Path
from typing import Any, cast

import aiosqlite
import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.core import CursorFilter, CursorKey, LimitOffsetFilter
from sqlspec.driver._routing import AsyncRoutingSession, SyncRoutingSession
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.service import SQLSpecAsyncService, SQLSpecSyncService
from sqlspec.utils.routing import RoutingContext


def test_sync_service_dedicated_reader_and_transaction_pinning(tmp_path: Path) -> None:
    writer = SqliteConfig(connection_config={"database": str(tmp_path / "writer.db")}, bind_key="orders")
    reader = SqliteConfig(connection_config={"database": str(tmp_path / "reader.db")}, bind_key="orders_ro")
    for config, label in ((writer, "writer"), (reader, "reader")):
        with config.provide_session() as session:
            session.execute("CREATE TABLE items (origin TEXT)")
            session.execute("INSERT INTO items VALUES (:origin)", {"origin": label})
            session.commit()
    service = SQLSpecSyncService(config=writer, read_config=reader)
    with RoutingContext.scope():
        assert service.get_one("SELECT origin FROM items") == {"origin": "reader"}
        with service.begin_transaction() as session:
            session.execute("INSERT INTO items VALUES ('new')")
            assert service.exists("SELECT origin FROM items WHERE origin = 'new'") is True
        assert service.get_one("SELECT origin FROM items WHERE origin = 'writer'") == {"origin": "writer"}
        assert RoutingContext.get_entry("analytics") is None
    with RoutingContext.primary("orders"):
        assert service.get_one("SELECT origin FROM items WHERE origin = 'writer'") == {"origin": "writer"}
    writer.close_pool()
    reader.close_pool()


async def test_async_service_dedicated_reader_and_rollback(tmp_path: Path) -> None:
    writer = AiosqliteConfig(connection_config={"database": str(tmp_path / "writer.db")}, bind_key="orders")
    reader = AiosqliteConfig(connection_config={"database": str(tmp_path / "reader.db")})
    for config, label in ((writer, "writer"), (reader, "reader")):
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE items (origin TEXT)")
            await session.execute("INSERT INTO items VALUES (:origin)", {"origin": label})
            await session.commit()
    service = SQLSpecAsyncService(config=writer, read_config=reader)
    async with RoutingContext.scope():
        with pytest.raises(RuntimeError, match="abort"):
            async with service.begin_transaction() as session:
                await session.execute("INSERT INTO items VALUES ('new')")
                assert await service.exists("SELECT origin FROM items WHERE origin = 'new'") is True
                raise RuntimeError("abort")
        assert RoutingContext.get_entry("orders") is None
        assert await service.get_one("SELECT origin FROM items") == {"origin": "reader"}
        async with service.begin_transaction() as session:
            await session.execute("INSERT INTO items VALUES ('committed')")
        assert await service.get_one("SELECT origin FROM items WHERE origin = 'committed'") == {"origin": "committed"}
    await writer.close_pool()
    await reader.close_pool()


def test_service_rejects_reader_execution_mode_mismatch() -> None:
    with pytest.raises(ImproperConfigurationError, match="execution mode"):
        SQLSpecSyncService(config=SqliteConfig(), read_config=cast("SqliteConfig", AiosqliteConfig()))


def test_session_service_commit_pins_only_its_writer_bind() -> None:
    config = SqliteConfig(bind_key="orders")
    with config.provide_session() as session:
        session.execute("CREATE TABLE items (id INTEGER)")
        session.commit()
        service = SQLSpecSyncService(session)
        with RoutingContext.auto("orders"):
            with service.begin_transaction() as transaction:
                transaction.execute("INSERT INTO items VALUES (1)")
                with service.begin_transaction() as nested:
                    nested.execute("INSERT INTO items VALUES (2)")
                nested_entry = RoutingContext.get_entry("orders")
                assert nested_entry is not None
                assert nested_entry.pinned_by_write is False
            entry = RoutingContext.get_entry("orders")
            assert entry is not None
            assert entry.pinned_by_write is True
            assert RoutingContext.get_entry("analytics") is None
            with service.provide_replica_session() as selected:
                assert selected is session
    config.close_pool()


async def test_async_session_service_commit_pins_only_its_writer_bind() -> None:
    config = AiosqliteConfig(bind_key="orders")
    async with config.provide_session() as session:
        await session.execute("CREATE TABLE items (id INTEGER)")
        await session.commit()
        service = SQLSpecAsyncService(session)
        async with RoutingContext.auto("orders"):
            async with service.begin_transaction() as transaction:
                await transaction.execute("INSERT INTO items VALUES (1)")
            entry = RoutingContext.get_entry("orders")
            assert entry is not None
            assert entry.pinned_by_write is True
            assert RoutingContext.get_entry("analytics") is None
            async with service.provide_replica_session() as selected:
                assert selected is session
    await config.close_pool()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_service_bind_key_lookup_avoids_lazy_observability(tmp_path: Path, mode: str) -> None:
    if mode == "sync":
        conn = sqlite3.connect(str(tmp_path / "writer.db"))
        reader = SqliteConfig(connection_config={"database": str(tmp_path / "reader.db")})
        try:
            driver = SqliteDriver(connection=conn)
            assert driver._observability is None
            driver.execute("CREATE TABLE items (id INTEGER)")
            driver.commit()
            with reader.provide_session() as reader_session:
                reader_session.execute("CREATE TABLE items (id INTEGER)")
                reader_session.commit()
            service = SQLSpecSyncService(driver, read_config=reader)
            with RoutingContext.scope():
                with service.provide_replica_session() as replica:
                    assert replica is not driver
                assert driver._observability is None
                with service.begin_transaction() as tx:
                    tx.execute("INSERT INTO items VALUES (1)")
                assert driver._observability is None
                entry = RoutingContext.get_entry(None)
                assert entry is not None
                assert entry.pinned_by_write is True
        finally:
            conn.close()
            reader.close_pool()
        return

    async_conn = await aiosqlite.connect(str(tmp_path / "async_writer.db"))
    async_reader = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_reader.db")})
    try:
        async_driver = AiosqliteDriver(connection=async_conn)
        assert async_driver._observability is None
        await async_driver.execute("CREATE TABLE items (id INTEGER)")
        await async_driver.commit()
        async with async_reader.provide_session() as reader_session:
            await reader_session.execute("CREATE TABLE items (id INTEGER)")
            await reader_session.commit()
        async_service = SQLSpecAsyncService(async_driver, read_config=async_reader)
        async with RoutingContext.scope():
            async with async_service.provide_replica_session() as replica:
                assert replica is not async_driver
            assert async_driver._observability is None
            async with async_service.begin_transaction() as tx:
                await tx.execute("INSERT INTO items VALUES (1)")
            assert async_driver._observability is None
            entry = RoutingContext.get_entry(None)
            assert entry is not None
            assert entry.pinned_by_write is True
    finally:
        await async_conn.close()
        await async_reader.close_pool()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_service_wrapping_routing_session_resolves_bind_key_from_config(tmp_path: Path, mode: str) -> None:
    if mode == "sync":
        writer = SqliteConfig(connection_config={"database": str(tmp_path / "writer.db")}, bind_key="orders")
        reader = SqliteConfig(connection_config={"database": str(tmp_path / "reader.db")}, bind_key="orders_ro")
        try:
            with SyncRoutingSession(writer) as routing_session:
                assert writer._observability_runtime is None
                service = SQLSpecSyncService(cast("Any", routing_session), read_config=reader)
                with RoutingContext.scope(), service.provide_replica_session() as selected:
                    assert selected is not routing_session
                assert writer._observability_runtime is None
                with RoutingContext.primary("orders"), service.provide_replica_session() as pinned:
                    assert pinned is routing_session
                assert writer._observability_runtime is None
        finally:
            writer.close_pool()
            reader.close_pool()
        return

    async_writer = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_writer.db")}, bind_key="orders")
    async_reader = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "async_reader.db")}, bind_key="orders_ro"
    )
    try:
        async with AsyncRoutingSession(async_writer) as routing_session:
            assert async_writer._observability_runtime is None
            async_service = SQLSpecAsyncService(cast("Any", routing_session), read_config=async_reader)
            async with RoutingContext.scope(), async_service.provide_replica_session() as selected:
                assert selected is not routing_session
            assert async_writer._observability_runtime is None
            async with RoutingContext.primary("orders"), async_service.provide_replica_session() as pinned:
                assert pinned is routing_session
            assert async_writer._observability_runtime is None
    finally:
        await async_writer.close_pool()
        await async_reader.close_pool()


@pytest.mark.parametrize("override_method", ["provide_session", "provide_replica_session"])
@pytest.mark.parametrize("operation", ["get_one", "exists", "paginate", "paginate_limit_offset", "paginate_cursor"])
def test_sync_service_subclass_override_runs_on_read_helpers(override_method: str, operation: str) -> None:
    config = SqliteConfig()
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            session.execute("INSERT INTO items VALUES (1, 'alpha')")
            session.commit()
            calls: list[str] = []

            if override_method == "provide_session":

                class _ProvideSessionOverride(SQLSpecSyncService[SqliteDriver]):
                    def provide_session(
                        self, session: SqliteDriver | None = None, *, read_only: bool = False
                    ) -> AbstractContextManager[SqliteDriver]:
                        calls.append(f"provide_session:{read_only}")
                        return super().provide_session(session, read_only=read_only)

                service: SQLSpecSyncService[SqliteDriver] = _ProvideSessionOverride(session)
            else:

                class _ProvideReplicaOverride(SQLSpecSyncService[SqliteDriver]):
                    def provide_replica_session(
                        self, session: SqliteDriver | None = None, *, replica_group: str | None = None
                    ) -> AbstractContextManager[SqliteDriver]:
                        calls.append("provide_replica_session")
                        return super().provide_replica_session(session, replica_group=replica_group)

                service = _ProvideReplicaOverride(session)

            if operation == "get_one":
                assert service.get_one("SELECT id, name FROM items WHERE id = 1") == {"id": 1, "name": "alpha"}
            elif operation == "exists":
                assert service.exists("SELECT id FROM items WHERE id = 1") is True
            elif operation == "paginate":
                page = service.paginate("SELECT id, name FROM items ORDER BY id", LimitOffsetFilter(limit=5, offset=0))
                assert page.total == 1
            elif operation == "paginate_limit_offset":
                page = service.paginate_limit_offset(
                    "SELECT id, name FROM items ORDER BY id", LimitOffsetFilter(limit=5, offset=0)
                )
                assert page.total == 1
            else:
                cursor_page = service.paginate_cursor("SELECT id, name FROM items", CursorFilter((CursorKey("id"),), 5))
                assert cursor_page.items == [{"id": 1, "name": "alpha"}]

            assert len(calls) == 1
    finally:
        config.close_pool()


@pytest.mark.parametrize("override_method", ["provide_session", "provide_replica_session"])
@pytest.mark.parametrize("operation", ["get_one", "exists", "paginate", "paginate_limit_offset", "paginate_cursor"])
async def test_async_service_subclass_override_runs_on_read_helpers(override_method: str, operation: str) -> None:
    config = AiosqliteConfig()
    try:
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            await session.execute("INSERT INTO items VALUES (1, 'alpha')")
            await session.commit()
            calls: list[str] = []

            if override_method == "provide_session":

                class _AsyncProvideSessionOverride(SQLSpecAsyncService[AiosqliteDriver]):
                    def provide_session(
                        self, session: AiosqliteDriver | None = None, *, read_only: bool = False
                    ) -> AbstractAsyncContextManager[AiosqliteDriver]:
                        calls.append(f"provide_session:{read_only}")
                        return super().provide_session(session, read_only=read_only)

                service: SQLSpecAsyncService[AiosqliteDriver] = _AsyncProvideSessionOverride(session)
            else:

                class _AsyncProvideReplicaOverride(SQLSpecAsyncService[AiosqliteDriver]):
                    def provide_replica_session(
                        self, session: AiosqliteDriver | None = None, *, replica_group: str | None = None
                    ) -> AbstractAsyncContextManager[AiosqliteDriver]:
                        calls.append("provide_replica_session")
                        return super().provide_replica_session(session, replica_group=replica_group)

                service = _AsyncProvideReplicaOverride(session)

            if operation == "get_one":
                assert await service.get_one("SELECT id, name FROM items WHERE id = 1") == {"id": 1, "name": "alpha"}
            elif operation == "exists":
                assert await service.exists("SELECT id FROM items WHERE id = 1") is True
            elif operation == "paginate":
                page = await service.paginate(
                    "SELECT id, name FROM items ORDER BY id", LimitOffsetFilter(limit=5, offset=0)
                )
                assert page.total == 1
            elif operation == "paginate_limit_offset":
                page = await service.paginate_limit_offset(
                    "SELECT id, name FROM items ORDER BY id", LimitOffsetFilter(limit=5, offset=0)
                )
                assert page.total == 1
            else:
                cursor_page = await service.paginate_cursor(
                    "SELECT id, name FROM items", CursorFilter((CursorKey("id"),), 5)
                )
                assert cursor_page.items == [{"id": 1, "name": "alpha"}]

            assert len(calls) == 1
    finally:
        await config.close_pool()
