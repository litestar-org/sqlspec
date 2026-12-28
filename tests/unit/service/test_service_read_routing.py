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


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_service_provide_replica_session_honors_primary_context_with_default_replica_group(
    tmp_path: Path, mode: str
) -> None:
    """RoutingContext.primary() and post-write pinning override default_replica_group when replica_group is omitted."""
    if mode == "sync":
        analytics = SqliteConfig(connection_config={"database": str(tmp_path / "analytics.db")})
        primary = SqliteConfig(
            connection_config={"database": str(tmp_path / "primary.db")},
            bind_key="orders",
            replicas={"analytics": [analytics]},
        )
        try:
            with primary.provide_session() as s:
                s.execute("CREATE TABLE t (origin TEXT)")
                s.execute("INSERT INTO t VALUES ('primary')")
                s.commit()
            with analytics.provide_session() as s:
                s.execute("CREATE TABLE t (origin TEXT)")
                s.execute("INSERT INTO t VALUES ('analytics')")
                s.commit()
            service = SQLSpecSyncService(config=primary, default_replica_group="analytics")
            with RoutingContext.scope():
                assert service.get_one("SELECT origin FROM t") == {"origin": "analytics"}
            with RoutingContext.primary("orders"):
                assert service.get_one("SELECT origin FROM t") == {"origin": "primary"}
            with RoutingContext.auto("orders"):
                RoutingContext.mark_write("orders")
                assert service.get_one("SELECT origin FROM t") == {"origin": "primary"}
                with service.provide_replica_session(replica_group="analytics") as explicit:
                    assert explicit.select_value("SELECT origin FROM t") == "analytics"
        finally:
            primary.close_pool()
            analytics.close_pool()
        return

    async_analytics = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_analytics.db")})
    async_primary = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "async_primary.db")},
        bind_key="orders",
        replicas={"analytics": [async_analytics]},
    )
    try:
        async with async_primary.provide_session() as s:
            await s.execute("CREATE TABLE t (origin TEXT)")
            await s.execute("INSERT INTO t VALUES ('primary')")
            await s.commit()
        async with async_analytics.provide_session() as s:
            await s.execute("CREATE TABLE t (origin TEXT)")
            await s.execute("INSERT INTO t VALUES ('analytics')")
            await s.commit()
        async_service = SQLSpecAsyncService(config=async_primary, default_replica_group="analytics")
        async with RoutingContext.scope():
            assert await async_service.get_one("SELECT origin FROM t") == {"origin": "analytics"}
        async with RoutingContext.primary("orders"):
            assert await async_service.get_one("SELECT origin FROM t") == {"origin": "primary"}
        async with RoutingContext.auto("orders"):
            RoutingContext.mark_write("orders")
            assert await async_service.get_one("SELECT origin FROM t") == {"origin": "primary"}
            async with async_service.provide_replica_session(replica_group="analytics") as explicit:
                assert await explicit.select_value("SELECT origin FROM t") == "analytics"
    finally:
        await async_primary.close_pool()
        await async_analytics.close_pool()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("query", "params", "expected"),
    [
        ("SELECT id FROM items", (LimitOffsetFilter(limit=5, offset=0),), True),
        ("SELECT id FROM items", (LimitOffsetFilter(limit=0, offset=0),), False),
        ("SELECT id FROM items", (LimitOffsetFilter(limit=-2, offset=0),), False),
        ("SELECT id FROM items", (LimitOffsetFilter(limit=5, offset=10),), False),
        ("SELECT id FROM items LIMIT 0", (), False),
        ("SELECT id FROM items LIMIT -1 OFFSET 10", (), False),
        ("SELECT id FROM items LIMIT 5", (), True),
    ],
)
async def test_service_exists_handles_limit_filters_and_inline_bounds(
    tmp_path: Path, mode: str, query: str, params: tuple[Any, ...], expected: bool
) -> None:
    """exists() handles multi-row limits, non-positive limits, and inline LIMIT/OFFSET without error."""
    if mode == "sync":
        config = SqliteConfig(connection_config={"database": str(tmp_path / "exists_sync.db")})
        try:
            with config.provide_session() as session:
                session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
                session.execute_many("INSERT INTO items VALUES (?)", [(1,), (2,), (3,)])
                session.commit()
                service = SQLSpecSyncService(session)
                assert service.exists(query, *params) is expected
        finally:
            config.close_pool()
        return

    async_config = AiosqliteConfig(connection_config={"database": str(tmp_path / "exists_async.db")})
    try:
        async with async_config.provide_session() as session:
            await session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
            await session.execute_many("INSERT INTO items VALUES (?)", [(1,), (2,), (3,)])
            await session.commit()
            async_service = SQLSpecAsyncService(session)
            assert await async_service.exists(query, *params) is expected
    finally:
        await async_config.close_pool()


async def test_service_deferred_and_routing_session_transactions_and_read_config(tmp_path: Path) -> None:
    """Services unwrap DeferredAsyncSession, await async tx probes, and delegate routing transactions."""
    from sqlspec.driver._deferred import DeferredAsyncSession
    from sqlspec.service._core import _session_in_transaction, _session_in_transaction_async

    writer_db = str(tmp_path / "writer.db")
    reader_db = str(tmp_path / "reader.db")
    sync_writer = SqliteConfig(connection_config={"database": writer_db}, bind_key="orders")
    sync_reader = SqliteConfig(connection_config={"database": reader_db}, bind_key="orders_ro")
    async_writer = AiosqliteConfig(connection_config={"database": writer_db}, bind_key="orders")
    async_reader = AiosqliteConfig(connection_config={"database": reader_db}, bind_key="orders_ro")
    try:
        with sync_writer.provide_session() as s:
            s.execute("CREATE TABLE items (id INTEGER, origin TEXT)")
            s.execute("INSERT INTO items VALUES (1, 'writer')")
            s.commit()
        with sync_reader.provide_session() as s:
            s.execute("CREATE TABLE items (id INTEGER, origin TEXT)")
            s.execute("INSERT INTO items VALUES (1, 'reader')")
            s.commit()

        with SyncRoutingSession(sync_writer) as routing:
            sync_service = SQLSpecSyncService(cast("Any", routing), read_config=sync_reader)
            with RoutingContext.scope():
                assert sync_service.get_one("SELECT origin FROM items WHERE id = 1") == {"origin": "reader"}
                with sync_service.begin_transaction() as tx:
                    assert tx is routing
                    tx.execute("INSERT INTO items VALUES (2, 'sync_tx')")
                    assert sync_service.exists("SELECT origin FROM items WHERE id = 2") is True
                assert sync_service.get_one("SELECT origin FROM items WHERE id = 2") == {"origin": "sync_tx"}

        active: list[Any] = []
        session_cm = async_writer.provide_session()

        async def _open() -> Any:
            if not active:
                active.append(await session_cm.__aenter__())
            return active[0]

        deferred = DeferredAsyncSession(
            config=async_writer,
            open_session=_open,
            current_session=lambda: active[0] if active else None,
            accessor="await get_session_async()",
        )
        assert _session_in_transaction(deferred) is False
        assert await _session_in_transaction_async(deferred) is False

        deferred_service = SQLSpecAsyncService(cast("Any", deferred), read_config=async_reader)
        try:
            async with deferred_service.begin_transaction() as tx:
                assert tx is active[0]
                assert await _session_in_transaction_async(deferred) is True
                await tx.execute("INSERT INTO items VALUES (3, 'deferred_tx')")
                assert await deferred_service.exists("SELECT origin FROM items WHERE id = 3") is True
        finally:
            if active:
                await session_cm.__aexit__(None, None, None)

        async with AsyncRoutingSession(async_writer) as async_routing:
            async_service = SQLSpecAsyncService(cast("Any", async_routing), read_config=async_reader)
            async with RoutingContext.scope():
                assert await async_service.get_one("SELECT origin FROM items WHERE id = 1") == {"origin": "reader"}
                async with async_service.begin_transaction() as tx:
                    assert tx is async_routing
                    await tx.execute("INSERT INTO items VALUES (4, 'async_tx')")
                    assert await async_service.exists("SELECT origin FROM items WHERE id = 4") is True
                assert await async_service.get_one("SELECT origin FROM items WHERE id = 4") == {"origin": "async_tx"}
    finally:
        sync_writer.close_pool()
        sync_reader.close_pool()
        await async_writer.close_pool()
        await async_reader.close_pool()
