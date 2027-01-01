"""Litestar read and routing dependencies against separate SQLite databases."""

import concurrent.futures
import threading
from typing import Any, cast

import pytest
from litestar import Request, get, post
from litestar.di import NamedDependency
from litestar.testing import create_test_client

from sqlspec import sign_primary_pin
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.config import LitestarConfig
from sqlspec.driver import DeferredAsyncSession
from sqlspec.driver._routing import SyncRoutingSession
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import SQLSpecPlugin
from sqlspec.extensions.litestar.store import BaseSQLSpecStore
from sqlspec.utils.concurrency import get_default_async_executor
from sqlspec.utils.routing import RoutingContext, RoutingEntry
from tests.unit.driver.test_sync_routing_session import seed_routing_databases


def test_store_accepts_tenant_read_and_routing_settings() -> None:
    config = AiosqliteConfig(
        extension_config={
            "litestar": {"tenant_header": "x-tenant", "replica_session_key": "reader", "routing_session_key": "router"}
        }
    )
    assert BaseSQLSpecStore.extension_config_options == frozenset(
        LitestarConfig.__required_keys__ | LitestarConfig.__optional_keys__
    )
    assert AiosqliteStore(config).config is config


@pytest.mark.parametrize(
    "settings",
    [
        {"session_key": "same", "replica_session_key": "same"},
        {"connection_key": "db_session"},
        {"replica_pool_key": "db_replica_connection"},
    ],
)
def test_litestar_rejects_cross_field_dependency_collisions(settings: Any) -> None:
    config = SqliteConfig(extension_config={"litestar": settings})
    plugin = SQLSpecPlugin(config)
    with pytest.raises(ImproperConfigurationError, match="unique"):
        with create_test_client([], plugins=[plugin]):
            pass


def test_sync_read_and_routing_di_use_separate_databases(tmp_path: Any) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    plugin = SQLSpecPlugin(config)

    @get("/read", sync_to_thread=False)
    def read(db_replica_session: NamedDependency[Any]) -> dict[str, str]:
        return {"origin": db_replica_session.select_value("SELECT origin FROM notes WHERE id=1")}

    @post("/route", sync_to_thread=False)
    def route(router: NamedDependency[Any]) -> dict[str, str]:
        before = router.select_value("SELECT origin FROM notes WHERE id=1")
        router.execute("INSERT INTO notes VALUES (4,'inserted')")
        after = router.select_value("SELECT origin FROM notes WHERE id=1")
        return {"before": before, "after": after}

    with create_test_client([read, route], plugins=[plugin]) as client:
        assert client.get("/read").json() == {"origin": "replica"}
        assert "db_replica_pool" in client.app.state
        assert client.post("/route").json() == {"before": "replica", "after": "primary"}
        with config.provide_session() as session:
            assert session.select_value("SELECT origin FROM notes WHERE id=4") == "inserted"
    assert RoutingContext.current() is None


def test_async_imperative_deferred_read_and_context_isolation(tmp_path: Any) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"routing_session_key": "router"}},
    )
    plugin = SQLSpecPlugin(config)

    @get("/read")
    async def read(request: Request) -> dict[str, Any]:
        session = plugin.get_db_replica_session(request)
        assert isinstance(session, DeferredAsyncSession)
        with pytest.raises(ImproperConfigurationError, match="asynchronous"):
            plugin.get_db_replica_connection(request)
        before = RoutingContext.get_entry()
        value = await session.select_value("SELECT origin FROM notes WHERE id=1")
        RoutingContext.mark_write()
        return {"origin": value, "was_pinned": bool(before and before.pinned_by_write)}

    @get("/route")
    async def route(router: NamedDependency[Any]) -> dict[str, str]:
        return {"origin": await router.select_value("SELECT origin FROM notes WHERE id=1")}

    with create_test_client([read, route], plugins=[plugin]) as client:
        assert client.get("/read").json() == {"origin": "replica", "was_pinned": False}
        assert client.get("/read").json() == {"origin": "replica", "was_pinned": False}
        assert client.get("/route").json() == {"origin": "replica"}
    assert RoutingContext.current() is None


def test_config_default_primary_routing_applies_to_request(tmp_path: Any) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"routing_session_key": "router", "default_routing_mode": "primary"}},
    )

    @get("/", sync_to_thread=False)
    def read(router: NamedDependency[Any]) -> dict[str, str]:
        return {"origin": cast(str, router.select_value("SELECT origin FROM notes WHERE id=1"))}

    with create_test_client([read], plugins=[SQLSpecPlugin(config)]) as client:
        assert client.get("/").json() == {"origin": "primary"}


def test_autocommit_skips_commit_and_rollback_on_unpinned_routing_session(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    commits: list[bool] = []
    rollbacks: list[bool] = []
    orig_commit = SyncRoutingSession.commit
    orig_rollback = SyncRoutingSession.rollback

    def spy_commit(self: SyncRoutingSession) -> None:
        commits.append(self.pinned_to_primary)
        orig_commit(self)

    def spy_rollback(self: SyncRoutingSession) -> None:
        rollbacks.append(self.pinned_to_primary)
        orig_rollback(self)

    monkeypatch.setattr(SyncRoutingSession, "commit", spy_commit)
    monkeypatch.setattr(SyncRoutingSession, "rollback", spy_rollback)

    @get("/read-only", sync_to_thread=False)
    def read_only(router: NamedDependency[Any]) -> dict[str, str]:
        return {"origin": cast(str, router.select_value("SELECT origin FROM notes WHERE id=1"))}

    @post("/write", sync_to_thread=False)
    def primary_pin(router: NamedDependency[Any]) -> dict[str, str]:
        router.execute("INSERT INTO notes VALUES (4,'autocommit')")
        return {"status": "ok"}

    with create_test_client([read_only, primary_pin], plugins=[SQLSpecPlugin(config)]) as client:
        assert client.get("/read-only").json() == {"origin": "replica"}
        assert commits == []
        assert rollbacks == []
        assert client.post("/write").json() == {"status": "ok"}
        assert commits == [True]
        assert rollbacks == []


def test_litestar_safe_default_routing_signed_cookie_and_deferred_cache(tmp_path: Any) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        bind_key="shop",
        extension_config={
            "litestar": {
                "routing_session_key": "router",
                "primary_pin_cookie": "wp",
                "primary_pin_secret": "litestar-secret",
            }
        },
    )
    plugin = SQLSpecPlugin(config)

    @get("/inspect")
    async def inspect_route(request: Request) -> dict[str, Any]:
        first = plugin.get_db_routing_session(request, "router")
        second = plugin.get_db_routing_session(request, "router")
        assert isinstance(first, DeferredAsyncSession)
        assert first is second
        with pytest.raises(ImproperConfigurationError, match="provide_db_routing_session_async"):
            _ = first.primary_session
        origin = await first.select_value("SELECT origin FROM notes WHERE id=1")
        entry = RoutingContext.get_entry("shop") or RoutingEntry()
        return {"origin": origin, "token": entry.causal_token}

    with create_test_client([inspect_route], plugins=[plugin]) as client:
        assert client.get("/inspect", headers={"x-sqlspec-routing": "primary"}).json() == {
            "origin": "replica",
            "token": None,
        }
        assert client.get("/inspect", headers={"cookie": "wp=1"}).json() == {"origin": "replica", "token": None}
        signed = sign_primary_pin("litestar-secret", bind_key="shop", causal_token="lsn-9")
        assert client.get("/inspect", headers={"cookie": f"wp={signed}"}).json() == {
            "origin": "primary",
            "token": "lsn-9",
        }


def test_litestar_disabled_routing_middleware_and_outer_context_precedence(tmp_path: Any) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    disabled_config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"enable_routing_middleware": False}},
    )
    default_primary_config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        bind_key="shop",
        extension_config={"litestar": {"routing_session_key": "router", "default_routing_mode": "primary"}},
    )

    @get("/scope-active", sync_to_thread=False)
    def scope_active() -> dict[str, bool]:
        return {"has_scope": RoutingContext.current() is not None}

    @get("/origin", sync_to_thread=False)
    def origin(router: NamedDependency[Any]) -> dict[str, str]:
        return {"origin": cast(str, router.select_value("SELECT origin FROM notes WHERE id=1"))}

    with create_test_client([scope_active], plugins=[SQLSpecPlugin(disabled_config)]) as client:
        assert client.get("/scope-active").json() == {"has_scope": False}

    with (
        RoutingContext.replica("shop"),
        create_test_client([origin], plugins=[SQLSpecPlugin(default_primary_config)]) as client,
    ):
        assert client.get("/origin").json() == {"origin": "replica"}


async def test_litestar_unawaited_deferred_sessions_are_closed_after_response(tmp_path: Any) -> None:
    """Unawaited DeferredAsyncSession handles from primary, read, and routing accessors cannot run post-request."""
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"litestar": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    plugin = SQLSpecPlugin(config)
    leaked: list[DeferredAsyncSession] = []

    @get("/leaked")
    async def leaked_route(request: Request) -> dict[str, bool]:
        primary_deferred = plugin.provide_db_session("db_session", request.app.state, request.scope)
        read_deferred = plugin.get_db_replica_session(request)
        routing_deferred = plugin.get_db_routing_session(request, "router")
        assert isinstance(primary_deferred, DeferredAsyncSession)
        assert isinstance(read_deferred, DeferredAsyncSession)
        assert isinstance(routing_deferred, DeferredAsyncSession)
        leaked.extend([primary_deferred, read_deferred, routing_deferred])
        return {"ok": True}

    with create_test_client([leaked_route], plugins=[plugin]) as client:
        assert client.get("/leaked").json() == {"ok": True}

    assert len(leaked) == 3
    for handle in leaked:
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            await handle.select_value("SELECT 1")


@pytest.mark.parametrize(
    ("first_ext", "second_ext"),
    [
        ({"replica_session_key": "shared_key"}, {"routing_session_key": "shared_key"}),
        (
            {"connection_key": "shared_conn", "pool_key": "pool_a", "session_key": "sess_a"},
            {"replica_connection_key": "shared_conn"},
        ),
    ],
)
def test_litestar_cross_config_duplicate_dependency_key_raises(
    first_ext: dict[str, Any], second_ext: dict[str, Any]
) -> None:
    """Duplicate DI keys across multiple database configurations raise ImproperConfigurationError."""
    first = SqliteConfig(bind_key="first", extension_config={"litestar": first_ext})
    second = SqliteConfig(bind_key="second", extension_config={"litestar": second_ext})
    plugin = SQLSpecPlugin([first, second])

    @get("/ping", sync_to_thread=False)
    def ping() -> dict[str, bool]:
        return {"ok": True}

    with (
        pytest.raises(ImproperConfigurationError, match="must be unique"),
        create_test_client([ping], plugins=[plugin]),
    ):
        pass


@pytest.mark.parametrize("route_path", ["/route-sync-false", "/route-async"], ids=["sync_to_thread_false", "async_def"])
def test_sqlite_replicas_true_routing_writes_release_write_lock(tmp_path: Any, route_path: str) -> None:
    """SqliteConfig(..., replicas=True) routing writes release the primary RLock without deadlocking background writers."""
    db_path = str(tmp_path / "sqlite_replicas_routing.db")
    config = SqliteConfig(
        connection_config={"database": db_path},
        replicas=True,
        extension_config={"litestar": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    with config.provide_session() as setup_session:
        setup_session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL)")
        setup_session.commit()

    @post("/route-sync-false", sync_to_thread=False)
    def route_sync_false(router: NamedDependency[Any]) -> dict[str, int]:
        router.execute("INSERT INTO items (label) VALUES ('sync-false')")
        return {"count": int(router.select_value("SELECT count(*) FROM items"))}

    @post("/route-async")
    async def route_async(router: NamedDependency[Any]) -> dict[str, int]:
        router.execute("INSERT INTO items (label) VALUES ('async-def')")
        return {"count": int(router.select_value("SELECT count(*) FROM items"))}

    def _background_write() -> int:
        with config.provide_session() as session:
            session.execute("INSERT INTO items (label) VALUES ('background')")
            session.commit()
            return int(session.select_value("SELECT count(*) FROM items"))

    try:
        with create_test_client([route_sync_false, route_async], plugins=[SQLSpecPlugin(config)]) as client:
            first = client.post(route_path)
            second = client.post(route_path)
            assert first.status_code == 201, first.text
            assert second.status_code == 201, second.text
            assert first.json() == {"count": 1}
            assert second.json() == {"count": 2}

            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                assert pool.submit(_background_write).result(timeout=5.0) == 3
    finally:
        config.close_pool()


@pytest.mark.parametrize(
    "route_path", ["/replica-conn", "/replica-sess"], ids=["replica_connection", "replica_session"]
)
def test_sqlite_replicas_true_primary_pinned_replica_di_keeps_write_lock_balanced(
    tmp_path: Any, route_path: str
) -> None:
    """Primary-pinned replica DI on SqliteConfig(..., replicas=True) releases the RLock even with multiple executor workers active."""
    db_path = str(tmp_path / "sqlite_replicas_pinned.db")
    config = SqliteConfig(
        connection_config={"database": db_path},
        replicas=True,
        extension_config={"litestar": {"default_routing_mode": "primary", "commit_mode": "autocommit"}},
    )
    with config.provide_session() as setup_session:
        setup_session.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL)")
        setup_session.commit()

    executor = get_default_async_executor()
    barrier = threading.Barrier(4)
    warm_futures = [executor.submit(barrier.wait, 5.0) for _ in range(4)]
    for future in warm_futures:
        future.result(timeout=5.0)

    @get("/replica-conn", sync_to_thread=False)
    def replica_conn(db_replica_connection: NamedDependency[Any]) -> dict[str, int]:
        row = db_replica_connection.execute("SELECT count(*) FROM items").fetchone()
        return {"count": int(row[0])}

    @get("/replica-sess", sync_to_thread=False)
    def replica_sess(db_replica_session: NamedDependency[Any]) -> dict[str, int]:
        return {"count": int(db_replica_session.select_value("SELECT count(*) FROM items"))}

    @post("/primary-write", sync_to_thread=False)
    def primary_write(db_session: NamedDependency[Any]) -> dict[str, int]:
        db_session.execute("INSERT INTO items (label) VALUES ('primary')")
        return {"count": int(db_session.select_value("SELECT count(*) FROM items"))}

    def _background_write() -> int:
        with config.provide_session() as session:
            session.execute("INSERT INTO items (label) VALUES ('background')")
            session.commit()
            return int(session.select_value("SELECT count(*) FROM items"))

    try:
        with create_test_client([replica_conn, replica_sess, primary_write], plugins=[SQLSpecPlugin(config)]) as client:
            first = client.get(route_path)
            second = client.get(route_path)
            assert first.status_code == 200, first.text
            assert second.status_code == 200, second.text
            assert first.json() == {"count": 0}
            assert second.json() == {"count": 0}

            write_response = client.post("/primary-write")
            assert write_response.status_code == 201, write_response.text
            assert write_response.json() == {"count": 1}

            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                assert pool.submit(_background_write).result(timeout=5.0) == 2
    finally:
        config.close_pool()
