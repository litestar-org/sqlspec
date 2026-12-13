"""ASGI request read/routing accessors with real SQLite configurations."""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from starlette.applications import Starlette
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from sqlspec import sign_primary_pin
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.driver import SqliteDriver
from sqlspec.driver import DeferredAsyncSession
from sqlspec.driver._routing import SyncRoutingSession
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.starlette import SQLSpecPlugin
from sqlspec.extensions.starlette.middleware import SQLSpecTransactionMiddleware
from sqlspec.utils.routing import RoutingContext, RoutingEntry
from tests.unit.driver.test_sync_routing_session import seed_routing_databases


@pytest.mark.parametrize("async_config", [False, True])
def test_read_and_routing_accessors_select_and_pin(tmp_path: Path, async_config: bool) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config_type = AiosqliteConfig if async_config else SqliteConfig
    config = config_type(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"starlette": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )

    async def read(request: Request) -> JSONResponse:
        if async_config:
            session = plugin.get_db_replica_session(request)
            assert isinstance(session, DeferredAsyncSession)
            with pytest.raises(ImproperConfigurationError):
                plugin.get_replica_connection(request)
            one, two = await asyncio.gather(
                plugin.get_db_replica_session_async(request), plugin.get_db_replica_session_async(request)
            )
            assert one is two
            origin = await session.select_value("SELECT origin FROM notes WHERE id=1")
        else:
            origin = plugin.get_db_replica_session(request).select_value("SELECT origin FROM notes WHERE id=1")
        return JSONResponse({"origin": origin})

    async def route(request: Request) -> JSONResponse:
        facade = plugin.get_db_routing_session(request)
        if async_config:
            assert isinstance(facade, DeferredAsyncSession)
            before = await facade.select_value("SELECT origin FROM notes WHERE id=1")
            real = await plugin.get_db_routing_session_async(request)
            assert plugin.get_db_routing_session(request) is real
            await facade.execute("INSERT INTO notes VALUES (4,'new')")
            after = await facade.select_value("SELECT origin FROM notes WHERE id=1")
        else:
            before = facade.select_value("SELECT origin FROM notes WHERE id=1")
            facade.execute("INSERT INTO notes VALUES (4,'new')")
            after = facade.select_value("SELECT origin FROM notes WHERE id=1")
        return JSONResponse({"before": before, "after": after})

    app = Starlette(routes=[Route("/read", read), Route("/route", route)])
    plugin = SQLSpecPlugin(config, app)
    assert (
        sum(
            isinstance(middleware.cls, type) and issubclass(middleware.cls, SQLSpecTransactionMiddleware)
            for middleware in app.user_middleware
        )
        == 1
    )
    with TestClient(app) as client:
        assert client.get("/read").json() == {"origin": "replica"}
        assert client.get("/route").json() == {"before": "replica", "after": "primary"}
        assert client.get("/read").json() == {"origin": "replica"}
    assert RoutingContext.current() is None


def test_streaming_and_background_can_use_read_lease(tmp_path: Path) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(connection_config={"database": primary}, replicas=[{"database": replica}])
    events: list[str] = []

    async def endpoint(request: Request) -> StreamingResponse:
        async def body() -> AsyncIterator[str]:
            session = await plugin.get_db_replica_session_async(request)
            yield await session.select_value("SELECT origin FROM notes WHERE id=1")
            await asyncio.sleep(0)
            yield await session.select_value("SELECT origin FROM notes WHERE id=2")

        async def background() -> None:
            session = await plugin.get_db_replica_session_async(request)
            events.append(await session.select_value("SELECT origin FROM notes WHERE id=3"))

        return StreamingResponse(body(), background=BackgroundTask(background))

    app = Starlette(routes=[Route("/", endpoint)])
    plugin = SQLSpecPlugin(config, app)
    with TestClient(app) as client:
        assert client.get("/").text == "replicareplica"
        assert events == ["replica"]


def test_multi_config_lease_layer_and_cross_key_collision() -> None:
    configs = [
        SqliteConfig(
            bind_key=name,
            extension_config={
                "starlette": {
                    "session_key": f"{name}_session",
                    "connection_key": f"{name}_connection",
                    "pool_key": f"{name}_pool",
                }
            },
        )
        for name in ("a", "b", "c")
    ]
    app = Starlette()
    SQLSpecPlugin(configs, app)
    assert (
        sum(
            isinstance(middleware.cls, type) and issubclass(middleware.cls, SQLSpecTransactionMiddleware)
            for middleware in app.user_middleware
        )
        == 1
    )
    invalid = SqliteConfig(extension_config={"starlette": {"replica_session_key": "db_session"}})
    with pytest.raises(ImproperConfigurationError, match="Duplicate"):
        SQLSpecPlugin(invalid, Starlette())


def test_starlette_safe_routing_defaults_signed_cookie_and_deferred_error(tmp_path: Path) -> None:
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        bind_key="shop",
        extension_config={
            "starlette": {
                "routing_session_key": "router",
                "primary_pin_cookie": "wp",
                "primary_pin_secret": "starlette-secret",
            }
        },
    )

    async def inspect_route(request: Request) -> JSONResponse:
        deferred = plugin.get_db_routing_session(request)
        assert isinstance(deferred, DeferredAsyncSession)
        with pytest.raises(ImproperConfigurationError, match="get_db_routing_session_async"):
            _ = deferred.primary_session
        origin = await deferred.select_value("SELECT origin FROM notes WHERE id=1")
        entry = RoutingContext.get_entry("shop") or RoutingEntry()
        owner_present = hasattr(request.state, "sqlspec_response_owner_db_connection")
        return JSONResponse({"origin": origin, "token": entry.causal_token, "owner": owner_present})

    app = Starlette(routes=[Route("/inspect", inspect_route)])
    plugin = SQLSpecPlugin(config, app)
    with TestClient(app) as client:
        assert client.get("/inspect", headers={"x-sqlspec-routing": "primary"}).json() == {
            "origin": "replica",
            "token": None,
            "owner": True,
        }
        assert client.get("/inspect", headers={"cookie": "wp=1"}).json() == {
            "origin": "replica",
            "token": None,
            "owner": True,
        }
        signed = sign_primary_pin("starlette-secret", bind_key="shop", causal_token="lsn-12")
        assert client.get("/inspect", headers={"cookie": f"wp={signed}"}).json() == {
            "origin": "primary",
            "token": "lsn-12",
            "owner": True,
        }


def test_starlette_commit_failure_rolls_back_and_finalizes_remaining_configs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    primary_a, replica_a = seed_routing_databases(tmp_path / "a")
    primary_b, replica_b = seed_routing_databases(tmp_path / "b")
    config_a = SqliteConfig(
        connection_config={"database": primary_a},
        replicas=[{"database": replica_a}],
        bind_key="a",
        extension_config={
            "starlette": {
                "session_key": "a_session",
                "connection_key": "a_conn",
                "pool_key": "a_pool",
                "replica_session_key": "a_replica_session",
                "replica_connection_key": "a_read_conn",
                "replica_pool_key": "a_replica_pool",
                "routing_session_key": "a_router",
                "commit_mode": "autocommit",
            }
        },
    )
    config_b = SqliteConfig(
        connection_config={"database": primary_b},
        replicas=[{"database": replica_b}],
        bind_key="b",
        extension_config={
            "starlette": {
                "session_key": "b_session",
                "connection_key": "b_conn",
                "pool_key": "b_pool",
                "replica_session_key": "b_replica_session",
                "replica_connection_key": "b_read_conn",
                "replica_pool_key": "b_replica_pool",
                "routing_session_key": "b_router",
                "commit_mode": "autocommit",
            }
        },
    )
    rollbacks: list[str] = []
    orig_commit = SyncRoutingSession.commit
    orig_rollback = SyncRoutingSession.rollback

    def fail_first_commit(self: SyncRoutingSession) -> None:
        if self._config is config_a:
            raise RuntimeError("commit failed on a")
        orig_commit(self)

    def track_rollback(self: SyncRoutingSession) -> None:
        rollbacks.append(str(self._config.bind_key))
        orig_rollback(self)

    monkeypatch.setattr(SyncRoutingSession, "commit", fail_first_commit)
    monkeypatch.setattr(SyncRoutingSession, "rollback", track_rollback)

    async def write_both(request: Request) -> JSONResponse:
        router_a: Any = plugin.get_db_routing_session(request, "a_router")
        router_b: Any = plugin.get_db_routing_session(request, "b_router")
        router_a.execute("INSERT INTO notes VALUES (4,'a')")
        router_b.execute("INSERT INTO notes VALUES (4,'b')")
        return JSONResponse({"ok": True})

    app = Starlette(routes=[Route("/write", write_both, methods=["POST"])])
    plugin = SQLSpecPlugin([config_a, config_b], app)
    with TestClient(app, raise_server_exceptions=True) as client, pytest.raises(RuntimeError, match="commit failed"):
        client.post("/write")
    assert rollbacks == ["a"]
    with config_b.provide_session() as verify_b:
        assert verify_b.select_value("SELECT origin FROM notes WHERE id=4") == "b"
    config_a.close_pool()
    config_b.close_pool()


@pytest.mark.anyio
async def test_starlette_unawaited_deferred_sessions_are_closed_after_response(tmp_path: Path) -> None:
    """Unawaited DeferredAsyncSession handles in Starlette are closed when the request finishes."""
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"starlette": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    leaked: list[DeferredAsyncSession] = []

    async def leaked_route(request: Request) -> JSONResponse:
        primary_deferred = plugin.get_session(request)
        read_deferred = plugin.get_db_replica_session(request)
        routing_deferred = plugin.get_db_routing_session(request)
        assert isinstance(primary_deferred, DeferredAsyncSession)
        assert isinstance(read_deferred, DeferredAsyncSession)
        assert isinstance(routing_deferred, DeferredAsyncSession)
        leaked.extend([primary_deferred, read_deferred, routing_deferred])
        return JSONResponse({"ok": True})

    app = Starlette(routes=[Route("/leaked", leaked_route)])
    plugin = SQLSpecPlugin(config, app)

    with TestClient(app) as client:
        assert client.get("/leaked").json() == {"ok": True}

    assert len(leaked) == 3
    for handle in leaked:
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            await handle.select_value("SELECT 1")


def test_starlette_primary_commit_failure_still_rolls_back_routing_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If primary transaction commit fails in _finalize, a pinned routing session still rolls back."""
    primary, replica = seed_routing_databases(tmp_path)
    config = SqliteConfig(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={"starlette": {"routing_session_key": "router", "commit_mode": "autocommit"}},
    )
    routing_rollbacks = 0
    orig_routing_rollback = SyncRoutingSession.rollback

    def tracking_routing_rollback(self: SyncRoutingSession) -> None:
        nonlocal routing_rollbacks
        routing_rollbacks += 1
        orig_routing_rollback(self)

    def fail_commit(_self: SqliteDriver) -> None:
        raise RuntimeError("primary commit failed")

    monkeypatch.setattr(SqliteDriver, "commit", fail_commit)
    monkeypatch.setattr(SyncRoutingSession, "rollback", tracking_routing_rollback)

    async def handler(request: Request) -> JSONResponse:
        plugin.get_session(request)
        router: Any = plugin.get_db_routing_session(request)
        router.execute("INSERT INTO notes VALUES (4,'routing_uncommitted')")
        return JSONResponse({"ok": True})

    app = Starlette(routes=[Route("/fail", handler, methods=["POST"])])
    plugin = SQLSpecPlugin(config, app)

    with (
        TestClient(app, raise_server_exceptions=True) as client,
        pytest.raises(RuntimeError, match="primary commit failed"),
    ):
        client.post("/fail")

    assert routing_rollbacks == 1
    with config.provide_session() as verify:
        assert verify.select_value_or_none("SELECT origin FROM notes WHERE id=4") is None
    config.close_pool()


@pytest.mark.parametrize("async_config", [False, True])
def test_read_and_routing_lazy_resources_zero_alloc_on_non_db_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, async_config: bool
) -> None:
    """Replica and routing setups allocate zero locks or exit stacks on non-DB routes and lazily allocate on DB use."""
    from contextlib import AsyncExitStack, ExitStack

    from sqlspec.extensions.starlette import middleware as middleware_mod

    primary, replica = seed_routing_databases(tmp_path)
    config_type = AiosqliteConfig if async_config else SqliteConfig
    config = config_type(
        connection_config={"database": primary},
        replicas=[{"database": replica}],
        extension_config={
            "starlette": {
                "routing_session_key": "router",
                "commit_mode": "autocommit",
                "enable_correlation_middleware": False,
                "enable_sqlcommenter_middleware": False,
            }
        },
    )

    lock_count = 0
    async_stack_count = 0
    sync_stack_count = 0
    orig_lock = asyncio.Lock

    def counting_lock() -> asyncio.Lock:
        nonlocal lock_count
        lock_count += 1
        return orig_lock()

    class CountingAsyncExitStack(AsyncExitStack):
        def __init__(self) -> None:
            nonlocal async_stack_count
            async_stack_count += 1
            super().__init__()

    class CountingExitStack(ExitStack):
        def __init__(self) -> None:
            nonlocal sync_stack_count
            sync_stack_count += 1
            super().__init__()

    monkeypatch.setattr(asyncio, "Lock", counting_lock)
    monkeypatch.setattr(middleware_mod, "AsyncExitStack", CountingAsyncExitStack)
    monkeypatch.setattr(middleware_mod, "ExitStack", CountingExitStack)

    async def nodb(_request: Request) -> JSONResponse:
        return JSONResponse({"ok": True})

    async def read_replica(request: Request) -> JSONResponse:
        if async_config:
            session = await plugin.get_db_replica_session_async(request)
            origin = await session.select_value("SELECT origin FROM notes WHERE id=1")
        else:
            origin = plugin.get_db_replica_session(request).select_value("SELECT origin FROM notes WHERE id=1")
        return JSONResponse({"origin": origin})

    app = Starlette(routes=[Route("/nodb", nodb), Route("/replica", read_replica)])
    plugin = SQLSpecPlugin(config, app)

    with TestClient(app) as client:
        lock_count = 0
        async_stack_count = 0
        sync_stack_count = 0
        assert client.get("/nodb").json() == {"ok": True}
        assert lock_count == 0
        assert async_stack_count == 0
        assert sync_stack_count == 0

        assert client.get("/replica").json() == {"origin": "replica"}
        if async_config:
            assert lock_count == 1
            assert async_stack_count == 1
            assert sync_stack_count == 0
        else:
            assert lock_count == 0
            assert async_stack_count == 0
            assert sync_stack_count == 1
