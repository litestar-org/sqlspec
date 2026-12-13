"""Tests for Sanic SQLSpec plugin skeleton."""

import asyncio
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.config import SanicConfig
from sqlspec.extensions.sanic import (
    SanicConfigState,
    SQLSpecPlugin,
    get_connection_from_request,
    get_or_create_db_session,
)


def test_sanic_config_typing_is_exported() -> None:
    """SanicConfig should expose the Sanic extension configuration surface."""
    assert SanicConfig.__required_keys__ == frozenset()
    assert "connection_key" in SanicConfig.__annotations__
    assert "pool_key" in SanicConfig.__annotations__
    assert "session_key" in SanicConfig.__annotations__
    assert "commit_mode" in SanicConfig.__annotations__
    assert "enable_correlation_middleware" in SanicConfig.__annotations__
    assert "correlation_header" in SanicConfig.__annotations__
    assert "correlation_headers" in SanicConfig.__annotations__
    assert "auto_trace_headers" in SanicConfig.__annotations__


def test_sanic_public_api_imports_without_sanic_dependency() -> None:
    """The extension module should expose its public API without importing Sanic."""
    assert SQLSpecPlugin is not None
    assert SanicConfigState is not None
    assert callable(get_connection_from_request)
    assert callable(get_or_create_db_session)


def test_sanic_plugin_reads_sanic_extension_config() -> None:
    """The skeleton plugin should build config state from extension_config['sanic']."""
    sqlspec = SQLSpec()
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"sanic": {"session_key": "sanic_db"}}
    )
    sqlspec.add_config(config)

    plugin = SQLSpecPlugin(sqlspec)

    assert len(plugin._config_states) == 1  # pyright: ignore[reportPrivateUsage]
    assert plugin._config_states[0].session_key == "sanic_db"  # pyright: ignore[reportPrivateUsage]
    assert plugin._config_states[0].sqlcommenter_framework == "sanic"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.anyio
async def test_sanic_non_db_request_allocates_zero_locks_and_db_resources(tmp_path: Path) -> None:
    """Non-DB Sanic requests must allocate zero asyncio.Lock or connection lifecycle objects."""
    database = str(tmp_path / "nodb.db")
    checkouts: list[int] = []

    class CountingConfig(AiosqliteConfig):
        def provide_connection(self, *args: Any, **kwargs: Any) -> Any:
            checkouts.append(1)
            return super().provide_connection(*args, **kwargs)

    config = CountingConfig(
        connection_config={"database": database},
        extension_config={
            "sanic": {
                "enable_correlation_middleware": False,
                "enable_sqlcommenter_middleware": False,
                "enable_routing_middleware": False,
            }
        },
    )
    plugin = SQLSpecPlugin(config)
    state = plugin._config_states[0]  # pyright: ignore[reportPrivateUsage]
    request = SimpleNamespace(
        app=SimpleNamespace(ctx=SimpleNamespace(db_pool=object())), ctx=SimpleNamespace(), headers={}, path="/nodb"
    )
    response = SimpleNamespace(status=200)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]
    ctx_values = vars(request.ctx)
    assert not any(isinstance(val, asyncio.Lock) for val in ctx_values.values())
    assert state.deferred_key not in ctx_values
    assert state.deferred_session_key not in ctx_values
    assert state.connection_manager_key not in ctx_values
    assert "sqlspec_read_routing_contexts" not in ctx_values

    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]
    assert checkouts == []
    assert vars(request.ctx) == {}


@pytest.mark.anyio
async def test_sanic_concurrent_get_connection_async_shares_lazy_lock(tmp_path: Path) -> None:
    """Concurrent get_connection_async calls lazily create one lock and check out one connection."""
    database = str(tmp_path / "concurrent.db")
    checkouts: list[int] = []

    class CountingConfig(AiosqliteConfig):
        def provide_connection(self, *args: Any, **kwargs: Any) -> Any:
            checkouts.append(1)
            return super().provide_connection(*args, **kwargs)

    config = CountingConfig(connection_config={"database": database})
    plugin = SQLSpecPlugin(config)
    app = SimpleNamespace(ctx=SimpleNamespace())
    request = SimpleNamespace(app=app, ctx=SimpleNamespace(), headers={}, path="/db")

    await plugin._before_server_start(app)  # pyright: ignore[reportPrivateUsage]
    try:
        await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]
        conn_a, conn_b = await asyncio.gather(
            plugin.get_connection_async(request), plugin.get_connection_async(request)
        )
        assert conn_a is conn_b
        assert checkouts == [1]
        await plugin._on_lifecycle_response(request=request, response=SimpleNamespace(status=200))  # pyright: ignore[reportPrivateUsage]
    finally:
        await plugin._after_server_stop(app)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(("status_code", "expected_rows"), [(200, [(200,)]), (500, [])])
def test_sanic_live_requests_preserve_commit_rollback_and_lazy_locks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status_code: int, expected_rows: list[tuple[int]]
) -> None:
    """Live Sanic requests skip DB objects on /nodb while preserving sync/async commit and rollback."""
    sanic_mod = pytest.importorskip("sanic")
    sanic_cls = sanic_mod.Sanic
    sanic_response = sanic_mod.response
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")

    database = str(tmp_path / "live.db")
    with sqlite3.connect(database) as setup:
        setup.execute("CREATE TABLE items (status INTEGER)")
        setup.commit()

    checkouts: list[int] = []

    class CountingSyncConfig(SqliteConfig):
        def provide_connection(self, *args: Any, **kwargs: Any) -> Any:
            checkouts.append(1)
            return super().provide_connection(*args, **kwargs)

    config = CountingSyncConfig(
        connection_config={"database": database}, extension_config={"sanic": {"commit_mode": "autocommit"}}
    )
    app = sanic_cls(f"SQLSpecLazySanic{uuid4().hex}")
    app.config.USE_UVLOOP = False
    plugin = SQLSpecPlugin(config, app)

    @app.get("/nodb")
    async def nodb(request: Any) -> Any:
        assert not any(isinstance(val, asyncio.Lock) for val in vars(request.ctx).values())
        return sanic_response.json({"ok": True})

    @app.post("/write")
    async def write(request: Any) -> Any:
        session = plugin.get_session(request)
        session.execute("INSERT INTO items VALUES (:status)", {"status": status_code})
        return sanic_response.json({"ok": True}, status=status_code)

    try:
        assert app.test_client.get("/nodb")[1].status == 200
        assert checkouts == []
        assert app.test_client.post("/write")[1].status == status_code
        assert checkouts == [1]
    finally:
        sanic_cls.unregister_app(app)

    with sqlite3.connect(database) as reader:
        assert reader.execute("SELECT status FROM items").fetchall() == expected_rows
