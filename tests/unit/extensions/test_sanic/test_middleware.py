"""Tests for Sanic extension request middleware."""

from contextlib import AbstractContextManager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("sanic")

from sanic import Sanic

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.sanic import SQLSpecPlugin, set_request_tenant
from sqlspec.extensions.sanic._utils import has_context_value
from sqlspec.utils.routing import RoutingContext
from sqlspec.utils.tenant import TenantContext, TenantContextPayload


async def _touch_connections(plugin: Any, request: Any) -> None:
    """Check out every request connection, as a handler's first database access does."""
    for state in plugin._config_states:
        if not state.disable_di:
            await plugin.get_connection_async(request, state.session_key)


async def test_request_middleware_acquires_pooled_connection() -> None:
    """Request middleware should expose pooled connections on request.ctx."""
    connection = _make_connection()
    pool = object()
    config = _make_config(connection=connection)
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=pool)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)

    assert request.ctx.db_connection is connection
    config.provide_connection.assert_called_once_with(pool)


async def test_manual_response_middleware_cleans_connection_without_transaction() -> None:
    """Manual mode should roll back uncommitted work and release connection state on lifecycle response."""
    connection = _make_connection()
    config = _make_config(connection=connection, commit_mode="manual")
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=object())
    response = SimpleNamespace(status=200)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    connection.commit.assert_not_awaited()
    connection.rollback.assert_awaited_once_with()
    assert not has_context_value(request.ctx, "db_connection")
    assert not has_context_value(request.ctx, "db_session_instance")


async def test_autocommit_response_commits_success_status() -> None:
    """Autocommit mode should commit 2xx responses on lifecycle response."""
    connection = _make_connection()
    config = _make_config(connection=connection, commit_mode="autocommit")
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=object())
    response = SimpleNamespace(status=201)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    connection.commit.assert_awaited_once_with()
    connection.rollback.assert_not_awaited()


async def test_autocommit_response_rolls_back_error_status() -> None:
    """Autocommit mode should rollback non-success responses on lifecycle response."""
    connection = _make_connection()
    config = _make_config(connection=connection, commit_mode="autocommit")
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=object())
    response = SimpleNamespace(status=500)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    connection.commit.assert_not_awaited()
    connection.rollback.assert_awaited_once_with()


async def test_autocommit_include_redirect_commits_redirect_status() -> None:
    """autocommit_include_redirect should commit 3xx responses on lifecycle response."""
    connection = _make_connection()
    config = _make_config(connection=connection, commit_mode="autocommit_include_redirect")
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=object())
    response = SimpleNamespace(status=302)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    connection.commit.assert_awaited_once_with()
    connection.rollback.assert_not_awaited()


async def test_non_pooled_response_closes_connection() -> None:
    """Non-pooled configs should create and close one connection per request."""
    connection = _make_connection()
    config = _make_config(connection=connection, supports_connection_pooling=False)
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=None)
    response = SimpleNamespace(status=200)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    config.create_connection.assert_awaited_once_with()
    connection.close.assert_awaited_once_with()
    assert not has_context_value(request.ctx, "db_connection")


async def test_request_middleware_wraps_sync_connection_manager() -> None:
    """Request middleware should support sync adapter connection managers."""
    connection = _make_connection()
    config = _make_config(connection=connection)
    manager = _SyncConnectionManager(connection)
    config.provide_connection = MagicMock(return_value=manager)
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = _make_request(pool=object())
    response = SimpleNamespace(status=200)

    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]

    await _touch_connections(plugin, request)
    await plugin._on_response(request, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=request, response=response)  # pyright: ignore[reportPrivateUsage]

    assert manager.entered == 1
    assert manager.exited == 1


def test_init_app_registers_request_middleware() -> None:
    """init_app should register request and response middleware when DI is enabled."""
    app = Sanic(f"SQLSpecMiddleware{uuid4().hex}")
    config = _make_config(connection=_make_connection())
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))

    plugin.init_app(app)

    assert len(app.request_middleware) == 1
    assert len(app.response_middleware) == 1


def test_disable_di_skips_request_middleware_registration() -> None:
    """disable_di with routing middleware disabled skips request management."""
    app = Sanic(f"SQLSpecMiddlewareDisabled{uuid4().hex}")
    config = _make_config(connection=_make_connection(), disable_di=True, enable_routing_middleware=False)
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))

    plugin.init_app(app)

    assert len(app.request_middleware) == 0
    assert len(app.response_middleware) == 0
    assert "server.init.before" in app.signal_router.name_index


def test_disable_di_with_routing_middleware_registers_request_middleware() -> None:
    """disable_di with enable_routing_middleware=True registers request routing middleware."""
    app = Sanic(f"SQLSpecRoutingMiddlewareEnabled{uuid4().hex}")
    config = _make_config(connection=_make_connection(), disable_di=True, enable_routing_middleware=True)
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))

    plugin.init_app(app)

    assert len(app.request_middleware) == 1
    assert len(app.response_middleware) == 1


def _make_connection() -> MagicMock:
    connection = MagicMock()
    connection.commit = AsyncMock()
    connection.rollback = AsyncMock()
    connection.close = AsyncMock()
    return connection


def _make_config(
    *,
    connection: MagicMock,
    commit_mode: str = "manual",
    supports_connection_pooling: bool = True,
    disable_di: bool = False,
    enable_routing_middleware: bool = True,
) -> MagicMock:
    config = MagicMock()
    config.supports_connection_pooling = supports_connection_pooling
    config.extension_config = {
        "sanic": {
            "commit_mode": commit_mode,
            "disable_di": disable_di,
            "enable_routing_middleware": enable_routing_middleware,
            "enable_correlation_middleware": False,
        }
    }
    config.provide_connection = MagicMock(return_value=_AsyncConnectionManager(connection))
    config.create_connection = AsyncMock(return_value=connection)
    config.statement_config = {}
    config.driver_features = {}
    config._prepare_driver.side_effect = lambda driver: driver
    return config


def _make_request(*, pool: object | None) -> SimpleNamespace:
    app_ctx = SimpleNamespace()
    if pool is not None:
        app_ctx.db_pool = pool
    return SimpleNamespace(
        app=SimpleNamespace(ctx=app_ctx),
        ctx=SimpleNamespace(
            db_session_instance=SimpleNamespace(
                observability=SimpleNamespace(is_idle=True),
                _close_open_streams=lambda error=False: None,
                _mark_closed=lambda: None,
            )
        ),
        headers={},
    )


class _AsyncConnectionManager:
    def __init__(self, connection: MagicMock) -> None:
        self.connection = connection
        self.entered = 0
        self.exited = 0

    async def __aenter__(self) -> MagicMock:
        self.entered += 1
        return self.connection

    async def __aexit__(self, *_: object) -> None:
        self.exited += 1


class _SyncConnectionManager(AbstractContextManager[MagicMock]):
    def __init__(self, connection: MagicMock) -> None:
        self.connection = connection
        self.entered = 0
        self.exited = 0

    def __enter__(self) -> MagicMock:
        self.entered += 1
        return self.connection

    def __exit__(self, *_: object) -> None:
        self.exited += 1


@pytest.mark.parametrize("failure", ["extractor", "acquire", "release", "complete"])
async def test_tenant_context_restores_after_sanic_failure(failure: str) -> None:
    from sqlspec.utils.tenant import TenantContext

    def extractor(request: object) -> str:
        if failure == "extractor":
            raise ValueError("auth")
        return "a"

    config = _make_config(connection=_make_connection())
    config.driver_features["tenant_strategy"] = object()
    config.extension_config["sanic"]["tenant_extractor"] = extractor
    if failure == "acquire":
        config.provide_connection.side_effect = ValueError("acquire")
    if failure == "release":
        config.provide_connection.return_value.__aexit__ = AsyncMock(side_effect=ValueError("release"))
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    plugin.init_app(Sanic("failure_" + uuid4().hex))
    request = _make_request(pool=object())
    with TenantContext.scope("outer"):
        await plugin._on_request(request)
        if failure in {"extractor", "acquire"}:
            with pytest.raises(ValueError):
                await plugin.get_connection_async(request)
            await plugin._on_lifecycle_response(request=request, response=SimpleNamespace(status=500))
        elif failure == "complete":
            await plugin.get_connection_async(request)
            await plugin._on_request_complete(request=request)
        else:
            await plugin.get_connection_async(request)
            with pytest.raises(ValueError):
                await plugin._on_lifecycle_response(request=request, response=SimpleNamespace(status=200))
        assert TenantContext.get_tenant_id() == "outer"


@pytest.mark.parametrize("status", [200, 500])
async def test_sanic_defers_tenant_connection_until_handler_sets_tenant(status: int) -> None:
    seen: list[TenantContextPayload | None] = []
    connection = _make_connection()
    config = _make_config(connection=connection, commit_mode="autocommit")
    config.driver_features["tenant_strategy"] = object()
    config.driver_type = lambda *, connection, statement_config, driver_features: SimpleNamespace(
        connection=connection,
        statement_config=statement_config,
        driver_features=driver_features,
        observability=SimpleNamespace(is_idle=True),
        commit=connection.commit,
        rollback=connection.rollback,
        _close_open_streams=lambda error=False: None,
        _mark_closed=lambda: None,
    )
    original = config.provide_connection

    def provide_connection(pool: object) -> object:
        seen.append(TenantContext.get())
        return original(pool)

    config.provide_connection = provide_connection
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    plugin.init_app(Sanic("deferred_" + uuid4().hex))

    untouched = _make_request(pool=object())
    response = SimpleNamespace(status=status)
    await plugin._on_request(untouched)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_response(untouched, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=untouched, response=response)  # pyright: ignore[reportPrivateUsage]
    assert seen == []
    connection.commit.assert_not_awaited()
    connection.rollback.assert_not_awaited()

    active = _make_request(pool=object())
    active.ctx = SimpleNamespace()
    await plugin._on_request(active)  # pyright: ignore[reportPrivateUsage]
    assert seen == []
    set_request_tenant(active, "acme", variables={"role": "editor"})
    session = await plugin.get_session_async(active)
    assert session.connection is connection
    assert seen == [TenantContextPayload("acme", {"role": "editor"})]
    await plugin._on_response(active, response)  # pyright: ignore[reportPrivateUsage]
    await plugin._on_lifecycle_response(request=active, response=response)  # pyright: ignore[reportPrivateUsage]
    if status == 200:
        connection.commit.assert_awaited_once_with()
        connection.rollback.assert_not_awaited()
    else:
        connection.commit.assert_not_awaited()
        connection.rollback.assert_awaited_once_with()


async def test_sanic_supports_independent_per_config_tenant_extractors_and_direct_configs() -> None:
    seen: dict[str, TenantContextPayload | None] = {}
    conn_a = _make_connection()
    conn_b = _make_connection()
    cfg_a = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={
            "sanic": {
                "session_key": "alpha_db",
                "connection_key": "alpha_conn",
                "pool_key": "alpha_pool",
                "tenant_extractor": lambda request: request.headers.get("x-alpha"),
            }
        },
    )
    cfg_b = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={
            "sanic": {
                "session_key": "beta_db",
                "connection_key": "beta_conn",
                "pool_key": "beta_pool",
                "tenant_extractor": lambda request: request.headers.get("x-beta"),
            }
        },
    )
    cfg_a.driver_features["tenant_strategy"] = object()  # type: ignore[typeddict-unknown-key]
    cfg_b.driver_features["tenant_strategy"] = object()  # type: ignore[typeddict-unknown-key]

    def provide_a(_pool: object) -> object:
        seen["a"] = TenantContext.get()
        return _AsyncConnectionManager(conn_a)

    def provide_b(_pool: object) -> object:
        seen["b"] = TenantContext.get()
        return _AsyncConnectionManager(conn_b)

    cfg_a.provide_connection = provide_a  # type: ignore[method-assign]
    cfg_b.provide_connection = provide_b  # type: ignore[method-assign]

    single = SQLSpecPlugin(cfg_a)
    assert single.config == [cfg_a]
    assert single.get_config() is cfg_a

    plugin = SQLSpecPlugin([cfg_a, cfg_b])
    assert plugin.get_config("alpha_db") is cfg_a
    assert plugin.get_config("beta_db") is cfg_b
    with pytest.raises(KeyError):
        plugin.get_config()

    request = SimpleNamespace(
        app=SimpleNamespace(ctx=SimpleNamespace(alpha_pool=object(), beta_pool=object())),
        ctx=SimpleNamespace(),
        headers={"x-alpha": "org-a"},
    )
    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]
    assert seen == {}
    await plugin.get_connection_async(request, "alpha_db")
    assert seen == {"a": TenantContextPayload("org-a")}
    set_request_tenant(request, "org-b", key="beta_db")
    resolved_conn = await plugin.get_connection_async(request, "beta_db")
    assert resolved_conn is conn_b
    assert seen["b"] == TenantContextPayload("org-b")
    await plugin._on_response(request, SimpleNamespace(status=200))  # pyright: ignore[reportPrivateUsage]


async def test_sanic_rejects_non_callable_tenant_extractor() -> None:
    config = _make_config(connection=_make_connection())
    config.driver_features["tenant_strategy"] = object()
    config.extension_config["sanic"]["tenant_extractor"] = "untrusted"
    with pytest.raises(ImproperConfigurationError, match="must be callable"):
        SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))


async def test_sanic_sync_get_connection_raises_when_tenant_connection_is_deferred() -> None:
    config = _make_config(connection=_make_connection())
    config.driver_features["tenant_strategy"] = object()
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": config}))
    request = SimpleNamespace(
        app=SimpleNamespace(ctx=SimpleNamespace(db_pool=object())), ctx=SimpleNamespace(), headers={}
    )
    await plugin._on_request(request)  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(ImproperConfigurationError, match="get_connection_async"):
        plugin.get_connection(request)
    await plugin._on_response(request, SimpleNamespace(status=401))  # pyright: ignore[reportPrivateUsage]


def test_sanic_request_connection_is_checked_out_on_first_access_only(tmp_path: Any) -> None:
    import sqlite3

    from sanic import response

    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    database = str(tmp_path / "lazy.db")
    setup = sqlite3.connect(database)
    setup.execute("CREATE TABLE items (status INTEGER)")
    setup.commit()
    setup.close()
    checkouts: list[int] = []

    class CountingConfig(AiosqliteConfig):
        def provide_connection(self, *args: Any, **kwargs: Any) -> Any:
            checkouts.append(1)
            return super().provide_connection(*args, **kwargs)

    config = CountingConfig(
        connection_config={"database": database}, extension_config={"sanic": {"commit_mode": "autocommit"}}
    )
    app = Sanic(f"SQLSpecLazy{uuid4().hex}")
    app.config.USE_UVLOOP = False
    plugin = SQLSpecPlugin(config, app)

    async def nodb(request: Any) -> Any:
        return response.json({"ok": True})

    async def write(request: Any, status: int) -> Any:
        session = await plugin.get_session_async(request)
        await session.begin()
        await session.execute("INSERT INTO items VALUES (:status)", {"status": status})
        assert await plugin.get_session_async(request) is session
        assert await plugin.get_connection_async(request) is session.connection
        return response.json({"ok": True}, status=status)

    app.add_route(nodb, "/nodb")
    app.add_route(write, "/write/<status:int>")
    try:
        assert app.test_client.get("/nodb")[1].status == 200
        assert checkouts == []
        assert app.test_client.get("/write/201")[1].status == 201
        assert checkouts == [1]
        assert app.test_client.get("/write/500")[1].status == 500
        assert checkouts == [1, 1]
    finally:
        Sanic.unregister_app(app)
    reader = sqlite3.connect(database)
    try:
        assert reader.execute("SELECT status FROM items").fetchall() == [(201,)]
    finally:
        reader.close()


@pytest.mark.parametrize(
    ("commit_mode", "status_code", "explicit_commit", "extra_commit", "expect_persisted"),
    [
        (None, 200, False, None, True),
        (None, 303, False, None, False),
        ("autocommit_include_redirect", 302, False, None, True),
        ("autocommit_include_redirect", 303, False, None, True),
        ("autocommit_include_redirect", 400, False, None, False),
        ("manual", 200, False, {200}, False),
        ("manual", 200, True, None, True),
    ],
)
async def test_sanic_commit_mode_redirect_and_manual_rollback_behavior(
    tmp_path: Any,
    commit_mode: str | None,
    status_code: int,
    explicit_commit: bool,
    extra_commit: "set[int] | None",
    expect_persisted: bool,
) -> None:
    """Verify Sanic default autocommit, Inertia 302/303 redirect commit, and manual rollback."""
    import sqlite3

    from sanic import response

    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    database = str(tmp_path / "sanic_modes.db")
    conn = sqlite3.connect(database)
    conn.execute("CREATE TABLE items (value TEXT)")
    conn.commit()
    conn.close()

    sanic_cfg: dict[str, Any] = {}
    if commit_mode is not None:
        sanic_cfg["commit_mode"] = commit_mode
    if extra_commit is not None:
        sanic_cfg["extra_commit_statuses"] = extra_commit

    config = AiosqliteConfig(
        connection_config={"database": database}, extension_config={"sanic": sanic_cfg} if sanic_cfg else {}
    )
    app = Sanic(f"SQLSpecModes_{uuid4().hex}")
    app.config.USE_UVLOOP = False
    plugin = SQLSpecPlugin(config, app)

    @app.post("/write")
    async def write_route(request: Any) -> Any:
        session = await plugin.get_session_async(request)
        await session.execute("INSERT INTO items VALUES (:val)", {"val": "written"})
        if explicit_commit:
            await session.commit()
        return response.json({"status": status_code}, status=status_code)

    try:
        _, resp = await app.asgi_client.post("/write")
        assert resp.status == status_code
    finally:
        Sanic.unregister_app(app)

    reader = sqlite3.connect(database)
    try:
        rows = reader.execute("SELECT value FROM items").fetchall()
    finally:
        reader.close()
    assert rows == ([("written",)] if expect_persisted else [])


async def test_disable_di_with_routing_middleware_binds_routing_context_in_handler() -> None:
    """disable_di with active routing middleware binds RoutingContext inside live handlers."""
    from sanic import response

    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        replicas=[{"database": ":memory:"}],
        bind_key="orders",
        extension_config={
            "sanic": {"disable_di": True, "enable_routing_middleware": True, "default_routing_mode": "primary"}
        },
    )
    app = Sanic(f"SQLSpecDisableDiRouting_{uuid4().hex}")
    app.config.USE_UVLOOP = False
    SQLSpecPlugin(config, app)

    @app.get("/routing-state")
    async def routing_state(_request: Any) -> Any:
        payload = RoutingContext.current()
        entry = RoutingContext.get_entry("orders")
        return response.json({"has_scope": payload is not None, "mode": entry.mode if entry is not None else None})

    try:
        _, resp = await app.asgi_client.get("/routing-state")
        assert resp.status == 200
        assert resp.json == {"has_scope": True, "mode": "primary"}
    finally:
        Sanic.unregister_app(app)
    assert RoutingContext.current() is None


async def test_sanic_release_request_connection_exits_manager_when_stream_close_raises() -> None:
    """_release_request_connection always exits connection_manager even when _close_open_streams raises."""
    from types import SimpleNamespace

    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    plugin = SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))
    state = plugin._config_states[0]
    exited = False
    session_marked_closed = False

    class _Manager:
        async def __aenter__(self) -> Any:
            return object()

        async def __aexit__(self, *_exc: Any) -> bool:
            nonlocal exited
            exited = True
            return False

    async def _fail_streams(*, error: bool = False) -> None:
        _ = error
        msg = "stream close failure"
        raise RuntimeError(msg)

    def _mark_closed() -> None:
        nonlocal session_marked_closed
        session_marked_closed = True

    session = SimpleNamespace(
        observability=SimpleNamespace(is_idle=True), _close_open_streams=_fail_streams, _mark_closed=_mark_closed
    )
    ctx = SimpleNamespace()
    setattr(ctx, state.connection_key, object())
    setattr(ctx, state.session_instance_key, session)
    setattr(ctx, state.connection_manager_key, _Manager())
    request = SimpleNamespace(ctx=ctx)

    with pytest.raises(RuntimeError, match="stream close failure"):
        await plugin._release_request_connection(request, state)

    assert session_marked_closed is True
    assert exited is True


async def test_sanic_before_server_start_unwinds_opened_pools_on_failure() -> None:
    """_before_server_start closes already-opened pools if a later config fails startup."""
    from types import SimpleNamespace

    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    events: list[str] = []

    class _FirstConfig(AiosqliteConfig):
        async def create_pool(self) -> Any:
            events.append("open-1")
            return object()

        async def close_pool(self) -> None:
            events.append("close-1")

    class _SecondConfig(AiosqliteConfig):
        async def create_pool(self) -> Any:
            events.append("open-2")
            msg = "second pool failed"
            raise RuntimeError(msg)

    first = _FirstConfig(
        bind_key="first",
        connection_config={"database": ":memory:"},
        extension_config={"sanic": {"session_key": "s1", "connection_key": "c1", "pool_key": "p1"}},
    )
    second = _SecondConfig(
        bind_key="second",
        connection_config={"database": ":memory:"},
        extension_config={"sanic": {"session_key": "s2", "connection_key": "c2", "pool_key": "p2"}},
    )
    plugin = SQLSpecPlugin([first, second])
    app = SimpleNamespace(ctx=SimpleNamespace())

    with pytest.raises(RuntimeError, match="second pool failed"):
        await plugin._before_server_start(app)

    assert events == ["open-1", "open-2", "close-1"]
    assert not hasattr(app.ctx, "p1")


async def test_sanic_finalize_request_rolls_back_remaining_configs_after_commit_failure() -> None:
    """When one config's commit fails in Sanic _finalize_request, all remaining configs roll back."""
    from types import SimpleNamespace

    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    events: list[str] = []

    class _Conn:
        def __init__(self, name: str, *, fail_commit: bool = False) -> None:
            self._name = name
            self._fail_commit = fail_commit

        async def commit(self) -> None:
            events.append(f"commit:{self._name}")
            if self._fail_commit:
                msg = f"commit failed:{self._name}"
                raise RuntimeError(msg)

        async def rollback(self) -> None:
            events.append(f"rollback:{self._name}")

        async def close(self) -> None:
            events.append(f"close:{self._name}")

    first = AiosqliteConfig(
        bind_key="first",
        connection_config={"database": ":memory:"},
        extension_config={"sanic": {"session_key": "s1", "connection_key": "c1", "pool_key": "p1"}},
    )
    second = AiosqliteConfig(
        bind_key="second",
        connection_config={"database": ":memory:"},
        extension_config={"sanic": {"session_key": "s2", "connection_key": "c2", "pool_key": "p2"}},
    )
    plugin = SQLSpecPlugin([first, second])
    ctx = SimpleNamespace(c1=_Conn("first"), c2=_Conn("second", fail_commit=True))
    request = SimpleNamespace(ctx=ctx)
    response = SimpleNamespace(status=200)

    with pytest.raises(RuntimeError, match="commit failed:second"):
        await plugin._finalize_request(request, response)

    assert events == ["commit:second", "rollback:second", "close:second", "rollback:first", "close:first"]
