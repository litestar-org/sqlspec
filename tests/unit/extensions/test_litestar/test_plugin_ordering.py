# pyright: reportArgumentType=false, reportAttributeAccessIssue=false, reportFunctionMemberAccess=false, reportReturnType=false
"""Regression tests for SQLSpecPlugin's interaction with downstream plugins.

Litestar walks ``app_config.plugins`` with a generator expression that captures
the list reference once. Plugins are allowed to register follow-on plugins by
mutating that list in place (``.append`` / ``.extend``). If any plugin rebinds
``app_config.plugins`` to a brand-new list, Litestar's iterator continues
walking the old list and any plugin appended afterwards is silently dropped.

These tests pin SQLSpecPlugin to the in-place mutation contract.
"""

import logging
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from litestar import Litestar
from litestar.config.app import AppConfig
from litestar.constants import HTTP_RESPONSE_START
from litestar.middleware import ASGIMiddleware, DefineMiddleware
from litestar.middleware.session.server_side import ServerSideSessionConfig
from litestar.plugins import InitPlugin
from litestar.stores.memory import MemoryStore
from litestar.stores.registry import StoreRegistry
from litestar.testing import TestClient

from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.base import SQLSpec
from sqlspec.core import StatementConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar._compat import HAS_V3_DI, get_registered_store
from sqlspec.extensions.litestar._utils import get_sqlspec_scope_state, set_sqlspec_scope_state
from sqlspec.extensions.litestar.handlers import autocommit_handler_maker, build_db_session
from sqlspec.extensions.litestar.plugin import (
    ConnectionCleanupMiddleware,
    CorrelationMiddleware,
    SQLCommenterMiddleware,
    SQLSpecPlugin,
    SQLSpecTenantRequestMiddleware,
    _ConnectionCleanupTarget,
)
from sqlspec.observability import ObservabilityConfig

if TYPE_CHECKING:
    from sqlspec.config import LifecycleConfig


def _build_sqlspec_plugin() -> SQLSpecPlugin:
    sqlspec = SQLSpec()
    sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    return SQLSpecPlugin(sqlspec=sqlspec)


class _FollowOnPlugin(InitPlugin):
    """Marker plugin that records when its ``on_app_init`` fires."""

    def __init__(self, fired: list[str], name: str) -> None:
        self._fired = fired
        self._name = name

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        self._fired.append(self._name)
        return app_config


class _AppendsFollowOnPlugin(InitPlugin):
    """Plugin that registers a follow-on plugin during its own ``on_app_init``.

    Mirrors the ``litestar-vite`` ``VitePlugin`` -> ``InertiaPlugin`` pattern
    that originally surfaced this bug.
    """

    def __init__(self, follow_on: InitPlugin) -> None:
        self._follow_on = follow_on

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config.plugins.append(self._follow_on)
        return app_config


def test_on_app_init_preserves_plugins_list_identity() -> None:
    """``app_config.plugins`` must be the same list object after ``on_app_init``.

    Rebinding to a new list breaks Litestar's mid-iteration plugin discovery —
    the iterator captured the old list reference and silently skips anything
    a later plugin appends to ``app_config.plugins``.
    """
    plugin = _build_sqlspec_plugin()
    app_config = AppConfig()
    original_plugins = app_config.plugins
    plugin.on_app_init(app_config)
    assert app_config.plugins is original_plugins, (
        "SQLSpecPlugin.on_app_init rebound app_config.plugins to a new list; this breaks downstream plugins that append to it during init."
    )


def test_follow_on_plugin_fires_when_sqlspec_registered_first() -> None:
    """[SQLSpec, Appender] order: appended follow-on plugin must still init."""
    fired: list[str] = []
    follow_on = _FollowOnPlugin(fired, "follow_on")
    appender = _AppendsFollowOnPlugin(follow_on)
    Litestar(plugins=[_build_sqlspec_plugin(), appender])
    assert "follow_on" in fired, (
        "Plugin appended to app_config.plugins during init was never called. SQLSpecPlugin must mutate app_config.plugins in place, not rebind it."
    )


def test_follow_on_plugin_fires_when_sqlspec_registered_second() -> None:
    """[Appender, SQLSpec] order: control case — must also fire."""
    fired: list[str] = []
    follow_on = _FollowOnPlugin(fired, "follow_on")
    appender = _AppendsFollowOnPlugin(follow_on)
    Litestar(plugins=[appender, _build_sqlspec_plugin()])
    assert "follow_on" in fired


class _ExistingMiddleware:
    def __init__(self, app: Any, **_: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        await self.app(scope, receive, send)


def _build_plugin(*, correlation: bool = False, sqlcommenter: bool = False, **litestar_settings: Any) -> SQLSpecPlugin:
    sqlspec = SQLSpec()
    sqlspec.add_config(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            statement_config=StatementConfig(enable_sqlcommenter=sqlcommenter),
            extension_config={
                "litestar": {
                    "enable_correlation_middleware": correlation,
                    "enable_sqlcommenter_middleware": sqlcommenter,
                    **litestar_settings,
                }
            },
        )
    )
    return SQLSpecPlugin(sqlspec=sqlspec)


def _middleware_types(app_config: AppConfig) -> list[type[object]]:
    result: list[type[object]] = []
    for middleware in app_config.middleware or []:
        if isinstance(middleware, DefineMiddleware):
            result.append(cast("type[object]", middleware.middleware))
        elif isinstance(middleware, ASGIMiddleware):
            result.append(type(middleware))
        else:
            result.append(cast("type[object]", middleware))
    return result


def test_on_app_init_middleware_on_app_init_installs_both_middlewares_when_enabled() -> None:
    app_config = AppConfig()
    _build_plugin(correlation=True, sqlcommenter=True).on_app_init(app_config)
    assert _middleware_types(app_config) == [CorrelationMiddleware, SQLCommenterMiddleware, ConnectionCleanupMiddleware]


def test_on_app_init_middleware_on_app_init_installs_only_correlation_middleware() -> None:
    app_config = AppConfig()
    _build_plugin(correlation=True, sqlcommenter=False).on_app_init(app_config)
    assert _middleware_types(app_config) == [CorrelationMiddleware, ConnectionCleanupMiddleware]


def test_on_app_init_middleware_on_app_init_installs_only_sqlcommenter_middleware() -> None:
    app_config = AppConfig()
    _build_plugin(correlation=False, sqlcommenter=True).on_app_init(app_config)
    assert _middleware_types(app_config) == [SQLCommenterMiddleware, ConnectionCleanupMiddleware]


def test_on_app_init_middleware_on_app_init_installs_no_observability_middlewares_when_disabled() -> None:
    app_config = AppConfig()
    _build_plugin(correlation=False, sqlcommenter=False).on_app_init(app_config)
    assert _middleware_types(app_config) == [ConnectionCleanupMiddleware]


def test_on_app_init_middleware_on_app_init_preserves_existing_middlewares() -> None:
    existing = DefineMiddleware(_ExistingMiddleware)
    app_config = AppConfig(middleware=[existing])
    _build_plugin(correlation=True, sqlcommenter=True).on_app_init(app_config)
    assert _middleware_types(app_config)[:3] == [
        CorrelationMiddleware,
        SQLCommenterMiddleware,
        ConnectionCleanupMiddleware,
    ]
    assert app_config.middleware[-1] is existing


def test_existing_correlation_middleware_not_duplicated() -> None:
    existing = CorrelationMiddleware(headers=("x-app-request-id",))
    app_config = AppConfig(middleware=[DefineMiddleware(_ExistingMiddleware), existing])
    _build_plugin(correlation=True, sqlcommenter=True).on_app_init(app_config)
    assert _middleware_types(app_config) == [
        SQLCommenterMiddleware,
        ConnectionCleanupMiddleware,
        _ExistingMiddleware,
        CorrelationMiddleware,
    ]
    last_middleware = app_config.middleware[-1]
    assert last_middleware is existing
    assert isinstance(last_middleware, CorrelationMiddleware)
    assert last_middleware.headers == ("x-app-request-id",)


def test_repeated_on_app_init_keeps_single_correlation_middleware() -> None:
    app_config = AppConfig()
    plugin = _build_plugin(correlation=True)
    plugin.on_app_init(app_config)
    plugin.on_app_init(app_config)
    assert _middleware_types(app_config) == [CorrelationMiddleware, ConnectionCleanupMiddleware]


def test_separate_sqlspec_plugins_with_colliding_keys_raise_on_app_init() -> None:
    """Separate SQLSpecPlugin instances sharing default dependency keys fail loudly during on_app_init."""
    app_config = AppConfig()
    _build_plugin(correlation=True).on_app_init(app_config)
    with pytest.raises(ImproperConfigurationError, match="collides with another SQLSpecPlugin"):
        _build_plugin(correlation=True).on_app_init(app_config)


def test_second_sqlspec_plugin_merges_cleanup_without_mutating_first_and_deduplicates_sqlcommenter() -> None:
    """Multiple SQLSpecPlugin instances replace ConnectionCleanupMiddleware with a fresh instance and deduplicate SQLCommenterMiddleware."""
    app_config = AppConfig()
    plugin_one = _build_plugin(
        correlation=True, sqlcommenter=True, session_key="db_one", connection_key="conn_one", pool_key="pool_one"
    )
    plugin_two = _build_plugin(
        correlation=True, sqlcommenter=True, session_key="db_two", connection_key="conn_two", pool_key="pool_two"
    )

    plugin_one.on_app_init(app_config)
    first_cleanup = next(m for m in app_config.middleware if isinstance(m, ConnectionCleanupMiddleware))
    first_targets = first_cleanup.targets

    plugin_two.on_app_init(app_config)
    second_cleanup = next(m for m in app_config.middleware if isinstance(m, ConnectionCleanupMiddleware))

    assert _middleware_types(app_config) == [CorrelationMiddleware, SQLCommenterMiddleware, ConnectionCleanupMiddleware]
    assert second_cleanup is not first_cleanup
    assert first_cleanup.targets == first_targets
    assert {t.connection_key for t in second_cleanup.targets} >= {"conn_one", "conn_two"}


def test_connection_cleanup_middleware_declares_compression_constraint_on_v3() -> None:
    """ConnectionCleanupMiddleware orders before CompressionMiddleware when Litestar 3 constraints exist."""
    from sqlspec.extensions.litestar._compat import HAS_MIDDLEWARE_CONSTRAINTS

    constraints = ConnectionCleanupMiddleware.constraints
    if not HAS_MIDDLEWARE_CONSTRAINTS:
        assert constraints is None
        return
    assert constraints is not None
    before_targets = getattr(constraints, "before", ())
    assert any("CompressionMiddleware" in str(target) for target in before_targets)


def test_reversed_cleanup_and_tenant_middleware_raises_on_app_init() -> None:
    """SQLSpecPlugin validates that ConnectionCleanupMiddleware precedes SQLSpecTenantRequestMiddleware."""
    tenant_mw = SQLSpecTenantRequestMiddleware(targets=())
    cleanup_mw = ConnectionCleanupMiddleware(targets=())
    app_config = AppConfig(middleware=[tenant_mw, cleanup_mw])
    with pytest.raises(ImproperConfigurationError, match="ConnectionCleanupMiddleware must precede"):
        _build_plugin(correlation=False, sqlcommenter=False).on_app_init(app_config)


class _PrependSessionMiddlewarePlugin(InitPlugin):
    """Plugin that prepends SessionMiddleware ahead of already-registered SQLSpec middleware."""

    def __init__(self, session_config: ServerSideSessionConfig) -> None:
        self._session_config = session_config

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config.middleware = [self._session_config.middleware, *(app_config.middleware or [])]
        return app_config


class _RegisterSessionStoreOnStartupPlugin(InitPlugin):
    """Plugin that registers a session store via an appended ``on_startup`` hook."""

    def __init__(self, store_name: str, store: Any) -> None:
        self._store_name = store_name
        self._store = store

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        def _register_store(app: Litestar) -> None:
            app.stores.register(self._store_name, self._store)

        app_config.on_startup.append(_register_store)
        return app_config


class _ContainsOnlyRegistry:
    """Minimal store registry exposing ``__contains__`` and ``get`` without ``_stores``."""

    def __init__(self, entries: dict[str, Any]) -> None:
        self._entries = entries
        self.get_calls: list[str] = []

    def __contains__(self, name: str) -> bool:
        return name in self._entries

    def get(self, name: str) -> Any:
        self.get_calls.append(name)
        return self._entries[name]


def test_startup_warns_when_sqlspec_session_middleware_precedes_cleanup(caplog: pytest.LogCaptureFixture) -> None:
    """Startup check logs a warning when SessionMiddleware backed by BaseSQLSpecStore runs outside ConnectionCleanupMiddleware."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    store = AiosqliteStore(config)
    session_config = ServerSideSessionConfig(store="sessions")
    app_kwargs: dict[str, Any] = {} if HAS_V3_DI else {"logging_config": None}
    app = Litestar(
        route_handlers=[],
        plugins=[SQLSpecPlugin(config), _PrependSessionMiddlewarePlugin(session_config)],
        stores={"sessions": store},
        **app_kwargs,
    )
    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        with TestClient(app):
            pass
    warning_stages = [
        getattr(record, "extra_fields", {}).get("stage")
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert "middleware_order_warning" in warning_stages


def test_startup_warns_when_user_on_startup_registers_sqlspec_session_store(caplog: pytest.LogCaptureFixture) -> None:
    """Startup check still warns when user ``on_startup`` registers a BaseSQLSpecStore before SQLSpecPlugin's hook."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    store = AiosqliteStore(config)
    session_config = ServerSideSessionConfig(store="sessions")
    factory_calls: list[str] = []

    def _spy_factory(name: str) -> MemoryStore:
        factory_calls.append(name)
        return MemoryStore()

    app_kwargs: dict[str, Any] = {} if HAS_V3_DI else {"logging_config": None}
    app = Litestar(
        route_handlers=[],
        on_startup=[lambda app: app.stores.register("sessions", store)],
        plugins=[SQLSpecPlugin(config), _PrependSessionMiddlewarePlugin(session_config)],
        stores=StoreRegistry(default_factory=_spy_factory),
        **app_kwargs,
    )
    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        with TestClient(app):
            pass
    warning_stages = [
        getattr(record, "extra_fields", {}).get("stage")
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert "middleware_order_warning" in warning_stages
    assert factory_calls == []


def test_startup_does_not_mutate_unregistered_session_store_or_block_later_register(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Startup validation skips unregistered stores so downstream plugins can call ``app.stores.register`` without ValueError."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    store = AiosqliteStore(config)
    session_config = ServerSideSessionConfig(store="sessions")
    factory_calls: list[str] = []

    def _spy_factory(name: str) -> MemoryStore:
        factory_calls.append(name)
        return MemoryStore()

    app_kwargs: dict[str, Any] = {} if HAS_V3_DI else {"logging_config": None}
    app = Litestar(
        route_handlers=[],
        plugins=[
            SQLSpecPlugin(config),
            _PrependSessionMiddlewarePlugin(session_config),
            _RegisterSessionStoreOnStartupPlugin("sessions", store),
        ],
        stores=StoreRegistry(default_factory=_spy_factory),
        **app_kwargs,
    )
    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        with TestClient(app):
            pass
    warning_stages = [
        getattr(record, "extra_fields", {}).get("stage")
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert factory_calls == []
    assert app.stores._stores["sessions"] is store
    assert "middleware_order_warning" not in warning_stages


def test_startup_skips_unregistered_session_store_without_invoking_default_factory(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Startup validation does not eagerly materialize ``default_factory`` when the session store is absent."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    session_config = ServerSideSessionConfig(store="sessions")
    factory_calls: list[str] = []

    def _spy_factory(name: str) -> MemoryStore:
        factory_calls.append(name)
        return MemoryStore()

    app_kwargs: dict[str, Any] = {} if HAS_V3_DI else {"logging_config": None}
    app = Litestar(
        route_handlers=[],
        plugins=[SQLSpecPlugin(config), _PrependSessionMiddlewarePlugin(session_config)],
        stores=StoreRegistry(default_factory=_spy_factory),
        **app_kwargs,
    )
    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        with TestClient(app):
            pass
    warning_stages = [
        getattr(record, "extra_fields", {}).get("stage")
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert factory_calls == []
    assert "sessions" not in app.stores._stores
    assert "middleware_order_warning" not in warning_stages


@pytest.mark.parametrize(
    ("stores_kind", "key", "expect_found"),
    [
        ("registry_present", "sessions", True),
        ("registry_missing", "sessions", False),
        ("dict_present", "sessions", True),
        ("dict_missing", "sessions", False),
        ("contains_present", "sessions", True),
        ("contains_missing", "sessions", False),
        ("none", "sessions", False),
        ("opaque", "sessions", False),
    ],
)
def test_get_registered_store_is_read_only(stores_kind: str, key: str, expect_found: bool) -> None:
    """``get_registered_store`` resolves registered stores without mutating registries or calling factories."""
    sentinel = MemoryStore()
    factory_calls: list[str] = []

    def _spy_factory(name: str) -> MemoryStore:
        factory_calls.append(name)
        return MemoryStore()

    stores: Any
    if stores_kind == "registry_present":
        stores = StoreRegistry(stores={"sessions": sentinel}, default_factory=_spy_factory)
    elif stores_kind == "registry_missing":
        stores = StoreRegistry(default_factory=_spy_factory)
    elif stores_kind == "dict_present":
        stores = {"sessions": sentinel}
    elif stores_kind == "dict_missing":
        stores = {}
    elif stores_kind == "contains_present":
        stores = _ContainsOnlyRegistry({"sessions": sentinel})
    elif stores_kind == "contains_missing":
        stores = _ContainsOnlyRegistry({})
    elif stores_kind == "none":
        stores = None
    else:
        stores = object()

    result = get_registered_store(SimpleNamespace(stores=stores), key)
    assert result is (sentinel if expect_found else None)
    assert factory_calls == []
    if isinstance(stores, StoreRegistry):
        assert ("sessions" in stores._stores) is expect_found
    if isinstance(stores, _ContainsOnlyRegistry):
        assert stores.get_calls == (["sessions"] if expect_found else [])


def test_startup_no_warning_when_cleanup_wraps_sqlspec_session_middleware(caplog: pytest.LogCaptureFixture) -> None:
    """No startup warning is emitted when ConnectionCleanupMiddleware wraps SessionMiddleware."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    store = AiosqliteStore(config)
    session_config = ServerSideSessionConfig(store="sessions")
    app_kwargs: dict[str, Any] = {} if HAS_V3_DI else {"logging_config": None}
    app = Litestar(
        route_handlers=[],
        middleware=[session_config.middleware],
        plugins=[SQLSpecPlugin(config)],
        stores={"sessions": store},
        **app_kwargs,
    )
    with caplog.at_level(logging.WARNING, logger="sqlspec.extensions.litestar"):
        with TestClient(app):
            pass
    warning_stages = [
        getattr(record, "extra_fields", {}).get("stage")
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert "middleware_order_warning" not in warning_stages


class _SubclassedCorrelationMiddleware(CorrelationMiddleware):
    pass


@pytest.mark.parametrize(
    "existing",
    [_SubclassedCorrelationMiddleware(headers=("x-app-request-id",)), _SubclassedCorrelationMiddleware],
    ids=["instance", "bare_class"],
)
def test_existing_correlation_middleware_subclass_not_duplicated(existing: Any) -> None:
    app_config = AppConfig(middleware=[existing])
    _build_plugin(correlation=True).on_app_init(app_config)
    assert len(app_config.middleware) == 2
    assert app_config.middleware[-1] is existing


@pytest.mark.parametrize(
    "litestar_settings",
    [{"correlation_header": "x-custom-id"}, {"correlation_headers": ["x-tenant-trace"]}, {"auto_trace_headers": False}],
    ids=["correlation_header", "correlation_headers", "auto_trace_headers"],
)
def test_skipped_correlation_middleware_warns_about_unapplied_header_settings(
    litestar_settings: "dict[str, Any]", caplog: pytest.LogCaptureFixture
) -> None:
    app_config = AppConfig(middleware=[CorrelationMiddleware(headers=("x-app-request-id",))])
    plugin = _build_plugin(correlation=True, **litestar_settings)
    with caplog.at_level(logging.DEBUG, logger="sqlspec.extensions.litestar"):
        plugin.on_app_init(app_config)
    assert _correlation_skip_levels(caplog) == [logging.WARNING]


@pytest.mark.parametrize(
    ("existing", "litestar_settings"),
    [
        (CorrelationMiddleware(headers=("x-app-request-id",)), {}),
        (
            _SubclassedCorrelationMiddleware(headers=("x-custom-id", "x-tenant-trace")),
            {
                "correlation_header": "x-custom-id",
                "correlation_headers": ["x-tenant-trace"],
                "auto_trace_headers": False,
            },
        ),
    ],
    ids=["default_headers", "matching_headers"],
)
def test_skipped_correlation_middleware_does_not_warn(
    existing: CorrelationMiddleware, litestar_settings: "dict[str, Any]", caplog: pytest.LogCaptureFixture
) -> None:
    app_config = AppConfig(middleware=[existing])
    plugin = _build_plugin(correlation=True, **litestar_settings)
    with caplog.at_level(logging.DEBUG, logger="sqlspec.extensions.litestar"):
        plugin.on_app_init(app_config)
    assert _correlation_skip_levels(caplog) == [logging.DEBUG]
    assert not [record for record in caplog.records if record.levelno >= logging.WARNING]


def _correlation_skip_levels(caplog: pytest.LogCaptureFixture) -> "list[int]":
    return [
        record.levelno
        for record in caplog.records
        if getattr(record, "extra_fields", {}).get("stage") == "correlation_middleware_skipped"
    ]


@pytest.mark.parametrize(
    ("scenario", "expected_op"),
    [("completed_stream", "commit"), ("raised_exception", "rollback"), ("incomplete_stream", "rollback")],
)
async def test_connection_cleanup_middleware_owns_deferred_streaming_sessions(scenario: str, expected_op: str) -> None:
    """ConnectionCleanupMiddleware commits completed deferred streams, rolls back failed or incomplete ones, emits session end, and detaches."""
    ended: list[Any] = []
    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/db"},
        observability_config=ObservabilityConfig(
            lifecycle=cast("LifecycleConfig", {"on_session_end": [lambda ctx: ended.append(ctx["session"])]})
        ),
    )
    conn = AsyncMock()
    conn.is_in_transaction = MagicMock(return_value=True)
    tx = AsyncMock()
    exited: list[tuple[Any, ...]] = []

    class _StreamCM:
        async def __aenter__(self) -> Any:
            return conn

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
            exited.append((exc_type, exc_val, exc_tb))
            return False

    session = build_db_session(config, conn, "autocommit")

    before_send = autocommit_handler_maker("db_connection", session_scope_key="db_session_instance")
    target = _ConnectionCleanupTarget(
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )

    async def app(scope: Any, _receive: Any, send: Any) -> None:
        set_sqlspec_scope_state(scope, "db_connection", conn)
        set_sqlspec_scope_state(scope, "db_connection_ctx", _StreamCM())
        set_sqlspec_scope_state(scope, "db_session_instance", session)

        start_msg: Any = {"type": HTTP_RESPONSE_START, "status": 200, "headers": []}
        await send(start_msg)
        await before_send(start_msg, scope)
        session._transaction = tx

        chunk_msg: Any = {"type": "http.response.body", "body": b"chunk-1", "more_body": True}
        await send(chunk_msg)
        await before_send(chunk_msg, scope)
        assert get_sqlspec_scope_state(scope, "db_connection_stream_deferred") is True
        assert session.connection is conn

        if scenario == "raised_exception":
            raise RuntimeError("mid-stream crash")
        if scenario == "completed_stream":
            end_msg: Any = {"type": "http.response.body", "body": b"", "more_body": False}
            await send(end_msg)
            await before_send(end_msg, scope)
            assert session.connection is conn

    middleware = ConnectionCleanupMiddleware(targets=(target,))
    scope: Any = {"type": "http", "state": {}}
    if scenario == "raised_exception":
        with pytest.raises(RuntimeError, match="mid-stream crash"):
            await middleware(app)(scope, AsyncMock(), AsyncMock())
    else:
        await middleware(app)(scope, AsyncMock(), AsyncMock())

    if expected_op == "commit":
        tx.commit.assert_awaited_once()
        tx.rollback.assert_not_awaited()
    else:
        tx.rollback.assert_awaited_once()
        tx.commit.assert_not_awaited()
    assert ended == [session]
    assert len(exited) == 1
    assert get_sqlspec_scope_state(scope, "db_connection") is None
    assert get_sqlspec_scope_state(scope, "db_session_instance") is None
    assert get_sqlspec_scope_state(scope, "db_connection_stream_deferred") is None
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        _ = session.connection.cursor
