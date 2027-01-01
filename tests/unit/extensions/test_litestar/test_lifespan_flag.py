"""Tests for the Litestar ``manage_lifespan`` setting and its interaction with ``disable_di``."""

import functools
import types
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace
from typing import Any, Union, cast
from unittest.mock import MagicMock

import pytest
from litestar import Litestar, Request, get
from litestar import di as _litestar_di
from litestar.config.app import AppConfig
from litestar.di import NamedDependency
from litestar.testing import TestClient, create_test_client

from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
from sqlspec.adapters.aiosqlite.pool import AiosqliteConnectionPool
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.base import SQLSpec
from sqlspec.config import SyncDatabaseConfig
from sqlspec.exceptions import MissingDependencyError
from sqlspec.extensions.litestar._compat import (
    HAS_V3_DI,
    LitestarMissingDependencyError,
    _resolve_exception_handlers_v2,
    _resolve_exception_handlers_v3,
    _resolve_guards_v2,
    _resolve_guards_v3,
    _resolve_handler_controller_v2,
    _resolve_handler_controller_v3,
    app_from_scope,
    build_di_provider,
    is_sync_provider_callable,
)
from sqlspec.extensions.litestar.plugin import (
    SQLSpecPlugin,
    _is_injectable_concrete_type,
    _resolve_config_pool_type,
    _resolve_v3_app_scope,
    _resolve_v3_handler_scope,
)


def _init_app(*litestar_settings: "dict[str, Any]") -> AppConfig:
    sqlspec = SQLSpec()
    for index, settings in enumerate(litestar_settings):
        sqlspec.add_config(
            AiosqliteConfig(
                connection_config={"database": ":memory:"},
                bind_key=f"db{index}",
                extension_config={
                    "litestar": {
                        "session_key": f"db_session_{index}",
                        "connection_key": f"db_connection_{index}",
                        "pool_key": f"db_pool_{index}",
                        **settings,
                    }
                },
            )
        )
    app_config = AppConfig()
    SQLSpecPlugin(sqlspec=sqlspec).on_app_init(app_config)
    return app_config


async def _managed_pool_keys(app_config: AppConfig) -> "set[str]":
    keys: set[str] = set()
    for lifespan in app_config.lifespan:
        app = MagicMock()
        app.state = {}
        app.logger = None
        async with lifespan(app):  # type: ignore[operator]
            keys.update(app.state)
    return keys


@pytest.mark.parametrize(
    ("settings", "manages_lifespan", "registers_di"),
    [
        ({}, True, True),
        ({"disable_di": True}, False, False),
        ({"disable_di": True, "manage_lifespan": True}, True, False),
        ({"disable_di": False, "manage_lifespan": False}, False, True),
    ],
    ids=["defaults", "disable_di", "disable_di_manage_lifespan", "manage_lifespan_false"],
)
def test_disable_di_and_manage_lifespan_combinations(
    settings: "dict[str, Any]", manages_lifespan: bool, registers_di: bool
) -> None:
    app_config = _init_app(settings)
    assert len(app_config.lifespan) == int(manages_lifespan)
    expected_keys: set[Any] = set()
    if registers_di:
        expected_keys = {
            "db_session_0",
            "db_connection_0",
            "db_pool_0",
            "db_session_0_replica",
            "db_connection_0_replica",
            "db_pool_0_replica",
        }
        if HAS_V3_DI:
            sample_config = AiosqliteConfig(connection_config={"database": ":memory:"})
            expected_keys.update({AiosqliteConnectionPool, sample_config.connection_type, sample_config.driver_type})
    assert set(app_config.dependencies) == expected_keys
    assert len(app_config.before_send) == int(registers_di)


async def test_manage_lifespan_applies_per_config() -> None:
    app_config = _init_app({"disable_di": True, "manage_lifespan": True}, {"manage_lifespan": False}, {})
    assert await _managed_pool_keys(app_config) == {"db_pool_0", "db_pool_2"}
    assert set(app_config.dependencies) == {
        "db_session_1",
        "db_connection_1",
        "db_pool_1",
        "db_session_2",
        "db_connection_2",
        "db_pool_2",
        "db_session_1_replica",
        "db_connection_1_replica",
        "db_pool_1_replica",
        "db_session_2_replica",
        "db_connection_2_replica",
        "db_pool_2_replica",
    }


def test_store_accepts_manage_lifespan() -> None:
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"disable_di": True, "manage_lifespan": True}},
    )
    assert AiosqliteStore(config).config is config


def test_disable_di_manage_lifespan_serves_requests_with_user_provider() -> None:
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"disable_di": True, "manage_lifespan": True}},
    )
    sqlspec = SQLSpec()
    sqlspec.add_config(config)

    async def provide_session() -> "AsyncIterator[AiosqliteDriver]":
        async with config.provide_session() as session:
            yield session  # noqa: ASYNC119

    @get("/value")
    async def read_value(session: NamedDependency[AiosqliteDriver]) -> "dict[str, Any]":
        return {"value": await session.select_value("SELECT 1"), "pool_started": config.connection_instance is not None}

    with create_test_client(
        route_handlers=[read_value],
        plugins=[SQLSpecPlugin(sqlspec=sqlspec)],
        dependencies={"session": build_di_provider(provide_session, key="session", kind="named")},
    ) as client:
        assert client.app.state.get("db_pool") is not None
        response = client.get("/value")

    assert response.status_code == 200
    assert response.json() == {"value": 1, "pool_started": True}
    assert config.connection_instance is None


@pytest.mark.skipif(not HAS_V3_DI, reason="Litestar 3 typed DI provider registration only")
def test_v3_type_dependency_shares_named_session_and_respects_override() -> None:
    provider_cls = getattr(_litestar_di, "Provider")
    type_dependency = getattr(_litestar_di, "TypeDependency")

    config = AiosqliteConfig(connection_config={"database": ":memory:"})

    @get("/shared")
    async def read_shared(
        db_session: NamedDependency[AiosqliteDriver],
        typed_session: type_dependency[AiosqliteDriver],  # type: ignore[valid-type]  # pyright: ignore[reportInvalidTypeForm]
        db_pool: NamedDependency[AiosqliteConnectionPool],
        typed_pool: type_dependency[AiosqliteConnectionPool],  # type: ignore[valid-type]  # pyright: ignore[reportInvalidTypeForm]
    ) -> dict[str, Any]:
        return {
            "same_session": db_session is typed_session,
            "same_pool": db_pool is typed_pool,
            "value": await typed_session.select_value("SELECT 1"),
        }

    with create_test_client(route_handlers=[read_shared], plugins=[SQLSpecPlugin(config)]) as client:
        response = client.get("/shared")

    assert response.status_code == 200
    assert response.json() == {"same_session": True, "same_pool": True, "value": 1}

    custom_provider = provider_cls(lambda: "custom", key=AiosqliteDriver, kind="type", sync_to_thread=False)
    app_config = AppConfig(dependencies={AiosqliteDriver: custom_provider})  # type: ignore[dict-item]
    SQLSpecPlugin(config).on_app_init(app_config)
    assert cast("dict[Any, Any]", app_config.dependencies)[AiosqliteDriver] is custom_provider


class _PipeUnionPoolConfig(SyncDatabaseConfig[object, int | str | None, Any]):
    supports_connection_pooling = True

    def _create_pool(self) -> int | str | None:
        return None

    def _close_pool(self) -> None:
        return None


class _TypingUnionPoolConfig(SyncDatabaseConfig[object, Union[int, str, None], Any]):  # noqa: UP007
    supports_connection_pooling = True

    def _create_pool(self) -> Union[int, str, None]:  # noqa: UP007
        return None

    def _close_pool(self) -> None:
        return None


@pytest.mark.parametrize(
    "config_cls", [_PipeUnionPoolConfig, _TypingUnionPoolConfig], ids=["pep604_union", "typing_union"]
)
def test_resolve_config_pool_type_skips_union_annotations(config_cls: type[Any]) -> None:
    fake_config = cast("Any", object.__new__(config_cls))
    fake_config.driver_features = {}
    assert _resolve_config_pool_type(fake_config) is None


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        (types.UnionType, False),
        (int | str, False),
        (object, False),
        (Any, False),
        (type(None), False),
        (AiosqliteConnectionPool, True),
    ],
    ids=["union_type", "pipe_union", "object", "any", "none_type", "concrete_pool"],
)
def test_is_injectable_concrete_type(candidate: Any, expected: bool) -> None:
    assert _is_injectable_concrete_type(candidate) is expected


def _sync_fn(value: int) -> int:
    return value


async def _async_fn(value: int) -> int:
    return value


def _sync_gen(value: int) -> Iterator[int]:
    yield value


async def _async_gen(value: int) -> AsyncIterator[int]:
    yield value


class _SyncCallableObj:
    def __call__(self, value: int) -> int:
        return value


class _AsyncCallableObj:
    async def __call__(self, value: int) -> int:
        return value


class _SyncGenCallableObj:
    def __call__(self, value: int) -> Iterator[int]:
        yield value


class _AsyncGenCallableObj:
    async def __call__(self, value: int) -> AsyncIterator[int]:
        yield value


class _SampleController:
    def list_items(self) -> None:
        return None


@pytest.mark.parametrize(
    ("fn", "expected"),
    [
        (_sync_fn, True),
        (_async_fn, False),
        (_sync_gen, False),
        (_async_gen, False),
        (functools.partial(_sync_fn, 1), True),
        (functools.partial(_async_fn, 1), False),
        (functools.partial(_sync_gen, 1), False),
        (functools.partial(_async_gen, 1), False),
        (_SyncCallableObj, True),
        (_SyncCallableObj(), True),
        (_AsyncCallableObj(), False),
        (_SyncGenCallableObj(), False),
        (_AsyncGenCallableObj(), False),
        (functools.partial(_AsyncCallableObj(), 1), False),
    ],
    ids=[
        "sync_fn",
        "async_fn",
        "sync_gen",
        "async_gen",
        "partial_sync",
        "partial_async",
        "partial_sync_gen",
        "partial_async_gen",
        "class_ctor",
        "sync_obj",
        "async_obj",
        "sync_gen_obj",
        "async_gen_obj",
        "partial_async_obj",
    ],
)
def test_compat_is_sync_provider_callable(fn: Any, expected: bool) -> None:
    assert is_sync_provider_callable(fn) is expected


@pytest.mark.parametrize(
    ("scope", "expected"),
    [({"litestar_app": "mounted", "app": "outer"}, "mounted"), ({"app": "outer"}, "outer"), ({}, None)],
    ids=["mounted_precedence", "app_fallback", "empty"],
)
def test_compat_app_from_scope(scope: dict[str, Any], expected: Any) -> None:
    assert app_from_scope(scope) == expected


@pytest.mark.parametrize(
    ("resolver", "handler", "expected"),
    [
        (_resolve_guards_v3, SimpleNamespace(guards=("g1", "g2")), ["g1", "g2"]),
        (_resolve_guards_v3, SimpleNamespace(resolve_guards=lambda: ("g3",)), ["g3"]),
        (_resolve_guards_v2, SimpleNamespace(resolve_guards=lambda: ("g4",)), ["g4"]),
        (_resolve_guards_v2, SimpleNamespace(), []),
    ],
    ids=["v3_attr", "v3_fallback", "v2_method", "v2_missing"],
)
def test_compat_resolve_guards(resolver: Any, handler: Any, expected: list[Any]) -> None:
    assert resolver(handler) == expected


@pytest.mark.parametrize(
    ("resolver", "route_handler", "expected"),
    [
        (_resolve_exception_handlers_v3, SimpleNamespace(exception_handlers={400: "h1"}), {400: "h1"}),
        (_resolve_exception_handlers_v3, None, {500: "app_h"}),
        (_resolve_exception_handlers_v2, SimpleNamespace(resolve_exception_handlers=lambda: {404: "h2"}), {404: "h2"}),
        (_resolve_exception_handlers_v2, None, {500: "app_h"}),
    ],
    ids=["v3_handler", "v3_app_fallback", "v2_handler", "v2_app_fallback"],
)
def test_compat_resolve_exception_handlers(resolver: Any, route_handler: Any, expected: dict[int, str]) -> None:
    request = SimpleNamespace(
        scope={"route_handler": route_handler} if route_handler is not None else {},
        app=SimpleNamespace(exception_handlers={500: "app_h"}),
    )
    assert resolver(request) == expected


def _local_fn_factory() -> Any:
    def inner() -> None:
        return None

    return inner


@pytest.mark.parametrize(
    ("resolver", "route_handler", "expected"),
    [
        (_resolve_handler_controller_v3, SimpleNamespace(fn=_SampleController.list_items), "_SampleController"),
        (_resolve_handler_controller_v3, SimpleNamespace(fn=_sync_fn), None),
        (_resolve_handler_controller_v3, SimpleNamespace(fn=_local_fn_factory()), None),
        (_resolve_handler_controller_v2, SimpleNamespace(owner=_SampleController), "_SampleController"),
        (_resolve_handler_controller_v2, SimpleNamespace(owner=None), None),
    ],
    ids=["v3_method", "v3_module_fn", "v3_local_fn", "v2_owner", "v2_no_owner"],
)
def test_compat_resolve_handler_controller(resolver: Any, route_handler: Any, expected: str | None) -> None:
    assert resolver(route_handler) == expected


def test_compat_litestar_missing_dependency_error_mro() -> None:
    exc = LitestarMissingDependencyError("click", extra="cli")
    assert isinstance(exc, ImportError)
    assert isinstance(exc, MissingDependencyError)
    assert "sqlspec[cli]" in str(exc)


@pytest.mark.parametrize(
    ("has_v3", "dependency_scopes", "expected"),
    [
        (False, ("global", "request"), "handler"),
        (True, None, "app"),
        (True, (), "app"),
        (True, ("global", "request"), "global"),
        (True, ("global", "app", "request", "handler"), "app"),
        (True, ("app", "handler"), "app"),
    ],
    ids=["v2_fallback", "v3_none", "v3_empty", "v3_custom_no_app", "v3_custom_prefers_app", "v3_default_app"],
)
def test_resolve_v3_app_scope_prefers_app_before_outermost(
    monkeypatch: pytest.MonkeyPatch, has_v3: bool, dependency_scopes: tuple[str, ...] | None, expected: str
) -> None:
    monkeypatch.setattr("sqlspec.extensions.litestar.plugin.HAS_V3_DI", has_v3)
    app_config = cast("AppConfig", SimpleNamespace(dependency_scopes=dependency_scopes))
    assert _resolve_v3_app_scope(app_config) == expected


@pytest.mark.parametrize(
    ("has_v3", "dependency_scopes", "expected"),
    [
        (False, ("app", "request"), "handler"),
        (True, None, "handler"),
        (True, (), "handler"),
        (True, ("app", "request"), "request"),
        (True, ("global", "app", "request", "handler"), "handler"),
    ],
    ids=["v2_fallback", "v3_none", "v3_empty", "v3_custom_innermost", "v3_prefers_handler"],
)
def test_resolve_v3_handler_scope_prefers_handler_before_innermost(
    monkeypatch: pytest.MonkeyPatch, has_v3: bool, dependency_scopes: tuple[str, ...] | None, expected: str
) -> None:
    monkeypatch.setattr("sqlspec.extensions.litestar.plugin.HAS_V3_DI", has_v3)
    app_config = cast("AppConfig", SimpleNamespace(dependency_scopes=dependency_scopes))
    assert _resolve_v3_handler_scope(app_config) == expected


def test_disable_di_manage_lifespan_with_external_container_shares_single_pool() -> None:
    """An external request-scoped container sharing a SQLSpecConfig uses the single plugin-managed pool."""
    pool_creations = 0

    class CountingAiosqliteConfig(AiosqliteConfig):
        async def create_pool(self) -> AiosqliteConnectionPool:
            nonlocal pool_creations
            pool_creations += 1
            return await super().create_pool()

    config = CountingAiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"disable_di": True, "manage_lifespan": True}},
    )

    class SimpleExternalContainer:
        def __init__(self, db_config: AiosqliteConfig) -> None:
            self._config = db_config

        def session(self) -> Any:
            return self._config.provide_session()

    container = SimpleExternalContainer(config)

    @get("/external")
    async def read_external(request: Request[Any, Any, Any]) -> dict[str, Any]:
        assert "db_session" not in request.app.dependencies
        assert "db_pool" not in request.app.dependencies
        async with container.session() as session:
            value = await session.select_value("SELECT 7")
        return {"value": value, "pool_in_state": request.app.state.get("db_pool") is not None}

    with create_test_client(route_handlers=[read_external], plugins=[SQLSpecPlugin(config)]) as client:
        first = client.get("/external")
        second = client.get("/external")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"value": 7, "pool_in_state": True}
    assert pool_creations == 1


@pytest.mark.skipif(not HAS_V3_DI, reason="Litestar 3 dependency_scopes and typed DI only")
def test_v3_custom_dependency_scopes_with_outer_scope_and_app() -> None:
    """Custom dependency_scopes bind pool providers to 'app' without CaptiveDependencyError."""
    outer_app = Litestar(
        route_handlers=[],
        plugins=[SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))],
        dependency_scopes=("global", "app", "request", "handler"),  # type: ignore[call-arg]
    )
    outer_pool_provider = cast("Any", outer_app.dependencies["db_pool"])
    assert outer_pool_provider.scope == "app"

    @get("/scoped")
    async def read_scoped(db_session: NamedDependency[AiosqliteDriver]) -> dict[str, int]:
        return {"value": await db_session.select_value("SELECT 42")}

    app = Litestar(
        route_handlers=[read_scoped],
        plugins=[SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))],
        dependency_scopes=("app", "request", "handler", "subhandler"),  # type: ignore[call-arg]
    )
    with TestClient(app=app) as client:
        response = client.get("/scoped")

    assert response.status_code == 200
    assert response.json() == {"value": 42}


@pytest.mark.skipif(not HAS_V3_DI, reason="Litestar 3 typed DI only")
def test_v3_handler_scoped_pool_override_avoids_captive_dependency() -> None:
    """Overriding db_pool on handler scope works with TypeDependency[Pool] without CaptiveDependencyError."""
    provider_cls = getattr(_litestar_di, "Provider")
    type_dependency = getattr(_litestar_di, "TypeDependency")
    sentinel_pool = object()

    def provide_custom_pool() -> Any:
        return sentinel_pool

    @get("/override-pool")
    async def read_pool(
        typed_pool: type_dependency[AiosqliteConnectionPool],  # type: ignore[valid-type]  # pyright: ignore[reportInvalidTypeForm]
    ) -> dict[str, bool]:
        return {"is_custom": typed_pool is sentinel_pool}

    with create_test_client(
        route_handlers=[read_pool],
        plugins=[SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))],
        dependencies={
            "db_pool": provider_cls(provide_custom_pool, key="db_pool", scope="handler", sync_to_thread=False)
        },
    ) as client:
        response = client.get("/override-pool")

    assert response.status_code == 200
    assert response.json() == {"is_custom": True}


@pytest.mark.skipif(not HAS_V3_DI, reason="Litestar 3 typed DI only")
def test_v3_separate_plugins_suppress_ambiguous_and_keep_distinct_type_aliases() -> None:
    """Separate SQLSpecPlugins drop ambiguous same-type aliases while preserving distinct types and user overrides."""
    provider_cls = getattr(_litestar_di, "Provider")
    cfg_one = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"session_key": "db_one", "connection_key": "conn_one", "pool_key": "pool_one"}},
    )
    cfg_two = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"session_key": "db_two", "connection_key": "conn_two", "pool_key": "pool_two"}},
    )
    ambiguous_app = Litestar(route_handlers=[], plugins=[SQLSpecPlugin(cfg_one), SQLSpecPlugin(cfg_two)])
    ambiguous_deps = cast("dict[Any, Any]", ambiguous_app.dependencies)
    assert AiosqliteDriver not in ambiguous_deps
    assert AiosqliteConnectionPool not in ambiguous_deps

    user_driver_provider = provider_cls(lambda: "user", key=AiosqliteDriver, kind="type", sync_to_thread=False)
    override_app = Litestar(
        route_handlers=[],
        plugins=[SQLSpecPlugin(cfg_one), SQLSpecPlugin(cfg_two)],
        dependencies={AiosqliteDriver: user_driver_provider},  # type: ignore[dict-item]
    )
    override_deps = cast("dict[Any, Any]", override_app.dependencies)
    assert override_deps[AiosqliteDriver] is user_driver_provider

    sync_cfg = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={
            "litestar": {"session_key": "sync_db", "connection_key": "sync_conn", "pool_key": "sync_pool"}
        },
    )
    distinct_app = Litestar(route_handlers=[], plugins=[SQLSpecPlugin(cfg_one), SQLSpecPlugin(sync_cfg)])
    distinct_deps = cast("dict[Any, Any]", distinct_app.dependencies)
    assert AiosqliteDriver in distinct_deps
    assert SqliteDriver in distinct_deps
