"""Tests for the Litestar ``manage_lifespan`` setting and its interaction with ``disable_di``."""

import types
from collections.abc import AsyncIterator
from typing import Any, Union, cast
from unittest.mock import MagicMock

import pytest
from litestar import di as _litestar_di
from litestar import get
from litestar.config.app import AppConfig
from litestar.di import NamedDependency
from litestar.testing import create_test_client

from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
from sqlspec.adapters.aiosqlite.pool import AiosqliteConnectionPool
from sqlspec.base import SQLSpec
from sqlspec.config import SyncDatabaseConfig
from sqlspec.extensions.litestar.handlers import _HAS_V3_DI, _build_di_provider
from sqlspec.extensions.litestar.plugin import SQLSpecPlugin, _is_injectable_concrete_type, _resolve_config_pool_type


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
        if _HAS_V3_DI:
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
        dependencies={"session": _build_di_provider(provide_session, key="session", kind="named")},
    ) as client:
        assert client.app.state.get("db_pool") is not None
        response = client.get("/value")

    assert response.status_code == 200
    assert response.json() == {"value": 1, "pool_started": True}
    assert config.connection_instance is None


@pytest.mark.skipif(not _HAS_V3_DI, reason="Litestar 3 typed DI provider registration only")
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
