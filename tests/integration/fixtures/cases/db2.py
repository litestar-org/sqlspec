"""IBM Db2 fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import DB2_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.db2 import Db2AsyncConfig, Db2AsyncDriver, Db2DriverFeatures, Db2SyncConfig, Db2SyncDriver
    from sqlspec.adapters.db2.adk import Db2AsyncADKStore, Db2SyncADKStore
    from sqlspec.adapters.db2.litestar import Db2AsyncStore, Db2SyncStore
else:
    Db2AsyncConfig = import_optional_attr("sqlspec.adapters.db2", "Db2AsyncConfig")
    Db2AsyncDriver = import_optional_attr("sqlspec.adapters.db2", "Db2AsyncDriver")
    Db2DriverFeatures = import_optional_attr("sqlspec.adapters.db2", "Db2DriverFeatures")
    Db2SyncConfig = import_optional_attr("sqlspec.adapters.db2", "Db2SyncConfig")
    Db2SyncDriver = import_optional_attr("sqlspec.adapters.db2", "Db2SyncDriver")
    Db2AsyncADKStore = import_optional_attr("sqlspec.adapters.db2.adk", "Db2AsyncADKStore")
    Db2SyncADKStore = import_optional_attr("sqlspec.adapters.db2.adk", "Db2SyncADKStore")
    Db2AsyncStore = import_optional_attr("sqlspec.adapters.db2.litestar", "Db2AsyncStore")
    Db2SyncStore = import_optional_attr("sqlspec.adapters.db2.litestar", "Db2SyncStore")


@pytest.fixture
def contract_db2_sync_driver(db2_sync_config: "Db2SyncConfig") -> "Generator[Db2SyncDriver, None, None]":
    """Provide a clean Db2 sync driver backed by the session's contract table."""
    pytest.importorskip("ibm_db")
    with db2_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, DB2_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, DB2_CONTRACT_TABLE)


@pytest.fixture
async def contract_db2_async_driver(db2_async_config: "Db2AsyncConfig") -> "AsyncGenerator[Db2AsyncDriver, None]":
    """Provide a clean Db2 async driver backed by the session's contract table."""
    pytest.importorskip("ibm_db")
    async with db2_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, DB2_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, DB2_CONTRACT_TABLE)


def _db2_config_options(
    driver_features: "Db2DriverFeatures | None", connection_instance: object | None
) -> "dict[str, Any]":
    options: dict[str, Any] = {}
    if driver_features is not None:
        options["driver_features"] = driver_features
    if connection_instance is not None:
        options["connection_instance"] = connection_instance
    return options


@pytest.fixture
def lifecycle_config_db2_sync(db2_connection_config: "dict[str, Any]") -> "Callable[..., Db2SyncConfig]":
    """Build fresh Db2 sync configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("ibm_db")

    def make(
        *,
        pooled: bool = False,
        driver_features: "Db2DriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "Db2SyncConfig":
        return Db2SyncConfig(
            connection_config=dict(db2_connection_config), **_db2_config_options(driver_features, connection_instance)
        )

    return make


@pytest.fixture
def lifecycle_config_db2_async(db2_connection_config: "dict[str, Any]") -> "Callable[..., Db2AsyncConfig]":
    """Build fresh Db2 async configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("ibm_db")

    def make(
        *,
        pooled: bool = False,
        driver_features: "Db2DriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "Db2AsyncConfig":
        return Db2AsyncConfig(
            connection_config=dict(db2_connection_config), **_db2_config_options(driver_features, connection_instance)
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_db2_sync_store(
    db2_connection_config: "dict[str, Any]",
) -> "AsyncGenerator[Db2SyncStore, None]":
    """Provide a session-scoped Db2 sync Litestar store with table created once per worker."""
    pytest.importorskip("ibm_db")
    pytest.importorskip("litestar")
    config = Db2SyncConfig(connection_config=dict(db2_connection_config), extension_config=_STORE_EXTENSION_CONFIG)
    store = Db2SyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_db2_sync_store(
    _session_contract_db2_sync_store: "Db2SyncStore",
) -> "AsyncGenerator[Db2SyncStore, None]":
    """Provide a clean Db2 sync Litestar store for each contract test."""
    try:
        yield _session_contract_db2_sync_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_db2_sync_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_db2_async_store(
    db2_connection_config: "dict[str, Any]",
) -> "AsyncGenerator[Db2AsyncStore, None]":
    """Provide a session-scoped Db2 async Litestar store with table created once per worker."""
    pytest.importorskip("ibm_db")
    pytest.importorskip("litestar")
    config = Db2AsyncConfig(connection_config=dict(db2_connection_config), extension_config=_STORE_EXTENSION_CONFIG)
    store = Db2AsyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_db2_async_store(
    _session_contract_db2_async_store: "Db2AsyncStore",
) -> "AsyncGenerator[Db2AsyncStore, None]":
    """Provide a clean Db2 async Litestar store for each contract test."""
    try:
        yield _session_contract_db2_async_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_db2_async_store.delete_all()


@pytest.fixture
def adk_store_db2_sync(db2_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build a fresh Db2 sync ADK store with isolated tables per call."""
    pytest.importorskip("ibm_db")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        config = Db2SyncConfig(
            connection_config=dict(db2_connection_config),
            extension_config=_adk_extension_config(uuid4().hex[:8], owner_id_column=owner_id_column),
        )
        return config, Db2SyncADKStore(config)

    return make


@pytest.fixture
def adk_store_db2_async(db2_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build a fresh Db2 async ADK store with isolated tables per call."""
    pytest.importorskip("ibm_db")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        config = Db2AsyncConfig(
            connection_config=dict(db2_connection_config),
            extension_config=_adk_extension_config(uuid4().hex[:8], owner_id_column=owner_id_column),
        )
        return config, Db2AsyncADKStore(config)

    return make


@pytest.fixture
def events_config_db2_sync(db2_connection_config: "dict[str, Any]", tmp_path: Path) -> "Callable[..., Any]":
    """Build Db2 sync event-channel configs for contract tests."""
    pytest.importorskip("ibm_db")

    def make(*, extension_config: "dict[str, Any]", suffix: str) -> "Db2SyncConfig":
        return Db2SyncConfig(
            connection_config=dict(db2_connection_config),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_db2_async(db2_connection_config: "dict[str, Any]", tmp_path: Path) -> "Callable[..., Any]":
    """Build Db2 async event-channel configs for contract tests."""
    pytest.importorskip("ibm_db")

    def make(*, extension_config: "dict[str, Any]", suffix: str) -> "Db2AsyncConfig":
        return Db2AsyncConfig(
            connection_config=dict(db2_connection_config),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def migration_config_db2_sync(db2_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build Db2 sync configs for migration contract tests."""
    pytest.importorskip("ibm_db")

    def make(
        *, script_location: str, version_table_name: str, suffix: str, extension_config: "dict[str, Any] | None" = None
    ) -> "Db2SyncConfig":
        extra: dict[str, Any] = {}
        if extension_config is not None:
            extra["extension_config"] = extension_config
        return Db2SyncConfig(
            connection_config=dict(db2_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
            **extra,
        )

    return make


@pytest.fixture
def migration_config_db2_async(db2_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build Db2 async configs for migration contract tests."""
    pytest.importorskip("ibm_db")

    def make(
        *, script_location: str, version_table_name: str, suffix: str, extension_config: "dict[str, Any] | None" = None
    ) -> "Db2AsyncConfig":
        extra: dict[str, Any] = {}
        if extension_config is not None:
            extra["extension_config"] = extension_config
        return Db2AsyncConfig(
            connection_config=dict(db2_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
            **extra,
        )

    return make


__all__ = (
    "_session_contract_db2_async_store",
    "_session_contract_db2_sync_store",
    "adk_store_db2_async",
    "adk_store_db2_sync",
    "contract_db2_async_driver",
    "contract_db2_async_store",
    "contract_db2_sync_driver",
    "contract_db2_sync_store",
    "events_config_db2_async",
    "events_config_db2_sync",
    "lifecycle_config_db2_async",
    "lifecycle_config_db2_sync",
    "migration_config_db2_async",
    "migration_config_db2_sync",
)
