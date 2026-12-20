"""Oracle fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from pytest_databases.docker.oracle import OracleService

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import ORACLE_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
)
from tests.integration.fixtures.oracle import _oracle_pool_params

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.oracledb import (
        OracleAsyncConfig,
        OracleAsyncDriver,
        OracleDriverFeatures,
        OracleSyncConfig,
        OracleSyncDriver,
    )
    from sqlspec.adapters.oracledb.adk import OracleAsyncADKStore, OracleSyncADKStore
    from sqlspec.adapters.oracledb.litestar import OracleAsyncStore, OracleSyncStore
else:
    OracleAsyncConfig = import_optional_attr("sqlspec.adapters.oracledb", "OracleAsyncConfig")
    OracleAsyncDriver = import_optional_attr("sqlspec.adapters.oracledb", "OracleAsyncDriver")
    OracleDriverFeatures = import_optional_attr("sqlspec.adapters.oracledb", "OracleDriverFeatures")
    OracleSyncConfig = import_optional_attr("sqlspec.adapters.oracledb", "OracleSyncConfig")
    OracleSyncDriver = import_optional_attr("sqlspec.adapters.oracledb", "OracleSyncDriver")
    OracleAsyncADKStore = import_optional_attr("sqlspec.adapters.oracledb.adk", "OracleAsyncADKStore")
    OracleSyncADKStore = import_optional_attr("sqlspec.adapters.oracledb.adk", "OracleSyncADKStore")
    OracleAsyncStore = import_optional_attr("sqlspec.adapters.oracledb.litestar", "OracleAsyncStore")
    OracleSyncStore = import_optional_attr("sqlspec.adapters.oracledb.litestar", "OracleSyncStore")


@pytest.fixture
def contract_oracle_sync_driver(oracle_sync_config: "OracleSyncConfig") -> "Generator[OracleSyncDriver, None, None]":
    """Provide a clean Oracle sync driver backed by the worker's contract table."""
    pytest.importorskip("oracledb")
    with oracle_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, ORACLE_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, ORACLE_CONTRACT_TABLE)


@pytest.fixture
async def contract_oracle_async_driver(
    oracle_async_config: "OracleAsyncConfig",
) -> "AsyncGenerator[OracleAsyncDriver, None]":
    """Provide a clean Oracle async driver backed by the worker's contract table."""
    pytest.importorskip("oracledb")
    async with oracle_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, ORACLE_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, ORACLE_CONTRACT_TABLE)


@pytest.fixture
def events_config_oracle_sync(oracle_26ai_service: OracleService, tmp_path: Path) -> "Callable[..., Any]":
    """Build Oracle sync event-channel configs for contract tests."""
    pytest.importorskip("oracledb")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "OracleSyncConfig":
        return OracleSyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_oracle_async(oracle_26ai_service: OracleService, tmp_path: Path) -> "Callable[..., Any]":
    """Build Oracle async event-channel configs for contract tests."""
    pytest.importorskip("oracledb")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "OracleAsyncConfig":
        return OracleAsyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def lifecycle_config_oracle_sync(oracle_26ai_service: OracleService) -> "Callable[..., OracleSyncConfig]":
    """Build fresh Oracle sync configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("oracledb")

    def make(
        *,
        pooled: bool = False,
        driver_features: "OracleDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "OracleSyncConfig":
        connection_config = _oracle_pool_params(oracle_26ai_service)
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return OracleSyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_oracle_async(oracle_26ai_service: OracleService) -> "Callable[..., OracleAsyncConfig]":
    """Build fresh Oracle async configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("oracledb")

    def make(
        *,
        pooled: bool = False,
        driver_features: "OracleDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "OracleAsyncConfig":
        connection_config = _oracle_pool_params(oracle_26ai_service)
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return OracleAsyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def migration_config_oracle_sync(oracle_26ai_service: OracleService) -> "Callable[..., Any]":
    """Build Oracle sync configs for migration contract tests."""
    pytest.importorskip("oracledb")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "OracleSyncConfig":
        return OracleSyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_oracle_async(oracle_26ai_service: OracleService) -> "Callable[..., Any]":
    """Build Oracle async configs for migration contract tests."""
    pytest.importorskip("oracledb")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "OracleAsyncConfig":
        return OracleAsyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_oracle_async_store(
    oracle_26ai_service: OracleService,
) -> "AsyncGenerator[OracleAsyncStore, None]":
    """Provide a session-scoped Oracle async Litestar store with table created once per worker."""
    pytest.importorskip("oracledb")
    pytest.importorskip("litestar")
    config = OracleAsyncConfig(
        connection_config=_oracle_pool_params(oracle_26ai_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = OracleAsyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        if config.connection_instance:
            await config.close_pool()


@pytest.fixture
async def contract_oracle_async_store(
    _session_contract_oracle_async_store: "OracleAsyncStore",
) -> "AsyncGenerator[OracleAsyncStore, None]":
    """Provide a clean Oracle async Litestar store for each contract test."""
    try:
        yield _session_contract_oracle_async_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_oracle_async_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_oracle_sync_store(
    oracle_26ai_service: OracleService,
) -> "AsyncGenerator[OracleSyncStore, None]":
    """Provide a session-scoped Oracle sync Litestar store with table created once per worker."""
    pytest.importorskip("oracledb")
    pytest.importorskip("litestar")
    config = OracleSyncConfig(
        connection_config=_oracle_pool_params(oracle_26ai_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = OracleSyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        if config.connection_instance:
            config.close_pool()


@pytest.fixture
async def contract_oracle_sync_store(
    _session_contract_oracle_sync_store: "OracleSyncStore",
) -> "AsyncGenerator[OracleSyncStore, None]":
    """Provide a clean Oracle sync Litestar store for each contract test."""
    try:
        yield _session_contract_oracle_sync_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_oracle_sync_store.delete_all()


@pytest.fixture
def adk_store_oracle_async(oracle_26ai_service: OracleService) -> "Callable[..., Any]":
    """Build a fresh Oracle async ADK store with isolated tables per call."""
    pytest.importorskip("oracledb")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = OracleAsyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, OracleAsyncADKStore(config)

    return make


@pytest.fixture
def adk_store_oracle_sync(oracle_26ai_service: OracleService) -> "Callable[..., Any]":
    """Build a fresh Oracle sync ADK store with isolated tables per call."""
    pytest.importorskip("oracledb")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = OracleSyncConfig(
            connection_config=_oracle_pool_params(oracle_26ai_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, OracleSyncADKStore(config)

    return make


__all__ = (
    "_session_contract_oracle_async_store",
    "_session_contract_oracle_sync_store",
    "adk_store_oracle_async",
    "adk_store_oracle_sync",
    "contract_oracle_async_driver",
    "contract_oracle_async_store",
    "contract_oracle_sync_driver",
    "contract_oracle_sync_store",
    "events_config_oracle_async",
    "events_config_oracle_sync",
    "lifecycle_config_oracle_async",
    "lifecycle_config_oracle_sync",
    "migration_config_oracle_async",
    "migration_config_oracle_sync",
)
