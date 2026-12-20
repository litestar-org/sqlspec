"""SQLite, aiosqlite, and ADBC-SQLite fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver, SqliteDriverFeatures
from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import DEFAULT_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_adbc_store_driver_available,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
    _lifecycle_connection_config,
    _provide_adbc_contract_driver,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
    from sqlspec.adapters.adbc.adk import AdbcADKStore
    from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver, AiosqliteDriverFeatures
    from sqlspec.adapters.aiosqlite.adk import AiosqliteADKStore
    from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
    from sqlspec.adapters.sqlite.adk import SqliteADKStore
    from sqlspec.adapters.sqlite.litestar import SqliteStore
else:
    AdbcConfig = import_optional_attr("sqlspec.adapters.adbc", "AdbcConfig")
    AdbcDriver = import_optional_attr("sqlspec.adapters.adbc", "AdbcDriver")
    AdbcADKStore = import_optional_attr("sqlspec.adapters.adbc.adk", "AdbcADKStore")
    AiosqliteConfig = import_optional_attr("sqlspec.adapters.aiosqlite", "AiosqliteConfig")
    AiosqliteDriver = import_optional_attr("sqlspec.adapters.aiosqlite", "AiosqliteDriver")
    AiosqliteDriverFeatures = import_optional_attr("sqlspec.adapters.aiosqlite", "AiosqliteDriverFeatures")
    AiosqliteADKStore = import_optional_attr("sqlspec.adapters.aiosqlite.adk", "AiosqliteADKStore")
    AiosqliteStore = import_optional_attr("sqlspec.adapters.aiosqlite.litestar", "AiosqliteStore")
    SqliteADKStore = import_optional_attr("sqlspec.adapters.sqlite.adk", "SqliteADKStore")
    SqliteStore = import_optional_attr("sqlspec.adapters.sqlite.litestar", "SqliteStore")


@pytest.fixture(scope="session")
def _session_contract_sqlite_config() -> "Generator[SqliteConfig, None, None]":
    """Provide a session-scoped SQLite contract database with ``contract_items`` initialized once."""
    config = SqliteConfig(
        connection_config={
            "database": f"file:contract_sqlite_{uuid4().hex}?mode=memory&cache=shared",
            "uri": True,
            "pool_min_size": 1,
            "pool_max_size": 5,
        }
    )
    with config.provide_session() as driver:
        driver.execute("PRAGMA foreign_keys = ON")
        driver.execute_script(DEFAULT_CONTRACT_TABLE.create_sql)
        driver.commit()
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def contract_sqlite_driver(_session_contract_sqlite_config: SqliteConfig) -> "Generator[SqliteDriver, None, None]":
    """Provide a clean SQLite driver backed by the session-scoped contract table."""
    with _session_contract_sqlite_config.provide_session() as driver:
        driver.execute("PRAGMA foreign_keys = ON")
        _ensure_contract_table_sync(driver, DEFAULT_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, DEFAULT_CONTRACT_TABLE)


@pytest.fixture(scope="session")
def _session_contract_adbc_sqlite_config(
    tmp_path_factory: pytest.TempPathFactory,
) -> "Generator[AdbcConfig, None, None]":
    """Provide a session-scoped ADBC SQLite config with ``contract_items`` initialized once."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    db_path = tmp_path_factory.mktemp("contract_adbc_sqlite") / "contract.db"
    config = AdbcConfig(connection_config={"uri": f"file:{db_path}", "driver_name": "adbc_driver_sqlite"})
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def contract_adbc_sqlite_driver(
    _session_contract_adbc_sqlite_config: "AdbcConfig",
) -> "Generator[AdbcDriver, None, None]":
    """Provide a clean ADBC SQLite driver backed by the session-scoped contract table."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    with _provide_adbc_contract_driver(_session_contract_adbc_sqlite_config, DEFAULT_CONTRACT_TABLE) as driver:
        yield driver


@pytest.fixture(scope="session")
async def _session_contract_aiosqlite_config() -> "AsyncGenerator[AiosqliteConfig, None]":
    """Provide a session-scoped aiosqlite contract database with ``contract_items`` initialized once."""
    pytest.importorskip("aiosqlite")
    config = AiosqliteConfig()
    async with config.provide_session() as driver:
        await driver.execute("PRAGMA foreign_keys = ON")
        await driver.execute_script(DEFAULT_CONTRACT_TABLE.create_sql)
        await driver.commit()
    try:
        yield config
    finally:
        if config.connection_instance:
            await config.close_pool()
        config.connection_instance = None


@pytest.fixture
async def contract_aiosqlite_driver(
    _session_contract_aiosqlite_config: "AiosqliteConfig",
) -> "AsyncGenerator[AiosqliteDriver, None]":
    """Provide a clean aiosqlite driver backed by the session-scoped contract table."""
    pytest.importorskip("aiosqlite")
    async with _session_contract_aiosqlite_config.provide_session() as driver:
        await driver.execute("PRAGMA foreign_keys = ON")
        await _ensure_contract_table_async(driver, DEFAULT_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, DEFAULT_CONTRACT_TABLE)


@pytest.fixture
def events_config_sqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build SQLite event-channel configs for contract tests."""

    def make(*, extension_config: dict[str, Any], suffix: str) -> SqliteConfig:
        return SqliteConfig(
            connection_config={"database": str(tmp_path / f"events_{suffix}.db")},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_aiosqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build aiosqlite event-channel configs for contract tests."""
    pytest.importorskip("aiosqlite")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "AiosqliteConfig":
        return AiosqliteConfig(
            connection_config={"database": str(tmp_path / f"events_{suffix}.db")},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def lifecycle_config_sqlite(tmp_path: Path) -> "Callable[..., SqliteConfig]":
    """Build fresh SQLite configs for the pooling/connection-hook and driver-feature contracts."""

    def make(
        *,
        pooled: bool = False,
        driver_features: "SqliteDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> SqliteConfig:
        connection_config = _lifecycle_connection_config(
            str(tmp_path / "lifecycle.db"), pooled=pooled, connection_overrides=connection_overrides
        )
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return SqliteConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_aiosqlite(tmp_path: Path) -> "Callable[..., AiosqliteConfig]":
    """Build fresh aiosqlite configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("aiosqlite")

    def make(
        *,
        pooled: bool = False,
        driver_features: "AiosqliteDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> "AiosqliteConfig":
        connection_config = _lifecycle_connection_config(
            str(tmp_path / "lifecycle_aiosqlite.db"), pooled=pooled, connection_overrides=connection_overrides
        )
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return AiosqliteConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def migration_config_sqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build SQLite configs for migration contract tests."""

    def make(*, script_location: str, version_table_name: str, suffix: str) -> SqliteConfig:
        return SqliteConfig(
            connection_config={"database": str(tmp_path / f"mig_{suffix}.db")},
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_aiosqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build aiosqlite configs for migration contract tests."""
    pytest.importorskip("aiosqlite")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "AiosqliteConfig":
        return AiosqliteConfig(
            connection_config={"database": str(tmp_path / f"mig_{suffix}.db")},
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_adbc_sqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build ADBC SQLite configs for migration contract tests."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "AdbcConfig":
        return AdbcConfig(
            connection_config={
                "uri": f"file:{tmp_path / f'mig_{suffix}.db'}",
                "driver_name": "adbc_driver_sqlite",
                "autocommit": True,
            },
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_sqlite_store() -> "AsyncGenerator[SqliteStore, None]":
    """Provide a session-scoped SQLite Litestar store with table created once per worker."""
    pytest.importorskip("litestar")
    config = SqliteConfig(
        connection_config={
            "database": f"file:contract_store_sqlite_{uuid4().hex}?mode=memory&cache=shared",
            "uri": True,
        },
        extension_config=_STORE_EXTENSION_CONFIG,
    )
    store = SqliteStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_sqlite_store(_session_contract_sqlite_store: "SqliteStore") -> "AsyncGenerator[SqliteStore, None]":
    """Provide a clean SQLite Litestar store for each contract test."""
    try:
        yield _session_contract_sqlite_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_sqlite_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_aiosqlite_store() -> "AsyncGenerator[AiosqliteStore, None]":
    """Provide a session-scoped aiosqlite Litestar store with table created once per worker."""
    pytest.importorskip("aiosqlite")
    pytest.importorskip("litestar")
    config = AiosqliteConfig(connection_config={"database": ":memory:"}, extension_config=_STORE_EXTENSION_CONFIG)
    store = AiosqliteStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_aiosqlite_store(
    _session_contract_aiosqlite_store: "AiosqliteStore",
) -> "AsyncGenerator[AiosqliteStore, None]":
    """Provide a clean aiosqlite Litestar store for each contract test."""
    try:
        yield _session_contract_aiosqlite_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_aiosqlite_store.delete_all()


@pytest.fixture
def adk_store_sqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build a fresh SQLite ADK store with isolated tables per call."""
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = SqliteConfig(
            connection_config={"database": str(tmp_path / f"adk_{suffix}.db")},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, SqliteADKStore(config)

    return make


@pytest.fixture
def adk_store_aiosqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build a fresh aiosqlite ADK store with isolated tables per call."""
    pytest.importorskip("aiosqlite")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AiosqliteConfig(
            connection_config={"database": str(tmp_path / f"adk_{suffix}.db")},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, AiosqliteADKStore(config)

    return make


@pytest.fixture
def adk_store_adbc_sqlite(tmp_path: Path) -> "Callable[..., Any]":
    """Build a fresh ADBC SQLite ADK store with isolated tables per call."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AdbcConfig(
            connection_config={"driver_name": "sqlite", "uri": f"file:{tmp_path / f'adk_{suffix}.db'}"},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        _ensure_adbc_store_driver_available(config)
        return config, AdbcADKStore(config)

    return make


__all__ = (
    "_session_contract_adbc_sqlite_config",
    "_session_contract_aiosqlite_config",
    "_session_contract_aiosqlite_store",
    "_session_contract_sqlite_config",
    "_session_contract_sqlite_store",
    "adk_store_adbc_sqlite",
    "adk_store_aiosqlite",
    "adk_store_sqlite",
    "contract_adbc_sqlite_driver",
    "contract_aiosqlite_driver",
    "contract_aiosqlite_store",
    "contract_sqlite_driver",
    "contract_sqlite_store",
    "events_config_aiosqlite",
    "events_config_sqlite",
    "lifecycle_config_aiosqlite",
    "lifecycle_config_sqlite",
    "migration_config_adbc_sqlite",
    "migration_config_aiosqlite",
    "migration_config_sqlite",
)
