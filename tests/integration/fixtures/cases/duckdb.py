"""DuckDB and ADBC-DuckDB fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import DUCKDB_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_adbc_store_driver_available,
    _ensure_contract_table_sync,
    _events_migration_config,
    _lifecycle_connection_config,
    _provide_adbc_contract_driver,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
    from sqlspec.adapters.adbc.adk import AdbcADKStore
    from sqlspec.adapters.duckdb import DuckDBConfig, DuckDBDriver, DuckDBDriverFeatures
    from sqlspec.adapters.duckdb.adk import DuckDBADKStore
    from sqlspec.adapters.duckdb.litestar import DuckDBStore
else:
    AdbcConfig = import_optional_attr("sqlspec.adapters.adbc", "AdbcConfig")
    AdbcDriver = import_optional_attr("sqlspec.adapters.adbc", "AdbcDriver")
    AdbcADKStore = import_optional_attr("sqlspec.adapters.adbc.adk", "AdbcADKStore")
    DuckDBConfig = import_optional_attr("sqlspec.adapters.duckdb", "DuckDBConfig")
    DuckDBDriver = import_optional_attr("sqlspec.adapters.duckdb", "DuckDBDriver")
    DuckDBDriverFeatures = import_optional_attr("sqlspec.adapters.duckdb", "DuckDBDriverFeatures")
    DuckDBADKStore = import_optional_attr("sqlspec.adapters.duckdb.adk", "DuckDBADKStore")
    DuckDBStore = import_optional_attr("sqlspec.adapters.duckdb.litestar", "DuckDBStore")


@pytest.fixture(scope="session")
def _session_contract_duckdb_config() -> "Generator[DuckDBConfig, None, None]":
    """Provide a session-scoped DuckDB contract database with ``contract_items`` initialized once."""
    pytest.importorskip("duckdb")
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute_script(DUCKDB_CONTRACT_TABLE.create_sql)
        driver.commit()
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def contract_duckdb_driver(_session_contract_duckdb_config: "DuckDBConfig") -> "Generator[DuckDBDriver, None, None]":
    """Provide a clean DuckDB driver backed by the session-scoped contract table."""
    pytest.importorskip("duckdb")
    with _session_contract_duckdb_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, DUCKDB_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, DUCKDB_CONTRACT_TABLE)


@pytest.fixture(scope="session")
def _session_contract_adbc_duckdb_config(
    tmp_path_factory: pytest.TempPathFactory,
) -> "Generator[AdbcConfig, None, None]":
    """Provide a session-scoped ADBC DuckDB config isolated per worker."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    db_path = tmp_path_factory.mktemp("contract_adbc_duckdb") / "contract.duckdb"
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_duckdb.dbapi.connect", "path": str(db_path)})
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def contract_adbc_duckdb_driver(
    _session_contract_adbc_duckdb_config: "AdbcConfig",
) -> "Generator[AdbcDriver, None, None]":
    """Provide a clean ADBC DuckDB driver backed by the session-scoped contract table."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    with _provide_adbc_contract_driver(_session_contract_adbc_duckdb_config, DUCKDB_CONTRACT_TABLE) as driver:
        yield driver


@pytest.fixture
def events_config_duckdb(tmp_path: Path) -> "Callable[..., Any]":
    """Build DuckDB event-channel configs for contract tests."""
    pytest.importorskip("duckdb")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "DuckDBConfig":
        return DuckDBConfig(
            connection_config={"database": str(tmp_path / f"events_{suffix}.duckdb")},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def lifecycle_config_duckdb(tmp_path: Path) -> "Callable[..., DuckDBConfig]":
    """Build fresh DuckDB configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("duckdb")

    def make(
        *,
        pooled: bool = False,
        driver_features: "DuckDBDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "DuckDBConfig":
        connection_config = _lifecycle_connection_config(str(tmp_path / "lifecycle.duckdb"), pooled=pooled)
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return DuckDBConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def migration_config_duckdb(tmp_path: Path) -> "Callable[..., Any]":
    """Build DuckDB configs for migration contract tests."""
    pytest.importorskip("duckdb")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "DuckDBConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return DuckDBConfig(
            connection_config={"database": str(tmp_path / f"mig_{suffix}.duckdb")}, migration_config=migration_config
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_duckdb_store(
    tmp_path_factory: pytest.TempPathFactory,
) -> "AsyncGenerator[DuckDBStore, None]":
    """Provide a session-scoped DuckDB Litestar store with table created once per worker."""
    pytest.importorskip("duckdb")
    pytest.importorskip("litestar")
    db_path = tmp_path_factory.mktemp("contract_duckdb_store") / "store.duckdb"
    config = DuckDBConfig(connection_config={"database": str(db_path)}, extension_config=_STORE_EXTENSION_CONFIG)
    store = DuckDBStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_duckdb_store(_session_contract_duckdb_store: "DuckDBStore") -> "AsyncGenerator[DuckDBStore, None]":
    """Provide a clean DuckDB Litestar store for each contract test."""
    try:
        yield _session_contract_duckdb_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_duckdb_store.delete_all()


@pytest.fixture
def adk_store_duckdb(tmp_path: Path) -> "Callable[..., Any]":
    """Build a fresh DuckDB ADK store with isolated tables per call."""
    pytest.importorskip("duckdb")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = DuckDBConfig(
            connection_config={"database": str(tmp_path / f"adk_{suffix}.duckdb")},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, DuckDBADKStore(config)

    return make


@pytest.fixture
def adk_store_adbc_duckdb(tmp_path: Path) -> "Callable[..., Any]":
    """Build a fresh ADBC DuckDB ADK store with isolated tables per call."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AdbcConfig(
            connection_config={"driver_name": "duckdb", "path": str(tmp_path / f"adk_{suffix}.duckdb")},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        _ensure_adbc_store_driver_available(config)
        return config, AdbcADKStore(config)

    return make


__all__ = (
    "_session_contract_adbc_duckdb_config",
    "_session_contract_duckdb_config",
    "_session_contract_duckdb_store",
    "adk_store_adbc_duckdb",
    "adk_store_duckdb",
    "contract_adbc_duckdb_driver",
    "contract_duckdb_driver",
    "contract_duckdb_store",
    "events_config_duckdb",
    "lifecycle_config_duckdb",
    "migration_config_duckdb",
)
