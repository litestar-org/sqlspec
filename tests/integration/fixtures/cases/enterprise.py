"""Enterprise and cloud-warehouse fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import (
    DATABRICKS_CONTRACT_TABLE,
    DB2_CONTRACT_TABLE,
    DUCKDB_CONTRACT_TABLE,
    SQLANYWHERE_CONTRACT_TABLE,
    SYBASE_CONTRACT_TABLE,
    TERADATA_CONTRACT_TABLE,
)
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
    _provide_adbc_contract_driver,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
    from sqlspec.adapters.databricks import DatabricksConfig, DatabricksDriver, DatabricksDriverFeatures
    from sqlspec.adapters.pydrda import (
        PydrdaAsyncConfig,
        PydrdaAsyncDriver,
        PydrdaDriverFeatures,
        PydrdaSyncConfig,
        PydrdaSyncDriver,
    )
    from sqlspec.adapters.pydrda.adk import PydrdaAsyncADKStore, PydrdaSyncADKStore
    from sqlspec.adapters.pydrda.litestar import PydrdaAsyncStore, PydrdaSyncStore
    from sqlspec.adapters.snowflake import SnowflakeConfig, SnowflakeDriver
    from sqlspec.adapters.sqlanywhere import SqlanywhereConfig, SqlanywhereDriver, SqlanywhereDriverFeatures
    from sqlspec.adapters.sybase import SybaseConfig, SybaseDriver, SybaseDriverFeatures
    from sqlspec.adapters.teradata import TeradataConfig, TeradataDriver, TeradataDriverFeatures
else:
    AdbcConfig = import_optional_attr("sqlspec.adapters.adbc", "AdbcConfig")
    AdbcDriver = import_optional_attr("sqlspec.adapters.adbc", "AdbcDriver")
    DatabricksConfig = import_optional_attr("sqlspec.adapters.databricks", "DatabricksConfig")
    DatabricksDriver = import_optional_attr("sqlspec.adapters.databricks", "DatabricksDriver")
    DatabricksDriverFeatures = import_optional_attr("sqlspec.adapters.databricks", "DatabricksDriverFeatures")
    PydrdaAsyncConfig = import_optional_attr("sqlspec.adapters.pydrda", "PydrdaAsyncConfig")
    PydrdaAsyncDriver = import_optional_attr("sqlspec.adapters.pydrda", "PydrdaAsyncDriver")
    PydrdaDriverFeatures = import_optional_attr("sqlspec.adapters.pydrda", "PydrdaDriverFeatures")
    PydrdaSyncConfig = import_optional_attr("sqlspec.adapters.pydrda", "PydrdaSyncConfig")
    PydrdaSyncDriver = import_optional_attr("sqlspec.adapters.pydrda", "PydrdaSyncDriver")
    PydrdaAsyncADKStore = import_optional_attr("sqlspec.adapters.pydrda.adk", "PydrdaAsyncADKStore")
    PydrdaSyncADKStore = import_optional_attr("sqlspec.adapters.pydrda.adk", "PydrdaSyncADKStore")
    PydrdaAsyncStore = import_optional_attr("sqlspec.adapters.pydrda.litestar", "PydrdaAsyncStore")
    PydrdaSyncStore = import_optional_attr("sqlspec.adapters.pydrda.litestar", "PydrdaSyncStore")
    SnowflakeConfig = import_optional_attr("sqlspec.adapters.snowflake", "SnowflakeConfig")
    SnowflakeDriver = import_optional_attr("sqlspec.adapters.snowflake", "SnowflakeDriver")
    SqlanywhereConfig = import_optional_attr("sqlspec.adapters.sqlanywhere", "SqlanywhereConfig")
    SqlanywhereDriver = import_optional_attr("sqlspec.adapters.sqlanywhere", "SqlanywhereDriver")
    SqlanywhereDriverFeatures = import_optional_attr("sqlspec.adapters.sqlanywhere", "SqlanywhereDriverFeatures")
    SybaseConfig = import_optional_attr("sqlspec.adapters.sybase", "SybaseConfig")
    SybaseDriver = import_optional_attr("sqlspec.adapters.sybase", "SybaseDriver")
    SybaseDriverFeatures = import_optional_attr("sqlspec.adapters.sybase", "SybaseDriverFeatures")
    TeradataConfig = import_optional_attr("sqlspec.adapters.teradata", "TeradataConfig")
    TeradataDriver = import_optional_attr("sqlspec.adapters.teradata", "TeradataDriver")
    TeradataDriverFeatures = import_optional_attr("sqlspec.adapters.teradata", "TeradataDriverFeatures")


def _config_options(driver_features: object | None, connection_instance: object | None) -> "dict[str, Any]":
    options: dict[str, Any] = {}
    if driver_features is not None:
        options["driver_features"] = driver_features
    if connection_instance is not None:
        options["connection_instance"] = connection_instance
    return options


@pytest.fixture
def contract_pydrda_sync_driver(pydrda_sync_config: "PydrdaSyncConfig") -> "Generator[PydrdaSyncDriver, None, None]":
    """Provide a clean pyDRDA sync driver backed by the session's contract table."""
    pytest.importorskip("drda")
    with pydrda_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, DB2_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, DB2_CONTRACT_TABLE)


@pytest.fixture
async def contract_pydrda_async_driver(
    pydrda_async_config: "PydrdaAsyncConfig",
) -> "AsyncGenerator[PydrdaAsyncDriver, None]":
    """Provide a clean pyDRDA async driver backed by the session's contract table."""
    pytest.importorskip("drda")
    async with pydrda_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, DB2_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, DB2_CONTRACT_TABLE)


@pytest.fixture
def lifecycle_config_pydrda_sync(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., PydrdaSyncConfig]":
    """Build fresh pyDRDA sync configs for lifecycle contract tests."""
    pytest.importorskip("drda")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PydrdaDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "PydrdaSyncConfig":
        return PydrdaSyncConfig(
            connection_config=dict(pydrda_connection_config), **_config_options(driver_features, connection_instance)
        )

    return make


@pytest.fixture
def lifecycle_config_pydrda_async(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., PydrdaAsyncConfig]":
    """Build fresh pyDRDA async configs for lifecycle contract tests."""
    pytest.importorskip("drda")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PydrdaDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "PydrdaAsyncConfig":
        return PydrdaAsyncConfig(
            connection_config=dict(pydrda_connection_config), **_config_options(driver_features, connection_instance)
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_pydrda_sync_store(
    pydrda_connection_config: "dict[str, Any]",
) -> "AsyncGenerator[PydrdaSyncStore, None]":
    """Provide a session-scoped pyDRDA sync Litestar store with table created once per worker."""
    pytest.importorskip("drda")
    pytest.importorskip("litestar")
    config = PydrdaSyncConfig(
        connection_config=dict(pydrda_connection_config), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = PydrdaSyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_pydrda_sync_store(
    _session_contract_pydrda_sync_store: "PydrdaSyncStore",
) -> "AsyncGenerator[PydrdaSyncStore, None]":
    """Provide a clean pyDRDA sync Litestar store for each contract test."""
    try:
        yield _session_contract_pydrda_sync_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_pydrda_sync_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_pydrda_async_store(
    pydrda_connection_config: "dict[str, Any]",
) -> "AsyncGenerator[PydrdaAsyncStore, None]":
    """Provide a session-scoped pyDRDA async Litestar store with table created once per worker."""
    pytest.importorskip("drda")
    pytest.importorskip("litestar")
    config = PydrdaAsyncConfig(
        connection_config=dict(pydrda_connection_config), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = PydrdaAsyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_pydrda_async_store(
    _session_contract_pydrda_async_store: "PydrdaAsyncStore",
) -> "AsyncGenerator[PydrdaAsyncStore, None]":
    """Provide a clean pyDRDA async Litestar store for each contract test."""
    try:
        yield _session_contract_pydrda_async_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_pydrda_async_store.delete_all()


@pytest.fixture
def adk_store_pydrda_sync(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build a fresh pyDRDA sync ADK store with isolated tables per call."""
    pytest.importorskip("drda")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        config = PydrdaSyncConfig(
            connection_config=dict(pydrda_connection_config),
            extension_config=_adk_extension_config(uuid4().hex[:8], owner_id_column=owner_id_column),
        )
        return config, PydrdaSyncADKStore(config)

    return make


@pytest.fixture
def adk_store_pydrda_async(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build a fresh pyDRDA async ADK store with isolated tables per call."""
    pytest.importorskip("drda")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        config = PydrdaAsyncConfig(
            connection_config=dict(pydrda_connection_config),
            extension_config=_adk_extension_config(uuid4().hex[:8], owner_id_column=owner_id_column),
        )
        return config, PydrdaAsyncADKStore(config)

    return make


@pytest.fixture
def events_config_pydrda_sync(pydrda_connection_config: "dict[str, Any]", tmp_path: Path) -> "Callable[..., Any]":
    """Build pyDRDA sync event-channel configs for contract tests."""
    pytest.importorskip("drda")

    def make(*, extension_config: "dict[str, Any]", suffix: str) -> "PydrdaSyncConfig":
        return PydrdaSyncConfig(
            connection_config=dict(pydrda_connection_config),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_pydrda_async(pydrda_connection_config: "dict[str, Any]", tmp_path: Path) -> "Callable[..., Any]":
    """Build pyDRDA async event-channel configs for contract tests."""
    pytest.importorskip("drda")

    def make(*, extension_config: "dict[str, Any]", suffix: str) -> "PydrdaAsyncConfig":
        return PydrdaAsyncConfig(
            connection_config=dict(pydrda_connection_config),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def migration_config_pydrda_sync(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build pyDRDA sync configs for migration contract tests."""
    pytest.importorskip("drda")

    def make(
        *, script_location: str, version_table_name: str, suffix: str, extension_config: "dict[str, Any] | None" = None
    ) -> "PydrdaSyncConfig":
        extra: dict[str, Any] = {}
        if extension_config is not None:
            extra["extension_config"] = extension_config
        return PydrdaSyncConfig(
            connection_config=dict(pydrda_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
            **extra,
        )

    return make


@pytest.fixture
def migration_config_pydrda_async(pydrda_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build pyDRDA async configs for migration contract tests."""
    pytest.importorskip("drda")

    def make(
        *, script_location: str, version_table_name: str, suffix: str, extension_config: "dict[str, Any] | None" = None
    ) -> "PydrdaAsyncConfig":
        extra: dict[str, Any] = {}
        if extension_config is not None:
            extra["extension_config"] = extension_config
        return PydrdaAsyncConfig(
            connection_config=dict(pydrda_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
            **extra,
        )

    return make


@pytest.fixture
def contract_snowflake_driver(snowflake_live_config: "SnowflakeConfig") -> "Generator[SnowflakeDriver, None, None]":
    """Provide a fresh live Snowflake driver with a clean contract_items table."""
    pytest.importorskip("snowflake.connector")
    with snowflake_live_config.provide_session() as driver:
        driver.execute_script("DROP TABLE IF EXISTS contract_items")
        driver.execute_script(DUCKDB_CONTRACT_TABLE.create_sql)
        with contextlib.suppress(Exception):
            driver.commit()
        yield driver
        with contextlib.suppress(Exception):
            driver.rollback()
        with contextlib.suppress(Exception):
            driver.execute_script("DROP TABLE IF EXISTS contract_items")
            driver.commit()


@pytest.fixture
def contract_adbc_gizmosql_duckdb_driver(adbc_gizmosql_config: "AdbcConfig") -> "Generator[AdbcDriver, None, None]":
    """Provide a fresh GizmoSQL DuckDB ADBC driver for contract tests."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    with _provide_adbc_contract_driver(adbc_gizmosql_config, DUCKDB_CONTRACT_TABLE) as driver:
        yield driver


@pytest.fixture
def migration_config_adbc_gizmosql_duckdb(adbc_gizmosql_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build GizmoSQL DuckDB ADBC configs for migration contract tests."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "AdbcConfig":
        return AdbcConfig(
            connection_config=dict(adbc_gizmosql_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def contract_databricks_driver(databricks_live_config: "DatabricksConfig") -> "Generator[DatabricksDriver, None, None]":
    """Provide a fresh Databricks SQL Warehouse driver for contract tests."""
    pytest.importorskip("databricks.sql")
    with databricks_live_config.provide_session() as driver:
        driver.execute_script("DROP TABLE IF EXISTS contract_items")
        driver.execute_script(DATABRICKS_CONTRACT_TABLE.create_sql)
        yield driver
        with contextlib.suppress(Exception):
            driver.execute_script("DROP TABLE IF EXISTS contract_items")


@pytest.fixture
def lifecycle_config_databricks(
    databricks_live_connection_config: "dict[str, Any]",
) -> "Callable[..., DatabricksConfig]":
    """Build fresh Databricks configs for lifecycle contract tests."""
    pytest.importorskip("databricks.sql")

    def make(
        *,
        pooled: bool = False,
        driver_features: "DatabricksDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "DatabricksConfig":
        return DatabricksConfig(
            connection_config=dict(databricks_live_connection_config),
            **_config_options(driver_features, connection_instance),
        )

    return make


@pytest.fixture
def contract_teradata_driver(teradata_config: "TeradataConfig") -> "Generator[TeradataDriver, None, None]":
    """Provide a fresh Teradata Vantage driver for contract tests."""
    pytest.importorskip("teradatasql")
    with teradata_config.provide_session() as driver:
        with contextlib.suppress(Exception):
            driver.execute_script("DROP TABLE contract_items")
            driver.commit()
        driver.execute_script(TERADATA_CONTRACT_TABLE.create_sql)
        driver.commit()
        yield driver
        with contextlib.suppress(Exception):
            driver.rollback()
        with contextlib.suppress(Exception):
            driver.execute_script("DROP TABLE contract_items")
            driver.commit()


@pytest.fixture
def lifecycle_config_teradata(teradata_connection_params: "dict[str, Any]") -> "Callable[..., TeradataConfig]":
    """Build fresh Teradata Vantage configs for lifecycle contract tests."""
    pytest.importorskip("teradatasql")

    def make(
        *,
        pooled: bool = False,
        driver_features: "TeradataDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "TeradataConfig":
        return TeradataConfig(
            connection_config=dict(teradata_connection_params), **_config_options(driver_features, connection_instance)
        )

    return make


@pytest.fixture
def migration_config_teradata(teradata_connection_params: "dict[str, Any]") -> "Callable[..., Any]":
    """Build Teradata Vantage configs for migration contract tests."""
    pytest.importorskip("teradatasql")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "TeradataConfig":
        return TeradataConfig(
            connection_config=dict(teradata_connection_params),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def contract_sqlanywhere_driver(sqlanywhere_config: "SqlanywhereConfig") -> "Generator[SqlanywhereDriver, None, None]":
    """Provide a fresh SAP SQL Anywhere driver for contract tests."""
    pytest.importorskip("sqlanydb")
    with sqlanywhere_config.provide_session() as driver:
        driver.execute_script("DROP TABLE IF EXISTS contract_items")
        driver.execute_script(SQLANYWHERE_CONTRACT_TABLE.create_sql)
        driver.commit()
        yield driver
        with contextlib.suppress(Exception):
            driver.rollback()
        driver.execute_script("DROP TABLE IF EXISTS contract_items")
        driver.commit()


@pytest.fixture
def lifecycle_config_sqlanywhere(sqlanywhere_connection_config: "dict[str, Any]") -> "Callable[..., SqlanywhereConfig]":
    """Build fresh SAP SQL Anywhere configs for lifecycle contract tests."""
    pytest.importorskip("sqlanydb")

    def make(
        *,
        pooled: bool = False,
        driver_features: "SqlanywhereDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "SqlanywhereConfig":
        return SqlanywhereConfig(
            connection_config=dict(sqlanywhere_connection_config),
            **_config_options(driver_features, connection_instance),
        )

    return make


@pytest.fixture
def migration_config_sqlanywhere(sqlanywhere_connection_config: "dict[str, Any]") -> "Callable[..., Any]":
    """Build SAP SQL Anywhere configs for migration contract tests."""
    pytest.importorskip("sqlanydb")

    def make(
        *, script_location: str, version_table_name: str, suffix: str, extension_config: "dict[str, Any] | None" = None
    ) -> "SqlanywhereConfig":
        extra: dict[str, Any] = {}
        if extension_config is not None:
            extra["extension_config"] = extension_config
        return SqlanywhereConfig(
            connection_config=dict(sqlanywhere_connection_config),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
            **extra,
        )

    return make


@pytest.fixture
def contract_sybase_driver(sybase_config: "SybaseConfig") -> "Generator[SybaseDriver, None, None]":
    """Provide a fresh SAP Sybase ASE driver for contract tests."""
    pytest.importorskip("pymssql")
    with sybase_config.provide_session() as driver:
        driver.execute_script("IF OBJECT_ID('contract_items') IS NOT NULL DROP TABLE contract_items")
        driver.execute_script(SYBASE_CONTRACT_TABLE.create_sql)
        yield driver
        with contextlib.suppress(Exception):
            driver.rollback()
        with contextlib.suppress(Exception):
            driver.execute_script("IF OBJECT_ID('contract_items') IS NOT NULL DROP TABLE contract_items")


@pytest.fixture
def lifecycle_config_sybase(sybase_connection_config: "dict[str, Any]") -> "Callable[..., SybaseConfig]":
    """Build fresh SAP Sybase ASE configs for lifecycle contract tests."""
    pytest.importorskip("pymssql")

    def make(
        *,
        pooled: bool = False,
        driver_features: "SybaseDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "SybaseConfig":
        return SybaseConfig(
            connection_config=dict(sybase_connection_config), **_config_options(driver_features, connection_instance)
        )

    return make


__all__ = (
    "_session_contract_pydrda_async_store",
    "_session_contract_pydrda_sync_store",
    "adk_store_pydrda_async",
    "adk_store_pydrda_sync",
    "contract_adbc_gizmosql_duckdb_driver",
    "contract_databricks_driver",
    "contract_pydrda_async_driver",
    "contract_pydrda_async_store",
    "contract_pydrda_sync_driver",
    "contract_pydrda_sync_store",
    "contract_snowflake_driver",
    "contract_sqlanywhere_driver",
    "contract_sybase_driver",
    "contract_teradata_driver",
    "events_config_pydrda_async",
    "events_config_pydrda_sync",
    "lifecycle_config_databricks",
    "lifecycle_config_pydrda_async",
    "lifecycle_config_pydrda_sync",
    "lifecycle_config_sqlanywhere",
    "lifecycle_config_sybase",
    "lifecycle_config_teradata",
    "migration_config_adbc_gizmosql_duckdb",
    "migration_config_pydrda_async",
    "migration_config_pydrda_sync",
    "migration_config_sqlanywhere",
    "migration_config_teradata",
)
