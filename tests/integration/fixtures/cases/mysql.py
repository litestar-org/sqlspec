"""MySQL-family fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from pytest_databases.docker.mysql import MySQLService

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import MYSQL_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.aiomysql import AiomysqlConfig, AiomysqlDriver, AiomysqlDriverFeatures
    from sqlspec.adapters.aiomysql.adk import AiomysqlADKStore
    from sqlspec.adapters.aiomysql.litestar import AiomysqlStore
    from sqlspec.adapters.asyncmy import AsyncmyConfig, AsyncmyDriver, AsyncmyDriverFeatures
    from sqlspec.adapters.asyncmy.adk import AsyncmyADKStore
    from sqlspec.adapters.asyncmy.litestar import AsyncmyStore
    from sqlspec.adapters.mysqlconnector import (
        MysqlConnectorAsyncConfig,
        MysqlConnectorAsyncDriver,
        MysqlConnectorDriverFeatures,
        MysqlConnectorSyncConfig,
        MysqlConnectorSyncDriver,
    )
    from sqlspec.adapters.mysqlconnector.adk import MysqlConnectorAsyncADKStore, MysqlConnectorSyncADKStore
    from sqlspec.adapters.mysqlconnector.litestar import MysqlConnectorAsyncStore, MysqlConnectorSyncStore
    from sqlspec.adapters.pymysql import PyMysqlConfig, PyMysqlDriver, PyMysqlDriverFeatures
    from sqlspec.adapters.pymysql.adk import PyMysqlADKStore
    from sqlspec.adapters.pymysql.litestar import PyMysqlStore
    from tests.integration.fixtures.mysql import _mysql_connection_config
else:
    AiomysqlConfig = import_optional_attr("sqlspec.adapters.aiomysql", "AiomysqlConfig")
    AiomysqlDriver = import_optional_attr("sqlspec.adapters.aiomysql", "AiomysqlDriver")
    AiomysqlDriverFeatures = import_optional_attr("sqlspec.adapters.aiomysql", "AiomysqlDriverFeatures")
    AiomysqlADKStore = import_optional_attr("sqlspec.adapters.aiomysql.adk", "AiomysqlADKStore")
    AiomysqlStore = import_optional_attr("sqlspec.adapters.aiomysql.litestar", "AiomysqlStore")
    AsyncmyConfig = import_optional_attr("sqlspec.adapters.asyncmy", "AsyncmyConfig")
    AsyncmyDriver = import_optional_attr("sqlspec.adapters.asyncmy", "AsyncmyDriver")
    AsyncmyDriverFeatures = import_optional_attr("sqlspec.adapters.asyncmy", "AsyncmyDriverFeatures")
    AsyncmyADKStore = import_optional_attr("sqlspec.adapters.asyncmy.adk", "AsyncmyADKStore")
    AsyncmyStore = import_optional_attr("sqlspec.adapters.asyncmy.litestar", "AsyncmyStore")
    MysqlConnectorAsyncConfig = import_optional_attr("sqlspec.adapters.mysqlconnector", "MysqlConnectorAsyncConfig")
    MysqlConnectorAsyncDriver = import_optional_attr("sqlspec.adapters.mysqlconnector", "MysqlConnectorAsyncDriver")
    MysqlConnectorDriverFeatures = import_optional_attr(
        "sqlspec.adapters.mysqlconnector", "MysqlConnectorDriverFeatures"
    )
    MysqlConnectorSyncConfig = import_optional_attr("sqlspec.adapters.mysqlconnector", "MysqlConnectorSyncConfig")
    MysqlConnectorSyncDriver = import_optional_attr("sqlspec.adapters.mysqlconnector", "MysqlConnectorSyncDriver")
    MysqlConnectorAsyncADKStore = import_optional_attr(
        "sqlspec.adapters.mysqlconnector.adk", "MysqlConnectorAsyncADKStore"
    )
    MysqlConnectorSyncADKStore = import_optional_attr(
        "sqlspec.adapters.mysqlconnector.adk", "MysqlConnectorSyncADKStore"
    )
    MysqlConnectorAsyncStore = import_optional_attr(
        "sqlspec.adapters.mysqlconnector.litestar", "MysqlConnectorAsyncStore"
    )
    MysqlConnectorSyncStore = import_optional_attr(
        "sqlspec.adapters.mysqlconnector.litestar", "MysqlConnectorSyncStore"
    )
    PyMysqlConfig = import_optional_attr("sqlspec.adapters.pymysql", "PyMysqlConfig")
    PyMysqlDriver = import_optional_attr("sqlspec.adapters.pymysql", "PyMysqlDriver")
    PyMysqlDriverFeatures = import_optional_attr("sqlspec.adapters.pymysql", "PyMysqlDriverFeatures")
    PyMysqlADKStore = import_optional_attr("sqlspec.adapters.pymysql.adk", "PyMysqlADKStore")
    PyMysqlStore = import_optional_attr("sqlspec.adapters.pymysql.litestar", "PyMysqlStore")
    _mysql_connection_config = import_optional_attr("tests.integration.fixtures.mysql", "_mysql_connection_config")


@pytest.fixture
def contract_mysqlconnector_sync_driver(
    mysqlconnector_sync_config: "MysqlConnectorSyncConfig",
) -> "Generator[MysqlConnectorSyncDriver, None, None]":
    """Provide a clean mysql-connector sync driver backed by the worker's contract table."""
    pytest.importorskip("mysql.connector")
    with mysqlconnector_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, MYSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, MYSQL_CONTRACT_TABLE)


@pytest.fixture
def contract_pymysql_driver(pymysql_config: "PyMysqlConfig") -> "Generator[PyMysqlDriver, None, None]":
    """Provide a clean PyMySQL driver backed by the worker's contract table."""
    pytest.importorskip("pymysql")
    with pymysql_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, MYSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, MYSQL_CONTRACT_TABLE)


@pytest.fixture
async def contract_aiomysql_driver(aiomysql_config: "AiomysqlConfig") -> "AsyncGenerator[AiomysqlDriver, None]":
    """Provide a clean aiomysql driver backed by the worker's contract table."""
    pytest.importorskip("aiomysql")
    async with aiomysql_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)


@pytest.fixture
async def contract_asyncmy_driver(asyncmy_config: "AsyncmyConfig") -> "AsyncGenerator[AsyncmyDriver, None]":
    """Provide a clean AsyncMy driver backed by the worker's contract table."""
    pytest.importorskip("asyncmy")
    async with asyncmy_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)


@pytest.fixture
async def contract_mysqlconnector_async_driver(
    mysqlconnector_async_config: "MysqlConnectorAsyncConfig",
) -> "AsyncGenerator[MysqlConnectorAsyncDriver, None]":
    """Provide a clean mysql-connector async driver backed by the worker's contract table."""
    pytest.importorskip("mysql.connector")
    async with mysqlconnector_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, MYSQL_CONTRACT_TABLE)


@pytest.fixture
def events_config_pymysql(mysql_service: MySQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build PyMySQL event-channel configs for contract tests."""
    pytest.importorskip("pymysql")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "PyMysqlConfig":
        return PyMysqlConfig(
            connection_config=_mysql_connection_config(mysql_service),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_asyncmy(mysql_service: MySQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build AsyncMy event-channel configs for contract tests."""
    pytest.importorskip("asyncmy")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "AsyncmyConfig":
        return AsyncmyConfig(
            connection_config=_mysql_connection_config(mysql_service),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_aiomysql(mysql_service: MySQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build aiomysql event-channel configs for contract tests."""
    pytest.importorskip("aiomysql")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "AiomysqlConfig":
        return AiomysqlConfig(
            connection_config=_mysql_connection_config(mysql_service, database_key="db"),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_mysqlconnector_async(mysql_service: MySQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build mysql-connector async event-channel configs for contract tests."""
    pytest.importorskip("mysql.connector")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "MysqlConnectorAsyncConfig":
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        return MysqlConnectorAsyncConfig(
            connection_config=connection_config,
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def lifecycle_config_aiomysql(mysql_service: MySQLService) -> "Callable[..., AiomysqlConfig]":
    """Build fresh aiomysql configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("aiomysql")

    def make(
        *,
        pooled: bool = False,
        driver_features: "AiomysqlDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "AiomysqlConfig":
        connection_config = _mysql_connection_config(mysql_service, database_key="db")
        if pooled:
            connection_config.update({"minsize": 2, "maxsize": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return AiomysqlConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_asyncmy(mysql_service: MySQLService) -> "Callable[..., AsyncmyConfig]":
    """Build fresh asyncmy configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("asyncmy")

    def make(
        *,
        pooled: bool = False,
        driver_features: "AsyncmyDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "AsyncmyConfig":
        connection_config = _mysql_connection_config(mysql_service)
        if pooled:
            connection_config.update({"minsize": 2, "maxsize": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return AsyncmyConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_mysqlconnector_sync(mysql_service: MySQLService) -> "Callable[..., MysqlConnectorSyncConfig]":
    """Build fresh mysql-connector sync configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("mysql.connector")

    def make(
        *,
        pooled: bool = False,
        driver_features: "MysqlConnectorDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "MysqlConnectorSyncConfig":
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        if pooled:
            connection_config["pool_size"] = 5
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return MysqlConnectorSyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_mysqlconnector_async(mysql_service: MySQLService) -> "Callable[..., MysqlConnectorAsyncConfig]":
    """Build fresh mysql-connector async configs for the connection-hook lifecycle contract (no pooling)."""
    pytest.importorskip("mysql.connector")

    def make(
        *, pooled: bool = False, driver_features: "MysqlConnectorDriverFeatures | None" = None
    ) -> "MysqlConnectorAsyncConfig":
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        if driver_features is None:
            return MysqlConnectorAsyncConfig(connection_config=connection_config)
        return MysqlConnectorAsyncConfig(connection_config=connection_config, driver_features=driver_features)

    return make


@pytest.fixture
def lifecycle_config_pymysql(mysql_service: MySQLService) -> "Callable[..., PyMysqlConfig]":
    """Build fresh PyMySQL configs for the pooling/connection-hook lifecycle contracts (thread-local pool)."""
    pytest.importorskip("pymysql")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PyMysqlDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "PyMysqlConfig":
        connection_config = _mysql_connection_config(mysql_service)
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return PyMysqlConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def migration_config_pymysql(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build PyMySQL configs for migration contract tests."""
    pytest.importorskip("pymysql")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "PyMysqlConfig":
        return PyMysqlConfig(
            connection_config=_mysql_connection_config(mysql_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_asyncmy(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build AsyncMy configs for migration contract tests."""
    pytest.importorskip("asyncmy")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "AsyncmyConfig":
        return AsyncmyConfig(
            connection_config=_mysql_connection_config(mysql_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_aiomysql(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build aiomysql configs for migration contract tests."""
    pytest.importorskip("aiomysql")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "AiomysqlConfig":
        return AiomysqlConfig(
            connection_config=_mysql_connection_config(mysql_service, database_key="db"),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_mysqlconnector_async(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build mysql-connector async configs for migration contract tests."""
    pytest.importorskip("mysql.connector")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "MysqlConnectorAsyncConfig":
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        return MysqlConnectorAsyncConfig(
            connection_config=connection_config,
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_aiomysql_store(mysql_service: MySQLService) -> "AsyncGenerator[AiomysqlStore, None]":
    """Provide a session-scoped aiomysql Litestar store with table created once per worker."""
    pytest.importorskip("aiomysql")
    pytest.importorskip("litestar")
    config = AiomysqlConfig(
        connection_config=_mysql_connection_config(mysql_service, database_key="db"),
        extension_config=_STORE_EXTENSION_CONFIG,
    )
    store = AiomysqlStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_aiomysql_store(
    _session_contract_aiomysql_store: "AiomysqlStore",
) -> "AsyncGenerator[AiomysqlStore, None]":
    """Provide a clean aiomysql Litestar store for each contract test."""
    try:
        yield _session_contract_aiomysql_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_aiomysql_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_asyncmy_store(mysql_service: MySQLService) -> "AsyncGenerator[AsyncmyStore, None]":
    """Provide a session-scoped asyncmy Litestar store with table created once per worker."""
    pytest.importorskip("asyncmy")
    pytest.importorskip("litestar")
    config = AsyncmyConfig(
        connection_config=_mysql_connection_config(mysql_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = AsyncmyStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_asyncmy_store(
    _session_contract_asyncmy_store: "AsyncmyStore",
) -> "AsyncGenerator[AsyncmyStore, None]":
    """Provide a clean asyncmy Litestar store for each contract test."""
    try:
        yield _session_contract_asyncmy_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_asyncmy_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_mysqlconnector_async_store(
    mysql_service: MySQLService,
) -> "AsyncGenerator[MysqlConnectorAsyncStore, None]":
    """Provide a session-scoped mysql-connector async Litestar store with table created once per worker."""
    pytest.importorskip("mysql.connector")
    pytest.importorskip("litestar")
    connection_config = _mysql_connection_config(mysql_service)
    connection_config["use_pure"] = True
    connection_config["pool_size"] = 16
    config = MysqlConnectorAsyncConfig(connection_config=connection_config, extension_config=_STORE_EXTENSION_CONFIG)
    store = MysqlConnectorAsyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_mysqlconnector_async_store(
    _session_contract_mysqlconnector_async_store: "MysqlConnectorAsyncStore",
) -> "AsyncGenerator[MysqlConnectorAsyncStore, None]":
    """Provide a clean mysql-connector async Litestar store for each contract test."""
    try:
        yield _session_contract_mysqlconnector_async_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_mysqlconnector_async_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_mysqlconnector_sync_store(
    mysql_service: MySQLService,
) -> "AsyncGenerator[MysqlConnectorSyncStore, None]":
    """Provide a session-scoped mysql-connector sync Litestar store with table created once per worker."""
    pytest.importorskip("mysql.connector")
    pytest.importorskip("litestar")
    connection_config = _mysql_connection_config(mysql_service)
    connection_config["use_pure"] = True
    connection_config["pool_size"] = 16
    config = MysqlConnectorSyncConfig(connection_config=connection_config, extension_config=_STORE_EXTENSION_CONFIG)
    store = MysqlConnectorSyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_mysqlconnector_sync_store(
    _session_contract_mysqlconnector_sync_store: "MysqlConnectorSyncStore",
) -> "AsyncGenerator[MysqlConnectorSyncStore, None]":
    """Provide a clean mysql-connector sync Litestar store for each contract test."""
    try:
        yield _session_contract_mysqlconnector_sync_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_mysqlconnector_sync_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_pymysql_store(mysql_service: MySQLService) -> "AsyncGenerator[PyMysqlStore, None]":
    """Provide a session-scoped PyMySQL Litestar store with table created once per worker."""
    pytest.importorskip("pymysql")
    pytest.importorskip("litestar")
    config = PyMysqlConfig(
        connection_config=_mysql_connection_config(mysql_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = PyMysqlStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_pymysql_store(
    _session_contract_pymysql_store: "PyMysqlStore",
) -> "AsyncGenerator[PyMysqlStore, None]":
    """Provide a clean PyMySQL Litestar store for each contract test."""
    try:
        yield _session_contract_pymysql_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_pymysql_store.delete_all()


@pytest.fixture
def adk_store_aiomysql(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build a fresh aiomysql ADK store with isolated tables per call."""
    pytest.importorskip("aiomysql")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AiomysqlConfig(
            connection_config=_mysql_connection_config(mysql_service, database_key="db"),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, AiomysqlADKStore(config)

    return make


@pytest.fixture
def adk_store_asyncmy(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build a fresh asyncmy ADK store with isolated tables per call."""
    pytest.importorskip("asyncmy")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AsyncmyConfig(
            connection_config=_mysql_connection_config(mysql_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, AsyncmyADKStore(config)

    return make


@pytest.fixture
def adk_store_mysqlconnector_async(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build a fresh mysql-connector async ADK store with isolated tables per call."""
    pytest.importorskip("mysql.connector")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        connection_config["pool_size"] = 10
        config = MysqlConnectorAsyncConfig(
            connection_config=connection_config,
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, MysqlConnectorAsyncADKStore(config)

    return make


@pytest.fixture
def adk_store_mysqlconnector_sync(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build a fresh mysql-connector sync ADK store with isolated tables per call."""
    pytest.importorskip("mysql.connector")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        connection_config = _mysql_connection_config(mysql_service)
        connection_config["use_pure"] = True
        connection_config["pool_size"] = 10
        config = MysqlConnectorSyncConfig(
            connection_config=connection_config,
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, MysqlConnectorSyncADKStore(config)

    return make


@pytest.fixture
def adk_store_pymysql(mysql_service: MySQLService) -> "Callable[..., Any]":
    """Build a fresh PyMySQL ADK store with isolated tables per call."""
    pytest.importorskip("pymysql")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = PyMysqlConfig(
            connection_config=_mysql_connection_config(mysql_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, PyMysqlADKStore(config)

    return make


__all__ = (
    "_session_contract_aiomysql_store",
    "_session_contract_asyncmy_store",
    "_session_contract_mysqlconnector_async_store",
    "_session_contract_mysqlconnector_sync_store",
    "_session_contract_pymysql_store",
    "adk_store_aiomysql",
    "adk_store_asyncmy",
    "adk_store_mysqlconnector_async",
    "adk_store_mysqlconnector_sync",
    "adk_store_pymysql",
    "contract_aiomysql_driver",
    "contract_aiomysql_store",
    "contract_asyncmy_driver",
    "contract_asyncmy_store",
    "contract_mysqlconnector_async_driver",
    "contract_mysqlconnector_async_store",
    "contract_mysqlconnector_sync_driver",
    "contract_mysqlconnector_sync_store",
    "contract_pymysql_driver",
    "contract_pymysql_store",
    "events_config_aiomysql",
    "events_config_asyncmy",
    "events_config_mysqlconnector_async",
    "events_config_pymysql",
    "lifecycle_config_aiomysql",
    "lifecycle_config_asyncmy",
    "lifecycle_config_mysqlconnector_async",
    "lifecycle_config_mysqlconnector_sync",
    "lifecycle_config_pymysql",
    "migration_config_aiomysql",
    "migration_config_asyncmy",
    "migration_config_mysqlconnector_async",
    "migration_config_pymysql",
)
