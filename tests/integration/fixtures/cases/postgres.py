"""PostgreSQL and CockroachDB fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from pytest_databases.docker.cockroachdb import CockroachDBService
from pytest_databases.types import PostgresServiceProtocol

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._postgres_extension_cases import (
    PostgresExtensionCase,
    PostgresExtensionCaseContext,
)
from tests.integration.adapters._shared._schema import POSTGRES_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _adk_extension_config,
    _ensure_adbc_store_driver_available,
    _ensure_contract_table_async,
    _ensure_contract_table_sync,
    _events_migration_config,
    _provide_adbc_contract_driver,
)
from tests.integration.fixtures.cockroach import _cockroach_asyncpg_connection_config, _cockroach_conninfo
from tests.integration.fixtures.postgres import (
    _adbc_postgres_uri,
    _postgres_connection_config,
    _postgres_conninfo,
    _psqlpy_dsn,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
    from sqlspec.adapters.adbc.adk import AdbcADKStore
    from sqlspec.adapters.adbc.litestar import AdbcStore
    from sqlspec.adapters.asyncpg import AsyncpgConfig, AsyncpgDriver, AsyncpgDriverFeatures
    from sqlspec.adapters.asyncpg.adk import AsyncpgADKStore
    from sqlspec.adapters.asyncpg.litestar import AsyncpgStore
    from sqlspec.adapters.cockroach_asyncpg import (
        CockroachAsyncpgConfig,
        CockroachAsyncpgDriver,
        CockroachAsyncpgDriverFeatures,
    )
    from sqlspec.adapters.cockroach_asyncpg.adk import CockroachAsyncpgADKStore
    from sqlspec.adapters.cockroach_psycopg import (
        CockroachPsycopgAsyncConfig,
        CockroachPsycopgAsyncDriver,
        CockroachPsycopgDriverFeatures,
        CockroachPsycopgSyncConfig,
        CockroachPsycopgSyncDriver,
    )
    from sqlspec.adapters.cockroach_psycopg.adk import CockroachPsycopgAsyncADKStore, CockroachPsycopgSyncADKStore
    from sqlspec.adapters.psqlpy import PsqlpyConfig, PsqlpyDriver, PsqlpyDriverFeatures, PsqlpyPoolParams
    from sqlspec.adapters.psqlpy.adk import PsqlpyADKStore
    from sqlspec.adapters.psqlpy.litestar import PsqlpyStore
    from sqlspec.adapters.psycopg import (
        PsycopgAsyncConfig,
        PsycopgAsyncDriver,
        PsycopgDriverFeatures,
        PsycopgSyncConfig,
        PsycopgSyncDriver,
    )
    from sqlspec.adapters.psycopg.adk import PsycopgAsyncADKStore, PsycopgSyncADKStore
    from sqlspec.adapters.psycopg.litestar import PsycopgAsyncStore, PsycopgSyncStore
else:
    AdbcConfig = import_optional_attr("sqlspec.adapters.adbc", "AdbcConfig")
    AdbcDriver = import_optional_attr("sqlspec.adapters.adbc", "AdbcDriver")
    AdbcADKStore = import_optional_attr("sqlspec.adapters.adbc.adk", "AdbcADKStore")
    AdbcStore = import_optional_attr("sqlspec.adapters.adbc.litestar", "AdbcStore")
    AsyncpgConfig = import_optional_attr("sqlspec.adapters.asyncpg", "AsyncpgConfig")
    AsyncpgDriver = import_optional_attr("sqlspec.adapters.asyncpg", "AsyncpgDriver")
    AsyncpgDriverFeatures = import_optional_attr("sqlspec.adapters.asyncpg", "AsyncpgDriverFeatures")
    AsyncpgADKStore = import_optional_attr("sqlspec.adapters.asyncpg.adk", "AsyncpgADKStore")
    AsyncpgStore = import_optional_attr("sqlspec.adapters.asyncpg.litestar", "AsyncpgStore")
    CockroachAsyncpgConfig = import_optional_attr("sqlspec.adapters.cockroach_asyncpg", "CockroachAsyncpgConfig")
    CockroachAsyncpgDriver = import_optional_attr("sqlspec.adapters.cockroach_asyncpg", "CockroachAsyncpgDriver")
    CockroachAsyncpgDriverFeatures = import_optional_attr(
        "sqlspec.adapters.cockroach_asyncpg", "CockroachAsyncpgDriverFeatures"
    )
    CockroachAsyncpgADKStore = import_optional_attr(
        "sqlspec.adapters.cockroach_asyncpg.adk", "CockroachAsyncpgADKStore"
    )
    CockroachPsycopgAsyncConfig = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg", "CockroachPsycopgAsyncConfig"
    )
    CockroachPsycopgAsyncDriver = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg", "CockroachPsycopgAsyncDriver"
    )
    CockroachPsycopgDriverFeatures = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg", "CockroachPsycopgDriverFeatures"
    )
    CockroachPsycopgSyncConfig = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg", "CockroachPsycopgSyncConfig"
    )
    CockroachPsycopgSyncDriver = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg", "CockroachPsycopgSyncDriver"
    )
    CockroachPsycopgAsyncADKStore = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg.adk", "CockroachPsycopgAsyncADKStore"
    )
    CockroachPsycopgSyncADKStore = import_optional_attr(
        "sqlspec.adapters.cockroach_psycopg.adk", "CockroachPsycopgSyncADKStore"
    )
    PsqlpyConfig = import_optional_attr("sqlspec.adapters.psqlpy", "PsqlpyConfig")
    PsqlpyDriver = import_optional_attr("sqlspec.adapters.psqlpy", "PsqlpyDriver")
    PsqlpyDriverFeatures = import_optional_attr("sqlspec.adapters.psqlpy", "PsqlpyDriverFeatures")
    PsqlpyPoolParams = import_optional_attr("sqlspec.adapters.psqlpy", "PsqlpyPoolParams")
    PsqlpyADKStore = import_optional_attr("sqlspec.adapters.psqlpy.adk", "PsqlpyADKStore")
    PsqlpyStore = import_optional_attr("sqlspec.adapters.psqlpy.litestar", "PsqlpyStore")
    PsycopgAsyncConfig = import_optional_attr("sqlspec.adapters.psycopg", "PsycopgAsyncConfig")
    PsycopgAsyncDriver = import_optional_attr("sqlspec.adapters.psycopg", "PsycopgAsyncDriver")
    PsycopgDriverFeatures = import_optional_attr("sqlspec.adapters.psycopg", "PsycopgDriverFeatures")
    PsycopgSyncConfig = import_optional_attr("sqlspec.adapters.psycopg", "PsycopgSyncConfig")
    PsycopgSyncDriver = import_optional_attr("sqlspec.adapters.psycopg", "PsycopgSyncDriver")
    PsycopgAsyncADKStore = import_optional_attr("sqlspec.adapters.psycopg.adk", "PsycopgAsyncADKStore")
    PsycopgSyncADKStore = import_optional_attr("sqlspec.adapters.psycopg.adk", "PsycopgSyncADKStore")
    PsycopgAsyncStore = import_optional_attr("sqlspec.adapters.psycopg.litestar", "PsycopgAsyncStore")
    PsycopgSyncStore = import_optional_attr("sqlspec.adapters.psycopg.litestar", "PsycopgSyncStore")


@pytest.fixture
def contract_adbc_postgres_driver(adbc_postgres_config: "AdbcConfig") -> "Generator[AdbcDriver, None, None]":
    """Provide a fresh ADBC PostgreSQL driver for contract tests."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    with _provide_adbc_contract_driver(adbc_postgres_config, POSTGRES_CONTRACT_TABLE) as driver:
        yield driver


@pytest.fixture
def contract_psycopg_sync_driver(
    psycopg_sync_config: "PsycopgSyncConfig",
) -> "Generator[PsycopgSyncDriver, None, None]":
    """Provide a clean psycopg sync driver backed by the worker's contract table."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    with psycopg_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
def contract_cockroach_psycopg_sync_driver(
    cockroach_psycopg_sync_config: "CockroachPsycopgSyncConfig",
) -> "Generator[CockroachPsycopgSyncDriver, None, None]":
    """Provide a clean CockroachDB psycopg sync driver backed by the worker's contract table."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    with cockroach_psycopg_sync_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
async def contract_asyncpg_driver(asyncpg_config: "AsyncpgConfig") -> "AsyncGenerator[AsyncpgDriver, None]":
    """Provide a clean asyncpg driver backed by the worker's contract table."""
    pytest.importorskip("asyncpg")
    async with asyncpg_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
async def contract_psqlpy_driver(psqlpy_config: "PsqlpyConfig") -> "AsyncGenerator[PsqlpyDriver, None]":
    """Provide a clean psqlpy driver backed by the worker's contract table."""
    pytest.importorskip("psqlpy")
    async with psqlpy_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
async def contract_psycopg_async_driver(
    psycopg_async_config: "PsycopgAsyncConfig",
) -> "AsyncGenerator[PsycopgAsyncDriver, None]":
    """Provide a clean psycopg async driver backed by the worker's contract table."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    async with psycopg_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
async def contract_cockroach_asyncpg_driver(
    cockroach_asyncpg_config: "CockroachAsyncpgConfig",
) -> "AsyncGenerator[CockroachAsyncpgDriver, None]":
    """Provide a clean CockroachDB asyncpg driver backed by the worker's contract table."""
    pytest.importorskip("asyncpg")
    async with cockroach_asyncpg_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
async def contract_cockroach_psycopg_async_driver(
    cockroach_psycopg_async_config: "CockroachPsycopgAsyncConfig",
) -> "AsyncGenerator[CockroachPsycopgAsyncDriver, None]":
    """Provide a clean CockroachDB psycopg async driver backed by the worker's contract table."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    async with cockroach_psycopg_async_config.provide_session() as driver:
        await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                await driver.rollback()
            with contextlib.suppress(Exception):
                await _ensure_contract_table_async(driver, POSTGRES_CONTRACT_TABLE)


@pytest.fixture
def events_config_psycopg_sync(postgres_any_service: PostgresServiceProtocol, tmp_path: Path) -> "Callable[..., Any]":
    """Build psycopg sync event-channel configs for contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "PsycopgSyncConfig":
        return PsycopgSyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_psycopg_async(postgres_any_service: PostgresServiceProtocol, tmp_path: Path) -> "Callable[..., Any]":
    """Build psycopg async event-channel configs for contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "PsycopgAsyncConfig":
        return PsycopgAsyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_psqlpy(postgres_any_service: PostgresServiceProtocol, tmp_path: Path) -> "Callable[..., Any]":
    """Build psqlpy event-channel configs for contract tests."""
    pytest.importorskip("psqlpy")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "PsqlpyConfig":
        return PsqlpyConfig(
            connection_config={"dsn": _psqlpy_dsn(postgres_any_service)},
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def listen_notify_config_asyncpg(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build asyncpg native LISTEN/NOTIFY configs for contract tests."""
    pytest.importorskip("asyncpg")

    def make(*, suffix: str) -> "AsyncpgConfig":
        return AsyncpgConfig(
            connection_config={"dsn": _postgres_conninfo(postgres_any_service)},
            extension_config={"events": {"backend": "notify"}},
        )

    return make


@pytest.fixture
def listen_notify_config_psqlpy(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psqlpy native LISTEN/NOTIFY configs for contract tests."""
    pytest.importorskip("psqlpy")

    def make(*, suffix: str) -> "PsqlpyConfig":
        return PsqlpyConfig(
            connection_config=PsqlpyPoolParams(dsn=_psqlpy_dsn(postgres_any_service)),
            extension_config={"events": {"backend": "notify"}},
        )

    return make


@pytest.fixture
def listen_notify_config_psycopg_sync(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psycopg sync native LISTEN/NOTIFY configs for contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(*, suffix: str) -> "PsycopgSyncConfig":
        return PsycopgSyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
            extension_config={"events": {"backend": "notify"}},
        )

    return make


@pytest.fixture
def listen_notify_config_psycopg_async(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psycopg async native LISTEN/NOTIFY configs for contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(*, suffix: str) -> "PsycopgAsyncConfig":
        return PsycopgAsyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
            extension_config={"events": {"backend": "notify"}},
        )

    return make


@pytest.fixture
def lifecycle_config_asyncpg(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., AsyncpgConfig]":
    """Build fresh asyncpg configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("asyncpg")

    def make(
        *,
        pooled: bool = False,
        driver_features: "AsyncpgDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "AsyncpgConfig":
        connection_config: dict[str, Any] = _postgres_connection_config(postgres_any_service)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return AsyncpgConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_psqlpy(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., PsqlpyConfig]":
    """Build fresh psqlpy configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("psqlpy")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PsqlpyDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "PsqlpyConfig":
        connection_config: dict[str, Any] = {"dsn": _psqlpy_dsn(postgres_any_service)}
        if pooled:
            connection_config["max_db_pool_size"] = 5
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return PsqlpyConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_psycopg_sync(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., PsycopgSyncConfig]":
    """Build fresh psycopg sync configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PsycopgDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> "PsycopgSyncConfig":
        connection_config: dict[str, Any] = {"conninfo": _postgres_conninfo(postgres_any_service), "autocommit": True}
        if connection_overrides:
            connection_config.update(connection_overrides)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return PsycopgSyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_psycopg_async(
    postgres_any_service: PostgresServiceProtocol,
) -> "Callable[..., PsycopgAsyncConfig]":
    """Build fresh psycopg async configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        pooled: bool = False,
        driver_features: "PsycopgDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> "PsycopgAsyncConfig":
        connection_config: dict[str, Any] = {"conninfo": _postgres_conninfo(postgres_any_service), "autocommit": True}
        if connection_overrides:
            connection_config.update(connection_overrides)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return PsycopgAsyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_cockroach_asyncpg(
    cockroachdb_service: CockroachDBService,
) -> "Callable[..., CockroachAsyncpgConfig]":
    """Build fresh CockroachDB asyncpg configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("asyncpg")

    def make(
        *,
        pooled: bool = False,
        driver_features: "CockroachAsyncpgDriverFeatures | None" = None,
        connection_instance: object | None = None,
    ) -> "CockroachAsyncpgConfig":
        connection_config = _cockroach_asyncpg_connection_config(cockroachdb_service)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return CockroachAsyncpgConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_cockroach_psycopg_sync(
    cockroachdb_service: CockroachDBService,
) -> "Callable[..., CockroachPsycopgSyncConfig]":
    """Build fresh CockroachDB psycopg sync configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        pooled: bool = False,
        driver_features: "CockroachPsycopgDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> "CockroachPsycopgSyncConfig":
        connection_config: dict[str, Any] = {"conninfo": _cockroach_conninfo(cockroachdb_service)}
        if connection_overrides:
            connection_config.update(connection_overrides)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return CockroachPsycopgSyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def lifecycle_config_cockroach_psycopg_async(
    cockroachdb_service: CockroachDBService,
) -> "Callable[..., CockroachPsycopgAsyncConfig]":
    """Build fresh CockroachDB psycopg async configs for the pooling/connection-hook lifecycle contracts."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        pooled: bool = False,
        driver_features: "CockroachPsycopgDriverFeatures | None" = None,
        connection_overrides: "dict[str, Any] | None" = None,
        connection_instance: object | None = None,
    ) -> "CockroachPsycopgAsyncConfig":
        connection_config: dict[str, Any] = {"conninfo": _cockroach_conninfo(cockroachdb_service)}
        if connection_overrides:
            connection_config.update(connection_overrides)
        if pooled:
            connection_config.update({"min_size": 2, "max_size": 5})
        extra: dict[str, Any] = {}
        if driver_features is not None:
            extra["driver_features"] = driver_features
        if connection_instance is not None:
            extra["connection_instance"] = connection_instance
        return CockroachPsycopgAsyncConfig(connection_config=connection_config, **extra)

    return make


@pytest.fixture
def migration_config_asyncpg(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build asyncpg configs for migration contract tests."""
    pytest.importorskip("asyncpg")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "AsyncpgConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return AsyncpgConfig(
            connection_config=_postgres_connection_config(postgres_any_service), migration_config=migration_config
        )

    return make


@pytest.fixture
def migration_config_psycopg_sync(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psycopg sync configs for migration contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "PsycopgSyncConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return PsycopgSyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)}, migration_config=migration_config
        )

    return make


@pytest.fixture
def migration_config_psycopg_async(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psycopg async configs for migration contract tests."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "PsycopgAsyncConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return PsycopgAsyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service)}, migration_config=migration_config
        )

    return make


@pytest.fixture
def migration_config_psqlpy(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build psqlpy configs for migration contract tests."""
    pytest.importorskip("psqlpy")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "PsqlpyConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return PsqlpyConfig(
            connection_config={"dsn": _psqlpy_dsn(postgres_any_service)}, migration_config=migration_config
        )

    return make


@pytest.fixture
def migration_config_adbc_postgres(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build ADBC PostgreSQL configs for migration contract tests."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "AdbcConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return AdbcConfig(
            connection_config={
                "uri": _postgres_conninfo(postgres_any_service),
                "driver_name": "adbc_driver_postgresql",
            },
            migration_config=migration_config,
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_asyncpg_store(
    postgres_any_service: PostgresServiceProtocol,
) -> "AsyncGenerator[AsyncpgStore, None]":
    """Provide a session-scoped asyncpg Litestar store with table created once per worker."""
    pytest.importorskip("asyncpg")
    pytest.importorskip("litestar")
    config = AsyncpgConfig(
        connection_config=_postgres_connection_config(postgres_any_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = AsyncpgStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_asyncpg_store(
    _session_contract_asyncpg_store: "AsyncpgStore",
) -> "AsyncGenerator[AsyncpgStore, None]":
    """Provide a clean asyncpg Litestar store for each contract test."""
    try:
        yield _session_contract_asyncpg_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_asyncpg_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_psqlpy_store(
    postgres_any_service: PostgresServiceProtocol,
) -> "AsyncGenerator[PsqlpyStore, None]":
    """Provide a session-scoped psqlpy Litestar store with table created once per worker."""
    pytest.importorskip("psqlpy")
    pytest.importorskip("litestar")
    config = PsqlpyConfig(
        connection_config={"dsn": _psqlpy_dsn(postgres_any_service)}, extension_config=_STORE_EXTENSION_CONFIG
    )
    store = PsqlpyStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_psqlpy_store(_session_contract_psqlpy_store: "PsqlpyStore") -> "AsyncGenerator[PsqlpyStore, None]":
    """Provide a clean psqlpy Litestar store for each contract test."""
    try:
        yield _session_contract_psqlpy_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_psqlpy_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_psycopg_async_store(
    postgres_any_service: PostgresServiceProtocol,
) -> "AsyncGenerator[PsycopgAsyncStore, None]":
    """Provide a session-scoped psycopg async Litestar store with table created once per worker."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("litestar")
    config = PsycopgAsyncConfig(
        connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
        extension_config=_STORE_EXTENSION_CONFIG,
    )
    store = PsycopgAsyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        await config.close_pool()


@pytest.fixture
async def contract_psycopg_async_store(
    _session_contract_psycopg_async_store: "PsycopgAsyncStore",
) -> "AsyncGenerator[PsycopgAsyncStore, None]":
    """Provide a clean psycopg async Litestar store for each contract test."""
    try:
        yield _session_contract_psycopg_async_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_psycopg_async_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_psycopg_sync_store(
    postgres_any_service: PostgresServiceProtocol,
) -> "AsyncGenerator[PsycopgSyncStore, None]":
    """Provide a session-scoped psycopg sync Litestar store with table created once per worker."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("litestar")
    config = PsycopgSyncConfig(
        connection_config={"conninfo": _postgres_conninfo(postgres_any_service)},
        extension_config=_STORE_EXTENSION_CONFIG,
    )
    store = PsycopgSyncStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_psycopg_sync_store(
    _session_contract_psycopg_sync_store: "PsycopgSyncStore",
) -> "AsyncGenerator[PsycopgSyncStore, None]":
    """Provide a clean psycopg sync Litestar store for each contract test."""
    try:
        yield _session_contract_psycopg_sync_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_psycopg_sync_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_adbc_store(
    postgres_any_service: PostgresServiceProtocol,
) -> "AsyncGenerator[AdbcStore, None]":
    """Provide a session-scoped PostgreSQL-backed ADBC Litestar store with table created once per worker."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    pytest.importorskip("litestar")
    config = AdbcConfig(
        connection_config={"uri": _adbc_postgres_uri(postgres_any_service), "driver_name": "adbc_driver_postgresql"},
        extension_config=_STORE_EXTENSION_CONFIG,
    )
    store = AdbcStore(config)
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        config.close_pool()


@pytest.fixture
async def contract_adbc_store(_session_contract_adbc_store: "AdbcStore") -> "AsyncGenerator[AdbcStore, None]":
    """Provide a clean PostgreSQL-backed ADBC Litestar store for each contract test."""
    try:
        yield _session_contract_adbc_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_adbc_store.delete_all()


@pytest.fixture
def adk_store_asyncpg(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build a fresh asyncpg ADK store with isolated tables per call."""
    pytest.importorskip("asyncpg")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AsyncpgConfig(
            connection_config=_postgres_connection_config(postgres_any_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, AsyncpgADKStore(config)

    return make


@pytest.fixture
def adk_store_psqlpy(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build a fresh psqlpy ADK store with isolated tables per call."""
    pytest.importorskip("psqlpy")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = PsqlpyConfig(
            connection_config={"dsn": _psqlpy_dsn(postgres_any_service)},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, PsqlpyADKStore(config)

    return make


@pytest.fixture
def adk_store_psycopg_async(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build a fresh psycopg async ADK store with isolated tables per call."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = PsycopgAsyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service), "autocommit": True},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, PsycopgAsyncADKStore(config)

    return make


@pytest.fixture
def adk_store_psycopg_sync(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build a fresh psycopg sync ADK store with isolated tables per call."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = PsycopgSyncConfig(
            connection_config={"conninfo": _postgres_conninfo(postgres_any_service), "autocommit": True},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, PsycopgSyncADKStore(config)

    return make


@pytest.fixture
def adk_store_cockroach_asyncpg(cockroachdb_service: CockroachDBService) -> "Callable[..., Any]":
    """Build a fresh CockroachDB asyncpg ADK store with isolated tables per call."""
    pytest.importorskip("asyncpg")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        connection_config = _cockroach_asyncpg_connection_config(cockroachdb_service)
        connection_config.update({"min_size": 1, "max_size": 5})
        config = CockroachAsyncpgConfig(
            connection_config=connection_config,
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, CockroachAsyncpgADKStore(config)

    return make


@pytest.fixture
def adk_store_cockroach_psycopg_async(cockroachdb_service: CockroachDBService) -> "Callable[..., Any]":
    """Build a fresh CockroachDB psycopg async ADK store with isolated tables per call."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = CockroachPsycopgAsyncConfig(
            connection_config={"conninfo": _cockroach_conninfo(cockroachdb_service)},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, CockroachPsycopgAsyncADKStore(config)

    return make


@pytest.fixture
def adk_store_cockroach_psycopg_sync(cockroachdb_service: CockroachDBService) -> "Callable[..., Any]":
    """Build a fresh CockroachDB psycopg sync ADK store with isolated tables per call."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = CockroachPsycopgSyncConfig(
            connection_config={"conninfo": _cockroach_conninfo(cockroachdb_service)},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, CockroachPsycopgSyncADKStore(config)

    return make


@pytest.fixture
def adk_store_adbc_postgres(postgres_any_service: PostgresServiceProtocol) -> "Callable[..., Any]":
    """Build a fresh ADBC PostgreSQL ADK store with isolated tables per call."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = AdbcConfig(
            connection_config={"driver_name": "postgresql", "uri": _adbc_postgres_uri(postgres_any_service)},
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        _ensure_adbc_store_driver_available(config)
        return config, AdbcADKStore(config)

    return make


@pytest.fixture
def sync_postgres_extension_case(
    request: pytest.FixtureRequest,
) -> "Generator[PostgresExtensionCaseContext, None, None]":
    """Resolve a sync PostgreSQL extension contract case."""
    case = request.param
    assert isinstance(case, PostgresExtensionCase)
    config = request.getfixturevalue(case.config_fixture_name)
    with config.provide_session() as driver:
        yield PostgresExtensionCaseContext(case=case, config=config, driver=driver)


@pytest.fixture
async def async_postgres_extension_case(
    request: pytest.FixtureRequest,
) -> "AsyncGenerator[PostgresExtensionCaseContext, None]":
    """Resolve an async PostgreSQL extension contract case."""
    case = request.param
    assert isinstance(case, PostgresExtensionCase)
    config = request.getfixturevalue(case.config_fixture_name)
    try:
        async with config.provide_session() as driver:
            yield PostgresExtensionCaseContext(case=case, config=config, driver=driver)
    finally:
        await config.close_pool()
        config.connection_instance = None


__all__ = (
    "_session_contract_adbc_store",
    "_session_contract_asyncpg_store",
    "_session_contract_psqlpy_store",
    "_session_contract_psycopg_async_store",
    "_session_contract_psycopg_sync_store",
    "adk_store_adbc_postgres",
    "adk_store_asyncpg",
    "adk_store_cockroach_asyncpg",
    "adk_store_cockroach_psycopg_async",
    "adk_store_cockroach_psycopg_sync",
    "adk_store_psqlpy",
    "adk_store_psycopg_async",
    "adk_store_psycopg_sync",
    "async_postgres_extension_case",
    "contract_adbc_postgres_driver",
    "contract_adbc_store",
    "contract_asyncpg_driver",
    "contract_asyncpg_store",
    "contract_cockroach_asyncpg_driver",
    "contract_cockroach_psycopg_async_driver",
    "contract_cockroach_psycopg_sync_driver",
    "contract_psqlpy_driver",
    "contract_psqlpy_store",
    "contract_psycopg_async_driver",
    "contract_psycopg_async_store",
    "contract_psycopg_sync_driver",
    "contract_psycopg_sync_store",
    "events_config_psqlpy",
    "events_config_psycopg_async",
    "events_config_psycopg_sync",
    "lifecycle_config_asyncpg",
    "lifecycle_config_cockroach_asyncpg",
    "lifecycle_config_cockroach_psycopg_async",
    "lifecycle_config_cockroach_psycopg_sync",
    "lifecycle_config_psqlpy",
    "lifecycle_config_psycopg_async",
    "lifecycle_config_psycopg_sync",
    "listen_notify_config_asyncpg",
    "listen_notify_config_psqlpy",
    "listen_notify_config_psycopg_async",
    "listen_notify_config_psycopg_sync",
    "migration_config_adbc_postgres",
    "migration_config_asyncpg",
    "migration_config_psqlpy",
    "migration_config_psycopg_async",
    "migration_config_psycopg_sync",
    "sync_postgres_extension_case",
)
