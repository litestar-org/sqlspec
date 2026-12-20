"""Shared contract-fixture helpers and generic case-resolution fixtures."""

import contextlib
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._adk_cases import AdkStoreCase, AdkStoreCaseContext
from tests.integration.adapters._shared._cases import DriverCase, DriverCaseContext
from tests.integration.adapters._shared._events_cases import (
    EventsCase,
    EventsCaseContext,
    ListenNotifyCase,
    ListenNotifyCaseContext,
)
from tests.integration.adapters._shared._migration_cases import MigrationCase, MigrationCaseContext
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared._store_cases import StoreCase, StoreCaseContext

if TYPE_CHECKING:
    from collections.abc import Generator

    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
else:
    AdbcConfig = import_optional_attr("sqlspec.adapters.adbc", "AdbcConfig")
    AdbcDriver = import_optional_attr("sqlspec.adapters.adbc", "AdbcDriver")


_ADBC_DRIVER_MISSING_MARKERS = (
    "cannot open shared object file",
    "No module named",
    "Failed to import connect function",
    "Could not configure connection",
)


def _ensure_contract_table_sync(driver: Any, table: ContractTable) -> None:
    """Ensure ``contract_items`` exists and is empty without running DDL on every test."""
    try:
        driver.execute(table.delete_sql)
        driver.commit()
    except Exception:
        with contextlib.suppress(Exception):
            driver.rollback()
        driver.execute_script(table.create_sql)
        driver.commit()


async def _ensure_contract_table_async(driver: Any, table: ContractTable) -> None:
    """Ensure ``contract_items`` exists and is empty without running DDL on every test."""
    try:
        await driver.execute(table.delete_sql)
        await driver.commit()
    except Exception:
        with contextlib.suppress(Exception):
            await driver.rollback()
        await driver.execute_script(table.create_sql)
        await driver.commit()


@contextlib.contextmanager
def _provide_adbc_contract_driver(config: "AdbcConfig", table: ContractTable) -> "Generator[AdbcDriver, None, None]":
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("pyarrow")
    try:
        with config.provide_session() as driver:
            _ensure_contract_table_sync(driver, table)
            try:
                yield driver
            finally:
                with contextlib.suppress(Exception):
                    driver.rollback()
                with contextlib.suppress(Exception):
                    _ensure_contract_table_sync(driver, table)
    except Exception as exc:
        if any(marker in str(exc) for marker in _ADBC_DRIVER_MISSING_MARKERS):
            pytest.skip(f"ADBC driver not available: {exc}")
        raise


def _events_migration_config(tmp_path: Path, suffix: str) -> dict[str, Any]:
    migrations = tmp_path / f"migrations_{suffix}"
    migrations.mkdir()
    return {
        "script_location": str(migrations),
        "include_extensions": ["events"],
        "version_table_name": f"ddl_migrations_{suffix}",
    }


def _resolve_events_case(request: pytest.FixtureRequest, case: EventsCase) -> EventsCaseContext:
    return EventsCaseContext(case=case, make_config=request.getfixturevalue(case.factory_fixture))


def _resolve_listen_notify_case(request: pytest.FixtureRequest, case: ListenNotifyCase) -> ListenNotifyCaseContext:
    return ListenNotifyCaseContext(case=case, make_config=request.getfixturevalue(case.factory_fixture))


@pytest.fixture
def sync_events_case(request: pytest.FixtureRequest) -> EventsCaseContext:
    """Resolve a sync event-channel contract case by factory fixture name."""
    return _resolve_events_case(request, request.param)


@pytest.fixture
def async_events_case(request: pytest.FixtureRequest) -> EventsCaseContext:
    """Resolve an async event-channel contract case by factory fixture name."""
    return _resolve_events_case(request, request.param)


@pytest.fixture
def sync_listen_notify_case(request: pytest.FixtureRequest) -> ListenNotifyCaseContext:
    """Resolve a sync native LISTEN/NOTIFY contract case by factory fixture name."""
    return _resolve_listen_notify_case(request, request.param)


@pytest.fixture
def async_listen_notify_case(request: pytest.FixtureRequest) -> ListenNotifyCaseContext:
    """Resolve an async native LISTEN/NOTIFY contract case by factory fixture name."""
    return _resolve_listen_notify_case(request, request.param)


def _lifecycle_connection_config(
    database: str, *, pooled: bool, connection_overrides: "dict[str, Any] | None" = None
) -> "dict[str, Any]":
    """Build a connection_config dict, adding pool sizing keys (a superset of the typed params)."""
    connection_config: dict[str, Any] = {"database": database}
    if pooled:
        connection_config.update({"pool_min_size": 2, "pool_max_size": 5})
    if connection_overrides:
        connection_config.update(connection_overrides)
    return connection_config


def _resolve_migration_case(request: pytest.FixtureRequest, case: MigrationCase) -> MigrationCaseContext:
    return MigrationCaseContext(case=case, make_config=request.getfixturevalue(case.factory_fixture))


@pytest.fixture
def sync_migration_case(request: pytest.FixtureRequest) -> MigrationCaseContext:
    """Resolve a sync migration contract case by factory fixture name."""
    return _resolve_migration_case(request, request.param)


@pytest.fixture
def async_migration_case(request: pytest.FixtureRequest) -> MigrationCaseContext:
    """Resolve an async migration contract case by factory fixture name."""
    return _resolve_migration_case(request, request.param)


_STORE_TABLE = "litestar_contract_sessions"


_STORE_EXTENSION_CONFIG: dict[str, Any] = {"litestar": {"session_table": _STORE_TABLE}}


def _adk_extension_config(suffix: str, *, owner_id_column: str | None = None) -> dict[str, Any]:
    adk_config: dict[str, Any] = {
        "session_table": f"adk_s_{suffix}",
        "events_table": f"adk_e_{suffix}",
        "app_state_table": f"adk_app_{suffix}",
        "user_state_table": f"adk_user_{suffix}",
        "metadata_table": f"adk_meta_{suffix}",
    }
    if owner_id_column is not None:
        adk_config["owner_id_column"] = owner_id_column
    return {"adk": adk_config}


def _ensure_adbc_store_driver_available(config: "AdbcConfig") -> None:
    try:
        with config.provide_session():
            pass
    except Exception as error:
        if any(marker in str(error) for marker in _ADBC_DRIVER_MISSING_MARKERS):
            pytest.skip(f"ADBC driver not available: {error}")
        raise


def _resolve_adk_store_case(request: pytest.FixtureRequest, case: AdkStoreCase) -> AdkStoreCaseContext:
    return AdkStoreCaseContext(case=case, make_store=request.getfixturevalue(case.factory_fixture))


@pytest.fixture
def adk_store_case(request: pytest.FixtureRequest) -> AdkStoreCaseContext:
    """Resolve an ADK store contract case by factory fixture name."""
    pytest.importorskip("google.adk")
    return _resolve_adk_store_case(request, request.param)


@pytest.fixture
def adk_capability_store_case(request: pytest.FixtureRequest) -> AdkStoreCaseContext:
    """Resolve an ADK store case selected by a capability-filtered param list."""
    return _resolve_adk_store_case(request, request.param)


def _resolve_store_case(request: pytest.FixtureRequest, case: StoreCase) -> StoreCaseContext:
    return StoreCaseContext(case=case, store=request.getfixturevalue(case.fixture_name))


@pytest.fixture
def store_case(request: pytest.FixtureRequest) -> StoreCaseContext:
    """Resolve a Litestar store contract case by fixture name."""
    return _resolve_store_case(request, request.param)


def _resolve_driver_case(request: pytest.FixtureRequest, case: DriverCase) -> DriverCaseContext:
    driver = request.getfixturevalue(case.fixture_name)
    if case.table_fixture is not None:
        case = replace(case, table=request.getfixturevalue(case.table_fixture))
    make_config = request.getfixturevalue(case.config_factory_fixture) if case.config_factory_fixture else None
    return DriverCaseContext(case=case, driver=driver, make_config=make_config)


@pytest.fixture
def sync_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve a sync driver contract case by fixture name."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def async_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve an async driver contract case by fixture name."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def sync_capability_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve a sync driver case supplied by a capability-filtered parametrization."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def async_capability_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve an async driver case supplied by a capability-filtered parametrization."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def sync_lifecycle_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve a sync driver case that supports at least one lifecycle contract."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def async_lifecycle_driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve an async driver case that supports at least one lifecycle contract."""
    case = request.param
    return _resolve_driver_case(request, case)


@pytest.fixture
def driver_case(request: pytest.FixtureRequest) -> DriverCaseContext:
    """Resolve any driver contract case by fixture name for metadata-only contracts."""
    case = request.param
    return _resolve_driver_case(request, case)


__all__ = (
    "_ADBC_DRIVER_MISSING_MARKERS",
    "_STORE_EXTENSION_CONFIG",
    "_STORE_TABLE",
    "_adk_extension_config",
    "_ensure_adbc_store_driver_available",
    "_ensure_contract_table_async",
    "_ensure_contract_table_sync",
    "_events_migration_config",
    "_lifecycle_connection_config",
    "_provide_adbc_contract_driver",
    "_resolve_adk_store_case",
    "_resolve_driver_case",
    "_resolve_events_case",
    "_resolve_listen_notify_case",
    "_resolve_migration_case",
    "_resolve_store_case",
    "adk_capability_store_case",
    "adk_store_case",
    "async_capability_driver_case",
    "async_driver_case",
    "async_events_case",
    "async_lifecycle_driver_case",
    "async_listen_notify_case",
    "async_migration_case",
    "driver_case",
    "store_case",
    "sync_capability_driver_case",
    "sync_driver_case",
    "sync_events_case",
    "sync_lifecycle_driver_case",
    "sync_listen_notify_case",
    "sync_migration_case",
)
