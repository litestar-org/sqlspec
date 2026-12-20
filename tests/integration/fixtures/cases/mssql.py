"""Microsoft SQL Server fixtures for shared adapter contract tests."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from pytest_databases.docker.mssql import MSSQLService

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import MSSQL_CONTRACT_TABLE
from tests.integration.fixtures.cases._common import (
    _STORE_EXTENSION_CONFIG,
    _STORE_TABLE,
    _adk_extension_config,
    _ensure_contract_table_sync,
    _events_migration_config,
)
from tests.integration.fixtures.mssql import (
    _arrow_odbc_connection_config,
    _mssql_connection_config,
    _mssql_python_connection_config,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.arrow_odbc import ArrowOdbcConfig, ArrowOdbcDriver
    from sqlspec.adapters.arrow_odbc.adk import ArrowOdbcADKStore
    from sqlspec.adapters.arrow_odbc.litestar import ArrowOdbcStore
    from sqlspec.adapters.mssql_python import MssqlPythonConfig, MssqlPythonDriver
    from sqlspec.adapters.mssql_python.adk import MssqlPythonADKStore
    from sqlspec.adapters.pymssql import PymssqlConfig, PymssqlDriver
    from sqlspec.adapters.pymssql.adk import PymssqlADKStore
else:
    ArrowOdbcConfig = import_optional_attr("sqlspec.adapters.arrow_odbc", "ArrowOdbcConfig")
    ArrowOdbcDriver = import_optional_attr("sqlspec.adapters.arrow_odbc", "ArrowOdbcDriver")
    ArrowOdbcADKStore = import_optional_attr("sqlspec.adapters.arrow_odbc.adk", "ArrowOdbcADKStore")
    ArrowOdbcStore = import_optional_attr("sqlspec.adapters.arrow_odbc.litestar", "ArrowOdbcStore")
    MssqlPythonConfig = import_optional_attr("sqlspec.adapters.mssql_python", "MssqlPythonConfig")
    MssqlPythonDriver = import_optional_attr("sqlspec.adapters.mssql_python", "MssqlPythonDriver")
    MssqlPythonADKStore = import_optional_attr("sqlspec.adapters.mssql_python.adk", "MssqlPythonADKStore")
    PymssqlConfig = import_optional_attr("sqlspec.adapters.pymssql", "PymssqlConfig")
    PymssqlDriver = import_optional_attr("sqlspec.adapters.pymssql", "PymssqlDriver")
    PymssqlADKStore = import_optional_attr("sqlspec.adapters.pymssql.adk", "PymssqlADKStore")


@pytest.fixture
def contract_arrow_odbc_mssql_driver(
    arrow_odbc_mssql_config: "ArrowOdbcConfig",
) -> "Generator[ArrowOdbcDriver, None, None]":
    """Provide a clean arrow-odbc driver backed by the worker's contract table."""
    pytest.importorskip("arrow_odbc")
    pytest.importorskip("pyarrow")
    with arrow_odbc_mssql_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)


@pytest.fixture
def contract_mssql_python_driver(
    mssql_python_config: "MssqlPythonConfig",
) -> "Generator[MssqlPythonDriver, None, None]":
    """Provide a clean mssql-python driver backed by the worker's contract table."""
    pytest.importorskip("mssql_python")
    with mssql_python_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)


@pytest.fixture
def contract_pymssql_driver(pymssql_config: "PymssqlConfig") -> "Generator[PymssqlDriver, None, None]":
    """Provide a clean pymssql driver backed by the worker's contract table."""
    pytest.importorskip("pymssql")
    with pymssql_config.provide_session() as driver:
        _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)
        try:
            yield driver
        finally:
            with contextlib.suppress(Exception):
                driver.rollback()
            with contextlib.suppress(Exception):
                _ensure_contract_table_sync(driver, MSSQL_CONTRACT_TABLE)


@pytest.fixture
def events_config_arrow_odbc_mssql(mssql_service: MSSQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build arrow-odbc SQL Server event-channel configs for contract tests."""
    pytest.importorskip("arrow_odbc")
    pytest.importorskip("pyarrow")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "ArrowOdbcConfig":
        return ArrowOdbcConfig(
            connection_config=_arrow_odbc_connection_config(mssql_service),
            migration_config=_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
            driver_features={"dbms_name": "Microsoft SQL Server"},
        )

    return make


@pytest.fixture
def migration_config_mssql_python(mssql_python_migration_connection_config: dict[str, Any]) -> "Callable[..., Any]":
    """Build mssql-python sync configs for migration contract tests."""
    pytest.importorskip("mssql_python")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "MssqlPythonConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return MssqlPythonConfig(
            connection_config=dict(mssql_python_migration_connection_config), migration_config=migration_config
        )

    return make


@pytest.fixture
def migration_config_pymssql(mssql_migration_connection_config: dict[str, Any]) -> "Callable[..., Any]":
    """Build pymssql sync configs for migration contract tests."""
    pytest.importorskip("pymssql")

    def make(
        *,
        script_location: str,
        version_table_name: str,
        suffix: str,
        default_schema: str | None = None,
        version_table_schema: str | None = None,
    ) -> "PymssqlConfig":
        migration_config: dict[str, Any] = {
            "script_location": script_location,
            "version_table_name": version_table_name,
        }
        if default_schema is not None:
            migration_config["default_schema"] = default_schema
        if version_table_schema is not None:
            migration_config["version_table_schema"] = version_table_schema
        return PymssqlConfig(
            connection_config=dict(mssql_migration_connection_config), migration_config=migration_config
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_arrow_odbc_store(mssql_service: MSSQLService) -> "AsyncGenerator[ArrowOdbcStore, None]":
    """Provide a session-scoped arrow-odbc SQL Server Litestar store with table created once per worker."""
    pytest.importorskip("arrow_odbc")
    pytest.importorskip("pyarrow")
    pytest.importorskip("litestar")
    config = ArrowOdbcConfig(
        connection_config=_arrow_odbc_connection_config(mssql_service),
        extension_config=_STORE_EXTENSION_CONFIG,
        driver_features={"dbms_name": "Microsoft SQL Server"},
    )
    store = ArrowOdbcStore(config)
    with contextlib.suppress(Exception):
        with config.provide_session() as driver:
            driver.execute_script(
                f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}; "
                f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}_chunks', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}_chunks;"
            )
            driver.commit()
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                driver.execute_script(
                    f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}; "
                    f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}_chunks', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}_chunks;"
                )
                driver.commit()
        config.close_pool()


@pytest.fixture
async def contract_arrow_odbc_store(
    _session_contract_arrow_odbc_store: "ArrowOdbcStore",
) -> "AsyncGenerator[ArrowOdbcStore, None]":
    """Provide a clean arrow-odbc SQL Server Litestar store for each contract test."""
    try:
        yield _session_contract_arrow_odbc_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_arrow_odbc_store.delete_all()


@pytest.fixture
def adk_store_arrow_odbc_mssql(mssql_service: MSSQLService) -> "Callable[..., Any]":
    """Build a fresh arrow-odbc SQL Server ADK store with isolated tables per call."""
    pytest.importorskip("arrow_odbc")
    pytest.importorskip("pyarrow")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = ArrowOdbcConfig(
            connection_config=_arrow_odbc_connection_config(mssql_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
            driver_features={"dbms_name": "Microsoft SQL Server"},
        )
        return config, ArrowOdbcADKStore(config)

    return make


@pytest.fixture
def adk_store_mssql_python(mssql_service: MSSQLService) -> "Callable[..., Any]":
    """Build a fresh mssql-python ADK store with isolated tables per call."""
    pytest.importorskip("mssql_python")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = MssqlPythonConfig(
            connection_config=_mssql_python_connection_config(mssql_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, MssqlPythonADKStore(config)

    return make


@pytest.fixture
def adk_store_pymssql(mssql_service: MSSQLService) -> "Callable[..., Any]":
    """Build a fresh pymssql ADK store with isolated tables per call."""
    pytest.importorskip("pymssql")
    pytest.importorskip("google.adk")

    def make(*, owner_id_column: str | None = None) -> "tuple[Any, Any]":
        suffix = uuid4().hex[:8]
        config = PymssqlConfig(
            connection_config=_mssql_connection_config(mssql_service),
            extension_config=_adk_extension_config(suffix, owner_id_column=owner_id_column),
        )
        return config, PymssqlADKStore(config)

    return make


__all__ = (
    "_session_contract_arrow_odbc_store",
    "adk_store_arrow_odbc_mssql",
    "adk_store_mssql_python",
    "adk_store_pymssql",
    "contract_arrow_odbc_mssql_driver",
    "contract_arrow_odbc_store",
    "contract_mssql_python_driver",
    "contract_pymssql_driver",
    "events_config_arrow_odbc_mssql",
    "migration_config_mssql_python",
    "migration_config_pymssql",
)
