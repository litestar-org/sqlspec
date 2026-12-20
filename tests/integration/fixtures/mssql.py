"""Shared SQL Server integration fixtures."""

import contextlib
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import filelock
import pytest
from pytest_databases.docker.mssql import MSSQLService

from sqlspec.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

    from sqlspec.adapters.arrow_odbc import ArrowOdbcConfig
    from sqlspec.adapters.mssql_python import MssqlPythonConfig
    from sqlspec.adapters.mssql_python.litestar import MssqlPythonStore
    from sqlspec.adapters.pymssql import PymssqlConfig
    from sqlspec.adapters.pymssql.litestar import PymssqlStore
else:
    ArrowOdbcConfig = import_optional_attr("sqlspec.adapters.arrow_odbc", "ArrowOdbcConfig")
    MssqlPythonConfig = import_optional_attr("sqlspec.adapters.mssql_python", "MssqlPythonConfig")
    MssqlPythonStore = import_optional_attr("sqlspec.adapters.mssql_python.litestar", "MssqlPythonStore")
    PymssqlConfig = import_optional_attr("sqlspec.adapters.pymssql", "PymssqlConfig")
    PymssqlStore = import_optional_attr("sqlspec.adapters.pymssql.litestar", "PymssqlStore")

__all__ = (
    "MSSQL_MIGRATION_LOGIN",
    "MSSQL_MIGRATION_PASSWORD",
    "_session_contract_mssql_python_store",
    "_session_contract_pymssql_store",
    "arrow_odbc_mssql_config",
    "contract_mssql_python_store",
    "contract_pymssql_store",
    "ensure_mssql_migration_login",
    "events_config_mssql_python",
    "events_config_pymssql",
    "mssql_migration_connection_config",
    "mssql_python_config",
    "mssql_python_connection_config",
    "mssql_python_migration_connection_config",
    "pymssql_config",
    "pymssql_connection_config",
)

MSSQL_MIGRATION_LOGIN = "sqlspec_migrator"
MSSQL_MIGRATION_PASSWORD = "Password123!"

_STORE_TABLE = "litestar_contract_sessions"
_STORE_EXTENSION_CONFIG: dict[str, Any] = {"litestar": {"session_table": _STORE_TABLE}}


def ensure_mssql_migration_login(mssql_service: MSSQLService) -> None:
    """Ensure SQL Server migration login and database user exist with db_owner membership.

    Serializes server-scoped login creation across xdist workers with a host-local file lock so
    concurrent worker databases never race on ``CREATE LOGIN``.
    """
    lock_path = Path(tempfile.gettempdir()) / f"sqlspec-mssql-login-{mssql_service.host}-{mssql_service.port}.lock"
    with filelock.FileLock(str(lock_path)):
        mssql_service.ensure_login(MSSQL_MIGRATION_LOGIN, MSSQL_MIGRATION_PASSWORD)


@pytest.fixture(scope="session")
def mssql_python_connection_config(mssql_service: MSSQLService) -> dict[str, Any]:
    """Provide shared mssql-python connection parameters."""
    return _mssql_python_connection_config(mssql_service, autocommit=False)


@pytest.fixture(scope="session")
def mssql_python_config(mssql_python_connection_config: dict[str, Any]) -> "Generator[MssqlPythonConfig, None, None]":
    """Provide a session-scoped mssql-python configuration."""
    pytest.importorskip("mssql_python")
    config = MssqlPythonConfig(connection_config=dict(mssql_python_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture(scope="session")
def pymssql_connection_config(mssql_service: MSSQLService) -> dict[str, Any]:
    """Provide shared pymssql connection parameters."""
    return _mssql_connection_config(mssql_service)


@pytest.fixture(scope="session")
def pymssql_config(pymssql_connection_config: dict[str, Any]) -> "Generator[PymssqlConfig, None, None]":
    """Provide a session-scoped pymssql configuration."""
    pytest.importorskip("pymssql")
    config = PymssqlConfig(connection_config=dict(pymssql_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture(scope="session")
def arrow_odbc_mssql_config(mssql_service: MSSQLService) -> "Generator[ArrowOdbcConfig, None, None]":
    """Provide a session-scoped arrow-odbc SQL Server configuration."""
    pytest.importorskip("arrow_odbc")
    pytest.importorskip("pyarrow")
    config = ArrowOdbcConfig(
        connection_config=_arrow_odbc_connection_config(mssql_service),
        driver_features={"dbms_name": "Microsoft SQL Server"},
    )
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def events_config_mssql_python(mssql_service: MSSQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build mssql-python event-channel configs for contract tests."""
    pytest.importorskip("mssql_python")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "MssqlPythonConfig":
        return MssqlPythonConfig(
            connection_config=_mssql_python_connection_config(mssql_service),
            migration_config=_mssql_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture
def events_config_pymssql(mssql_service: MSSQLService, tmp_path: Path) -> "Callable[..., Any]":
    """Build pymssql event-channel configs for contract tests."""
    pytest.importorskip("pymssql")

    def make(*, extension_config: dict[str, Any], suffix: str) -> "PymssqlConfig":
        return PymssqlConfig(
            connection_config=_mssql_connection_config(mssql_service),
            migration_config=_mssql_events_migration_config(tmp_path, suffix),
            extension_config=extension_config,
        )

    return make


@pytest.fixture(scope="session")
async def _session_contract_mssql_python_store(mssql_service: MSSQLService) -> "AsyncGenerator[MssqlPythonStore, None]":
    """Provide a session-scoped mssql-python Litestar store with table created once per worker."""
    pytest.importorskip("mssql_python")
    pytest.importorskip("litestar")
    config = MssqlPythonConfig(
        connection_config=_mssql_python_connection_config(mssql_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = MssqlPythonStore(config)
    with contextlib.suppress(Exception):
        with config.provide_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}")
            conn.commit()
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        with contextlib.suppress(Exception):
            with config.provide_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}")
                conn.commit()
        config.close_pool()


@pytest.fixture
async def contract_mssql_python_store(
    _session_contract_mssql_python_store: "MssqlPythonStore",
) -> "AsyncGenerator[MssqlPythonStore, None]":
    """Provide a clean mssql-python Litestar store for each contract test."""
    try:
        yield _session_contract_mssql_python_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_mssql_python_store.delete_all()


@pytest.fixture(scope="session")
async def _session_contract_pymssql_store(mssql_service: MSSQLService) -> "AsyncGenerator[PymssqlStore, None]":
    """Provide a session-scoped pymssql Litestar store with table created once per worker."""
    pytest.importorskip("pymssql")
    pytest.importorskip("litestar")
    config = PymssqlConfig(
        connection_config=_mssql_connection_config(mssql_service), extension_config=_STORE_EXTENSION_CONFIG
    )
    store = PymssqlStore(config)
    with contextlib.suppress(Exception):
        with config.provide_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}")
            conn.commit()
    await store.create_table()
    try:
        yield store
    finally:
        with contextlib.suppress(Exception):
            await store.delete_all()
        with contextlib.suppress(Exception):
            with config.provide_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(f"IF OBJECT_ID(N'dbo.{_STORE_TABLE}', N'U') IS NOT NULL DROP TABLE dbo.{_STORE_TABLE}")
                conn.commit()
        config.close_pool()


@pytest.fixture
async def contract_pymssql_store(
    _session_contract_pymssql_store: "PymssqlStore",
) -> "AsyncGenerator[PymssqlStore, None]":
    """Provide a clean pymssql Litestar store for each contract test."""
    try:
        yield _session_contract_pymssql_store
    finally:
        with contextlib.suppress(Exception):
            await _session_contract_pymssql_store.delete_all()


@pytest.fixture(scope="session")
def mssql_migration_connection_config(mssql_service: MSSQLService) -> dict[str, Any]:
    """Provide SQL Server connection parameters using the dedicated migration login."""
    ensure_mssql_migration_login(mssql_service)
    config = _mssql_connection_config(mssql_service)
    config["user"] = MSSQL_MIGRATION_LOGIN
    config["password"] = MSSQL_MIGRATION_PASSWORD
    return config


@pytest.fixture(scope="session")
def mssql_python_migration_connection_config(mssql_service: MSSQLService) -> dict[str, Any]:
    """Provide mssql-python connection parameters using the dedicated migration login."""
    ensure_mssql_migration_login(mssql_service)
    config = _mssql_python_connection_config(mssql_service, autocommit=False)
    config["user"] = MSSQL_MIGRATION_LOGIN
    config["password"] = MSSQL_MIGRATION_PASSWORD
    return config


def _mssql_events_migration_config(tmp_path: Path, suffix: str) -> dict[str, Any]:
    migrations = tmp_path / f"migrations_{suffix}"
    migrations.mkdir()
    return {
        "script_location": str(migrations),
        "include_extensions": ["events"],
        "version_table_name": f"ddl_migrations_{suffix}",
    }


def _mssql_connection_config(mssql_service: MSSQLService) -> dict[str, Any]:
    return {
        "server": mssql_service.host,
        "port": mssql_service.port,
        "database": mssql_service.database,
        "user": mssql_service.user,
        "password": mssql_service.password,
    }


def _mssql_python_connection_config(mssql_service: MSSQLService, *, autocommit: bool = True) -> dict[str, Any]:
    connection_config = _mssql_connection_config(mssql_service)
    connection_config.update({
        "encrypt": False,
        "trust_server_certificate": True,
        "autocommit": autocommit,
        "pool_enabled": False,
    })
    return connection_config


def _arrow_odbc_connection_config(mssql_service: MSSQLService) -> dict[str, str]:
    return {"connection_string": mssql_service.connection_string}
