"""SAP Sybase ASE integration test fixtures."""

from collections.abc import Generator
from typing import TYPE_CHECKING, Any

import pytest
from pytest_databases.docker.sybase import SybaseService

from sqlspec.adapters.sybase import SybaseConfig

if TYPE_CHECKING:
    from sqlspec.adapters.sybase import SybaseDriver

__all__ = ("sybase_config", "sybase_connection_config", "sybase_session")


@pytest.fixture(scope="session")
def sybase_connection_config(sybase_service: "SybaseService", sybase_freetds_alias: str) -> dict[str, Any]:
    """Return ``pymssql`` FreeTDS 5.0 connection parameters for the Sybase ASE service."""
    return {
        "server_alias": sybase_freetds_alias,
        "port": sybase_service.port,
        "user": sybase_service.user,
        "password": sybase_service.password,
        "database": sybase_service.database,
        "autocommit": True,
    }


@pytest.fixture
def sybase_config(sybase_connection_config: dict[str, Any]) -> Generator[SybaseConfig, None, None]:
    """Yield a Sybase ASE config whose pool is closed after the test."""
    config = SybaseConfig(connection_config=dict(sybase_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def sybase_session(sybase_config: SybaseConfig) -> Generator["SybaseDriver", None, None]:
    """Yield a Sybase ASE driver session."""
    with sybase_config.provide_session() as session:
        yield session
