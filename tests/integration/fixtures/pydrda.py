"""IBM Db2 LUW fixtures for the pure-Python pyDRDA adapter."""

from collections.abc import AsyncGenerator, Generator
from typing import TYPE_CHECKING, cast

import pytest

from sqlspec.adapters.pydrda import PydrdaAsyncConfig, PydrdaConnectionParams, PydrdaSyncConfig

if TYPE_CHECKING:
    from pytest_databases.docker.db2 import Db2Service

    from sqlspec.adapters.pydrda import PydrdaAsyncDriver, PydrdaSyncDriver

__all__ = (
    "pydrda_async_config",
    "pydrda_async_session",
    "pydrda_connection_config",
    "pydrda_session",
    "pydrda_sync_config",
)


@pytest.fixture(scope="session")
def pydrda_connection_config(request: pytest.FixtureRequest) -> PydrdaConnectionParams:
    """Build SQLSpec pyDRDA connection parameters from the Db2 service container."""
    try:
        db2_service = cast("Db2Service", request.getfixturevalue("db2_service"))
    except pytest.skip.Exception:
        raise
    except Exception as exc:
        pytest.skip(f"Db2 Docker service unavailable for pydrda integration tests: {exc}")
    return {
        "host": db2_service.host,
        "port": db2_service.port,
        "database": db2_service.db_name,
        "user": db2_service.username,
        "password": db2_service.password,
    }


@pytest.fixture(scope="session")
def pydrda_sync_config(pydrda_connection_config: PydrdaConnectionParams) -> Generator[PydrdaSyncConfig, None, None]:
    """Yield a session-scoped PydrdaSyncConfig and close its connection pool on teardown."""
    config = PydrdaSyncConfig(connection_config=dict(pydrda_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture(scope="session")
async def pydrda_async_config(
    pydrda_connection_config: PydrdaConnectionParams,
) -> AsyncGenerator[PydrdaAsyncConfig, None]:
    """Yield a session-scoped PydrdaAsyncConfig and close its connection pool on teardown."""
    config = PydrdaAsyncConfig(connection_config=dict(pydrda_connection_config))
    try:
        yield config
    finally:
        await config.close_pool()


@pytest.fixture
def pydrda_session(pydrda_sync_config: PydrdaSyncConfig) -> "Generator[PydrdaSyncDriver, None, None]":
    """Yield a function-scoped pyDRDA synchronous driver session."""
    with pydrda_sync_config.provide_session() as driver:
        yield driver


@pytest.fixture
async def pydrda_async_session(pydrda_async_config: PydrdaAsyncConfig) -> "AsyncGenerator[PydrdaAsyncDriver, None]":
    """Yield a function-scoped pyDRDA asynchronous driver session."""
    async with pydrda_async_config.provide_session() as driver:
        yield driver
