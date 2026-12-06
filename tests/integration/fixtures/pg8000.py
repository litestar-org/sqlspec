"""Isolated PostgreSQL container fixtures for the pg8000 adapter."""

from typing import TYPE_CHECKING, cast

import pytest

from sqlspec.adapters.pg8000 import Pg8000Config, Pg8000ConnectionParams

if TYPE_CHECKING:
    from collections.abc import Generator

    from pytest_databases.docker.postgres import PostgresService

    from sqlspec.adapters.pg8000 import Pg8000Driver

__all__ = ("pg8000_config", "pg8000_connection_config", "pg8000_session")


@pytest.fixture(scope="session")
def pg8000_connection_config(request: pytest.FixtureRequest) -> Pg8000ConnectionParams:
    """Build pg8000 connection parameters from the shared PostgreSQL container service."""
    try:
        postgres_service = cast("PostgresService", request.getfixturevalue("postgres_service"))
    except Exception as exc:
        pytest.skip(f"PostgreSQL Docker service unavailable for pg8000 integration tests: {exc}")
    return {
        "host": postgres_service.host,
        "port": postgres_service.port,
        "user": postgres_service.user,
        "password": postgres_service.password,
        "database": postgres_service.database,
    }


@pytest.fixture(scope="session")
def pg8000_config(pg8000_connection_config: Pg8000ConnectionParams) -> "Generator[Pg8000Config, None, None]":
    """Provide a session-scoped Pg8000Config and close its pool on teardown."""
    config = Pg8000Config(connection_config=dict(pg8000_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def pg8000_session(pg8000_config: Pg8000Config) -> "Generator[Pg8000Driver, None, None]":
    """Yield a function-scoped Pg8000Driver session."""
    with pg8000_config.provide_session() as session:
        yield session
