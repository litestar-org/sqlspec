"""Environment-gated Teradata Vantage fixtures."""

import os
from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

from sqlspec.exceptions import NotFoundError
from sqlspec.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from pytest_databases.docker.teradata import ExternalTeradataService, TeradataService

    from sqlspec.adapters.teradata import TeradataConfig, TeradataDriver
else:
    TeradataConfig = import_optional_attr("sqlspec.adapters.teradata", "TeradataConfig")
    TeradataDriver = import_optional_attr("sqlspec.adapters.teradata", "TeradataDriver")

__all__ = (
    "teradata_ansi_config",
    "teradata_config",
    "teradata_connection_params",
    "teradata_session",
    "teradata_table_factory",
)


@pytest.fixture
def teradata_connection_params(request: pytest.FixtureRequest) -> dict[str, Any]:
    """Use the upstream external endpoint or BYO container Teradata service."""
    pytest.importorskip("teradatasql")
    fixture_name = (
        "teradata_external_service"
        if (os.getenv("TERADATA_EXTERNAL_HOST") or os.getenv("TERADATA_HOST") or "").strip()
        else "teradata_service"
    )
    service = cast("TeradataService | ExternalTeradataService", request.getfixturevalue(fixture_name))
    return dict(service.connection_config)


@pytest.fixture
def teradata_config(teradata_connection_params: dict[str, Any]) -> Generator["TeradataConfig", None, None]:
    """Provide a pooled TeradataConfig and close its pool on teardown."""
    config = TeradataConfig(connection_config=teradata_connection_params)
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def teradata_ansi_config(teradata_connection_params: dict[str, Any]) -> Generator["TeradataConfig", None, None]:
    """Provide an ANSI transaction-mode TeradataConfig and close its pool on teardown."""
    config = TeradataConfig(connection_config={**teradata_connection_params, "tmode": "ANSI"})
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def teradata_session(teradata_config: "TeradataConfig") -> Generator["TeradataDriver", None, None]:
    """Provide a pooled TeradataDriver session."""
    with teradata_config.provide_session() as session:
        yield session


@pytest.fixture
def teradata_table_factory(teradata_config: "TeradataConfig") -> Generator[Callable[[str], str], None, None]:
    """Create unique Teradata scratch table names and drop them on teardown."""
    tables: list[str] = []

    def make_table(tag: str) -> str:
        name = f"sqlspec_td_{tag}_{uuid4().hex[:8]}"
        tables.append(name)
        return name

    yield make_table
    for name in reversed(tables):
        with teradata_config.provide_session() as session:
            try:
                session.execute_script(f"DROP TABLE {name}")
                session.commit()
            except NotFoundError:
                session.rollback()
