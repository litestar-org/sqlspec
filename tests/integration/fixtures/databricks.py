"""Environment-guarded live Databricks SQL Warehouse fixtures."""

import contextlib
import os
from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from sqlspec.adapters.databricks import DatabricksConfig, DatabricksDriver
else:
    DatabricksConfig = import_optional_attr("sqlspec.adapters.databricks", "DatabricksConfig")
    DatabricksDriver = import_optional_attr("sqlspec.adapters.databricks", "DatabricksDriver")

__all__ = (
    "databricks_live_config",
    "databricks_live_connection_config",
    "databricks_live_session",
    "databricks_table_factory",
)


@pytest.fixture(scope="session")
def databricks_live_connection_config() -> dict[str, Any]:
    """Read live Databricks SQL Warehouse connection parameters or skip cleanly."""
    hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME", "").strip()
    http_path = os.getenv("DATABRICKS_HTTP_PATH", "").strip()
    if not hostname or not http_path:
        pytest.skip(
            "Set DATABRICKS_SERVER_HOSTNAME and DATABRICKS_HTTP_PATH to run live Databricks SQL Warehouse tests"
        )

    access_token = os.getenv("DATABRICKS_ACCESS_TOKEN", "").strip()
    client_id = os.getenv("DATABRICKS_CLIENT_ID", "").strip()
    client_secret = os.getenv("DATABRICKS_CLIENT_SECRET", "").strip()
    auth_type = os.getenv("DATABRICKS_AUTH_TYPE", "").strip()
    has_oauth_m2m = bool(client_id and client_secret)
    if not (access_token or has_oauth_m2m or auth_type):
        pytest.skip("Set DATABRICKS_ACCESS_TOKEN or Databricks OAuth credentials to run live Databricks tests")

    pytest.importorskip("databricks.sql", reason="databricks-sql-connector is not installed")

    params: dict[str, Any] = {"server_hostname": hostname, "http_path": http_path}
    if access_token:
        params["access_token"] = access_token
    if auth_type:
        params["auth_type"] = auth_type
    if client_id:
        params["client_id"] = client_id
    if client_secret:
        params["client_secret"] = client_secret
    for key, env_var in (("catalog", "DATABRICKS_CATALOG"), ("schema", "DATABRICKS_SCHEMA")):
        value = os.getenv(env_var, "").strip()
        if value:
            params[key] = value
    return params


@pytest.fixture(scope="session")
def databricks_live_config(
    databricks_live_connection_config: dict[str, Any],
) -> Generator["DatabricksConfig", None, None]:
    """Provide a session-scoped DatabricksConfig and close its pool on teardown."""
    config = DatabricksConfig(connection_config=dict(databricks_live_connection_config))
    try:
        yield config
    finally:
        config.close_pool()


@pytest.fixture
def databricks_live_session(databricks_live_config: "DatabricksConfig") -> Generator["DatabricksDriver", None, None]:
    """Provide a pooled DatabricksDriver session for a single test."""
    with databricks_live_config.provide_session() as driver:
        yield driver


@pytest.fixture
def databricks_table_factory(databricks_live_config: "DatabricksConfig") -> Generator[Callable[[str], str], None, None]:
    """Create unique Databricks scratch table names and drop them on teardown."""
    tables: list[str] = []
    catalog = databricks_live_config.connection_config.get("catalog")
    schema = databricks_live_config.connection_config.get("schema")
    prefix = f"{catalog}.{schema}." if catalog and schema else ""

    def make_table(tag: str) -> str:
        name = f"{prefix}sqlspec_dbx_{tag}_{uuid4().hex[:8]}"
        tables.append(name)
        return name

    try:
        yield make_table
    finally:
        for name in reversed(tables):
            with contextlib.suppress(Exception), databricks_live_config.provide_session() as session:
                session.execute(f"DROP TABLE IF EXISTS {name}")
