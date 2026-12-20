"""BigQuery and Spanner fixtures for shared adapter contract tests."""

from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from pytest_databases.docker.bigquery import BigQueryService
from pytest_databases.docker.spanner import SpannerService

from sqlspec.utils.module_loader import import_optional_attr
from tests.integration.adapters._shared._schema import ContractTable, build_bigquery_contract_table

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from sqlspec.adapters.bigquery import BigQueryConfig, BigQueryDriver, BigQueryDriverFeatures
    from sqlspec.adapters.spanner import SpannerAsyncConfig, SpannerSyncConfig
    from tests.integration.adapters.bigquery._wedge import describe_wedge, is_emulator_wedge
    from tests.integration.fixtures.bigquery import _bigquery_connection_config
    from tests.integration.fixtures.spanner import build_spanner_connection_config
else:
    BigQueryConfig = import_optional_attr("sqlspec.adapters.bigquery", "BigQueryConfig")
    BigQueryDriver = import_optional_attr("sqlspec.adapters.bigquery", "BigQueryDriver")
    BigQueryDriverFeatures = import_optional_attr("sqlspec.adapters.bigquery", "BigQueryDriverFeatures")
    SpannerAsyncConfig = import_optional_attr("sqlspec.adapters.spanner", "SpannerAsyncConfig")
    SpannerSyncConfig = import_optional_attr("sqlspec.adapters.spanner", "SpannerSyncConfig")
    describe_wedge = import_optional_attr("tests.integration.adapters.bigquery._wedge", "describe_wedge")
    is_emulator_wedge = import_optional_attr("tests.integration.adapters.bigquery._wedge", "is_emulator_wedge")
    _bigquery_connection_config = import_optional_attr(
        "tests.integration.fixtures.bigquery", "_bigquery_connection_config"
    )
    build_spanner_connection_config = import_optional_attr(
        "tests.integration.fixtures.spanner", "build_spanner_connection_config"
    )


@pytest.fixture
def bigquery_contract_table(bigquery_service: BigQueryService) -> ContractTable:
    """Resolve a unique fully-qualified BigQuery ContractTable for one contract test."""
    table_name = f"contract_items_{uuid4().hex[:8]}"
    return build_bigquery_contract_table(f"`{bigquery_service.project}.{bigquery_service.dataset}.{table_name}`")


@pytest.fixture(scope="session")
def _bigquery_contract_session(bigquery_service: BigQueryService) -> "Generator[BigQueryDriver, None, None]":
    """Session-scoped BigQuery driver for contract tests.

    The emulator is unreliable under repeated DDL and hangs on default-dataset job
    config, so the client is reused across the xdist group, a dotted dataset_id keeps
    the default dataset unset, and tables are referenced fully-qualified.
    """
    pytest.importorskip("google.cloud.bigquery")
    config = BigQueryConfig(
        connection_config=_bigquery_connection_config(bigquery_service),
        driver_features={"job_result_timeout": 30.0, "job_retry_deadline": 0.0, "request_timeout": 15.0},
    )
    try:
        with config.provide_session() as driver:
            yield driver
    finally:
        config.close_pool()


_bigquery_wedge_reason: "str | None" = None


@pytest.fixture
def contract_bigquery_driver(
    _bigquery_contract_session: "BigQueryDriver", bigquery_contract_table: ContractTable
) -> "BigQueryDriver":
    """Provide the session BigQuery driver with an isolated contract table per test.

    Once the emulator wedges (accepts requests but never responds), every call
    fails after the request timeout; skip the remaining BigQuery contract tests
    instead of paying that timeout per test.
    """
    pytest.importorskip("google.cloud.bigquery")
    global _bigquery_wedge_reason
    if _bigquery_wedge_reason is not None:
        pytest.skip(f"BigQuery emulator wedged earlier in this session ({_bigquery_wedge_reason})")
    try:
        _bigquery_contract_session.execute_script(bigquery_contract_table.create_sql)
    except Exception as error:
        if is_emulator_wedge(error):
            _bigquery_wedge_reason = describe_wedge(error)
            pytest.skip(f"BigQuery emulator wedged earlier in this session ({_bigquery_wedge_reason})")
        raise
    return _bigquery_contract_session


@pytest.fixture
def lifecycle_config_bigquery(bigquery_service: BigQueryService) -> "Callable[..., BigQueryConfig]":
    """Build fresh BigQuery configs for the connection-hook lifecycle contract (no pooling)."""
    pytest.importorskip("google.cloud.bigquery")

    def make(*, pooled: bool = False, driver_features: "BigQueryDriverFeatures | None" = None) -> "BigQueryConfig":
        connection_config = _bigquery_connection_config(bigquery_service)
        if driver_features is None:
            return BigQueryConfig(connection_config=connection_config)
        return BigQueryConfig(connection_config=connection_config, driver_features=driver_features)

    return make


@pytest.fixture
def migration_config_spanner_sync(spanner_service: SpannerService, spanner_database: Any) -> "Callable[..., Any]":
    """Build Spanner sync configs for migration contract tests."""
    pytest.importorskip("google.cloud.spanner")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "SpannerSyncConfig":
        return SpannerSyncConfig(
            connection_config=build_spanner_connection_config(spanner_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


@pytest.fixture
def migration_config_spanner_async(spanner_service: SpannerService, spanner_database: Any) -> "Callable[..., Any]":
    """Build Spanner async configs for migration contract tests."""
    pytest.importorskip("google.cloud.spanner")

    def make(*, script_location: str, version_table_name: str, suffix: str) -> "SpannerAsyncConfig":
        return SpannerAsyncConfig(
            connection_config=build_spanner_connection_config(spanner_service),
            migration_config={"script_location": script_location, "version_table_name": version_table_name},
        )

    return make


__all__ = (
    "_bigquery_contract_session",
    "bigquery_contract_table",
    "contract_bigquery_driver",
    "lifecycle_config_bigquery",
    "migration_config_spanner_async",
    "migration_config_spanner_sync",
)
