"""Pytest configuration and fixtures for integration tests."""

import pkgutil
from typing import TYPE_CHECKING

import pytest

import tests.integration.fixtures as fixtures_pkg
from tests.fixtures.modules import module_is_available

if TYPE_CHECKING:
    from pytest_databases.docker.rustfs import RustfsService

_DATABASE_PLUGINS: tuple[str, ...] = (
    "pytest_databases.docker.azure_blob",
    "pytest_databases.docker.bigquery",
    "pytest_databases.docker.cockroachdb",
    "pytest_databases.docker.db2",
    "pytest_databases.docker.floci",
    "pytest_databases.docker.gizmosql",
    "pytest_databases.docker.mariadb",
    "pytest_databases.docker.mssql",
    "pytest_databases.docker.mysql",
    "pytest_databases.docker.oracle",
    "pytest_databases.docker.postgres",
    "pytest_databases.docker.rustfs",
    "pytest_databases.docker.snowflake",
    "pytest_databases.docker.spanner",
    "pytest_databases.docker.sqlanywhere",
    "pytest_databases.docker.sybase",
)

_NON_PLUGIN_FIXTURE_MODULES: frozenset[str] = frozenset({"cleanup"})

_FIXTURE_DRIVER_REQUIREMENTS: dict[str, tuple[tuple[str, ...], ...]] = {
    "adbc": (("adbc_driver_manager", "pyarrow"),),
    "adapter_cases": ((),),
    "bigquery": (("google.cloud.bigquery",),),
    "cloud_storage": ((),),
    "cockroach": (("asyncpg",), ("psycopg", "psycopg_pool")),
    "db2": (("ibm_db",),),
    "duckdb": (("duckdb",),),
    "mssql": (("arrow_odbc", "pyarrow"), ("mssql_python",), ("pymssql",)),
    "mysql": (("aiomysql",), ("asyncmy",), ("mysql.connector",), ("pymysql",)),
    "oracle": (("oracledb",),),
    "oracle_events": (("oracledb",),),
    "pg8000": (("pg8000",),),
    "postgres": (("adbc_driver_manager", "pyarrow"), ("asyncpg",), ("psqlpy",), ("psycopg", "psycopg_pool")),
    "pydrda": (("drda",),),
    "snowflake": (("snowflake.connector",),),
    "spanner": (("google.cloud.spanner",),),
    "tenant": (("psycopg",),),
    "spanner_adk": (("google.cloud.spanner",),),
    "spanner_events": (("google.cloud.spanner",),),
    "spanner_litestar": (("google.cloud.spanner", "litestar"),),
    "sqlanywhere": (("sqlanydb",),),
    "sqlite": ((),),
    "sybase": (("pymssql",),),
}


def pytest_configure(config: pytest.Config) -> None:
    """Import integration fixture plugins whose backing driver packages are installed."""
    for plugin in _DATABASE_PLUGINS:
        if not config.pluginmanager.has_plugin(plugin):
            config.pluginmanager.import_plugin(plugin)
    ordered_modules = sorted(
        pkgutil.iter_modules(fixtures_pkg.__path__), key=lambda item: (item.name == "adapter_cases", item.name)
    )
    for module_info in ordered_modules:
        if module_info.name in _NON_PLUGIN_FIXTURE_MODULES:
            continue
        requirements = _FIXTURE_DRIVER_REQUIREMENTS.get(module_info.name)
        if requirements is None or not _requirements_satisfied(requirements):
            continue
        plugin_name = f"{fixtures_pkg.__name__}.{module_info.name}"
        if not config.pluginmanager.has_plugin(plugin_name):
            config.pluginmanager.import_plugin(plugin_name)


@pytest.fixture(scope="session")
def rustfs_bucket_name(rustfs_service: "RustfsService", rustfs_default_bucket_name: str) -> str:
    """Return the verified RustFS bucket used by S3-compatible integration tests."""
    rustfs_service.ensure_bucket(rustfs_default_bucket_name)
    return rustfs_default_bucket_name


def _requirements_satisfied(requirements: tuple[tuple[str, ...], ...]) -> bool:
    """Return True when at least one required driver package group is importable."""
    return any(all(module_is_available(package) for package in group) for group in requirements)
