"""Pytest configuration and fixtures for integration tests."""

import pkgutil
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from pytest_databases import register_plugins, resolve_postgres_backend

import tests.integration.fixtures as fixtures_pkg
from sqlspec.utils.module_loader import import_optional
from tests.fixtures.modules import module_is_available

if TYPE_CHECKING:
    from pytest_databases.docker.rustfs import RustfsService
    from pytest_databases.types import PostgresServiceProtocol

_EMBEDDED_POSTGRES_PLUGIN = "pytest_databases.embedded.postgres"
_DOCKER_POSTGRES_PLUGIN = "pytest_databases.docker.postgres"
_EMBEDDED_POSTGRES_ALIAS_PLUGIN_NAME = "sqlspec_embedded_postgres_alias"


class _EmbeddedPostgresServiceAliasPlugin:
    """Expose ``postgres_service`` backed by ``postgres_any_service`` for embedded PostgreSQL runs."""

    __slots__ = ()

    @pytest.fixture(scope="session")
    def postgres_service(self, postgres_any_service: "PostgresServiceProtocol") -> "PostgresServiceProtocol":
        """Alias ``postgres_service`` to the active embedded PostgreSQL service."""
        return postgres_any_service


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
    "pytest_databases.docker.teradata",
)

_STORAGE_DOCKER_PLUGINS: tuple[str, ...] = (
    "pytest_databases.docker.azure_blob",
    "pytest_databases.docker.floci",
    "pytest_databases.docker.rustfs",
)

_NON_PLUGIN_FIXTURE_MODULES: frozenset[str] = frozenset({"cleanup"})

_FIXTURE_DRIVER_REQUIREMENTS: dict[str, tuple[tuple[str, ...], ...]] = {
    "adbc": (("adbc_driver_manager", "pyarrow"),),
    "adapter_cases": ((),),
    "bigquery": (("google.cloud.bigquery",),),
    "cloud_storage": ((),),
    "cockroach": (("asyncpg",), ("psycopg", "psycopg_pool")),
    "databricks": ((),),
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
    "teradata": ((),),
}

_BACKEND_DOCKER_PLUGINS: dict[str, tuple[str, ...]] = {
    "adbc": (),
    "bigquery": ("pytest_databases.docker.bigquery", "pytest_databases.docker.rustfs"),
    "cockroach": ("pytest_databases.docker.cockroachdb", "pytest_databases.docker.rustfs"),
    "databricks": (),
    "db2": ("pytest_databases.docker.db2", "pytest_databases.docker.rustfs"),
    "duckdb": (),
    "gizmosql": ("pytest_databases.docker.gizmosql",),
    "mssql": ("pytest_databases.docker.mssql", "pytest_databases.docker.rustfs"),
    "mysql": ("pytest_databases.docker.mysql", "pytest_databases.docker.mariadb", "pytest_databases.docker.rustfs"),
    "oracle": ("pytest_databases.docker.oracle", "pytest_databases.docker.rustfs"),
    "postgres": ("pytest_databases.docker.postgres", "pytest_databases.docker.rustfs"),
    "pydrda": ("pytest_databases.docker.db2",),
    "snowflake": ("pytest_databases.docker.snowflake",),
    "spanner": ("pytest_databases.docker.spanner",),
    "sqlanywhere": ("pytest_databases.docker.sqlanywhere",),
    "sqlite": (),
    "sybase": ("pytest_databases.docker.sybase",),
    "teradata": ("pytest_databases.docker.teradata",),
}

_BACKEND_FIXTURE_MODULES: dict[str, tuple[str, ...]] = {
    "adbc": ("adbc",),
    "bigquery": ("bigquery", "adbc"),
    "cockroach": ("cockroach",),
    "databricks": ("databricks",),
    "db2": ("db2", "adbc", "pydrda"),
    "duckdb": ("duckdb", "adbc"),
    "gizmosql": ("adbc",),
    "mssql": ("mssql",),
    "mysql": ("mysql",),
    "oracle": ("oracle", "oracle_events", "adbc"),
    "postgres": ("postgres", "pg8000", "adbc", "tenant"),
    "pydrda": ("db2", "pydrda"),
    "snowflake": ("snowflake", "adbc"),
    "spanner": ("spanner", "spanner_adk", "spanner_events", "spanner_litestar"),
    "sqlanywhere": ("sqlanywhere",),
    "sqlite": ("sqlite", "adbc"),
    "sybase": ("sybase",),
    "teradata": ("teradata", "adbc"),
}

_ADBC_BACKENDS: frozenset[str] = frozenset({
    "bigquery",
    "db2",
    "duckdb",
    "gizmosql",
    "oracle",
    "postgres",
    "snowflake",
    "sqlite",
})

_TENANT_COMMIT_BACKENDS: frozenset[str] = frozenset({
    "cockroach",
    "db2",
    "mssql",
    "mysql",
    "oracle",
    "postgres",
    "spanner",
})

_DOCKER_FIXTURE_PLUGIN_MAP: dict[str, str] = {
    "alloydb_omni_service": "pytest_databases.docker.postgres",
    "azure_blob_service": "pytest_databases.docker.azure_blob",
    "bigquery_service": "pytest_databases.docker.bigquery",
    "cockroachdb_service": "pytest_databases.docker.cockroachdb",
    "db2_service": "pytest_databases.docker.db2",
    "floci_aws_service": "pytest_databases.docker.floci",
    "floci_gcp_service": "pytest_databases.docker.floci",
    "gizmosql_service": "pytest_databases.docker.gizmosql",
    "mariadb_service": "pytest_databases.docker.mariadb",
    "mssql_service": "pytest_databases.docker.mssql",
    "mysql_replication_service": "pytest_databases.docker.mysql",
    "mysql_service": "pytest_databases.docker.mysql",
    "oracle_18c_service": "pytest_databases.docker.oracle",
    "oracle_23ai_service": "pytest_databases.docker.oracle",
    "oracle_26ai_service": "pytest_databases.docker.oracle",
    "oracle_service": "pytest_databases.docker.oracle",
    "paradedb_service": "pytest_databases.docker.postgres",
    "pgbouncer_service": "pytest_databases.docker.postgres",
    "pgbouncer_statement_service": "pytest_databases.docker.postgres",
    "pgbouncer_transaction_service": "pytest_databases.docker.postgres",
    "pgvector_service": "pytest_databases.docker.postgres",
    "postgres_any_service": "pytest_databases.docker.postgres",
    "postgres_logical_service": "pytest_databases.docker.postgres",
    "postgres_replication_service": "pytest_databases.docker.postgres",
    "postgres_service": "pytest_databases.docker.postgres",
    "rustfs_bucket_name": "pytest_databases.docker.rustfs",
    "rustfs_default_bucket_name": "pytest_databases.docker.rustfs",
    "rustfs_service": "pytest_databases.docker.rustfs",
    "snowflake_service": "pytest_databases.docker.snowflake",
    "spanner_service": "pytest_databases.docker.spanner",
    "sqlanywhere_service": "pytest_databases.docker.sqlanywhere",
    "sybase_service": "pytest_databases.docker.sybase",
    "teradata_service": "pytest_databases.docker.teradata",
}

_ADAPTER_OPTIONAL_DRIVER_MODULES: dict[str, str] = {
    "adbc": "adbc_driver_manager",
    "aiomysql": "aiomysql",
    "aiosqlite": "aiosqlite",
    "arrow_odbc": "arrow_odbc",
    "asyncmy": "asyncmy",
    "asyncpg": "asyncpg",
    "bigquery": "google.cloud.bigquery",
    "cockroach_asyncpg": "asyncpg",
    "cockroach_psycopg": "psycopg",
    "databricks": "databricks.sql",
    "db2": "ibm_db",
    "duckdb": "duckdb",
    "mssql_python": "mssql_python",
    "mysqlconnector": "mysql.connector",
    "oracledb": "oracledb",
    "pg8000": "pg8000",
    "psqlpy": "psqlpy",
    "psycopg": "psycopg",
    "pydrda": "drda",
    "pymssql": "pymssql",
    "pymysql": "pymysql",
    "snowflake": "snowflake.connector",
    "spanner": "google.cloud.spanner",
    "sqlanywhere": "sqlanydb",
    "sybase": "pymssql",
    "teradata": "teradatasql",
}


def pytest_configure(config: pytest.Config) -> None:
    """Import integration Docker, embedded, and fixture plugins scoped to the requested backends and paths."""
    selected_service_plugins, selected_fixture_modules = _resolve_integration_plugins(config)
    if selected_service_plugins:
        register_plugins(config, *selected_service_plugins)
    if _EMBEDDED_POSTGRES_PLUGIN in selected_service_plugins and not config.pluginmanager.has_plugin(
        _EMBEDDED_POSTGRES_ALIAS_PLUGIN_NAME
    ):
        config.pluginmanager.register(_EmbeddedPostgresServiceAliasPlugin(), name=_EMBEDDED_POSTGRES_ALIAS_PLUGIN_NAME)

    ordered_modules = sorted(
        pkgutil.iter_modules(fixtures_pkg.__path__), key=lambda item: (item.name == "adapter_cases", item.name)
    )
    for module_info in ordered_modules:
        if module_info.name in _NON_PLUGIN_FIXTURE_MODULES:
            continue
        if selected_fixture_modules is not None and module_info.name not in selected_fixture_modules:
            continue
        requirements = _FIXTURE_DRIVER_REQUIREMENTS.get(module_info.name)
        if requirements is None or not _requirements_satisfied(requirements):
            continue
        plugin_name = f"{fixtures_pkg.__name__}.{module_info.name}"
        if not config.pluginmanager.has_plugin(plugin_name):
            config.pluginmanager.import_plugin(plugin_name)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip integration tests whose Docker service plugin was omitted for a containerless or scoped run."""
    has_embedded_postgres = config.pluginmanager.has_plugin(_EMBEDDED_POSTGRES_PLUGIN)
    for item in items:
        fixturenames: tuple[str, ...] = getattr(item, "fixturenames", ())
        for fixture_name in fixturenames:
            required_plugin = _DOCKER_FIXTURE_PLUGIN_MAP.get(fixture_name)
            if required_plugin is None:
                continue
            if fixture_name in {"postgres_service", "postgres_any_service"} and has_embedded_postgres:
                continue
            if not config.pluginmanager.has_plugin(required_plugin):
                item.add_marker(
                    pytest.mark.skip(
                        reason=f"Requires {required_plugin} fixture '{fixture_name}' (not loaded for scoped run)"
                    )
                )
                break


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Skip cross-adapter metadata registry checks when an optional native driver cannot be loaded."""
    if getattr(item, "originalname", "") != "test_driver_feature_honesty_registry_covers_enabled_adapters":
        return
    callspec = getattr(item, "callspec", None)
    if callspec is None:
        return
    adapter = callspec.params.get("adapter")
    if not isinstance(adapter, str):
        return
    driver_module = _ADAPTER_OPTIONAL_DRIVER_MODULES.get(adapter)
    if driver_module is not None and import_optional(driver_module) is None:
        pytest.skip(f"Optional driver '{driver_module}' for adapter '{adapter}' is unavailable")


@pytest.fixture(scope="session")
def rustfs_bucket_name(rustfs_service: "RustfsService", rustfs_default_bucket_name: str) -> str:
    """Return the verified RustFS bucket used by S3-compatible integration tests."""
    rustfs_service.ensure_bucket(rustfs_default_bucket_name)
    return rustfs_default_bucket_name


def _requirements_satisfied(requirements: tuple[tuple[str, ...], ...]) -> bool:
    """Return True when at least one required driver package group is importable."""
    return any(all(module_is_available(package) for package in group) for group in requirements)


def _normalize_target_arg(raw_arg: str, rootpath: Path) -> str:
    """Normalize a pytest positional target argument to a POSIX repo-relative path."""
    path_part = raw_arg.split("::", 1)[0].strip()
    if not path_part:
        return ""
    candidate = Path(path_part)
    if candidate.is_absolute():
        try:
            candidate = candidate.resolve().relative_to(rootpath.resolve())
        except ValueError:
            return path_part.replace("\\", "/").lstrip("./")
    return candidate.as_posix().lstrip("./").rstrip("/")


def _parse_only_backends(config: pytest.Config) -> set[str]:
    """Return normalized backend names requested via ``--only-backends``."""
    raw_backends = str(config.getoption("--only-backends", default="") or "").strip()
    if not raw_backends:
        return set()
    return {name.strip().lower() for name in raw_backends.split(",") if name.strip()}


def _all_database_plugins(postgres_backend: str) -> tuple[str, ...]:
    """Return the full database plugin set with PostgreSQL routed to the selected backend."""
    if postgres_backend != "embedded":
        return _DATABASE_PLUGINS
    return tuple(
        _EMBEDDED_POSTGRES_PLUGIN if plugin == _DOCKER_POSTGRES_PLUGIN else plugin for plugin in _DATABASE_PLUGINS
    )


def _resolve_integration_plugins(config: pytest.Config) -> tuple[tuple[str, ...], set[str] | None]:
    """Determine which service plugins and fixture modules are required for the current pytest invocation.

    Scopes plugin registration from ``--only-backends``, ``--postgres-backend``, and positional
    test paths in ``config.args`` so containerless runs (e.g. ``sqlite``/``duckdb`` or
    ``--postgres-backend=embedded``) avoid loading unnecessary Docker plugins or unrelated
    backend fixture modules. Broad unscoped invocations retain full plugin registration.

    Args:
        config: Active pytest configuration.

    Returns:
        Tuple of ``(service_plugins, allowed_fixture_modules)`` where
        ``allowed_fixture_modules`` is ``None`` when all fixture modules remain eligible.
    """
    postgres_backend = resolve_postgres_backend(config)
    explicit_backends = _parse_only_backends(config)
    normalized_targets = [_normalize_target_arg(arg, config.rootpath) for arg in config.args]
    integration_targets = [
        target
        for target in normalized_targets
        if target in {"", ".", "tests"} or target.startswith("tests/integration")
    ]

    if not explicit_backends and (
        not integration_targets
        or any(
            target in {"", ".", "tests", "tests/integration", "tests/integration/adapters"}
            for target in integration_targets
        )
    ):
        return _all_database_plugins(postgres_backend), None

    active_backends: set[str] = set(explicit_backends)
    extra_docker_plugins: set[str] = set()
    extra_fixture_modules: set[str] = set()
    needs_adapter_cases = False
    is_broad_target = not integration_targets or any(
        target in {"", ".", "tests", "tests/integration", "tests/integration/adapters"}
        for target in integration_targets
    )

    if is_broad_target:
        needs_adapter_cases = True

    for target in integration_targets:
        if target in {"", ".", "tests", "tests/integration", "tests/integration/adapters"}:
            continue

        if target.startswith("tests/integration/storage"):
            extra_docker_plugins.update(_STORAGE_DOCKER_PLUGINS)
            extra_fixture_modules.update({"cloud_storage", "sqlite"})
            continue

        if target.startswith(("tests/integration/cli", "tests/integration/builder")):
            extra_fixture_modules.update({"sqlite", "duckdb"})
            continue

        if target.startswith("tests/integration/migrations"):
            extra_fixture_modules.update({"sqlite", "duckdb"})
            if not explicit_backends:
                if target.endswith("_postgres.py"):
                    active_backends.add("postgres")
                elif target.endswith("test_lease_lock_backends.py"):
                    active_backends.update({"cockroach", "oracle", "postgres"})
                elif target == "tests/integration/migrations":
                    active_backends.update({"cockroach", "oracle", "postgres"})
            continue

        if target.startswith("tests/integration/observability"):
            extra_fixture_modules.add("sqlite")
            if not explicit_backends:
                active_backends.add("postgres")
            continue

        if target.startswith("tests/integration/extensions"):
            extra_fixture_modules.update({"sqlite", "duckdb"})
            if target.endswith("test_adbc_reconcile.py"):
                extra_fixture_modules.add("adbc")
                if not explicit_backends:
                    active_backends.update(_ADBC_BACKENDS)
            elif not explicit_backends:
                active_backends.add("postgres")
                extra_fixture_modules.add("tenant")
            continue

        if target == "tests/integration/adapters/test_collection_groups.py":
            continue

        if target == "tests/integration/adapters/test_tenant_commit_semantics.py":
            extra_fixture_modules.add("tenant")
            if not explicit_backends:
                active_backends.update(_TENANT_COMMIT_BACKENDS)
            continue

        if target.startswith("tests/integration/adapters/"):
            sub_parts = target.removeprefix("tests/integration/adapters/").split("/")
            family = sub_parts[0]
            if family == "adbc":
                extra_fixture_modules.add("adbc")
                if len(sub_parts) > 1 and sub_parts[-1] == "test_shared.py":
                    needs_adapter_cases = True
                    continue
                if len(sub_parts) == 1:
                    needs_adapter_cases = True
                    if not explicit_backends:
                        active_backends.update(_ADBC_BACKENDS)
                    continue
                if len(sub_parts) > 1 and "teradata" in sub_parts[-1]:
                    if not explicit_backends or "teradata" in explicit_backends:
                        active_backends.add("teradata")
                elif not explicit_backends:
                    active_backends.update(_ADBC_BACKENDS)
                continue

            if family in _BACKEND_FIXTURE_MODULES:
                if not explicit_backends:
                    active_backends.add(family)
                if len(sub_parts) == 1 or sub_parts[-1] == "test_shared.py":
                    needs_adapter_cases = True
                if "test_native_storage" in sub_parts[-1]:
                    extra_docker_plugins.add("pytest_databases.docker.rustfs")
                    extra_fixture_modules.update(_BACKEND_FIXTURE_MODULES[family])
                continue

        if not explicit_backends:
            return _all_database_plugins(postgres_backend), None

    service_plugins: set[str] = set(extra_docker_plugins)
    fixture_modules: set[str] = set(extra_fixture_modules)
    for backend in active_backends:
        if backend == "postgres" and postgres_backend == "embedded":
            service_plugins.add(_EMBEDDED_POSTGRES_PLUGIN)
        else:
            service_plugins.update(_BACKEND_DOCKER_PLUGINS.get(backend, ()))
        fixture_modules.update(_BACKEND_FIXTURE_MODULES.get(backend, ()))

    if needs_adapter_cases:
        fixture_modules.add("adapter_cases")

    ordered_catalog = _all_database_plugins(postgres_backend)
    ordered_plugins = tuple(plugin for plugin in ordered_catalog if plugin in service_plugins)
    return ordered_plugins, fixture_modules
