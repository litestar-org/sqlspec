"""Root pytest configuration and shared test hooks."""

import importlib.machinery
import logging
import os
import warnings
from collections.abc import Generator
from pathlib import Path

import pytest
from sqlglot.expressions import core as _sqlglot_expression_core

from sqlspec.core._pipeline import _PIPELINE_REGISTRY
from sqlspec.core.cache import _holders_lock, _statement_cache_holders, clear_all_caches, get_cache_instances
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.core.parameters._transformers import _NULL_PRUNING_TRANSFORMS
from tests.fixtures.modules import module_is_available as _module_is_available

warnings.filterwarnings(
    "ignore", message="You are using a Python version.*which Google will stop supporting", category=FutureWarning
)

for _logger_name, _level in {
    "httpx": logging.WARNING,
    "httpcore": logging.WARNING,
    "mysql.connector": logging.WARNING,
    "asyncmy": logging.ERROR,
    "sqlspec.migrations.tracker": logging.WARNING,
    "psycopg.pool": logging.ERROR,
}.items():
    logging.getLogger(_logger_name).setLevel(_level)

pytestmark = pytest.mark.anyio
here = Path(__file__).parent

COMPILED_EXTENSION_SUFFIXES: tuple[str, ...] = tuple(
    dict.fromkeys((*importlib.machinery.EXTENSION_SUFFIXES, ".so", ".pyd"))
)
_OPTIONAL_ENGINE_SUITES: tuple[tuple[str, str, str, str, str | None], ...] = (
    (
        "bigquery",
        "--run-bigquery-tests",
        "SQLSPEC_ENABLE_BIGQUERY_TESTS",
        "BigQuery",
        "tests/integration/adapters/bigquery",
    ),
    ("spanner", "--run-spanner-tests", "SQLSPEC_ENABLE_SPANNER_TESTS", "Spanner", "tests/integration/adapters/spanner"),
    ("mariadb", "--run-mariadb-tests", "SQLSPEC_ENABLE_MARIADB_TESTS", "MariaDB", None),
    ("alloydb", "--run-alloydb-tests", "SQLSPEC_ENABLE_ALLOYDB_TESTS", "AlloyDB Omni", None),
    ("oracle_18c", "--run-oracle-18c-tests", "SQLSPEC_ENABLE_ORACLE_18C_TESTS", "Oracle 18c", None),
    ("oracle_adb", "--run-oracle-adb-tests", "SQLSPEC_ENABLE_ORACLE_ADB_TESTS", "Oracle ADB", None),
)
_TRUTHY_ENV_VALUES: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_BACKEND_MARKERS: frozenset[str] = frozenset({
    "postgres",
    "cockroach",
    "mysql",
    "oracle",
    "mssql",
    "db2",
    "sqlite",
    "duckdb",
    "bigquery",
    "spanner",
    "snowflake",
    "gizmosql",
    "databricks",
    "sqlanywhere",
    "sybase",
    "teradata",
})


def is_compiled() -> bool:
    """Detect if sqlspec driver modules are mypyc-compiled.

    Returns:
        True when the driver modules have been compiled with mypyc.
    """
    try:
        from sqlspec.driver import _sync

        module_file = getattr(_sync, "__file__", None) or ""
        return bool(module_file and module_file.endswith(COMPILED_EXTENSION_SUFFIXES))
    except ImportError:
        return False


def is_sqlglot_compiled() -> bool:
    """Detect if the sqlglot expression classes come from the compiled sqlglotc overlay.

    Returns:
        True when ``sqlglot.expressions.core`` is a compiled extension module.
    """
    module_file = getattr(_sqlglot_expression_core, "__file__", None) or ""
    return bool(module_file and module_file.endswith(COMPILED_EXTENSION_SUFFIXES))


def pytest_report_header(config: pytest.Config) -> list[str]:
    """Report driver module origin and compilation status in pytest header."""
    _ = config
    try:
        from sqlspec.driver import _sync

        module_file = getattr(_sync, "__file__", None) or "unknown"
        status = "compiled" if is_compiled() else "interpreted"
        return [f"sqlspec driver: {status} ({module_file})"]
    except ImportError as err:
        return [f"sqlspec driver: unavailable ({err})"]


requires_interpreted = pytest.mark.skipif(
    is_compiled(), reason="Test uses interpreted subclass of compiled base (mypyc GC conflict)"
)
requires_patchable_internals = pytest.mark.skipif(
    is_compiled(), reason="Test patches module internals that mypyc binds at compile time"
)
requires_interpreted_sqlglot = pytest.mark.skipif(
    is_sqlglot_compiled(), reason="Test instantiates an interpreted subclass of a compiled sqlglot expression trait"
)


def should_run_optional_cloud_suite(cli_enabled: bool, env_var: str) -> bool:
    """Return True when an optional suite is enabled via explicit CLI flag or env var."""
    return bool(cli_enabled) or _env_flag_enabled(env_var)


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    """Skip optional adapter trees before importing unavailable dependencies."""
    _ = config
    path = str(collection_path)
    if "tests/unit/adapters/test_mssql_python" in path and not _module_is_available("mssql_python"):
        return True
    if "tests/unit/adapters/test_spanner" in path and not _module_is_available("google.cloud.spanner_v1"):
        return True
    if "tests/integration/adapters/oracle/oracledb" in path and not _module_is_available("oracledb"):
        return True
    return None


def pytest_addoption(parser: pytest.Parser) -> None:
    """Add custom pytest command line options."""
    for _, cli_flag, env_var, label, _ in _OPTIONAL_ENGINE_SUITES:
        parser.addoption(
            cli_flag,
            action="store_true",
            default=False,
            help=f"Run {label} integration tests (also accepts {env_var}=1)",
        )
    parser.addoption(
        "--only-backends",
        action="store",
        default="",
        help="Comma-separated database backend markers to keep when filtering multi-backend test files",
    )
    parser.addoption(
        "--run-compiled-adbc",
        action="store_true",
        default=False,
        help="Enable targeted ADBC validation against an installed compiled wheel; explicit interpreted-only skips remain active.",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Apply environment-sensitive collection skips and optional backend filtering."""
    raw_backends = str(config.getoption("--only-backends", default="") or "").strip()
    if raw_backends:
        allowed_backends = {name.strip().lower() for name in raw_backends.split(",") if name.strip()}
        unknown_backends = allowed_backends - _BACKEND_MARKERS
        if unknown_backends:
            msg = f"Unknown --only-backends value(s): {', '.join(sorted(unknown_backends))}"
            raise pytest.UsageError(msg)
        retained: list[pytest.Item] = []
        deselected: list[pytest.Item] = []
        for item in items:
            item_backends = {mark.name for mark in item.iter_markers() if mark.name in _BACKEND_MARKERS}
            if not item_backends or (item_backends & allowed_backends):
                retained.append(item)
            else:
                deselected.append(item)
        if deselected:
            config.hook.pytest_deselected(items=deselected)
            items[:] = retained

    disabled_suites: list[tuple[str, str | None, pytest.MarkDecorator]] = []
    for marker_name, cli_flag, env_var, label, path_fragment in _OPTIONAL_ENGINE_SUITES:
        if not should_run_optional_cloud_suite(bool(config.getoption(cli_flag, default=False)), env_var):
            disabled_suites.append((
                marker_name,
                path_fragment,
                pytest.mark.skip(reason=f"{label} integration tests require {cli_flag} or {env_var}=1"),
            ))

    if disabled_suites:
        for item in items:
            item_path = str(getattr(item, "path", getattr(item, "fspath", "")))
            for marker_name, path_fragment, skip_marker in disabled_suites:
                matches_path = path_fragment is not None and path_fragment in item_path
                if matches_path or item.get_closest_marker(marker_name) is not None:
                    item.add_marker(skip_marker)

    if not is_compiled() or config.getoption("--run-compiled-adbc", default=False):
        return

    skip_adbc = pytest.mark.skip(reason="Skip ADBC tests when running against mypyc-compiled modules.")
    for item in items:
        if item.get_closest_marker("adbc") is not None:
            item.add_marker(skip_adbc)


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    """Session-scoped asyncio-only anyio backend.

    Trio is not tested. Session scope is required so session-scoped
    async fixtures (pool configs, etc.) share a single event loop.
    """
    return "asyncio"


_GLOBAL_PARAMETER_CACHES: tuple[dict[object, object], ...] = tuple(
    cache
    for attr in (
        "_REBIND_PROCESSORS",
        "_TYPE_COERCION_DISPATCHERS",
        "_TYPE_COERCION_DISPATCHERS_BY_ID",
        "_TYPE_COERCION_PASSTHROUGH",
        "_TYPE_COERCION_FALLBACKS_CACHE",
    )
    if isinstance(cache := getattr(_processor_module, attr, None), dict)
)


def _has_populated_sql_caches() -> bool:
    """Return True when any global or L1 SQL cache has entries or recorded metrics."""
    default_cache, namespaced_cache = get_cache_instances()
    if default_cache is not None:
        default_stats = default_cache.get_stats()
        if (
            len(default_cache)
            or default_stats.total_operations
            or default_stats.evictions
            or default_stats.memory_usage
        ):
            return True
    if namespaced_cache is not None:
        for sub_cache in namespaced_cache._caches.values():
            sub_stats = sub_cache.get_stats()
            if len(sub_cache) or sub_stats.total_operations or sub_stats.evictions or sub_stats.memory_usage:
                return True
    if _PIPELINE_REGISTRY._pipelines or _NULL_PRUNING_TRANSFORMS or any(_GLOBAL_PARAMETER_CACHES):
        return True
    if _statement_cache_holders:
        with _holders_lock:
            holders = list(_statement_cache_holders)
        for holder in holders:
            query_cache = holder.query_cache
            execute_many_cache = holder._execute_many_cache
            if (
                query_cache._cache
                or query_cache._last_item is not None
                or query_cache._hits
                or query_cache._misses
                or query_cache._evictions
                or execute_many_cache._cache
                or execute_many_cache._last_item is not None
                or execute_many_cache._hits
                or execute_many_cache._misses
                or execute_many_cache._evictions
                or holder._statement_cache
                or holder._row_count_hints
                or holder._bulk_insert_sql
            ):
                return True
    return False


@pytest.fixture(scope="session", autouse=True)
def disable_sync_to_thread_warning() -> Generator[None, None, None]:
    """Suppress Litestar implicit sync-to-thread warnings for the test session."""
    previous = os.environ.get("LITESTAR_WARN_IMPLICIT_SYNC_TO_THREAD")
    os.environ["LITESTAR_WARN_IMPLICIT_SYNC_TO_THREAD"] = "0"
    if _has_populated_sql_caches():
        clear_all_caches()
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("LITESTAR_WARN_IMPLICIT_SYNC_TO_THREAD", None)
        else:
            os.environ["LITESTAR_WARN_IMPLICIT_SYNC_TO_THREAD"] = previous


@pytest.fixture(autouse=True)
def clear_sql_caches() -> Generator[None, None, None]:
    """Clear SQL caches once at post-test teardown when any cache was touched."""
    yield
    if _has_populated_sql_caches():
        clear_all_caches()


def _env_flag_enabled(name: str) -> bool:
    """Return True when an environment variable holds a truthy opt-in value."""
    return os.getenv(name, "").strip().lower() in _TRUTHY_ENV_VALUES
