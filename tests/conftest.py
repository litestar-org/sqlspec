"""Root pytest configuration and shared test hooks."""

import asyncio
import functools
import importlib.machinery
import inspect
import logging
import os
import warnings
from collections.abc import AsyncGenerator, Generator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import pytest
from sqlglot.expressions import core as _sqlglot_expression_core

from sqlspec.core._pipeline import _PIPELINE_REGISTRY
from sqlspec.core.cache import _holders_lock, _statement_cache_holders, clear_all_caches, get_cache_instances
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.core.parameters._transformers import _NULL_PRUNING_TRANSFORMS
from sqlspec.utils.concurrency import create_runner
from tests.fixtures.modules import module_is_available as _module_is_available

if TYPE_CHECKING:
    from _pytest.nodes import Node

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

here = Path(__file__).parent
_ASYNC_RUNNER_KEY: Final[pytest.StashKey[asyncio.Runner]] = pytest.StashKey()
_ASYNC_RUNNER_PLUGIN_NAME: Final[str] = "sqlspec_async_runner"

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


def _find_active_runner(node: "Node") -> asyncio.Runner | None:
    """Return the active asyncio.Runner stashed on ``node`` or any enclosing collector."""
    current: Node | None = node
    while current is not None:
        runner = current.stash.get(_ASYNC_RUNNER_KEY, None)
        if runner is not None:
            return runner
        current = current.parent
    return None


def _acquire_scope_runner(request: pytest.FixtureRequest) -> asyncio.Runner:
    """Reuse an enclosing scope's runner or create and bind one to the owning scope node.

    Non-function async fixtures (session, package, module, class) share a single session-bound
    runner so narrower collector fixtures created before a session fixture never split event loops.
    """
    node: Node = request.session if request.scope != "function" else request.node
    existing = _find_active_runner(node)
    if existing is not None:
        return existing

    runner = create_runner()
    runner.__enter__()
    node.stash[_ASYNC_RUNNER_KEY] = runner

    def _close_runner() -> None:
        try:
            if _ASYNC_RUNNER_KEY in node.stash:
                del node.stash[_ASYNC_RUNNER_KEY]
        finally:
            runner.close()

    node.addfinalizer(_close_runner)
    return runner


async def _finish_async_fixture(agen: AsyncGenerator[Any, Any], fixturename: str) -> None:
    """Advance an async-generator fixture to completion and close it cleanly."""
    try:
        try:
            await agen.__anext__()
        except StopAsyncIteration:
            return
        msg = f"fixture {fixturename!r} has more than one 'yield'"
        raise RuntimeError(msg)
    finally:
        await agen.aclose()


class _AsyncRunnerPlugin:
    """Global pytest plugin executing async fixtures and tests on scoped asyncio.Runner instances."""

    __slots__ = ()

    @pytest.hookimpl(wrapper=True)
    def pytest_fixture_setup(
        self, fixturedef: pytest.FixtureDef[Any], request: pytest.FixtureRequest
    ) -> Generator[None, Any, Any]:
        """Run async coroutine and async-generator fixtures on their owning scope's asyncio.Runner."""
        original_func = fixturedef.func
        is_async_gen = inspect.isasyncgenfunction(original_func)
        is_coro = inspect.iscoroutinefunction(original_func)
        if not is_async_gen and not is_coro:
            return (yield)

        target_func: Any = original_func
        instance = request.instance
        raw_func = getattr(original_func, "__func__", None)
        if instance is not None and raw_func is not None:
            bound_self = getattr(original_func, "__self__", None)
            if bound_self is None or isinstance(instance, bound_self.__class__):
                target_func = raw_func.__get__(instance)

        fixturename = fixturedef.argname
        if is_async_gen:

            @functools.wraps(original_func)
            def _async_gen_wrapper(*args: Any, **kwargs: Any) -> Any:
                runner = _acquire_scope_runner(request)
                agen: AsyncGenerator[Any, Any] = target_func(*args, **kwargs)

                async def _setup() -> Any:
                    try:
                        return await agen.__anext__()
                    except StopAsyncIteration:
                        msg = f"{fixturename} did not yield a value"
                        raise ValueError(msg) from None

                try:
                    value = runner.run(_setup())
                except BaseException:
                    runner.run(agen.aclose())
                    raise

                request.addfinalizer(lambda: runner.run(_finish_async_fixture(agen, fixturename)))
                return value

            setattr(fixturedef, "func", _async_gen_wrapper)
        else:

            @functools.wraps(original_func)
            def _coro_wrapper(*args: Any, **kwargs: Any) -> Any:
                runner = _acquire_scope_runner(request)
                return runner.run(target_func(*args, **kwargs))

            setattr(fixturedef, "func", _coro_wrapper)

        try:
            return (yield)
        finally:
            setattr(fixturedef, "func", original_func)

    @pytest.hookimpl(tryfirst=True)
    def pytest_pyfunc_call(self, pyfuncitem: pytest.Function) -> bool | None:
        """Run async test functions on the active scope's asyncio.Runner or a fresh runner."""
        testfunction = pyfuncitem.obj
        if not inspect.iscoroutinefunction(testfunction):
            return None
        funcargs = pyfuncitem.funcargs
        testargs = {arg: funcargs[arg] for arg in pyfuncitem._fixtureinfo.argnames}
        runner = _find_active_runner(pyfuncitem)
        if runner is not None:
            runner.run(testfunction(**testargs))
        else:
            with create_runner() as fresh_runner:
                fresh_runner.run(testfunction(**testargs))
        return True


def pytest_configure(config: pytest.Config) -> None:
    """Register the global asyncio.Runner plugin so session-scoped async fixtures are intercepted."""
    if not config.pluginmanager.has_plugin(_ASYNC_RUNNER_PLUGIN_NAME):
        config.pluginmanager.register(_AsyncRunnerPlugin(), name=_ASYNC_RUNNER_PLUGIN_NAME)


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
