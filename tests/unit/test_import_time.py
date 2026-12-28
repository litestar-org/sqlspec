"""Regression tests for import-time optional dependency leakage."""

import ast
import concurrent.futures
import functools
import importlib
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

pytestmark = [pytest.mark.repo_meta, pytest.mark.xdist_group("import_time")]

FORBIDDEN = (
    "pandas",
    "polars",
    "pyarrow",
    "litestar",
    "pydantic",
    "opentelemetry",
    "prometheus_client",
    "asyncpg",
    "rich",
    "sqlglot",
    "uuid_utils",
    "fastnanoid",
)

_RESULT_PREFIX = "__SQLSPEC_PROBE_RESULT__:"
_ADAPTER_IMPORT_HINT = re.compile(r"sqlspec\.adapters(?:\.(\w+)|\s+import\b)|^\s*from\s+\.\.", re.MULTILINE)

_FIRST_USE_CASES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("from sqlspec.builder import QueryBuilder", ("sqlspec.builder._factory",)),
    ("from sqlspec.migrations import SyncMigrationTracker", ("sqlspec.migrations.commands", "rich")),
    (
        "from sqlspec.extensions.events import EventRuntimeHints",
        ("sqlspec.extensions.events._channel", "sqlspec.migrations"),
    ),
    (
        "from sqlspec import SQLSpec; from sqlspec.adapters.sqlite import SqliteConfig; manager = SQLSpec(); config = manager.add_config(SqliteConfig());\nwith manager.provide_session(config) as session: assert session.select_value('SELECT 1') == 1\nconfig.close_pool()",
        ("sqlspec.migrations.commands", "sqlspec.builder._factory", "rich", "asyncpg"),
    ),
)

_MIGRATION_TRACKER_CASES: tuple[tuple[str, str, str, str, str | None], ...] = (
    ("sqlspec.adapters.db2.migrations", "Db2SyncMigrationTracker", "ibm_db", "APP.VERSIONS", "APP"),
    ("sqlspec.adapters.db2.migrations", "Db2SyncMigrationTracker", "ibm_db", '"app".VERSIONS', '"app"'),
    ("sqlspec.adapters.db2.migrations", "Db2SyncMigrationTracker", "ibm_db", "VERSIONS", None),
    ("sqlspec.adapters.pydrda.migrations", "PydrdaSyncMigrationTracker", "drda", "APP.VERSIONS", "APP"),
    ("sqlspec.adapters.pydrda.migrations", "PydrdaSyncMigrationTracker", "drda", '"app".VERSIONS', '"app"'),
    ("sqlspec.adapters.pydrda.migrations", "PydrdaSyncMigrationTracker", "drda", "VERSIONS", None),
)

ADAPTER_DRIVERS: dict[str, tuple[str, ...]] = {
    "adbc": ("adbc_driver_manager",),
    "aiomysql": ("aiomysql",),
    "aiosqlite": ("aiosqlite",),
    "arrow_odbc": ("arrow_odbc",),
    "asyncmy": ("asyncmy",),
    "asyncpg": ("asyncpg",),
    "bigquery": ("google.cloud.bigquery",),
    "cockroach_asyncpg": ("asyncpg",),
    "cockroach_psycopg": ("psycopg",),
    "databricks": ("databricks.sql",),
    "db2": ("ibm_db", "ibm_db_dbi"),
    "duckdb": ("duckdb",),
    "mssql_python": ("mssql_python",),
    "mysqlconnector": ("mysql.connector",),
    "oracledb": ("oracledb",),
    "pg8000": ("pg8000",),
    "psqlpy": ("psqlpy",),
    "psycopg": ("psycopg",),
    "pydrda": ("drda",),
    "pymssql": ("pymssql",),
    "pymysql": ("pymysql",),
    "snowflake": ("snowflake.connector",),
    "spanner": ("google.cloud.spanner_v1",),
    "sqlanywhere": ("sqlanydb",),
    "sqlite": (),
    "sybase": ("pymssql",),
    "teradata": (),
}
"""Driver module(s) each adapter imports; every package under ``sqlspec/adapters/`` must be registered."""

LAZY_ADAPTER_CONFIGS: dict[str, tuple[str, str]] = {
    "databricks": ("DatabricksConfig", "databricks-sql-connector"),
    "snowflake": ("SnowflakeConfig", "snowflake-connector-python"),
}
"""Adapters that report optional SDK availability when opening a physical connection."""

DRIVER_PACKAGE_DEPENDENCIES: dict[str, tuple[str, ...]] = {"aiomysql": ("pymysql",)}
"""Other registered driver modules that a driver package itself depends on (aiomysql requires PyMySQL)."""

SECONDARY_OPTIONAL_MODULES = (
    "pyarrow",
    "pandas",
    "polars",
    "numpy",
    "pgvector",
    "rich",
    "opentelemetry",
    "litestar",
    "pydantic",
    "fsspec",
    "obstore",
    "google.cloud.storage",
    "google.cloud.sql.connector",
    "google.cloud.alloydb.connector",
)

DRIVER_OWNED_OPTIONAL_IMPORTS: dict[str, frozenset[str]] = {
    "adbc": frozenset({"pyarrow", "pandas", "polars", "numpy"}),
    "arrow_odbc": frozenset({"pyarrow", "numpy"}),
    "bigquery": frozenset({"pyarrow", "pandas", "numpy", "opentelemetry"}),
    "mysqlconnector": frozenset({"opentelemetry"}),
    "spanner": frozenset({"opentelemetry"}),
}
"""Optional modules the driver SDK imports on its own when installed; sqlspec code does not import them."""

DIALECT_DICTIONARY_LAZY_EXPORTS: dict[str, tuple[str, ...]] = {
    "bigquery": ("BigQueryAsyncDataDictionary", "BigQueryMetadataScope", "BigQuerySyncDataDictionary"),
    "cockroachdb": ("CockroachDBAsyncDataDictionary", "CockroachDBSyncDataDictionary"),
    "databricks": ("DatabricksSyncDataDictionary",),
    "db2": (
        "Db2AsyncDataDictionary",
        "Db2SyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_db2_version",
    ),
    "duckdb": ("DuckDBAsyncDataDictionary", "DuckDBSyncDataDictionary"),
    "mariadb": ("MariaDBAsyncDataDictionary", "MariaDBSyncDataDictionary"),
    "mssql": ("MssqlAsyncDataDictionary", "MssqlSyncDataDictionary"),
    "mysql": ("MySQLAsyncDataDictionary", "MySQLSyncDataDictionary"),
    "oracle": (
        "JSONStorageType",
        "OracleAsyncDataDictionary",
        "OracleSyncDataDictionary",
        "OracleVersionInfo",
        "storage_type_from_version",
    ),
    "postgres": ("PostgresAsyncDataDictionary", "PostgresSyncDataDictionary"),
    "snowflake": ("SnowflakeSyncDataDictionary",),
    "spanner": ("SpannerAsyncDataDictionary", "SpannerSyncDataDictionary"),
    "sqlanywhere": (
        "SqlanywhereSyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_sqlanywhere_version",
    ),
    "sqlite": ("SqliteAsyncDataDictionary", "SqliteSyncDataDictionary"),
    "sybase": (
        "SybaseSyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_sybase_version",
    ),
    "teradata": (
        "TeradataSyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_teradata_version",
    ),
}
"""Lazy PEP 562 ``dictionary.py`` exports declared by each shared dialect package."""

DIALECT_DICTIONARY_PACKAGES: tuple[str, ...] = tuple(DIALECT_DICTIONARY_LAZY_EXPORTS)
"""Shared data-dictionary dialect packages exposing PEP 562 lazy dictionary exports."""

COMPILED_BARREL_FREE_MODULES: tuple[str, ...] = (
    "sqlspec/adapters/db2/migrations.py",
    "sqlspec/adapters/mssql_python/migrations.py",
    "sqlspec/adapters/oracledb/migrations.py",
    "sqlspec/adapters/pg8000/adk/_sql.py",
    "sqlspec/adapters/pg8000/type_converter.py",
    "sqlspec/adapters/pydrda/adk/_sql.py",
    "sqlspec/adapters/pydrda/migrations.py",
    "sqlspec/adapters/pymssql/migrations.py",
    "sqlspec/adapters/sqlanywhere/migrations.py",
    "sqlspec/adapters/sybase/migrations.py",
    "sqlspec/extensions/adk/maintenance.py",
    "sqlspec/extensions/adk/migrations/reconcile.py",
    "sqlspec/extensions/events/migrations/reconcile.py",
    "sqlspec/extensions/litestar/tenant.py",
)
"""Compiled modules that must import directly from compiled submodules rather than excluded package barrels."""

EXCLUDED_PACKAGE_BARRELS: frozenset[str] = frozenset({
    "sqlspec.builder",
    "sqlspec.driver",
    "sqlspec.observability",
    "sqlspec.utils.serializers",
    "sqlspec.utils.tenant",
    "sqlspec.extensions.events",
    "sqlspec.extensions.adk",
    "sqlspec.extensions.adk.memory",
})
"""Excluded package ``__init__.py`` barrels that compiled modules must not import from."""


def _run_probe(script: str) -> subprocess.CompletedProcess[str]:
    """Execute a fresh Python interpreter probe script."""
    return subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)


def _parse_probe_json(stdout: str) -> Any:
    """Extract the trailing sentinel-prefixed JSON payload from probe stdout."""
    for line in reversed(stdout.splitlines()):
        if line.startswith(_RESULT_PREFIX):
            return json.loads(line.removeprefix(_RESULT_PREFIX))
    msg = f"Missing {_RESULT_PREFIX} payload in probe stdout: {stdout!r}"
    raise AssertionError(msg)


def _probe_max_workers(task_count: int) -> int:
    """Return bounded thread concurrency for subprocess probes pinned to one xdist worker."""
    if task_count <= 1:
        return 1
    return min(task_count, os.cpu_count() or 4, 6)


@functools.cache
def _read_source_text(path_str: str) -> str:
    """Read a Python source file once per test process."""
    return Path(path_str).read_text(encoding="utf-8")


@functools.cache
def _parse_source_ast(path_str: str) -> ast.Module:
    """Parse a Python source file into an AST once per test process."""
    return ast.parse(_read_source_text(path_str), filename=path_str)


def _probe_adapter_isolation(adapter: str) -> dict[str, Any]:
    """Run one fresh subprocess verifying both other-driver isolation and secondary optional imports."""
    own = sorted({*ADAPTER_DRIVERS[adapter], *DRIVER_PACKAGE_DEPENDENCIES.get(adapter, ())})
    blocked = sorted({name for drivers in ADAPTER_DRIVERS.values() for name in drivers} - set(own))
    allowed = sorted(DRIVER_OWNED_OPTIONAL_IMPORTS.get(adapter, frozenset()))
    script = f"""
import importlib
import importlib.abc
import json
import sys

own = {own!r}
blocked = {blocked!r}
secondary = {SECONDARY_OPTIONAL_MODULES!r}
allowed = set({allowed!r})

class BlockOtherDrivers(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if any(fullname == name or fullname.startswith(name + ".") for name in blocked):
            raise ModuleNotFoundError(f"No module named {{fullname!r}}", name=fullname)
        return None

sys.meta_path.insert(0, BlockOtherDrivers())
try:
    package = importlib.import_module("sqlspec.adapters.{adapter}")
except OSError as exc:
    for driver_name in own:
        try:
            importlib.import_module(driver_name)
        except OSError as driver_exc:
            print({_RESULT_PREFIX!r} + json.dumps({{"status": "skip", "reason": f"{adapter} native driver library unavailable: {{driver_exc}}"}}))
            raise SystemExit(0)
    raise
leaked = [m for m in secondary if m in sys.modules and m not in allowed]
for name in getattr(package, "__all__", ()):
    getattr(package, name)
print({_RESULT_PREFIX!r} + json.dumps({{"status": "ok", "leaked": leaked}}))
"""
    result = _run_probe(script)
    if result.returncode != 0:
        return {"status": "error", "stderr": result.stderr, "stdout": result.stdout}
    parsed = _parse_probe_json(result.stdout)
    return dict(parsed)


@pytest.fixture(scope="module")
def _bare_sqlspec_import_snapshot() -> tuple[str, frozenset[str]]:
    """Capture ``sqlspec.__version__`` and ``sys.modules`` from a single fresh ``import sqlspec`` probe."""
    script = (
        "import json, sys, sqlspec; "
        f"print({_RESULT_PREFIX!r} + json.dumps({{'version': sqlspec.__version__, 'modules': sorted(sys.modules)}}))"
    )
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr
    payload = _parse_probe_json(result.stdout)
    return str(payload["version"]), frozenset(payload["modules"])


@pytest.fixture(scope="module")
def _first_use_probe_results(request: pytest.FixtureRequest) -> dict[str, subprocess.CompletedProcess[str]]:
    """Run collected first-use import isolation probes concurrently in fresh subprocesses."""
    needed: list[tuple[str, tuple[str, ...]]] = []
    seen: set[str] = set()
    for item in request.session.items:
        if getattr(item, "originalname", None) == "test_first_use_avoids_unrelated_imports":
            callspec = getattr(item, "callspec", None)
            if callspec is not None:
                stmt = callspec.params["statement"]
                unused = callspec.params["unused"]
                if stmt not in seen:
                    seen.add(stmt)
                    needed.append((stmt, unused))
    if not needed:
        needed = list(_FIRST_USE_CASES)

    def _run_case(case: tuple[str, tuple[str, ...]]) -> tuple[str, subprocess.CompletedProcess[str]]:
        stmt, unused = case
        script = f"import sys\n{stmt}\nassert not set({unused!r}).intersection(sys.modules)"
        return stmt, _run_probe(script)

    workers = _probe_max_workers(len(needed))
    if workers == 1:
        return dict(_run_case(case) for case in needed)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        return dict(executor.map(_run_case, needed))


@pytest.fixture(scope="module")
def _missing_driver_probe_results() -> dict[str, dict[str, Any]]:
    """Verify missing-driver errors for all eager and lazy adapters in one fresh subprocess."""
    eager_adapters = {
        name: drivers
        for name, drivers in sorted(ADAPTER_DRIVERS.items())
        if drivers and name not in LAZY_ADAPTER_CONFIGS
    }
    lazy_adapters = {
        name: (ADAPTER_DRIVERS[name], LAZY_ADAPTER_CONFIGS[name][0], LAZY_ADAPTER_CONFIGS[name][1])
        for name in sorted(LAZY_ADAPTER_CONFIGS)
    }
    script = f"""
import importlib
import importlib.abc
import json
import sys

eager_adapters = {eager_adapters!r}
lazy_adapters = {lazy_adapters!r}

class BlockDriver(importlib.abc.MetaPathFinder):
    def __init__(self):
        self.blocked = ()

    def find_spec(self, fullname, path, target=None):
        if any(fullname == name or fullname.startswith(name + ".") for name in self.blocked):
            raise ModuleNotFoundError(f"No module named {{fullname!r}}", name=fullname)
        return None

finder = BlockDriver()
sys.meta_path.insert(0, finder)

def _purge(prefixes):
    for mod_name in list(sys.modules):
        if mod_name == "sqlspec.adapters" or mod_name.startswith("sqlspec.adapters.") or any(
            mod_name == prefix or mod_name.startswith(prefix + ".") for prefix in prefixes
        ):
            sys.modules.pop(mod_name, None)
    importlib.invalidate_caches()

results = {{}}
for adapter, drivers in eager_adapters.items():
    _purge(drivers)
    finder.blocked = drivers
    try:
        importlib.import_module(f"sqlspec.adapters.{{adapter}}")
    except ModuleNotFoundError as exc:
        matched = bool(
            exc.name
            and any(
                exc.name == name or exc.name.startswith(name + ".") or name.startswith(exc.name + ".")
                for name in drivers
            )
        )
        results[adapter] = {{"ok": matched, "error": f"unexpected missing module: {{exc.name!r}}" if not matched else ""}}
    except BaseException as exc:
        results[adapter] = {{"ok": False, "error": f"{{type(exc).__name__}}: {{exc}}"}}
    else:
        results[adapter] = {{"ok": False, "error": "adapter imported without its driver"}}

from sqlspec.exceptions import MissingDependencyError

for adapter, (drivers, config_name, install_package) in lazy_adapters.items():
    _purge(drivers)
    finder.blocked = drivers
    try:
        package = importlib.import_module(f"sqlspec.adapters.{{adapter}}")
        config = getattr(package, config_name)()
        try:
            config.create_connection()
        except MissingDependencyError as exc:
            ok = install_package in str(exc)
            results[adapter] = {{"ok": ok, "error": "" if ok else f"missing {{install_package!r}} in {{exc}}"}}
        else:
            results[adapter] = {{"ok": False, "error": "physical connection opened without its driver SDK"}}
    except BaseException as exc:
        results[adapter] = {{"ok": False, "error": f"{{type(exc).__name__}}: {{exc}}"}}

print({_RESULT_PREFIX!r} + json.dumps(results))
"""
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr
    return dict(_parse_probe_json(result.stdout))


@pytest.fixture(scope="module")
def _adapter_isolation_probe_results(request: pytest.FixtureRequest) -> dict[str, dict[str, Any]]:
    """Run one fresh subprocess per collected adapter for driver-blocking and secondary-import checks."""
    target_tests = {
        "test_adapter_imports_with_every_other_driver_blocked",
        "test_adapter_import_does_not_load_secondary_optional_modules",
    }
    needed: list[str] = []
    seen: set[str] = set()
    for item in request.session.items:
        if getattr(item, "originalname", None) in target_tests:
            callspec = getattr(item, "callspec", None)
            if callspec is not None:
                adapter = str(callspec.params["adapter"])
                if adapter not in seen:
                    seen.add(adapter)
                    needed.append(adapter)
    if not needed:
        return {}

    workers = _probe_max_workers(len(needed))
    if workers == 1:
        return {adapter: _probe_adapter_isolation(adapter) for adapter in needed}
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        return dict(zip(needed, executor.map(_probe_adapter_isolation, needed), strict=True))


@pytest.fixture(scope="module")
def _dialect_dictionary_probe_results() -> dict[str, Any]:
    """Verify lazy loading and concurrent resolution across all dialect dictionaries in one fresh subprocess."""
    blocked = _blocked_dialect_drivers()
    script = f"""
import concurrent.futures
import importlib
import importlib.abc
import json
import sys
import threading

blocked = {blocked!r}
lazy_exports_by_dialect = {DIALECT_DICTIONARY_LAZY_EXPORTS!r}

class BlockAllDrivers(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if any(fullname == name or fullname.startswith(name + ".") for name in blocked):
            raise ModuleNotFoundError(f"No module named {{fullname!r}}", name=fullname)
        return None

sys.meta_path.insert(0, BlockAllDrivers())

def _loaded_dicts():
    return [
        name
        for name in sys.modules
        if name.startswith("sqlspec.data_dictionary.dialects.") and name.endswith(".dictionary")
    ]

def _loaded_drivers():
    return [name for name in sys.modules if name == "sqlspec.driver" or name.startswith("sqlspec.driver.")]

def _loaded_adapters():
    return [name for name in sys.modules if name == "sqlspec.adapters" or name.startswith("sqlspec.adapters.")]

def _loaded_blocked():
    return [
        name
        for name in sys.modules
        if any(name == driver or name.startswith(driver + ".") for driver in blocked)
    ]

import sqlspec.data_dictionary.dialects

assert not _loaded_dicts(), f"eagerly loaded dialect dictionaries: {{_loaded_dicts()}}"
assert not _loaded_drivers(), f"eagerly loaded sqlspec.driver modules: {{_loaded_drivers()}}"
assert not _loaded_adapters(), f"eagerly loaded adapter modules: {{_loaded_adapters()}}"
assert not _loaded_blocked(), f"eagerly loaded blocked drivers: {{_loaded_blocked()}}"

packages = {{}}
for dialect, lazy_exports in lazy_exports_by_dialect.items():
    pkg_name = f"sqlspec.data_dictionary.dialects.{{dialect}}"
    pkg = importlib.import_module(pkg_name)
    packages[dialect] = pkg
    assert not _loaded_dicts(), f"{{dialect}}: bare import eagerly loaded dictionaries: {{_loaded_dicts()}}"
    assert not _loaded_drivers(), f"{{dialect}}: bare import eagerly loaded sqlspec.driver: {{_loaded_drivers()}}"

    names = dir(pkg)
    assert len(names) == len(set(names)), f"{{dialect}}: duplicate dir() entries before load: {{names}}"
    assert set(pkg.__all__).issubset(set(names)), (
        f"missing __all__ export in dir({{pkg_name}}): {{sorted(set(pkg.__all__) - set(names))}}"
    )
    for export_name in lazy_exports:
        assert export_name in names, f"missing lazy export {{export_name!r}} in dir({{pkg_name}})"
    eager_exports = sorted(set(pkg.__all__) - set(lazy_exports))
    for eager_name in eager_exports:
        assert eager_name in vars(pkg), f"eager export {{eager_name!r}} not already loaded in {{pkg_name}}"
        getattr(pkg, eager_name)
    assert not _loaded_dicts(), f"{{dialect}}: eager exports loaded dictionaries: {{_loaded_dicts()}}"
    assert not _loaded_drivers(), f"{{dialect}}: eager exports loaded sqlspec.driver: {{_loaded_drivers()}}"

    try:
        getattr(pkg, "__missing_lazy_attr__")
    except AttributeError:
        pass
    else:
        raise AssertionError(f"{{dialect}}: unknown lazy attribute did not raise AttributeError")
    assert not _loaded_dicts(), f"{{dialect}}: missing attr loaded dictionaries: {{_loaded_dicts()}}"
    assert not _loaded_drivers(), f"{{dialect}}: missing attr loaded sqlspec.driver: {{_loaded_drivers()}}"

worker_count = 4
checked_dialects = []
with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as executor:
    for dialect, lazy_exports in lazy_exports_by_dialect.items():
        pkg_name = f"sqlspec.data_dictionary.dialects.{{dialect}}"
        dict_mod_name = f"{{pkg_name}}.dictionary"
        pkg = packages[dialect]

        for export_name in lazy_exports:
            barrier = threading.Barrier(worker_count)

            def _load_attr(target_pkg=pkg, target_name=export_name, target_barrier=barrier):
                target_barrier.wait(timeout=5.0)
                return getattr(target_pkg, target_name)

            futures = [executor.submit(_load_attr) for _ in range(worker_count)]
            resolved = [future.result() for future in futures]

            first = resolved[0]
            assert all(item is first for item in resolved), f"concurrent getattr mismatch for {{dialect}}.{{export_name}}"
            assert dict_mod_name in sys.modules
            assert export_name in vars(pkg)
            dict_mod = sys.modules[dict_mod_name]
            assert getattr(pkg, export_name) is getattr(dict_mod, export_name)
            assert first is getattr(dict_mod, export_name)
            after_names = dir(pkg)
            assert export_name in after_names
            assert set(pkg.__all__).issubset(set(after_names))
            assert len(after_names) == len(set(after_names)), f"duplicate dir() entries after load: {{after_names}}"
            from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase

            if isinstance(first, type) and issubclass(first, (SyncDataDictionaryBase, AsyncDataDictionaryBase)):
                instance = first()
                assert instance.dialect == dialect
        checked_dialects.append(dialect)

assert not _loaded_adapters(), f"loaded adapter modules: {{_loaded_adapters()}}"
assert not _loaded_blocked(), f"loaded blocked drivers: {{_loaded_blocked()}}"
print({_RESULT_PREFIX!r} + json.dumps({{"package_lazy": True, "dialects": checked_dialects}}))
"""
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr
    return dict(_parse_probe_json(result.stdout))


@pytest.fixture(scope="module")
def _migration_tracker_catalog_results() -> dict[tuple[str, str, str], str | None]:
    """Evaluate all installed Db2 and PyDRDA migration tracker schema cases in one subprocess."""
    installed_cases = [case for case in _MIGRATION_TRACKER_CASES if importlib.util.find_spec(case[2]) is not None]
    if not installed_cases:
        return {}
    script = f"""
import importlib
import json

cases = {installed_cases!r}
out = []
for module_name, class_name, _driver_dep, version_table, _expected in cases:
    tracker_cls = getattr(importlib.import_module(module_name), class_name)
    out.append([module_name, class_name, version_table, tracker_cls(version_table).catalog_schema_name()])
print({_RESULT_PREFIX!r} + json.dumps(out))
"""
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr
    rows = _parse_probe_json(result.stdout)
    return {(row[0], row[1], row[2]): row[3] for row in rows}


@pytest.fixture(scope="module")
def _litestar_tenant_receipt_key_results() -> dict[str | None, str]:
    """Evaluate Litestar tenant_receipt_key cases in one fresh subprocess when litestar is installed."""
    if importlib.util.find_spec("litestar") is None:
        return {}
    script = f"""
import json
from sqlspec.extensions.litestar.tenant import tenant_receipt_key

print({_RESULT_PREFIX!r} + json.dumps({{"none": tenant_receipt_key(None), "primary": tenant_receipt_key("primary")}}))
"""
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr
    payload = _parse_probe_json(result.stdout)
    return {None: str(payload["none"]), "primary": str(payload["primary"])}


@pytest.mark.parametrize(("statement", "unused"), _FIRST_USE_CASES)
def test_first_use_avoids_unrelated_imports(
    _first_use_probe_results: dict[str, subprocess.CompletedProcess[str]], statement: str, unused: tuple[str, ...]
) -> None:
    """First-use imports of focused submodules avoid loading unrelated subsystems."""
    result = _first_use_probe_results[statement]
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("block_asyncpg", [False, True])
def test_primitive_json_does_not_load_asyncpg(block_asyncpg: bool) -> None:
    """Primitive encoding works without loading an optional database driver."""
    script = f"""
import importlib.abc
import json
import sys

class BlockAsyncpg(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == 'asyncpg' or fullname.startswith('asyncpg.'):
            raise ModuleNotFoundError('asyncpg blocked', name=fullname)

if {block_asyncpg!r}:
    sys.meta_path.insert(0, BlockAsyncpg())
from sqlspec.utils.serializers import to_json
assert json.loads(to_json({{'value': 1}})) == {{'value': 1}}
assert 'asyncpg' not in sys.modules
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_uuids_and_serializers_avoid_eager_optional_imports() -> None:
    """Importing uuids and encoding Path via to_json pull zero optional packages."""
    script = """
import json
import sys
from pathlib import Path

from sqlspec.utils.serializers import to_json
from sqlspec.utils.uuids import uuid_from_string

forbidden = ("numpy", "pydantic", "asyncpg", "uuid_utils", "fastnanoid")
assert [name for name in forbidden if name in sys.modules] == []
assert str(uuid_from_string("12345678-1234-5678-1234-567812345678")) == "12345678-1234-5678-1234-567812345678"
assert json.loads(to_json({"p": Path("/tmp")})) == {"p": "/tmp"}
assert [name for name in forbidden if name in sys.modules] == []
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_asyncpg_uuid_encoding_and_encoder_override() -> None:
    """Direct UUID encoding and caller overrides work without adapter setup."""
    pytest.importorskip("asyncpg")
    script = """
import json
from asyncpg.pgproto.pgproto import UUID
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS, to_json
from sqlspec.utils.serializers._json import StandardLibSerializer

value = UUID('12345678-1234-5678-1234-567812345678')
assert json.loads(to_json(value)) == str(value)
assert DEFAULT_TYPE_ENCODERS.copy()[UUID](value) == str(value)
serializer = StandardLibSerializer(type_encoders={UUID: lambda value: 'override'})
assert json.loads(serializer.encode(value)) == 'override'
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_import_sqlspec_does_not_import_heavy_optional_deps(
    _bare_sqlspec_import_snapshot: tuple[str, frozenset[str]],
) -> None:
    """Importing ``sqlspec`` in a fresh subprocess should not pull heavy optional deps."""
    _, modules = _bare_sqlspec_import_snapshot
    leaked = [name for name in FORBIDDEN if name in modules]
    assert not leaked, f"import sqlspec eagerly imported: {leaked}"


@pytest.mark.skipif(any(name in sys.modules for name in FORBIDDEN), reason="forbidden deps already preloaded")
def test_import_sqlspec_does_not_import_heavy_optional_deps_in_process() -> None:
    """Same-process import should also stay clean when the environment is pristine."""
    importlib.import_module("sqlspec")

    leaked = [name for name in FORBIDDEN if name in sys.modules]
    assert not leaked, f"import sqlspec eagerly imported: {leaked}"


def test_bare_import_sqlspec_skips_logging_and_compiler(
    _bare_sqlspec_import_snapshot: tuple[str, frozenset[str]],
) -> None:
    """Bare ``import sqlspec`` does not load logging, compiler, or importlib.metadata."""
    version, modules = _bare_sqlspec_import_snapshot
    loaded = [
        name for name in ("sqlspec.utils.logging", "sqlspec.core.compiler", "importlib.metadata") if name in modules
    ]
    assert version, "missing __version__"
    assert loaded == [], f"bare import loaded unexpected modules: {loaded}"


def test_unit_pytest_session_does_not_load_docker_or_integration_plugins() -> None:
    """Collecting unit tests does not load Docker service providers, integration fixtures, or eager adapters."""
    script = """
import sys
import pytest

exit_code = pytest.main(["--collect-only", "-q", "-p", "no:cacheprovider", "tests/unit/test_import_time.py"])
assert exit_code == 0, f"pytest collection failed with exit code {exit_code}"
leaked = [
    name
    for name in sorted(sys.modules)
    if name.startswith(("pytest_databases.docker.", "tests.integration", "tests.plugins"))
]
assert leaked == [], f"unit collection loaded integration plugins: {leaked}"
leaked_adapters = [
    name
    for name in sorted(sys.modules)
    if name == "sqlspec.adapters" or name.startswith("sqlspec.adapters.")
]
assert leaked_adapters == [], f"unit collection eagerly loaded adapters: {leaked_adapters}"
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_adbc_import_does_not_require_or_load_duckdb() -> None:
    """Importing ADBC modules must not require or import DuckDB."""
    script = """
import importlib.abc
import sys

class BlockDuckDB(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == "duckdb" or fullname.startswith("duckdb."):
            raise ModuleNotFoundError("duckdb blocked", name=fullname)

sys.meta_path.insert(0, BlockDuckDB())

import sqlspec.adapters.adbc
import sqlspec.adapters.adbc.config
import sqlspec.adapters.adbc.driver
import sqlspec.adapters.adbc.data_dictionary
from sqlspec.adapters.adbc import AdbcConfig

config = AdbcConfig()
assert config is not None
assert "duckdb" not in sys.modules
assert "sqlspec.adapters.duckdb" not in sys.modules
assert "sqlspec.adapters.sqlite" not in sys.modules
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_no_unintended_cross_adapter_imports() -> None:
    """Ensure adapter implementations do not import from other adapter packages."""
    adapters_root = Path("sqlspec/adapters")
    assert adapters_root.is_dir()

    allowed_cross_imports: dict[str, set[str]] = {"cockroach_asyncpg": {"asyncpg"}, "cockroach_psycopg": {"psycopg"}}

    violations: list[str] = []
    for adapter_dir in sorted(adapters_root.iterdir()):
        if not adapter_dir.is_dir() or adapter_dir.name.startswith((".", "_")):
            continue
        adapter_name = adapter_dir.name
        allowed = allowed_cross_imports.get(adapter_name, set())

        for py_file in sorted(adapter_dir.rglob("*.py")):
            py_file_str = str(py_file)
            source = _read_source_text(py_file_str)
            if not any(match.group(1) != adapter_name for match in _ADAPTER_IMPORT_HINT.finditer(source)):
                continue
            tree = _parse_source_ast(py_file_str)
            pkg_parts = list(py_file.parent.parts)
            rel_path = py_file.relative_to(adapter_dir)
            is_core_module = rel_path == Path("core.py")
            is_cockroach_boundary = adapter_name in {"cockroach_asyncpg", "cockroach_psycopg"} and rel_path in {
                Path("config.py"),
                Path("driver.py"),
            }

            for lineno, imported_module, full_module, in_type_checking in _iter_adapter_imports(tree, pkg_parts):
                if imported_module == adapter_name:
                    continue
                if is_core_module:
                    violations.append(f"{py_file}:{lineno}: {adapter_name} core.py imports {full_module}")
                    continue
                if imported_module not in allowed:
                    violations.append(f"{py_file}:{lineno}: {adapter_name} imports sqlspec.adapters.{imported_module}")
                    continue
                if is_cockroach_boundary:
                    forbidden_core = f"sqlspec.adapters.{imported_module}.core"
                    if full_module == forbidden_core or full_module.startswith(f"{forbidden_core}."):
                        if adapter_name == "cockroach_asyncpg" or not in_type_checking:
                            violations.append(f"{py_file}:{lineno}: {adapter_name} imports parent core {full_module}")

    assert not violations, "Found cross-adapter imports:\n" + "\n".join(violations)


def test_pytest_collect_only_succeeds_without_plugin_registration_errors() -> None:
    """Verifies that root pytest collection succeeds across unit and integration conftests without plugin errors."""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
            "tests/unit/test_import_time.py",
            "tests/integration/adapters/sqlite/test_shared.py",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"pytest --collect-only failed:\n{result.stderr}\n{result.stdout}"


def test_every_adapter_package_is_registered() -> None:
    """Every adapter package declares its driver so the import-contract gates cover it."""
    packages = {
        path.name
        for path in Path("sqlspec/adapters").iterdir()
        if path.is_dir() and (path / "__init__.py").exists() and not path.name.startswith(("_", "."))
    }
    assert packages == set(ADAPTER_DRIVERS)


@pytest.mark.parametrize(
    "adapter", sorted(name for name, drivers in ADAPTER_DRIVERS.items() if drivers and name not in LAZY_ADAPTER_CONFIGS)
)
def test_adapter_import_raises_driver_module_not_found(
    _missing_driver_probe_results: dict[str, dict[str, Any]], adapter: str
) -> None:
    """Importing an adapter without its driver raises the driver's own ModuleNotFoundError."""
    entry = _missing_driver_probe_results[adapter]
    assert entry["ok"], entry.get("error", f"unexpected failure for {adapter}")


@pytest.mark.parametrize("adapter", sorted(LAZY_ADAPTER_CONFIGS))
def test_lazy_adapter_reports_missing_driver_on_connection(
    _missing_driver_probe_results: dict[str, dict[str, Any]], adapter: str
) -> None:
    """Lazy adapters expose configuration without an SDK and fail before connection I/O when it is missing."""
    entry = _missing_driver_probe_results[adapter]
    assert entry["ok"], entry.get("error", f"unexpected failure for {adapter}")


@pytest.mark.parametrize("adapter", sorted(ADAPTER_DRIVERS))
def test_adapter_imports_with_every_other_driver_blocked(
    _adapter_isolation_probe_results: dict[str, dict[str, Any]], adapter: str
) -> None:
    """Each adapter works without any other adapter's driver installed."""
    entry = _adapter_isolation_probe_results.get(adapter) or _probe_adapter_isolation(adapter)
    if entry["status"] == "skip":
        pytest.skip(str(entry["reason"]))
    assert entry["status"] == "ok", entry.get("stderr") or entry.get("stdout")


@pytest.mark.parametrize("adapter", sorted(ADAPTER_DRIVERS))
def test_adapter_import_does_not_load_secondary_optional_modules(
    _adapter_isolation_probe_results: dict[str, dict[str, Any]], adapter: str
) -> None:
    """Importing an adapter loads only its driver, plus optional modules the driver SDK imports itself."""
    entry = _adapter_isolation_probe_results.get(adapter) or _probe_adapter_isolation(adapter)
    if entry["status"] == "skip":
        pytest.skip(str(entry["reason"]))
    assert entry["status"] == "ok", entry.get("stderr") or entry.get("stdout")
    leaked = entry["leaked"]
    assert not leaked, f"import sqlspec.adapters.{adapter} eagerly imported: {leaked}"


def test_dialects_package_import_stays_lazy(_dialect_dictionary_probe_results: dict[str, Any]) -> None:
    """Importing sqlspec.data_dictionary.dialects does not eagerly load dictionary or driver modules."""
    assert _dialect_dictionary_probe_results["package_lazy"] is True


@pytest.mark.parametrize("dialect", DIALECT_DICTIONARY_PACKAGES)
def test_dialect_dictionary_imports_with_all_drivers_blocked(
    _dialect_dictionary_probe_results: dict[str, Any], dialect: str
) -> None:
    """Dialect package lazy exports load cleanly without any optional adapter driver installed."""
    assert dialect in _dialect_dictionary_probe_results["dialects"]


@pytest.mark.parametrize("module_path", COMPILED_BARREL_FREE_MODULES)
def test_compiled_modules_avoid_excluded_package_barrels(module_path: str) -> None:
    """Compiled modules import directly from compiled submodules rather than excluded package barrels."""
    source_path = Path(module_path)
    tree = _parse_source_ast(module_path)
    pkg_parts = list(source_path.parent.parts)
    violations: list[str] = []

    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom):
            continue
        if node.level > 0:
            base_parts = pkg_parts[: -(node.level - 1)] if node.level > 1 else pkg_parts
            target_parts = [*base_parts, *node.module.split(".")] if node.module else base_parts
            target_module = ".".join(target_parts)
        else:
            target_module = node.module or ""
        if target_module in EXCLUDED_PACKAGE_BARRELS:
            names = ", ".join(alias.name for alias in node.names)
            violations.append(f"{module_path}:{node.lineno}: from {target_module} import {names}")

    assert not violations, "Found excluded package barrel imports:\n" + "\n".join(violations)


@pytest.mark.parametrize(
    ("module_name", "class_name", "driver_dep", "version_table", "expected"), _MIGRATION_TRACKER_CASES
)
def test_migration_tracker_catalog_schema_name(
    _migration_tracker_catalog_results: dict[tuple[str, str, str], str | None],
    module_name: str,
    class_name: str,
    driver_dep: str,
    version_table: str,
    expected: "str | None",
) -> None:
    """Db2 and PyDRDA migration trackers preserve exact catalog schema normalization outputs."""
    if importlib.util.find_spec(driver_dep) is None:
        pytest.skip(f"{driver_dep} is not installed")
    assert _migration_tracker_catalog_results[(module_name, class_name, version_table)] == expected


@pytest.mark.parametrize(
    ("key", "expected"), [(None, "_sqlspec_tenant_context"), ("primary", "_sqlspec_tenant_context_primary")]
)
def test_litestar_tenant_receipt_key(
    _litestar_tenant_receipt_key_results: dict[str | None, str], key: "str | None", expected: str
) -> None:
    """Litestar tenant_receipt_key preserves exact shared and keyed scope receipt names."""
    if importlib.util.find_spec("litestar") is None:
        pytest.skip("litestar is not installed")
    assert _litestar_tenant_receipt_key_results[key] == expected


def test_sqlite_adapter_import_avoids_eager_cascades() -> None:
    """Importing ``sqlspec.adapters.sqlite`` via ``-X importtime`` leaves heavy optional cascades unloaded."""
    forbidden_modules = (
        "sqlglot.dialects.athena",
        "sqlglot.dialects.presto",
        "sqlglot.dialects.postgres",
        "sqlglot.optimizer.optimizer",
        "sqlglot.optimizer.qualify",
        "sqlglot.optimizer.qualify_columns",
        "sqlglot.optimizer.pushdown_predicates",
        "sqlglot.optimizer.pushdown_projections",
        "sqlglot.optimizer.optimize_joins",
        "sqlglot.optimizer.eliminate_ctes",
        "sqlglot.optimizer.merge_subqueries",
        "sqlglot.optimizer.simplify",
        "uvloop",
        "winloop",
        "sqlspec.utils.sync_tools",
        "sqlspec.builder._ddl",
        "sqlspec.builder._base",
        "sqlspec.storage._ingest",
        "sqlspec.storage.pipeline",
        "sqlspec.storage.registry",
        "sqlspec.migrations.runner",
        "sqlspec.migrations.tracker",
        "sqlspec.migrations.base",
        "sqlspec.data_dictionary.dialects.mssql",
        "sqlspec.data_dictionary.dialects.postgres",
    )
    script = f"""
import json
import sys
import sqlspec.adapters.sqlite

leaked = [name for name in {forbidden_modules!r} if name in sys.modules]
print({_RESULT_PREFIX!r} + json.dumps({{"leaked": leaked}}))
"""
    result = subprocess.run(
        [sys.executable, "-X", "importtime", "-c", script], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    assert "sqlspec.adapters.sqlite" in result.stderr
    payload = _parse_probe_json(result.stdout)
    assert payload["leaked"] == [], f"import sqlspec.adapters.sqlite eagerly imported: {payload['leaked']}"


def test_storage_registry_and_migration_commands_avoid_eager_cascades() -> None:
    """Importing ``storage.registry`` and ``migrations.commands`` defers heavy backend, Rich, and squash deps."""
    storage_script = f"""
import json
import sys
import sqlspec.storage.registry

forbidden = (
    "sqlglot",
    "sqlspec.storage._arrow_payload",
    "sqlspec.storage._staging_sql",
    "sqlspec.storage.backends.local",
    "sqlspec.storage.backends.fsspec",
    "sqlspec.storage.backends.obstore",
)
leaked = [name for name in forbidden if name in sys.modules]
print({_RESULT_PREFIX!r} + json.dumps({{"leaked": leaked}}))
"""
    storage_res = _run_probe(storage_script)
    assert storage_res.returncode == 0, storage_res.stderr
    assert _parse_probe_json(storage_res.stdout)["leaked"] == []

    commands_script = f"""
import json
import sys
import sqlspec.migrations.commands

forbidden = (
    "rich",
    "rich.console",
    "rich.prompt",
    "rich.table",
    "sqlspec.migrations.squash",
    "sqlspec.migrations.fix",
    "sqlspec.migrations.validation",
    "sqlspec.builder._factory",
    "sqlglot.dialects.athena",
    "sqlglot.dialects.presto",
    "sqlglot.optimizer.optimizer",
)
leaked = [name for name in forbidden if name in sys.modules]
print({_RESULT_PREFIX!r} + json.dumps({{"leaked": leaked}}))
"""
    commands_res = _run_probe(commands_script)
    assert commands_res.returncode == 0, commands_res.stderr
    assert _parse_probe_json(commands_res.stdout)["leaked"] == []


def test_deferred_dependencies_load_cleanly_on_demand(tmp_path: Path) -> None:
    """Deferred storage, migration, optimizer, and dialect-registry dependencies load cleanly on first use."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_items.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);\n", encoding="utf-8"
    )
    db_path = tmp_path / "test.db"
    out_path = tmp_path / "rows.jsonl"
    script = f"""
import sys
from pathlib import Path
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.data_dictionary import get_dialect_config, list_registered_dialects

assert "sqlspec.storage.pipeline" not in sys.modules
assert "sqlspec.migrations.runner" not in sys.modules
assert "sqlglot.optimizer.optimizer" not in sys.modules
assert "sqlspec.data_dictionary.dialects.postgres" not in sys.modules

config = SqliteConfig(
    connection_config={{"database": {str(db_path)!r}}},
    migration_config={{"script_location": {str(migrations_dir)!r}}},
)
config.migrate_up(use_logger=True, echo=False)
assert "sqlspec.migrations.runner" in sys.modules
assert "sqlspec.migrations.tracker" in sys.modules

with config.provide_session() as session:
    session.execute("INSERT INTO items (id, name) VALUES (1, 'alpha')")
    result = session.execute("SELECT id, name FROM items")
    telemetry = result.write_to_storage_sync(Path({str(out_path)!r}), format_hint="jsonl")
    assert telemetry["rows_processed"] == 1
assert "sqlspec.storage.pipeline" in sys.modules
assert Path({str(out_path)!r}).exists()
config.close_pool()

from sqlspec.builder import Select

built = Select("id", "name").from_("items").where("id = 1").build(dialect="sqlite")
assert "SELECT" in built.sql
assert "sqlglot.optimizer.optimizer" in sys.modules

pg_cfg = get_dialect_config("postgres")
assert pg_cfg.name == "postgres"
assert "sqlspec.data_dictionary.dialects.postgres.config" in sys.modules
all_dialects = list_registered_dialects()
assert "sqlite" in all_dialects
assert "mssql" in all_dialects
"""
    result = _run_probe(script)
    assert result.returncode == 0, result.stderr


def _blocked_dialect_drivers() -> list[str]:
    return sorted(
        {name for drivers in ADAPTER_DRIVERS.values() for name in drivers}
        | {"google.cloud.spanner", "google.cloud.spanner_v1", "google.cloud.spanner_admin_database_v1", "teradatasql"}
    )


def _is_type_checking_guard(test: ast.expr) -> bool:
    return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
        isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
    )


def _iter_adapter_imports(
    node: ast.AST, pkg_parts: list[str], *, in_type_checking: bool = False
) -> list[tuple[int, str, str, bool]]:
    """Collect ``(lineno, adapter_name, full_module_path, in_type_checking)`` cross-adapter imports."""
    results: list[tuple[int, str, str, bool]] = []
    if isinstance(node, ast.If):
        if _is_type_checking_guard(node.test):
            for child in node.body:
                results.extend(_iter_adapter_imports(child, pkg_parts, in_type_checking=True))
            for child in node.orelse:
                results.extend(_iter_adapter_imports(child, pkg_parts, in_type_checking=in_type_checking))
            return results
        for child in ast.iter_child_nodes(node):
            results.extend(_iter_adapter_imports(child, pkg_parts, in_type_checking=in_type_checking))
        return results

    if isinstance(node, ast.ImportFrom):
        lineno = getattr(node, "lineno", 0)
        if node.level > 0:
            base_parts = pkg_parts[: -(node.level - 1)] if node.level > 1 else pkg_parts
            target_parts = [*base_parts, *node.module.split(".")] if node.module else base_parts
            if target_parts[:2] == ["sqlspec", "adapters"]:
                if len(target_parts) >= 3:
                    results.append((lineno, target_parts[2], ".".join(target_parts), in_type_checking))
                else:
                    for alias in node.names:
                        child_parts = [*target_parts, *alias.name.split(".")]
                        results.append((lineno, child_parts[2], ".".join(child_parts), in_type_checking))
        elif node.module == "sqlspec.adapters":
            results.extend(
                (lineno, alias.name.split(".")[0], f"sqlspec.adapters.{alias.name}", in_type_checking)
                for alias in node.names
            )
        elif node.module and node.module.startswith("sqlspec.adapters."):
            results.append((lineno, node.module.split(".")[2], node.module, in_type_checking))
            results.extend(
                (lineno, node.module.split(".")[2], f"{node.module}.core", in_type_checking)
                for alias in node.names
                if alias.name == "core" and len(node.module.split(".")) == 3
            )
        return results

    if isinstance(node, ast.Import):
        lineno = getattr(node, "lineno", 0)
        results.extend(
            (lineno, alias.name.split(".")[2], alias.name, in_type_checking)
            for alias in node.names
            if alias.name.startswith("sqlspec.adapters.")
        )
        return results

    for child in ast.iter_child_nodes(node):
        results.extend(_iter_adapter_imports(child, pkg_parts, in_type_checking=in_type_checking))
    return results
