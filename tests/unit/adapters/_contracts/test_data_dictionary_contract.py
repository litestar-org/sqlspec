"""Registry-driven DataDictionary contracts across all 27 adapters."""

from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.data_dictionary.dialects.mssql import MssqlVersionInfo as DialectMssqlVersionInfo
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase
from tests.unit.adapters._contracts._registry import AdapterVariantSpec, all_config_variants, load_adapter_attr

__all__ = ()

_ALL_VARIANTS = all_config_variants()
_MSSQL_QUERY_DIR = Path("sqlspec/data_dictionary/dialects/mssql/sql")
_EXPECTED_MSSQL_QUERY_FILES = {"columns.sql", "foreign_keys.sql", "indexes.sql", "tables.sql", "version.sql"}


class _FakeMssqlSyncDriver:
    """Minimal sync driver double exercising MSSQL data dictionary queries."""

    def __init__(self) -> None:
        self.select_calls: list[tuple[Any, dict[str, Any]]] = []

    def select_value_or_none(self, _statement: Any, **_kwargs: Any) -> str:
        return "dbo"

    def select_one_or_none(self, _statement: Any, **_kwargs: Any) -> dict[str, Any]:
        return {
            "version_string": "Microsoft SQL Server 2022 - 16.0.4131.2 (X64)",
            "product_version": "16.0.4131.2",
            "edition": "Developer Edition",
            "engine_edition": 3,
        }

    def select(self, statement: Any, **kwargs: Any) -> list[dict[str, Any]]:
        self.select_calls.append((statement, kwargs))
        if kwargs.get("table_name") == "app":
            return [{"column_name": "id"}]
        if len(self.select_calls) == 1:
            return [{"schema_name": "dbo", "table_name": "parent"}]
        if len(self.select_calls) == 2:
            return [{"schema_name": "dbo", "table_name": "parent"}, {"schema_name": "dbo", "table_name": "orphan"}]
        return []


class _FakeMssqlSchemaDriver:
    """Fake driver exposing scalar connection schema introspection."""

    def __init__(self, current_schema: Any = "tenant_a") -> None:
        self.current_schema = current_schema
        self.executed: list[tuple[Any, Any]] = []
        self.select_calls: list[tuple[Any, dict[str, Any]]] = []

    def select_value_or_none(self, statement: Any, **kwargs: Any) -> Any:
        self.executed.append((statement, kwargs))
        return self.current_schema

    def select(self, statement: Any, **kwargs: Any) -> list[dict[str, Any]]:
        self.select_calls.append((statement, kwargs))
        return []


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_data_dictionary_inheritance_dialect_and_available_features(variant: AdapterVariantSpec) -> None:
    """Every adapter DataDictionary subclasses Sync/AsyncDataDictionaryBase, declares its dialect, and lists features."""
    dd_cls = load_adapter_attr(variant.adapter, "data_dictionary", variant.data_dictionary_class)
    expected_base = AsyncDataDictionaryBase if variant.is_async else SyncDataDictionaryBase
    assert issubclass(dd_cls, expected_base)

    dd = dd_cls()
    assert dd.dialect == variant.data_dictionary_dialect

    features = dd.list_available_features()
    assert len(features) > 0
    assert all(isinstance(feature, str) and len(feature) > 0 for feature in features)


@pytest.mark.anyio
async def test_embedded_data_dictionaries_real_introspection() -> None:
    """SQLite, Aiosqlite, and DuckDB data dictionaries introspect real in-memory tables and columns."""
    sqlite_cfg = load_adapter_attr("sqlite", "config", "SqliteConfig")(connection_config={"database": ":memory:"})
    try:
        with sqlite_cfg.provide_session() as driver:
            driver.execute("CREATE TABLE dd_items (id INTEGER PRIMARY KEY, label TEXT)")
            dd = driver.data_dictionary
            version = dd.get_version(driver)
            assert version is not None
            assert version.major >= 3
            tables = dd.get_tables(driver)
            assert any(row["table_name"] == "dd_items" for row in tables)
            cols = dd.get_columns(driver, "dd_items")
            assert {row["column_name"] for row in cols} == {"id", "label"}
            assert isinstance(dd.get_optimal_type(driver, "json"), str)
            assert isinstance(dd.get_feature_flag(driver, "supports_json"), bool)
    finally:
        sqlite_cfg.close_pool()

    duck_cfg = load_adapter_attr("duckdb", "config", "DuckDBConfig")(connection_config={"database": ":memory:"})
    try:
        with duck_cfg.provide_session() as driver:
            driver.execute("CREATE TABLE dd_items (id INTEGER, label VARCHAR)")
            dd = driver.data_dictionary
            version = dd.get_version(driver)
            assert version is not None
            tables = dd.get_tables(driver)
            assert any(row["table_name"] == "dd_items" for row in tables)
            cols = dd.get_columns(driver, "dd_items")
            assert {row["column_name"] for row in cols} == {"id", "label"}
            assert isinstance(dd.get_optimal_type(driver, "json"), str)
    finally:
        duck_cfg.close_pool()

    aio_cfg = load_adapter_attr("aiosqlite", "config", "AiosqliteConfig")(connection_config={"database": ":memory:"})
    try:
        async with aio_cfg.provide_session() as driver:
            await driver.execute("CREATE TABLE dd_items (id INTEGER PRIMARY KEY, label TEXT)")
            dd = driver.data_dictionary
            version = await dd.get_version(driver)
            assert version is not None
            tables = await dd.get_tables(driver)
            assert any(row["table_name"] == "dd_items" for row in tables)
            cols = await dd.get_columns(driver, "dd_items")
            assert {row["column_name"] for row in cols} == {"id", "label"}
            assert isinstance(await dd.get_optimal_type(driver, "json"), str)
    finally:
        await aio_cfg.close_pool()


def test_mssql_query_files_follow_dialect_category_layout() -> None:
    """MSSQL data-dictionary SQL packs preserve the expected per-category query layout."""
    assert _EXPECTED_MSSQL_QUERY_FILES.issubset({path.name for path in _MSSQL_QUERY_DIR.glob("*.sql")})


@pytest.mark.parametrize(
    ("adapter_name", "dd_class_name"),
    [("mssql_python", "MssqlPythonSyncDataDictionary"), ("pymssql", "PymssqlSyncDataDictionary")],
    ids=["mssql_python", "pymssql"],
)
def test_mssql_family_data_dictionary_version_schema_and_metadata_domains(
    adapter_name: str, dd_class_name: str
) -> None:
    """Both MSSQL sync data dictionaries share version parsing, schema resolution, table merging, and metadata domains."""
    dd_cls = load_adapter_attr(adapter_name, "data_dictionary", dd_class_name)
    dd_version_cls = load_adapter_attr(adapter_name, "data_dictionary", "MssqlVersionInfo")

    assert dd_cls.dialect == "mssql"
    assert dd_version_cls is DialectMssqlVersionInfo
    if adapter_name == "mssql_python":
        pkg_version_cls = load_adapter_attr(adapter_name, None, "MssqlVersionInfo")
        assert pkg_version_cls is DialectMssqlVersionInfo

    v_build = dd_version_cls(16, 0, 5050)
    assert v_build.patch == 0
    assert v_build.build == 5050
    assert v_build.version_tuple == (16, 0, 5050)

    driver = _FakeMssqlSyncDriver()
    dd = dd_cls()
    version = dd.get_version(cast("Any", driver))
    assert isinstance(version, DialectMssqlVersionInfo)
    assert version.major == 16
    assert version.build == 4131
    assert version.revision == 2
    assert version.edition == "Developer Edition"
    assert version.is_azure_sql is False
    assert dd.get_feature_flag(cast("Any", driver), "supports_greatest_least") is True
    assert dd.get_feature_flag(cast("Any", driver), "supports_native_json") is False
    assert dd.get_metadata_capabilities(cast("Any", driver)).adapter == dd_class_name

    tables = dd.get_tables(cast("Any", driver))
    assert tables == [{"schema_name": "dbo", "table_name": "parent"}, {"schema_name": "dbo", "table_name": "orphan"}]
    assert driver.select_calls[0][1]["schema_name"] == "dbo"
    assert driver.select_calls[1][1]["schema_name"] == "dbo"

    col_driver = _FakeMssqlSyncDriver()
    assert dd.get_columns(cast("Any", col_driver), table="app", schema="custom") == [{"column_name": "id"}]
    assert col_driver.select_calls[0][1]["schema_name"] == "custom"
    assert col_driver.select_calls[0][1]["table_name"] == "app"

    schema_driver = _FakeMssqlSchemaDriver("sales")
    assert dd.resolve_connection_schema(cast("Any", schema_driver), None) == "sales"
    dd.get_tables(cast("Any", schema_driver))
    assert schema_driver.select_calls[0][1]["schema_name"] == "sales"
    assert len(schema_driver.executed) == 2

    null_schema_driver = _FakeMssqlSchemaDriver(None)
    assert dd.resolve_connection_schema(cast("Any", null_schema_driver), None) == "dbo"
    dd.get_tables(cast("Any", null_schema_driver))
    assert null_schema_driver.select_calls[0][1]["schema_name"] == "dbo"

    explicit_driver = _FakeMssqlSchemaDriver("sales")
    assert dd.resolve_connection_schema(cast("Any", explicit_driver), "custom") == "custom"
    dd.get_tables(cast("Any", explicit_driver), schema="custom")
    assert explicit_driver.select_calls[0][1]["schema_name"] == "custom"
    assert len(explicit_driver.executed) == 0

    meta_driver = _FakeMssqlSyncDriver()
    assert dd.get_schemas(cast("Any", meta_driver)).domain == "schemas"
    assert dd.get_objects(cast("Any", meta_driver), schema="sales").domain == "objects"
    assert dd.get_table_details(cast("Any", meta_driver), "orders", schema="sales").domain == "tables"
    assert dd.get_routines(cast("Any", meta_driver), schema="sales").domain == "routines"
    assert dd.get_privileges(cast("Any", meta_driver), object_name="orders", schema="sales").domain == "privileges"
    assert dd.get_dependencies(cast("Any", meta_driver), object_name="orders", schema="sales").domain == "dependencies"
