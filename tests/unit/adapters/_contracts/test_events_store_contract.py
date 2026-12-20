"""Registry-driven Events queue store contracts across all 27 adapters."""

from typing import Any

import pytest

from sqlspec.exceptions import EventChannelError, ImproperConfigurationError
from tests.unit.adapters._contracts._registry import AdapterVariantSpec, all_config_variants, load_adapter_attr

__all__ = ()

_ALL_VARIANTS = all_config_variants()
_MYSQL_EVENTS_VARIANTS: tuple[tuple[str, str, str], ...] = (
    ("aiomysql", "AiomysqlConfig", "AiomysqlEventQueueStore"),
    ("asyncmy", "AsyncmyConfig", "AsyncmyEventQueueStore"),
    ("pymysql", "PyMysqlConfig", "PyMysqlEventQueueStore"),
    ("mysqlconnector", "MysqlConnectorSyncConfig", "MysqlConnectorSyncEventQueueStore"),
    ("mysqlconnector", "MysqlConnectorAsyncConfig", "MysqlConnectorAsyncEventQueueStore"),
)


def _build_store_config(config_cls: Any, variant: AdapterVariantSpec, **kwargs: Any) -> Any:
    if variant.adapter == "arrow_odbc" and "driver_features" not in kwargs:
        kwargs["driver_features"] = {"dbms_name": "Microsoft SQL Server"}
    return config_cls(**kwargs)


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_events_store_default_and_custom_table_ddl_and_drops(variant: AdapterVariantSpec) -> None:
    """Every adapter EventQueueStore emits create/drop DDL, column types, and honors queue_table overrides."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    store_cls = load_adapter_attr(variant.adapter, "events.store", variant.events_store_class)

    store = store_cls(_build_store_config(config_cls, variant))
    assert store.table_name == "sqlspec_event_queue"

    col_types = store._column_types()
    assert isinstance(col_types, tuple)
    assert len(col_types) == 3
    assert all(isinstance(t, str) and len(t) > 0 for t in col_types)

    create_stmts = store.create_statements()
    assert isinstance(create_stmts, list)
    assert len(create_stmts) >= 1
    assert any("sqlspec_event_queue" in stmt.lower() for stmt in create_stmts)

    drop_stmts = store.drop_statements()
    assert isinstance(drop_stmts, list)
    assert len(drop_stmts) >= 1
    assert any("sqlspec_event_queue" in stmt.lower() for stmt in drop_stmts)

    custom_store = store_cls(
        _build_store_config(config_cls, variant, extension_config={"events": {"queue_table": "custom_events_q"}})
    )
    assert custom_store.table_name == "custom_events_q"
    assert any("custom_events_q" in stmt.lower() for stmt in custom_store.create_statements())
    assert any("custom_events_q" in stmt.lower() for stmt in custom_store.drop_statements())


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
@pytest.mark.parametrize("bad_name", ["", "events; DROP TABLE x", "events\n", "bad table"])
def test_events_store_rejects_invalid_queue_table_names(variant: AdapterVariantSpec, bad_name: str) -> None:
    """Every adapter EventQueueStore rejects malformed queue_table identifiers."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    store_cls = load_adapter_attr(variant.adapter, "events.store", variant.events_store_class)

    with pytest.raises((EventChannelError, ValueError, ImproperConfigurationError)):
        store_cls(_build_store_config(config_cls, variant, extension_config={"events": {"queue_table": bad_name}}))


@pytest.mark.parametrize(
    ("adapter_name", "config_name", "store_name"),
    _MYSQL_EVENTS_VARIANTS,
    ids=[f"{a}-{s}" for a, _, s in _MYSQL_EVENTS_VARIANTS],
)
def test_mysql_family_events_index_ddl_avoids_information_schema_strings(
    adapter_name: str, config_name: str, store_name: str
) -> None:
    """MySQL-family event stores emit plain ALTER TABLE ADD INDEX without procedural information_schema probes."""
    config_cls = load_adapter_attr(adapter_name, "config", config_name)
    store_cls = load_adapter_attr(adapter_name, "events.store", store_name)

    store = store_cls(config_cls())
    index_sql = store._index_ddl()
    assert index_sql is not None
    lowered = index_sql.lower()
    assert "information_schema" not in lowered
    assert "set @" not in lowered
    assert "prepare" not in lowered
    assert "execute" not in lowered

    index_name = store._index_name()
    assert f"'{index_name}'" not in index_sql
    assert "ADD INDEX" in index_sql
    assert index_name in index_sql
    assert store._index_existence_target() == (None, "sqlspec_event_queue")


async def test_embedded_events_stores_execute_create_and_drop_statements() -> None:
    """SQLite, Aiosqlite, and DuckDB EventQueueStore DDL executes cleanly against real in-memory databases."""
    sqlite_cfg = load_adapter_attr("sqlite", "config", "SqliteConfig")(connection_config={"database": ":memory:"})
    sqlite_store = load_adapter_attr("sqlite", "events.store", "SqliteEventQueueStore")(sqlite_cfg)
    try:
        with sqlite_cfg.provide_session() as driver:
            for stmt in sqlite_store.create_statements():
                driver.execute(stmt)
            assert driver.select_value("SELECT COUNT(*) FROM sqlspec_event_queue") == 0
            for stmt in sqlite_store.drop_statements():
                driver.execute(stmt)
    finally:
        sqlite_cfg.close_pool()

    duck_cfg = load_adapter_attr("duckdb", "config", "DuckDBConfig")(connection_config={"database": ":memory:"})
    duck_store = load_adapter_attr("duckdb", "events.store", "DuckDBEventQueueStore")(duck_cfg)
    try:
        with duck_cfg.provide_session() as driver:
            for stmt in duck_store.create_statements():
                driver.execute(stmt)
            assert driver.select_value("SELECT COUNT(*) FROM sqlspec_event_queue") == 0
            for stmt in duck_store.drop_statements():
                driver.execute(stmt)
    finally:
        duck_cfg.close_pool()

    aio_cfg = load_adapter_attr("aiosqlite", "config", "AiosqliteConfig")(connection_config={"database": ":memory:"})
    aio_store = load_adapter_attr("aiosqlite", "events.store", "AiosqliteEventQueueStore")(aio_cfg)
    try:
        async with aio_cfg.provide_session() as driver:
            for stmt in aio_store.create_statements():
                await driver.execute(stmt)
            assert await driver.select_value("SELECT COUNT(*) FROM sqlspec_event_queue") == 0
            for stmt in aio_store.drop_statements():
                await driver.execute(stmt)
    finally:
        await aio_cfg.close_pool()
