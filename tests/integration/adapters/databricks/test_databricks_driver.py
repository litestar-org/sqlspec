"""Environment-guarded live Databricks SQL Warehouse integration tests."""

import contextlib
import datetime as dt
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    from sqlspec.adapters.databricks import DatabricksConfig, DatabricksDriver

pytestmark = [
    pytest.mark.databricks,
    pytest.mark.databricks_connector,
    pytest.mark.integration,
    pytest.mark.xdist_group("databricks"),
]


def test_databricks_live_crud_and_parameter_binds(
    databricks_live_config: "DatabricksConfig",
    databricks_live_session: "DatabricksDriver",
    databricks_table_factory: Callable[[str], str],
) -> None:
    """Qmark inserts, executemany, and named selects survive pool release and reacquisition."""
    table = databricks_table_factory("crud")
    databricks_live_session.execute(f"CREATE TABLE {table} (id INT, name STRING, amount INT)")
    databricks_live_session.execute(f"INSERT INTO {table} VALUES (?, ?, ?)", (1, "alpha", 10))
    databricks_live_session.execute_many(f"INSERT INTO {table} VALUES (?, ?, ?)", [(2, "beta", 20), (3, "gamma", 30)])
    with databricks_live_config.provide_session() as other:
        assert other.select(f"SELECT id, name, amount FROM {table} WHERE name = :name", {"name": "beta"}) == [
            {"id": 2, "name": "beta", "amount": 20}
        ]
        assert other.select_value(f"SELECT COUNT(*) FROM {table}") == 3
        with pytest.raises(NotImplementedError):
            other.create_savepoint("sp1")


def test_databricks_live_cloud_fetch_arrow_and_stream(
    databricks_live_session: "DatabricksDriver", databricks_table_factory: Callable[[str], str]
) -> None:
    """Empty and populated Cloud Fetch Arrow exports and chunked streams preserve columns and rows."""
    table = databricks_table_factory("arrow")
    databricks_live_session.execute(f"CREATE TABLE {table} (id INT, name STRING)")
    databricks_live_session.execute_many(
        f"INSERT INTO {table} VALUES (?, ?)", [(index, f"item_{index}") for index in range(5)]
    )
    empty = databricks_live_session.select_to_arrow(f"SELECT id, name FROM {table} WHERE 1 = 0")
    assert empty.num_rows == 0
    assert empty.column_names == ["id", "name"]
    populated = databricks_live_session.select_to_arrow(f"SELECT id, name FROM {table} ORDER BY id")
    assert populated.num_rows == 5
    assert populated.column_names == ["id", "name"]
    with databricks_live_session.select_stream(f"SELECT id, name FROM {table} ORDER BY id", chunk_size=2) as rows:
        assert list(rows) == [{"id": index, "name": f"item_{index}"} for index in range(5)]


def test_databricks_live_execute_script_and_async_query(
    databricks_live_session: "DatabricksDriver", databricks_table_factory: Callable[[str], str]
) -> None:
    """Multi-statement script execution and asynchronous warehouse queries materialize results."""
    table = databricks_table_factory("script")
    databricks_live_session.execute(f"CREATE TABLE {table} (id INT, amount INT)")
    script_result = databricks_live_session.execute_script(
        f"INSERT INTO {table} VALUES (1, 10); INSERT INTO {table} VALUES (2, 12);"
    )
    assert script_result.total_statements == 2
    assert databricks_live_session.select_value(f"SELECT amount FROM {table} WHERE id = 2") == 12
    query_id = databricks_live_session.execute_async_query(f"SELECT id, amount FROM {table} ORDER BY id")
    assert query_id
    async_result = databricks_live_session.fetch_async_query_result(query_id)
    assert async_result.get_data() == [{"id": 1, "amount": 10}, {"id": 2, "amount": 12}]


def test_databricks_live_unity_catalog_introspection(
    databricks_live_session: "DatabricksDriver", databricks_table_factory: Callable[[str], str]
) -> None:
    """Unity Catalog data dictionary lists tables, columns, and optimal logical types."""
    table = databricks_table_factory("introspect")
    databricks_live_session.execute(f"CREATE TABLE {table} (id INT, label STRING)")
    dictionary = databricks_live_session.data_dictionary
    assert dictionary.get_optimal_type(databricks_live_session, "json") == "STRING"
    parts = table.split(".")
    leaf_table = parts[-1]
    schema_scope = ".".join(parts[:-1]) if len(parts) > 1 else None
    tables = dictionary.get_tables(databricks_live_session, schema=schema_scope)
    assert leaf_table.lower() in {entry["table_name"].lower() for entry in tables}
    columns = dictionary.get_columns(databricks_live_session, table)
    assert [column["column_name"].lower() for column in columns] == ["id", "label"]


def test_databricks_live_migration_tracker_lifecycle(
    databricks_live_session: "DatabricksDriver", databricks_table_factory: Callable[[str], str]
) -> None:
    """Migration tracker creates its Delta ledger, records versions, and removes entries."""
    from sqlspec.adapters.databricks import DatabricksSyncMigrationTracker

    ledger = databricks_table_factory("ledger")
    tracker = DatabricksSyncMigrationTracker(version_table_name=ledger)
    tracker.ensure_tracking_table(databricks_live_session)
    tracker.record_migration(databricks_live_session, "0001", "init", 12, "abc123")
    assert tracker.get_current_version(databricks_live_session) == "0001"
    tracker.remove_migration(databricks_live_session, "0001")
    assert tracker.get_current_version(databricks_live_session) is None


def test_databricks_live_volume_staging_load_from_arrow(
    databricks_live_connection_config: dict[str, Any], databricks_table_factory: Callable[[str], str]
) -> None:
    """Unity Catalog Volumes staging loads a PyArrow table via PUT INTO and COPY INTO."""
    volume_path = os.getenv("DATABRICKS_STAGING_VOLUME_PATH", "").strip()
    if not volume_path:
        pytest.skip("Set DATABRICKS_STAGING_VOLUME_PATH to run Databricks Volumes staging tests")

    pa = pytest.importorskip("pyarrow")
    from sqlspec.adapters.databricks import DatabricksConfig

    table = databricks_table_factory("volume_stage")
    config = DatabricksConfig(
        connection_config=dict(databricks_live_connection_config),
        driver_features={
            "enable_volume_staging": True,
            "staging_volume_path": volume_path,
            "stage_parquet_threshold_rows": 1,
        },
    )
    try:
        with config.provide_session() as session:
            session.execute(f"CREATE TABLE {table} (id INT, name STRING)")
            session.load_from_arrow(table, pa.table({"id": [1, 2], "name": ["alpha", "beta"]}))
            assert session.select(f"SELECT id, name FROM {table} ORDER BY id") == [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
            ]
    finally:
        config.close_pool()


def test_databricks_live_catalog_schema_tenant_isolation(databricks_live_connection_config: dict[str, Any]) -> None:
    """Catalog/schema tenant leases switch active scope and restore the baseline on release."""
    tenant_catalog = os.getenv("DATABRICKS_TENANT_CATALOG", "").strip()
    tenant_schema = os.getenv("DATABRICKS_TENANT_SCHEMA", "").strip()
    if not tenant_catalog or not tenant_schema:
        pytest.skip("Set DATABRICKS_TENANT_CATALOG and DATABRICKS_TENANT_SCHEMA to run Databricks tenant tests")

    from sqlspec.adapters.databricks import DatabricksConfig

    config = DatabricksConfig(
        connection_config={**databricks_live_connection_config, "pool_max_size": 1},
        driver_features={"tenant_strategy": "catalog_schema"},
    )
    scope_sql = "SELECT current_catalog() AS catalog_name, current_schema() AS schema_name"
    try:
        with config.provide_session(bypass_tenant=True) as session:
            baseline = session.select_one(scope_sql)
        with config.provide_session(tenant=f"{tenant_catalog}.{tenant_schema}") as session:
            active = session.select_one(scope_sql)
            assert str(active["catalog_name"]).lower() == tenant_catalog.lower()
            assert str(active["schema_name"]).lower() == tenant_schema.lower()
        with config.provide_session(bypass_tenant=True) as session:
            restored = session.select_one(scope_sql)
            assert str(restored["catalog_name"]).lower() == str(baseline["catalog_name"]).lower()
            assert str(restored["schema_name"]).lower() == str(baseline["schema_name"]).lower()
    finally:
        config.close_pool()


async def test_databricks_live_extension_stores_round_trip(databricks_live_connection_config: dict[str, Any]) -> None:
    """Litestar, ADK, and Events stores round-trip payloads against a live Databricks SQL Warehouse."""
    from sqlspec.adapters.databricks import DatabricksConfig
    from sqlspec.adapters.databricks.adk import DatabricksADKMemoryStore, DatabricksADKStore
    from sqlspec.adapters.databricks.events import DatabricksEventQueueStore
    from sqlspec.adapters.databricks.litestar import DatabricksStore
    from sqlspec.extensions.adk import StoredEvent, StoredMemory
    from sqlspec.extensions.events import SyncEventChannel

    token = uuid4().hex[:8]
    sessions_table = f"sqlspec_dbx_sessions_{token}"
    adk_sessions_table = f"sqlspec_dbx_adk_sessions_{token}"
    driver_config = DatabricksConfig(connection_config=dict(databricks_live_connection_config))
    driver_config.extension_config["litestar"] = {"session_table": sessions_table}
    driver_config.extension_config["adk"] = {
        "session_table": adk_sessions_table,
        "events_table": f"sqlspec_dbx_adk_events_{token}",
        "app_state_table": f"sqlspec_dbx_adk_apps_{token}",
        "user_state_table": f"sqlspec_dbx_adk_users_{token}",
        "metadata_table": f"sqlspec_dbx_adk_metadata_{token}",
        "memory_table": f"sqlspec_dbx_adk_memory_{token}",
        "enable_memory": True,
    }
    driver_config.extension_config["events"] = {"queue_table": f"sqlspec_dbx_queue_{token}", "backend": "poll_queue"}
    store = DatabricksStore(driver_config)
    adk = DatabricksADKStore(driver_config)
    memory = DatabricksADKMemoryStore(driver_config)
    queue = DatabricksEventQueueStore(driver_config)
    try:
        await store.create_table()
        await store.set("s1", b"payload")
        assert await store.get("s1") == b"payload"
        await store.set("ttl", b"expiring", expires_in=120)
        ttl = await store.expires_in("ttl")
        assert ttl is not None and 0 < ttl <= 120

        adk.create_tables()
        created = adk.create_session("s1", "sqlspec", "user1", {"step": 1})
        assert created["state"] == {"step": 1}
        assert adk.get_session("sqlspec", "user1", "s1") == created

        memory.create_tables()
        now = dt.datetime.now(dt.UTC)
        for app_name, user_id in (("app-a", "user-a"), ("app-a", "user-b"), ("app-b", "user-a")):
            adk.create_session("shared", app_name, user_id, {})
            adk.append_event(
                StoredEvent(
                    id=f"{app_name}-{user_id}",
                    app_name=app_name,
                    user_id=user_id,
                    session_id="shared",
                    invocation_id="invocation",
                    timestamp=now,
                    event_data={"text": "scoped event"},
                )
            )
        with driver_config.provide_session() as session:
            session.execute(
                f"UPDATE {adk_sessions_table} SET update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?",
                (now - dt.timedelta(days=2), "app-a", "user-a", "shared"),
            )
        assert adk.delete_idle_sessions(now - dt.timedelta(days=1), app_name="app-a") == 1
        assert [event["id"] for event in adk.get_events("app-a", "user-b", "shared")] == ["app-a-user-b"]
        assert [event["id"] for event in adk.get_events("app-b", "user-a", "shared")] == ["app-b-user-a"]

        entry = StoredMemory(
            id="m1",
            session_id="s1",
            app_name="sqlspec",
            user_id="user1",
            scope="user",
            event_id="e1",
            author="user",
            timestamp=now,
            content_json={"text": "Databricks warehouse"},
            content_text="Databricks warehouse",
            metadata_json={"source": "test"},
            inserted_at=now,
            embedding=None,
        )
        assert memory.insert_memory_entries([entry]) == 1
        assert [item["id"] for item in memory.search_entries("warehouse", "sqlspec", "user1")] == ["m1"]

        with driver_config.provide_session() as session:
            for statement in queue.create_statements():
                session.execute(statement)
        channel = SyncEventChannel(driver_config)
        event_id = channel.publish("jobs", {"task": "sync"})
        events = channel.iter_events("jobs", poll_interval=0.01)
        try:
            event = next(events)
            assert event.event_id == event_id
            assert event.payload == {"task": "sync"}
        finally:
            if close := getattr(events, "close", None):
                close()
        event_ids = channel.publish_many([
            ("batch_jobs", {"job": 1}, {"source": "test"}),
            ("batch_jobs", {"job": 2}, {"source": "test"}),
        ])
        batch_events = channel.iter_events("batch_jobs", poll_interval=0.01)
        try:
            received = [next(batch_events), next(batch_events)]
            assert {item.event_id for item in received} == set(event_ids)
            assert sorted(item.payload["job"] for item in received) == [1, 2]
            assert [item.metadata for item in received] == [{"source": "test"}, {"source": "test"}]
        finally:
            if close := getattr(batch_events, "close", None):
                close()
    finally:
        try:
            with contextlib.suppress(Exception):
                await store.delete_all()
            with contextlib.suppress(Exception):
                memory.drop_tables()
            with contextlib.suppress(Exception):
                adk.drop_tables()
            with contextlib.suppress(Exception), driver_config.provide_session() as session:
                session.execute(f"DROP TABLE IF EXISTS {sessions_table}")
                for statement in queue.drop_statements():
                    session.execute(statement)
        finally:
            driver_config.close_pool()
