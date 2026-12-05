"""Integration tests for pyDRDA built-in extension schema reconciliation and Events queue CRUD."""

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("drda")

from sqlspec import sql
from sqlspec.adapters.pydrda import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.events.store import PydrdaSyncEventQueueStore
from sqlspec.extensions.events import EventMessage, SyncTableEventQueue
from sqlspec.migrations.schema import metadata_has_index

__all__ = ()

pytestmark = [pytest.mark.pydrda, pytest.mark.integration, pytest.mark.xdist_group("db2")]


def test_pydrda_sync_reconcile_converges_and_repairs_dropped_adk_index(request: pytest.FixtureRequest) -> None:
    """PydrdaSyncConfig migrate_up() reconciles litestar, events, and adk without ledger rows and repairs dropped indexes."""
    conn_cfg = _resolve_pydrda_connection_config(request)
    prefix = f"pydrda_s_{uuid4().hex[:6]}"
    mig_table = f"{prefix}_mig"
    ext, tables, dropped_index = _extension_config(prefix)
    adk_session = ext["adk"]["session_table"]
    config = PydrdaSyncConfig(
        connection_config=conn_cfg, migration_config={"version_table_name": mig_table}, extension_config=ext
    )
    try:
        config.migrate_up()
        with config.provide_session() as driver:
            existing_tables = {row["table_name"].casefold() for row in driver.data_dictionary.get_tables(driver)}
            assert {name.casefold() for name in tables}.issubset(existing_tables)
            assert int(driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
            indexes = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(indexes, adk_session, dropped_index)
            driver.execute(f"DROP INDEX {dropped_index}")
            driver.commit()
            after_drop = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert not metadata_has_index(after_drop, adk_session, dropped_index)

        config.migrate_up()
        config.migrate_up()
        with config.provide_session() as driver:
            restored = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(restored, adk_session, dropped_index)
            assert int(driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
    finally:
        _drop_tables_sync(config, (*tables, mig_table))
        config.close_pool()


@pytest.mark.anyio
async def test_pydrda_async_reconcile_converges_and_repairs_dropped_adk_index(request: pytest.FixtureRequest) -> None:
    """PydrdaAsyncConfig migrate_up() reconciles litestar, events, and adk without ledger rows and repairs dropped indexes."""
    conn_cfg = _resolve_pydrda_connection_config(request)
    prefix = f"pydrda_a_{uuid4().hex[:6]}"
    mig_table = f"{prefix}_mig"
    ext, tables, dropped_index = _extension_config(prefix)
    adk_session = ext["adk"]["session_table"]
    config = PydrdaAsyncConfig(
        connection_config=conn_cfg, migration_config={"version_table_name": mig_table}, extension_config=ext
    )
    try:
        await config.migrate_up()
        async with config.provide_session() as driver:
            existing_tables = {row["table_name"].casefold() for row in await driver.data_dictionary.get_tables(driver)}
            assert {name.casefold() for name in tables}.issubset(existing_tables)
            assert int(await driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
            indexes = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(indexes, adk_session, dropped_index)
            await driver.execute(f"DROP INDEX {dropped_index}")
            await driver.commit()
            after_drop = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert not metadata_has_index(after_drop, adk_session, dropped_index)

        await config.migrate_up()
        await config.migrate_up()
        async with config.provide_session() as driver:
            restored = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(restored, adk_session, dropped_index)
            assert int(await driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
    finally:
        await _drop_tables_async(config, (*tables, mig_table))
        await config.close_pool()


def test_pydrda_sync_events_queue_round_trip(request: pytest.FixtureRequest) -> None:
    """Publish and dequeue events via SyncTableEventQueue using Db2 SKIP LOCKED DATA semantics."""
    conn_cfg = _resolve_pydrda_connection_config(request)
    queue_table = f"pydrda_evt_{uuid4().hex[:6]}"
    config = PydrdaSyncConfig(connection_config=conn_cfg, extension_config={"events": {"queue_table": queue_table}})
    store = PydrdaSyncEventQueueStore(config)
    queue = SyncTableEventQueue(config, queue_table=queue_table, select_for_update=True, skip_locked=True)
    try:
        _execute_scripts_sync(config, store.create_statements())
        first_id = queue.publish("native_locking", {"position": 1})
        second_id = queue.publish("native_locking", {"position": 2})

        with config.provide_session() as locker:
            locker.begin()
            try:
                locked = locker.select_one(
                    sql.select("event_id").from_(queue_table).where_eq("event_id", first_id).for_update()
                )
                assert locked["event_id"] == first_id
                with ThreadPoolExecutor(max_workers=1) as executor:
                    pending = executor.submit(queue.dequeue, "native_locking", 0.0)
                    message = pending.result(timeout=10)
                    assert isinstance(message, EventMessage)
                    assert message.event_id == second_id
                    assert message.payload == {"position": 2}
            finally:
                locker.rollback()

        first = queue.dequeue("native_locking", poll_interval=0.0)
        assert isinstance(first, EventMessage)
        assert first.event_id == first_id
        assert first.payload == {"position": 1}
        assert queue.dequeue("native_locking", poll_interval=0.0) is None
    finally:
        _drop_tables_sync(config, (queue_table,))
        config.close_pool()


def _resolve_pydrda_connection_config(request: pytest.FixtureRequest) -> dict[str, Any]:
    """Resolve live Db2 connection parameters or skip when the host cannot start Db2."""
    try:
        return dict(request.getfixturevalue("pydrda_connection_config"))
    except pytest.skip.Exception:
        raise
    except Exception as exc:
        pytest.skip(f"Db2 service container unavailable on host: {exc}")


def _extension_config(prefix: str) -> tuple[dict[str, Any], tuple[str, ...], str]:
    """Build isolated reconcile extension configs and expected tables for Litestar, Events, and ADK."""
    litestar_table = f"{prefix}_ls_sess"
    events_table = f"{prefix}_evt_q"
    adk_session = f"{prefix}_adk_sess"
    adk_event = f"{prefix}_adk_evt"
    adk_app_state = f"{prefix}_adk_app"
    adk_user_state = f"{prefix}_adk_usr"
    adk_meta = f"{prefix}_adk_meta"
    adk_memory = f"{prefix}_adk_mem"
    ext = {
        "litestar": {"migration_mode": "reconcile", "session_table": litestar_table},
        "events": {"migration_mode": "reconcile", "queue_table": events_table},
        "adk": {
            "migration_mode": "reconcile",
            "enable_memory": True,
            "session_table": adk_session,
            "events_table": adk_event,
            "app_state_table": adk_app_state,
            "user_state_table": adk_user_state,
            "metadata_table": adk_meta,
            "memory_table": adk_memory,
        },
    }
    tables = (adk_memory, adk_meta, adk_user_state, adk_app_state, adk_event, adk_session, events_table, litestar_table)
    dropped_index = f"idx_{adk_session}_update_time"
    return ext, tables, dropped_index


def _execute_scripts_sync(config: PydrdaSyncConfig, statements: Sequence[str]) -> None:
    """Execute DDL script statements sequentially on a sync pyDRDA session and commit."""
    with config.provide_session() as driver:
        for statement in statements:
            driver.execute_script(statement)
        driver.commit()


def _drop_tables_sync(config: PydrdaSyncConfig, tables: Sequence[str]) -> None:
    """Drop ephemeral test tables on a sync pyDRDA session, ignoring missing objects."""
    with config.provide_session() as cleanup:
        cleanup.rollback()
        for table in tables:
            try:
                cleanup.execute(f"DROP TABLE {table}")
                cleanup.commit()
            except Exception:
                cleanup.rollback()


async def _drop_tables_async(config: PydrdaAsyncConfig, tables: Sequence[str]) -> None:
    """Drop ephemeral test tables on an async pyDRDA session, ignoring missing objects."""
    async with config.provide_session() as cleanup:
        await cleanup.rollback()
        for table in tables:
            try:
                await cleanup.execute(f"DROP TABLE {table}")
                await cleanup.commit()
            except Exception:
                await cleanup.rollback()
