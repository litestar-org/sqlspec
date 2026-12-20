"""Shared pyDRDA integration contracts and Db2 SKIP LOCKED DATA queue semantics."""

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from sqlspec import sql
from sqlspec.extensions.events import EventMessage, SyncTableEventQueue
from tests.integration.adapters._shared import install_shared_tests

if TYPE_CHECKING:
    from sqlspec.adapters.pydrda import PydrdaSyncConfig

install_shared_tests(globals(), "pydrda")


@pytest.mark.pydrda
@pytest.mark.integration
@pytest.mark.xdist_group("db2")
def test_pydrda_sync_events_queue_round_trip(request: pytest.FixtureRequest) -> None:
    """Publish and dequeue events via SyncTableEventQueue using Db2 SKIP LOCKED DATA semantics."""
    pytest.importorskip("drda")
    from sqlspec.adapters.pydrda import PydrdaSyncConfig
    from sqlspec.adapters.pydrda.events.store import PydrdaSyncEventQueueStore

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


def _execute_scripts_sync(config: "PydrdaSyncConfig", statements: Sequence[str]) -> None:
    """Execute DDL script statements sequentially on a sync pyDRDA session and commit."""
    with config.provide_session() as driver:
        for statement in statements:
            driver.execute_script(statement)
        driver.commit()


def _drop_tables_sync(config: "PydrdaSyncConfig", tables: Sequence[str]) -> None:
    """Drop ephemeral test tables on a sync pyDRDA session, ignoring missing objects."""
    with config.provide_session() as cleanup:
        cleanup.rollback()
        for table in tables:
            try:
                cleanup.execute(f"DROP TABLE {table}")
                cleanup.commit()
            except Exception:
                cleanup.rollback()
