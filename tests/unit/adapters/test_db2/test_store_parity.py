"""Cross-driver SQL, DDL, tracker, and exception parity between db2 and pydrda."""

import datetime as dt
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Literal

import pytest

pytest.importorskip("ibm_db")
pytest.importorskip("drda")

from sqlspec.adapters.db2 import Db2AsyncConfig, Db2SyncConfig
from sqlspec.adapters.db2 import core as db2_core
from sqlspec.adapters.db2 import migrations as db2_migrations
from sqlspec.adapters.db2.adk import Db2AsyncADKMemoryStore, Db2AsyncADKStore, Db2SyncADKMemoryStore, Db2SyncADKStore
from sqlspec.adapters.db2.events import Db2AsyncEventQueueStore, Db2SyncEventQueueStore
from sqlspec.adapters.db2.litestar import Db2AsyncStore, Db2SyncStore
from sqlspec.adapters.db2.litestar import store as db2_litestar_store
from sqlspec.adapters.db2.migrations import Db2AsyncMigrationTracker, Db2SyncMigrationTracker
from sqlspec.adapters.pydrda import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda import core as pydrda_core
from sqlspec.adapters.pydrda.adk import (
    PydrdaAsyncADKMemoryStore,
    PydrdaAsyncADKStore,
    PydrdaSyncADKMemoryStore,
    PydrdaSyncADKStore,
)
from sqlspec.adapters.pydrda.events import PydrdaAsyncEventQueueStore, PydrdaSyncEventQueueStore
from sqlspec.adapters.pydrda.litestar import PydrdaAsyncStore, PydrdaSyncStore
from sqlspec.adapters.pydrda.litestar import store as pydrda_litestar_store
from sqlspec.adapters.pydrda.migrations import PydrdaAsyncMigrationTracker, PydrdaSyncMigrationTracker
from sqlspec.extensions.litestar.store import CompanionIndex


@pytest.mark.parametrize(
    "adk_config",
    [
        pytest.param({}, id="default"),
        pytest.param({"owner_id_column": "tenant_id VARCHAR(64)"}, id="with-owner-id"),
        pytest.param({"session_table": "app.sessions", "events_table": "audit.events"}, id="qualified-tables"),
    ],
)
def test_adk_sync_session_ddl_specs_and_drops_match(adk_config: dict[str, Any]) -> None:
    """Sync ADK session, event, state, and metadata DDL, indexes, and drops match across db2 and pydrda."""
    db2_store = Db2SyncADKStore(Db2SyncConfig(extension_config={"adk": adk_config}))
    pydrda_store = PydrdaSyncADKStore(PydrdaSyncConfig(extension_config={"adk": adk_config}))

    assert _normalized(db2_store._sessions_table_ddl()) == _normalized(pydrda_store._sessions_table_ddl())
    assert _normalized(db2_store._events_table_ddl()) == _normalized(pydrda_store._events_table_ddl())
    assert _normalized(db2_store._app_states_table_ddl()) == _normalized(pydrda_store._app_states_table_ddl())
    assert _normalized(db2_store._user_states_table_ddl()) == _normalized(pydrda_store._user_states_table_ddl())
    assert _normalized(db2_store._metadata_table_ddl()) == _normalized(pydrda_store._metadata_table_ddl())
    assert db2_store._index_specs() == pydrda_store._index_specs()
    assert db2_store._drop_tables_sql() == pydrda_store._drop_tables_sql()
    assert db2_store.downgrade_drops() == pydrda_store.downgrade_drops()


@pytest.mark.parametrize(
    "adk_config",
    [
        pytest.param({}, id="default"),
        pytest.param({"owner_id_column": "tenant_id VARCHAR(64)"}, id="with-owner-id"),
        pytest.param({"session_table": "app.sessions", "events_table": "audit.events"}, id="qualified-tables"),
    ],
)
async def test_adk_async_session_ddl_specs_and_drops_match(adk_config: dict[str, Any]) -> None:
    """Async ADK session, event, state, and metadata DDL, indexes, and drops match across db2 and pydrda."""
    db2_store = Db2AsyncADKStore(Db2AsyncConfig(extension_config={"adk": adk_config}))
    pydrda_store = PydrdaAsyncADKStore(PydrdaAsyncConfig(extension_config={"adk": adk_config}))

    assert _normalized(await db2_store._sessions_table_ddl()) == _normalized(await pydrda_store._sessions_table_ddl())
    assert _normalized(await db2_store._events_table_ddl()) == _normalized(await pydrda_store._events_table_ddl())
    assert _normalized(await db2_store._app_states_table_ddl()) == _normalized(
        await pydrda_store._app_states_table_ddl()
    )
    assert _normalized(await db2_store._user_states_table_ddl()) == _normalized(
        await pydrda_store._user_states_table_ddl()
    )
    assert _normalized(await db2_store._metadata_table_ddl()) == _normalized(await pydrda_store._metadata_table_ddl())
    assert db2_store._index_specs() == pydrda_store._index_specs()
    assert db2_store._drop_tables_sql() == pydrda_store._drop_tables_sql()
    assert db2_store.downgrade_drops() == pydrda_store.downgrade_drops()


@pytest.mark.parametrize(
    ("db2_cls", "db2_cfg_cls", "pydrda_cls", "pydrda_cfg_cls"),
    [
        pytest.param(Db2SyncADKStore, Db2SyncConfig, PydrdaSyncADKStore, PydrdaSyncConfig, id="sync"),
        pytest.param(Db2AsyncADKStore, Db2AsyncConfig, PydrdaAsyncADKStore, PydrdaAsyncConfig, id="async"),
    ],
)
@pytest.mark.parametrize(
    ("after_timestamp", "limit"),
    [
        pytest.param(None, None, id="unbounded"),
        pytest.param(dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.UTC), 25, id="bounded-after-and-limit"),
    ],
)
def test_adk_events_query_and_state_sql_match(
    db2_cls: type[Any],
    db2_cfg_cls: type[Any],
    pydrda_cls: type[Any],
    pydrda_cfg_cls: type[Any],
    after_timestamp: dt.datetime | None,
    limit: int | None,
) -> None:
    """ADK events queries, upsert SQL, and lock-for-update SQL match across db2 and pydrda."""
    db2_store = db2_cls(db2_cfg_cls(extension_config={"adk": {}}))
    pydrda_store = pydrda_cls(pydrda_cfg_cls(extension_config={"adk": {}}))

    db2_sql, db2_params = db2_store._events_query("app", "user-1", "sess-1", after_timestamp, limit)
    pydrda_sql, pydrda_params = pydrda_store._events_query("app", "user-1", "sess-1", after_timestamp, limit)

    assert "CAST(e.event_data AS VARCHAR(32672)) AS event_data" in _normalized(pydrda_sql)
    assert _normalized(db2_sql) == _without_pydrda_inline_lob_casts(pydrda_sql)
    assert db2_params == pydrda_params
    assert _normalized(db2_store._upsert_app_state_sql()) == _normalized(pydrda_store._upsert_app_state_sql())
    assert _normalized(db2_store._upsert_user_state_sql()) == _normalized(pydrda_store._upsert_user_state_sql())
    assert _normalized(db2_store._upsert_metadata_sql()) == _normalized(pydrda_store._upsert_metadata_sql())
    pydrda_app_lock = pydrda_store._select_app_state_for_update_sql()
    pydrda_user_lock = pydrda_store._select_user_state_for_update_sql()
    assert "CAST(state AS VARCHAR(32672)) AS state" in _normalized(pydrda_app_lock)
    assert "WITH RS USE AND KEEP UPDATE LOCKS" in _normalized(pydrda_app_lock)
    assert _normalized(db2_store._select_app_state_for_update_sql()) == _without_pydrda_inline_lob_casts(
        pydrda_app_lock
    )
    assert "CAST(state AS VARCHAR(32672)) AS state" in _normalized(pydrda_user_lock)
    assert "WITH RS USE AND KEEP UPDATE LOCKS" in _normalized(pydrda_user_lock)
    assert _normalized(db2_store._select_user_state_for_update_sql()) == _without_pydrda_inline_lob_casts(
        pydrda_user_lock
    )


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2SyncADKStore, Db2SyncConfig, id="db2-sync"),
        pytest.param(PydrdaSyncADKStore, PydrdaSyncConfig, id="pydrda-sync"),
    ],
)
def test_adk_sync_companions_create_only_missing_index_without_commit(
    store_cls: type[Any], config_cls: type[Any]
) -> None:
    """reconcile_companion_objects_sync creates only absent indexes and never commits."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    driver = _RecordingSyncDriver(
        index_provider=lambda table, _schema: _adk_session_index_rows(table, include_update_time=False)
    )

    store.reconcile_companion_objects_sync(driver)

    assert driver.executed == ["CREATE INDEX idx_adk_session_update_time ON adk_session (update_time)"]
    assert driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2AsyncADKStore, Db2AsyncConfig, id="db2-async"),
        pytest.param(PydrdaAsyncADKStore, PydrdaAsyncConfig, id="pydrda-async"),
    ],
)
async def test_adk_async_companions_create_only_missing_index_without_commit(
    store_cls: type[Any], config_cls: type[Any]
) -> None:
    """reconcile_companion_objects_async creates only absent indexes and never commits."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    driver = _RecordingAsyncDriver(
        index_provider=lambda table, _schema: _adk_session_index_rows(table, include_update_time=False)
    )

    await store.reconcile_companion_objects_async(driver)

    assert driver.executed == ["CREATE INDEX idx_adk_session_update_time ON adk_session (update_time)"]
    assert driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2SyncADKStore, Db2SyncConfig, id="db2-sync"),
        pytest.param(PydrdaSyncADKStore, PydrdaSyncConfig, id="pydrda-sync"),
    ],
)
def test_adk_sync_companions_uppercase_catalog_rows_are_noop(store_cls: type[Any], config_cls: type[Any]) -> None:
    """Uppercase Db2 catalog rows match case-insensitively and emit zero CREATE INDEX calls."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    driver = _RecordingSyncDriver(
        index_provider=lambda table, _schema: _adk_session_index_rows(table, include_update_time=True, uppercase=True)
    )

    store.reconcile_companion_objects_sync(driver)

    assert driver.executed == []
    assert driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2AsyncADKStore, Db2AsyncConfig, id="db2-async"),
        pytest.param(PydrdaAsyncADKStore, PydrdaAsyncConfig, id="pydrda-async"),
    ],
)
async def test_adk_async_companions_uppercase_catalog_rows_are_noop(
    store_cls: type[Any], config_cls: type[Any]
) -> None:
    """Uppercase Db2 catalog rows match case-insensitively on async stores and emit zero DDL."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    driver = _RecordingAsyncDriver(
        index_provider=lambda table, _schema: _adk_session_index_rows(table, include_update_time=True, uppercase=True)
    )

    await store.reconcile_companion_objects_async(driver)

    assert driver.executed == []
    assert driver.commits == 0


def test_adk_sync_companions_distinct_configured_schemas_match() -> None:
    """Two-part session and event table names query each distinct schema identically on sync stores."""
    adk_cfg = {"session_table": "app.sessions", "events_table": "audit.events"}
    db2_store = Db2SyncADKStore(Db2SyncConfig(extension_config={"adk": adk_cfg}))
    pydrda_store = PydrdaSyncADKStore(PydrdaSyncConfig(extension_config={"adk": adk_cfg}))

    db2_driver = _RecordingSyncDriver()
    pydrda_driver = _RecordingSyncDriver()

    db2_store.reconcile_companion_objects_sync(db2_driver)
    pydrda_store.reconcile_companion_objects_sync(pydrda_driver)

    assert db2_driver.index_queries == pydrda_driver.index_queries == [("APP", "SESSIONS"), ("AUDIT", "EVENTS")]
    assert db2_driver.executed == pydrda_driver.executed
    assert 'CREATE INDEX "APP"."IDX_APP_SESSIONS_APP_USER" ON app.sessions (app_name, user_id)' in db2_driver.executed
    assert (
        'CREATE INDEX "AUDIT"."IDX_AUDIT_EVENTS_SESSION" ON audit.events (session_id, timestamp)' in db2_driver.executed
    )
    assert db2_driver.commits == 0
    assert pydrda_driver.commits == 0


async def test_adk_async_companions_distinct_configured_schemas_match() -> None:
    """Two-part session and event table names query each distinct schema identically on async stores."""
    adk_cfg = {"session_table": "app.sessions", "events_table": "audit.events"}
    db2_store = Db2AsyncADKStore(Db2AsyncConfig(extension_config={"adk": adk_cfg}))
    pydrda_store = PydrdaAsyncADKStore(PydrdaAsyncConfig(extension_config={"adk": adk_cfg}))

    db2_driver = _RecordingAsyncDriver()
    pydrda_driver = _RecordingAsyncDriver()

    await db2_store.reconcile_companion_objects_async(db2_driver)
    await pydrda_store.reconcile_companion_objects_async(pydrda_driver)

    assert db2_driver.index_queries == pydrda_driver.index_queries == [("APP", "SESSIONS"), ("AUDIT", "EVENTS")]
    assert db2_driver.executed == pydrda_driver.executed
    assert 'CREATE INDEX "APP"."IDX_APP_SESSIONS_APP_USER" ON app.sessions (app_name, user_id)' in db2_driver.executed
    assert (
        'CREATE INDEX "AUDIT"."IDX_AUDIT_EVENTS_SESSION" ON audit.events (session_id, timestamp)' in db2_driver.executed
    )
    assert db2_driver.commits == 0
    assert pydrda_driver.commits == 0


@pytest.mark.parametrize(
    "adk_config",
    [
        pytest.param({}, id="default"),
        pytest.param({"owner_id_column": "tenant_id VARCHAR(64)"}, id="with-owner-id"),
        pytest.param({"memory_table": "app.memories"}, id="qualified-memory-table"),
    ],
)
def test_adk_sync_memory_ddl_indexes_and_drops_match(adk_config: dict[str, Any]) -> None:
    """Sync ADK memory DDL, index specs, and drop SQL match across db2 and pydrda."""
    db2_memory = Db2SyncADKMemoryStore(Db2SyncConfig(extension_config={"adk": adk_config}))
    pydrda_memory = PydrdaSyncADKMemoryStore(PydrdaSyncConfig(extension_config={"adk": adk_config}))

    assert _normalized(db2_memory._memory_table_ddl()) == _normalized(pydrda_memory._memory_table_ddl())
    assert db2_memory._memory_index_specs() == pydrda_memory._memory_index_specs()
    assert db2_memory._drop_memory_table_sql() == pydrda_memory._drop_memory_table_sql()
    assert db2_memory.downgrade_drops() == pydrda_memory.downgrade_drops()


@pytest.mark.parametrize(
    "adk_config",
    [
        pytest.param({}, id="default"),
        pytest.param({"owner_id_column": "tenant_id VARCHAR(64)"}, id="with-owner-id"),
        pytest.param({"memory_table": "app.memories"}, id="qualified-memory-table"),
    ],
)
async def test_adk_async_memory_ddl_indexes_and_drops_match(adk_config: dict[str, Any]) -> None:
    """Async ADK memory DDL, index specs, and drop SQL match across db2 and pydrda."""
    db2_memory = Db2AsyncADKMemoryStore(Db2AsyncConfig(extension_config={"adk": adk_config}))
    pydrda_memory = PydrdaAsyncADKMemoryStore(PydrdaAsyncConfig(extension_config={"adk": adk_config}))

    assert _normalized(await db2_memory._memory_table_ddl()) == _normalized(await pydrda_memory._memory_table_ddl())
    assert db2_memory._memory_index_specs() == pydrda_memory._memory_index_specs()
    assert db2_memory._drop_memory_table_sql() == pydrda_memory._drop_memory_table_sql()
    assert db2_memory.downgrade_drops() == pydrda_memory.downgrade_drops()


@pytest.mark.parametrize("scope_filter", ["all", "user", "app"])
def test_adk_sync_memory_search_sql_matches(
    monkeypatch: pytest.MonkeyPatch, scope_filter: Literal["all", "user", "app"]
) -> None:
    """Sync ADK memory search uses matching LOCATE SQL and bound params across db2 and pydrda."""
    db2_driver = _RecordingSyncDriver()
    pydrda_driver = _RecordingSyncDriver()
    db2_config = Db2SyncConfig(extension_config={"adk": {}})
    pydrda_config = PydrdaSyncConfig(extension_config={"adk": {}})

    @contextmanager
    def provide_db2(_self: Any, *_args: Any, **_kwargs: Any) -> Iterator[_RecordingSyncDriver]:
        yield db2_driver

    @contextmanager
    def provide_pydrda(_self: Any, *_args: Any, **_kwargs: Any) -> Iterator[_RecordingSyncDriver]:
        yield pydrda_driver

    monkeypatch.setattr(Db2SyncConfig, "provide_session", provide_db2)
    monkeypatch.setattr(PydrdaSyncConfig, "provide_session", provide_pydrda)

    Db2SyncADKMemoryStore(db2_config).search_entries("needle", "app", "user-1", limit=15, scope_filter=scope_filter)
    PydrdaSyncADKMemoryStore(pydrda_config).search_entries(
        "needle", "app", "user-1", limit=15, scope_filter=scope_filter
    )

    assert len(db2_driver.selected) == 1
    assert len(pydrda_driver.selected) == 1
    assert "CAST(content_json AS VARCHAR(32672)) AS content_json" in _normalized(pydrda_driver.selected[0][0])
    assert _normalized(db2_driver.selected[0][0]) == _without_pydrda_inline_lob_casts(pydrda_driver.selected[0][0])
    assert db2_driver.selected[0][1] == pydrda_driver.selected[0][1]
    assert "LOCATE(LOWER(CAST(? AS VARCHAR(4000))), LOWER(content_text)) > 0" in _normalized(
        pydrda_driver.selected[0][0]
    )


@pytest.mark.parametrize("scope_filter", ["all", "user", "app"])
async def test_adk_async_memory_search_sql_matches(
    monkeypatch: pytest.MonkeyPatch, scope_filter: Literal["all", "user", "app"]
) -> None:
    """Async ADK memory search uses matching LOCATE SQL and bound params across db2 and pydrda."""
    db2_driver = _RecordingAsyncDriver()
    pydrda_driver = _RecordingAsyncDriver()
    db2_config = Db2AsyncConfig(extension_config={"adk": {}})
    pydrda_config = PydrdaAsyncConfig(extension_config={"adk": {}})

    @asynccontextmanager
    async def provide_db2(_self: Any, *_args: Any, **_kwargs: Any) -> AsyncIterator[_RecordingAsyncDriver]:
        yield db2_driver

    @asynccontextmanager
    async def provide_pydrda(_self: Any, *_args: Any, **_kwargs: Any) -> AsyncIterator[_RecordingAsyncDriver]:
        yield pydrda_driver

    monkeypatch.setattr(Db2AsyncConfig, "provide_session", provide_db2)
    monkeypatch.setattr(PydrdaAsyncConfig, "provide_session", provide_pydrda)

    await Db2AsyncADKMemoryStore(db2_config).search_entries(
        "needle", "app", "user-1", limit=15, scope_filter=scope_filter
    )
    await PydrdaAsyncADKMemoryStore(pydrda_config).search_entries(
        "needle", "app", "user-1", limit=15, scope_filter=scope_filter
    )

    assert len(db2_driver.selected) == 1
    assert len(pydrda_driver.selected) == 1
    assert "CAST(content_json AS VARCHAR(32672)) AS content_json" in _normalized(pydrda_driver.selected[0][0])
    assert _normalized(db2_driver.selected[0][0]) == _without_pydrda_inline_lob_casts(pydrda_driver.selected[0][0])
    assert db2_driver.selected[0][1] == pydrda_driver.selected[0][1]
    assert "LOCATE(LOWER(CAST(? AS VARCHAR(4000))), LOWER(content_text)) > 0" in _normalized(
        pydrda_driver.selected[0][0]
    )


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2SyncADKMemoryStore, Db2SyncConfig, id="db2-sync"),
        pytest.param(PydrdaSyncADKMemoryStore, PydrdaSyncConfig, id="pydrda-sync"),
    ],
)
def test_adk_sync_memory_companions_create_only_missing_and_noop_when_uppercase(
    store_cls: type[Any], config_cls: type[Any]
) -> None:
    """Sync memory companion reconciliation creates missing indexes without commit and skips existing ones."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    missing_driver = _RecordingSyncDriver(
        index_provider=lambda _table, _schema: _adk_memory_index_rows(include_inserted=False)
    )

    store.reconcile_companion_objects_sync(missing_driver)

    assert missing_driver.executed == ["CREATE INDEX idx_adk_memory_inserted ON adk_memory (inserted_at)"]
    assert missing_driver.commits == 0

    existing_driver = _RecordingSyncDriver(
        index_provider=lambda _table, _schema: _adk_memory_index_rows(include_inserted=True, uppercase=True)
    )

    store.reconcile_companion_objects_sync(existing_driver)

    assert existing_driver.executed == []
    assert existing_driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2AsyncADKMemoryStore, Db2AsyncConfig, id="db2-async"),
        pytest.param(PydrdaAsyncADKMemoryStore, PydrdaAsyncConfig, id="pydrda-async"),
    ],
)
async def test_adk_async_memory_companions_create_only_missing_and_noop_when_uppercase(
    store_cls: type[Any], config_cls: type[Any]
) -> None:
    """Async memory companion reconciliation creates missing indexes without commit and skips existing ones."""
    store = store_cls(config_cls(extension_config={"adk": {}}))
    missing_driver = _RecordingAsyncDriver(
        index_provider=lambda _table, _schema: _adk_memory_index_rows(include_inserted=False)
    )

    await store.reconcile_companion_objects_async(missing_driver)

    assert missing_driver.executed == ["CREATE INDEX idx_adk_memory_inserted ON adk_memory (inserted_at)"]
    assert missing_driver.commits == 0

    existing_driver = _RecordingAsyncDriver(
        index_provider=lambda _table, _schema: _adk_memory_index_rows(include_inserted=True, uppercase=True)
    )

    await store.reconcile_companion_objects_async(existing_driver)

    assert existing_driver.executed == []
    assert existing_driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2SyncADKMemoryStore, Db2SyncConfig, id="db2-sync"),
        pytest.param(PydrdaSyncADKMemoryStore, PydrdaSyncConfig, id="pydrda-sync"),
    ],
)
def test_adk_sync_memory_companions_disabled_short_circuits(store_cls: type[Any], config_cls: type[Any]) -> None:
    """Disabled sync ADK memory stores skip index introspection and DDL."""
    store = store_cls(config_cls(extension_config={"adk": {"enable_memory": False}}))
    driver = _RecordingSyncDriver()

    store.reconcile_companion_objects_sync(driver)

    assert driver.index_queries == []
    assert driver.executed == []
    assert driver.commits == 0


@pytest.mark.parametrize(
    ("store_cls", "config_cls"),
    [
        pytest.param(Db2AsyncADKMemoryStore, Db2AsyncConfig, id="db2-async"),
        pytest.param(PydrdaAsyncADKMemoryStore, PydrdaAsyncConfig, id="pydrda-async"),
    ],
)
async def test_adk_async_memory_companions_disabled_short_circuits(store_cls: type[Any], config_cls: type[Any]) -> None:
    """Disabled async ADK memory stores skip index introspection and DDL."""
    store = store_cls(config_cls(extension_config={"adk": {"enable_memory": False}}))
    driver = _RecordingAsyncDriver()

    await store.reconcile_companion_objects_async(driver)

    assert driver.index_queries == []
    assert driver.executed == []
    assert driver.commits == 0


@pytest.mark.parametrize(
    ("db2_cls", "db2_cfg_cls", "pydrda_cls", "pydrda_cfg_cls"),
    [
        pytest.param(Db2SyncEventQueueStore, Db2SyncConfig, PydrdaSyncEventQueueStore, PydrdaSyncConfig, id="sync"),
        pytest.param(
            Db2AsyncEventQueueStore, Db2AsyncConfig, PydrdaAsyncEventQueueStore, PydrdaAsyncConfig, id="async"
        ),
    ],
)
@pytest.mark.parametrize(
    "queue_table",
    [
        pytest.param("sqlspec_event_queue", id="default"),
        pytest.param("custom_events", id="custom"),
        pytest.param("app.app_events", id="qualified"),
    ],
)
def test_event_queue_ddl_drops_and_index_target_match(
    db2_cls: type[Any], db2_cfg_cls: type[Any], pydrda_cls: type[Any], pydrda_cfg_cls: type[Any], queue_table: str
) -> None:
    """Event queue create, drop, guarded downgrade drops, and index target match across db2 and pydrda."""
    db2_store = db2_cls(db2_cfg_cls(extension_config={"events": {"queue_table": queue_table}}))
    pydrda_store = pydrda_cls(pydrda_cfg_cls(extension_config={"events": {"queue_table": queue_table}}))

    assert [_normalized(stmt) for stmt in db2_store.create_statements()] == [
        _normalized(stmt) for stmt in pydrda_store.create_statements()
    ]
    assert db2_store.drop_statements() == pydrda_store.drop_statements()
    assert db2_store.downgrade_drops() == pydrda_store.downgrade_drops()
    assert db2_store._index_existence_target() == pydrda_store._index_existence_target()


@pytest.mark.parametrize(
    ("db2_cls", "db2_cfg_cls", "pydrda_cls", "pydrda_cfg_cls"),
    [
        pytest.param(Db2SyncStore, Db2SyncConfig, PydrdaSyncStore, PydrdaSyncConfig, id="sync"),
        pytest.param(Db2AsyncStore, Db2AsyncConfig, PydrdaAsyncStore, PydrdaAsyncConfig, id="async"),
    ],
)
def test_litestar_store_unqualified_ddl_targets_and_indexes_match(
    db2_cls: type[Any], db2_cfg_cls: type[Any], pydrda_cls: type[Any], pydrda_cfg_cls: type[Any]
) -> None:
    """Unqualified Litestar session store DDL, drops, schema targets, and companion indexes match across drivers."""
    db2_store = db2_cls(db2_cfg_cls(extension_config={"litestar": {"session_table": "litestar_session"}}))
    pydrda_store = pydrda_cls(pydrda_cfg_cls(extension_config={"litestar": {"session_table": "litestar_session"}}))

    assert _normalized(db2_store._table_ddl()) == _normalized(pydrda_store._table_ddl())
    assert db2_store._drop_table_sql() == pydrda_store._drop_table_sql()
    assert db2_store.downgrade_drops() == pydrda_store.downgrade_drops()

    db2_targets = db2_store.get_schema_targets()
    pydrda_targets = pydrda_store.get_schema_targets()
    assert len(db2_targets) == len(pydrda_targets) == 1
    assert db2_targets[0].table_name == pydrda_targets[0].table_name == "litestar_session"
    assert db2_targets[0].schema == pydrda_targets[0].schema
    assert [col.name for col in db2_targets[0].create_table.columns] == [
        col.name for col in pydrda_targets[0].create_table.columns
    ]
    assert db2_targets[0].constraint_columns == pydrda_targets[0].constraint_columns == frozenset({"session_id"})
    assert db2_store.get_companion_indexes() == pydrda_store.get_companion_indexes()


@pytest.mark.parametrize(
    ("pydrda_cls", "pydrda_cfg_cls"),
    [
        pytest.param(PydrdaSyncStore, PydrdaSyncConfig, id="sync"),
        pytest.param(PydrdaAsyncStore, PydrdaAsyncConfig, id="async"),
    ],
)
def test_litestar_store_qualified_table_matches_db2_ddl_and_catalog_metadata(
    pydrda_cls: type[Any], pydrda_cfg_cls: type[Any]
) -> None:
    """Qualified Litestar session tables on pydrda match db2 DDL, drop guards, targets, and companion indexes."""
    table_name = "auth.user_sessions"
    pydrda_store = pydrda_cls(pydrda_cfg_cls(extension_config={"litestar": {"session_table": table_name}}))

    assert _normalized(pydrda_store._table_ddl()) == _normalized(db2_litestar_store.session_table_ddl(table_name))
    assert pydrda_store._drop_table_sql() == [db2_litestar_store.drop_session_table_sql(table_name)]
    assert pydrda_store.downgrade_drops() == [
        db2_migrations.build_guarded_drop_table(table_name, db2_litestar_store.drop_session_table_sql(table_name))
    ]

    targets = pydrda_store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "user_sessions"
    assert targets[0].schema == "auth"
    assert [col.name for col in targets[0].create_table.columns] == [
        "session_id",
        "data",
        "expires_at",
        "created_at",
        "updated_at",
    ]
    assert targets[0].constraint_columns == frozenset({"session_id"})

    schema, table = db2_litestar_store.session_catalog_names(table_name)
    expected_index = CompanionIndex(
        name=db2_litestar_store.session_index_name(table_name),
        table=table,
        schema=schema,
        ddl=db2_litestar_store.session_index_ddl(table_name),
    )
    assert pydrda_store.get_companion_indexes() == [expected_index]


@pytest.mark.parametrize("table_name", ["litestar_session", "auth.user_sessions"])
@pytest.mark.parametrize(
    "builder_name",
    [
        "select_session_sql",
        "renew_session_sql",
        "upsert_session_sql",
        "delete_session_sql",
        "delete_all_sql",
        "exists_session_sql",
        "expires_at_sql",
        "delete_expired_sql",
    ],
)
def test_litestar_shared_sql_builders_match(table_name: str, builder_name: str) -> None:
    """Litestar session SQL builders match across db2 and pydrda, with pydrda casting BLOB reads inline."""
    db2_sql = getattr(db2_litestar_store, builder_name)(table_name)
    pydrda_sql = getattr(pydrda_litestar_store, builder_name)(table_name)

    if builder_name == "select_session_sql":
        assert "CAST(data AS VARBINARY(32672)) AS data" in _normalized(pydrda_sql)
        assert _normalized(db2_sql) == _without_pydrda_inline_lob_casts(pydrda_sql)
    else:
        assert _normalized(db2_sql) == _normalized(pydrda_sql)


@pytest.mark.parametrize(
    ("db2_tracker_cls", "pydrda_tracker_cls"),
    [
        pytest.param(Db2SyncMigrationTracker, PydrdaSyncMigrationTracker, id="sync"),
        pytest.param(Db2AsyncMigrationTracker, PydrdaAsyncMigrationTracker, id="async"),
    ],
)
@pytest.mark.parametrize(
    "version_table",
    [
        pytest.param("ddl_migrations", id="unqualified"),
        pytest.param("app.ddl_migrations", id="qualified"),
        pytest.param('"MixedTable"', id="quoted-unqualified"),
        pytest.param('"MixedSchema"."MixedTable"', id="quoted-qualified"),
    ],
)
def test_migration_tracker_ddl_probe_and_schema_match(
    db2_tracker_cls: type[Any], pydrda_tracker_cls: type[Any], version_table: str
) -> None:
    """Migration tracker DDL, SYSCAT probe, and catalog schema name match across db2 and pydrda."""
    db2_tracker = db2_tracker_cls(version_table)
    pydrda_tracker = pydrda_tracker_cls(version_table)

    assert _normalized(db2_tracker._tracking_table_ddl().build(dialect="db2").sql) == _normalized(
        pydrda_tracker._tracking_table_ddl().build(dialect="db2").sql
    )
    assert db2_tracker._tracking_table_exists_sql() == pydrda_tracker._tracking_table_exists_sql()
    assert db2_tracker.catalog_schema_name() == pydrda_tracker.catalog_schema_name()


@pytest.mark.parametrize(
    ("error_message", "expected_name"),
    [
        pytest.param("SQLSTATE=23505 duplicate key", "UniqueViolationError", id="sqlstate-23505"),
        pytest.param("SQLCODE=-803 duplicate key", "UniqueViolationError", id="sqlcode-803"),
        pytest.param("SQLSTATE=23503 foreign key violation", "ForeignKeyViolationError", id="sqlstate-23503"),
        pytest.param("SQLCODE=-530 foreign key violation", "ForeignKeyViolationError", id="sqlcode-530"),
        pytest.param("SQLSTATE=23502 null value not allowed", "NotNullViolationError", id="sqlstate-23502"),
        pytest.param("SQLCODE=-407 null value not allowed", "NotNullViolationError", id="sqlcode-407"),
        pytest.param("SQLSTATE=23513 check constraint failed", "CheckViolationError", id="sqlstate-23513"),
        pytest.param("SQLCODE=-545 check constraint failed", "CheckViolationError", id="sqlcode-545"),
        pytest.param("SQLSTATE=42501 privilege missing", "PermissionDeniedError", id="sqlstate-42501"),
        pytest.param("SQLCODE=-551 privilege missing", "PermissionDeniedError", id="sqlcode-551"),
        pytest.param("SQLSTATE=42704 undefined object", "SQLParsingError", id="sqlstate-42704"),
        pytest.param("SQLCODE=-204 undefined object", "SQLParsingError", id="sqlcode-204"),
        pytest.param("SQLSTATE=40001 SQLCODE=-911 Reason code 2", "DeadlockError", id="deadlock-40001-911"),
        pytest.param(
            "SQLSTATE=40001 SQLCODE=-911 Reason code 68", "QueryTimeoutError", id="lock-timeout-40001-911-rc68"
        ),
        pytest.param("SQLSTATE=25006 read-only standby", "ReadOnlyTransactionError", id="sqlstate-25006"),
        pytest.param("SQLCODE=-817 read-only standby", "ReadOnlyTransactionError", id="sqlcode-817"),
        pytest.param("SQLSTATE=08001 connection refused", "DatabaseConnectionError", id="sqlstate-08001"),
        pytest.param("SQLCODE=-30081 communication failure", "DatabaseConnectionError", id="sqlcode-30081"),
    ],
)
def test_create_mapped_exception_parity(error_message: str, expected_name: str) -> None:
    """Both Db2 adapters map identical SQLSpecError subclasses for Db2 SQLSTATE and SQLCODE diagnostics."""
    error = RuntimeError(error_message)

    db2_mapped = db2_core.create_mapped_exception(error)
    pydrda_mapped = pydrda_core.create_mapped_exception(error)

    assert type(db2_mapped) is type(pydrda_mapped)
    assert type(db2_mapped).__name__ == expected_name
    assert pydrda_mapped.__cause__ is error


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


def _without_pydrda_inline_lob_casts(sql: str) -> str:
    """Unwrap pyDRDA inline LOB casts and lock syntax for structural comparison against ibm_db SQL."""
    normalized = _normalized(sql)
    for col in ("e.event_data", "state", "content_json", "content_text", "metadata_json"):
        alias = col.rsplit(".", 1)[-1]
        normalized = normalized.replace(f"CAST({col} AS VARCHAR(32672)) AS {alias}", col)
    normalized = normalized.replace("CAST(data AS VARBINARY(32672)) AS data", "data")
    return normalized.replace("WITH RS USE AND KEEP UPDATE LOCKS", "FOR UPDATE WITH RS")


class _RecordingSyncDataDictionary:
    def __init__(
        self,
        queries: list[tuple[str | None, str]],
        index_provider: Callable[[str, str | None], list[dict[str, str]]] | None,
    ) -> None:
        self._queries = queries
        self._index_provider = index_provider

    def get_indexes(self, _driver: Any, table: str, schema: str | None = None) -> list[dict[str, str]]:
        self._queries.append((schema, table))
        if self._index_provider is None:
            return []
        return self._index_provider(table, schema)


class _RecordingSyncDriver:
    def __init__(self, index_provider: Callable[[str, str | None], list[dict[str, str]]] | None = None) -> None:
        self.executed: list[str] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self.index_queries: list[tuple[str | None, str]] = []
        self.data_dictionary = _RecordingSyncDataDictionary(self.index_queries, index_provider)

    def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> None:
        self.executed.append(str(sql))

    def select(self, sql: str, params: Any = (), *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        self.selected.append((str(sql), tuple(params)))
        return []

    def commit(self) -> None:
        self.commits += 1


class _RecordingAsyncDataDictionary:
    def __init__(
        self,
        queries: list[tuple[str | None, str]],
        index_provider: Callable[[str, str | None], list[dict[str, str]]] | None,
    ) -> None:
        self._queries = queries
        self._index_provider = index_provider

    async def get_indexes(self, _driver: Any, table: str, schema: str | None = None) -> list[dict[str, str]]:
        self._queries.append((schema, table))
        if self._index_provider is None:
            return []
        return self._index_provider(table, schema)


class _RecordingAsyncDriver:
    def __init__(self, index_provider: Callable[[str, str | None], list[dict[str, str]]] | None = None) -> None:
        self.executed: list[str] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self.index_queries: list[tuple[str | None, str]] = []
        self.data_dictionary = _RecordingAsyncDataDictionary(self.index_queries, index_provider)

    async def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> None:
        self.executed.append(str(sql))

    async def select(self, sql: str, params: Any = (), *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        self.selected.append((str(sql), tuple(params)))
        return []

    async def commit(self) -> None:
        self.commits += 1


def _adk_session_index_rows(
    table: str, *, include_update_time: bool = True, uppercase: bool = False
) -> list[dict[str, str]]:
    if table == "ADK_SESSION":
        rows = [{"table_name": "adk_session", "index_name": "idx_adk_session_app_user"}]
        if include_update_time:
            rows.append({"table_name": "adk_session", "index_name": "idx_adk_session_update_time"})
    else:
        rows = [
            {"table_name": "adk_event", "index_name": "idx_adk_event_scope"},
            {"table_name": "adk_event", "index_name": "idx_adk_event_session"},
            {"table_name": "adk_event", "index_name": "idx_adk_event_invocation"},
            {"table_name": "adk_event", "index_name": "idx_adk_event_timestamp"},
            {"table_name": "adk_event", "index_name": "idx_adk_event_app_timestamp"},
        ]
    if uppercase:
        return [{key: val.upper() for key, val in row.items()} for row in rows]
    return rows


def _adk_memory_index_rows(*, include_inserted: bool = True, uppercase: bool = False) -> list[dict[str, str]]:
    rows = [
        {"table_name": "adk_memory", "index_name": "idx_adk_memory_scope"},
        {"table_name": "adk_memory", "index_name": "idx_adk_memory_session"},
    ]
    if include_inserted:
        rows.append({"table_name": "adk_memory", "index_name": "idx_adk_memory_inserted"})
    if uppercase:
        return [{key: val.upper() for key, val in row.items()} for row in rows]
    return rows
