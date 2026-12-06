"""PostgreSQL container integration tests for pg8000 migrations and extension stores."""

import contextlib
import datetime as dt
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

from sqlspec.adapters.pg8000 import Pg8000Config, Pg8000ConnectionParams
from sqlspec.adapters.pg8000.adk import Pg8000ADKMemoryStore, Pg8000ADKStore
from sqlspec.adapters.pg8000.events import Pg8000EventQueueStore
from sqlspec.adapters.pg8000.litestar import Pg8000Store
from sqlspec.extensions.adk import StoredEvent, StoredMemory
from sqlspec.extensions.events import SyncEventChannel
from sqlspec.migrations.schema import ensure_schema_sync
from sqlspec.migrations.tracker import SyncMigrationTracker

if TYPE_CHECKING:
    from pytest_databases.docker.postgres import PostgresService

    from sqlspec.adapters.pg8000 import Pg8000Driver

pytestmark = [pytest.mark.postgres, pytest.mark.pg8000, pytest.mark.integration]


def _unique_name(prefix: str) -> str:
    return f"pg8000_{prefix}_{uuid4().hex[:10]}"


def _drop_tables(config: Pg8000Config, tables: list[str]) -> None:
    with contextlib.suppress(Exception), config.provide_session() as session:
        with contextlib.suppress(Exception):
            session.rollback()
        for table in tables:
            session.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
        session.commit()


def _table_exists(session: "Pg8000Driver", schema: str, table: str) -> bool:
    row = session.select_value_or_none(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = :schema AND table_name = :table",
        {"schema": schema, "table": table},
    )
    return row is not None


@pytest.fixture
def pg8000_vector_connection_config(
    pg8000_connection_config: Pg8000ConnectionParams, request: pytest.FixtureRequest
) -> Pg8000ConnectionParams:
    """Resolve pg8000 connection parameters targeting a PostgreSQL server with pgvector available."""
    probe_config = Pg8000Config(connection_config=dict(pg8000_connection_config))
    try:
        with probe_config.provide_session() as session:
            has_vector = session.select_value_or_none("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'")
    finally:
        probe_config.close_pool()
    if has_vector is not None:
        return pg8000_connection_config
    try:
        pgvector_service = cast("PostgresService", request.getfixturevalue("pgvector_service"))
    except Exception as exc:
        pytest.skip(f"pgvector PostgreSQL service unavailable for pg8000 ADK memory tests: {exc}")
    return {
        "host": pgvector_service.host,
        "port": pgvector_service.port,
        "user": pgvector_service.user,
        "password": pgvector_service.password,
        "database": pgvector_service.database,
    }


def test_migration_schema_hooks_and_transactional_ddl_tracking(pg8000_config: Pg8000Config) -> None:
    """Verify schema detection, search_path hooks, transactional DDL rollback, and migration tracking."""
    schema_name = _unique_name("mig_schema")
    tracking_table = _unique_name("mig_versions")

    with pg8000_config.provide_session() as session:
        try:
            assert session.has_schema(schema_name) is False

            session.execute(f"CREATE SCHEMA {schema_name}")
            session.commit()
            assert session.has_schema(schema_name) is True

            session.set_migration_non_transactional_schema(schema_name)
            assert session.select_value("SELECT current_schema()") == schema_name
            session.reset_migration_session_schema()
            assert session.select_value("SELECT current_schema()") == "public"

            session.begin()
            session.set_migration_session_schema(schema_name)
            assert session.select_value("SELECT current_schema()") == schema_name
            session.execute("CREATE TABLE committed_ddl (id INTEGER PRIMARY KEY)")
            session.commit()
            assert session.select_value("SELECT current_schema()") == "public"
            assert _table_exists(session, schema_name, "committed_ddl") is True

            session.begin()
            session.set_migration_session_schema(schema_name)
            session.execute("CREATE TABLE rolled_back_ddl (id INTEGER PRIMARY KEY)")
            session.rollback()
            assert _table_exists(session, schema_name, "rolled_back_ddl") is False

            session.set_migration_non_transactional_schema(schema_name)
            tracker = SyncMigrationTracker(version_table_name=tracking_table)
            tracker.ensure_tracking_table(session)
            assert _table_exists(session, schema_name, tracking_table) is True

            session.begin()
            session.set_migration_session_schema(schema_name)
            tracker.record_migration(session, "0001", "Initial scratch migration", 12, "abc123", commit=False)
            session.commit()

            applied = tracker.get_applied_migrations(session)
            assert len(applied) == 1
            assert applied[0]["version_num"] == "0001"
            assert applied[0]["description"] == "Initial scratch migration"

            session.reset_migration_session_schema()
            assert session.select_value("SELECT current_schema()") == "public"
        finally:
            with contextlib.suppress(Exception):
                session.rollback()
            with contextlib.suppress(Exception):
                session.reset_migration_session_schema()
            with contextlib.suppress(Exception):
                session.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
                session.commit()


def test_events_poll_queue_store_ensure_schema_publish_claim_and_ack(
    pg8000_connection_config: Pg8000ConnectionParams,
) -> None:
    """Verify Pg8000EventQueueStore schema creation and poll_queue publish, claim, and ack flow."""
    queue_table = _unique_name("events_queue")
    channel_name = _unique_name("orders")
    config = Pg8000Config(
        connection_config=dict(pg8000_connection_config),
        driver_features={"enable_events": True, "events_backend": "poll_queue"},
        extension_config={"events": {"backend": "poll_queue", "queue_table": queue_table, "cleanup_on_ack": False}},
    )
    store = Pg8000EventQueueStore(config)
    channel: SyncEventChannel | None = None

    try:
        hints = config.get_event_runtime_hints()
        assert hints.select_for_update is True
        assert hints.skip_locked is True

        with config.provide_session() as session:
            first_result = ensure_schema_sync(
                session, store.get_schema_targets(), manage_schema=True, create_schema=True
            )
            assert queue_table in first_result.created_tables
            store.reconcile_companion_objects_sync(session)
            session.commit()

            second_result = store.reconcile_schema_sync(session)
            assert second_result.created_tables == []

        channel = SyncEventChannel(config)
        assert channel.backend_name == "poll_queue"

        payload_1: dict[str, Any] = {"order_id": 101, "tags": ["pg8000", "jsonb"]}
        metadata_1: dict[str, Any] = {"source": "pg8000-integration"}
        payload_2: dict[str, Any] = {"order_id": 102, "priority": "high"}

        event_id_1 = channel.publish(channel_name, payload_1, metadata=metadata_1)
        event_id_2 = channel.publish(channel_name, payload_2)

        iterator = channel.iter_events(channel_name, poll_interval=0.05)
        claimed_1 = next(iterator)
        assert claimed_1.event_id == event_id_1
        assert claimed_1.channel == channel_name
        assert claimed_1.payload == payload_1
        assert claimed_1.metadata == metadata_1
        assert claimed_1.attempts == 1
        assert claimed_1.lease_expires_at is not None

        claimed_2 = next(iterator)
        assert claimed_2.event_id == event_id_2
        assert claimed_2.payload == payload_2
        assert claimed_2.attempts == 1

        with config.provide_session() as session:
            leased_rows = session.select(
                f"SELECT event_id, status FROM {queue_table} WHERE event_id IN (:first_id, :second_id) ORDER BY created_at",
                {"first_id": event_id_1, "second_id": event_id_2},
            )
            assert leased_rows == [
                {"event_id": event_id_1, "status": "leased"},
                {"event_id": event_id_2, "status": "leased"},
            ]

        channel.ack(claimed_1.event_id)
        channel.ack(claimed_2.event_id)

        with config.provide_session() as session:
            acked_rows = session.select(
                f"SELECT event_id, status, acknowledged_at FROM {queue_table} WHERE event_id IN (:first_id, :second_id) ORDER BY created_at",
                {"first_id": event_id_1, "second_id": event_id_2},
            )
            assert len(acked_rows) == 2
            assert all(row["status"] == "acked" and row["acknowledged_at"] is not None for row in acked_rows)
    finally:
        if channel is not None:
            with contextlib.suppress(Exception):
                channel.shutdown()
        with contextlib.suppress(Exception), config.provide_session() as session:
            for statement in store.drop_statements():
                session.execute_script(statement)
            session.commit()
        config.close_pool()


async def test_litestar_session_store_lifecycle(pg8000_connection_config: Pg8000ConnectionParams) -> None:
    """Verify Pg8000Store create_table, set, get, renew_for, delete, and delete_expired."""
    session_table = _unique_name("litestar_sessions")
    config = Pg8000Config(
        connection_config=dict(pg8000_connection_config),
        extension_config={"litestar": {"session_table": session_table}},
    )
    store = Pg8000Store(config)

    try:
        await store.create_table()

        payload = b"\x00pg8000-litestar-session\xff"
        await store.set("session_live", payload, expires_in=60)
        assert await store.exists("session_live") is True
        assert await store.get("session_live") == payload

        initial_ttl = await store.expires_in("session_live")
        assert initial_ttl is not None
        assert 0 < initial_ttl <= 60

        renewed_payload = await store.get("session_live", renew_for=3600)
        assert renewed_payload == payload
        renewed_ttl = await store.expires_in("session_live")
        assert renewed_ttl is not None
        assert renewed_ttl > initial_ttl

        await store.set("session_delete", "ephemeral-value", expires_in=300)
        assert await store.get("session_delete") == b"ephemeral-value"
        await store.delete("session_delete")
        assert await store.get("session_delete") is None
        assert await store.exists("session_delete") is False

        await store.set("session_expired", b"stale-payload", expires_in=dt.timedelta(seconds=-5))
        assert await store.get("session_expired") is None
        deleted_count = await store.delete_expired()
        assert deleted_count == 1
        assert await store.get("session_live") == payload
    finally:
        with contextlib.suppress(Exception), config.provide_session() as session:
            session.execute(f"DROP INDEX IF EXISTS idx_{session_table}_expires_at")
            session.execute(f"DROP TABLE IF EXISTS {session_table}")
            session.commit()
        config.close_pool()


def test_adk_session_and_event_store_lifecycle(pg8000_connection_config: Pg8000ConnectionParams) -> None:
    """Verify Pg8000ADKStore schema creation, session CRUD, scoped state, and event append."""
    suffix = uuid4().hex[:10]
    session_table = f"pg8000_adk_sessions_{suffix}"
    events_table = f"pg8000_adk_events_{suffix}"
    app_state_table = f"pg8000_adk_app_states_{suffix}"
    user_state_table = f"pg8000_adk_user_states_{suffix}"
    metadata_table = f"pg8000_adk_metadata_{suffix}"
    config = Pg8000Config(
        connection_config=dict(pg8000_connection_config),
        extension_config={
            "adk": {
                "session_table": session_table,
                "events_table": events_table,
                "app_state_table": app_state_table,
                "user_state_table": user_state_table,
                "metadata_table": metadata_table,
            }
        },
    )
    store = Pg8000ADKStore(config)
    base_time = dt.datetime(2026, 5, 1, 12, 0, 0, tzinfo=dt.UTC)

    try:
        store.create_tables()

        created = store.create_session(
            "sess-1",
            "demo-app",
            "user-1",
            {"turn": 1},
            app_state_delta={"app:adapter": "pg8000"},
            user_state_delta={"user:locale": "en-US"},
        )
        assert created["id"] == "sess-1"
        assert created["app_name"] == "demo-app"
        assert created["user_id"] == "user-1"
        assert created["state"]["turn"] == 1
        assert created["state"]["app:adapter"] == "pg8000"
        assert created["state"]["user:locale"] == "en-US"

        fetched = store.get_session("demo-app", "user-1", "sess-1")
        assert fetched is not None
        assert fetched["state"] == {"turn": 1}

        store.update_session_state("demo-app", "user-1", "sess-1", {"turn": 2, "ready": True})
        after_update = store.get_session("demo-app", "user-1", "sess-1")
        assert after_update is not None
        assert after_update["state"] == {"turn": 2, "ready": True}

        first_event: StoredEvent = {
            "id": "evt-1",
            "app_name": "demo-app",
            "user_id": "user-1",
            "session_id": "sess-1",
            "invocation_id": "inv-1",
            "timestamp": base_time,
            "event_data": {"author": "user", "text": "hello pg8000"},
        }
        store.append_event(first_event)

        second_event: StoredEvent = {
            "id": "evt-2",
            "app_name": "demo-app",
            "user_id": "user-1",
            "session_id": "sess-1",
            "invocation_id": "inv-2",
            "timestamp": base_time + dt.timedelta(seconds=5),
            "event_data": {"author": "agent", "text": "acknowledged"},
        }
        updated_session = store.append_event_and_update_state(
            second_event,
            "demo-app",
            "user-1",
            "sess-1",
            {"turn": 3, "ready": True},
            user_state_delta={"user:locale": "fr-FR"},
        )
        assert updated_session["state"]["turn"] == 3
        assert updated_session["state"]["user:locale"] == "fr-FR"

        events = store.get_events("demo-app", "user-1", "sess-1")
        assert [event["id"] for event in events] == ["evt-1", "evt-2"]
        assert events[0]["event_data"] == {"author": "user", "text": "hello pg8000"}
        assert events[1]["event_data"] == {"author": "agent", "text": "acknowledged"}

        store.delete_session("demo-app", "user-1", "sess-1")
        assert store.get_session("demo-app", "user-1", "sess-1") is None
        assert store.get_events("demo-app", "user-1", "sess-1") == []
    finally:
        _drop_tables(config, [metadata_table, user_state_table, app_state_table, events_table, session_table])
        config.close_pool()


def test_adk_memory_store_insert_and_search(pg8000_vector_connection_config: Pg8000ConnectionParams) -> None:
    """Verify Pg8000ADKMemoryStore schema creation, deduplicated inserts, and text and vector search."""
    memory_table = _unique_name("adk_memory")
    config = Pg8000Config(
        connection_config=dict(pg8000_vector_connection_config),
        driver_features={"enable_pgvector": False},
        extension_config={"adk": {"memory_table": memory_table, "vector_dimensions": 3, "memory_use_fts": True}},
    )
    store = Pg8000ADKMemoryStore(config)
    now = dt.datetime.now(dt.UTC)
    entries: list[StoredMemory] = [
        {
            "id": "mem-pg8000",
            "session_id": "sess-mem-1",
            "app_name": "demo-app",
            "user_id": "user-1",
            "scope": "user",
            "event_id": "evt-mem-1",
            "author": "user",
            "timestamp": now,
            "content_json": {"parts": [{"text": "pg8000 pure python driver"}]},
            "content_text": "pg8000 pure python postgresql driver",
            "metadata_json": {"topic": "database"},
            "inserted_at": now,
            "embedding": [1.0, 0.0, 0.0],
        },
        {
            "id": "mem-weather",
            "session_id": "sess-mem-1",
            "app_name": "demo-app",
            "user_id": "user-1",
            "scope": "user",
            "event_id": "evt-mem-2",
            "author": "agent",
            "timestamp": now + dt.timedelta(seconds=1),
            "content_json": {"parts": [{"text": "clear sky forecast"}]},
            "content_text": "clear sky afternoon weather forecast",
            "metadata_json": {"topic": "weather"},
            "inserted_at": now + dt.timedelta(seconds=1),
            "embedding": [0.0, 1.0, 0.0],
        },
    ]

    try:
        with config.provide_session() as session:
            session.execute("CREATE EXTENSION IF NOT EXISTS vector")
            session.commit()

        store.create_tables()

        assert store.insert_memory_entries(entries) == 2
        assert store.insert_memory_entries(entries) == 0

        text_matches = store.search_entries("pg8000 driver", "demo-app", "user-1")
        assert [entry["id"] for entry in text_matches] == ["mem-pg8000"]

        vector_matches = store.search_entries("", "demo-app", "user-1", embedding=[1.0, 0.0, 0.0])
        assert [entry["id"] for entry in vector_matches] == ["mem-pg8000", "mem-weather"]
        assert vector_matches[0]["embedding"] == [1.0, 0.0, 0.0]

        deleted = store.delete_entries_by_session("sess-mem-1", "demo-app", "user-1")
        assert deleted == 2
    finally:
        _drop_tables(config, [memory_table])
        config.close_pool()
