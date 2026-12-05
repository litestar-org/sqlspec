"""Unit tests for Pg8000ADKStore and pg8000 ADK package exports."""

import contextlib
import datetime as dt
from typing import TYPE_CHECKING, Any, cast

import pytest

pytest.importorskip("pg8000")

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000.adk import Pg8000ADKConfig, Pg8000ADKMemoryStore, Pg8000ADKStore, decode_postgres_vector
from sqlspec.adapters.pg8000.adk import __all__ as adk_pkg_all
from sqlspec.adapters.pg8000.adk import store as adk_store_module
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.adk import store as adk_base_store
from sqlspec.extensions.adk._config_utils import resolve_adk_config, resolve_adk_store_class
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, make_pg_database_error

if TYPE_CHECKING:
    from collections.abc import Iterator

    from sqlspec.extensions.adk import StoredEvent

__all__ = ()


class _FakeMigrationDriver:
    def __init__(self, *, connection: Any = None) -> None:
        self.connection = connection
        self.scripts: list[str] = []
        self.commit_calls: int = 0

    def execute_script(self, script: str) -> None:
        self.scripts.append(script)

    def commit(self) -> None:
        self.commit_calls += 1


def _make_config(
    *,
    conn: FakePg8000Connection | None = None,
    driver: _FakeMigrationDriver | None = None,
    adk_config: dict[str, Any] | None = None,
) -> tuple[Pg8000Config, FakePg8000Connection, _FakeMigrationDriver]:
    fake_conn = conn or FakePg8000Connection()
    fake_driver = driver or _FakeMigrationDriver(connection=fake_conn)
    config = Pg8000Config(extension_config={"adk": adk_config or {}})

    @contextlib.contextmanager
    def _provide_connection(*args: Any, **kwargs: Any) -> "Iterator[FakePg8000Connection]":
        yield fake_conn

    @contextlib.contextmanager
    def _provide_session(*args: Any, **kwargs: Any) -> "Iterator[_FakeMigrationDriver]":
        yield fake_driver

    config.provide_connection = _provide_connection  # type: ignore[method-assign]
    config.provide_session = _provide_session  # type: ignore[method-assign]
    return config, fake_conn, fake_driver


def _sample_event(
    *,
    event_id: str = "evt-1",
    app_name: str = "app-1",
    user_id: str = "user-1",
    session_id: str = "sess-1",
    invocation_id: str = "inv-1",
    timestamp: dt.datetime | None = None,
    event_data: dict[str, Any] | None = None,
) -> "StoredEvent":
    ts = timestamp or dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    return {
        "id": event_id,
        "app_name": app_name,
        "user_id": user_id,
        "session_id": session_id,
        "invocation_id": invocation_id,
        "timestamp": ts,
        "event_data": event_data if event_data is not None else {"author": "user", "content": {"parts": []}},
    }


def _session_row(
    *,
    session_id: str = "sess-1",
    app_name: str = "app-1",
    user_id: str = "user-1",
    state: Any = '{"step": 1}',
    create_time: dt.datetime | None = None,
    update_time: dt.datetime | None = None,
) -> tuple[Any, ...]:
    created = create_time or dt.datetime(2026, 6, 1, 10, 0, tzinfo=dt.UTC)
    updated = update_time or dt.datetime(2026, 6, 1, 11, 0, tzinfo=dt.UTC)
    return (session_id, app_name, user_id, state, created, updated)


def _event_row(
    *,
    event_id: str = "evt-1",
    session_id: str = "sess-1",
    invocation_id: str = "inv-1",
    timestamp: dt.datetime | None = None,
    event_data: Any = '{"author": "user"}',
    app_name: str = "app-1",
    user_id: str = "user-1",
) -> tuple[Any, ...]:
    ts = timestamp or dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    return (event_id, session_id, invocation_id, ts, event_data, app_name, user_id)


def test_adk_package_exports_and_discovery() -> None:
    expected_all = ("Pg8000ADKConfig", "Pg8000ADKMemoryStore", "Pg8000ADKStore", "decode_postgres_vector")
    assert adk_pkg_all == expected_all
    assert adk_store_module.__all__ == expected_all
    assert Pg8000ADKConfig is adk_store_module.Pg8000ADKConfig
    assert Pg8000ADKMemoryStore is adk_store_module.Pg8000ADKMemoryStore
    assert Pg8000ADKStore is adk_store_module.Pg8000ADKStore
    assert decode_postgres_vector is adk_store_module.decode_postgres_vector
    assert Pg8000ADKStore.adapter_name == "pg8000"
    assert Pg8000ADKStore._max_table_name_parts == 2

    config = Pg8000Config()
    assert resolve_adk_store_class(config, "ADKStore") is Pg8000ADKStore
    assert resolve_adk_store_class(config, "ADKMemoryStore") is Pg8000ADKMemoryStore


def test_resolve_adk_config_accepts_pg8000_keys_and_rejects_unknown_keys() -> None:
    valid_settings: dict[str, Any] = {
        "enable_covering_indexes": True,
        "fillfactor": 85,
        "enable_event_generated_columns": True,
        "autovacuum_vacuum_scale_factor": 0.1,
        "autovacuum_analyze_scale_factor": 0.05,
        "vector_index_type": "hnsw",
        "vector_dimensions": 768,
        "enable_bm25": False,
        "scann_num_leaves": 100,
        "scann_quantizer": "SQ8",
    }
    resolved = resolve_adk_config(Pg8000Config(extension_config={"adk": valid_settings}))
    assert resolved["enable_covering_indexes"] is True
    assert resolved["fillfactor"] == 85

    with pytest.raises(ImproperConfigurationError, match="unknown_pg8000_adk_key"):
        resolve_adk_config(Pg8000Config(extension_config={"adk": {"unknown_pg8000_adk_key": True}}))


def test_create_tables_runs_five_ddl_scripts_and_commits() -> None:
    config, _, fake_driver = _make_config(
        adk_config={"session_table": "app_schema.adk_session", "events_table": "app_schema.adk_event"}
    )
    store = Pg8000ADKStore(config)
    store.create_tables()

    assert len(fake_driver.scripts) == 5
    assert "CREATE TABLE IF NOT EXISTS app_schema.adk_session" in fake_driver.scripts[0]
    assert "CREATE TABLE IF NOT EXISTS app_schema.adk_event" in fake_driver.scripts[1]
    assert "CREATE TABLE IF NOT EXISTS adk_app_state" in fake_driver.scripts[2]
    assert "CREATE TABLE IF NOT EXISTS adk_user_state" in fake_driver.scripts[3]
    assert "CREATE TABLE IF NOT EXISTS adk_internal_metadata" in fake_driver.scripts[4]
    assert fake_driver.commit_calls == 1


def test_create_tables_delegates_to_reconcile_when_create_schema_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _, fake_driver = _make_config(adk_config={"create_schema": False})
    store = Pg8000ADKStore(config)
    reconcile_calls: list[tuple[Any, list[str], bool, bool, bool]] = []

    def _fake_ensure_schema_sync(
        driver: Any, targets: Any, *, manage_schema: bool, create_schema: bool, assume_existing: bool
    ) -> None:
        reconcile_calls.append((
            driver,
            [target.table_name for target in targets],
            manage_schema,
            create_schema,
            assume_existing,
        ))

    monkeypatch.setattr(adk_base_store, "ensure_schema_sync", _fake_ensure_schema_sync)

    store.create_tables()

    assert reconcile_calls == [
        (
            fake_driver,
            ["adk_session", "adk_event", "adk_app_state", "adk_user_state", "adk_internal_metadata"],
            True,
            False,
            False,
        )
    ]
    assert fake_driver.scripts == []
    assert fake_driver.commit_calls == 0


def test_reconcile_companion_objects_sync_and_drop_tables_sql() -> None:
    config, _, fake_driver = _make_config(
        adk_config={
            "session_table": "app_schema.adk_session",
            "events_table": "app_schema.adk_event",
            "enable_covering_indexes": True,
            "enable_event_generated_columns": True,
        }
    )
    store = Pg8000ADKStore(config)
    store.reconcile_companion_objects_sync(fake_driver)

    assert fake_driver.commit_calls == 0
    assert len(fake_driver.scripts) == 7
    assert any("INCLUDE (invocation_id)" in sql for sql in fake_driver.scripts)
    assert any("author_gc" in sql for sql in fake_driver.scripts)

    drops = store._drop_tables_sql()
    assert drops == [
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS app_schema.adk_event",
        "DROP TABLE IF EXISTS app_schema.adk_session",
    ]


def test_create_session_without_owner_merges_existing_scoped_states() -> None:
    config, fake_conn, _ = _make_config()
    fake_conn.queue_result(rows=[_session_row(state='{"local": 1}')])
    fake_conn.queue_result(rows=[('{"app:theme": "dark"}',)])
    fake_conn.queue_result(rows=[('{"user:lang": "en"}',)])

    store = Pg8000ADKStore(config)
    session = store.create_session("sess-1", "app-1", "user-1", {"local": 1})

    assert session["id"] == "sess-1"
    assert session["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 0
    assert fake_conn.cursor_close_calls == 1
    insert_sql, insert_params, _ = fake_conn.executed[0]
    assert 'INSERT INTO "adk_session" (id, app_name, user_id, state, create_time, update_time)' in insert_sql
    assert "%s::jsonb" in insert_sql
    assert insert_params[:3] == ("sess-1", "app-1", "user-1")


def test_create_session_with_owner_id_and_scoped_deltas() -> None:
    config, fake_conn, _ = _make_config(adk_config={"owner_id_column": "account_id VARCHAR(64)"})
    fake_conn.queue_result(rows=[_session_row(state={"local": "v"})])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[({"app:existing": 1},)])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[('{"user:existing": 2}',)])
    fake_conn.queue_result(rows=[])

    store = Pg8000ADKStore(config)
    session = store.create_session(
        "sess-1",
        "app-1",
        "user-1",
        {"local": "v"},
        owner_id="acct-9",
        app_state_delta={"app:new": 3},
        user_state_delta={"user:new": 4},
    )

    assert session["state"] == {"local": "v", "app:existing": 1, "app:new": 3, "user:existing": 2, "user:new": 4}
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 0
    insert_sql, insert_params, _ = fake_conn.executed[0]
    assert '"account_id"' in insert_sql
    assert insert_params[:4] == ("sess-1", "app-1", "user-1", "acct-9")
    assert any("FOR UPDATE" in sql for sql, _, _ in fake_conn.executed)
    assert any("ON CONFLICT" in sql for sql, _, _ in fake_conn.executed)


def test_create_session_rolls_back_on_mid_transaction_error() -> None:
    config, fake_conn, _ = _make_config()
    fake_conn.queue_result(rows=[_session_row()])
    fake_conn.queue_error(make_pg_database_error("23505", "conflict failure"))

    store = Pg8000ADKStore(config)
    with pytest.raises(Exception, match="conflict failure"):
        store.create_session("sess-1", "app-1", "user-1", {"k": 1}, app_state_delta={"app:a": 1})

    assert fake_conn.commit_calls == 0
    assert fake_conn.rollback_calls == 1
    assert fake_conn.cursor_close_calls == 1


def test_create_session_falls_back_to_primary_read_when_returning_empty() -> None:
    primary_conn = FakePg8000Connection()
    replica_conn = FakePg8000Connection()
    config, _, _ = _make_config(conn=primary_conn)
    read_config, _, _ = _make_config(conn=replica_conn)

    primary_conn.queue_result(rows=[])
    primary_conn.queue_result(rows=[])
    primary_conn.queue_result(rows=[])
    primary_conn.queue_result(rows=[_session_row(state='{"fallback": true}')])

    store = Pg8000ADKStore(config, read_config=read_config)
    session = store.create_session("sess-1", "app-1", "user-1", {"fallback": True})

    assert session["state"] == {"fallback": True}
    assert replica_conn.executed == []
    assert len(primary_conn.executed) == 4


def test_get_session_plain_read_routes_to_replica_and_decodes_state() -> None:
    primary_conn = FakePg8000Connection()
    replica_conn = FakePg8000Connection()
    config, _, _ = _make_config(conn=primary_conn)
    read_config, _, _ = _make_config(conn=replica_conn)

    replica_conn.queue_result(rows=[_session_row(state='{"role": "assistant"}')])
    store = Pg8000ADKStore(config, read_config=read_config)

    session = store.get_session("app-1", "user-1", "sess-1")
    assert session is not None
    assert session["state"] == {"role": "assistant"}
    assert len(replica_conn.executed) == 1
    assert "SELECT id, app_name, user_id, state, create_time, update_time" in replica_conn.executed[0][0]
    assert replica_conn.commit_calls == 0
    assert primary_conn.executed == []


@pytest.mark.parametrize("renew_for", [30, dt.timedelta(seconds=45)])
def test_get_session_renew_for_updates_primary_and_commits(renew_for: int | dt.timedelta) -> None:
    primary_conn = FakePg8000Connection()
    replica_conn = FakePg8000Connection()
    config, _, _ = _make_config(conn=primary_conn)
    read_config, _, _ = _make_config(conn=replica_conn)

    primary_conn.queue_result(rows=[_session_row(state={"renewed": True})])
    store = Pg8000ADKStore(config, read_config=read_config)

    session = store.get_session("app-1", "user-1", "sess-1", renew_for=renew_for)
    assert session is not None
    assert session["state"] == {"renewed": True}
    assert len(primary_conn.executed) == 1
    assert "UPDATE" in primary_conn.executed[0][0]
    assert "RETURNING id, app_name, user_id, state, create_time, update_time" in primary_conn.executed[0][0]
    assert primary_conn.commit_calls == 1
    assert replica_conn.executed == []


def test_get_session_supports_mapping_rows_and_missing_session() -> None:
    config, fake_conn, _ = _make_config()
    now = dt.datetime(2026, 6, 1, 10, 0, tzinfo=dt.UTC)
    fake_conn.queue_result(
        rows=cast(
            "Any",
            [
                {
                    "id": "sess-map",
                    "app_name": "app-1",
                    "user_id": "user-1",
                    "state": '{"k": "v"}',
                    "create_time": now,
                    "update_time": now,
                }
            ],
        )
    )
    fake_conn.queue_result(rows=[])

    store = Pg8000ADKStore(config)
    found = store.get_session("app-1", "user-1", "sess-map")
    missing = store.get_session("app-1", "user-1", "sess-missing")

    assert found is not None
    assert found["id"] == "sess-map"
    assert found["state"] == {"k": "v"}
    assert missing is None


def test_update_session_state_and_delete_session() -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)

    store.update_session_state("app-1", "user-1", "sess-1", {"count": 2})
    store.delete_session("app-1", "user-1", "sess-1")

    assert len(fake_conn.executed) == 2
    update_sql, update_params, _ = fake_conn.executed[0]
    assert "UPDATE" in update_sql
    assert "%s::jsonb" in update_sql
    assert update_params[1:] == ("app-1", "user-1", "sess-1")

    delete_sql, delete_params, _ = fake_conn.executed[1]
    assert "DELETE FROM" in delete_sql
    assert delete_params == ("app-1", "user-1", "sess-1")
    assert fake_conn.commit_calls == 2
    assert fake_conn.cursor_close_calls == 2


def test_list_sessions_short_circuits_on_limit_zero_and_supports_filters() -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)

    assert store.list_sessions("app-1", limit=0) == []
    assert fake_conn.executed == []

    fake_conn.queue_result(rows=[_session_row(session_id="s-1"), _session_row(session_id="s-2", state={"n": 2})])
    sessions = store.list_sessions("app-1", "user-1", order_by="create_time", descending=False, limit=10, offset=5)

    assert [s["id"] for s in sessions] == ["s-1", "s-2"]
    assert sessions[1]["state"] == {"n": 2}
    sql, params, _ = fake_conn.executed[0]
    assert "AND user_id = %s" in sql
    assert "ORDER BY create_time ASC, id ASC LIMIT %s OFFSET %s" in sql
    assert params == ("app-1", "user-1", 10, 5)


def test_append_event_success_and_missing_session_rollback() -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)
    event = _sample_event()

    fake_conn.queue_result(rowcount=1)
    store.append_event(event)
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 0
    insert_sql, insert_params, _ = fake_conn.executed[0]
    assert "WHERE EXISTS" in insert_sql
    assert "%s::jsonb" in insert_sql
    assert insert_params[0] == "evt-1"
    assert insert_params[-3:] == ("sess-1", "app-1", "user-1")

    fake_conn.queue_result(rowcount=0)
    with pytest.raises(ValueError, match="Session sess-1 not found"):
        store.append_event(event)

    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 1
    assert fake_conn.cursor_close_calls == 2


@pytest.mark.parametrize(
    ("app_name", "user_id", "session_id"),
    [("wrong-app", "user-1", "sess-1"), ("app-1", "wrong-user", "sess-1"), ("app-1", "user-1", "wrong-sess")],
)
def test_append_event_and_update_state_scope_mismatch_raises_without_connection(
    app_name: str, user_id: str, session_id: str
) -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)
    event = _sample_event(app_name="app-1", user_id="user-1", session_id="sess-1")

    with pytest.raises(ValueError, match=r"event_record scope does not match target session arguments\."):
        store.append_event_and_update_state(event, app_name, user_id, session_id, {"k": 1})

    assert fake_conn.executed == []
    assert fake_conn.cursor_calls == 0


def test_append_event_and_update_state_missing_session_rolls_back() -> None:
    config, fake_conn, _ = _make_config()
    fake_conn.queue_result(rows=[])
    store = Pg8000ADKStore(config)

    with pytest.raises(ValueError, match=r"Session sess-1 not found during append_event_and_update_state\."):
        store.append_event_and_update_state(_sample_event(), "app-1", "user-1", "sess-1", {"k": 1})

    assert len(fake_conn.executed) == 1
    assert fake_conn.commit_calls == 0
    assert fake_conn.rollback_calls == 1
    assert fake_conn.cursor_close_calls == 1


def test_append_event_and_update_state_atomic_merge_and_commit() -> None:
    config, fake_conn, _ = _make_config()
    fake_conn.queue_result(rows=[_session_row(state='{"turn": 2}')])
    fake_conn.queue_result(rowcount=1)
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[('{"app:old": 1}',)])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[({"user:old": 2},)])
    fake_conn.queue_result(rows=[])

    store = Pg8000ADKStore(config)
    session = store.append_event_and_update_state(
        _sample_event(),
        "app-1",
        "user-1",
        "sess-1",
        {"turn": 2},
        app_state_delta={"app:new": 3},
        user_state_delta={"user:new": 4},
    )

    assert session["state"] == {"turn": 2, "app:old": 1, "app:new": 3, "user:old": 2, "user:new": 4}
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 0
    assert fake_conn.cursor_close_calls == 1
    assert "UPDATE" in fake_conn.executed[0][0]
    assert "INSERT INTO" in fake_conn.executed[1][0]


def test_get_events_unbounded_bounded_and_limit_zero() -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)

    assert store.get_events("app-1", "user-1", "sess-1", limit=0) == []
    assert fake_conn.executed == []

    t1 = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    t2 = dt.datetime(2026, 6, 1, 12, 1, tzinfo=dt.UTC)
    fake_conn.queue_result(
        rows=[
            _event_row(event_id="evt-1", timestamp=t1, event_data='{"author": "user"}'),
            _event_row(event_id="evt-2", timestamp=t2, event_data={"author": "model"}),
        ]
    )
    unbounded = store.get_events("app-1", "user-1", "sess-1")
    assert [e["id"] for e in unbounded] == ["evt-1", "evt-2"]
    assert unbounded[0]["event_data"] == {"author": "user"}
    assert unbounded[1]["event_data"] == {"author": "model"}
    assert "ORDER BY e.timestamp ASC, e.id ASC" in fake_conn.executed[0][0]

    fake_conn.queue_result(
        rows=[
            _event_row(event_id="evt-2", timestamp=t2, event_data='{"author": "model"}'),
            _event_row(event_id="evt-1", timestamp=t1, event_data='{"author": "user"}'),
        ]
    )
    bounded = store.get_events("app-1", "user-1", "sess-1", after_timestamp=t1, limit=2)
    assert [e["id"] for e in bounded] == ["evt-1", "evt-2"]
    sql, params, _ = fake_conn.executed[1]
    assert "e.timestamp > %s" in sql
    assert "ORDER BY e.timestamp DESC, e.id DESC LIMIT %s" in sql
    assert params == ("app-1", "user-1", "sess-1", t1, 2)


@pytest.mark.parametrize(
    ("method_name", "expected_table", "expected_column"),
    [
        ("delete_expired_events", '"adk_event"', "timestamp"),
        ("delete_idle_sessions", '"adk_session"', "update_time"),
        ("delete_idle_user_states", '"adk_user_state"', "update_time"),
    ],
)
def test_retention_deletes_with_and_without_app_name(
    method_name: str, expected_table: str, expected_column: str
) -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)
    cutoff = dt.datetime(2026, 6, 1, 0, 0, tzinfo=dt.UTC)
    method = getattr(store, method_name)

    fake_conn.queue_result(rowcount=3)
    assert method(cutoff) == 3
    sql_all, params_all, _ = fake_conn.executed[0]
    assert f"DELETE FROM {expected_table} WHERE {expected_column} < %s" == sql_all
    assert params_all == (cutoff,)

    fake_conn.queue_result(rowcount=2)
    assert method(cutoff, app_name="app-1") == 2
    sql_app, params_app, _ = fake_conn.executed[1]
    assert f"DELETE FROM {expected_table} WHERE {expected_column} < %s AND app_name = %s" == sql_app
    assert params_app == (cutoff, "app-1")
    assert fake_conn.commit_calls == 2


def test_app_user_state_and_metadata_accessors() -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)

    fake_conn.queue_result(rows=[('{"a": 1}',)])
    fake_conn.queue_result(rows=[])
    fake_conn.queue_result(rows=[({"u": 2},)])
    fake_conn.queue_result(rows=[("v1",)])
    fake_conn.queue_result(rows=[])

    assert store.get_app_state("app-1") == {"a": 1}
    assert store.get_app_state("missing") is None
    assert store.get_user_state("app-1", "user-1") == {"u": 2}
    assert store.get_metadata("schema_version") == "v1"
    assert store.get_metadata("missing") is None

    store.upsert_app_state("app-1", {"a": 2})
    store.upsert_user_state("app-1", "user-1", {"u": 3})
    store.set_metadata("schema_version", "v2")

    assert fake_conn.commit_calls == 3
    assert any("ON CONFLICT (app_name) DO UPDATE" in sql for sql, _, _ in fake_conn.executed)
    assert any("ON CONFLICT (app_name, user_id) DO UPDATE" in sql for sql, _, _ in fake_conn.executed)
    assert any("ON CONFLICT (key) DO UPDATE" in sql for sql, _, _ in fake_conn.executed)


@pytest.mark.parametrize(
    ("action", "expected"),
    [
        (lambda s: s.get_session("app-1", "user-1", "sess-1"), None),
        (lambda s: s.list_sessions("app-1"), []),
        (lambda s: s.get_events("app-1", "user-1", "sess-1"), []),
        (lambda s: s.delete_expired_events(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), 0),
        (lambda s: s.delete_idle_sessions(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), 0),
        (lambda s: s.delete_idle_user_states(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), 0),
        (lambda s: s.get_app_state("app-1"), None),
        (lambda s: s.get_user_state("app-1", "user-1"), None),
        (lambda s: s.get_metadata("schema_version"), None),
    ],
)
def test_undefined_table_42p01_recovers_and_non_42p01_propagates(action: Any, expected: Any) -> None:
    config, fake_conn, _ = _make_config()
    store = Pg8000ADKStore(config)

    fake_conn.queue_error(make_pg_database_error("42P01", 'relation "adk_session" does not exist'))
    assert action(store) == expected
    assert fake_conn.rollback_calls == 1
    assert fake_conn.cursor_close_calls == 1

    fake_conn.queue_error(make_pg_database_error("42703", 'column "x" of relation "adk_session" does not exist'))
    with pytest.raises(Exception, match="does not exist"):
        action(store)
    assert fake_conn.rollback_calls == 2
    assert fake_conn.cursor_close_calls == 2


@pytest.mark.parametrize("operation", ["create_session", "append_event_and_update_state"])
def test_multi_statement_autocommit_atomic_commit_and_rollback(operation: str) -> None:
    observed_autocommit: list[bool] = []
    call_index = 0

    def _success_handler(op: str, _args: Any, _stream: Any) -> Any:
        nonlocal call_index
        call_index += 1
        observed_autocommit.append(fake_conn.autocommit)
        if call_index == 1:
            return ([_session_row(state='{"local": 1}')], None, 1)
        return ([], None, 1)

    fake_conn = FakePg8000Connection(autocommit=True, execute_handler=_success_handler)
    config, _, _ = _make_config(conn=fake_conn)
    store = Pg8000ADKStore(config)

    if operation == "create_session":
        session = store.create_session("sess-1", "app-1", "user-1", {"local": 1}, app_state_delta={"app:a": 1})
    else:
        session = store.append_event_and_update_state(
            _sample_event(), "app-1", "user-1", "sess-1", {"local": 1}, app_state_delta={"app:a": 1}
        )

    assert session["state"] == {"local": 1, "app:a": 1}
    assert observed_autocommit
    assert all(flag is False for flag in observed_autocommit)
    assert fake_conn.autocommit is True
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 0

    observed_autocommit.clear()
    call_index = 0

    def _fail_handler(op: str, _args: Any, _stream: Any) -> Any:
        nonlocal call_index
        call_index += 1
        observed_autocommit.append(fake_conn.autocommit)
        if call_index == 1:
            return ([_session_row()], None, 1)
        raise make_pg_database_error("23505", "conflict failure")

    fake_conn.execute_handler = _fail_handler
    with pytest.raises(Exception, match="conflict failure"):
        if operation == "create_session":
            store.create_session("sess-1", "app-1", "user-1", {"k": 1}, app_state_delta={"app:a": 1})
        else:
            store.append_event_and_update_state(
                _sample_event(), "app-1", "user-1", "sess-1", {"k": 1}, app_state_delta={"app:a": 1}
            )

    assert all(flag is False for flag in observed_autocommit)
    assert fake_conn.autocommit is True
    assert fake_conn.commit_calls == 1
    assert fake_conn.rollback_calls == 1


@pytest.mark.parametrize(
    ("action", "queued_rows", "queued_rowcount"),
    [
        (lambda s: s.get_session("app-1", "user-1", "sess-1", renew_for=30), [_session_row()], -1),
        (lambda s: s.update_session_state("app-1", "user-1", "sess-1", {"a": 1}), None, 1),
        (lambda s: s.delete_session("app-1", "user-1", "sess-1"), None, 1),
        (lambda s: s.append_event(_sample_event()), None, 1),
        (lambda s: s.upsert_app_state("app-1", {"a": 1}), None, 1),
        (lambda s: s.upsert_user_state("app-1", "user-1", {"u": 1}), None, 1),
        (lambda s: s.set_metadata("k", "v"), None, 1),
        (lambda s: s.delete_expired_events(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), None, 1),
        (lambda s: s.delete_idle_sessions(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), None, 1),
        (lambda s: s.delete_idle_user_states(dt.datetime(2026, 6, 1, tzinfo=dt.UTC)), None, 1),
    ],
)
def test_single_statement_writes_skip_commit_when_autocommit_enabled(
    action: Any, queued_rows: list[tuple[Any, ...]] | None, queued_rowcount: int
) -> None:
    fake_conn = FakePg8000Connection(autocommit=True)
    fake_conn.queue_result(rows=queued_rows, rowcount=queued_rowcount)
    config, _, _ = _make_config(conn=fake_conn)
    store = Pg8000ADKStore(config)

    action(store)

    assert len(fake_conn.executed) == 1
    assert fake_conn.commit_calls == 0
    assert fake_conn.autocommit is True
