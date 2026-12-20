"""Unit tests for the Db2 variants of the arrow-odbc extension stores."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest
import sqlglot

from sqlspec.utils.module_loader import import_optional

if import_optional("arrow_odbc") is None:
    pytest.skip("arrow_odbc native library unavailable", allow_module_level=True)

from sqlspec.adapters.arrow_odbc import ArrowOdbcConfig
from sqlspec.adapters.arrow_odbc.adk.store import ArrowOdbcADKMemoryStore, ArrowOdbcADKStore, _Db2AdkSql
from sqlspec.adapters.arrow_odbc.core import split_db2_name
from sqlspec.adapters.arrow_odbc.events.store import ArrowOdbcEventQueueStore
from sqlspec.adapters.arrow_odbc.litestar import ArrowOdbcStore
from sqlspec.core import StatementConfig
from sqlspec.exceptions import MigrationError
from sqlspec.extensions.adk.migrations.reconcile import reconcile as adk_reconcile
from sqlspec.extensions.events.migrations.reconcile import reconcile as events_reconcile
from sqlspec.extensions.litestar.migrations.reconcile import reconcile as litestar_reconcile
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.migrations.utils import validate_builtin_reconcile_adapter
from tests.unit.adapters.test_arrow_odbc._db2_fakes import (
    DB2_CONNECTION_STRING,
    DB2_TIMESTAMP,
    EMPTY_RESULT,
    FakeArrowOdbcConnection,
    FakeOdbcError,
    ScriptedResponder,
    as_connection,
    db2_error_message,
    normalized_calls,
)

_FUTURE = datetime(2999, 1, 1)
_ONE_ROW = pa.table({"1": [1]})
_SESSION_COLUMNS = pa.table({
    name: pa.array([], pa.string()) for name in ("SESSION_ID", "DATA", "EXPIRES_AT", "CREATED_AT", "UPDATED_AT")
})
_CHUNK_COLUMNS = pa.table({name: pa.array([], pa.string()) for name in ("SESSION_ID", "CHUNK_INDEX", "DATA")})
_SERVER_CLOCK_MARKERS = ("SYSUTCDATETIME", "CURRENT TIMESTAMP", "CURRENT_TIMESTAMP")


def _db2_config(connection: FakeArrowOdbcConnection) -> ArrowOdbcConfig:
    return ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"litestar": {"session_table": "sess"}},
    )


def _session_store(connection: FakeArrowOdbcConnection) -> ArrowOdbcStore:
    return ArrowOdbcStore(_db2_config(connection))


@pytest.mark.parametrize(
    ("name", "expected"),
    [("sess", (None, "SESS")), ("app.sess", ("APP", "SESS")), ('"App"."MixedSess"', ("App", "MixedSess"))],
)
def test_db2_catalog_names_fold_unquoted_parts(name: str, expected: "tuple[str | None, str]") -> None:
    """Catalog probes use upper-folded names for unquoted parts and exact names for quoted parts."""
    assert split_db2_name(name) == expected


async def test_db2_litestar_create_table_probes_then_creates() -> None:
    """Only catalog objects that are missing are created, each by its own statement."""

    def responder(sql: str, parameters: "list[str | None] | None") -> "pa.Table | None":
        if "SYSCAT.TABLES" in sql and parameters == [None, "SESS"]:
            return _ONE_ROW
        if "WHERE 1=0" in sql:
            return _CHUNK_COLUMNS if "sess_chunks" in sql.lower() else _SESSION_COLUMNS
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)

    await _session_store(connection).create_table()

    calls = normalized_calls(connection)[:5]
    assert [calls[index][1] for index in (0, 1, 3)] == [[None, "SESS"], [None, "IX_SESS_EXP"], [None, "SESS_CHUNKS"]]
    assert "SYSCAT.TABLES" in calls[0][0] and "SYSCAT.INDEXES" in calls[1][0]
    assert calls[2] == ("CREATE INDEX IX_SESS_EXP ON sess(expires_at)", None)
    assert calls[3][0].startswith("SELECT 1 FROM SYSCAT.TABLES")
    assert calls[4][0].startswith("CREATE TABLE sess_chunks (")
    assert not any(sql.startswith(("ALTER", "CREATE TABLE sess (")) for sql, _ in normalized_calls(connection))
    assert connection.commit_calls == 1


async def test_db2_litestar_set_get_chunked_roundtrip() -> None:
    """A payload larger than one text chunk is split on write and reassembled on read."""
    payload = bytes(range(256)) * 20
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    store = _session_store(connection)

    await store.set("k", payload, 3600)

    chunk_inserts = [parameters for sql, parameters in connection.calls if "INSERT INTO sess_chunks" in sql]
    assert [chunk[:2] for chunk in chunk_inserts if chunk] == [["k", "0"], ["k", "1"]]
    connection.responder = ScriptedResponder(
        (
            "SELECT data, expires_at FROM sess",
            pa.table({"DATA": pa.array([None], pa.string()), "EXPIRES_AT": [_FUTURE]}),
        ),
        ("FROM sess_chunks", pa.table({"DATA": [chunk[2] for chunk in chunk_inserts if chunk]})),
    )

    assert await store.get("k") == payload


async def test_db2_litestar_binds_utc_times() -> None:
    """Every data statement binds naive-UTC timestamps instead of reading a server clock."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            ("SELECT data, expires_at FROM sess", pa.table({"DATA": ["dg=="], "EXPIRES_AT": [_FUTURE]})),
            ("expired_count", pa.table({"EXPIRED_COUNT": [0]})),
        ),
    )
    store = _session_store(connection)

    await store.set("k", b"v", 60)
    await store.get("k", renew_for=60)
    await store.exists("k")
    await store.delete_expired()

    calls = normalized_calls(connection)
    assert not [sql for sql, _ in calls if any(marker in sql.upper() for marker in _SERVER_CLOCK_MARKERS)]
    assert calls[1] == (
        "INSERT INTO sess (session_id, data, expires_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
        ["k", "dg==", DB2_TIMESTAMP, DB2_TIMESTAMP, DB2_TIMESTAMP],
    )
    assert calls[4] == (
        "UPDATE sess SET expires_at = ?, updated_at = ? WHERE session_id = ?",
        [DB2_TIMESTAMP, DB2_TIMESTAMP, "k"],
    )
    assert calls[5] == (
        "SELECT 1 AS exists_flag FROM sess WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)",
        ["k", DB2_TIMESTAMP],
    )
    assert calls[6] == (
        "SELECT COUNT(*) AS expired_count FROM sess WHERE expires_at IS NOT NULL AND expires_at <= ?",
        [DB2_TIMESTAMP],
    )


async def test_db2_litestar_update_binds_utc_times() -> None:
    """Updating an existing session binds the update time."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(("SELECT session_id FROM sess", pa.table({"SESSION_ID": ["k"]}))),
    )

    await _session_store(connection).set("k", b"v")

    assert normalized_calls(connection)[1] == (
        "UPDATE sess SET data = ?, expires_at = ?, updated_at = ? WHERE session_id = ?",
        ["dg==", None, DB2_TIMESTAMP, "k"],
    )


def test_db2_litestar_ddl_parses_with_db2_dialect() -> None:
    """The Db2 DDL parses with the db2 dialect and yields the session table columns."""
    store = _session_store(FakeArrowOdbcConnection())
    ddl = store._table_ddl()

    statements = [statement for statement in sqlglot.parse(ddl, read="db2") if statement is not None]
    target = SchemaTarget.from_ddl("sess", ddl, dialect="db2")

    assert len(statements) == 3
    assert [column.name for column in target.create_table.columns] == [
        "session_id",
        "data",
        "expires_at",
        "created_at",
        "updated_at",
    ]
    assert "IF NOT EXISTS" not in ddl.upper()
    assert store._drop_table_sql() == ["DROP TABLE sess_chunks", "DROP TABLE sess"]


def _event_store(queue_table: str = "app_events") -> ArrowOdbcEventQueueStore:
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        extension_config={"events": {"queue_table": queue_table}},
    )
    return ArrowOdbcEventQueueStore(config)


def test_db2_event_store_create_statements() -> None:
    """The Db2 queue DDL is plain CREATE TABLE/INDEX text that parses with the db2 dialect."""
    store = _event_store()

    statements = store.create_statements()

    assert statements == [
        (
            "CREATE TABLE app_events (event_id VARCHAR(64) NOT NULL PRIMARY KEY, channel VARCHAR(128) NOT NULL, "
            "payload_json CLOB NOT NULL, metadata_json CLOB, status VARCHAR(32) NOT NULL DEFAULT 'pending', "
            "available_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, lease_expires_at TIMESTAMP, "
            "attempts INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "acknowledged_at TIMESTAMP)"
        ),
        "CREATE INDEX idx_app_events_channel_status ON app_events(channel, status, available_at)",
    ]
    assert [sqlglot.parse_one(statement, read="db2").key for statement in statements] == ["create", "create"]
    assert store.drop_statements() == ["DROP TABLE app_events"]


@pytest.mark.parametrize(
    ("queue_table", "expected"), [("app_events", (None, "APP_EVENTS")), ("queue.app_events", ("QUEUE", "APP_EVENTS"))]
)
def test_db2_event_store_index_existence_target(queue_table: str, expected: "tuple[str | None, str]") -> None:
    """The index check targets the upper-folded catalog names of the unquoted queue table."""
    assert _event_store(queue_table)._index_existence_target() == expected


_EVENT_TIME = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)
_DB2_SESSION_ROW = pa.table({
    "ID": ["s1"],
    "APP_NAME": ["app"],
    "USER_ID": ["u"],
    "STATE": ['{"a": 1}'],
    "CREATE_TIME": [_EVENT_TIME.replace(tzinfo=None)],
    "UPDATE_TIME": [_EVENT_TIME.replace(tzinfo=None)],
})
_DB2_EVENT_ROW = pa.table({
    "ID": ["e1"],
    "APP_NAME": ["app"],
    "USER_ID": ["u"],
    "SESSION_ID": ["s1"],
    "INVOCATION_ID": ["i1"],
    "TIMESTAMP": [_EVENT_TIME.replace(tzinfo=None)],
    "EVENT_DATA": ['{"x": 1}'],
})
_ADK_TABLES = ("ADK_SESSION", "ADK_EVENT", "ADK_APP_STATE", "ADK_USER_STATE", "ADK_INTERNAL_METADATA")


def _adk_store(connection: FakeArrowOdbcConnection, **adk_settings: Any) -> ArrowOdbcADKStore:
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"adk": adk_settings},
    )
    return ArrowOdbcADKStore(config)


def _event_record() -> "Any":
    return {
        "id": "e1",
        "app_name": "app",
        "user_id": "u",
        "session_id": "s1",
        "invocation_id": "i1",
        "timestamp": _EVENT_TIME,
        "event_data": {"x": 1},
    }


def test_db2_adk_create_tables_probes_and_creates_missing() -> None:
    """Each ADK table and index is probed in SYSCAT and only missing objects are created."""

    def responder(sql: str, parameters: "list[str | None] | None") -> "pa.Table | None":
        if "SYSCAT.TABLES" in sql and parameters == [None, "ADK_SESSION"]:
            return _ONE_ROW
        if "SYSCAT.INDEXES" in sql and parameters == [None, "IDX_ADK_SESSION_APP_USER"]:
            return _ONE_ROW
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)

    _adk_store(connection).create_tables()

    calls = normalized_calls(connection)
    table_probes = [parameters for sql, parameters in calls if "SYSCAT.TABLES" in sql]
    index_probes = [parameters for sql, parameters in calls if "SYSCAT.INDEXES" in sql]
    created = [sql.split(" (", 1)[0] for sql, _ in calls if sql.startswith("CREATE")]
    assert table_probes == [[None, table] for table in _ADK_TABLES]
    assert len(index_probes) == 7
    assert created[:4] == [
        "CREATE TABLE adk_event",
        "CREATE TABLE adk_app_state",
        "CREATE TABLE adk_user_state",
        "CREATE TABLE adk_internal_metadata",
    ]
    assert "CREATE INDEX idx_adk_session_app_user ON adk_session" not in created
    assert len(created) == 4 + 6
    assert connection.commit_calls == 1


def test_db2_adk_session_roundtrip() -> None:
    """Sessions are created, read, updated and paged with Db2 statements and uppercase result keys."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT, responder=ScriptedResponder(("SELECT id, app_name, user_id, state", _DB2_SESSION_ROW))
    )
    store = _adk_store(connection, owner_id_column="tenant_id INTEGER")

    created = store.create_session("s1", "app", "u", {"a": 1}, owner_id=7)
    fetched = store.get_session("app", "u", "s1")
    store.update_session_state("app", "u", "s1", {"a": 2})
    listed = store.list_sessions("app", "u", limit=5, offset=10)

    assert created["id"] == "s1" and created["state"] == {"a": 1}
    assert fetched is not None and fetched["update_time"] == _EVENT_TIME
    assert [session["id"] for session in listed] == ["s1"]
    calls = normalized_calls(connection)
    assert calls[0] == (
        (
            "INSERT INTO adk_session ( id, app_name, user_id, tenant_id, state, create_time, update_time ) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        ),
        ["s1", "app", "u", "7", '{"a":1}', DB2_TIMESTAMP, DB2_TIMESTAMP],
    )
    assert calls[1] == (
        (
            "SELECT id, app_name, user_id, state, create_time, update_time FROM adk_session "
            "WHERE app_name = ? AND user_id = ? AND id = ? FETCH FIRST 1 ROWS ONLY"
        ),
        ["app", "u", "s1"],
    )
    assert calls[2] == ("SELECT state FROM adk_app_state WHERE app_name = ? FETCH FIRST 1 ROWS ONLY", ["app"])
    assert calls[3] == (
        "SELECT state FROM adk_user_state WHERE app_name = ? AND user_id = ? FETCH FIRST 1 ROWS ONLY",
        ["app", "u"],
    )
    assert calls[4] == (
        "SELECT id, app_name, user_id, state, create_time, update_time FROM adk_session WHERE app_name = ? AND user_id = ? AND id = ? FETCH FIRST 1 ROWS ONLY",
        ["app", "u", "s1"],
    )
    assert calls[5] == (
        "UPDATE adk_session SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?",
        ['{"a":2}', DB2_TIMESTAMP, "app", "u", "s1"],
    )
    assert calls[6][0].endswith("ORDER BY update_time DESC, id DESC OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY")
    assert calls[6][1] == ["app", "u"]


def test_db2_adk_state_upsert_uses_merge_without_holdlock() -> None:
    """App, user and metadata upserts use a CAST-typed SYSDUMMY1 MERGE source with a bound UTC time."""
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    store = _adk_store(connection)

    store.upsert_app_state("app", {"g": 1})
    store.upsert_user_state("app", "u", {"h": 2})
    store.set_metadata("k", "v")

    calls = normalized_calls(connection)
    assert calls[0] == (
        (
            "MERGE INTO adk_app_state AS target USING (SELECT CAST(? AS VARCHAR(128)) AS app_name, "
            "CAST(? AS CLOB(1M)) AS state, CAST(? AS TIMESTAMP) AS now_utc FROM SYSIBM.SYSDUMMY1) AS source "
            "ON (target.app_name = source.app_name) WHEN MATCHED THEN UPDATE SET state = source.state, "
            "update_time = source.now_utc WHEN NOT MATCHED THEN INSERT (app_name, state, update_time) "
            "VALUES (source.app_name, source.state, source.now_utc)"
        ),
        ["app", '{"g":1}', DB2_TIMESTAMP],
    )
    assert calls[1][1] == ["app", "u", '{"h":2}', DB2_TIMESTAMP]
    assert "ON (target.app_name = source.app_name AND target.user_id = source.user_id)" in calls[1][0]
    assert calls[2] == (
        (
            'MERGE INTO adk_internal_metadata AS target USING (SELECT CAST(? AS VARCHAR(128)) AS "KEY", '
            "CAST(? AS VARCHAR(512)) AS value FROM SYSIBM.SYSDUMMY1) AS source "
            'ON (target."KEY" = source."KEY") WHEN MATCHED THEN UPDATE SET value = source.value '
            'WHEN NOT MATCHED THEN INSERT ("KEY", value) VALUES (source."KEY", source.value)'
        ),
        ["k", "v"],
    )
    assert not [sql for sql, _ in calls if "HOLDLOCK" in sql]


def test_db2_adk_statements_use_fetch_first_not_top() -> None:
    """Single-row and limited reads use FETCH FIRST instead of TOP."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            ("SELECT state FROM", pa.table({"STATE": ['{"g": 1}']})),
            ("SELECT value FROM", pa.table({"VALUE": ["v"]})),
            ("FROM adk_event", _DB2_EVENT_ROW),
        ),
    )
    store = _adk_store(connection)

    assert store.get_app_state("app") == {"g": 1}
    assert store.get_user_state("app", "u") == {"g": 1}
    assert store.get_metadata("k") == "v"
    events = store.get_events("app", "u", "s1", after_timestamp=_EVENT_TIME, limit=4)

    assert events[0]["event_data"] == {"x": 1}
    assert normalized_calls(connection) == [
        ("SELECT state FROM adk_app_state WHERE app_name = ? FETCH FIRST 1 ROWS ONLY", ["app"]),
        ("SELECT state FROM adk_user_state WHERE app_name = ? AND user_id = ? FETCH FIRST 1 ROWS ONLY", ["app", "u"]),
        ('SELECT value FROM adk_internal_metadata WHERE "KEY" = ? FETCH FIRST 1 ROWS ONLY', ["k"]),
        (
            (
                "SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
                "FROM adk_event e JOIN adk_session s ON e.session_id = s.id AND e.app_name = s.app_name "
                "AND e.user_id = s.user_id WHERE s.app_name = ? AND s.user_id = ? AND s.id = ? "
                "AND e.timestamp > ? ORDER BY e.timestamp DESC, e.id DESC FETCH FIRST 4 ROWS ONLY"
            ),
            ["app", "u", "s1", "2026-01-02 03:04:05.678901"],
        ),
    ]


def test_db2_adk_binds_utc_times() -> None:
    """Session touches, event inserts and retention deletes bind naive-UTC Db2 timestamps."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            ("row_count", pa.table({"ROW_COUNT": [2]})), ("SELECT id, app_name, user_id, state", _DB2_SESSION_ROW)
        ),
    )
    store = _adk_store(connection)

    store.get_session("app", "u", "s1", renew_for=60)
    updated = store.append_event_and_update_state(
        _event_record(), "app", "u", "s1", {"a": 3}, app_state_delta={"g": 1, "flag": False, "cleared": None}
    )
    deleted = store.delete_expired_events(_EVENT_TIME, app_name="app")

    calls = normalized_calls(connection)
    assert deleted == 2
    assert updated["state"] == {"a": 1, "g": 1, "flag": False, "cleared": None}
    assert not [sql for sql, _ in calls if any(marker in sql.upper() for marker in _SERVER_CLOCK_MARKERS)]
    assert calls[0] == (
        "UPDATE adk_session SET update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?",
        [DB2_TIMESTAMP, "app", "u", "s1"],
    )
    assert calls[4] == (
        (
            "INSERT INTO adk_event ( id, app_name, user_id, session_id, invocation_id, timestamp, event_data ) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        ),
        ["e1", "app", "u", "s1", "i1", "2026-01-02 03:04:05.678901", '{"x":1}'],
    )
    assert calls[5] == (
        "SELECT state FROM adk_app_state WHERE app_name = ? FETCH FIRST 1 ROWS ONLY FOR UPDATE WITH RS",
        ["app"],
    )
    assert calls[6] == (
        (
            "INSERT INTO adk_app_state (app_name, state, update_time) "
            "VALUES (CAST(? AS VARCHAR(128)), CAST(? AS CLOB(1M)), CAST(? AS TIMESTAMP))"
        ),
        ["app", '{"g":1,"flag":false,"cleared":null}', DB2_TIMESTAMP],
    )
    assert calls[-1] == (
        "DELETE FROM adk_event WHERE timestamp < ? AND app_name = ?",
        ["2026-01-02 03:04:05.678901", "app"],
    )


@pytest.mark.parametrize("sqlstate", ["42S02", "42704"])
def test_db2_adk_missing_table_detection_by_native_error(monkeypatch: pytest.MonkeyPatch, sqlstate: str) -> None:
    """An undefined-object error (native -204) reads as an empty store, whatever SQLSTATE the CLI reports."""
    monkeypatch.setattr("sqlspec.adapters.arrow_odbc.driver.ArrowOdbcError", FakeOdbcError)
    error = FakeOdbcError(db2_error_message(sqlstate, -204, 'SQL0204N "DB2INST1.ADK_SESSION" is an undefined name.'))
    store = _adk_store(FakeArrowOdbcConnection(error=error))

    assert store.get_session("app", "u", "s1") is None
    assert store.list_sessions("app") == []
    assert store.get_events("app", "u", "s1") == []
    assert store.get_app_state("app") is None
    assert store.get_metadata("k") is None
    assert store.delete_idle_sessions(_EVENT_TIME) == 0


def test_db2_adk_other_errors_propagate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Errors other than an undefined object are raised."""
    monkeypatch.setattr("sqlspec.adapters.arrow_odbc.driver.ArrowOdbcError", FakeOdbcError)
    error = FakeOdbcError(
        db2_error_message("42501", -551, "SQL0551N The authorization ID does not have the privilege.")
    )
    store = _adk_store(FakeArrowOdbcConnection(error=error))

    with pytest.raises(Exception, match="SQL0551N"):
        store.get_session("app", "u", "s1")


def test_db2_adk_ddl_parses_with_db2_dialect() -> None:
    """Every ADK session-store DDL statement parses with the db2 dialect and declares NOT NULL keys."""
    store = _adk_store(FakeArrowOdbcConnection(), owner_id_column="tenant_id INTEGER")
    ddls = [
        store._sessions_table_ddl(),
        store._events_table_ddl(),
        store._app_states_table_ddl(),
        store._user_states_table_ddl(),
        store._metadata_table_ddl(),
    ]

    parsed = [sqlglot.parse_one(ddl, read="db2") for ddl in ddls]
    session_target = SchemaTarget.from_ddl("adk_session", ddls[0], dialect="db2")

    assert [statement.key for statement in parsed] == ["create"] * 5
    assert [column.name for column in session_target.create_table.columns] == [
        "id",
        "app_name",
        "user_id",
        "tenant_id",
        "state",
        "create_time",
        "update_time",
    ]
    assert all("NVARCHAR" not in ddl and "SYSUTCDATETIME" not in ddl for ddl in ddls)
    assert store._drop_tables_sql() == [
        "DROP TABLE adk_internal_metadata",
        "DROP TABLE adk_user_state",
        "DROP TABLE adk_app_state",
        "DROP TABLE adk_event",
        "DROP TABLE adk_session",
    ]


_DB2_MEMORY_ROW = pa.table({
    "ID": ["m1"],
    "SESSION_ID": ["s1"],
    "APP_NAME": ["app"],
    "USER_ID": ["u"],
    "SCOPE": ["user"],
    "EVENT_ID": ["e1"],
    "AUTHOR": ["a"],
    "TIMESTAMP": [_EVENT_TIME.replace(tzinfo=None)],
    "CONTENT_JSON": ['{"t": 1}'],
    "CONTENT_TEXT": ["hello"],
    "METADATA_JSON": pa.array([None], pa.string()),
    "INSERTED_AT": [_EVENT_TIME.replace(tzinfo=None)],
})


def _memory_store(connection: FakeArrowOdbcConnection, **adk_settings: Any) -> ArrowOdbcADKMemoryStore:
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"adk": adk_settings},
    )
    return ArrowOdbcADKMemoryStore(config)


def _memory_entry(entry_id: str, event_id: str) -> "Any":
    return {
        "id": entry_id,
        "session_id": "s1",
        "app_name": "app",
        "user_id": "u",
        "scope": "user",
        "event_id": event_id,
        "author": "a",
        "timestamp": _EVENT_TIME,
        "content_json": {"t": 1},
        "content_text": "hello",
        "metadata_json": None,
        "inserted_at": _EVENT_TIME,
        "embedding": None,
    }


def test_db2_adk_memory_create_tables_probes_catalog() -> None:
    """The memory table and its indexes are probed in SYSCAT and only missing objects are created."""

    def responder(sql: str, parameters: "list[str | None] | None") -> "pa.Table | None":
        if "SYSCAT.INDEXES" in sql and parameters == [None, "IDX_ADK_MEMORY_SESSION"]:
            return _ONE_ROW
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)

    _memory_store(connection).create_tables()

    calls = normalized_calls(connection)
    assert [parameters for sql, parameters in calls if "SYSCAT." in sql] == [
        [None, "ADK_MEMORY"],
        [None, "IDX_ADK_MEMORY_SCOPE"],
        [None, "IDX_ADK_MEMORY_SESSION"],
        [None, "IDX_ADK_MEMORY_INSERTED"],
    ]
    assert [sql.split(" (", 1)[0] for sql, _ in calls if sql.startswith("CREATE")] == [
        "CREATE TABLE adk_memory",
        "CREATE INDEX idx_adk_memory_scope ON adk_memory",
        "CREATE INDEX idx_adk_memory_inserted ON adk_memory",
    ]
    assert connection.commit_calls == 1


def test_db2_adk_memory_insert_skips_duplicates_with_fetch_first() -> None:
    """Entries whose event id already exists are skipped; the check reads one row with FETCH FIRST."""

    def responder(sql: str, parameters: "list[str | None] | None") -> "pa.Table | None":
        if "WHERE app_name = ? AND user_id = ? AND event_id = ?" in sql and parameters == ["app", "u", "e1"]:
            return pa.table({"ID": ["m0"]})
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)

    inserted = _memory_store(connection, owner_id_column="tenant_id INTEGER").insert_memory_entries(
        [_memory_entry("m1", "e1"), _memory_entry("m2", "e2")], owner_id=7
    )

    calls = normalized_calls(connection)
    assert inserted == 1
    assert [sql for sql, _ in calls] == [
        "SELECT id FROM adk_memory WHERE app_name = ? AND user_id = ? AND event_id = ? FETCH FIRST 1 ROWS ONLY",
        "SELECT id FROM adk_memory WHERE app_name = ? AND user_id = ? AND event_id = ? FETCH FIRST 1 ROWS ONLY",
        (
            "INSERT INTO adk_memory ( id, session_id, app_name, user_id, scope, event_id, author, timestamp, content_json, "
            "content_text, metadata_json, inserted_at, tenant_id ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
    ]
    assert calls[2][1] == [
        "m2",
        "s1",
        "app",
        "u",
        "user",
        "e2",
        "a",
        "2026-01-02 03:04:05.678901",
        '{"t":1}',
        "hello",
        None,
        "2026-01-02 03:04:05.678901",
        "7",
    ]


def test_db2_adk_memory_search_and_delete() -> None:
    """Search reads uppercase Db2 result keys into memory records; deletes count then remove by session."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            ("row_count", pa.table({"ROW_COUNT": [1]})), ("content_text LIKE ?", _DB2_MEMORY_ROW)
        ),
    )
    store = _memory_store(connection)

    found = store.search_entries("hello", "app", "u", limit=3)
    deleted = store.delete_entries_by_session("s1", "app", "user")

    assert [(entry["id"], entry["content_json"], entry["timestamp"]) for entry in found] == [
        ("m1", {"t": 1}, _EVENT_TIME)
    ]
    assert deleted == 1
    calls = normalized_calls(connection)
    assert calls[0] == (
        (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, content_json, content_text, "
            "metadata_json, inserted_at FROM adk_memory WHERE app_name = ? AND ((scope = 'user' AND user_id = ?) "
            "OR scope = 'app') AND content_text LIKE ? ORDER BY timestamp DESC FETCH FIRST 3 ROWS ONLY"
        ),
        ["app", "u", "%hello%"],
    )
    assert calls[1:] == [
        (
            "SELECT COUNT(*) AS row_count FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?",
            ["s1", "app", "user"],
        ),
        ("DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?", ["s1", "app", "user"]),
    ]


def test_db2_adk_memory_cutoff_is_utc() -> None:
    """The retention cutoff is bound as naive-UTC Db2 timestamp text."""
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT, responder=ScriptedResponder(("row_count", pa.table({"ROW_COUNT": [0]})))
    )

    _memory_store(connection).delete_entries_older_than(30, app_name="app")

    calls = normalized_calls(connection)
    cutoff = calls[0][1][0] if calls[0][1] else None
    expected = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=30)
    assert calls[0][0] == "SELECT COUNT(*) AS row_count FROM adk_memory WHERE inserted_at < ? AND app_name = ?"
    assert cutoff == DB2_TIMESTAMP
    assert abs(datetime.fromisoformat(str(cutoff)) - expected) < timedelta(minutes=1)
    assert calls[1] == ("DELETE FROM adk_memory WHERE inserted_at < ? AND app_name = ?", [cutoff, "app"])


def test_db2_adk_memory_ddl_parses_with_db2_dialect() -> None:
    """The Db2 memory table DDL parses with the db2 dialect and has no SQL Server types."""
    store = _memory_store(FakeArrowOdbcConnection(), owner_id_column="tenant_id INTEGER")
    ddl = store._memory_table_ddl()

    target = SchemaTarget.from_ddl("adk_memory", ddl, dialect="db2")

    assert sqlglot.parse_one(ddl, read="db2").key == "create"
    assert [column.name for column in target.create_table.columns] == [
        "id",
        "session_id",
        "app_name",
        "user_id",
        "scope",
        "event_id",
        "author",
        "timestamp",
        "content_json",
        "content_text",
        "metadata_json",
        "inserted_at",
        "tenant_id",
    ]
    assert "NVARCHAR" not in ddl and "DATETIME2" not in ddl
    assert store._drop_memory_table_sql() == ["DROP TABLE adk_memory"]


def test_arrow_odbc_db2_store_targets_session_then_chunks() -> None:
    """Db2 ArrowOdbcStore returns session and chunk SchemaTargets in FK order and companion index."""
    store = _session_store(FakeArrowOdbcConnection())

    targets = store.get_schema_targets()
    indexes = store.get_companion_indexes()

    assert [target.table_name for target in targets] == ["SESS", "SESS_CHUNKS"]
    assert [target.schema for target in targets] == [None, None]
    assert targets[0].constraint_columns == frozenset({"session_id"})
    assert targets[1].constraint_columns == frozenset({"session_id", "chunk_index"})
    assert len(indexes) == 1
    assert indexes[0].name == "IX_SESS_EXP"
    assert indexes[0].table == "SESS"
    assert indexes[0].schema is None
    assert indexes[0].ddl == "CREATE INDEX IX_SESS_EXP ON sess(expires_at)"


@pytest.mark.parametrize(
    ("session_table", "expected_chunk_table", "expected_schema", "expected_table", "expected_chunk_catalog"),
    [
        ("sess", "sess_chunks", None, "SESS", "SESS_CHUNKS"),
        ("custom.sess", "custom.sess_chunks", "CUSTOM", "SESS", "SESS_CHUNKS"),
        ('"App"."MixedSess"', '"App"."MixedSess_chunks"', "App", "MixedSess", "MixedSess_chunks"),
    ],
)
def test_arrow_odbc_db2_qualified_session_table_and_chunk_names(
    session_table: str,
    expected_chunk_table: str,
    expected_schema: str | None,
    expected_table: str,
    expected_chunk_catalog: str,
) -> None:
    """Db2 ArrowOdbcStore accepts validated qualified names and builds safe chunk names and SchemaTargets."""
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(FakeArrowOdbcConnection()),
        extension_config={"litestar": {"session_table": session_table}},
    )
    store = ArrowOdbcStore(config)

    assert store._chunk_table_name == expected_chunk_table
    targets = store.get_schema_targets()
    indexes = store.get_companion_indexes()
    assert [(target.schema, target.table_name) for target in targets] == [
        (expected_schema, expected_table),
        (expected_schema, expected_chunk_catalog),
    ]
    assert f"CREATE TABLE {expected_chunk_table}" in store._table_ddl()
    assert indexes[0].schema == expected_schema
    assert indexes[0].table == expected_table


def _db2_tables_arrow(tables: list[tuple[str, str]]) -> pa.Table:
    return pa.table({
        "SCHEMA_NAME": pa.array([schema for schema, _ in tables], pa.string()),
        "TABLE_NAME": pa.array([table for _, table in tables], pa.string()),
        "TABLE_TYPE": pa.array(["BASE TABLE"] * len(tables), pa.string()),
        "DEPENDENCY_LEVEL": pa.array([0] * len(tables), pa.int64()),
        "LEVEL": pa.array([0] * len(tables), pa.int64()),
    })


def _db2_columns_arrow(schema: str, table: str, specs: list[tuple[str, str, bool]]) -> pa.Table:
    return pa.table({
        "SCHEMA_NAME": pa.array([schema] * len(specs), pa.string()),
        "TABLE_NAME": pa.array([table] * len(specs), pa.string()),
        "COLUMN_NAME": pa.array([col for col, _, _ in specs], pa.string()),
        "DATA_TYPE": pa.array([dtype for _, dtype, _ in specs], pa.string()),
        "IS_NULLABLE": pa.array([1 if nullable else 0 for _, _, nullable in specs], pa.int64()),
        "ORDINAL_POSITION": pa.array(list(range(1, len(specs) + 1)), pa.int64()),
    })


def _db2_indexes_arrow(schema: str, table: str, index_names: list[str]) -> pa.Table:
    return pa.table({
        "SCHEMA_NAME": pa.array([schema] * len(index_names), pa.string()),
        "TABLE_NAME": pa.array([table] * len(index_names), pa.string()),
        "INDEX_NAME": pa.array(index_names, pa.string()),
        "COLUMN_NAME": pa.array(["COL"] * len(index_names), pa.string()),
        "COLUMN_POSITION": pa.array([1] * len(index_names), pa.int64()),
        "IS_UNIQUE": pa.array([0] * len(index_names), pa.int64()),
        "IS_PRIMARY": pa.array([0] * len(index_names), pa.int64()),
    })


def test_arrow_odbc_reconcile_guard_accepts_db2_and_refuses_unsupported_dialect() -> None:
    """validate_builtin_reconcile_adapter accepts Arrow ODBC on db2 and refuses unsupported dialects."""
    db2_config = _db2_config(FakeArrowOdbcConnection(result=EMPTY_RESULT))
    assert validate_builtin_reconcile_adapter(db2_config) == "arrow_odbc"

    unsupported = ArrowOdbcConfig(
        connection_config={"connection_string": "Driver=x"}, statement_config=StatementConfig(dialect="postgres")
    )
    with pytest.raises(MigrationError, match='migration_mode="versioned"'):
        validate_builtin_reconcile_adapter(unsupported)


def test_arrow_odbc_db2_litestar_reconcile_restores_missing_chunk_table_and_index() -> None:
    """Litestar reconciler on Db2 Arrow ODBC restores missing sess_chunks and IX_SESS_EXP without committing."""
    sess_columns = _db2_columns_arrow(
        "DB2INST1",
        "SESS",
        [
            ("SESSION_ID", "VARCHAR", False),
            ("DATA", "VARCHAR", True),
            ("EXPIRES_AT", "TIMESTAMP", True),
            ("CREATED_AT", "TIMESTAMP", False),
            ("UPDATED_AT", "TIMESTAMP", False),
        ],
    )

    def responder(sql: str, parameters: list[str | None] | None) -> pa.Table | None:
        if "WITH dependency_tree" in sql:
            return _db2_tables_arrow([("DB2INST1", "SESS")])
        if "FROM SYSCAT.COLUMNS" in sql and parameters is not None and "SESS" in parameters:
            return sess_columns
        return EMPTY_RESULT

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"litestar": {"session_table": "sess", "migration_mode": "reconcile"}},
    )
    with config.provide_session() as driver:
        litestar_reconcile(MigrationContext(config=config, driver=driver, dialect="db2"))

    ddl_calls = [sql for sql, _ in normalized_calls(connection) if sql.startswith("CREATE")]
    assert any(sql.startswith("CREATE TABLE sess_chunks (") for sql in ddl_calls)
    assert "CREATE INDEX IX_SESS_EXP ON sess(expires_at)" in ddl_calls
    assert not any(sql.startswith("CREATE TABLE sess (") for sql in ddl_calls)
    assert connection.commit_calls == 0


def test_arrow_odbc_db2_event_store_reconcile_targets_and_repairs_index() -> None:
    """Db2 ArrowOdbcEventQueueStore folds SchemaTarget names and repairs only missing queue indexes."""
    unqualified_targets = _event_store("App_Events").get_schema_targets()
    qualified_targets = _event_store("queue.app_events").get_schema_targets()
    assert [(t.schema, t.table_name) for t in unqualified_targets] == [(None, "APP_EVENTS")]
    assert [(t.schema, t.table_name) for t in qualified_targets] == [("QUEUE", "APP_EVENTS")]

    event_columns = _db2_columns_arrow(
        "DB2INST1",
        "APP_EVENTS",
        [
            ("EVENT_ID", "VARCHAR", False),
            ("CHANNEL", "VARCHAR", False),
            ("PAYLOAD_JSON", "CLOB", False),
            ("METADATA_JSON", "CLOB", True),
            ("STATUS", "VARCHAR", False),
            ("AVAILABLE_AT", "TIMESTAMP", False),
            ("LEASE_EXPIRES_AT", "TIMESTAMP", True),
            ("ATTEMPTS", "INTEGER", False),
            ("CREATED_AT", "TIMESTAMP", False),
            ("ACKNOWLEDGED_AT", "TIMESTAMP", True),
        ],
    )
    present_indexes: list[str] = []

    def responder(sql: str, parameters: list[str | None] | None) -> pa.Table | None:
        if "WITH dependency_tree" in sql:
            return _db2_tables_arrow([("DB2INST1", "APP_EVENTS")])
        if "FROM SYSCAT.COLUMNS" in sql and parameters is not None and "APP_EVENTS" in parameters:
            return event_columns
        if "FROM SYSCAT.INDEXES" in sql and parameters is not None and "APP_EVENTS" in parameters:
            return _db2_indexes_arrow("DB2INST1", "APP_EVENTS", present_indexes)
        return EMPTY_RESULT

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)
    config = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"events": {"queue_table": "app_events", "migration_mode": "reconcile"}},
    )
    with config.provide_session() as driver:
        events_reconcile(MigrationContext(config=config, driver=driver, dialect="db2"))

    ddl_calls = [sql for sql, _ in normalized_calls(connection) if sql.startswith("CREATE")]
    assert ddl_calls == ["CREATE INDEX idx_app_events_channel_status ON app_events(channel, status, available_at)"]
    assert connection.commit_calls == 0

    connection.calls.clear()
    present_indexes.append("IDX_APP_EVENTS_CHANNEL_STATUS")
    with config.provide_session() as driver:
        events_reconcile(MigrationContext(config=config, driver=driver, dialect="db2"))

    assert [sql for sql, _ in normalized_calls(connection) if sql.startswith("CREATE")] == []
    assert connection.commit_calls == 0


def test_arrow_odbc_db2_adk_reconcile_creates_tables_and_repairs_missing_indexes() -> None:
    """Db2 Arrow ODBC ADK session and memory stores build catalog-folded SchemaTargets and reconcile companion indexes."""
    qualified_store = _adk_store(
        FakeArrowOdbcConnection(result=EMPTY_RESULT), session_table="app.adk_session", events_table="app.adk_event"
    )
    qualified_targets = qualified_store.get_schema_targets_sync(None)
    assert [(target.schema, target.table_name) for target in qualified_targets[:2]] == [
        ("APP", "ADK_SESSION"),
        ("APP", "ADK_EVENT"),
    ]
    assert isinstance(qualified_store._sql, _Db2AdkSql)
    qualified_companions = qualified_store._sql.companion_indexes(qualified_store._index_specs())
    assert qualified_companions[0].schema == "APP"
    assert qualified_companions[0].table == "ADK_SESSION"
    assert qualified_companions[0].name == "IDX_ADK_SESSION_APP_USER"
    assert (
        qualified_companions[0].ddl
        == "CREATE INDEX app.idx_adk_session_app_user ON app.adk_session (app_name, user_id)"
    )

    disabled_memory = _memory_store(FakeArrowOdbcConnection(result=EMPTY_RESULT), enable_memory=False)
    assert disabled_memory.get_schema_targets_sync(None) == []

    empty_conn = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    reconcile_cfg = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(empty_conn),
        extension_config={"adk": {"enable_memory": True, "migration_mode": "reconcile"}},
    )
    with reconcile_cfg.provide_session() as driver:
        adk_reconcile(MigrationContext(config=reconcile_cfg, driver=driver, dialect="db2"))

    created_initial = [sql.split(" (", 1)[0] for sql, _ in normalized_calls(empty_conn) if sql.startswith("CREATE")]
    assert created_initial[:6] == [
        "CREATE TABLE adk_session",
        "CREATE TABLE adk_event",
        "CREATE TABLE adk_app_state",
        "CREATE TABLE adk_user_state",
        "CREATE TABLE adk_internal_metadata",
        "CREATE TABLE adk_memory",
    ]
    assert len(created_initial) == 6 + 7 + 3
    assert empty_conn.commit_calls == 0

    existing_indexes = {
        "ADK_SESSION": ["IDX_ADK_SESSION_APP_USER"],
        "ADK_EVENT": [
            "IDX_ADK_EVENT_SCOPE",
            "IDX_ADK_EVENT_SESSION",
            "IDX_ADK_EVENT_INVOCATION",
            "IDX_ADK_EVENT_TIMESTAMP",
            "IDX_ADK_EVENT_APP_TIMESTAMP",
        ],
        "ADK_MEMORY": ["IDX_ADK_MEMORY_SESSION", "IDX_ADK_MEMORY_INSERTED"],
    }
    session_store = ArrowOdbcADKStore(reconcile_cfg)
    memory_store = ArrowOdbcADKMemoryStore(reconcile_cfg)

    def index_responder(sql: str, parameters: list[str | None] | None) -> pa.Table | None:
        if "FROM SYSCAT.INDEXES" in sql and parameters:
            for table_name, names in existing_indexes.items():
                if table_name in parameters:
                    return _db2_indexes_arrow("DB2INST1", table_name, names)
        return EMPTY_RESULT

    repair_conn = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=index_responder)
    repair_cfg = ArrowOdbcConfig(
        connection_config={"connection_string": DB2_CONNECTION_STRING},
        connection_instance=as_connection(repair_conn),
        extension_config={"adk": {"enable_memory": True, "migration_mode": "reconcile"}},
    )
    with repair_cfg.provide_session() as driver:
        session_store.reconcile_companion_objects_sync(driver)
        memory_store.reconcile_companion_objects_sync(driver)

    repaired = [sql for sql, _ in normalized_calls(repair_conn) if sql.startswith("CREATE")]
    assert repaired == [
        "CREATE INDEX idx_adk_session_update_time ON adk_session (update_time)",
        "CREATE INDEX idx_adk_memory_scope ON adk_memory (app_name, user_id, scope, timestamp)",
    ]
    assert not [sql for sql, _ in normalized_calls(repair_conn) if "SELECT 1 FROM SYSCAT.INDEXES" in sql]
    assert repair_conn.commit_calls == 0
