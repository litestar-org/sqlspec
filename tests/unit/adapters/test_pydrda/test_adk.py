"""Unit tests for pydrda sync and async ADK session stores and package exports."""

import ast
import datetime as dt
import pathlib
from typing import Any

import pytest

import sqlspec.adapters.pydrda.adk as adk_pkg
import sqlspec.adapters.pydrda.adk.store as adk_store_mod
from sqlspec.adapters.pydrda.adk import (
    PydrdaAsyncADKMemoryStore,
    PydrdaAsyncADKStore,
    PydrdaSyncADKMemoryStore,
    PydrdaSyncADKStore,
)
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL
from sqlspec.exceptions import SerializationConflictError, SQLSpecError, UniqueViolationError
from sqlspec.extensions.adk import StoredEvent, resolve_adk_memory_store_class, resolve_adk_store_class
from tests.unit.adapters.test_pydrda._fakes import FakeDrdaAioModule, FakeDrdaModule, db2_description, pydrda_error
from tests.unit.adapters.test_pydrda.conftest import PydrdaDriverMode

SESSION_COLUMNS = ("id", "app_name", "user_id", "state", "create_time", "update_time")
EVENT_COLUMNS = ("id", "app_name", "user_id", "session_id", "invocation_id", "timestamp", "event_data")
UNDEFINED_NAME_TEXT = '"DB2INST1.ADK_SESSION" is an undefined name.'
EXPECTED_EXPORTS = (
    "PydrdaAsyncADKMemoryStore",
    "PydrdaAsyncADKStore",
    "PydrdaSyncADKMemoryStore",
    "PydrdaSyncADKStore",
)


class _FakeSyncDataDictionary:
    """Minimal sync data dictionary stub for companion index reconciliation tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str]] = []

    def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        del driver
        self.calls.append((schema, table))
        return list(self._rows)


class _FakeAsyncDataDictionary:
    """Minimal async data dictionary stub for companion index reconciliation tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str]] = []

    async def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        del driver
        self.calls.append((schema, table))
        return list(self._rows)


class _FakeSyncReconcileDriver:
    """Minimal sync driver stub capturing companion index DDL without committing."""

    def __init__(self, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _FakeSyncDataDictionary(existing_indexes or [])
        self.executed: list[str] = []
        self.commit_calls = 0

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def commit(self) -> None:
        self.commit_calls += 1


class _FakeAsyncReconcileDriver:
    """Minimal async driver stub capturing companion index DDL without committing."""

    def __init__(self, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _FakeAsyncDataDictionary(existing_indexes or [])
        self.executed: list[str] = []
        self.commit_calls = 0

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)

    async def commit(self) -> None:
        self.commit_calls += 1


def _build_store(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    *cursors: Any,
    adk: dict[str, Any] | None = None,
    read_cursors: tuple[Any, ...] | None = None,
    extra_connections: list[Any] | None = None,
) -> tuple[PydrdaSyncADKStore | PydrdaAsyncADKStore, Any, Any | None]:
    drda_mod, aio_mod = fake_drda
    primary_conn = pydrda_mode.make_connection(cursors=list(cursors))
    read_conn = pydrda_mode.make_connection(cursors=list(read_cursors)) if read_cursors is not None else None
    scripted_conns: list[Any] = [primary_conn]
    if extra_connections:
        scripted_conns.extend(extra_connections)
    if read_conn is not None:
        scripted_conns.append(read_conn)
    if pydrda_mode.is_async:
        aio_mod._scripted.extend(scripted_conns)
        primary_cfg = PydrdaAsyncConfig(connection_config={"host": "localhost", "database": "TESTDB"})
        primary_cfg.extension_config["adk"] = dict(adk or {})
        read_cfg = (
            PydrdaAsyncConfig(connection_config={"host": "replica.local", "database": "TESTDB"})
            if read_conn is not None
            else None
        )
        if read_cfg is not None:
            read_cfg.extension_config["adk"] = dict(adk or {})
        store: PydrdaSyncADKStore | PydrdaAsyncADKStore = PydrdaAsyncADKStore(primary_cfg, read_config=read_cfg)
    else:
        drda_mod._scripted.extend(scripted_conns)
        primary_cfg_sync = PydrdaSyncConfig(connection_config={"host": "localhost", "database": "TESTDB"})
        primary_cfg_sync.extension_config["adk"] = dict(adk or {})
        read_cfg_sync = (
            PydrdaSyncConfig(connection_config={"host": "replica.local", "database": "TESTDB"})
            if read_conn is not None
            else None
        )
        if read_cfg_sync is not None:
            read_cfg_sync.extension_config["adk"] = dict(adk or {})
        store = PydrdaSyncADKStore(primary_cfg_sync, read_config=read_cfg_sync)
    return store, primary_conn, read_conn


def _session_cursor(
    pydrda_mode: PydrdaDriverMode,
    *,
    session_id: str = "s1",
    app_name: str = "app",
    user_id: str = "u1",
    state_json: str = '{"step": 1}',
) -> Any:
    stored = dt.datetime(2026, 9, 24, 12, 0, 0)
    return pydrda_mode.make_cursor(
        rows=[(session_id, app_name, user_id, state_json, stored, stored)],
        description=db2_description(*SESSION_COLUMNS),
    )


def _sample_event(
    *,
    event_id: str = "e1",
    app_name: str = "app",
    user_id: str = "u1",
    session_id: str = "s1",
    invocation_id: str = "i1",
    timestamp: dt.datetime | None = None,
) -> StoredEvent:
    return StoredEvent(
        id=event_id,
        app_name=app_name,
        user_id=user_id,
        session_id=session_id,
        invocation_id=invocation_id,
        timestamp=timestamp or dt.datetime(2026, 9, 24, 12, 0, 0, tzinfo=dt.UTC),
        event_data={"text": "hello"},
    )


def _utc_naive_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def _assert_naive_utc_near(value: Any, expected: dt.datetime) -> None:
    assert isinstance(value, dt.datetime)
    assert value.tzinfo is None
    assert abs((value - expected).total_seconds()) < 2


def test_adk_package_exports_and_module_contracts() -> None:
    """Verify __all__ exports, class attributes, slots, and zero db2 imports."""
    assert adk_pkg.__all__ == EXPECTED_EXPORTS
    assert adk_store_mod.__all__ == EXPECTED_EXPORTS
    assert PydrdaSyncADKStore.adapter_name == "pydrda"
    assert PydrdaAsyncADKStore.adapter_name == "pydrda"
    assert PydrdaSyncADKStore.connector_name == "pydrda"
    assert PydrdaAsyncADKStore.connector_name == "pydrda"
    assert PydrdaSyncADKStore.__slots__ == ()
    assert PydrdaAsyncADKStore.__slots__ == ()
    assert PydrdaSyncADKStore._max_table_name_parts == 2
    assert PydrdaAsyncADKStore._max_table_name_parts == 2


@pytest.mark.parametrize(
    "relative_path", ["sqlspec/adapters/pydrda/adk/__init__.py", "sqlspec/adapters/pydrda/adk/store.py"]
)
def test_adk_modules_have_no_db2_imports(relative_path: str) -> None:
    """Ensure pydrda ADK modules never import from sqlspec.adapters.db2."""
    tree = ast.parse(pathlib.Path(relative_path).read_text(encoding="utf-8"))
    imported_modules = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    assert not any(mod.startswith("sqlspec.adapters.db2") for mod in imported_modules)


@pytest.mark.parametrize(
    ("config_cls", "expected_session_store", "expected_memory_store"),
    [
        (PydrdaSyncConfig, PydrdaSyncADKStore, PydrdaSyncADKMemoryStore),
        (PydrdaAsyncConfig, PydrdaAsyncADKStore, PydrdaAsyncADKMemoryStore),
    ],
    ids=["sync", "async"],
)
def test_store_class_resolution(
    config_cls: type[PydrdaSyncConfig] | type[PydrdaAsyncConfig],
    expected_session_store: type[Any],
    expected_memory_store: type[Any],
) -> None:
    """resolve_adk_store_class and resolve_adk_memory_store_class resolve all four pydrda store classes."""
    cfg = config_cls(connection_config={"host": "localhost", "database": "TESTDB"})

    assert resolve_adk_store_class(cfg, "ADKStore") is expected_session_store
    assert resolve_adk_memory_store_class(cfg) is expected_memory_store


def test_create_session_binds_utc_times(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Session creation binds naive-UTC create and update times without server clock SQL."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(),
        _session_cursor(pydrda_mode),
        pydrda_mode.make_cursor(rows=[], description=db2_description("state")),
        pydrda_mode.make_cursor(rows=[], description=db2_description("state")),
    )

    session = pydrda_mode.run(store.create_session("s1", "app", "u1", {"step": 1}))

    insert_sql, insert_params = conn.executed[0]
    assert all("CURRENT TIMESTAMP" not in sql.upper() for sql, _ in conn.executed)
    assert insert_sql.split()[:3] == ["INSERT", "INTO", "adk_session"]
    assert insert_params[:4] == ("s1", "app", "u1", '{"step":1}')
    _assert_naive_utc_near(insert_params[4], _utc_naive_now())
    assert insert_params[5] == insert_params[4]
    assert session["create_time"] == dt.datetime(2026, 9, 24, 12, 0, 0, tzinfo=dt.UTC)
    assert session["state"] == {"step": 1}
    assert conn.commits == 1


def test_create_session_with_scoped_deltas_and_retry(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """create_session rolls back attempt 1 on SerializationConflictError, retries, merges deltas, and commits."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(),
        _session_cursor(pydrda_mode, state_json='{"step": 1}'),
        pydrda_mode.make_cursor(error=SerializationConflictError("lock conflict")),
        pydrda_mode.make_cursor(),
        _session_cursor(pydrda_mode, state_json='{"step": 1}'),
        pydrda_mode.make_cursor(rows=[('{"app:existing_app": true}',)], description=db2_description("state")),
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(rows=[], description=db2_description("state")),
        pydrda_mode.make_cursor(),
    )

    session = pydrda_mode.run(
        store.create_session(
            "s1", "app", "u1", {"step": 1}, app_state_delta={"app:theme": "dark"}, user_state_delta={"user:lang": "en"}
        )
    )

    assert conn.rollbacks >= 1
    assert conn.commits == 1
    assert len(conn.executed) == 9
    assert session["state"] == {"step": 1, "app:existing_app": True, "app:theme": "dark", "user:lang": "en"}
    assert "FOR UPDATE WITH RS" in conn.executed[5][0]
    assert "UPDATE adk_app_state" in conn.executed[6][0]
    assert "FOR UPDATE WITH RS" in conn.executed[7][0]
    assert "INSERT INTO adk_user_state" in conn.executed[8][0]


def test_create_session_unique_violation_before_scoped_phase_does_not_retry(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """UniqueViolationError on session INSERT is never retried even when state deltas are provided."""
    store, conn, _ = _build_store(
        pydrda_mode, fake_drda, pydrda_mode.make_cursor(error=pydrda_error(-803, "23505", "duplicate session"))
    )

    with pytest.raises(UniqueViolationError):
        pydrda_mode.run(store.create_session("s1", "app", "u1", {"step": 1}, app_state_delta={"k": "v"}))

    assert len(conn.executed) == 1
    assert conn.rollbacks >= 1
    assert conn.commits == 0


def test_get_session_renewal_binds_utc_time(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Renewing a session on read binds naive-UTC update_time and commits."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda, pydrda_mode.make_cursor(), _session_cursor(pydrda_mode))

    session = pydrda_mode.run(store.get_session("app", "u1", "s1", renew_for=60))

    touch_sql, touch_params = conn.executed[0]
    assert touch_sql.split()[:2] == ["UPDATE", "adk_session"]
    _assert_naive_utc_near(touch_params[0], _utc_naive_now())
    assert touch_params[1:] == ("app", "u1", "s1")
    assert session is not None
    assert session["id"] == "s1"
    assert conn.commits >= 1


def test_update_session_state_and_list_sessions(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """update_session_state commits updated JSON and list_sessions handles limit=0 and rows."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda, pydrda_mode.make_cursor(), _session_cursor(pydrda_mode))

    pydrda_mode.run(store.update_session_state("app", "u1", "s1", {"step": 2}))
    assert pydrda_mode.run(store.list_sessions("app", limit=0)) == []
    listed = pydrda_mode.run(store.list_sessions("app", user_id="u1", limit=5, offset=0))

    assert conn.commits >= 1
    assert conn.executed[0][1][0] == '{"step":2}'
    assert len(listed) == 1
    assert listed[0]["id"] == "s1"


def test_delete_session_transactional_commit_and_rollback(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """delete_session commits both deletes together and rolls back on partial failure."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda, pydrda_mode.make_cursor(), pydrda_mode.make_cursor())

    pydrda_mode.run(store.delete_session("app", "u1", "s1"))

    assert len(conn.executed) == 2
    assert conn.executed[0][0] == "DELETE FROM adk_event WHERE app_name = ? AND user_id = ? AND session_id = ?"
    assert conn.executed[1][0] == "DELETE FROM adk_session WHERE app_name = ? AND user_id = ? AND id = ?"
    assert conn.commits == 1

    failing_store, failing_conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(error=pydrda_error(-911, "40001", "lock timeout")),
    )

    with pytest.raises(SQLSpecError):
        pydrda_mode.run(failing_store.delete_session("app", "u1", "s1"))

    assert failing_conn.commits == 0
    assert failing_conn.rollbacks >= 1


@pytest.mark.parametrize("session_exists", [False, True], ids=["missing-session", "present-session"])
def test_append_event_ownership_check(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], session_exists: bool
) -> None:
    """append_event rolls back and raises ValueError when absent, or inserts and commits when present."""
    ownership_rows = [(1,)] if session_exists else []
    cursors = [pydrda_mode.make_cursor(rows=ownership_rows, description=db2_description("1"))]
    if session_exists:
        cursors.append(pydrda_mode.make_cursor())
    store, conn, _ = _build_store(pydrda_mode, fake_drda, *cursors)
    event = _sample_event()

    if not session_exists:
        with pytest.raises(ValueError, match="Session s1 not found"):
            pydrda_mode.run(store.append_event(event))
        assert conn.rollbacks >= 1
        assert conn.commits == 0
        assert len(conn.executed) == 1
        return

    pydrda_mode.run(store.append_event(event))
    assert conn.commits >= 1
    assert len(conn.executed) == 2
    assert "INSERT INTO adk_event" in conn.executed[1][0]


@pytest.mark.parametrize(
    ("event_app", "event_user", "event_session"),
    [("other-app", "u1", "s1"), ("app", "other-user", "s1"), ("app", "u1", "other-session")],
    ids=["app-mismatch", "user-mismatch", "session-mismatch"],
)
def test_append_event_and_update_state_scope_mismatch(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    event_app: str,
    event_user: str,
    event_session: str,
) -> None:
    """append_event_and_update_state validates event scope before opening any session."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda)
    event = _sample_event(app_name=event_app, user_id=event_user, session_id=event_session)

    with pytest.raises(ValueError, match="does not match"):
        pydrda_mode.run(store.append_event_and_update_state(event, "app", "u1", "s1", {"step": 2}))

    assert conn.executed == []
    assert conn.commits == 0
    assert conn.rollbacks == 0


def test_append_event_and_update_state_retry_and_missing_session(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """append_event_and_update_state retries conflicts during delta merge and raises ValueError if session vanished."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(),
        _session_cursor(pydrda_mode, state_json='{"step": 2}'),
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(error=SerializationConflictError("retry me")),
        pydrda_mode.make_cursor(),
        _session_cursor(pydrda_mode, state_json='{"step": 2}'),
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(rows=[], description=db2_description("state")),
        pydrda_mode.make_cursor(),
    )

    updated = pydrda_mode.run(
        store.append_event_and_update_state(
            _sample_event(), "app", "u1", "s1", {"step": 2}, app_state_delta={"app:flag": True}
        )
    )

    assert conn.rollbacks >= 1
    assert conn.commits == 1
    assert len(conn.executed) == 9
    assert updated["state"] == {"step": 2, "app:flag": True}

    missing_store, missing_conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(rows=[], description=db2_description(*SESSION_COLUMNS)),
    )
    with pytest.raises(ValueError, match="Session s1 not found"):
        pydrda_mode.run(missing_store.append_event_and_update_state(_sample_event(), "app", "u1", "s1", {"step": 3}))
    assert missing_conn.rollbacks >= 1
    assert missing_conn.commits == 0


def test_get_events_ordering_and_bounds(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """get_events reverses descending bounded rows, binds naive-UTC cutoff, and returns [] for limit=0."""
    t1 = dt.datetime(2026, 9, 24, 12, 1, 0)
    t2 = dt.datetime(2026, 9, 24, 12, 2, 0)
    cursor = pydrda_mode.make_cursor(
        rows=[("e2", "app", "u1", "s1", "i2", t2, '{"seq": 2}'), ("e1", "app", "u1", "s1", "i1", t1, '{"seq": 1}')],
        description=db2_description(*EVENT_COLUMNS),
    )
    store, conn, _ = _build_store(pydrda_mode, fake_drda, cursor)
    cutoff = dt.datetime(2026, 9, 24, 14, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=2)))

    assert pydrda_mode.run(store.get_events("app", "u1", "s1", limit=0)) == []
    assert conn.executed == []

    events = pydrda_mode.run(store.get_events("app", "u1", "s1", after_timestamp=cutoff, limit=2))

    assert [event["id"] for event in events] == ["e1", "e2"]
    assert events[0]["timestamp"] == dt.datetime(2026, 9, 24, 12, 1, 0, tzinfo=dt.UTC)
    sql, params = conn.executed[0]
    assert "ORDER BY e.timestamp DESC, e.id DESC FETCH FIRST 2 ROWS ONLY" in sql
    assert params == ("app", "u1", "s1", dt.datetime(2026, 9, 24, 12, 0, 0))


@pytest.mark.parametrize("bad_limit", [-1, True, False], ids=["negative", "true-bool", "false-bool"])
def test_get_events_rejects_invalid_limit(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], bad_limit: Any
) -> None:
    """get_events raises ValueError for negative or boolean limits."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda)

    with pytest.raises(ValueError, match="limit must be non-negative"):
        pydrda_mode.run(store.get_events("app", "u1", "s1", limit=bad_limit))

    assert conn.executed == []


@pytest.mark.parametrize(
    ("method", "table_attr", "column"),
    [
        ("delete_expired_events", "events_table", "timestamp"),
        ("delete_idle_sessions", "session_table", "update_time"),
        ("delete_idle_user_states", "user_state_table", "update_time"),
    ],
)
def test_retention_deletes_with_negative_one_rowcount(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    method: str,
    table_attr: str,
    column: str,
) -> None:
    """Retention deletes bind naive-UTC cutoff, run COUNT + DELETE in a transaction, and fall back when rowcount=-1."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(rows=[(4,)], description=db2_description("row_count")),
        pydrda_mode.make_cursor(rowcount=-1),
    )
    cutoff = dt.datetime(2026, 9, 24, 14, tzinfo=dt.timezone(dt.timedelta(hours=2)))

    deleted = pydrda_mode.run(getattr(store, method)(cutoff, app_name="app"))

    assert deleted == 4
    assert conn.commits == 1
    [(count_sql, count_params), (delete_sql, delete_params)] = conn.executed
    table = getattr(store, table_attr)
    assert count_sql == f"SELECT COUNT(*) AS row_count FROM {table} WHERE {column} < ? AND app_name = ?"
    assert delete_sql == f"DELETE FROM {table} WHERE {column} < ? AND app_name = ?"
    assert count_params == (dt.datetime(2026, 9, 24, 12), "app")
    assert delete_params == (dt.datetime(2026, 9, 24, 12), "app")


def test_retention_delete_prefers_non_negative_rowcount(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """When DELETE returns a non-negative rowcount, _delete_counted reports it instead of the COUNT probe."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(rows=[(4,)], description=db2_description("row_count")),
        pydrda_mode.make_cursor(rowcount=2),
    )

    deleted = pydrda_mode.run(store.delete_expired_events(dt.datetime(2026, 9, 24, tzinfo=dt.UTC)))

    assert deleted == 2
    assert conn.commits == 1


@pytest.mark.parametrize(
    "method", ["delete_expired_events", "delete_idle_sessions", "delete_idle_user_states"], ids=str
)
def test_retention_deletes_on_missing_table_return_zero(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], method: str
) -> None:
    """Retention deletes return 0 when SQLSTATE 42704 indicates the table does not exist."""
    store, conn, _ = _build_store(
        pydrda_mode, fake_drda, pydrda_mode.make_cursor(error=pydrda_error(-204, "42704", UNDEFINED_NAME_TEXT))
    )

    assert pydrda_mode.run(getattr(store, method)(dt.datetime(2026, 9, 24, tzinfo=dt.UTC))) == 0
    assert conn.rollbacks >= 1
    assert conn.commits == 0


def test_scoped_state_and_metadata_reads_and_upserts(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """App state, user state, and metadata reads and upserts execute expected Db2 statements."""
    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        pydrda_mode.make_cursor(rows=[('{"a": 1}',)], description=db2_description("state")),
        pydrda_mode.make_cursor(rows=[('{"u": 2}',)], description=db2_description("state")),
        pydrda_mode.make_cursor(rows=[("2",)], description=db2_description("value")),
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(),
        pydrda_mode.make_cursor(),
    )

    assert pydrda_mode.run(store.get_app_state("app")) == {"a": 1}
    assert pydrda_mode.run(store.get_user_state("app", "u1")) == {"u": 2}
    assert pydrda_mode.run(store.get_metadata("schema_version")) == "2"
    pydrda_mode.run(store.upsert_app_state("app", {"a": 2}))
    pydrda_mode.run(store.upsert_user_state("app", "u1", {"u": 3}))
    pydrda_mode.run(store.set_metadata("schema_version", "3"))

    assert conn.executed[2][0].startswith(f'SELECT value FROM {store.metadata_table} WHERE "KEY" = ?')
    assert "MERGE INTO adk_app_state" in conn.executed[3][0]
    assert "MERGE INTO adk_user_state" in conn.executed[4][0]
    assert "MERGE INTO adk_internal_metadata" in conn.executed[5][0]
    assert conn.commits >= 3


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (lambda store: store.get_session("app", "u1", "s1"), None),
        (lambda store: store.list_sessions("app"), []),
        (lambda store: store.get_events("app", "u1", "s1"), []),
        (lambda store: store.get_app_state("app"), None),
        (lambda store: store.get_user_state("app", "u1"), None),
        (lambda store: store.get_metadata("k"), None),
    ],
    ids=["get-session", "list-sessions", "get-events", "app-state", "user-state", "metadata"],
)
def test_reads_on_missing_table_return_empty(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], call: Any, expected: Any
) -> None:
    """Read operations return None or [] when Db2 raises SQLSTATE 42704."""
    store, _, _ = _build_store(
        pydrda_mode, fake_drda, pydrda_mode.make_cursor(error=pydrda_error(-204, "42704", UNDEFINED_NAME_TEXT))
    )

    assert pydrda_mode.run(call(store)) == expected


def test_schema_targets_reconcile_create_tables_and_downgrade_drops(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Schema targets, companion index reconciliation, create_tables, and FK-safe downgrade drops match Db2 layout."""
    probe_and_ddl_cursors = [pydrda_mode.make_cursor(rows=[], description=db2_description("1")) for _ in range(24)]
    store, conn, _ = _build_store(pydrda_mode, fake_drda, *probe_and_ddl_cursors)

    drops = store.downgrade_drops()
    assert [drop.statement for drop in drops] == [
        f"DROP TABLE {store.metadata_table}",
        f"DROP TABLE {store.user_state_table}",
        f"DROP TABLE {store.app_state_table}",
        f"DROP TABLE {store.events_table}",
        f"DROP TABLE {store.session_table}",
    ]
    assert store._drop_tables_sql() == [drop.statement for drop in drops]

    pydrda_mode.run(store.create_tables())
    assert conn.commits >= 1
    assert any(sql == TABLE_EXISTS_SQL for sql, _ in conn.executed)
    assert any(sql == INDEX_EXISTS_SQL for sql, _ in conn.executed)

    if pydrda_mode.is_async:
        assert isinstance(store, PydrdaAsyncADKStore)
        reconcile_driver: Any = _FakeAsyncReconcileDriver()
        targets = pydrda_mode.run(store.get_schema_targets_async(reconcile_driver))
        pydrda_mode.run(store.reconcile_companion_objects_async(reconcile_driver))
    else:
        assert isinstance(store, PydrdaSyncADKStore)
        reconcile_driver = _FakeSyncReconcileDriver()
        targets = store.get_schema_targets_sync(reconcile_driver)
        store.reconcile_companion_objects_sync(reconcile_driver)

    assert len(targets) == 5
    assert len(reconcile_driver.executed) == 7
    assert reconcile_driver.commit_calls == 0
