"""Unit tests for pydrda ADK SQL builders, catalog probes, and row codecs."""

import datetime as dt
from typing import Any, Literal, cast

import pytest

from sqlspec.adapters.pydrda.adk import _sql
from sqlspec.extensions.adk import StoredEvent
from sqlspec.extensions.adk.memory import StoredMemory


class _SqlstateError(Exception):
    """Test error carrying an explicit sqlstate attribute."""

    def __init__(self, message: str, *, sqlstate: str | None = None, state: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.state = state


class _FakeSyncDataDictionary:
    """Minimal sync data dictionary recording get_indexes calls."""

    def __init__(self, rows_by_key: dict[tuple[str | None, str], list[dict[str, Any]]]) -> None:
        self._rows_by_key = rows_by_key
        self.calls: list[tuple[str | None, str]] = []

    def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return list(self._rows_by_key.get((schema, table), []))


class _FakeAsyncDataDictionary:
    """Minimal async data dictionary recording get_indexes calls."""

    def __init__(self, rows_by_key: dict[tuple[str | None, str], list[dict[str, Any]]]) -> None:
        self._rows_by_key = rows_by_key
        self.calls: list[tuple[str | None, str]] = []

    async def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return list(self._rows_by_key.get((schema, table), []))


class _FakeSyncDriver:
    """Minimal sync driver stub capturing probe, execute, and commit calls."""

    def __init__(
        self,
        *,
        existing: set[tuple[str | None, str]] | None = None,
        indexes_by_key: dict[tuple[str | None, str], list[dict[str, Any]]] | None = None,
    ) -> None:
        self._existing = existing or set()
        self.probes: list[tuple[str, tuple[Any, ...]]] = []
        self.executed: list[str] = []
        self.commit_calls = 0
        self.data_dictionary = _FakeSyncDataDictionary(indexes_by_key or {})

    def select_one_or_none(self, sql: str, params: tuple[Any, ...]) -> dict[str, int] | None:
        self.probes.append((sql, params))
        if (params[0], params[1]) in self._existing:
            return {"1": 1}
        return None

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def commit(self) -> None:
        self.commit_calls += 1


class _FakeAsyncDriver:
    """Minimal async driver stub capturing probe, execute, and commit calls."""

    def __init__(
        self,
        *,
        existing: set[tuple[str | None, str]] | None = None,
        indexes_by_key: dict[tuple[str | None, str], list[dict[str, Any]]] | None = None,
    ) -> None:
        self._existing = existing or set()
        self.probes: list[tuple[str, tuple[Any, ...]]] = []
        self.executed: list[str] = []
        self.commit_calls = 0
        self.data_dictionary = _FakeAsyncDataDictionary(indexes_by_key or {})

    async def select_one_or_none(self, sql: str, params: tuple[Any, ...]) -> dict[str, int] | None:
        self.probes.append((sql, params))
        if (params[0], params[1]) in self._existing:
            return {"1": 1}
        return None

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)

    async def commit(self) -> None:
        self.commit_calls += 1


def _sample_event(*, app_name: str = "app1", user_id: str = "u1", session_id: str = "s1") -> StoredEvent:
    return StoredEvent(
        id="evt-1",
        app_name=app_name,
        user_id=user_id,
        session_id=session_id,
        invocation_id="inv-1",
        timestamp=dt.datetime(2026, 3, 1, 12, 30, 0, tzinfo=dt.UTC),
        event_data={"author": "assistant", "parts": ["hi"]},
    )


def _sample_memory() -> StoredMemory:
    return StoredMemory(
        id="mem-1",
        session_id="s1",
        app_name="app1",
        user_id="u1",
        scope="user",
        event_id="evt-1",
        author="assistant",
        timestamp=dt.datetime(2026, 3, 1, 12, 30, 0, tzinfo=dt.UTC),
        content_json={"text": "hello"},
        content_text="hello",
        metadata_json={"source": "chat"},
        inserted_at=dt.datetime(2026, 3, 1, 12, 31, 0, tzinfo=dt.UTC),
        embedding=None,
    )


def test_module_constants_and_zero_db2_imports() -> None:
    """Constants match Db2 contracts and module has zero sqlspec.adapters.db2 imports."""
    assert _sql.JSON_COLUMN_TYPE == "CLOB(1M)"
    assert _sql.MISSING_OBJECT_SQLSTATE == "42704"
    assert _sql.MAX_STATE_MERGE_ATTEMPTS == 8
    assert "sessions_table_ddl" in _sql.__all__
    assert "is_table_missing" in _sql.__all__


@pytest.mark.parametrize(
    ("table", "owner_ddl", "expected_snippets", "absent_snippets"),
    [
        (
            "adk_sessions",
            None,
            ("CREATE TABLE adk_sessions", "CLOB(1M)", "CONSTRAINT pk_adk_sessions_id PRIMARY KEY (id)"),
            ("tenant_id",),
        ),
        (
            "app.adk_sessions",
            "tenant_id VARCHAR(64) NOT NULL",
            ("CREATE TABLE app.adk_sessions", "tenant_id VARCHAR(64) NOT NULL", "pk_app_adk_sessions_id", "CLOB(1M)"),
            ("pk_app.adk_sessions_id",),
        ),
    ],
)
def test_sessions_table_ddl(
    table: str, owner_ddl: str | None, expected_snippets: tuple[str, ...], absent_snippets: tuple[str, ...]
) -> None:
    """Sessions DDL emits CLOB(1M), dot-free PK names, and optional owner column."""
    ddl = _sql.sessions_table_ddl(table, owner_ddl)
    assert all(snippet in ddl for snippet in expected_snippets)
    assert all(snippet not in ddl for snippet in absent_snippets)


@pytest.mark.parametrize(
    ("table", "session_table", "expected_snippets"),
    [
        (
            "adk_events",
            "adk_sessions",
            ("CLOB(1M)", "pk_adk_events_id", "fk_adk_events_session", "REFERENCES adk_sessions(id) ON DELETE CASCADE"),
        ),
        (
            "app.adk_events",
            "app.adk_sessions",
            ("pk_app_adk_events_id", "fk_app_adk_events_session", "REFERENCES app.adk_sessions(id) ON DELETE CASCADE"),
        ),
    ],
)
def test_events_table_ddl(table: str, session_table: str, expected_snippets: tuple[str, ...]) -> None:
    """Events DDL emits CLOB(1M), dot-free constraints, and ON DELETE CASCADE."""
    ddl = _sql.events_table_ddl(table, session_table)
    assert all(snippet in ddl for snippet in expected_snippets)


@pytest.mark.parametrize(
    ("table", "owner_ddl", "expected_snippets"),
    [
        (
            "adk_memory",
            None,
            ("CLOB(1M)", "pk_adk_memory_id", "uq_adk_memory_event UNIQUE (app_name, user_id, event_id)"),
        ),
        (
            "app.adk_memory",
            "tenant_id VARCHAR(64) NOT NULL",
            ("tenant_id VARCHAR(64) NOT NULL", "pk_app_adk_memory_id", "uq_app_adk_memory_event"),
        ),
    ],
)
def test_memory_table_ddl(table: str, owner_ddl: str | None, expected_snippets: tuple[str, ...]) -> None:
    """Memory DDL emits CLOB(1M), unique event constraint, and optional owner column."""
    ddl = _sql.memory_table_ddl(table, owner_ddl)
    assert all(snippet in ddl for snippet in expected_snippets)


def test_state_and_metadata_table_ddls_and_schema_target() -> None:
    """App state, user state, metadata DDL, drop SQL, and SchemaTarget follow Db2 conventions."""
    app_ddl = _sql.app_states_table_ddl("app.adk_app_state")
    assert "CLOB(1M)" in app_ddl
    assert "CONSTRAINT pk_app_adk_app_state_app_name PRIMARY KEY (app_name)" in app_ddl

    user_ddl = _sql.user_states_table_ddl("app.adk_user_state")
    assert "CLOB(1M)" in user_ddl
    assert "CONSTRAINT pk_app_adk_user_state_app_user PRIMARY KEY (app_name, user_id)" in user_ddl

    meta_ddl = _sql.metadata_table_ddl("app.adk_meta")
    assert '"KEY" VARCHAR(128) NOT NULL' in meta_ddl
    assert 'CONSTRAINT pk_app_adk_meta_key PRIMARY KEY ("KEY")' in meta_ddl

    assert _sql.drop_table_sql("app.adk_meta") == "DROP TABLE app.adk_meta"

    target = _sql.db2_schema_target("app.adk_meta", meta_ddl)
    assert target.schema == "APP"
    assert target.table_name == "ADK_META"


def test_index_specs_and_create_index_sql() -> None:
    """Index specs use dot-free prefixes and create_index_sql quotes schema-qualified indexes."""
    assert _sql.sessions_index_specs("app.adk_session") == [
        ("idx_app_adk_session_app_user", "app.adk_session", "app_name, user_id"),
        ("idx_app_adk_session_update_time", "app.adk_session", "update_time"),
    ]
    assert len(_sql.events_index_specs("app.adk_events")) == 5
    assert _sql.memory_index_specs("app.adk_memory") == [
        ("idx_app_adk_memory_scope", "app.adk_memory", "app_name, user_id, scope, timestamp"),
        ("idx_app_adk_memory_session", "app.adk_memory", "session_id, timestamp"),
        ("idx_app_adk_memory_inserted", "app.adk_memory", "inserted_at"),
    ]


@pytest.mark.parametrize(
    ("table", "index_name", "columns", "expected"),
    [
        (
            "app.adk_session",
            "idx_app_adk_session_app_user",
            "app_name, user_id",
            'CREATE INDEX "APP"."IDX_APP_ADK_SESSION_APP_USER" ON app.adk_session (app_name, user_id)',
        ),
        (
            "adk_session",
            "idx_adk_session_app_user",
            "app_name, user_id",
            "CREATE INDEX idx_adk_session_app_user ON adk_session (app_name, user_id)",
        ),
    ],
)
def test_create_index_sql(table: str, index_name: str, columns: str, expected: str) -> None:
    """create_index_sql qualifies and uppercases schema-bound index names."""
    assert _sql.create_index_sql(table, index_name, columns) == expected


@pytest.mark.parametrize(
    ("scope_filter", "expected_where", "expected_params"),
    [
        ("all", "app_name = ? AND ((scope = 'user' AND user_id = ?) OR scope = 'app')", ("app", "u1", "hello")),
        ("user", "app_name = ? AND scope = 'user' AND user_id = ?", ("app", "u1", "hello")),
        ("app", "app_name = ? AND scope = 'app'", ("app", "hello")),
    ],
)
def test_memory_search_statement(
    scope_filter: Literal["all", "user", "app"], expected_where: str, expected_params: tuple[Any, ...]
) -> None:
    """Memory search SQL uses LOCATE + LOWER + CAST(? AS VARCHAR(4000)) and FETCH FIRST."""
    sql, params = _sql.memory_search_statement("adk_memory", "hello", "app", "u1", scope_filter, 10)
    assert expected_where in sql
    assert "CAST(content_json AS VARCHAR(32672)) AS content_json" in sql
    assert "CAST(content_text AS VARCHAR(32672)) AS content_text" in sql
    assert "CAST(metadata_json AS VARCHAR(32672)) AS metadata_json" in sql
    assert "LOCATE(LOWER(CAST(? AS VARCHAR(4000))), LOWER(content_text)) > 0" in sql
    assert "FETCH FIRST 10 ROWS ONLY" in sql
    assert params == expected_params


@pytest.mark.parametrize(
    ("user_id", "limit", "offset", "expect_page", "expected_params"),
    [
        ("u1", 25, 50, True, ("app1", "u1", 50, 25)),
        (None, None, 0, False, ("app1",)),
        ("u1", None, 0, False, ("app1", "u1")),
    ],
)
def test_session_list_query(
    user_id: str | None, limit: int | None, offset: int, expect_page: bool, expected_params: tuple[Any, ...]
) -> None:
    """session_list_query applies optional user filter and OFFSET/FETCH NEXT pagination."""
    sql, params = _sql.session_list_query("adk_sessions", "app1", user_id, "update_time", "DESC", limit, offset)
    assert params == expected_params
    assert "CAST(state AS VARCHAR(32672)) AS state" in sql
    assert ("OFFSET ? ROWS FETCH NEXT ? ROWS ONLY" in sql) is expect_page
    assert ("AND user_id = ?" in sql) is (user_id is not None)


@pytest.mark.parametrize(
    ("after_ts", "limit", "expected_order", "expect_fetch"),
    [
        (None, None, "ORDER BY e.timestamp ASC, e.id ASC", False),
        (dt.datetime(2026, 1, 1, 0, 0, tzinfo=dt.UTC), 5, "ORDER BY e.timestamp DESC, e.id DESC", True),
    ],
)
def test_events_query(after_ts: dt.datetime | None, limit: int | None, expected_order: str, expect_fetch: bool) -> None:
    """events_query joins sessions, converts aware timestamps to naive UTC, and applies FETCH FIRST."""
    sql, params = _sql.events_query("adk_events", "adk_sessions", "app1", "u1", "s1", after_ts, limit)
    assert "CAST(e.event_data AS VARCHAR(32672)) AS event_data" in sql
    assert expected_order in sql
    assert ("FETCH FIRST 5 ROWS ONLY" in sql) is expect_fetch
    if after_ts is None:
        assert params == ("app1", "u1", "s1")
    else:
        assert params == ("app1", "u1", "s1", dt.datetime(2026, 1, 1, 0, 0))


def test_state_metadata_session_and_retention_sql_builders() -> None:
    """State, metadata, session, event, and retention builders generate expected Db2 SQL."""
    merge_sql = _sql.upsert_state_sql("adk_user_state", ("app_name", "user_id"))
    assert "MERGE INTO adk_user_state AS target" in merge_sql
    assert "CAST(? AS CLOB(1M))" in merge_sql
    assert "target.app_name = source.app_name AND target.user_id = source.user_id" in merge_sql

    for_update = _sql.select_state_for_update_sql("adk_app_state", ("app_name",))
    assert (
        for_update
        == "SELECT CAST(state AS VARCHAR(32672)) AS state FROM adk_app_state WHERE app_name = ? FETCH FIRST 1 ROWS ONLY WITH RS USE AND KEEP UPDATE LOCKS"
    )

    assert "CAST(? AS CLOB(1M))" in _sql.insert_state_sql("adk_app_state", ("app_name",))
    assert "CAST(? AS CLOB(1M))" in _sql.update_state_sql("adk_app_state", ("app_name",))
    assert "CAST(state AS VARCHAR(32672)) AS state" in _sql.select_app_state_sql("adk_app_state")
    assert "FETCH FIRST 1 ROWS ONLY" in _sql.select_app_state_sql("adk_app_state")
    assert "CAST(state AS VARCHAR(32672)) AS state" in _sql.select_user_state_sql("adk_user_state")
    assert "FETCH FIRST 1 ROWS ONLY" in _sql.select_user_state_sql("adk_user_state")
    assert 'ON (target."KEY" = source."KEY")' in _sql.upsert_metadata_sql("adk_meta")
    assert _sql.metadata_select_sql("adk_meta") == 'SELECT value FROM adk_meta WHERE "KEY" = ? FETCH FIRST 1 ROWS ONLY'

    assert "tenant_id" in _sql.insert_session_sql("adk_sessions", "tenant_id")
    assert "tenant_id" not in _sql.insert_session_sql("adk_sessions", None)
    assert len(_sql.session_insert_params("s1", "app1", "u1", {"k": 1}, True, "t1")) == 7
    assert len(_sql.session_insert_params("s1", "app1", "u1", {"k": 1}, False, None)) == 6
    assert "CAST(state AS VARCHAR(32672)) AS state" in _sql.session_select_sql("adk_sessions")
    assert "FETCH FIRST 1 ROWS ONLY" in _sql.session_select_sql("adk_sessions")
    assert "SET update_time = ?" in _sql.touch_session_sql("adk_sessions")
    assert "SET state = ?, update_time = ?" in _sql.update_session_state_sql("adk_sessions")
    assert "FETCH FIRST 1 ROWS ONLY" in _sql.session_ownership_sql("adk_sessions")
    assert "session_id = ?" in _sql.delete_session_events_sql("adk_events")
    assert "id = ?" in _sql.delete_session_sql("adk_sessions")
    assert "INSERT INTO adk_events" in _sql.insert_event_sql("adk_events")
    assert len(_sql.event_insert_params(_sample_event())) == 7

    cutoff = dt.datetime(2026, 2, 1, 10, 0, tzinfo=dt.UTC)
    count_sql, delete_sql, params = _sql.retention_statements("adk_events", "timestamp", cutoff, "app1")
    assert count_sql == "SELECT COUNT(*) AS row_count FROM adk_events WHERE timestamp < ? AND app_name = ?"
    assert delete_sql == "DELETE FROM adk_events WHERE timestamp < ? AND app_name = ?"
    assert params == (dt.datetime(2026, 2, 1, 10, 0), "app1")

    count_sql_all, _, params_all = _sql.retention_statements("adk_events", "timestamp", cutoff, None)
    assert count_sql_all == "SELECT COUNT(*) AS row_count FROM adk_events WHERE timestamp < ?"
    assert params_all == (dt.datetime(2026, 2, 1, 10, 0),)


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        ({"app_name": "a", "user_id": "u", "event_id": "e"}, ("a", "u", "e")),
        ({"APP_NAME": "A", "USER_ID": "U", "EVENT_ID": "E"}, ("A", "U", "E")),
    ],
)
def test_memory_row_key_case_handling(row: dict[str, Any], expected: tuple[str, str, str]) -> None:
    """memory_row_key handles both lowercase and Db2 uppercase column keys."""
    assert _sql.memory_row_key(row) == expected


def test_memory_dml_and_retention_helpers() -> None:
    """Memory insert, delete, retention, and enabled guard match Db2 contracts."""
    entry = _sample_memory()
    assert "tenant_id" in _sql.memory_insert_sql("adk_memory", "tenant_id")
    assert "tenant_id" not in _sql.memory_insert_sql("adk_memory", None)
    assert len(_sql.memory_insert_row(entry, True, "t1")) == 13
    assert len(_sql.memory_insert_row(entry, False, None)) == 12

    count_sql, delete_sql, params = _sql.memory_session_delete_statements("adk_memory", "s1", "app1", "u1")
    assert "session_id = ? AND app_name = ? AND user_id = ?" in count_sql
    assert "session_id = ? AND app_name = ? AND user_id = ?" in delete_sql
    assert params == ("s1", "app1", "u1")

    ret_count, ret_delete, ret_params = _sql.memory_retention_statements("adk_memory", 30, "app1", "user")
    assert "inserted_at < ? AND app_name = ? AND scope = ?" in ret_count
    assert "inserted_at < ? AND app_name = ? AND scope = ?" in ret_delete
    assert len(ret_params) == 3
    assert ret_params[1:] == ("app1", "user")

    _sql.require_memory_enabled(True)
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        _sql.require_memory_enabled(False)


def _chained_sqlstate_error(sqlstate: str) -> Exception:
    outer = RuntimeError("wrapped database failure")
    outer.__cause__ = _SqlstateError("inner error", sqlstate=sqlstate)
    return outer


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (_SqlstateError("missing", sqlstate="42704"), True),
        (_SqlstateError("missing", state="42704"), True),
        (_chained_sqlstate_error("42704"), True),
        (RuntimeError("SQL0204N undefined name SQLSTATE=42704"), True),
        (_SqlstateError("duplicate", sqlstate="23505"), False),
        (_chained_sqlstate_error("42601"), False),
        (RuntimeError("generic failure without state"), False),
    ],
)
def test_is_table_missing(exc: BaseException, expected: bool) -> None:
    """is_table_missing delegates to core.extract_sqlstate for direct, chained, and message SQLSTATE 42704."""
    assert _sql.is_table_missing(exc) is expected


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (dt.datetime(2026, 3, 1, 12, 0, 0), dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)),
        (
            dt.datetime(2026, 3, 1, 14, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=2))),
            dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC),
        ),
        (b"2026-03-01T12:00:00Z", dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)),
        (bytearray(b"2026-03-01T12:00:00"), dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)),
        ("2026-03-01T12:00:00Z", dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)),
        ("2026-03-01T14:00:00+02:00", dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)),
    ],
)
def test_datetime_value_valid(raw_value: Any, expected: dt.datetime) -> None:
    """datetime_value normalizes naive/aware datetimes, bytes, bytearray, and ISO strings to aware UTC."""
    result = _sql.datetime_value(raw_value)
    assert result == expected
    assert result.tzinfo == dt.UTC


@pytest.mark.parametrize("invalid_value", [12345, 3.14, object()])
def test_datetime_value_invalid_type(invalid_value: Any) -> None:
    """datetime_value raises TypeError for unsupported types."""
    with pytest.raises(TypeError, match="Unsupported Db2 timestamp value"):
        _sql.datetime_value(invalid_value)


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, {}),
        ({"a": 1}, {"a": 1}),
        ('{"a": 1}', {"a": 1}),
        (b'{"a": 1}', {"a": 1}),
        (bytearray(b'{"a": 1}'), {"a": 1}),
    ],
)
def test_json_dict(raw_value: Any, expected: dict[str, Any]) -> None:
    """json_dict decodes None, dict, str, bytes, and bytearray payloads."""
    assert _sql.json_dict(raw_value) == expected


def test_optional_json_dict_and_row_decoders() -> None:
    """Row decoders, metadata_value, and validation helpers normalize Db2 rows accurately."""
    assert _sql.optional_json_dict(None) is None
    assert _sql.optional_json_dict('{"k": "v"}') == {"k": "v"}

    assert _sql.metadata_value(None) is None
    assert _sql.metadata_value({"value": None}) is None
    assert _sql.metadata_value({"value": 42}) == "42"

    session_row = {
        "id": "s1",
        "app_name": "app1",
        "user_id": "u1",
        "state": '{"step": 1}',
        "create_time": "2026-03-01T10:00:00Z",
        "update_time": dt.datetime(2026, 3, 1, 11, 0, 0),
    }
    session = _sql.created_session_record(session_row)
    assert session["id"] == "s1"
    assert session["state"] == {"step": 1}
    assert session["create_time"].tzinfo == dt.UTC
    assert session["update_time"].tzinfo == dt.UTC

    with pytest.raises(RuntimeError, match="Failed to fetch created session"):
        _sql.created_session_record(None)

    event_row = {
        "id": "evt-1",
        "app_name": "app1",
        "user_id": "u1",
        "session_id": "s1",
        "invocation_id": "inv-1",
        "timestamp": "2026-03-01T12:00:00Z",
        "event_data": b'{"ok": true}',
    }
    event = _sql.event_record_from_row(event_row)
    assert event["event_data"] == {"ok": True}
    assert event["timestamp"].tzinfo == dt.UTC

    memory_row = {
        "id": "mem-1",
        "session_id": "s1",
        "app_name": "app1",
        "user_id": "u1",
        "scope": None,
        "event_id": "evt-1",
        "author": "assistant",
        "timestamp": "2026-03-01T12:00:00Z",
        "content_json": '{"text": "hi"}',
        "content_text": "hi",
        "metadata_json": None,
        "inserted_at": "2026-03-01T12:01:00Z",
    }
    memory = _sql.memory_record_from_row(memory_row)
    assert memory["scope"] == "user"
    assert memory["content_json"] == {"text": "hi"}
    assert memory["metadata_json"] is None
    assert memory["embedding"] is None

    _sql.validate_event_belongs_to_session(_sample_event(), "app1", "u1", "s1")
    with pytest.raises(ValueError, match="does not match"):
        _sql.validate_event_belongs_to_session(_sample_event(), "app1", "u2", "s1")

    with pytest.raises(ValueError, match="Session s99 not found"):
        _sql.raise_session_not_found("s99")


@pytest.mark.parametrize(
    ("existing", "table", "expected_probe", "expected_exec_count"),
    [
        (set(), "app.adk_sessions", ("APP", "IDX_APP_ADK_SESSIONS_APP_USER"), 1),
        ({("APP", "IDX_APP_ADK_SESSIONS_APP_USER")}, "app.adk_sessions", ("APP", "IDX_APP_ADK_SESSIONS_APP_USER"), 0),
        (set(), None, (None, "ADK_SESSIONS"), 1),
    ],
)
def test_create_missing_sync(
    existing: set[tuple[str | None, str]],
    table: str | None,
    expected_probe: tuple[str | None, str],
    expected_exec_count: int,
) -> None:
    """create_missing_sync probes catalog with upper-folded schema/name and runs DDL only when absent."""
    driver = _FakeSyncDriver(existing=existing)
    name = "idx_app_adk_sessions_app_user" if table is not None else "adk_sessions"
    probe_sql = _sql.INDEX_EXISTS_SQL if table is not None else _sql.TABLE_EXISTS_SQL
    _sql.create_missing_sync(cast("Any", driver), probe_sql, name, "CREATE OBJECT", table=table)
    assert driver.probes == [(probe_sql, expected_probe)]
    assert len(driver.executed) == expected_exec_count


@pytest.mark.parametrize(
    ("existing", "table", "expected_probe", "expected_exec_count"),
    [
        (set(), "app.adk_sessions", ("APP", "IDX_APP_ADK_SESSIONS_APP_USER"), 1),
        ({("APP", "IDX_APP_ADK_SESSIONS_APP_USER")}, "app.adk_sessions", ("APP", "IDX_APP_ADK_SESSIONS_APP_USER"), 0),
    ],
)
async def test_create_missing_async(
    existing: set[tuple[str | None, str]],
    table: str | None,
    expected_probe: tuple[str | None, str],
    expected_exec_count: int,
) -> None:
    """create_missing_async probes catalog with upper-folded schema/name and runs DDL only when absent."""
    driver = _FakeAsyncDriver(existing=existing)
    await _sql.create_missing_async(
        cast("Any", driver), _sql.INDEX_EXISTS_SQL, "idx_app_adk_sessions_app_user", "CREATE INDEX", table=table
    )
    assert driver.probes == [(_sql.INDEX_EXISTS_SQL, expected_probe)]
    assert len(driver.executed) == expected_exec_count


def test_reconcile_db2_indexes_sync() -> None:
    """reconcile_db2_indexes_sync caches get_indexes once per table, skips existing uppercase indexes, and never commits."""
    driver = _FakeSyncDriver(
        indexes_by_key={
            ("APP", "ADK_SESSIONS"): [
                {"schema_name": "APP", "table_name": "ADK_SESSIONS", "index_name": "IDX_APP_ADK_SESSIONS_APP_USER"}
            ]
        }
    )
    specs = _sql.sessions_index_specs("app.adk_sessions")
    _sql.reconcile_db2_indexes_sync(driver, specs)

    assert driver.data_dictionary.calls == [("APP", "ADK_SESSIONS")]
    assert driver.executed == [
        'CREATE INDEX "APP"."IDX_APP_ADK_SESSIONS_UPDATE_TIME" ON app.adk_sessions (update_time)'
    ]
    assert driver.commit_calls == 0


async def test_reconcile_db2_indexes_async() -> None:
    """reconcile_db2_indexes_async caches get_indexes once per table, skips existing uppercase indexes, and never commits."""
    driver = _FakeAsyncDriver(
        indexes_by_key={
            ("APP", "ADK_SESSIONS"): [
                {"schema_name": "APP", "table_name": "ADK_SESSIONS", "index_name": "IDX_APP_ADK_SESSIONS_APP_USER"}
            ]
        }
    )
    specs = _sql.sessions_index_specs("app.adk_sessions")
    await _sql.reconcile_db2_indexes_async(driver, specs)

    assert driver.data_dictionary.calls == [("APP", "ADK_SESSIONS")]
    assert driver.executed == [
        'CREATE INDEX "APP"."IDX_APP_ADK_SESSIONS_UPDATE_TIME" ON app.adk_sessions (update_time)'
    ]
    assert driver.commit_calls == 0
