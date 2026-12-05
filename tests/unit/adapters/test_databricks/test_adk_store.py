"""Databricks ADK session, state, and event store unit tests."""

import datetime as dt
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.driver import DatabricksDriver
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.data_dictionary.dialects.databricks.config import parse_databricks_catalog_scope
from sqlspec.exceptions import NotFoundError, PermissionDeniedError, SerializationConflictError, SQLSpecError
from sqlspec.extensions.adk._types import StoredEvent
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake, DatabricksCursorFake


class _StoreCursorFake(DatabricksCursorFake):
    """Recording cursor fake supporting scripted responses and auto-derived descriptions."""

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "_StoreCursorFake":
        super().execute(sql, parameters, **kwargs)
        conn = cast("_StoreConnectionFake", self.connection)
        if conn.handler is not None:
            outcome = conn.handler(sql, parameters)
            if outcome is not None:
                self._apply_outcome(outcome)
                return self
        for idx, (predicate, outcome) in enumerate(conn.queued_outcomes):
            if predicate(sql, parameters):
                conn.queued_outcomes.pop(idx)
                self._apply_outcome(outcome)
                return self
        if self.description is None and self.rows and isinstance(self.rows[0], dict):
            self.description = [(key, "STRING", None, None, None, None, True) for key in self.rows[0]]
        return self

    def _apply_outcome(self, outcome: Any) -> None:
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, int):
            self.description = None
            self.rows = []
            self.rowcount = outcome
            return
        rows = list(outcome.get("rows", []))
        desc = outcome.get("description")
        if desc is None and rows and isinstance(rows[0], dict):
            desc = [(key, "STRING", None, None, None, None, True) for key in rows[0]]
        self.description = desc
        self.rows = rows
        self.rowcount = outcome.get("rowcount", len(rows))


class _StoreConnectionFake(DatabricksConnectionFake):
    """Recording connection fake with sequential outcome queue and optional dynamic handler."""

    def __init__(self, *, ignore_transactions: bool = False) -> None:
        super().__init__(ignore_transactions=ignore_transactions)
        self.handler: Callable[[str, Any], Any] | None = None
        self.queued_outcomes: list[tuple[Callable[[str, Any], bool], Any]] = []

    def cursor(self) -> _StoreCursorFake:
        cursor = _StoreCursorFake(self)
        self.cursors.append(cursor)
        return cursor

    def queue(self, predicate: Callable[[str, Any], bool], outcome: Any) -> None:
        self.queued_outcomes.append((predicate, outcome))


class _RecordingPoolFake:
    """Minimal pool fake exposing get_connection() for DatabricksConfig."""

    def __init__(self, connection: _StoreConnectionFake) -> None:
        self.connection = connection

    @contextmanager
    def get_connection(self) -> Generator[_StoreConnectionFake, None, None]:
        yield self.connection

    def close(self) -> None:
        self.connection.close()


def _store_config(
    extension_config: dict[str, Any] | None = None, *, paramstyle: str | None = None
) -> tuple[DatabricksConfig, _StoreConnectionFake]:
    conn = _StoreConnectionFake(ignore_transactions=False)
    connection_config: dict[str, Any] = {
        "server_hostname": "workspace.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/wh-1",
        "access_token": "test-token-placeholder",
    }
    if paramstyle is not None:
        connection_config["paramstyle"] = paramstyle
    config = DatabricksConfig(
        connection_config=connection_config,
        connection_instance=cast("Any", _RecordingPoolFake(conn)),
        extension_config=extension_config or {},
    )
    return config, conn


def _event(session_id: str = "s1") -> StoredEvent:
    return StoredEvent(
        id="e1",
        app_name="app",
        user_id="u1",
        session_id=session_id,
        invocation_id="turn1",
        timestamp=dt.datetime(2026, 11, 11, tzinfo=dt.UTC),
        event_data={"text": "budget review"},
    )


def _configure_reconcile_catalog(conn: _StoreConnectionFake, targets: list[SchemaTarget]) -> None:
    columns_by_table = {
        target.table_name: [
            {"column_name": column.name, "data_type": column.dtype, "is_nullable": "NO" if column.not_null else "YES"}
            for column in target.create_table.columns
        ]
        for target in targets
    }

    def _handler(sql: str, parameters: Any) -> Any:
        if sql.lstrip().startswith("SELECT current_catalog()"):
            return {"rows": [{"catalog_name": "main", "schema_name": "default"}]}
        if "system.information_schema.columns" in sql.lower():
            table_name = parameters["table_name"] if isinstance(parameters, dict) else parameters[-1]
            return {"rows": columns_by_table.get(str(table_name), [])}
        return None

    conn.handler = _handler


def test_adk_store_resolution_contracts_and_delta_ddl() -> None:
    config, _ = _store_config()
    assert (
        resolve_extension_store_class(config, extension="adk", store_attr="adk_store_class", store_suffix="ADKStore")
        is DatabricksADKStore
    )
    assert DatabricksADKStore.adapter_name == "databricks"
    assert DatabricksADKStore._max_table_name_parts == 3
    assert DatabricksADKStore.__slots__ == ()

    store = DatabricksADKStore(config)
    ddls = (
        (store.session_table, store._sessions_table_ddl()),
        (store.events_table, store._events_table_ddl()),
        (store.app_state_table, store._app_states_table_ddl()),
        (store.user_state_table, store._user_states_table_ddl()),
        (store.metadata_table, store._metadata_table_ddl()),
    )
    for table_name, ddl in ddls:
        assert "CREATE TABLE IF NOT EXISTS" in ddl
        assert "DEFAULT " not in ddl
        assert "VARIANT" not in ddl
        assert "STRING" in ddl
        target = SchemaTarget.from_ddl(table_name, ddl, dialect="databricks")
        assert target.table_name == table_name

    assert "id STRING NOT NULL PRIMARY KEY" in store._sessions_table_ddl()
    assert "id STRING NOT NULL PRIMARY KEY" in store._events_table_ddl()
    assert "app_name STRING NOT NULL PRIMARY KEY" in store._app_states_table_ddl()
    assert "PRIMARY KEY (app_name, user_id)" in store._user_states_table_ddl()
    assert "key STRING NOT NULL PRIMARY KEY" in store._metadata_table_ddl()
    assert store._drop_tables_sql() == [
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS adk_event",
        "DROP TABLE IF EXISTS adk_session",
    ]


@pytest.mark.parametrize(
    ("session_table", "expected_catalog", "expected_schema", "expected_table"),
    [
        pytest.param("adk_session", None, None, "adk_session", id="one-part"),
        pytest.param("analytics.adk_session", None, "analytics", "adk_session", id="two-part"),
        pytest.param("main.analytics.adk_session", "main", "`main`.`analytics`", "adk_session", id="three-part"),
    ],
)
def test_adk_schema_targets_preserve_unity_catalog_qualifiers(
    session_table: str, expected_catalog: str | None, expected_schema: str | None, expected_table: str
) -> None:
    config, _ = _store_config({"adk": {"session_table": session_table}})
    targets = DatabricksADKStore(config)._schema_targets()

    assert len(targets) == 5
    session_target = targets[0]
    assert session_target.table_name == expected_table
    assert session_target.schema == expected_schema
    assert parse_databricks_catalog_scope(session_target.schema, session_target.table_name) == (
        expected_catalog,
        "analytics" if expected_schema is not None else None,
        expected_table,
    )


def test_adk_schema_targets_preserve_three_part_names_across_all_five_tables() -> None:
    config, _ = _store_config({
        "adk": {
            "session_table": "main.analytics.adk_session",
            "events_table": "main.analytics.adk_event",
            "app_state_table": "main.analytics.adk_app_state",
            "user_state_table": "main.analytics.adk_user_state",
            "metadata_table": "main.analytics.adk_internal_metadata",
        }
    })
    targets = DatabricksADKStore(config)._schema_targets()

    assert [parse_databricks_catalog_scope(target.schema, target.table_name) for target in targets] == [
        ("main", "analytics", "adk_session"),
        ("main", "analytics", "adk_event"),
        ("main", "analytics", "adk_app_state"),
        ("main", "analytics", "adk_user_state"),
        ("main", "analytics", "adk_internal_metadata"),
    ]
    assert all(target.schema == "`main`.`analytics`" for target in targets)


@pytest.mark.parametrize(
    ("settings", "creates_tables", "expected_assume_existing"),
    [
        pytest.param({"create_schema": True}, True, True, id="create-schema-enabled"),
        pytest.param({"create_schema": False}, False, False, id="create-schema-disabled"),
    ],
)
def test_adk_create_tables_honors_create_schema_flag(
    monkeypatch: pytest.MonkeyPatch, settings: dict[str, bool], creates_tables: bool, expected_assume_existing: bool
) -> None:
    config, conn = _store_config({"adk": settings})
    reconcile_calls: list[tuple[Any, list[SchemaTarget], bool, bool]] = []

    def _spy_ensure_schema_sync(
        driver: Any,
        targets: list[SchemaTarget],
        *,
        manage_schema: bool = False,
        create_schema: bool = True,
        assume_existing: bool = False,
        **kwargs: Any,
    ) -> None:
        _ = (manage_schema, kwargs)
        assert isinstance(driver, DatabricksDriver)
        reconcile_calls.append((driver, list(targets), create_schema, assume_existing))

    monkeypatch.setattr("sqlspec.extensions.adk.store.ensure_schema_sync", _spy_ensure_schema_sync)
    DatabricksADKStore(config).create_tables()

    create_calls = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS")]
    assert len(create_calls) == (5 if creates_tables else 0)
    assert len(reconcile_calls) == 1
    assert reconcile_calls[0][2] is settings["create_schema"]
    assert reconcile_calls[0][3] is expected_assume_existing


def test_adk_session_creation_and_update_bind_plain_json_strings() -> None:
    config, conn = _store_config({"adk": {"owner_id_column": "owner_id STRING"}})
    store = DatabricksADKStore(config)
    session = store.create_session("s1", "app", "u1", {"k": 1}, owner_id="owner1")
    sql, parameters, _ = conn.calls[0]
    assert "PARSE_JSON" not in sql
    assert "(id, app_name, user_id, owner_id, state, create_time, update_time) VALUES (?, ?, ?, ?, ?, ?, ?)" in sql
    assert list(parameters[:5]) == ["s1", "app", "u1", "owner1", '{"k":1}']
    assert session["state"] == {"k": 1}
    assert all("BEGIN" not in stmt.upper() for stmt, _, _ in conn.calls)

    store.update_session_state("app", "u1", "s1", {"k": 2})
    update_sql, update_params, _ = conn.calls[-1]
    assert "PARSE_JSON" not in update_sql
    assert "SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?" in update_sql
    assert update_params[0] == '{"k":2}'


@pytest.mark.parametrize(
    ("app_delta", "user_delta", "expected_state", "expected_write_calls"),
    [
        pytest.param(None, None, {"local": 1, "app:existing": 1, "user:existing": 2}, 1, id="none-deltas"),
        pytest.param({}, {}, {"local": 1, "app:existing": 1, "user:existing": 2}, 1, id="empty-deltas"),
        pytest.param(
            {"app:flag": False, "app:cleared": None},
            {"user:zero": 0},
            {"local": 1, "app:existing": 1, "app:flag": False, "app:cleared": None, "user:existing": 2, "user:zero": 0},
            3,
            id="nonempty-deltas",
        ),
    ],
)
def test_adk_create_session_merges_and_reads_scoped_state(
    app_delta: dict[str, Any] | None,
    user_delta: dict[str, Any] | None,
    expected_state: dict[str, Any],
    expected_write_calls: int,
) -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM adk_app_state" in sql,
        {"rows": [{"state": '{"app:existing": 1}', "update_time": now}]},
    )
    conn.queue(
        lambda sql, _params: "FROM adk_user_state" in sql,
        {"rows": [{"state": '{"user:existing": 2}', "update_time": now}]},
    )

    session = DatabricksADKStore(config).create_session(
        "s1", "app", "u1", {"local": 1}, app_state_delta=app_delta, user_state_delta=user_delta
    )

    assert session["state"] == expected_state
    write_calls = [call for call in conn.calls if call[0].startswith(("INSERT ", "UPDATE "))]
    assert len(write_calls) == expected_write_calls
    assert write_calls[0][1][3] == '{"local":1}'
    assert all("BEGIN" not in stmt.upper() for stmt, _, _ in conn.calls)


@pytest.mark.parametrize("state", ['{"k":1}', {"k": 1}])
def test_adk_get_session_decodes_json_and_dict_state_and_renews(state: Any) -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM adk_session" in sql,
        {
            "rows": [
                {
                    "ID": "s1",
                    "APP_NAME": "app",
                    "USER_ID": "u1",
                    "STATE": state,
                    "CREATE_TIME": now.isoformat(),
                    "UPDATE_TIME": now,
                }
            ]
        },
    )
    session = DatabricksADKStore(config).get_session("app", "u1", "s1", renew_for=60)
    update_sql, update_params, _ = conn.calls[-1]
    renewed_at = update_params[0]
    assert session == {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": {"k": 1},
        "create_time": now,
        "update_time": renewed_at,
    }
    assert renewed_at > now
    assert "SET update_time = ?" in update_sql


def test_adk_get_session_rejects_non_object_state() -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM adk_session" in sql,
        {
            "rows": [
                {"id": "s1", "app_name": "app", "user_id": "u1", "state": "[]", "create_time": now, "update_time": now}
            ]
        },
    )
    with pytest.raises(TypeError, match="Expected a JSON object in a Databricks ADK state column"):
        DatabricksADKStore(config).get_session("app", "u1", "s1")


@pytest.mark.parametrize(
    ("renew_for", "expects_update"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero-int"),
        pytest.param(-1, False, id="negative-int"),
        pytest.param(dt.timedelta(0), False, id="zero-timedelta"),
        pytest.param(dt.timedelta(milliseconds=500), True, id="subsecond-timedelta"),
        pytest.param(60, True, id="positive-int"),
    ],
)
def test_adk_get_session_renews_only_for_positive_duration(
    renew_for: int | dt.timedelta | None, expects_update: bool
) -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM adk_session" in sql,
        {
            "rows": [
                {
                    "id": "s1",
                    "app_name": "app",
                    "user_id": "u1",
                    "state": '{"k":1}',
                    "create_time": now,
                    "update_time": now,
                }
            ]
        },
    )
    session = DatabricksADKStore(config).get_session("app", "u1", "s1", renew_for=renew_for)
    assert session is not None
    update_calls = [sql for sql, _, _ in conn.calls if sql.startswith("UPDATE ")]
    assert (len(update_calls) == 1) is expects_update


def test_adk_list_validates_pagination_and_orders_ties() -> None:
    config, conn = _store_config()
    store = DatabricksADKStore(config)
    assert store.list_sessions("app", limit=0) == []
    assert conn.calls == []
    with pytest.raises(ValueError, match="offset requires a limit"):
        store.list_sessions("app", offset=1)
    store.list_sessions("app", "u1", order_by="create_time", descending=False, limit=5, offset=2)
    sql, parameters, _ = conn.calls[-1]
    assert "ORDER BY create_time ASC, id ASC LIMIT ? OFFSET ?" in sql
    assert list(parameters) == ["app", "u1", 5, 2]


def test_adk_append_event_and_update_state_executes_directly_without_transaction() -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(lambda sql, _params: "SELECT create_time FROM adk_session" in sql, {"rows": [{"create_time": now}]})
    conn.queue(
        lambda sql, _params: "SELECT state, update_time FROM adk_app_state" in sql,
        {"rows": [{"state": '{"app:seed": 0}', "update_time": now}]},
    )

    session = DatabricksADKStore(config).append_event_and_update_state(
        _event(),
        "app",
        "u1",
        "s1",
        {"n": 1},
        app_state_delta={"app:a": 1, "app:cleared": None, "app:flag": False},
        user_state_delta={"user:u": 1},
    )
    assert session["create_time"] == now
    assert session["state"] == {"n": 1, "app:seed": 0, "app:a": 1, "app:cleared": None, "app:flag": False, "user:u": 1}
    statements = [sql for sql, _, _ in conn.calls if not sql.startswith("SELECT ")]
    assert all("PARSE_JSON" not in stmt for stmt in statements)
    assert "UPDATE adk_session SET state = ?, update_time = ?" in statements[0]
    assert "INSERT INTO adk_event" in statements[1]
    assert "VALUES (?, ?, ?, ?, ?, ?, ?)" in statements[1]
    assert "UPDATE adk_app_state SET state = ?, update_time = ?" in statements[2]
    assert "INSERT INTO adk_user_state" in statements[3]
    assert all("BEGIN" not in sql.upper() for sql, _, _ in conn.calls)


def test_adk_append_retries_cas_conflict_and_raises_on_exhaustion() -> None:
    config, conn = _store_config()
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    later = now + dt.timedelta(seconds=1)
    conn.queue(lambda sql, _params: "SELECT create_time FROM adk_session" in sql, {"rows": [{"create_time": now}]})
    conn.queue(
        lambda sql, _params: "SELECT state, update_time FROM adk_app_state" in sql,
        {"rows": [{"state": '{"app:a": 1}', "update_time": now}]},
    )
    conn.queue(lambda sql, _params: sql.startswith("UPDATE adk_app_state"), 0)
    conn.queue(
        lambda sql, _params: "SELECT state, update_time FROM adk_app_state" in sql,
        {"rows": [{"state": '{"app:a": 1, "app:b": 2}', "update_time": later}]},
    )
    conn.queue(lambda sql, _params: sql.startswith("UPDATE adk_app_state"), 1)

    session = DatabricksADKStore(config).append_event_and_update_state(
        _event(), "app", "u1", "s1", {"n": 1}, app_state_delta={"app:c": 3}
    )
    assert session["state"] == {"n": 1, "app:a": 1, "app:b": 2, "app:c": 3}

    def _always_conflict(sql: str, _params: Any) -> Any:
        if "SELECT create_time FROM adk_session" in sql:
            return {"rows": [{"create_time": now}]}
        if "SELECT state, update_time FROM adk_app_state" in sql:
            return {"rows": [{"state": '{"app:a": 1}', "update_time": now}]}
        if sql.startswith("UPDATE adk_app_state"):
            return 0
        return None

    conn.handler = _always_conflict
    with pytest.raises(SerializationConflictError, match="compare-and-swap attempts"):
        DatabricksADKStore(config).append_event_and_update_state(
            _event(), "app", "u1", "s1", {"n": 1}, app_state_delta={"app:c": 3}
        )


def test_adk_append_event_ownership_and_mismatch_fail_fast() -> None:
    config, conn = _store_config()
    store = DatabricksADKStore(config)
    with pytest.raises(ValueError, match="Session s1 not found for app='app', user='u1'"):
        store.append_event(_event())
    assert len(conn.calls) == 1
    select_sql, select_params, _ = conn.calls[0]
    assert select_sql == "SELECT 1 FROM adk_session WHERE id = ? AND app_name = ? AND user_id = ? LIMIT 1"
    assert list(select_params) == ["s1", "app", "u1"]

    conn.calls.clear()
    with pytest.raises(ValueError, match="does not match"):
        store.append_event_and_update_state(_event("other-session"), "app", "u1", "s1", {})
    assert conn.calls == []

    with pytest.raises(ValueError, match="Session missing-id not found"):
        store.append_event_and_update_state(_event("missing-id"), "app", "u1", "missing-id", {})
    assert all(not sql.startswith(("INSERT ", "UPDATE ")) for sql, _, _ in conn.calls)


def test_adk_create_tables_append_event_and_get_events_validation() -> None:
    config, conn = _store_config()
    store = DatabricksADKStore(config)
    _configure_reconcile_catalog(conn, store._schema_targets())
    store.create_tables()
    create_calls = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS")]
    assert len(create_calls) == 5
    assert all(not sql.startswith("ALTER TABLE") for sql, _, _ in conn.calls)

    conn.handler = None
    conn.calls.clear()
    conn.queue(lambda sql, _params: "SELECT 1 FROM adk_session" in sql, {"rows": [{"1": 1}]})
    store.append_event(_event())
    insert_sql, insert_params, _ = conn.calls[-1]
    assert insert_params[-1] == '{"text":"budget review"}'
    assert "VALUES (?, ?, ?, ?, ?, ?, ?)" in insert_sql

    row_two: dict[str, Any] = dict(_event())
    row_two["id"] = "e2"
    row_two["event_data"] = '{"text":"budget review"}'
    row_two["timestamp"] = dt.datetime(2026, 11, 12, tzinfo=dt.UTC).isoformat()
    row_one: dict[str, Any] = dict(_event())
    row_one["event_data"] = '{"text":"budget review"}'
    row_one["timestamp"] = row_one["timestamp"].isoformat()
    conn.queue(lambda sql, _params: "FROM adk_event e" in sql, {"rows": [row_two, row_one]})
    events = store.get_events("app", "u1", "s1", dt.datetime(2026, 11, 10, tzinfo=dt.UTC), 5)
    assert [event["id"] for event in events] == ["e1", "e2"]
    sql, parameters, _ = conn.calls[-1]
    assert "JOIN adk_session s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id" in sql
    assert "e.timestamp > ? ORDER BY e.timestamp DESC, e.id DESC LIMIT ?" in sql
    assert parameters[-1] == 5

    assert store.get_events("app", "u1", "s1", limit=0) == []
    with pytest.raises(ValueError, match="non-negative"):
        store.get_events("app", "u1", "s1", limit=-1)
    with pytest.raises(ValueError, match="non-negative"):
        store.get_events("app", "u1", "s1", limit=True)


@pytest.mark.parametrize("idle", [False, True])
def test_adk_deletes_child_events_before_sessions_with_explicit_alias(idle: bool) -> None:
    config, conn = _store_config({
        "adk": {"session_table": "main.analytics.adk_session", "events_table": "main.analytics.adk_event"}
    })
    store = DatabricksADKStore(config)
    if idle:
        assert store.delete_idle_sessions(dt.datetime(2026, 11, 11, tzinfo=dt.UTC), "app") == 1
    else:
        store.delete_session("app", "u1", "s1")
    statements = [sql for sql, _, _ in conn.calls]
    assert len(statements) == 2
    assert statements[0].startswith("DELETE FROM main.analytics.adk_event")
    if idle:
        assert "DELETE FROM main.analytics.adk_event AS e WHERE EXISTS" in statements[0]
        assert "s.id = e.session_id AND s.app_name = e.app_name AND s.user_id = e.user_id" in statements[0]
    assert statements[1].startswith("DELETE FROM main.analytics.adk_session WHERE")


@pytest.mark.parametrize("app_name", ["app-a", None])
def test_adk_idle_cleanup_preserves_other_scopes_with_reused_session_id(tmp_path: Path, app_name: str | None) -> None:
    config = SqliteConfig(connection_config={"database": str(tmp_path / "scoped-adk.sqlite")})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE adk_session (id TEXT, app_name TEXT, user_id TEXT, update_time TEXT)")
            driver.execute("CREATE TABLE adk_event (id TEXT, session_id TEXT, app_name TEXT, user_id TEXT)")
            driver.execute_many(
                "INSERT INTO adk_session VALUES (?, ?, ?, ?)",
                [
                    ("shared", "app-a", "user-a", "2026-11-01"),
                    ("shared", "app-a", "user-b", "2026-11-12"),
                    ("shared", "app-b", "user-a", "2026-11-12"),
                ],
            )
            driver.execute_many(
                "INSERT INTO adk_event VALUES (?, ?, ?, ?)",
                [
                    ("idle-event", "shared", "app-a", "user-a"),
                    ("other-user-event", "shared", "app-a", "user-b"),
                    ("other-app-event", "shared", "app-b", "user-a"),
                ],
            )
            driver.commit()

        store = DatabricksADKStore(cast("DatabricksConfig", config))
        assert store.delete_idle_sessions(dt.datetime(2026, 11, 11, tzinfo=dt.UTC), app_name) == 1

        with config.provide_session() as driver:
            assert driver.select("SELECT id FROM adk_event ORDER BY id") == [
                {"id": "other-app-event"},
                {"id": "other-user-event"},
            ]
            assert driver.select("SELECT app_name, user_id FROM adk_session ORDER BY app_name, user_id") == [
                {"app_name": "app-a", "user_id": "user-b"},
                {"app_name": "app-b", "user_id": "user-a"},
            ]
    finally:
        config.close_pool()


def test_adk_state_and_metadata_upserts_use_merge() -> None:
    config, conn = _store_config()
    store = DatabricksADKStore(config)
    store.upsert_app_state("app", {"a": 1})
    store.upsert_user_state("app", "u1", {"u": 2})
    store.set_metadata("schema", "1")
    statements = [sql for sql, _, _ in conn.calls]
    assert all("PARSE_JSON" not in stmt for stmt in statements)
    assert statements[0].startswith("MERGE INTO adk_app_state")
    assert statements[1].startswith("MERGE INTO adk_user_state")
    assert statements[2].startswith("MERGE INTO adk_internal_metadata")

    conn.queue(lambda sql, _params: "FROM adk_app_state" in sql, {"rows": [{"state": '{"a":1}'}]})
    assert store.get_app_state("app") == {"a": 1}
    conn.queue(lambda sql, _params: "FROM adk_user_state" in sql, {"rows": [{"STATE": {"u": 2}}]})
    assert store.get_user_state("app", "u1") == {"u": 2}
    conn.queue(lambda sql, _params: "FROM adk_internal_metadata" in sql, {"rows": [{"VALUE": "1"}]})
    assert store.get_metadata("schema") == "1"


@pytest.mark.parametrize(
    "error_message",
    [
        pytest.param(
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `adk_session` cannot be found.", id="spark-error-class"
        ),
        pytest.param("Relation main.app.adk_session cannot be found", id="cannot-be-found"),
        pytest.param("Table adk_session does not exist", id="does-not-exist"),
    ],
)
def test_adk_missing_tables_return_empty_while_other_errors_propagate(error_message: str) -> None:
    config, conn = _store_config()
    store = DatabricksADKStore(config)
    missing = NotFoundError(error_message)
    conn.handler = lambda _sql, _params: missing

    assert store.get_session("app", "u1", "s1") is None
    assert store.get_app_state("app") is None
    assert store.get_user_state("app", "u1") is None
    assert store.get_metadata("schema") is None
    assert store.list_sessions("app") == []
    assert store.get_events("app", "u1", "s1") == []
    assert store.delete_expired_events(dt.datetime.now(dt.UTC)) == 0
    assert store.delete_idle_user_states(dt.datetime.now(dt.UTC)) == 0
    assert store.delete_idle_sessions(dt.datetime.now(dt.UTC)) == 0
    store.delete_session("app", "u1", "s1")

    conn.handler = lambda _sql, _params: NotFoundError("Warehouse wh-1 unavailable")
    with pytest.raises(NotFoundError, match="Warehouse"):
        store.get_session("app", "u1", "s1")

    conn.handler = lambda _sql, _params: PermissionDeniedError("permission denied")
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        store.get_session("app", "u1", "s1")

    conn.handler = lambda _sql, _params: SQLSpecError("Table does not exist")
    with pytest.raises(SQLSpecError, match="does not exist"):
        store.get_session("app", "u1", "s1")


def test_adk_missing_rows_unbounded_listing_and_three_part_unity_catalog_names() -> None:
    config, conn = _store_config({"adk": {"session_table": "main.analytics.adk_session"}})
    store = DatabricksADKStore(config)
    assert store.session_table == "main.analytics.adk_session"
    assert store.get_session("app", "u1", "s1") is None
    assert store.get_user_state("app", "u1") is None
    assert store.get_metadata("key") is None

    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    row = {"id": "s1", "app_name": "app", "user_id": "u1", "state": None, "create_time": now, "update_time": now}
    conn.queue(lambda sql, _params: "FROM main.analytics.adk_session" in sql, {"rows": [row]})
    assert store.list_sessions("app") == [{**row, "state": {}}]
    assert list(conn.calls[-1][1]) == ["app"]

    bad_config, _ = _store_config({"adk": {"session_table": "a.b.c.d"}})
    with pytest.raises(ValueError, match="table name"):
        DatabricksADKStore(bad_config)


def test_adk_store_compiles_qmark_sql_to_named_params_through_driver() -> None:
    config, conn = _store_config(paramstyle="named")
    store = DatabricksADKStore(config)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM adk_session" in sql,
        {
            "rows": [
                {
                    "id": "s1",
                    "app_name": "app",
                    "user_id": "u1",
                    "state": '{"k":1}',
                    "create_time": now,
                    "update_time": now,
                }
            ]
        },
    )

    store.create_session("s1", "app", "u1", {"k": 1})
    session = store.get_session("app", "u1", "s1", renew_for=30)

    assert session is not None
    insert_sql, insert_params, _ = conn.calls[0]
    assert "?" not in insert_sql
    assert ":param_0" in insert_sql
    assert isinstance(insert_params, dict)
    assert insert_params["param_0"] == "s1"

    update_sql, update_params, _ = conn.calls[-1]
    assert "?" not in update_sql
    assert ":param_0" in update_sql
    assert isinstance(update_params, dict)
    assert update_params["param_3"] == "s1"
