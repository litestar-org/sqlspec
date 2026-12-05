"""Databricks ADK session, state, and event store unit tests."""

import datetime as dt
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import NotFoundError, PermissionDeniedError, SerializationConflictError, SQLSpecError
from sqlspec.extensions.adk._types import StoredEvent
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.adapters import resolve_extension_store_class


def _store_config(
    monkeypatch: pytest.MonkeyPatch, extension_config: dict[str, Any] | None = None
) -> tuple[DatabricksConfig, MagicMock]:
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.cloud.databricks.com",
            "http_path": "/sql/1.0/warehouses/wh-1",
            "access_token": "test-token-placeholder",
        },
        extension_config=extension_config or {},
    )
    driver = MagicMock()
    driver.execute.return_value.get_affected_count.return_value = 1
    driver.execute.return_value.rows_affected = 1
    driver.select_one_or_none.return_value = None
    driver.select.return_value = []

    @contextmanager
    def provide_session(self: DatabricksConfig, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield driver

    monkeypatch.setattr(DatabricksConfig, "provide_session", provide_session)
    return config, driver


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


def _sql(call: Any) -> str:
    statement = call.args[0]
    return str(statement.sql if hasattr(statement, "sql") else statement)


def _configure_reconcile_catalog(driver: MagicMock, targets: list[Any]) -> None:
    columns_by_table = {
        target.table_name: [
            {"column_name": column.name, "data_type": column.dtype, "is_nullable": "NO" if column.not_null else "YES"}
            for column in target.create_table.columns
        ]
        for target in targets
    }
    driver.data_dictionary.get_columns.side_effect = lambda _drv, table=None, schema=None: columns_by_table.get(
        str(table), []
    )


def test_adk_store_resolution_contracts_and_delta_ddl(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _ = _store_config(monkeypatch)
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
    ("settings", "creates_tables", "expected_assume_existing"),
    [
        pytest.param({"create_schema": True}, True, True, id="create-schema-enabled"),
        pytest.param({"create_schema": False}, False, False, id="create-schema-disabled"),
    ],
)
def test_adk_create_tables_honors_create_schema_flag(
    monkeypatch: pytest.MonkeyPatch, settings: dict[str, bool], creates_tables: bool, expected_assume_existing: bool
) -> None:
    config, driver = _store_config(monkeypatch, {"adk": settings})
    reconcile_calls: list[bool] = []
    monkeypatch.setattr(
        DatabricksADKStore,
        "reconcile_schema",
        lambda self, *, assume_existing=False: reconcile_calls.append(assume_existing),
    )
    DatabricksADKStore(config).create_tables()

    assert driver.execute.call_count == (5 if creates_tables else 0)
    assert reconcile_calls == [expected_assume_existing]


def test_adk_session_creation_and_update_bind_plain_json_strings(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch, {"adk": {"owner_id_column": "owner_id STRING"}})
    store = DatabricksADKStore(config)
    session = store.create_session("s1", "app", "u1", {"k": 1}, owner_id="owner1")
    sql, parameters = driver.execute.call_args.args
    assert "PARSE_JSON" not in sql
    assert "(id, app_name, user_id, owner_id, state, create_time, update_time) VALUES (?, ?, ?, ?, ?, ?, ?)" in sql
    assert parameters[:5] == ["s1", "app", "u1", "owner1", '{"k":1}']
    assert session["state"] == {"k": 1}
    driver.transaction.assert_not_called()

    store.update_session_state("app", "u1", "s1", {"k": 2})
    update_sql, update_params = driver.execute.call_args.args
    assert "PARSE_JSON" not in update_sql
    assert "SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?" in update_sql
    assert update_params[0] == '{"k":2}'


@pytest.mark.parametrize(
    ("app_delta", "user_delta", "expected_state", "expected_executes"),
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
    monkeypatch: pytest.MonkeyPatch,
    app_delta: dict[str, Any] | None,
    user_delta: dict[str, Any] | None,
    expected_state: dict[str, Any],
    expected_executes: int,
) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    driver.select_one_or_none.side_effect = [
        {"state": '{"app:existing": 1}', "update_time": now},
        {"state": '{"user:existing": 2}', "update_time": now},
    ]

    session = DatabricksADKStore(config).create_session(
        "s1", "app", "u1", {"local": 1}, app_state_delta=app_delta, user_state_delta=user_delta
    )

    assert session["state"] == expected_state
    assert driver.execute.call_count == expected_executes
    assert driver.execute.call_args_list[0].args[1][3] == '{"local":1}'
    driver.transaction.assert_not_called()


@pytest.mark.parametrize("state", ['{"k":1}', {"k": 1}])
def test_adk_get_session_decodes_json_and_dict_state_and_renews(monkeypatch: pytest.MonkeyPatch, state: Any) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    driver.select_one_or_none.return_value = {
        "ID": "s1",
        "APP_NAME": "app",
        "USER_ID": "u1",
        "STATE": state,
        "CREATE_TIME": now.isoformat(),
        "UPDATE_TIME": now,
    }
    session = DatabricksADKStore(config).get_session("app", "u1", "s1", renew_for=60)
    renewed_at = driver.execute.call_args.args[1][0]
    assert session == {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": {"k": 1},
        "create_time": now,
        "update_time": renewed_at,
    }
    assert renewed_at > now
    assert "SET update_time = ?" in driver.execute.call_args.args[0]


def test_adk_get_session_rejects_non_object_state(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    driver.select_one_or_none.return_value = {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": "[]",
        "create_time": now,
        "update_time": now,
    }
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
    monkeypatch: pytest.MonkeyPatch, renew_for: int | dt.timedelta | None, expects_update: bool
) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    driver.select_one_or_none.return_value = {
        "id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "state": '{"k":1}',
        "create_time": now,
        "update_time": now,
    }
    session = DatabricksADKStore(config).get_session("app", "u1", "s1", renew_for=renew_for)
    assert session is not None
    assert (driver.execute.call_count == 1) is expects_update


def test_adk_list_validates_pagination_and_orders_ties(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKStore(config)
    assert store.list_sessions("app", limit=0) == []
    driver.select.assert_not_called()
    with pytest.raises(ValueError, match="offset requires a limit"):
        store.list_sessions("app", offset=1)
    store.list_sessions("app", "u1", order_by="create_time", descending=False, limit=5, offset=2)
    sql, parameters = driver.select.call_args.args
    assert "ORDER BY create_time ASC, id ASC LIMIT ? OFFSET ?" in sql
    assert parameters == ["app", "u1", 5, 2]


def test_adk_append_event_and_update_state_executes_directly_without_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    driver.select_one_or_none.side_effect = [
        {"create_time": now},
        {"state": '{"app:seed": 0}', "update_time": now},
        None,
    ]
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
    statements = [_sql(call) for call in driver.execute.call_args_list]
    assert all("PARSE_JSON" not in stmt for stmt in statements)
    assert "UPDATE adk_session SET state = ?, update_time = ?" in statements[0]
    assert "INSERT INTO adk_event" in statements[1]
    assert "VALUES (?, ?, ?, ?, ?, ?, ?)" in statements[1]
    assert "UPDATE adk_app_state SET state = ?, update_time = ?" in statements[2]
    assert "INSERT INTO adk_user_state" in statements[3]
    driver.transaction.assert_not_called()


def test_adk_append_retries_cas_conflict_and_raises_on_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    later = now + dt.timedelta(seconds=1)
    driver.select_one_or_none.side_effect = [
        {"create_time": now},
        {"state": '{"app:a": 1}', "update_time": now},
        {"state": '{"app:a": 1, "app:b": 2}', "update_time": later},
    ]
    miss = MagicMock()
    miss.get_affected_count.return_value = 0
    hit = MagicMock()
    hit.get_affected_count.return_value = 1
    driver.execute.side_effect = [hit, hit, miss, hit]

    session = DatabricksADKStore(config).append_event_and_update_state(
        _event(), "app", "u1", "s1", {"n": 1}, app_state_delta={"app:c": 3}
    )
    assert session["state"] == {"n": 1, "app:a": 1, "app:b": 2, "app:c": 3}

    driver.select_one_or_none.side_effect = None
    driver.select_one_or_none.return_value = {"create_time": now, "state": '{"app:a": 1}', "update_time": now}
    driver.execute.side_effect = [hit, hit, *(miss for _ in range(8))]
    with pytest.raises(SerializationConflictError, match="compare-and-swap attempts"):
        DatabricksADKStore(config).append_event_and_update_state(
            _event(), "app", "u1", "s1", {"n": 1}, app_state_delta={"app:c": 3}
        )


def test_adk_append_event_ownership_and_mismatch_fail_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKStore(config)
    driver.select_one_or_none.return_value = None
    with pytest.raises(ValueError, match="Session s1 not found for app='app', user='u1'"):
        store.append_event(_event())
    driver.execute.assert_not_called()
    assert driver.select_one_or_none.call_args.args == (
        "SELECT 1 FROM adk_session WHERE id = ? AND app_name = ? AND user_id = ? LIMIT 1",
        ("s1", "app", "u1"),
    )

    driver.select_one_or_none.reset_mock()
    with pytest.raises(ValueError, match="does not match"):
        store.append_event_and_update_state(_event("other-session"), "app", "u1", "s1", {})
    driver.select_one_or_none.assert_not_called()
    driver.execute.assert_not_called()

    with pytest.raises(ValueError, match="Session missing-id not found"):
        store.append_event_and_update_state(_event("missing-id"), "app", "u1", "missing-id", {})
    driver.execute.assert_not_called()


def test_adk_create_tables_append_event_and_get_events_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKStore(config)
    _configure_reconcile_catalog(driver, store._schema_targets())
    store.create_tables()
    assert driver.execute.call_count == 5
    assert all("CREATE TABLE IF NOT EXISTS" in _sql(call) for call in driver.execute.call_args_list)

    driver.select_one_or_none.return_value = {"1": 1}
    store.append_event(_event())
    assert driver.execute.call_args.args[1][-1] == '{"text":"budget review"}'
    assert "VALUES (?, ?, ?, ?, ?, ?, ?)" in _sql(driver.execute.call_args)

    row_two: dict[str, Any] = dict(_event())
    row_two["id"] = "e2"
    row_two["event_data"] = '{"text":"budget review"}'
    row_two["timestamp"] = dt.datetime(2026, 11, 12, tzinfo=dt.UTC).isoformat()
    row_one: dict[str, Any] = dict(_event())
    row_one["event_data"] = '{"text":"budget review"}'
    row_one["timestamp"] = row_one["timestamp"].isoformat()
    driver.select.return_value = [row_two, row_one]
    events = store.get_events("app", "u1", "s1", dt.datetime(2026, 11, 10, tzinfo=dt.UTC), 5)
    assert [event["id"] for event in events] == ["e1", "e2"]
    sql, parameters = driver.select.call_args.args
    assert "JOIN adk_session s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id" in sql
    assert "e.timestamp > ? ORDER BY e.timestamp DESC, e.id DESC LIMIT ?" in sql
    assert parameters[-1] == 5

    assert store.get_events("app", "u1", "s1", limit=0) == []
    with pytest.raises(ValueError, match="non-negative"):
        store.get_events("app", "u1", "s1", limit=-1)
    with pytest.raises(ValueError, match="non-negative"):
        store.get_events("app", "u1", "s1", limit=True)


@pytest.mark.parametrize("idle", [False, True])
def test_adk_deletes_child_events_before_sessions_with_explicit_alias(
    monkeypatch: pytest.MonkeyPatch, idle: bool
) -> None:
    config, driver = _store_config(
        monkeypatch,
        {"adk": {"session_table": "main.analytics.adk_session", "events_table": "main.analytics.adk_event"}},
    )
    store = DatabricksADKStore(config)
    if idle:
        assert store.delete_idle_sessions(dt.datetime(2026, 11, 11, tzinfo=dt.UTC), "app") == 1
    else:
        store.delete_session("app", "u1", "s1")
    statements = [_sql(call) for call in driver.execute.call_args_list]
    assert len(statements) == 2
    assert statements[0].startswith("DELETE FROM main.analytics.adk_event")
    if idle:
        assert "DELETE FROM main.analytics.adk_event AS e WHERE EXISTS" in statements[0]
        assert "s.id = e.session_id AND s.app_name = e.app_name AND s.user_id = e.user_id" in statements[0]
    assert statements[1].startswith("DELETE FROM main.analytics.adk_session WHERE")
    driver.transaction.assert_not_called()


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


def test_adk_state_and_metadata_upserts_use_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKStore(config)
    store.upsert_app_state("app", {"a": 1})
    store.upsert_user_state("app", "u1", {"u": 2})
    store.set_metadata("schema", "1")
    statements = [_sql(call) for call in driver.execute.call_args_list]
    assert all("PARSE_JSON" not in stmt for stmt in statements)
    assert statements[0].startswith("MERGE INTO adk_app_state")
    assert statements[1].startswith("MERGE INTO adk_user_state")
    assert statements[2].startswith("MERGE INTO adk_internal_metadata")

    driver.select_one_or_none.return_value = {"state": '{"a":1}'}
    assert store.get_app_state("app") == {"a": 1}
    driver.select_one_or_none.return_value = {"STATE": {"u": 2}}
    assert store.get_user_state("app", "u1") == {"u": 2}
    driver.select_one_or_none.return_value = {"VALUE": "1"}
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
def test_adk_missing_tables_return_empty_while_other_errors_propagate(
    monkeypatch: pytest.MonkeyPatch, error_message: str
) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksADKStore(config)
    missing = NotFoundError(error_message)
    driver.select_one_or_none.side_effect = missing
    driver.select.side_effect = missing
    driver.execute.side_effect = missing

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

    driver.select_one_or_none.side_effect = NotFoundError("Warehouse wh-1 unavailable")
    with pytest.raises(NotFoundError, match="Warehouse"):
        store.get_session("app", "u1", "s1")

    driver.select_one_or_none.side_effect = PermissionDeniedError("permission denied")
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        store.get_session("app", "u1", "s1")

    driver.select_one_or_none.side_effect = SQLSpecError("Table does not exist")
    with pytest.raises(SQLSpecError, match="does not exist"):
        store.get_session("app", "u1", "s1")


def test_adk_missing_rows_unbounded_listing_and_three_part_unity_catalog_names(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch, {"adk": {"session_table": "main.analytics.adk_session"}})
    store = DatabricksADKStore(config)
    assert store.session_table == "main.analytics.adk_session"
    assert store.get_session("app", "u1", "s1") is None
    assert store.get_user_state("app", "u1") is None
    assert store.get_metadata("key") is None

    now = dt.datetime(2026, 11, 11, tzinfo=dt.UTC)
    row = {"id": "s1", "app_name": "app", "user_id": "u1", "state": None, "create_time": now, "update_time": now}
    driver.select.return_value = [row]
    assert store.list_sessions("app") == [{**row, "state": {}}]
    assert driver.select.call_args.args[1] == ["app"]

    bad_config, _ = _store_config(monkeypatch, {"adk": {"session_table": "a.b.c.d"}})
    with pytest.raises(ValueError, match="table name"):
        DatabricksADKStore(bad_config)
