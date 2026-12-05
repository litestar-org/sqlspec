"""Databricks lock-free event queue store and runtime hint contracts."""

import datetime as dt
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any, cast

import pytest
import sqlglot

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.events import DatabricksEventQueueStore
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventMessage, EventRuntimeHints, SyncTableEventQueue
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake, DatabricksCursorFake


class _StoreCursorFake(DatabricksCursorFake):
    """Recording cursor fake supporting scripted responses and auto-derived descriptions."""

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "_StoreCursorFake":
        super().execute(sql, parameters, **kwargs)
        conn = cast("_StoreConnectionFake", self.connection)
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
    """Recording connection fake with sequential outcome queue."""

    def __init__(self, *, ignore_transactions: bool = False) -> None:
        super().__init__(ignore_transactions=ignore_transactions)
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
        "server_hostname": "example.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/test-warehouse",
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


def test_events_store_resolution_and_runtime_hints() -> None:
    config, _ = _store_config({"events": {"queue_table": "app_events", "backend": "poll_queue"}})
    resolved = resolve_extension_store_class(
        config, extension="events", store_attr="events_store_class", store_suffix="EventQueueStore"
    )
    assert resolved is DatabricksEventQueueStore
    assert DatabricksEventQueueStore.adapter_name == "databricks"
    assert DatabricksEventQueueStore.dialect == "databricks"
    assert DatabricksConfig().get_event_runtime_hints() == EventRuntimeHints(
        poll_interval=2.0, lease_seconds=60, retention_seconds=172_800, select_for_update=False, skip_locked=False
    )


@pytest.mark.parametrize(
    ("queue_table", "expected_schema", "expected_table"),
    [
        pytest.param("sqlspec_event_queue", None, "sqlspec_event_queue", id="default"),
        pytest.param("app_events", None, "app_events", id="custom"),
        pytest.param("analytics.app_events", "analytics", "app_events", id="schema-qualified"),
    ],
)
def test_events_store_delta_ddl_and_schema_target(
    queue_table: str, expected_schema: str | None, expected_table: str
) -> None:
    config, _ = _store_config({"events": {"queue_table": queue_table, "backend": "poll_queue"}})
    store = DatabricksEventQueueStore(config)
    statements = store.create_statements()
    assert len(statements) == 1
    ddl = statements[0]
    assert ddl == (
        f"CREATE TABLE IF NOT EXISTS {queue_table} ("
        "event_id STRING NOT NULL PRIMARY KEY, "
        "channel STRING NOT NULL, "
        "payload_json STRING NOT NULL, "
        "metadata_json STRING, "
        "status STRING NOT NULL, "
        "available_at TIMESTAMP NOT NULL, "
        "lease_expires_at TIMESTAMP, "
        "attempts INT NOT NULL, "
        "created_at TIMESTAMP NOT NULL, "
        "acknowledged_at TIMESTAMP)"
    )
    assert "DEFAULT" not in ddl.upper()
    assert store.companion_index_statement() is None
    parsed = sqlglot.parse_one(ddl, read="databricks")
    assert parsed is not None
    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].schema == expected_schema
    assert targets[0].table_name == expected_table
    assert targets[0].create_statement == ddl


@pytest.mark.parametrize("queue_table", ["sqlspec_event_queue", "app_events"])
def test_events_store_retry_safe_drops(queue_table: str) -> None:
    config, _ = _store_config({"events": {"queue_table": queue_table}})
    store = DatabricksEventQueueStore(config)
    assert store.drop_statements() == [f"DROP TABLE IF EXISTS {queue_table}"]
    assert [drop.statement for drop in store.downgrade_drops()] == [f"DROP TABLE IF EXISTS {queue_table}"]


def test_events_queue_publish_and_batch_use_standard_values_insert() -> None:
    config, conn = _store_config()
    queue = SyncTableEventQueue(config)
    event_id = queue.publish("jobs", {"task": "sync"}, {"trace": "abc"})
    compiled_sql, parameters, _ = conn.calls[0]
    assert "INSERT INTO sqlspec_event_queue (" in compiled_sql
    assert "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)" in compiled_sql
    assert "PARSE_JSON" not in compiled_sql.upper()
    assert len(parameters) == 9
    assert parameters[0] == event_id
    assert parameters[1] == "jobs"
    assert parameters[4] == "pending"
    assert parameters[7] == 0
    assert len(event_id) == 32

    ids = queue.publish_many([("jobs", {"n": 1}, {"trace": "one"}), ("jobs", {"n": 2}, None)])
    assert len(ids) == 2
    batch_sql, batch_records, _ = conn.calls[1]
    assert ") VALUES (" in batch_sql
    assert "PARSE_JSON" not in batch_sql.upper()
    assert len(batch_records) == 2


@pytest.mark.parametrize(
    ("payload", "metadata", "expected_metadata"),
    [
        pytest.param('{"k":1}', None, None, id="json-string-no-metadata"),
        pytest.param('{"k":1}', '{"trace":"abc"}', {"trace": "abc"}, id="json-strings"),
        pytest.param({"k": 1}, {"trace": "abc"}, {"trace": "abc"}, id="decoded-dicts"),
    ],
)
def test_events_queue_dequeue_is_lock_free_and_hydrates_wire_shapes(
    payload: object, metadata: object, expected_metadata: dict[str, Any] | None
) -> None:
    config, conn = _store_config()
    now = dt.datetime.now(dt.UTC)
    conn.queue(
        lambda sql, _params: "FROM sqlspec_event_queue" in sql,
        {
            "rows": [
                {
                    "event_id": "e1",
                    "channel": "jobs",
                    "payload_json": payload,
                    "metadata_json": metadata,
                    "attempts": 0,
                    "available_at": now,
                    "lease_expires_at": None,
                    "created_at": now,
                }
            ]
        },
    )
    event = SyncTableEventQueue(config).dequeue("jobs")
    select_sql = conn.calls[0][0]
    assert "FOR UPDATE" not in select_sql.upper()
    assert "SKIP LOCKED" not in select_sql.upper()
    assert isinstance(event, EventMessage)
    assert event.event_id == "e1"
    assert event.payload == {"k": 1}
    assert event.metadata == expected_metadata
    assert event.attempts == 1
    assert isinstance(event.lease_expires_at, dt.datetime)


@pytest.mark.parametrize("unknown_key", ["unknown_key", "unsupported_option"])
def test_events_store_rejects_unknown_extension_option(unknown_key: str) -> None:
    config = DatabricksConfig(extension_config={"events": {unknown_key: 1}})
    with pytest.raises(ImproperConfigurationError, match=r"databricks"):
        DatabricksEventQueueStore(config)


def test_events_store_compiles_qmark_sql_to_named_params_through_driver() -> None:
    config, conn = _store_config(paramstyle="named")
    queue = SyncTableEventQueue(config)
    event_id = queue.publish("jobs", {"task": "sync"})
    insert_sql, insert_params, _ = conn.calls[-1]
    assert "?" not in insert_sql
    assert ":event_id" in insert_sql
    assert isinstance(insert_params, dict)
    assert insert_params["event_id"] == event_id
    assert insert_params["channel"] == "jobs"
