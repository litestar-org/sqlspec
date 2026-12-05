"""Databricks lock-free event queue store and runtime hint contracts."""

import datetime as dt
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock

import pytest
import sqlglot

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.events import DatabricksEventQueueStore
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventMessage, EventRuntimeHints, SyncTableEventQueue
from sqlspec.utils.adapters import resolve_extension_store_class


def _store_config(
    monkeypatch: pytest.MonkeyPatch, extension_config: dict[str, Any] | None = None
) -> tuple[DatabricksConfig, MagicMock]:
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "example.cloud.databricks.com",
            "http_path": "/sql/1.0/warehouses/test-warehouse",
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


def test_events_store_resolution_and_runtime_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _ = _store_config(monkeypatch, {"events": {"queue_table": "app_events", "backend": "poll_queue"}})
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
    monkeypatch: pytest.MonkeyPatch, queue_table: str, expected_schema: str | None, expected_table: str
) -> None:
    config, _ = _store_config(monkeypatch, {"events": {"queue_table": queue_table, "backend": "poll_queue"}})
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
def test_events_store_retry_safe_drops(monkeypatch: pytest.MonkeyPatch, queue_table: str) -> None:
    config, _ = _store_config(monkeypatch, {"events": {"queue_table": queue_table}})
    store = DatabricksEventQueueStore(config)
    assert store.drop_statements() == [f"DROP TABLE IF EXISTS {queue_table}"]
    assert [drop.statement for drop in store.downgrade_drops()] == [f"DROP TABLE IF EXISTS {queue_table}"]


def test_events_queue_publish_and_batch_use_standard_values_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    queue = SyncTableEventQueue(config)
    event_id = queue.publish("jobs", {"task": "sync"}, {"trace": "abc"})
    statement = driver.execute.call_args.args[0]
    assert "INSERT INTO sqlspec_event_queue (" in statement.sql
    assert ") VALUES (" in statement.sql
    assert "PARSE_JSON" not in statement.sql.upper()
    compiled_sql, parameters = statement.compile()
    assert "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)" in compiled_sql
    assert len(parameters) == 9
    assert parameters[0] == event_id
    assert parameters[1] == "jobs"
    assert parameters[4] == "pending"
    assert parameters[7] == 0
    assert len(event_id) == 32

    ids = queue.publish_many([("jobs", {"n": 1}, {"trace": "one"}), ("jobs", {"n": 2}, None)])
    assert len(ids) == 2
    batch_sql, batch_records = driver.execute_many.call_args.args
    assert ") VALUES (" in str(batch_sql)
    assert "PARSE_JSON" not in str(batch_sql).upper()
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
    monkeypatch: pytest.MonkeyPatch, payload: object, metadata: object, expected_metadata: dict[str, Any] | None
) -> None:
    config, driver = _store_config(monkeypatch)
    now = dt.datetime.now(dt.UTC)
    driver.select_one_or_none.return_value = {
        "event_id": "e1",
        "channel": "jobs",
        "payload_json": payload,
        "metadata_json": metadata,
        "attempts": 0,
        "available_at": now,
        "lease_expires_at": None,
        "created_at": now,
    }
    event = SyncTableEventQueue(config).dequeue("jobs")
    select_statement = driver.select_one_or_none.call_args.args[0]
    assert "FOR UPDATE" not in select_statement.sql.upper()
    assert "SKIP LOCKED" not in select_statement.sql.upper()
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
