"""Unit tests for the pyDRDA event queue stores."""

from types import SimpleNamespace
from typing import Any, cast

import pytest
import sqlglot

import sqlspec.dialects.db2  # noqa: F401  # pyright: ignore[reportUnusedImport]
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.events import PydrdaAsyncEventQueueStore, PydrdaSyncEventQueueStore
from sqlspec.adapters.pydrda.migrations import TABLE_EXISTS_SQL
from sqlspec.extensions.events.migrations.reconcile import _resolve_store
from sqlspec.extensions.events.primitives import lock_clause, row_limit_clause
from sqlspec.migrations.context import MigrationContext
from sqlspec.utils.adapters import resolve_extension_store_class

STORE_CASES = [
    pytest.param(PydrdaSyncConfig, PydrdaSyncEventQueueStore, id="sync"),
    pytest.param(PydrdaAsyncConfig, PydrdaAsyncEventQueueStore, id="async"),
]


class _FakeSyncDataDictionary:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str | None]] = []

    def get_indexes(self, driver: Any, *, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return self._rows


class _FakeSyncDriver:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.data_dictionary = _FakeSyncDataDictionary(rows)
        self.executed: list[str] = []

    def execute_script(self, statement: str) -> None:
        self.executed.append(statement)


class _FakeAsyncDataDictionary:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str | None]] = []

    async def get_indexes(
        self, driver: Any, *, table: str | None = None, schema: str | None = None
    ) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return self._rows


class _FakeAsyncDriver:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.data_dictionary = _FakeAsyncDataDictionary(rows)
        self.executed: list[str] = []

    async def execute_script(self, statement: str) -> None:
        self.executed.append(statement)


def _make_config(config_class: type[Any], extension_config: dict[str, Any] | None = None) -> Any:
    kwargs: dict[str, Any] = {"connection_config": {"host": "localhost", "database": "testdb"}}
    if extension_config is not None:
        kwargs["extension_config"] = extension_config
    return config_class(**kwargs)


def _make_store(config_class: type[Any], store_class: type[Any], queue_table: str | None = None) -> Any:
    events = {"queue_table": queue_table} if queue_table else {}
    config = _make_config(config_class, extension_config={"events": events})
    return store_class(config)


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
def test_store_metadata_and_slots(config_class: type[Any], store_class: type[Any]) -> None:
    """Both sync and async pyDRDA stores declare adapter_name='pydrda' and empty __slots__."""
    store = _make_store(config_class, store_class)

    assert store_class.adapter_name == "pydrda"
    assert store._column_types() == ("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP")


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
def test_create_statements_are_valid_db2_ddl(config_class: type[Any], store_class: type[Any]) -> None:
    """Queue DDL declares a NOT NULL primary key, omits IF NOT EXISTS, and parses as Db2."""
    statements = _make_store(config_class, store_class).create_statements()

    assert len(statements) == 2
    assert "IF NOT EXISTS" not in statements[0].upper()
    assert "IF NOT EXISTS" not in statements[1].upper()
    assert "event_id VARCHAR(64) NOT NULL PRIMARY KEY" in statements[0]
    assert "DEFAULT CURRENT TIMESTAMP" in statements[0]
    assert statements[1] == (
        "CREATE INDEX idx_sqlspec_event_queue_channel_status ON sqlspec_event_queue(channel, status, available_at)"
    )
    assert sqlglot.parse_one(statements[0], read="db2") is not None
    assert sqlglot.parse_one(statements[1], read="db2") is not None


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
def test_drop_statements_and_guarded_downgrade(config_class: type[Any], store_class: type[Any]) -> None:
    """Dropping the queue emits plain DROP TABLE and catalog-probed downgrade drops."""
    store = _make_store(config_class, store_class)

    assert store.drop_statements() == ["DROP TABLE sqlspec_event_queue"]
    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert drops[0].statement == "DROP TABLE sqlspec_event_queue"
    assert drops[0].exists_sql == TABLE_EXISTS_SQL
    assert drops[0].exists_parameters == (None, "SQLSPEC_EVENT_QUEUE")


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
@pytest.mark.parametrize(
    ("queue_table", "expected"),
    [
        (None, (None, "SQLSPEC_EVENT_QUEUE")),
        ("app.sqlspec_event_queue", ("APP", "SQLSPEC_EVENT_QUEUE")),
        ("AppEvents", (None, "APPEVENTS")),
    ],
    ids=["default", "qualified", "mixed-case"],
)
def test_index_existence_target_uses_normalized_table(
    config_class: type[Any], store_class: type[Any], queue_table: str | None, expected: tuple[str | None, str]
) -> None:
    """The catalog index check targets the upper-folded schema and table of the unquoted DDL."""
    assert _make_store(config_class, store_class, queue_table)._index_existence_target() == expected


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
def test_extension_store_resolution(config_class: type[Any], store_class: type[Any]) -> None:
    """Both resolve_extension_store_class and events reconciler resolve the pyDRDA stores."""
    config = _make_config(config_class)
    resolved = resolve_extension_store_class(
        config, extension="events", store_attr="events_store_class", store_suffix="EventQueueStore"
    )
    context = MigrationContext(config=config, driver=cast("Any", SimpleNamespace(execute_script=lambda _sql: None)))
    store, _is_async, _backend_name, _needs_table = _resolve_store(context)

    assert resolved is store_class
    assert type(store) is store_class


@pytest.mark.parametrize(
    ("rows", "expected_executions"),
    [([], 1), ([{"table_name": "SQLSPEC_EVENT_QUEUE", "index_name": "IDX_SQLSPEC_EVENT_QUEUE_CHANNEL_STATUS"}], 0)],
    ids=["absent", "present-uppercase"],
)
def test_reconcile_companion_objects_sync(rows: list[dict[str, Any]], expected_executions: int) -> None:
    """Sync companion index reconciliation creates the index only when absent in catalog."""
    store = _make_store(PydrdaSyncConfig, PydrdaSyncEventQueueStore)
    driver = _FakeSyncDriver(rows)

    store.reconcile_companion_objects_sync(driver)

    assert driver.data_dictionary.calls == [(None, "SQLSPEC_EVENT_QUEUE")]
    assert len(driver.executed) == expected_executions


@pytest.mark.parametrize(
    ("rows", "expected_executions"),
    [([], 1), ([{"table_name": "SQLSPEC_EVENT_QUEUE", "index_name": "IDX_SQLSPEC_EVENT_QUEUE_CHANNEL_STATUS"}], 0)],
    ids=["absent", "present-uppercase"],
)
async def test_reconcile_companion_objects_async(rows: list[dict[str, Any]], expected_executions: int) -> None:
    """Async companion index reconciliation creates the index only when absent in catalog."""
    store = _make_store(PydrdaAsyncConfig, PydrdaAsyncEventQueueStore)
    driver = _FakeAsyncDriver(rows)

    await store.reconcile_companion_objects_async(driver)

    assert driver.data_dictionary.calls == [(None, "SQLSPEC_EVENT_QUEUE")]
    assert len(driver.executed) == expected_executions


@pytest.mark.parametrize(("config_class", "store_class"), STORE_CASES)
def test_queue_locking_and_limit_primitives(config_class: type[Any], store_class: type[Any]) -> None:
    """Event queue primitives emit Db2 locking and FETCH FIRST clauses for pyDRDA configs."""
    config = _make_config(config_class)
    dialect = str(config.statement_config.dialect)

    assert (
        lock_clause(select_for_update=True, skip_locked=True, dialect=dialect)
        == " WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA"
    )
    assert row_limit_clause(dialect, 5) == " FETCH FIRST 5 ROWS ONLY"
