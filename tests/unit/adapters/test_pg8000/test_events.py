"""Unit tests for pg8000 PostgreSQL storage parameter formatting and event queue store."""

from typing import Any, cast

import pytest

pytest.importorskip("pg8000")

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000 import events as pg8000_events
from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql
from sqlspec.adapters.pg8000.events import Pg8000EventQueueStore, Pg8000EventsConfig
from sqlspec.adapters.pg8000.events import store as pg8000_events_store
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.adapters import resolve_extension_store_class

__all__ = ()


class _RecordingDataDictionary:
    def __init__(self, indexes: list[dict[str, Any]] | None = None) -> None:
        self._indexes = indexes or []
        self.calls: list[tuple[str | None, str | None]] = []

    def get_indexes(self, _driver: Any, *, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return list(self._indexes)


class _RecordingSyncDriver:
    def __init__(self, indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _RecordingDataDictionary(indexes=indexes)
        self.executed_scripts: list[str] = []
        self.commit_calls = 0

    def execute_script(self, script: str) -> None:
        self.executed_scripts.append(script)

    def commit(self) -> None:
        self.commit_calls += 1


@pytest.mark.parametrize(
    ("settings", "kwargs", "expected"),
    [
        (None, {}, ""),
        ({}, {}, ""),
        ({"fillfactor": 10}, {}, " WITH (fillfactor = 10)"),
        ({"fillfactor": 80}, {}, " WITH (fillfactor = 80)"),
        ({"fillfactor": 100}, {}, " WITH (fillfactor = 100)"),
        (None, {"default_fillfactor": 75}, " WITH (fillfactor = 75)"),
        ({"fillfactor": 90}, {"default_fillfactor": 75}, " WITH (fillfactor = 90)"),
        (
            {"autovacuum_vacuum_scale_factor": 0.05, "autovacuum_analyze_scale_factor": 0.02},
            {"include_autovacuum": False},
            "",
        ),
        (
            {"autovacuum_vacuum_scale_factor": 0, "autovacuum_analyze_scale_factor": 1},
            {"include_autovacuum": True},
            " WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_analyze_scale_factor = 1)",
        ),
        (
            {"fillfactor": 70, "autovacuum_vacuum_scale_factor": 0.05, "autovacuum_analyze_scale_factor": 0.02},
            {"include_autovacuum": True},
            " WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        ),
        (
            None,
            {
                "include_autovacuum": True,
                "default_fillfactor": 80,
                "default_vacuum_scale": 0.05,
                "default_analyze_scale": 0.02,
            },
            " WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        ),
    ],
)
def test_build_postgres_storage_params_sql_valid_cases(
    settings: dict[str, object] | None, kwargs: dict[str, Any], expected: str
) -> None:
    """Verify valid fillfactor and autovacuum settings format PostgreSQL WITH clauses."""
    assert build_postgres_storage_params_sql(settings, **kwargs) == expected


@pytest.mark.parametrize(
    ("bad_fillfactor", "section"),
    [
        (9, "events"),
        (101, "events"),
        (0, "storage"),
        (-10, "litestar"),
        (70.5, "events"),
        ("80", "events"),
        (True, "events"),
        (False, "storage"),
    ],
)
def test_build_postgres_storage_params_sql_rejects_invalid_fillfactor(bad_fillfactor: Any, section: str) -> None:
    """Verify out-of-range, non-integer, and boolean fillfactor values raise ValueError."""
    with pytest.raises(
        ValueError, match=rf"extension_config\['{section}'\]\['fillfactor'\] must be an integer from 10 to 100"
    ):
        build_postgres_storage_params_sql({"fillfactor": bad_fillfactor}, section=section)


@pytest.mark.parametrize("key", ["autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor"])
@pytest.mark.parametrize("bad_value", [-0.01, 1.01, float("nan"), float("inf"), "0.05", True, False])
def test_build_postgres_storage_params_sql_rejects_invalid_autovacuum_scale(key: str, bad_value: Any) -> None:
    """Verify invalid or boolean autovacuum scale factors raise ValueError."""
    with pytest.raises(ValueError, match=rf"extension_config\['events'\]\['{key}'\] must be a number from 0 to 1"):
        build_postgres_storage_params_sql({key: bad_value}, include_autovacuum=True, section="events")


def test_events_module_exports_and_store_metadata() -> None:
    """Verify events package exports, TypedDict keys, slots, and adapter_name metadata."""
    expected_exports = ("Pg8000EventQueueStore", "Pg8000EventsConfig")
    assert pg8000_events.__all__ == expected_exports
    assert pg8000_events_store.__all__ == expected_exports
    assert Pg8000EventQueueStore.__slots__ == ()
    assert Pg8000EventQueueStore.adapter_name == "pg8000"
    assert {"fillfactor", "autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor"} <= set(
        Pg8000EventsConfig.__annotations__
    )
    assert "listener_queue_capacity" not in Pg8000EventsConfig.__annotations__
    assert {"fillfactor", "autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor"} <= (
        Pg8000EventQueueStore.extension_config_options
    )
    assert "listener_queue_capacity" not in Pg8000EventQueueStore.extension_config_options


@pytest.mark.parametrize(
    ("events_settings", "expected_table", "expected_index"),
    [
        ({}, "sqlspec_event_queue", "idx_sqlspec_event_queue_channel_status"),
        ({"queue_table": "custom_events"}, "custom_events", "idx_custom_events_channel_status"),
        ({"queue_table": "app.events_queue"}, "app.events_queue", "idx_app_events_queue_channel_status"),
    ],
)
def test_create_drop_and_downgrade_statements(
    events_settings: dict[str, Any], expected_table: str, expected_index: str
) -> None:
    """Verify create_statements, drop_statements, and downgrade_drops emit PostgreSQL DDL."""
    config = Pg8000Config(extension_config={"events": cast("Any", events_settings)})
    store = Pg8000EventQueueStore(config)

    create_stmts = store.create_statements()
    assert len(create_stmts) == 2
    table_ddl, index_ddl = create_stmts

    assert f"CREATE TABLE IF NOT EXISTS {expected_table} (" in table_ddl
    assert "payload_json JSONB NOT NULL" in table_ddl
    assert "metadata_json JSONB," in table_ddl
    assert "available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP" in table_ddl
    assert "lease_expires_at TIMESTAMPTZ," in table_ddl
    assert "created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP" in table_ddl
    assert "acknowledged_at TIMESTAMPTZ)" in table_ddl
    assert " WITH (" not in table_ddl

    assert (
        index_ddl == f"CREATE INDEX IF NOT EXISTS {expected_index} ON {expected_table}(channel, status, available_at)"
    )

    expected_drop = f"DROP TABLE IF EXISTS {expected_table}"
    assert store.drop_statements() == [expected_drop]
    assert store.downgrade_drops() == [DropStatement(expected_drop)]


@pytest.mark.parametrize(
    ("events_settings", "expected_clause"),
    [
        ({"fillfactor": 75}, " WITH (fillfactor = 75)"),
        (
            {"fillfactor": 80, "autovacuum_vacuum_scale_factor": 0.05, "autovacuum_analyze_scale_factor": 0.02},
            " WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        ),
        ({"autovacuum_vacuum_scale_factor": 0.1}, " WITH (autovacuum_vacuum_scale_factor = 0.1)"),
    ],
)
def test_storage_tuning_appends_with_clause(events_settings: dict[str, Any], expected_clause: str) -> None:
    """Verify configured fillfactor and autovacuum options append a PostgreSQL WITH clause."""
    config = Pg8000Config(extension_config={"events": cast("Any", events_settings)})
    store = Pg8000EventQueueStore(config)

    table_ddl = store.create_statements()[0]
    assert table_ddl.endswith(expected_clause)


@pytest.mark.parametrize(
    ("events_settings", "expected_error"),
    [
        ({"fillfactor": 5}, "fillfactor"),
        ({"fillfactor": 105}, "fillfactor"),
        ({"fillfactor": True}, "fillfactor"),
        ({"autovacuum_vacuum_scale_factor": 1.5}, "autovacuum_vacuum_scale_factor"),
        ({"autovacuum_vacuum_scale_factor": False}, "autovacuum_vacuum_scale_factor"),
        ({"autovacuum_analyze_scale_factor": -0.1}, "autovacuum_analyze_scale_factor"),
        ({"autovacuum_analyze_scale_factor": True}, "autovacuum_analyze_scale_factor"),
    ],
)
def test_invalid_storage_tuning_raises_value_error(events_settings: dict[str, Any], expected_error: str) -> None:
    """Verify out-of-range or boolean storage tuning options raise ValueError during DDL generation."""
    config = Pg8000Config(extension_config={"events": cast("Any", events_settings)})
    store = Pg8000EventQueueStore(config)

    with pytest.raises(ValueError, match=expected_error):
        store.create_statements()


@pytest.mark.parametrize("bad_settings", [{"listener_queue_capacity": 64}, {"unknown_pg8000_option": True}])
def test_unsupported_events_options_raise_improper_configuration(bad_settings: dict[str, Any]) -> None:
    """Verify listener_queue_capacity and unknown keys raise ImproperConfigurationError."""
    config = Pg8000Config(extension_config={"events": cast("Any", bad_settings)})

    with pytest.raises(ImproperConfigurationError, match="Unsupported events configuration key"):
        Pg8000EventQueueStore(config)


@pytest.mark.parametrize("target", [Pg8000Config(), Pg8000Config])
def test_resolve_extension_store_class_finds_pg8000_event_queue_store(target: object) -> None:
    """Verify resolve_extension_store_class resolves Pg8000EventQueueStore for Pg8000Config."""
    resolved = resolve_extension_store_class(
        target, extension="events", store_attr="events_store_class", store_suffix="EventQueueStore"
    )
    assert resolved is Pg8000EventQueueStore


def test_reconcile_companion_objects_sync_executes_idempotent_index_without_commit() -> None:
    """Verify reconcile_companion_objects_sync runs CREATE INDEX IF NOT EXISTS without committing."""
    config = Pg8000Config()
    store = Pg8000EventQueueStore(config)
    driver = _RecordingSyncDriver()

    store.reconcile_companion_objects_sync(driver)

    expected_index_sql = (
        "CREATE INDEX IF NOT EXISTS idx_sqlspec_event_queue_channel_status "
        "ON sqlspec_event_queue(channel, status, available_at)"
    )
    assert driver.executed_scripts == [expected_index_sql]
    assert driver.commit_calls == 0
    assert driver.data_dictionary.calls == []
    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "sqlspec_event_queue"
    assert len(targets[0].create_table.columns) == 10


def test_reconcile_companion_objects_sync_skips_when_catalog_reports_index_present() -> None:
    """Verify catalog-checked companion index reconciliation skips present indexes and avoids commits."""

    class _CatalogCheckedPg8000EventQueueStore(Pg8000EventQueueStore):
        __slots__ = ()

        def _index_existence_target(self) -> tuple[str | None, str] | None:
            return None, self.table_name

    config = Pg8000Config()
    store = _CatalogCheckedPg8000EventQueueStore(config)

    present_driver = _RecordingSyncDriver(
        indexes=[{"index_name": "idx_sqlspec_event_queue_channel_status", "table_name": "sqlspec_event_queue"}]
    )
    store.reconcile_companion_objects_sync(present_driver)
    assert present_driver.data_dictionary.calls == [(None, "sqlspec_event_queue")]
    assert present_driver.executed_scripts == []
    assert present_driver.commit_calls == 0

    missing_driver = _RecordingSyncDriver(indexes=[])
    store.reconcile_companion_objects_sync(missing_driver)
    assert missing_driver.data_dictionary.calls == [(None, "sqlspec_event_queue")]
    assert missing_driver.executed_scripts == [store.companion_index_statement()]
    assert missing_driver.commit_calls == 0
