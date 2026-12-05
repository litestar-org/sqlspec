"""Databricks built-in extension schema reconciliation and downgrade tests."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any, cast

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKMemoryStore, DatabricksADKStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.driver import DatabricksDriver
from sqlspec.adapters.databricks.events import DatabricksEventQueueStore
from sqlspec.adapters.databricks.litestar import DatabricksStore
from sqlspec.extensions.adk.migrations import reconcile as adk_reconcile
from sqlspec.extensions.events.migrations import reconcile as events_reconcile
from sqlspec.extensions.litestar.migrations import reconcile as litestar_reconcile
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.utils import validate_builtin_reconcile_adapter
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake


class _RecordingPoolFake:
    """Minimal pool fake exposing get_connection() for DatabricksConfig."""

    def __init__(self, connection: DatabricksConnectionFake) -> None:
        self.connection = connection

    @contextmanager
    def get_connection(self) -> Generator[DatabricksConnectionFake, None, None]:
        yield self.connection

    def close(self) -> None:
        self.connection.close()


@pytest.mark.parametrize(
    "extension_config",
    [
        pytest.param(None, id="default-empty"),
        pytest.param({"events": {}, "litestar": {}, "adk": {"enable_memory": True}}, id="configured"),
    ],
)
def test_validate_builtin_reconcile_adapter_accepts_databricks(extension_config: dict[str, Any] | None) -> None:
    """Databricks configurations pass built-in extension reconciler validation."""
    config = DatabricksConfig() if extension_config is None else _make_config(extension_config)[0]
    assert validate_builtin_reconcile_adapter(config) == "databricks"


def test_databricks_extension_downgrade_drops_are_retry_safe() -> None:
    """All four Databricks extension stores emit retry-safe DROP TABLE IF EXISTS drops."""
    config, _ = _make_config({"adk": {"enable_memory": True}, "litestar": {}, "events": {}})
    drops = [
        drop.statement
        for store in (
            DatabricksADKStore(config),
            DatabricksADKMemoryStore(config),
            DatabricksStore(config),
            DatabricksEventQueueStore(config),
        )
        for drop in store.downgrade_drops()
    ]

    assert len(drops) == 8
    assert all(statement.startswith("DROP TABLE IF EXISTS ") for statement in drops)
    assert drops == [
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS adk_event",
        "DROP TABLE IF EXISTS adk_session",
        "DROP TABLE IF EXISTS adk_memory",
        "DROP TABLE IF EXISTS litestar_session",
        "DROP TABLE IF EXISTS sqlspec_event_queue",
    ]


@pytest.mark.parametrize(
    ("reconcile_fn", "downgrade_fn", "extension_config", "expected_tables", "expected_drops"),
    [
        pytest.param(
            events_reconcile.reconcile,
            events_reconcile.downgrade,
            {"events": {}},
            ("sqlspec_event_queue",),
            ["DROP TABLE IF EXISTS sqlspec_event_queue"],
            id="events",
        ),
        pytest.param(
            litestar_reconcile.reconcile,
            litestar_reconcile.downgrade,
            {"litestar": {}},
            ("litestar_session",),
            ["DROP TABLE IF EXISTS litestar_session"],
            id="litestar",
        ),
        pytest.param(
            adk_reconcile.reconcile,
            adk_reconcile.downgrade,
            {"adk": {"enable_memory": True}},
            ("adk_session", "adk_event", "adk_app_state", "adk_user_state", "adk_internal_metadata", "adk_memory"),
            [
                "DROP TABLE IF EXISTS adk_memory",
                "DROP TABLE IF EXISTS adk_internal_metadata",
                "DROP TABLE IF EXISTS adk_user_state",
                "DROP TABLE IF EXISTS adk_app_state",
                "DROP TABLE IF EXISTS adk_event",
                "DROP TABLE IF EXISTS adk_session",
            ],
            id="adk",
        ),
    ],
)
def test_databricks_extension_reconcile_and_downgrade_without_inner_commits(
    reconcile_fn: Callable[[MigrationContext], Any],
    downgrade_fn: Callable[[MigrationContext], Any],
    extension_config: dict[str, Any],
    expected_tables: tuple[str, ...],
    expected_drops: list[str],
) -> None:
    """Built-in extension reconcilers create and drop Databricks tables without inner commits."""
    config, conn = _make_config(extension_config)
    driver = DatabricksDriver(conn, statement_config=config.statement_config, driver_features=config.driver_features)
    context = MigrationContext(config=config, dialect="databricks", driver=driver)

    assert reconcile_fn(context) is None

    created = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS ")]
    assert len(created) == len(expected_tables)
    for table_name, statement in zip(expected_tables, created, strict=True):
        assert f"CREATE TABLE IF NOT EXISTS {table_name} " in statement
    assert conn.commits == 0

    conn.calls.clear()

    assert downgrade_fn(context) is None

    dropped = [sql for sql, _, _ in conn.calls]
    assert dropped == expected_drops
    assert all(statement.startswith("DROP TABLE IF EXISTS ") for statement in dropped)
    assert conn.commits == 0


def test_databricks_all_extensions_reconcile_and_downgrade_all_eight_tables() -> None:
    """Running events, litestar, and ADK reconcilers manages all 8 Databricks tables cleanly."""
    config, conn = _make_config({"events": {}, "litestar": {}, "adk": {"enable_memory": True}})
    driver = DatabricksDriver(conn, statement_config=config.statement_config, driver_features=config.driver_features)
    context = MigrationContext(config=config, dialect="databricks", driver=driver)

    for module in (events_reconcile, litestar_reconcile, adk_reconcile):
        assert module.reconcile(context) is None

    created = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS ")]
    assert len(created) == 8
    assert conn.commits == 0

    conn.calls.clear()

    for module in (events_reconcile, litestar_reconcile, adk_reconcile):
        assert module.downgrade(context) is None

    dropped = [sql for sql, _, _ in conn.calls]
    assert dropped == [
        "DROP TABLE IF EXISTS sqlspec_event_queue",
        "DROP TABLE IF EXISTS litestar_session",
        "DROP TABLE IF EXISTS adk_memory",
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS adk_event",
        "DROP TABLE IF EXISTS adk_session",
    ]
    assert conn.commits == 0


def test_databricks_reconcile_introspection_honors_named_paramstyle() -> None:
    """Reconcile introspection queries compile to named parameters when paramstyle='named'."""
    config, conn = _make_config({"events": {}}, paramstyle="named")
    driver = DatabricksDriver(conn, statement_config=config.statement_config, driver_features=config.driver_features)
    context = MigrationContext(config=config, dialect="databricks", driver=driver)

    assert events_reconcile.reconcile(context) is None

    table_queries = [
        (sql, params) for sql, params, _ in conn.calls if "system.information_schema.tables" in sql.lower()
    ]
    assert len(table_queries) == 1
    assert "?" not in table_queries[0][0]
    assert ":catalog_name" in table_queries[0][0]
    assert isinstance(table_queries[0][1], dict)


def _make_config(
    extension_config: dict[str, Any] | None = None, *, paramstyle: str | None = None
) -> tuple[DatabricksConfig, DatabricksConnectionFake]:
    conn = DatabricksConnectionFake(ignore_transactions=False)
    connection_config: dict[str, Any] = {
        "server_hostname": "workspace.cloud.databricks.com",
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
