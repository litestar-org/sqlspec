"""Databricks built-in extension schema reconciliation and downgrade tests."""

from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.databricks.adk import DatabricksADKMemoryStore, DatabricksADKStore
from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.events import DatabricksEventQueueStore
from sqlspec.adapters.databricks.litestar import DatabricksStore
from sqlspec.extensions.adk.migrations import reconcile as adk_reconcile
from sqlspec.extensions.events.migrations import reconcile as events_reconcile
from sqlspec.extensions.litestar.migrations import reconcile as litestar_reconcile
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.utils import validate_builtin_reconcile_adapter


@pytest.mark.parametrize(
    "extension_config",
    [
        pytest.param(None, id="default-empty"),
        pytest.param({"events": {}, "litestar": {}, "adk": {"enable_memory": True}}, id="configured"),
    ],
)
def test_validate_builtin_reconcile_adapter_accepts_databricks(extension_config: dict[str, Any] | None) -> None:
    """Databricks configurations pass built-in extension reconciler validation."""
    config = DatabricksConfig() if extension_config is None else _make_config(extension_config)
    assert validate_builtin_reconcile_adapter(config) == "databricks"


def test_databricks_extension_downgrade_drops_are_retry_safe() -> None:
    """All four Databricks extension stores emit retry-safe DROP TABLE IF EXISTS drops."""
    config = _make_config({"adk": {"enable_memory": True}, "litestar": {}, "events": {}})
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
    config = _make_config(extension_config)
    driver = _make_driver()
    context = MigrationContext(config=config, dialect="databricks", driver=driver)

    assert reconcile_fn(context) is None

    created = [call.args[0] for call in driver.execute_script.call_args_list]
    assert len(created) == len(expected_tables)
    assert all(statement.startswith("CREATE TABLE IF NOT EXISTS ") for statement in created)
    for table_name, statement in zip(expected_tables, created, strict=True):
        assert f"CREATE TABLE IF NOT EXISTS {table_name} " in statement
    driver.commit.assert_not_called()

    driver.execute_script.reset_mock()

    assert downgrade_fn(context) is None

    dropped = [call.args[0] for call in driver.execute_script.call_args_list]
    assert dropped == expected_drops
    assert all(statement.startswith("DROP TABLE IF EXISTS ") for statement in dropped)
    driver.commit.assert_not_called()


def test_databricks_all_extensions_reconcile_and_downgrade_all_eight_tables() -> None:
    """Running events, litestar, and ADK reconcilers manages all 8 Databricks tables cleanly."""
    config = _make_config({"events": {}, "litestar": {}, "adk": {"enable_memory": True}})
    driver = _make_driver()
    context = MigrationContext(config=config, dialect="databricks", driver=driver)

    for module in (events_reconcile, litestar_reconcile, adk_reconcile):
        assert module.reconcile(context) is None

    created = [call.args[0] for call in driver.execute_script.call_args_list]
    assert len(created) == 8
    assert all(statement.startswith("CREATE TABLE IF NOT EXISTS ") for statement in created)
    driver.commit.assert_not_called()

    driver.execute_script.reset_mock()

    for module in (events_reconcile, litestar_reconcile, adk_reconcile):
        assert module.downgrade(context) is None

    dropped = [call.args[0] for call in driver.execute_script.call_args_list]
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
    driver.commit.assert_not_called()


def _make_config(extension_config: dict[str, Any] | None = None) -> DatabricksConfig:
    return DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.cloud.databricks.com",
            "http_path": "/sql/1.0/warehouses/test-warehouse",
            "access_token": "test-token-placeholder",
        },
        extension_config=extension_config or {},
    )


def _make_driver() -> MagicMock:
    driver = MagicMock()
    driver.data_dictionary.get_tables.return_value = []
    driver.data_dictionary.get_columns.return_value = []
    driver.data_dictionary.get_indexes.return_value = []
    return driver
