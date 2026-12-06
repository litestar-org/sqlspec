"""Adapter migration trackers emit the migration.track records that the base tracker emits."""

import logging
from inspect import isawaitable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

_TRACKERS = [
    ("sqlspec.adapters.sybase.migrations", "SybaseSyncMigrationTracker"),
    ("sqlspec.adapters.sqlanywhere.migrations", "SqlanywhereSyncMigrationTracker"),
    ("sqlspec.adapters.pymssql.migrations", "PymssqlSyncMigrationTracker"),
    ("sqlspec.adapters.mssql_python.migrations", "MssqlPythonSyncMigrationTracker"),
    ("sqlspec.adapters.oracledb.migrations", "OracleSyncMigrationTracker"),
    ("sqlspec.adapters.oracledb.migrations", "OracleAsyncMigrationTracker"),
]


def _driver(is_async: bool, *, rows_affected: int = 1) -> Any:
    sequence_result = MagicMock()
    sequence_result.data = [{"next_seq": 1}]
    sequence_result.rows_affected = rows_affected
    sequence_result.get_data.return_value = [{"next_seq": 1}]
    driver = MagicMock()
    if is_async:
        driver.execute = AsyncMock(return_value=sequence_result)
        driver.commit = AsyncMock()
    else:
        driver.execute.return_value = sequence_result
    return driver


def _track_operations(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.__dict__["extra_fields"]["operation"]
        for record in caplog.records
        if record.name == "sqlspec.migrations.tracker" and record.getMessage() == "migration.track"
    ]


@pytest.mark.anyio
@pytest.mark.parametrize(("module_name", "class_name"), _TRACKERS, ids=[name for _, name in _TRACKERS])
async def test_record_migration_emits_track_record(
    module_name: str, class_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    tracker = getattr(pytest.importorskip(module_name), class_name)()
    driver = _driver(class_name.startswith("OracleAsync"))
    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")

    result = tracker.record_migration(driver, "0001", "init", 5, "checksum")
    if isawaitable(result):
        await result

    assert _track_operations(caplog) == ["record"]


@pytest.mark.anyio
@pytest.mark.parametrize("class_name", ["OracleSyncMigrationTracker", "OracleAsyncMigrationTracker"])
async def test_oracle_remove_migration_emits_track_record(class_name: str, caplog: pytest.LogCaptureFixture) -> None:
    tracker = getattr(pytest.importorskip("sqlspec.adapters.oracledb.migrations"), class_name)()
    driver = _driver(class_name.startswith("OracleAsync"))
    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")

    result = tracker.remove_migration(driver, "0001")
    if isawaitable(result):
        await result

    assert _track_operations(caplog) == ["remove"]


@pytest.mark.anyio
@pytest.mark.parametrize("class_name", ["OracleSyncMigrationTracker", "OracleAsyncMigrationTracker"])
async def test_oracle_update_version_record_emits_track_record(
    class_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    tracker = getattr(pytest.importorskip("sqlspec.adapters.oracledb.migrations"), class_name)()
    driver = _driver(class_name.startswith("OracleAsync"), rows_affected=1)
    caplog.set_level(logging.INFO, logger="sqlspec.migrations.tracker")

    result = tracker.update_version_record(driver, "20260101000000", "0001")
    if isawaitable(result):
        await result

    assert _track_operations(caplog) == ["version_update"]


@pytest.mark.anyio
@pytest.mark.parametrize("class_name", ["OracleSyncMigrationTracker", "OracleAsyncMigrationTracker"])
async def test_oracle_update_version_record_already_updated_skips_track_record(
    class_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    tracker = getattr(pytest.importorskip("sqlspec.adapters.oracledb.migrations"), class_name)()
    driver = _driver(class_name.startswith("OracleAsync"), rows_affected=0)
    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")

    result = tracker.update_version_record(driver, "20260101000000", "0001", applied_versions={"0001"})
    if isawaitable(result):
        await result

    assert _track_operations(caplog) == []
