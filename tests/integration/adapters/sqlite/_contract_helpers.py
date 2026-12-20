"""SQLite-owned dialect contract helpers and extra-assertion registrations."""

import sqlite3
from collections.abc import Mapping
from typing import cast

import pytest

from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncConfigFactory,
    AsyncContractDriver,
    SyncConfigFactory,
    SyncContractDriver,
    _arrow_spec_table,
    _async_drop_table,
    register_async_connect_time_settings_verifier,
    register_async_extra_assertion,
    register_sync_connect_time_settings_verifier,
    register_sync_extra_assertion,
)
from tests.integration.adapters._shared.behaviors.arrow import ARROW_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.streaming import _STREAMING_SCOPE
from tests.integration.adapters._shared.behaviors.types import DRIVER_FEATURES_SCOPE


def _assert_sqlite_stream_arraysize(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        next(iter(stream))
        assert stream._source._cursor.arraysize == 10  # pyright: ignore[reportPrivateUsage]
    finally:
        stream.close()


async def _assert_aiosqlite_stream_arraysize(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        await anext(aiter(stream))
        assert stream._source._cursor.arraysize == 10  # pyright: ignore[reportPrivateUsage]
    finally:
        await stream.aclose()


def _native_sqlite_foreign_keys_default() -> int:
    connection = sqlite3.connect(":memory:")
    try:
        row = connection.execute("PRAGMA foreign_keys").fetchone()
        assert row is not None
        return cast("int", row[0])
    finally:
        connection.close()


_SQLITE_PRAGMA_NAMES = ("foreign_keys", "busy_timeout", "cache_size", "journal_mode", "synchronous", "temp_store")


def _normalized_sqlite_pragma_value(name: str, value: object) -> object:
    return str(value).lower() if name == "journal_mode" else value


def _assert_sqlite_pragma_profiles(
    file_profile: "Mapping[str, object]", memory_profile: "Mapping[str, object]"
) -> None:
    native_foreign_keys = _native_sqlite_foreign_keys_default()
    assert {name: file_profile[name] for name in ("foreign_keys", "busy_timeout", "journal_mode", "synchronous")} == {
        "foreign_keys": native_foreign_keys,
        "busy_timeout": 5000,
        "journal_mode": "wal",
        "synchronous": 1,
    }
    assert memory_profile == {
        "foreign_keys": native_foreign_keys,
        "busy_timeout": 5000,
        "cache_size": -16000,
        "journal_mode": "memory",
        "synchronous": 0,
        "temp_store": 2,
    }


def _sqlite_arrow_type_ddl(table: str) -> "tuple[str, str]":
    create = f"CREATE TABLE {table} (id INTEGER, name TEXT, price REAL, created_at TEXT, is_active INTEGER)"
    insert = (
        f"INSERT INTO {table} VALUES (1, 'Item 1', 19.99, '2025-01-01 10:00:00', 1), "
        f"(2, 'Item 2', 29.99, '2025-01-02 15:30:00', 0)"
    )
    return create, insert


async def _sqlite_arrow_specifics(driver: object, case: DriverCase) -> None:
    """Fold SQLite Arrow type preservation + JSON-as-text handling."""
    pytest.importorskip("pandas")
    from pandas.api.types import is_string_dtype

    async_driver = cast("AsyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    await _async_drop_table(async_driver, types_table)
    create, insert = _sqlite_arrow_type_ddl(types_table)
    await async_driver.execute(create)
    await async_driver.execute(insert)
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
        assert is_string_dtype(df["name"])
        assert df["is_active"].dtype in (int, "int64", "Int64")
    finally:
        await _async_drop_table(async_driver, types_table)

    json_table = _arrow_spec_table(case, "json")
    await _async_drop_table(async_driver, json_table)
    await async_driver.execute(f"CREATE TABLE {json_table} (id INTEGER, data TEXT)")
    await async_driver.execute(
        f"""INSERT INTO {json_table} VALUES (1, '{{"name": "Alice"}}'), (2, '{{"name": "Bob"}}')"""
    )
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {json_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
        assert isinstance(df["data"].iloc[0], str)
        assert "Alice" in df["data"].iloc[0]
    finally:
        await _async_drop_table(async_driver, json_table)


def _sqlite_connect_time_settings_sync(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert a fresh SQLite file and memory connection receive the converged PRAGMA profiles."""
    assert case.id == "sqlite-sync"
    profiles: list[dict[str, object]] = []
    for connection_overrides in (None, {"database": ":memory:"}):
        config = make_config(connection_overrides=connection_overrides)
        try:
            with config.provide_session() as driver:
                profiles.append({
                    name: _normalized_sqlite_pragma_value(name, driver.select_value(f"PRAGMA {name}"))
                    for name in _SQLITE_PRAGMA_NAMES
                })
        finally:
            config.close_pool()
    _assert_sqlite_pragma_profiles(*profiles)


async def _aiosqlite_connect_time_settings_async(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Assert fresh aiosqlite file and memory connections receive the converged PRAGMA profiles."""
    assert case.id == "aiosqlite-async"
    profiles: list[dict[str, object]] = []
    for connection_overrides in (None, {"database": ":memory:"}):
        config = make_config(connection_overrides=connection_overrides)
        try:
            async with config.provide_session() as driver:
                profiles.append({
                    name: _normalized_sqlite_pragma_value(name, await driver.select_value(f"PRAGMA {name}"))
                    for name in _SQLITE_PRAGMA_NAMES
                })
        finally:
            await config.close_pool()
    _assert_sqlite_pragma_profiles(*profiles)


async def _aiosqlite_attach_and_extensions(driver: object, case: DriverCase) -> None:
    """Fold aiosqlite PRAGMA, sqlite_version, JSON extension, and ATTACH DATABASE behavior."""
    from sqlspec import SQLResult
    from sqlspec.core import StatementConfig

    async_driver = cast("AsyncContractDriver", driver)
    pragma_result = await async_driver.execute("PRAGMA user_version")
    assert isinstance(pragma_result, SQLResult)
    assert pragma_result.data is not None

    sqlite_result = await async_driver.execute("SELECT sqlite_version() AS version")
    assert sqlite_result.get_data()[0]["version"] is not None

    try:
        json_result = await async_driver.execute("SELECT json('{}') AS json_test")
        assert json_result.data is not None
    except Exception:
        pass

    non_strict_config = StatementConfig(enable_parsing=False, enable_validation=False)
    await async_driver.execute("ATTACH DATABASE ':memory:' AS temp_db", statement_config=non_strict_config)
    try:
        await async_driver.execute(
            "CREATE TABLE temp_db.temp_table (id INTEGER, name TEXT)", statement_config=non_strict_config
        )
        await async_driver.execute(
            "INSERT INTO temp_db.temp_table VALUES (1, 'temp')", statement_config=non_strict_config
        )
        temp_result = await async_driver.execute("SELECT * FROM temp_db.temp_table")
        assert temp_result.get_data() == [{"id": 1, "name": "temp"}]
    finally:
        await async_driver.commit()
        await async_driver.execute("DETACH DATABASE temp_db", statement_config=non_strict_config)


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register SQLite-owned extra assertions and dialect hooks once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_connect_time_settings_verifier("sqlite-sync", _sqlite_connect_time_settings_sync)
    register_async_connect_time_settings_verifier("aiosqlite-async", _aiosqlite_connect_time_settings_async)
    register_sync_extra_assertion("streaming_native:sqlite", _STREAMING_SCOPE, _assert_sqlite_stream_arraysize)
    register_async_extra_assertion("streaming_native:aiosqlite", _STREAMING_SCOPE, _assert_aiosqlite_stream_arraysize)
    register_async_extra_assertion("arrow_specifics:sqlite", ARROW_SPECIFICS_SCOPE, _sqlite_arrow_specifics)
    register_async_extra_assertion(
        "driver_features:aiosqlite_attach", DRIVER_FEATURES_SCOPE, _aiosqlite_attach_and_extensions
    )


__all__ = ("register_contract_helpers",)
