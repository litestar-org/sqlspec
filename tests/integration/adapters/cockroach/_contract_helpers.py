"""CockroachDB-owned dialect contract helpers and extra-assertion registrations."""

from typing import cast

import pytest

from sqlspec.utils.serializers import to_json
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _async_drop_table,
    _pc_table,
    _sync_drop_table,
    register_async_extra_assertion,
    register_sync_extra_assertion,
)
from tests.integration.adapters._shared.behaviors.types import PARAM_CODECS_SCOPE


async def _cockroach_asyncpg_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold CockroachDB asyncpg params: SERIAL RETURNING round-trip, native dict->JSONB, float, count-mismatch."""
    import math

    async_driver = cast("AsyncContractDriver", driver)

    items = _pc_table(case, "items")
    await _async_drop_table(async_driver, items)
    await async_driver.execute(
        f"CREATE TABLE {items} (id SERIAL PRIMARY KEY, name STRING NOT NULL, value INT DEFAULT 0, description STRING)"
    )
    await async_driver.commit()
    try:
        inserted = await async_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?) RETURNING id",
            "serial-native",
            500,
            "Inserted with native numeric parameters",
        )
        record_id = inserted.get_data()[0]["id"]
        await async_driver.commit()
        assert isinstance(record_id, int)
        fetched = await async_driver.execute(f"SELECT name, value FROM {items} WHERE id = ?", record_id)
        assert fetched.get_data() == [{"name": "serial-native", "value": 500}]
    finally:
        await _async_drop_table(async_driver, items)

    jsonb = _pc_table(case, "jsonb")
    await _async_drop_table(async_driver, jsonb)
    await async_driver.execute(
        f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name STRING, metadata JSONB, config JSONB)"
    )
    await async_driver.commit()
    try:
        row = await async_driver.execute(
            f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
            "json-test",
            {"score": 100, "active": True},
            None,
        )
        await async_driver.commit()
        assert row.get_data() == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        await _async_drop_table(async_driver, jsonb)

    float_row = (await async_driver.execute("SELECT ?::FLOAT AS value", math.pi)).get_data()
    assert abs(float_row[0]["value"] - math.pi) < 0.001

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ?::STRING AS first, ?::INT AS second", None)


def _cockroach_psycopg_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold CockroachDB psycopg params: SERIAL RETURNING round-trip, serialized JSONB, count-mismatch (sync)."""
    sync_driver = cast("SyncContractDriver", driver)

    items = _pc_table(case, "items")
    _sync_drop_table(sync_driver, items)
    sync_driver.execute(
        f"CREATE TABLE {items} (id SERIAL PRIMARY KEY, name STRING NOT NULL, value INT DEFAULT 0, description STRING)"
    )
    sync_driver.commit()
    try:
        inserted = sync_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?) RETURNING id",
            "serial-native",
            500,
            "Inserted with native pyformat parameters",
        )
        record_id = inserted.get_data()[0]["id"]
        sync_driver.commit()
        assert isinstance(record_id, int)
        fetched = sync_driver.execute(f"SELECT name, value FROM {items} WHERE id = ?", record_id)
        assert fetched.get_data() == [{"name": "serial-native", "value": 500}]
    finally:
        _sync_drop_table(sync_driver, items)

    jsonb = _pc_table(case, "jsonb")
    _sync_drop_table(sync_driver, jsonb)
    sync_driver.execute(f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name STRING, metadata JSONB, config JSONB)")
    sync_driver.commit()
    try:
        row = sync_driver.execute(
            f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
            "json-test",
            to_json({"score": 100, "active": True}),
            None,
        )
        sync_driver.commit()
        assert row.get_data() == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        _sync_drop_table(sync_driver, jsonb)

    with pytest.raises(Exception):
        sync_driver.execute("SELECT ?::STRING AS first, ?::INT AS second", None)


async def _cockroach_psycopg_param_codecs_async(driver: object, case: DriverCase) -> None:
    """Fold CockroachDB psycopg params: SERIAL RETURNING round-trip, serialized JSONB, count-mismatch (async)."""
    async_driver = cast("AsyncContractDriver", driver)

    items = _pc_table(case, "items")
    await _async_drop_table(async_driver, items)
    await async_driver.execute(
        f"CREATE TABLE {items} (id SERIAL PRIMARY KEY, name STRING NOT NULL, value INT DEFAULT 0, description STRING)"
    )
    await async_driver.commit()
    try:
        inserted = await async_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?) RETURNING id",
            "serial-native",
            500,
            "Inserted with native pyformat parameters",
        )
        record_id = inserted.get_data()[0]["id"]
        await async_driver.commit()
        assert isinstance(record_id, int)
        fetched = await async_driver.execute(f"SELECT name, value FROM {items} WHERE id = ?", record_id)
        assert fetched.get_data() == [{"name": "serial-native", "value": 500}]
    finally:
        await _async_drop_table(async_driver, items)

    jsonb = _pc_table(case, "jsonb")
    await _async_drop_table(async_driver, jsonb)
    await async_driver.execute(
        f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name STRING, metadata JSONB, config JSONB)"
    )
    await async_driver.commit()
    try:
        row = await async_driver.execute(
            f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
            "json-test",
            to_json({"score": 100, "active": True}),
            None,
        )
        await async_driver.commit()
        assert row.get_data() == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        await _async_drop_table(async_driver, jsonb)

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ?::STRING AS first, ?::INT AS second", None)


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register CockroachDB-owned extra assertions once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_async_extra_assertion(
        "param_codecs:cockroach_asyncpg", PARAM_CODECS_SCOPE, _cockroach_asyncpg_param_codecs
    )
    register_sync_extra_assertion("param_codecs:cockroach_psycopg", PARAM_CODECS_SCOPE, _cockroach_psycopg_param_codecs)
    register_async_extra_assertion(
        "param_codecs:cockroach_psycopg", PARAM_CODECS_SCOPE, _cockroach_psycopg_param_codecs_async
    )


__all__ = ("register_contract_helpers",)
