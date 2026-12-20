"""PostgreSQL-owned dialect contract helpers and extra-assertion registrations."""

from typing import Any, cast

import pytest

from sqlspec import SQLResult
from sqlspec.builder import Explain
from sqlspec.utils.serializers import to_json
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _arrow_spec_table,
    _as_json_obj,
    _async_drop_table,
    _em_table,
    _pc_table,
    _sync_drop_table,
    register_async_extra_assertion,
    register_sync_extra_assertion,
)
from tests.integration.adapters._shared.behaviors.arrow import ARROW_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.crud import EXECUTE_MANY_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.explain import (
    EXPLAIN_MODIFIERS_SCOPE,
    _assert_async_explain_artifacts,
    _assert_sync_explain_artifacts,
    _explain_select_sql,
)
from tests.integration.adapters._shared.behaviors.streaming import _STREAMING_SCOPE
from tests.integration.adapters._shared.behaviors.types import DRIVER_FEATURES_SCOPE, PARAM_CODECS_SCOPE


async def _assert_asyncpg_stream_transaction(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    connection = cast("Any", driver).connection
    was_in_transaction = connection.is_in_transaction()
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        first = await anext(aiter(stream))
        assert first["value"] == 0
        assert connection.is_in_transaction() is True
    finally:
        await stream.aclose()
    assert connection.is_in_transaction() is was_in_transaction
    assert int(cast("int", await async_driver.select_value(case.table.select_count_sql))) == case.streaming_row_count
    await async_driver.begin()
    try:
        await async_driver.execute(case.table.insert_named_sql, name="stream_caller_probe", value=-1, note=None)
        async with async_driver.select_stream(case.table.select_ordered_sql, chunk_size=1) as caller_stream:
            assert (await anext(aiter(caller_stream)))["value"] == -1
        assert connection.is_in_transaction() is True
    finally:
        await async_driver.rollback()
    assert await async_driver.select(case.table.select_by_name_named_sql, name="stream_caller_probe") == []


def _assert_psycopg_stream_transaction(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    connection = cast("Any", driver).connection
    original_status = connection.info.transaction_status
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        assert next(iter(stream))["value"] == 0
        assert connection.info.transaction_status == 2
    finally:
        stream.close()
    assert connection.info.transaction_status == original_status
    assert int(cast("int", sync_driver.select_value(case.table.select_count_sql))) == case.streaming_row_count


async def _assert_psycopg_stream_transaction_async(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    connection = cast("Any", driver).connection
    original_status = connection.info.transaction_status
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        assert (await anext(aiter(stream)))["value"] == 0
        assert connection.info.transaction_status == 2
    finally:
        await stream.aclose()
    assert connection.info.transaction_status == original_status
    assert int(cast("int", await async_driver.select_value(case.table.select_count_sql))) == case.streaming_row_count


async def _assert_psqlpy_cursor(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        await anext(aiter(stream))
        assert type(stream._source._cursor).__name__ == "Cursor"  # pyright: ignore[reportPrivateUsage]
    finally:
        await stream.aclose()


def _postgres_execute_many_specifics(driver: object, case: DriverCase) -> None:
    """Fold PostgreSQL execute_many edge cases: empty batch, NULLs, RETURNING, arrays, JSONB, UPSERT (sync)."""
    sync_driver = cast("SyncContractDriver", driver)
    batch = _em_table(case, "batch")
    _sync_drop_table(sync_driver, batch)
    sync_driver.execute(
        f"CREATE TABLE {batch} (id SERIAL PRIMARY KEY, name TEXT NOT NULL, value INTEGER, category TEXT)"
    )
    sync_driver.commit()
    insert = f"INSERT INTO {batch} (name, value, category) VALUES (?, ?, ?)"
    try:
        empty = sync_driver.execute_many(insert, [])
        assert empty.rows_affected == 0
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {batch}") == 0

        sync_driver.execute_many(
            insert, [("String Item", 123, "CAT1"), ("Null Item", 456, None), ("Neg Item", -50, "CAT3")]
        )
        sync_driver.commit()
        null_rows = sync_driver.execute(f"SELECT name FROM {batch} WHERE category IS NULL").get_data()
        assert len(null_rows) == 1
        assert null_rows[0]["name"] == "Null Item"

        sync_driver.execute(f"DELETE FROM {batch}")
        sync_driver.commit()
        returning = f"INSERT INTO {batch} (name, value, category) VALUES (?, ?, ?) RETURNING id, name"
        sync_driver.execute_many(returning, [("R1", 1, "RET"), ("R2", 2, "RET"), ("R3", 3, "RET")])
        sync_driver.commit()
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {batch} WHERE category = 'RET'") == 3
    finally:
        _sync_drop_table(sync_driver, batch)

    _postgres_em_arrays_json_sync(sync_driver, case)
    _postgres_em_upsert_sync(sync_driver, case)


def _postgres_em_arrays_json_sync(sync_driver: "SyncContractDriver", case: DriverCase) -> None:
    arrays = _em_table(case, "arrays")
    _sync_drop_table(sync_driver, arrays)
    sync_driver.execute(f"CREATE TABLE {arrays} (id SERIAL PRIMARY KEY, name TEXT, tags TEXT[], scores INTEGER[])")
    sync_driver.commit()
    try:
        sync_driver.execute_many(
            f"INSERT INTO {arrays} (name, tags, scores) VALUES (?, ?, ?)",
            [("A1", ["tag1", "tag2"], [10, 20, 30]), ("A2", ["tag3"], [40, 50])],
        )
        sync_driver.commit()
        counts = sync_driver.execute(
            f"SELECT name, array_length(tags, 1) AS tag_count FROM {arrays} ORDER BY name"
        ).get_data()
        assert [row["tag_count"] for row in counts] == [2, 1]
    finally:
        _sync_drop_table(sync_driver, arrays)

    json_table = _em_table(case, "json")
    _sync_drop_table(sync_driver, json_table)
    sync_driver.execute(f"CREATE TABLE {json_table} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB)")
    sync_driver.commit()
    try:
        payloads = [("J1", {"type": "test", "value": 100}), ("J2", {"type": "prod", "value": 200})]
        sync_driver.execute_many(f"INSERT INTO {json_table} (name, metadata) VALUES (?, ?)", payloads)
        sync_driver.commit()
        rows = sync_driver.execute(f"SELECT name, metadata->>'type' AS type FROM {json_table} ORDER BY name").get_data()
        assert [row["type"] for row in rows] == ["test", "prod"]
    finally:
        _sync_drop_table(sync_driver, json_table)


def _postgres_em_upsert_sync(sync_driver: "SyncContractDriver", case: DriverCase) -> None:
    upsert = _em_table(case, "upsert")
    _sync_drop_table(sync_driver, upsert)
    sync_driver.execute(f"CREATE TABLE {upsert} (id INTEGER PRIMARY KEY, name TEXT, counter INTEGER DEFAULT 1)")
    sync_driver.commit()
    try:
        sync_driver.execute_many(f"INSERT INTO {upsert} (id, name) VALUES (?, ?)", [(1, "Item 1"), (2, "Item 2")])
        sync_driver.commit()
        sync_driver.execute_many(
            f"INSERT INTO {upsert} (id, name) VALUES (?, ?) "
            f"ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, counter = {upsert}.counter + 1",
            [(1, "Updated 1"), (3, "Item 3")],
        )
        sync_driver.commit()
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {upsert}") == 3
        assert sync_driver.select_value(f"SELECT counter FROM {upsert} WHERE id = 1") == 2
    finally:
        _sync_drop_table(sync_driver, upsert)


async def _postgres_execute_many_specifics_async(driver: object, case: DriverCase) -> None:
    """Fold PostgreSQL execute_many edge cases: empty batch, NULLs, RETURNING, arrays, JSONB (async)."""
    async_driver = cast("AsyncContractDriver", driver)
    batch = _em_table(case, "batch")
    await _async_drop_table(async_driver, batch)
    await async_driver.execute(
        f"CREATE TABLE {batch} (id SERIAL PRIMARY KEY, name TEXT NOT NULL, value INTEGER, category TEXT)"
    )
    await async_driver.commit()
    insert = f"INSERT INTO {batch} (name, value, category) VALUES (?, ?, ?)"
    try:
        empty = await async_driver.execute_many(insert, [])
        assert empty.rows_affected == 0
        assert await async_driver.select_value(f"SELECT COUNT(*) AS count FROM {batch}") == 0

        await async_driver.execute_many(
            insert, [("String Item", 123, "CAT1"), ("Null Item", 456, None), ("Neg Item", -50, "CAT3")]
        )
        await async_driver.commit()
        null_rows = (await async_driver.execute(f"SELECT name FROM {batch} WHERE category IS NULL")).get_data()
        assert len(null_rows) == 1
        assert null_rows[0]["name"] == "Null Item"

        await async_driver.execute(f"DELETE FROM {batch}")
        await async_driver.commit()
        returning = f"INSERT INTO {batch} (name, value, category) VALUES (?, ?, ?) RETURNING id, name"
        await async_driver.execute_many(returning, [("R1", 1, "RET"), ("R2", 2, "RET"), ("R3", 3, "RET")])
        await async_driver.commit()
        assert await async_driver.select_value(f"SELECT COUNT(*) AS count FROM {batch} WHERE category = 'RET'") == 3
    finally:
        await _async_drop_table(async_driver, batch)

    arrays = _em_table(case, "arrays")
    await _async_drop_table(async_driver, arrays)
    await async_driver.execute(
        f"CREATE TABLE {arrays} (id SERIAL PRIMARY KEY, name TEXT, tags TEXT[], scores INTEGER[])"
    )
    await async_driver.commit()
    try:
        await async_driver.execute_many(
            f"INSERT INTO {arrays} (name, tags, scores) VALUES (?, ?, ?)",
            [("A1", ["tag1", "tag2"], [10, 20, 30]), ("A2", ["tag3"], [40, 50])],
        )
        await async_driver.commit()
        counts = (
            await async_driver.execute(f"SELECT name, array_length(tags, 1) AS tag_count FROM {arrays} ORDER BY name")
        ).get_data()
        assert [row["tag_count"] for row in counts] == [2, 1]
    finally:
        await _async_drop_table(async_driver, arrays)

    json_table = _em_table(case, "json")
    await _async_drop_table(async_driver, json_table)
    await async_driver.execute(f"CREATE TABLE {json_table} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB)")
    await async_driver.commit()
    try:
        payloads = [("J1", {"type": "test", "value": 100}), ("J2", {"type": "prod", "value": 200})]
        await async_driver.execute_many(f"INSERT INTO {json_table} (name, metadata) VALUES (?, ?)", payloads)
        await async_driver.commit()
        rows = (
            await async_driver.execute(f"SELECT name, metadata->>'type' AS type FROM {json_table} ORDER BY name")
        ).get_data()
        assert [row["type"] for row in rows] == ["test", "prod"]
    finally:
        await _async_drop_table(async_driver, json_table)


async def _asyncpg_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold asyncpg native-codec params: arrays+ANY, native dict->JSONB, UUID/date/bool/NULL, float, count-mismatch."""
    import math
    from datetime import date
    from uuid import uuid4

    async_driver = cast("AsyncContractDriver", driver)

    arrays = _pc_table(case, "arrays")
    await _async_drop_table(async_driver, arrays)
    await async_driver.execute(
        f"CREATE TABLE {arrays} (id SERIAL PRIMARY KEY, name TEXT, tags TEXT[], scores INTEGER[])"
    )
    await async_driver.commit()
    try:
        await async_driver.execute_many(
            f"INSERT INTO {arrays} (name, tags, scores) VALUES (?, ?, ?)",
            [("Array 1", ["tag1", "tag2"], [10, 20, 30]), ("Array 2", ["tag3"], [40, 50])],
        )
        await async_driver.commit()
        any_rows = (await async_driver.execute(f"SELECT name FROM {arrays} WHERE ? = ANY(tags)", "tag2")).get_data()
        len_rows = (
            await async_driver.execute(f"SELECT name FROM {arrays} WHERE array_length(scores, 1) > ? ORDER BY name", 1)
        ).get_data()
        assert any_rows == [{"name": "Array 1"}]
        assert len_rows == [{"name": "Array 1"}, {"name": "Array 2"}]
    finally:
        await _async_drop_table(async_driver, arrays)

    jsonb = _pc_table(case, "jsonb")
    await _async_drop_table(async_driver, jsonb)
    await async_driver.execute(f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB, config JSONB)")
    await async_driver.commit()
    try:
        row = (
            await async_driver.execute(
                f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
                "json-test",
                {"score": 100, "active": True},
                None,
            )
        ).get_data()
        assert row == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        await _async_drop_table(async_driver, jsonb)

    none_values = _pc_table(case, "none")
    await _async_drop_table(async_driver, none_values)
    await async_driver.execute(
        f"CREATE TABLE {none_values} (id UUID PRIMARY KEY, text_col TEXT, nullable_text TEXT, "
        f"bool_col BOOLEAN, nullable_bool BOOLEAN, date_col DATE, nullable_date DATE)"
    )
    await async_driver.commit()
    test_id = uuid4()
    try:
        await async_driver.execute(
            f"INSERT INTO {none_values} (id, text_col, nullable_text, bool_col, nullable_bool, date_col, nullable_date) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?)",
            test_id,
            "test_value",
            None,
            True,
            None,
            date(2025, 1, 21),
            None,
        )
        await async_driver.commit()
        stored = await async_driver.select_one(f"SELECT * FROM {none_values} WHERE id = ?", test_id)
        assert stored["id"] == test_id
        assert stored["nullable_text"] is None
        assert stored["bool_col"] is True
        assert stored["nullable_bool"] is None
        assert stored["date_col"] is not None
        assert stored["nullable_date"] is None
    finally:
        await _async_drop_table(async_driver, none_values)

    float_row = (await async_driver.execute("SELECT ?::float AS value", math.pi)).get_data()
    assert abs(float_row[0]["value"] - math.pi) < 0.001

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ?::text AS first, ?::int AS second", None)


async def _psqlpy_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold psqlpy native-codec params: scalar+JSON casts, JSONB dict/nested/NULL, decimal/timestamp, count-mismatch."""
    import decimal
    import math
    from datetime import datetime

    async_driver = cast("AsyncContractDriver", driver)

    typed = (
        await async_driver.execute(
            "SELECT ?::text AS text_val, ?::int AS int_val, ?::float AS float_val, "
            "?::bool AS bool_val, ?::json AS json_val",
            "string_value",
            42,
            math.pi,
            True,
            {"key": "value"},
        )
    ).get_data()[0]
    assert typed["text_val"] == "string_value"
    assert typed["int_val"] == 42
    assert abs(typed["float_val"] - math.pi) < 0.001
    assert typed["bool_val"] is True
    assert typed["json_val"]["key"] == "value"

    jsonb = _pc_table(case, "jsonb")
    await _async_drop_table(async_driver, jsonb)
    await async_driver.execute(
        f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB, config JSONB, tags JSONB)"
    )
    await async_driver.commit()
    try:
        inserted = (
            await async_driver.execute(
                f"INSERT INTO {jsonb} (name, metadata, config, tags) VALUES (?, ?, ?, ?) "
                f"RETURNING name, metadata, config, tags",
                "json-test",
                {"user_id": 123},
                None,
                {"tags": ["one", None]},
            )
        ).get_data()[0]
        assert inserted["metadata"] == {"user_id": 123}
        assert inserted["config"] is None
        assert inserted["tags"] == {"tags": ["one", None]}
        updated = (
            await async_driver.execute(
                f"UPDATE {jsonb} SET metadata = ?, config = ? WHERE name = ? RETURNING metadata, config",
                None,
                {"updated": True},
                "json-test",
            )
        ).get_data()
        assert updated == [{"metadata": None, "config": {"updated": True}}]
    finally:
        await _async_drop_table(async_driver, jsonb)

    decimal_val = decimal.Decimal("123.456789")
    decimal_row = (await async_driver.execute("SELECT ?::float AS decimal_val", float(decimal_val))).get_data()
    assert abs(float(decimal_row[0]["decimal_val"]) - float(decimal_val)) < 0.000001
    timestamp_row = (
        await async_driver.execute("SELECT ?::timestamp AS datetime_val", datetime(2024, 1, 1, 12, 0, 0).isoformat())
    ).get_data()
    assert timestamp_row[0]["datetime_val"] is not None

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ?::text AS val1, ?::int AS val2", None)


def _psycopg_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold psycopg native-codec params: arrays+ANY, serialized JSONB, UUID/date/bool/NULL, float, count-mismatch."""
    import math
    from datetime import date
    from uuid import uuid4

    sync_driver = cast("SyncContractDriver", driver)

    arrays = _pc_table(case, "arrays")
    _sync_drop_table(sync_driver, arrays)
    sync_driver.execute(f"CREATE TABLE {arrays} (id SERIAL PRIMARY KEY, name TEXT, tags TEXT[], scores INTEGER[])")
    sync_driver.commit()
    try:
        sync_driver.execute_many(
            f"INSERT INTO {arrays} (name, tags, scores) VALUES (?, ?, ?)",
            [("Array 1", ["tag1", "tag2"], [10, 20, 30]), ("Array 2", ["tag3"], [40, 50])],
        )
        sync_driver.commit()
        any_rows = sync_driver.execute(f"SELECT name FROM {arrays} WHERE ? = ANY(tags)", "tag2").get_data()
        len_rows = sync_driver.execute(
            f"SELECT name FROM {arrays} WHERE array_length(scores, 1) > ? ORDER BY name", 1
        ).get_data()
        assert any_rows == [{"name": "Array 1"}]
        assert len_rows == [{"name": "Array 1"}, {"name": "Array 2"}]
    finally:
        _sync_drop_table(sync_driver, arrays)

    jsonb = _pc_table(case, "jsonb")
    _sync_drop_table(sync_driver, jsonb)
    sync_driver.execute(f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB, config JSONB)")
    sync_driver.commit()
    try:
        row = sync_driver.execute(
            f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
            "json-test",
            to_json({"score": 100, "active": True}),
            None,
        ).get_data()
        assert row == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        _sync_drop_table(sync_driver, jsonb)

    none_values = _pc_table(case, "none")
    _sync_drop_table(sync_driver, none_values)
    sync_driver.execute(
        f"CREATE TABLE {none_values} (id UUID PRIMARY KEY, text_col TEXT, nullable_text TEXT, "
        f"bool_col BOOLEAN, nullable_bool BOOLEAN, date_col DATE, nullable_date DATE)"
    )
    sync_driver.commit()
    test_id = uuid4()
    try:
        sync_driver.execute(
            f"INSERT INTO {none_values} (id, text_col, nullable_text, bool_col, nullable_bool, date_col, nullable_date) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?)",
            test_id,
            "test_value",
            None,
            True,
            None,
            date(2025, 1, 21),
            None,
        )
        sync_driver.commit()
        stored = sync_driver.select_one(f"SELECT * FROM {none_values} WHERE id = ?", test_id)
        assert stored["id"] == test_id
        assert stored["nullable_text"] is None
        assert stored["bool_col"] is True
        assert stored["nullable_bool"] is None
        assert stored["date_col"] is not None
        assert stored["nullable_date"] is None
    finally:
        _sync_drop_table(sync_driver, none_values)

    float_row = sync_driver.execute("SELECT ?::float AS value", math.pi).get_data()
    assert abs(float_row[0]["value"] - math.pi) < 0.001

    with pytest.raises(Exception):
        sync_driver.execute("SELECT ?::text AS first, ?::int AS second", None)


async def _psycopg_param_codecs_async(driver: object, case: DriverCase) -> None:
    """Async mirror of the psycopg native-codec param fold (serialized JSONB, arrays, UUID/date/bool/NULL)."""
    import math
    from datetime import date
    from uuid import uuid4

    async_driver = cast("AsyncContractDriver", driver)

    arrays = _pc_table(case, "arrays")
    await _async_drop_table(async_driver, arrays)
    await async_driver.execute(
        f"CREATE TABLE {arrays} (id SERIAL PRIMARY KEY, name TEXT, tags TEXT[], scores INTEGER[])"
    )
    await async_driver.commit()
    try:
        await async_driver.execute_many(
            f"INSERT INTO {arrays} (name, tags, scores) VALUES (?, ?, ?)",
            [("Array 1", ["tag1", "tag2"], [10, 20, 30]), ("Array 2", ["tag3"], [40, 50])],
        )
        await async_driver.commit()
        any_rows = (await async_driver.execute(f"SELECT name FROM {arrays} WHERE ? = ANY(tags)", "tag2")).get_data()
        len_rows = (
            await async_driver.execute(f"SELECT name FROM {arrays} WHERE array_length(scores, 1) > ? ORDER BY name", 1)
        ).get_data()
        assert any_rows == [{"name": "Array 1"}]
        assert len_rows == [{"name": "Array 1"}, {"name": "Array 2"}]
    finally:
        await _async_drop_table(async_driver, arrays)

    jsonb = _pc_table(case, "jsonb")
    await _async_drop_table(async_driver, jsonb)
    await async_driver.execute(f"CREATE TABLE {jsonb} (id SERIAL PRIMARY KEY, name TEXT, metadata JSONB, config JSONB)")
    await async_driver.commit()
    try:
        row = (
            await async_driver.execute(
                f"INSERT INTO {jsonb} (name, metadata, config) VALUES (?, ?, ?) RETURNING name, metadata, config",
                "json-test",
                to_json({"score": 100, "active": True}),
                None,
            )
        ).get_data()
        assert row == [{"name": "json-test", "metadata": {"score": 100, "active": True}, "config": None}]
    finally:
        await _async_drop_table(async_driver, jsonb)

    none_values = _pc_table(case, "none")
    await _async_drop_table(async_driver, none_values)
    await async_driver.execute(
        f"CREATE TABLE {none_values} (id UUID PRIMARY KEY, text_col TEXT, nullable_text TEXT, "
        f"bool_col BOOLEAN, nullable_bool BOOLEAN, date_col DATE, nullable_date DATE)"
    )
    await async_driver.commit()
    test_id = uuid4()
    try:
        await async_driver.execute(
            f"INSERT INTO {none_values} (id, text_col, nullable_text, bool_col, nullable_bool, date_col, nullable_date) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?)",
            test_id,
            "test_value",
            None,
            True,
            None,
            date(2025, 1, 21),
            None,
        )
        await async_driver.commit()
        stored = await async_driver.select_one(f"SELECT * FROM {none_values} WHERE id = ?", test_id)
        assert stored["id"] == test_id
        assert stored["nullable_text"] is None
        assert stored["bool_col"] is True
        assert stored["nullable_bool"] is None
        assert stored["date_col"] is not None
        assert stored["nullable_date"] is None
    finally:
        await _async_drop_table(async_driver, none_values)

    float_row = (await async_driver.execute("SELECT ?::float AS value", math.pi)).get_data()
    assert abs(float_row[0]["value"] - math.pi) < 0.001

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ?::text AS first, ?::int AS second", None)


_COPY_TEXT_DATA = "1\ttext-a\t100\n2\ttext-b\t200\n"


_COPY_CSV_DATA = "5,csv-a,500\n6,csv-b,600\n7,csv-c,700\n"


def _psycopg_copy(driver: object, case: DriverCase) -> None:
    """Fold psycopg COPY FROM STDIN: the data string binds as a single param for both text and csv formats."""
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "copy")
    _sync_drop_table(sync_driver, table)
    sync_driver.execute_script(f"CREATE TABLE {table} (id INTEGER, name TEXT, value INTEGER)")
    try:
        text_result = sync_driver.execute(f"COPY {table} FROM STDIN WITH (FORMAT text)", _COPY_TEXT_DATA)
        assert isinstance(text_result, SQLResult)
        assert text_result.rows_affected >= 0
        text_rows = sync_driver.execute(f"SELECT id, name, value FROM {table} ORDER BY id").get_data()
        assert len(text_rows) == 2
        assert text_rows[0]["name"] == "text-a"
        assert text_rows[1]["value"] == 200

        sync_driver.execute_script(f"DELETE FROM {table}")
        csv_result = sync_driver.execute(f"COPY {table} FROM STDIN WITH (FORMAT csv)", _COPY_CSV_DATA)
        assert isinstance(csv_result, SQLResult)
        assert csv_result.rows_affected == 3
        csv_rows = sync_driver.execute(f"SELECT id, name, value FROM {table} ORDER BY id").get_data()
        assert len(csv_rows) == 3
        assert csv_rows[0]["name"] == "csv-a"
        assert csv_rows[2]["value"] == 700
    finally:
        _sync_drop_table(sync_driver, table)


async def _psycopg_copy_async(driver: object, case: DriverCase) -> None:
    """Async mirror of _psycopg_copy."""
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "copy")
    await _async_drop_table(async_driver, table)
    await async_driver.execute_script(f"CREATE TABLE {table} (id INTEGER, name TEXT, value INTEGER)")
    try:
        text_result = await async_driver.execute(f"COPY {table} FROM STDIN WITH (FORMAT text)", _COPY_TEXT_DATA)
        assert isinstance(text_result, SQLResult)
        assert text_result.rows_affected >= 0
        text_rows = (await async_driver.execute(f"SELECT id, name, value FROM {table} ORDER BY id")).get_data()
        assert len(text_rows) == 2
        assert text_rows[0]["name"] == "text-a"
        assert text_rows[1]["value"] == 200

        await async_driver.execute_script(f"DELETE FROM {table}")
        csv_result = await async_driver.execute(f"COPY {table} FROM STDIN WITH (FORMAT csv)", _COPY_CSV_DATA)
        assert isinstance(csv_result, SQLResult)
        assert csv_result.rows_affected == 3
        csv_rows = (await async_driver.execute(f"SELECT id, name, value FROM {table} ORDER BY id")).get_data()
        assert len(csv_rows) == 3
        assert csv_rows[0]["name"] == "csv-a"
        assert csv_rows[2]["value"] == 700
    finally:
        await _async_drop_table(async_driver, table)


def _postgres_explain_modifier_artifacts(table: ContractTable) -> "list[object]":
    base = _explain_select_sql(table)
    return [
        Explain(base, dialect="postgres").analyze().build(),
        Explain(base, dialect="postgres").format("json").build(),
        Explain(base, dialect="postgres").verbose().build(),
        Explain(base, dialect="postgres").analyze().buffers().build(),
        Explain(base, dialect="postgres").analyze().timing().build(),
        Explain(base, dialect="postgres").analyze().verbose().buffers().timing().format("json").build(),
        Explain(base, dialect="postgres").costs(False).build(),
        Explain(base, dialect="postgres").analyze().summary().build(),
    ]


def _postgres_arrow_specifics(driver: object, case: DriverCase) -> None:
    """Fold PostgreSQL Arrow type preservation, array handling, and JSON/JSONB load_from_arrow (sync)."""
    import pyarrow as pa

    pytest.importorskip("pandas")
    from pandas.api.types import is_bool_dtype, is_string_dtype

    sync_driver = cast("SyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    _sync_drop_table(sync_driver, types_table)
    sync_driver.execute(
        f"CREATE TABLE {types_table} (id INTEGER, name TEXT, price NUMERIC, created_at TIMESTAMP, is_active BOOLEAN)"
    )
    sync_driver.execute(
        f"INSERT INTO {types_table} VALUES (1, 'Item 1', 19.99, '2025-01-01 10:00:00', true), "
        f"(2, 'Item 2', 29.99, '2025-01-02 15:30:00', false)"
    )
    sync_driver.commit()
    try:
        df = sync_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id").to_pandas()
        assert len(df) == 2
        assert is_string_dtype(df["name"])
        assert is_bool_dtype(df["is_active"])
    finally:
        _sync_drop_table(sync_driver, types_table)

    array_table = _arrow_spec_table(case, "arr")
    _sync_drop_table(sync_driver, array_table)
    sync_driver.execute(f"CREATE TABLE {array_table} (id INTEGER, tags TEXT[])")
    sync_driver.execute(f"INSERT INTO {array_table} VALUES (1, ARRAY['python', 'rust']), (2, ARRAY['js', 'ts'])")
    sync_driver.commit()
    try:
        df = sync_driver.select_to_arrow(f"SELECT * FROM {array_table} ORDER BY id").to_pandas()
        assert len(df) == 2
    finally:
        _sync_drop_table(sync_driver, array_table)

    load_table = _arrow_spec_table(case, "load")
    _sync_drop_table(sync_driver, load_table)
    sync_driver.execute(
        f"CREATE TABLE {load_table} (id INTEGER PRIMARY KEY, payload_json JSON NOT NULL, payload_jsonb JSONB NOT NULL)"
    )
    try:
        arrow_table = pa.table({
            "id": [1, 2],
            "payload_json": ['{"name":"alpha"}', '{"name":"beta"}'],
            "payload_jsonb": ['{"status":"ready"}', '{"status":"done"}'],
        })
        job = sync_driver.load_from_arrow(load_table, arrow_table)
        rows = sync_driver.execute(f"SELECT * FROM {load_table} ORDER BY id").get_data()
        assert len(rows) == 2
        assert _as_json_obj(rows[0]["payload_jsonb"]) == {"status": "ready"}
        assert job.telemetry["rows_processed"] == 2
    finally:
        _sync_drop_table(sync_driver, load_table)


async def _postgres_arrow_specifics_async(driver: object, case: DriverCase) -> None:
    """Fold PostgreSQL Arrow type preservation, array handling, and JSON/JSONB load_from_arrow (async)."""
    import pyarrow as pa

    pytest.importorskip("pandas")
    from pandas.api.types import is_bool_dtype, is_string_dtype

    async_driver = cast("AsyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    await _async_drop_table(async_driver, types_table)
    await async_driver.execute(
        f"CREATE TABLE {types_table} (id INTEGER, name TEXT, price NUMERIC, created_at TIMESTAMP, is_active BOOLEAN)"
    )
    await async_driver.execute(
        f"INSERT INTO {types_table} VALUES (1, 'Item 1', 19.99, '2025-01-01 10:00:00', true), "
        f"(2, 'Item 2', 29.99, '2025-01-02 15:30:00', false)"
    )
    await async_driver.commit()
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
        assert is_string_dtype(df["name"])
        assert is_bool_dtype(df["is_active"])
    finally:
        await _async_drop_table(async_driver, types_table)

    array_table = _arrow_spec_table(case, "arr")
    await _async_drop_table(async_driver, array_table)
    await async_driver.execute(f"CREATE TABLE {array_table} (id INTEGER, tags TEXT[])")
    await async_driver.execute(f"INSERT INTO {array_table} VALUES (1, ARRAY['python', 'rust']), (2, ARRAY['js', 'ts'])")
    await async_driver.commit()
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {array_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
    finally:
        await _async_drop_table(async_driver, array_table)

    load_table = _arrow_spec_table(case, "load")
    await _async_drop_table(async_driver, load_table)
    await async_driver.execute(
        f"CREATE TABLE {load_table} (id INTEGER PRIMARY KEY, payload_json JSON NOT NULL, payload_jsonb JSONB NOT NULL)"
    )
    try:
        arrow_table = pa.table({
            "id": [1, 2],
            "payload_json": ['{"name":"alpha"}', '{"name":"beta"}'],
            "payload_jsonb": ['{"status":"ready"}', '{"status":"done"}'],
        })
        job = await async_driver.load_from_arrow(load_table, arrow_table)
        rows = (await async_driver.execute(f"SELECT * FROM {load_table} ORDER BY id")).get_data()
        assert len(rows) == 2
        assert _as_json_obj(rows[0]["payload_jsonb"]) == {"status": "ready"}
        assert job.telemetry["rows_processed"] == 2
    finally:
        await _async_drop_table(async_driver, load_table)


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register PostgreSQL-owned extra assertions once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_async_extra_assertion("streaming_native:asyncpg", _STREAMING_SCOPE, _assert_asyncpg_stream_transaction)
    register_sync_extra_assertion("streaming_native:psycopg", _STREAMING_SCOPE, _assert_psycopg_stream_transaction)
    register_async_extra_assertion(
        "streaming_native:psycopg", _STREAMING_SCOPE, _assert_psycopg_stream_transaction_async
    )
    register_async_extra_assertion("streaming_native:psqlpy", _STREAMING_SCOPE, _assert_psqlpy_cursor)
    register_sync_extra_assertion(
        "execute_many_specifics:postgres", EXECUTE_MANY_SPECIFICS_SCOPE, _postgres_execute_many_specifics
    )
    register_async_extra_assertion(
        "execute_many_specifics:postgres", EXECUTE_MANY_SPECIFICS_SCOPE, _postgres_execute_many_specifics_async
    )
    register_async_extra_assertion("param_codecs:asyncpg", PARAM_CODECS_SCOPE, _asyncpg_param_codecs)
    register_async_extra_assertion("param_codecs:psqlpy", PARAM_CODECS_SCOPE, _psqlpy_param_codecs)
    register_sync_extra_assertion("param_codecs:psycopg", PARAM_CODECS_SCOPE, _psycopg_param_codecs)
    register_async_extra_assertion("param_codecs:psycopg", PARAM_CODECS_SCOPE, _psycopg_param_codecs_async)
    register_sync_extra_assertion("driver_features:psycopg_copy", DRIVER_FEATURES_SCOPE, _psycopg_copy)
    register_async_extra_assertion("driver_features:psycopg_copy", DRIVER_FEATURES_SCOPE, _psycopg_copy_async)
    register_sync_extra_assertion(
        "explain_modifiers:postgres",
        EXPLAIN_MODIFIERS_SCOPE,
        lambda driver, case: _assert_sync_explain_artifacts(driver, _postgres_explain_modifier_artifacts(case.table)),
    )
    register_async_extra_assertion(
        "explain_modifiers:postgres",
        EXPLAIN_MODIFIERS_SCOPE,
        lambda driver, case: _assert_async_explain_artifacts(driver, _postgres_explain_modifier_artifacts(case.table)),
    )
    register_sync_extra_assertion("arrow_specifics:postgres", ARROW_SPECIFICS_SCOPE, _postgres_arrow_specifics)
    register_async_extra_assertion("arrow_specifics:postgres", ARROW_SPECIFICS_SCOPE, _postgres_arrow_specifics_async)


__all__ = ("register_contract_helpers",)
