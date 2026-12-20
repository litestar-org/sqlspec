"""MySQL-owned dialect contract helpers and extra-assertion registrations."""

from typing import cast

import pytest

from sqlspec import SQL
from sqlspec.builder import Explain
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _arrow_spec_table,
    _async_drop_table,
    _pc_table,
    _sync_drop_table,
    register_async_extra_assertion,
    register_sync_extra_assertion,
)
from tests.integration.adapters._shared.behaviors.arrow import ARROW_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.explain import (
    EXPLAIN_MODIFIERS_SCOPE,
    _assert_async_explain_artifacts,
    _assert_sync_explain_artifacts,
    _explain_select_sql,
)
from tests.integration.adapters._shared.behaviors.storage import STORAGE_BRIDGE_SCOPE
from tests.integration.adapters._shared.behaviors.streaming import _STREAMING_SCOPE
from tests.integration.adapters._shared.behaviors.types import PARAM_CODECS_SCOPE


def _assert_pymysql_sscursor(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        next(iter(stream))
        assert type(stream._source._cursor).__name__ == "SSCursor"  # pyright: ignore[reportPrivateUsage]
    finally:
        stream.close()


async def _assert_async_sscursor(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        await anext(aiter(stream))
        assert type(stream._source._cursor).__name__ == "SSCursor"  # pyright: ignore[reportPrivateUsage]
    finally:
        await stream.aclose()


def _assert_mysqlconnector_unbuffered(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        next(iter(stream))
        assert getattr(stream._source._cursor, "_buffered", False) is False  # pyright: ignore[reportPrivateUsage]
    finally:
        stream.close()


async def _assert_mysqlconnector_unbuffered_async(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        await anext(aiter(stream))
        assert getattr(stream._source._cursor, "_buffered", False) is False  # pyright: ignore[reportPrivateUsage]
    finally:
        await stream.aclose()


def _mysql_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold MySQL params: bool->TINYINT, float precision, empty-string!=NULL, special-char escaping, SQL object (sync)."""
    import math

    sync_driver = cast("SyncContractDriver", driver)
    items = _pc_table(case, "items")
    _sync_drop_table(sync_driver, items)
    sync_driver.execute(
        f"CREATE TABLE {items} (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255) NOT NULL, "
        f"value INT DEFAULT 0, active TINYINT(1), float_value DOUBLE, description TEXT)"
    )
    sync_driver.commit()
    try:
        sync_driver.execute_many(
            f"INSERT INTO {items} (name, value, active, float_value, description) VALUES (?, ?, ?, ?, ?)",
            [
                ("test1", 100, True, 1.5, "First test"),
                ("test2", 200, False, 2.5, "Second test"),
                ("test3", 300, True, math.pi, None),
            ],
        )
        sync_driver.commit()

        bool_rows = sync_driver.execute(f"SELECT name FROM {items} WHERE active = ? ORDER BY value", True).get_data()
        assert bool_rows == [{"name": "test1"}, {"name": "test3"}]

        float_rows = sync_driver.execute(
            f"SELECT name, float_value FROM {items} WHERE float_value > ? ORDER BY value", 3.0
        ).get_data()
        assert len(float_rows) == 1
        assert float_rows[0]["name"] == "test3"
        assert abs(float_rows[0]["float_value"] - math.pi) < 0.0001

        sync_driver.execute(f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?)", "empty_desc", 0, "")
        sync_driver.commit()
        empty_rows = sync_driver.execute(f"SELECT name FROM {items} WHERE description = ?", "").get_data()
        assert empty_rows == [{"name": "empty_desc"}]

        special_value = 'O\'Reilly & Sons "Test" <script>'
        sync_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?)", "special", 0, special_value
        )
        sync_driver.commit()
        special_rows = sync_driver.execute(f"SELECT description FROM {items} WHERE name = ?", "special").get_data()
        assert special_rows == [{"description": special_value}]

        between = sync_driver.execute(SQL(f"SELECT name, value FROM {items} WHERE value BETWEEN ? AND ?", 150, 250))
        assert between.get_data() == [{"name": "test2", "value": 200}]
    finally:
        _sync_drop_table(sync_driver, items)


async def _mysql_param_codecs_async(driver: object, case: DriverCase) -> None:
    """Fold MySQL params: bool->TINYINT, float precision, empty-string!=NULL, special-char escaping, SQL object (async)."""
    import math

    async_driver = cast("AsyncContractDriver", driver)
    items = _pc_table(case, "items")
    await _async_drop_table(async_driver, items)
    await async_driver.execute(
        f"CREATE TABLE {items} (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255) NOT NULL, "
        f"value INT DEFAULT 0, active TINYINT(1), float_value DOUBLE, description TEXT)"
    )
    await async_driver.commit()
    try:
        await async_driver.execute_many(
            f"INSERT INTO {items} (name, value, active, float_value, description) VALUES (?, ?, ?, ?, ?)",
            [
                ("test1", 100, True, 1.5, "First test"),
                ("test2", 200, False, 2.5, "Second test"),
                ("test3", 300, True, math.pi, None),
            ],
        )
        await async_driver.commit()

        bool_rows = (
            await async_driver.execute(f"SELECT name FROM {items} WHERE active = ? ORDER BY value", True)
        ).get_data()
        assert bool_rows == [{"name": "test1"}, {"name": "test3"}]

        float_rows = (
            await async_driver.execute(
                f"SELECT name, float_value FROM {items} WHERE float_value > ? ORDER BY value", 3.0
            )
        ).get_data()
        assert len(float_rows) == 1
        assert float_rows[0]["name"] == "test3"
        assert abs(float_rows[0]["float_value"] - math.pi) < 0.0001

        await async_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?)", "empty_desc", 0, ""
        )
        await async_driver.commit()
        empty_rows = (await async_driver.execute(f"SELECT name FROM {items} WHERE description = ?", "")).get_data()
        assert empty_rows == [{"name": "empty_desc"}]

        special_value = 'O\'Reilly & Sons "Test" <script>'
        await async_driver.execute(
            f"INSERT INTO {items} (name, value, description) VALUES (?, ?, ?)", "special", 0, special_value
        )
        await async_driver.commit()
        special_rows = (
            await async_driver.execute(f"SELECT description FROM {items} WHERE name = ?", "special")
        ).get_data()
        assert special_rows == [{"description": special_value}]

        between = await async_driver.execute(
            SQL(f"SELECT name, value FROM {items} WHERE value BETWEEN ? AND ?", 150, 250)
        )
        assert between.get_data() == [{"name": "test2", "value": 200}]
    finally:
        await _async_drop_table(async_driver, items)


def _mysql_explain_modifier_artifacts(table: ContractTable) -> "list[object]":
    base = _explain_select_sql(table)
    return [
        Explain(base, dialect="mysql").analyze().build(),
        Explain(base, dialect="mysql").format("json").build(),
        Explain(base, dialect="mysql").format("tree").build(),
        Explain(base, dialect="mysql").format("traditional").build(),
    ]


async def _mysql_arrow_specifics(driver: object, case: DriverCase) -> None:
    """Fold MySQL Arrow type preservation + JSON column handling."""
    pytest.importorskip("pandas")
    from pandas.api.types import is_string_dtype

    async_driver = cast("AsyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    await _async_drop_table(async_driver, types_table)
    await async_driver.execute(
        f"CREATE TABLE {types_table} (id INT, name VARCHAR(100), price DECIMAL(10, 2), "
        f"created_at DATETIME, is_active BOOLEAN)"
    )
    await async_driver.execute(
        f"INSERT INTO {types_table} VALUES (1, 'Item 1', 19.99, '2025-01-01 10:00:00', true), "
        f"(2, 'Item 2', 29.99, '2025-01-02 15:30:00', false)"
    )
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
        assert is_string_dtype(df["name"])
        assert df["is_active"].dtype in (bool, int, "int64", "Int64")
    finally:
        await _async_drop_table(async_driver, types_table)

    json_table = _arrow_spec_table(case, "json")
    await _async_drop_table(async_driver, json_table)
    await async_driver.execute(f"CREATE TABLE {json_table} (id INT, data JSON)")
    await async_driver.execute(
        f"""INSERT INTO {json_table} VALUES (1, '{{"name": "Alice"}}'), (2, '{{"name": "Bob"}}')"""
    )
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {json_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
    finally:
        await _async_drop_table(async_driver, json_table)


async def _mysql_decimal_storage_bridge(driver: object, case: DriverCase) -> None:
    """Fold MySQL DECIMAL fidelity for parquet load_from_storage."""
    from pathlib import Path
    from tempfile import TemporaryDirectory

    import pyarrow as pa
    import pyarrow.parquet as pq

    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "storage_scores")
    await _async_drop_table(async_driver, table)
    await async_driver.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, score DECIMAL(5,2))")
    try:
        with TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "scores.parquet"
            pq.write_table(pa.table({"id": [5, 6], "score": [12.5, 99.1]}), destination)

            job = await async_driver.load_from_storage(table, str(destination), file_format="parquet", overwrite=True)
            assert job.telemetry["destination"] == table
            assert job.telemetry["extra"]["source"]["destination"].endswith("scores.parquet")  # type: ignore[index]
            assert job.telemetry["extra"]["source"]["backend"]  # type: ignore[index]

        rows = (await async_driver.execute(f"SELECT id, score FROM {table} ORDER BY id")).get_data()
        assert len(rows) == 2
        assert rows[0]["id"] == 5
        assert float(rows[0]["score"]) == pytest.approx(12.5)
        assert rows[1]["id"] == 6
        assert float(rows[1]["score"]) == pytest.approx(99.1)
    finally:
        await _async_drop_table(async_driver, table)


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register MySQL-owned extra assertions once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_extra_assertion("streaming_native:pymysql", _STREAMING_SCOPE, _assert_pymysql_sscursor)
    register_async_extra_assertion("streaming_native:aiomysql", _STREAMING_SCOPE, _assert_async_sscursor)
    register_async_extra_assertion("streaming_native:asyncmy", _STREAMING_SCOPE, _assert_async_sscursor)
    register_sync_extra_assertion(
        "streaming_native:mysqlconnector", _STREAMING_SCOPE, _assert_mysqlconnector_unbuffered
    )
    register_async_extra_assertion(
        "streaming_native:mysqlconnector", _STREAMING_SCOPE, _assert_mysqlconnector_unbuffered_async
    )
    register_sync_extra_assertion("param_codecs:mysql", PARAM_CODECS_SCOPE, _mysql_param_codecs)
    register_async_extra_assertion("param_codecs:mysql", PARAM_CODECS_SCOPE, _mysql_param_codecs_async)
    register_sync_extra_assertion(
        "explain_modifiers:mysql",
        EXPLAIN_MODIFIERS_SCOPE,
        lambda driver, case: _assert_sync_explain_artifacts(driver, _mysql_explain_modifier_artifacts(case.table)),
    )
    register_async_extra_assertion(
        "explain_modifiers:mysql",
        EXPLAIN_MODIFIERS_SCOPE,
        lambda driver, case: _assert_async_explain_artifacts(driver, _mysql_explain_modifier_artifacts(case.table)),
    )
    register_async_extra_assertion("arrow_specifics:mysql", ARROW_SPECIFICS_SCOPE, _mysql_arrow_specifics)
    register_async_extra_assertion("storage_bridge:mysql_decimal", STORAGE_BRIDGE_SCOPE, _mysql_decimal_storage_bridge)


__all__ = ("register_contract_helpers",)
