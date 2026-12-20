"""DuckDB-owned dialect contract helpers and extra-assertion registrations."""

from typing import cast
from uuid import UUID

import pytest

from sqlspec import sql
from sqlspec.builder import Explain
from sqlspec.utils.serializers import to_json
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncConfigFactory,
    SyncContractDriver,
    _arrow_spec_table,
    _em_table,
    _lower_keys,
    _pc_table,
    _sync_drop_table,
    register_async_vector_residual_verifier,
    register_sync_extra_assertion,
    register_sync_uuid_feature_verifier,
    register_sync_vector_residual_verifier,
)
from tests.integration.adapters._shared.behaviors.arrow import ARROW_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.crud import EXECUTE_MANY_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.explain import (
    EXPLAIN_MODIFIERS_SCOPE,
    _assert_sync_explain_artifacts,
    _explain_select_sql,
)
from tests.integration.adapters._shared.behaviors.types import (
    DRIVER_FEATURES_SCOPE,
    PARAM_CODECS_SCOPE,
    _drop_vector_table_async,
    _drop_vector_table_sync,
    _insert_vector_async,
    _insert_vector_sync,
    _vector_table_sql,
)


def _duckdb_execute_many_specifics(driver: object, case: DriverCase) -> None:
    """Fold DuckDB execute_many edge cases: empty batch, mixed types, arrays, analytics, time series."""
    from datetime import datetime, timedelta

    sync_driver = cast("SyncContractDriver", driver)
    batch = _em_table(case, "batch")
    _sync_drop_table(sync_driver, batch)
    sync_driver.execute(
        f"CREATE TABLE {batch} (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, value INTEGER, category VARCHAR)"
    )
    insert = f"INSERT INTO {batch} (id, name, value, category) VALUES (?, ?, ?, ?)"
    try:
        empty = sync_driver.execute_many(insert, [])
        assert empty.rows_affected == 0
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {batch}") == 0

        mixed = sync_driver.execute_many(
            insert, [(1, "Item 1", 123, "CAT1"), (2, "Null Item", 456, None), (3, "Item 3", 0, "CAT2")]
        )
        assert mixed.rows_affected == 3
        null_rows = sync_driver.execute(f"SELECT name FROM {batch} WHERE category IS NULL").get_data()
        assert len(null_rows) == 1
        assert null_rows[0]["name"] == "Null Item"

        analytics = [(i + 10, f"A{i}", i * 10, f"G{i % 2}") for i in range(1, 11)]
        sync_driver.execute_many(insert, analytics)
        grouped = sync_driver.execute(
            f"SELECT category, COUNT(*) AS count FROM {batch} WHERE id >= 10 GROUP BY category ORDER BY category"
        ).get_data()
        assert {row["category"] for row in grouped} == {"G0", "G1"}
    finally:
        _sync_drop_table(sync_driver, batch)

    arrays = _em_table(case, "arrays")
    _sync_drop_table(sync_driver, arrays)
    sync_driver.execute(
        f"CREATE TABLE {arrays} (id INTEGER PRIMARY KEY, name VARCHAR, numbers INTEGER[], tags VARCHAR[])"
    )
    try:
        sync_driver.execute_many(
            f"INSERT INTO {arrays} (id, name, numbers, tags) VALUES (?, ?, ?, ?)",
            [(1, "A1", [10, 20, 30], ["t1", "t2"]), (2, "A2", [40], ["t3"])],
        )
        counts = sync_driver.execute(f"SELECT name, len(numbers) AS num_count FROM {arrays} ORDER BY name").get_data()
        assert [row["num_count"] for row in counts] == [3, 1]
    finally:
        _sync_drop_table(sync_driver, arrays)

    series = _em_table(case, "series")
    _sync_drop_table(sync_driver, series)
    sync_driver.execute(f"CREATE TABLE {series} (id INTEGER PRIMARY KEY, ts TIMESTAMP, metric VARCHAR, val DOUBLE)")
    try:
        base = datetime(2024, 1, 1)
        rows = [(i, base + timedelta(hours=i), f"m{i % 3}", float(i * 10.5)) for i in range(1, 13)]
        result = sync_driver.execute_many(f"INSERT INTO {series} (id, ts, metric, val) VALUES (?, ?, ?, ?)", rows)
        assert result.rows_affected == 12
        agg = sync_driver.execute(
            f"SELECT metric, COUNT(*) AS points FROM {series} GROUP BY metric ORDER BY metric"
        ).get_data()
        assert len(agg) == 3
    finally:
        _sync_drop_table(sync_driver, series)


def _assert_sync_duckdb_vector_residuals(sync_driver: "SyncContractDriver", case: DriverCase, table: str) -> None:
    zero_value = [0.0, 0.0, 0.0]
    _insert_vector_sync(sync_driver, case, table, (5, "zero_vec", zero_value))
    zero = (
        sql
        .select("content", sql.column("embedding").vector_distance([0.0, 0.0, 0.0]).alias("distance"))
        .from_(table)
        .where(sql.column("embedding").is_not_null())
        .order_by("distance")
    )
    zero_rows = [_lower_keys(row) for row in sync_driver.execute(zero).get_data()]
    assert zero_rows[0]["content"] == "zero_vec"
    assert zero_rows[0]["distance"] == 0

    aggregate_source = sql.select(
        "content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance")
    ).from_(table)
    aggregate = sql.select("MIN(distance) AS min_distance", "MAX(distance) AS max_distance").from_(
        aggregate_source, alias="distances"
    )
    aggregate_row = _lower_keys(sync_driver.execute(aggregate).get_data()[0])
    assert aggregate_row["min_distance"] < aggregate_row["max_distance"]

    large = _pc_table(case, "vector10")
    _drop_vector_table_sync(sync_driver, case, large)
    sync_driver.execute_script(_vector_table_sql(case, large, dimension=10))
    try:
        _insert_vector_sync(sync_driver, case, large, (1, "large1", [0.1] * 10))
        _insert_vector_sync(sync_driver, case, large, (2, "large2", [0.5] * 10))
        large_query = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1] * 10).alias("distance"))
            .from_(large)
            .order_by("distance")
        )
        large_rows = [_lower_keys(row) for row in sync_driver.execute(large_query).get_data()]
        assert large_rows[0]["content"] == "large1"
        assert large_rows[0]["distance"] < large_rows[1]["distance"]
    finally:
        _drop_vector_table_sync(sync_driver, case, large)


async def _assert_async_duckdb_vector_residuals(
    async_driver: "AsyncContractDriver", case: DriverCase, table: str
) -> None:
    zero_value = [0.0, 0.0, 0.0]
    await _insert_vector_async(async_driver, case, table, (5, "zero_vec", zero_value))
    zero = (
        sql
        .select("content", sql.column("embedding").vector_distance([0.0, 0.0, 0.0]).alias("distance"))
        .from_(table)
        .where(sql.column("embedding").is_not_null())
        .order_by("distance")
    )
    zero_rows = [_lower_keys(row) for row in (await async_driver.execute(zero)).get_data()]
    assert zero_rows[0]["content"] == "zero_vec"
    assert zero_rows[0]["distance"] == 0

    aggregate_source = sql.select(
        "content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance")
    ).from_(table)
    aggregate = sql.select("MIN(distance) AS min_distance", "MAX(distance) AS max_distance").from_(
        aggregate_source, alias="distances"
    )
    aggregate_row = _lower_keys((await async_driver.execute(aggregate)).get_data()[0])
    assert aggregate_row["min_distance"] < aggregate_row["max_distance"]

    large = _pc_table(case, "vector10")
    await _drop_vector_table_async(async_driver, case, large)
    await async_driver.execute_script(_vector_table_sql(case, large, dimension=10))
    try:
        await _insert_vector_async(async_driver, case, large, (1, "large1", [0.1] * 10))
        await _insert_vector_async(async_driver, case, large, (2, "large2", [0.5] * 10))
        large_query = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1] * 10).alias("distance"))
            .from_(large)
            .order_by("distance")
        )
        large_rows = [_lower_keys(row) for row in (await async_driver.execute(large_query)).get_data()]
        assert large_rows[0]["content"] == "large1"
        assert large_rows[0]["distance"] < large_rows[1]["distance"]
    finally:
        await _drop_vector_table_async(async_driver, case, large)


def _duckdb_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold DuckDB native-codec params: typed arrays/REAL/BOOLEAN, array indexing, JSON strings, None+array, count."""
    from datetime import date

    sync_driver = cast("SyncContractDriver", driver)

    types_t = _pc_table(case, "types")
    _sync_drop_table(sync_driver, types_t)
    sync_driver.execute(
        f"CREATE TABLE {types_t} (id INTEGER PRIMARY KEY, int_val INTEGER, real_val REAL, "
        f"text_val VARCHAR, bool_val BOOLEAN, list_val INTEGER[])"
    )
    try:
        sync_driver.execute(
            f"INSERT INTO {types_t} (id, int_val, real_val, text_val, bool_val, list_val) VALUES (?, ?, ?, ?, ?, ?)",
            1,
            42,
            3.14159,
            "hello",
            True,
            [1, 2, 3],
        )
        row = sync_driver.select_one(f"SELECT * FROM {types_t} WHERE int_val = ?", 42)
        assert row["text_val"] == "hello"
        assert row["bool_val"] is True
        assert row["list_val"] == [1, 2, 3]
        assert 3.13 < row["real_val"] < 3.15
    finally:
        _sync_drop_table(sync_driver, types_t)

    arrays_t = _pc_table(case, "arrays")
    _sync_drop_table(sync_driver, arrays_t)
    sync_driver.execute(
        f"CREATE TABLE {arrays_t} (id INTEGER PRIMARY KEY, name VARCHAR, numbers INTEGER[], tags VARCHAR[])"
    )
    try:
        sync_driver.execute_many(
            f"INSERT INTO {arrays_t} (id, name, numbers, tags) VALUES (?, ?, ?, ?)",
            [(1, "A1", [1, 2, 3, 4, 5], ["t1"]), (2, "A2", [10, 20, 30], ["t2"]), (3, "A3", [100, 200], ["t3"])],
        )
        big = sync_driver.execute(f"SELECT name FROM {arrays_t} WHERE len(numbers) >= ? ORDER BY name", 3).get_data()
        assert [r["name"] for r in big] == ["A1", "A2"]
        indexed = sync_driver.execute(f"SELECT name FROM {arrays_t} WHERE numbers[?] > ?", 1, 5).get_data()
        assert len(indexed) >= 1
    finally:
        _sync_drop_table(sync_driver, arrays_t)

    json_t = _pc_table(case, "json")
    _sync_drop_table(sync_driver, json_t)
    sync_driver.execute(f"CREATE TABLE {json_t} (id INTEGER PRIMARY KEY, name VARCHAR, metadata VARCHAR)")
    try:
        sync_driver.execute_many(
            f"INSERT INTO {json_t} (id, name, metadata) VALUES (?, ?, ?)",
            [
                (1, "j1", to_json({"type": "test", "value": 100})),
                (2, "j2", to_json({"type": "test", "value": 200})),
                (3, "j3", to_json({"type": "prod", "value": 300})),
            ],
        )
        rows = sync_driver.execute(
            f"SELECT name FROM {json_t} WHERE json_extract_string(metadata, '$.type') = ? ORDER BY name", "test"
        ).get_data()
        assert [r["name"] for r in rows] == ["j1", "j2"]
    finally:
        _sync_drop_table(sync_driver, json_t)

    none_t = _pc_table(case, "none")
    _sync_drop_table(sync_driver, none_t)
    sync_driver.execute(
        f"CREATE TABLE {none_t} (id INTEGER, col1 VARCHAR, col2 INTEGER, col3 REAL, "
        f"col4 BOOLEAN, col5 DATE, col6 VARCHAR[])"
    )
    try:
        result = sync_driver.execute(
            f"INSERT INTO {none_t} (id, col1, col2, col3, col4, col5, col6) VALUES (?, ?, ?, ?, ?, ?, ?)",
            1,
            "complex_test",
            None,
            3.14159,
            None,
            date(2025, 1, 21),
            ["array", "with", "values"],
        )
        assert result.rows_affected == 1
        stored = sync_driver.select_one(f"SELECT * FROM {none_t} WHERE id = ?", 1)
        assert stored["col2"] is None
        assert stored["col4"] is None
        assert stored["col6"] == ["array", "with", "values"]
    finally:
        _sync_drop_table(sync_driver, none_t)

    count_t = _pc_table(case, "count")
    _sync_drop_table(sync_driver, count_t)
    sync_driver.execute(f"CREATE TABLE {count_t} (col1 VARCHAR, col2 INTEGER)")
    try:
        with pytest.raises(Exception):
            sync_driver.execute(f"INSERT INTO {count_t} (col1, col2) VALUES (?, ?)", "value1", None, "extra_param")
        with pytest.raises(Exception):
            sync_driver.execute(f"INSERT INTO {count_t} (col1, col2) VALUES (?, ?)", "value1")
        ok = sync_driver.execute(f"INSERT INTO {count_t} (col1, col2) VALUES (?, ?)", "value1", None)
        assert ok.rows_affected == 1
    finally:
        _sync_drop_table(sync_driver, count_t)


def _duckdb_set_variable(driver: object, case: DriverCase) -> None:
    """Fold duckdb SET VARIABLE persistence across execute() calls (issue #341): set/read, update, multi-var, ETL filter."""
    sync_driver = cast("SyncContractDriver", driver)

    sync_driver.execute("SET VARIABLE contract_var = 'first'")
    assert sync_driver.execute("SELECT getvariable('contract_var') AS v").get_data()[0]["v"] == "first"
    sync_driver.execute("SET VARIABLE contract_var = 42")
    assert sync_driver.execute("SELECT getvariable('contract_var') AS v").get_data()[0]["v"] == 42
    sync_driver.execute("SET VARIABLE contract_var = 'now_string'")
    assert sync_driver.execute("SELECT getvariable('contract_var') AS v").get_data()[0]["v"] == "now_string"

    sync_driver.execute("SET VARIABLE var_a = 'alpha'")
    sync_driver.execute("SET VARIABLE var_b = 100")
    multi = sync_driver.execute("SELECT getvariable('var_a') AS a, getvariable('var_b') AS b").get_data()[0]
    assert multi == {"a": "alpha", "b": 100}

    sync_driver.execute("SET VARIABLE multiplier = 10")
    sync_driver.execute("SET VARIABLE base_val = 5")
    calc = sync_driver.execute(
        "SELECT getvariable('multiplier') * 3 + getvariable('base_val') AS calculated"
    ).get_data()[0]
    assert calc["calculated"] == 35

    table = _pc_table(case, "ws")
    _sync_drop_table(sync_driver, table)
    sync_driver.execute_script(f"CREATE TABLE {table} (workspace_id TEXT, item_name TEXT, value INTEGER)")
    try:
        sync_driver.execute_many(
            f"INSERT INTO {table} (workspace_id, item_name, value) VALUES (?, ?, ?)",
            [("ws_001", "item_a", 10), ("ws_001", "item_b", 20), ("ws_002", "item_c", 30)],
        )
        sync_driver.execute("SET VARIABLE current_workspace = 'ws_001'")
        ws1 = sync_driver.execute(
            f"SELECT item_name FROM {table} WHERE workspace_id = getvariable('current_workspace') ORDER BY item_name"
        ).get_data()
        assert ws1 == [{"item_name": "item_a"}, {"item_name": "item_b"}]
        sync_driver.execute("SET VARIABLE current_workspace = 'ws_002'")
        ws2 = sync_driver.execute(
            f"SELECT item_name FROM {table} WHERE workspace_id = getvariable('current_workspace') ORDER BY item_name"
        ).get_data()
        assert ws2 == [{"item_name": "item_c"}]
    finally:
        _sync_drop_table(sync_driver, table)


_DUCKDB_UUID_STR = "550e8400-e29b-41d4-a716-446655440000"


def _duckdb_uuid_sync(make_config: SyncConfigFactory, case: DriverCase) -> None:
    table = _pc_table(case, "uuid")
    create = f"CREATE TABLE {table} (id UUID)"

    default = make_config()
    try:
        with default.provide_session() as session:
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
            session.execute_script(create)
            session.execute(f"INSERT INTO {table} (id) VALUES (?)", (_DUCKDB_UUID_STR,))
            row = session.select_one(f"SELECT id FROM {table}")
            assert isinstance(row["id"], UUID)
            assert str(row["id"]) == _DUCKDB_UUID_STR
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
    finally:
        default.close_pool()

    disabled = make_config(driver_features={"enable_uuid_conversion": False})
    try:
        with disabled.provide_session() as session:
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
            session.execute_script(create)
            session.execute(f"INSERT INTO {table} (id) VALUES (?)", (_DUCKDB_UUID_STR,))
            row = session.select_one(f"SELECT id FROM {table}")
            assert isinstance(row["id"], UUID)
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
    finally:
        disabled.close_pool()


def _duckdb_explain_modifier_artifacts(table: ContractTable) -> "list[object]":
    base = _explain_select_sql(table)
    return [
        Explain(base, dialect="duckdb").analyze().build(),
        Explain(base, dialect="duckdb").format("json").build(),
        Explain(f"SELECT COUNT(*), SUM(value) FROM {table.name} GROUP BY name", dialect="duckdb").build(),
    ]


def _duckdb_arrow_specifics(driver: object, case: DriverCase) -> None:
    """Fold DuckDB Arrow type preservation + JSON load_from_arrow."""
    import pyarrow as pa

    pytest.importorskip("pandas")
    from pandas.api.types import is_string_dtype

    sync_driver = cast("SyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    _sync_drop_table(sync_driver, types_table)
    sync_driver.execute(
        f"CREATE TABLE {types_table} (id INTEGER, name VARCHAR, price DOUBLE, active BOOLEAN, created DATE)"
    )
    sync_driver.execute(
        f"INSERT INTO {types_table} VALUES (1, 'Product A', 19.99, true, '2024-01-01'), "
        f"(2, 'Product B', 29.99, false, '2024-01-02')"
    )
    try:
        df = sync_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id").to_pandas()
        assert len(df) == 2
        assert df["id"].dtype == "int32"
        assert is_string_dtype(df["name"])
        assert df["price"].dtype == "float64"
        assert df["active"].dtype == "bool"
    finally:
        _sync_drop_table(sync_driver, types_table)

    json_table = _arrow_spec_table(case, "json")
    _sync_drop_table(sync_driver, json_table)
    sync_driver.execute(f"CREATE TABLE {json_table} (id INTEGER, payload JSON)")
    try:
        arrow_table = pa.table({"id": [1, 2], "payload": ['{"name":"alpha"}', '{"name":"beta"}']})
        job = sync_driver.load_from_arrow(json_table, arrow_table)
        rows = sync_driver.execute(f"SELECT id, payload::VARCHAR AS payload FROM {json_table} ORDER BY id").get_data()
        assert rows == [{"id": 1, "payload": '{"name":"alpha"}'}, {"id": 2, "payload": '{"name":"beta"}'}]
        assert job.telemetry["rows_processed"] == 2
    finally:
        _sync_drop_table(sync_driver, json_table)


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register DuckDB-owned extra assertions and dialect hooks once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_vector_residual_verifier("duckdb", _assert_sync_duckdb_vector_residuals)
    register_async_vector_residual_verifier("duckdb", _assert_async_duckdb_vector_residuals)
    register_sync_uuid_feature_verifier("duckdb", _duckdb_uuid_sync)
    register_sync_extra_assertion(
        "execute_many_specifics:duckdb", EXECUTE_MANY_SPECIFICS_SCOPE, _duckdb_execute_many_specifics
    )
    register_sync_extra_assertion("param_codecs:duckdb", PARAM_CODECS_SCOPE, _duckdb_param_codecs)
    register_sync_extra_assertion("driver_features:duckdb_set_variable", DRIVER_FEATURES_SCOPE, _duckdb_set_variable)
    register_sync_extra_assertion(
        "explain_modifiers:duckdb",
        EXPLAIN_MODIFIERS_SCOPE,
        lambda driver, case: _assert_sync_explain_artifacts(driver, _duckdb_explain_modifier_artifacts(case.table)),
    )
    register_sync_extra_assertion("arrow_specifics:duckdb", ARROW_SPECIFICS_SCOPE, _duckdb_arrow_specifics)


__all__ = ("register_contract_helpers",)
