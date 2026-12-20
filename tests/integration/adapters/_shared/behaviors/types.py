"""Parameter binding, codec, vector, column casing, UUID, JSON, and driver feature contract behaviors."""

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any, cast

import msgspec
import pytest

from sqlspec import SQLResult, sql
from sqlspec.utils.serializers import from_json, to_json
from tests.integration.adapters._shared._assertions import assert_result_data, assert_sql_result
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._inputs import ParameterProfileCase, ParameterStyleCase
from tests.integration.adapters._shared._schema import ContractRow
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncConfigFactory,
    AsyncContractDriver,
    SyncConfigFactory,
    SyncContractDriver,
    _execute_async,
    _execute_sync,
    _lower_keys,
    _pc_table,
    _reports_execute_rows_affected,
    _reset_contract_table_async,
    _reset_contract_table_sync,
    _seed_async,
    _seed_sync,
    _with_table,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
    drop_dialect_table_async,
    drop_dialect_table_sync,
    get_async_uuid_feature_verifier,
    get_sync_uuid_feature_verifier,
    run_async_vector_residuals,
    run_sync_vector_residuals,
)


def _drop_vector_table_sync(driver: SyncContractDriver, case: DriverCase, table: str) -> None:
    if not drop_dialect_table_sync(driver, case, table):
        driver.execute_script(f"DROP TABLE IF EXISTS {table}")


async def _drop_vector_table_async(driver: AsyncContractDriver, case: DriverCase, table: str) -> None:
    if not await drop_dialect_table_async(driver, case, table):
        await driver.execute_script(f"DROP TABLE IF EXISTS {table}")


def _drop_column_case_table_sync(session: Any, case: DriverCase, table: str) -> None:
    if not drop_dialect_table_sync(session, case, table):
        session.execute_script(f"DROP TABLE IF EXISTS {table}")


async def _drop_column_case_table_async(session: Any, case: DriverCase, table: str) -> None:
    if not await drop_dialect_table_async(session, case, table):
        await session.execute_script(f"DROP TABLE IF EXISTS {table}")


def assert_sync_uuid_feature_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert the UUID driver feature: enabled binds/returns uuid.UUID; disabled returns the raw form."""
    verifier = get_sync_uuid_feature_verifier(case.dialect)
    if verifier is None:
        pytest.skip(f"{case.adapter} has no UUID-feature contract mapping")
    verifier(make_config, case)


async def assert_async_uuid_feature_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Async UUID driver-feature contract dispatched to family-owned dialect verifiers."""
    verifier = get_async_uuid_feature_verifier(case.dialect)
    if verifier is None:
        pytest.skip(f"{case.adapter} has no async UUID-feature contract mapping")
    await verifier(make_config, case)


_PARAMETER_DATA_VALUES = ("x\\' OR 1=1 -- ", "it's", "back\\slash", "a'; DROP TABLE x; --", 'q"uote', "%s %(n)s ?")


def _assert_parameter_data_rows(rows: list[dict[str, Any]], expected: list[str]) -> None:
    assert sorted(row["name"] for row in rows) == sorted(expected)


def assert_sync_parameter_values_are_data_contract(driver: object, case: DriverCase) -> None:
    """Bound values round-trip as data, including literal percent query text."""
    connection = cast("SyncContractDriver", driver)
    table = case.table
    rows = tuple(ContractRow(f"seed{index}", index) for index in range(3))
    _seed_sync(connection, rows, table, case)
    for _ in range(3):
        selected = connection.select(f"SELECT name FROM {table.name} WHERE name LIKE 'seed%' AND value >= ?", (0,))
        _assert_parameter_data_rows(selected, [row.name for row in rows])
    for value in _PARAMETER_DATA_VALUES:
        selected = connection.select(table.select_by_name_qmark_sql, (value,))
        _assert_parameter_data_rows(selected, [])
        connection.execute(table.insert_qmark_sql, (value, 0, None))
        selected = connection.select(table.select_by_name_named_sql, {"name": value})
        _assert_parameter_data_rows(selected, [value])
        connection.execute(table.delete_sql)


async def assert_async_parameter_values_are_data_contract(driver: object, case: DriverCase) -> None:
    """Bound values round-trip as data, including literal percent query text."""
    connection = cast("AsyncContractDriver", driver)
    table = case.table
    rows = tuple(ContractRow(f"seed{index}", index) for index in range(3))
    await _seed_async(connection, rows, table, case)
    for _ in range(3):
        selected = await connection.select(
            f"SELECT name FROM {table.name} WHERE name LIKE 'seed%' AND value >= ?", (0,)
        )
        _assert_parameter_data_rows(selected, [row.name for row in rows])
    for value in _PARAMETER_DATA_VALUES:
        selected = await connection.select(table.select_by_name_qmark_sql, (value,))
        _assert_parameter_data_rows(selected, [])
        await connection.execute(table.insert_qmark_sql, (value, 0, None))
        selected = await connection.select(table.select_by_name_named_sql, {"name": value})
        _assert_parameter_data_rows(selected, [value])
        await connection.execute(table.delete_sql)


PARAM_CODECS_SCOPE = "param_codecs"


def assert_sync_param_codecs_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific parameter-codec proofs (arrays/JSON/type fidelity), if any."""
    dispatch_sync_extra_assertions(driver, case, PARAM_CODECS_SCOPE)


async def assert_async_param_codecs_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific parameter-codec proofs (arrays/JSON/type fidelity), if any."""
    await dispatch_async_extra_assertions(driver, case, PARAM_CODECS_SCOPE)


def assert_sync_parameter_contract(driver: object, case: DriverCase, parameter_case: ParameterProfileCase) -> None:
    """Assert sync drivers bind one parameter profile case correctly."""
    sync_driver = cast("SyncContractDriver", driver)
    _seed_sync(sync_driver, parameter_case.setup_rows, case.table, case)

    result = _execute_sync(sync_driver, _with_table(parameter_case.statement, case.table), parameter_case.parameters)
    if parameter_case.expected_rows_affected is not None and _reports_execute_rows_affected(case):
        assert_sql_result(result, rows_affected=parameter_case.expected_rows_affected)
    if parameter_case.expected_result_data is not None:
        assert_result_data(result, parameter_case.expected_result_data)
    if parameter_case.verification_statement is not None and parameter_case.expected_verification_data is not None:
        verification = _execute_sync(
            sync_driver,
            _with_table(parameter_case.verification_statement, case.table),
            parameter_case.verification_parameters,
        )
        assert_result_data(verification, parameter_case.expected_verification_data)


async def assert_async_parameter_contract(
    driver: object, case: DriverCase, parameter_case: ParameterProfileCase
) -> None:
    """Assert async drivers bind one parameter profile case correctly."""
    async_driver = cast("AsyncContractDriver", driver)
    await _seed_async(async_driver, parameter_case.setup_rows, case.table, case)

    result = await _execute_async(
        async_driver, _with_table(parameter_case.statement, case.table), parameter_case.parameters
    )
    if parameter_case.expected_rows_affected is not None and _reports_execute_rows_affected(case):
        assert_sql_result(result, rows_affected=parameter_case.expected_rows_affected)
    if parameter_case.expected_result_data is not None:
        assert_result_data(result, parameter_case.expected_result_data)
    if parameter_case.verification_statement is not None and parameter_case.expected_verification_data is not None:
        verification = await _execute_async(
            async_driver,
            _with_table(parameter_case.verification_statement, case.table),
            parameter_case.verification_parameters,
        )
        assert_result_data(verification, parameter_case.expected_verification_data)


def assert_sync_parameter_style_contract(
    driver: object, case: DriverCase, parameter_style_case: ParameterStyleCase
) -> None:
    """Assert sync drivers bind one parameter style case correctly."""
    if parameter_style_case.method == "execute_many" and not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    sync_driver = cast("SyncContractDriver", driver)
    _seed_sync(sync_driver, parameter_style_case.setup_rows, case.table, case)

    style_statement = _with_table(parameter_style_case.statement, case.table)
    if parameter_style_case.method == "execute_many":
        result = sync_driver.execute_many(style_statement, parameter_style_case.parameters)
    else:
        result = _execute_sync(sync_driver, style_statement, parameter_style_case.parameters)

    if parameter_style_case.expected_rows_affected is not None and _reports_execute_rows_affected(
        case, parameter_style_case.method
    ):
        assert_sql_result(result, rows_affected=parameter_style_case.expected_rows_affected)
    if parameter_style_case.expected_result_data is not None:
        assert_result_data(result, parameter_style_case.expected_result_data)
    if (
        parameter_style_case.verification_statement is not None
        and parameter_style_case.expected_verification_data is not None
    ):
        verification = _execute_sync(
            sync_driver,
            _with_table(parameter_style_case.verification_statement, case.table),
            parameter_style_case.verification_parameters,
        )
        assert_result_data(verification, parameter_style_case.expected_verification_data)


async def assert_async_parameter_style_contract(
    driver: object, case: DriverCase, parameter_style_case: ParameterStyleCase
) -> None:
    """Assert async drivers bind one parameter style case correctly."""
    if parameter_style_case.method == "execute_many" and not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    async_driver = cast("AsyncContractDriver", driver)
    await _seed_async(async_driver, parameter_style_case.setup_rows, case.table, case)

    style_statement = _with_table(parameter_style_case.statement, case.table)
    if parameter_style_case.method == "execute_many":
        result = await async_driver.execute_many(style_statement, parameter_style_case.parameters)
    else:
        result = await _execute_async(async_driver, style_statement, parameter_style_case.parameters)

    if parameter_style_case.expected_rows_affected is not None and _reports_execute_rows_affected(
        case, parameter_style_case.method
    ):
        assert_sql_result(result, rows_affected=parameter_style_case.expected_rows_affected)
    if parameter_style_case.expected_result_data is not None:
        assert_result_data(result, parameter_style_case.expected_result_data)
    if (
        parameter_style_case.verification_statement is not None
        and parameter_style_case.expected_verification_data is not None
    ):
        verification = await _execute_async(
            async_driver,
            _with_table(parameter_style_case.verification_statement, case.table),
            parameter_style_case.verification_parameters,
        )
        assert_result_data(verification, parameter_style_case.expected_verification_data)


def _vector_table_sql(case: DriverCase, table: str, dimension: int = 3) -> str:
    if case.dialect == "oracle":
        return (
            f"CREATE TABLE {table} ("
            "id NUMBER PRIMARY KEY, "
            "content VARCHAR2(100) NOT NULL, "
            f"embedding VECTOR({dimension}, FLOAT32)"
            ")"
        )
    return f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, content TEXT NOT NULL, embedding DOUBLE[{dimension}])"


def _enable_vector_runtime_sync(driver: "SyncContractDriver", case: DriverCase) -> None:
    if case.dialect != "duckdb":
        return
    try:
        driver.execute_script("INSTALL vss")
        driver.execute_script("LOAD vss")
    except Exception as exc:
        pytest.skip(f"DuckDB VSS unavailable: {exc}")


def _seed_vector_table_sync(driver: "SyncContractDriver", case: DriverCase, table: str) -> None:
    rows: tuple[tuple[int, str, object], ...]
    if case.dialect == "oracle":
        rows = ((1, "doc1", "[0.1, 0.2, 0.3]"), (2, "doc2", "[0.4, 0.5, 0.6]"), (3, "doc3", "[0.7, 0.8, 0.9]"))
        for row in rows:
            driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, :3)", row)
    else:
        rows = ((1, "doc1", [0.1, 0.2, 0.3]), (2, "doc2", [0.4, 0.5, 0.6]), (3, "doc3", [0.7, 0.8, 0.9]))
        for row in rows:
            driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", row)
    driver.commit()


async def _seed_vector_table_async(driver: "AsyncContractDriver", case: DriverCase, table: str) -> None:
    if case.dialect == "oracle":
        rows: tuple[tuple[int, str, object], ...] = (
            (1, "doc1", "[0.1, 0.2, 0.3]"),
            (2, "doc2", "[0.4, 0.5, 0.6]"),
            (3, "doc3", "[0.7, 0.8, 0.9]"),
        )
        for row in rows:
            await driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, :3)", row)
    else:
        rows = ((1, "doc1", [0.1, 0.2, 0.3]), (2, "doc2", [0.4, 0.5, 0.6]), (3, "doc3", [0.7, 0.8, 0.9]))
        for row in rows:
            await driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", row)
    await driver.commit()


def _assert_vector_result_order(rows: list[dict[str, Any]]) -> None:
    normalized = [_lower_keys(row) for row in rows]
    assert [row["content"] for row in normalized] == ["doc1", "doc2", "doc3"]
    assert normalized[0]["distance"] < normalized[1]["distance"]
    assert normalized[1]["distance"] < normalized[2]["distance"]


def _assert_vector_score_range(score: object) -> None:
    assert isinstance(score, int | float | Decimal)
    value = float(score)
    assert (
        -1 <= value <= 1
        or math.isclose(value, 1.0, rel_tol=1e-9, abs_tol=1e-9)
        or math.isclose(value, -1.0, rel_tol=1e-9, abs_tol=1e-9)
    )


def _insert_vector_sync(
    driver: "SyncContractDriver", case: DriverCase, table: str, row: tuple[int, str, object]
) -> None:
    if case.dialect == "oracle":
        driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, :3)", row)
    else:
        driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", row)


async def _insert_vector_async(
    driver: "AsyncContractDriver", case: DriverCase, table: str, row: tuple[int, str, object]
) -> None:
    if case.dialect == "oracle":
        await driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, :3)", row)
    else:
        await driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", row)


def assert_sync_vector_contract(driver: object, case: DriverCase) -> None:
    """Assert sync vector distance/similarity builder execution for cases with native vector tables."""
    if not case.supports_vector:
        pytest.skip(f"{case.id} does not support vector execution")
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "vector")
    _enable_vector_runtime_sync(sync_driver, case)
    _drop_vector_table_sync(sync_driver, case, table)
    sync_driver.execute_script(_vector_table_sql(case, table))
    try:
        _seed_vector_table_sync(sync_driver, case, table)

        distance = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .order_by("distance")
        )
        _assert_vector_result_order(sync_driver.execute(distance).get_data())

        threshold = (
            sql.select("content").from_(table).where(sql.column("embedding").vector_distance([0.1, 0.2, 0.3]) < 0.3)
        )
        threshold_rows = [_lower_keys(row) for row in sync_driver.execute(threshold).get_data()]
        assert len(threshold_rows) == 1
        assert threshold_rows[0]["content"] == "doc1"

        cosine = (
            sql
            .select(
                "content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="cosine").alias("distance")
            )
            .from_(table)
            .order_by("distance")
        )
        assert _lower_keys(sync_driver.execute(cosine).get_data()[0])["content"] == "doc1"

        inner_product = (
            sql
            .select(
                "content",
                sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="inner_product").alias("distance"),
            )
            .from_(table)
            .order_by("distance")
        )
        assert len(sync_driver.execute(inner_product).get_data()) == 3

        if case.dialect == "oracle":
            euclidean_squared = (
                sql
                .select(
                    "content",
                    sql
                    .column("embedding")
                    .vector_distance([0.1, 0.2, 0.3], metric="euclidean_squared")
                    .alias("distance"),
                )
                .from_(table)
                .order_by("distance")
            )
            assert _lower_keys(sync_driver.execute(euclidean_squared).get_data()[0])["content"] == "doc1"

        similarity = (
            sql
            .select("content", sql.column("embedding").cosine_similarity([0.1, 0.2, 0.3]).alias("score"))
            .from_(table)
            .order_by(sql.column("score").desc())
        )
        similarity_rows = [_lower_keys(row) for row in sync_driver.execute(similarity).get_data()]
        assert similarity_rows[0]["content"] == "doc1"
        assert similarity_rows[0]["score"] > similarity_rows[1]["score"]

        top_k = (
            sql
            .select("content", sql.column("embedding").cosine_similarity([0.1, 0.2, 0.3]).alias("score"))
            .from_(table)
            .order_by(sql.column("score").desc())
            .limit(2)
        )
        top_k_rows = [_lower_keys(row) for row in sync_driver.execute(top_k).get_data()]
        assert [row["content"] for row in top_k_rows] == ["doc1", "doc2"]
        for row in similarity_rows:
            _assert_vector_score_range(row["score"])

        multi = sql.select(
            "content",
            sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="euclidean").alias("euclidean_dist"),
            sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="cosine").alias("cosine_dist"),
        ).from_(table)
        for row in sync_driver.execute(multi).get_data():
            normalized = _lower_keys(row)
            assert normalized["euclidean_dist"] is not None
            assert normalized["cosine_dist"] is not None

        if case.dialect == "oracle":
            sync_driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, NULL)", (4, "doc_null"))
        else:
            sync_driver.execute(f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", (4, "doc_null", None))
        not_null = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .where(sql.column("embedding").is_not_null())
            .order_by("distance")
        )
        assert all(_lower_keys(row)["content"] != "doc_null" for row in sync_driver.execute(not_null).get_data())

        combined = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .where(
                (sql.column("embedding").vector_distance([0.1, 0.2, 0.3]) < 1.0)
                & (sql.column("content").in_(["doc1", "doc2"]))
            )
            .order_by("distance")
        )
        assert len(sync_driver.execute(combined).get_data()) == 2

        run_sync_vector_residuals(sync_driver, case, table)
    finally:
        _drop_vector_table_sync(sync_driver, case, table)


async def assert_async_vector_contract(driver: object, case: DriverCase) -> None:
    """Async mirror of assert_sync_vector_contract."""
    if not case.supports_vector:
        pytest.skip(f"{case.id} does not support vector execution")
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "vector")
    await _drop_vector_table_async(async_driver, case, table)
    await async_driver.execute_script(_vector_table_sql(case, table))
    try:
        await _seed_vector_table_async(async_driver, case, table)

        distance = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .order_by("distance")
        )
        _assert_vector_result_order((await async_driver.execute(distance)).get_data())

        threshold = (
            sql.select("content").from_(table).where(sql.column("embedding").vector_distance([0.1, 0.2, 0.3]) < 0.3)
        )
        threshold_rows = [_lower_keys(row) for row in (await async_driver.execute(threshold)).get_data()]
        assert len(threshold_rows) == 1
        assert threshold_rows[0]["content"] == "doc1"

        cosine = (
            sql
            .select(
                "content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="cosine").alias("distance")
            )
            .from_(table)
            .order_by("distance")
        )
        assert _lower_keys((await async_driver.execute(cosine)).get_data()[0])["content"] == "doc1"

        inner_product = (
            sql
            .select(
                "content",
                sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="inner_product").alias("distance"),
            )
            .from_(table)
            .order_by("distance")
        )
        assert len((await async_driver.execute(inner_product)).get_data()) == 3

        if case.dialect == "oracle":
            euclidean_squared = (
                sql
                .select(
                    "content",
                    sql
                    .column("embedding")
                    .vector_distance([0.1, 0.2, 0.3], metric="euclidean_squared")
                    .alias("distance"),
                )
                .from_(table)
                .order_by("distance")
            )
            assert _lower_keys((await async_driver.execute(euclidean_squared)).get_data()[0])["content"] == "doc1"

        similarity = (
            sql
            .select("content", sql.column("embedding").cosine_similarity([0.1, 0.2, 0.3]).alias("score"))
            .from_(table)
            .order_by(sql.column("score").desc())
        )
        similarity_rows = [_lower_keys(row) for row in (await async_driver.execute(similarity)).get_data()]
        assert similarity_rows[0]["content"] == "doc1"
        assert similarity_rows[0]["score"] > similarity_rows[1]["score"]

        top_k = (
            sql
            .select("content", sql.column("embedding").cosine_similarity([0.1, 0.2, 0.3]).alias("score"))
            .from_(table)
            .order_by(sql.column("score").desc())
            .limit(2)
        )
        top_k_rows = [_lower_keys(row) for row in (await async_driver.execute(top_k)).get_data()]
        assert [row["content"] for row in top_k_rows] == ["doc1", "doc2"]
        for row in similarity_rows:
            _assert_vector_score_range(row["score"])

        multi = sql.select(
            "content",
            sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="euclidean").alias("euclidean_dist"),
            sql.column("embedding").vector_distance([0.1, 0.2, 0.3], metric="cosine").alias("cosine_dist"),
        ).from_(table)
        for row in (await async_driver.execute(multi)).get_data():
            normalized = _lower_keys(row)
            assert normalized["euclidean_dist"] is not None
            assert normalized["cosine_dist"] is not None

        if case.dialect == "oracle":
            await async_driver.execute(
                f"INSERT INTO {table} (id, content, embedding) VALUES (:1, :2, NULL)", (4, "doc_null")
            )
        else:
            await async_driver.execute(
                f"INSERT INTO {table} (id, content, embedding) VALUES (?, ?, ?)", (4, "doc_null", None)
            )
        not_null = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .where(sql.column("embedding").is_not_null())
            .order_by("distance")
        )
        assert all(
            _lower_keys(row)["content"] != "doc_null" for row in (await async_driver.execute(not_null)).get_data()
        )

        combined = (
            sql
            .select("content", sql.column("embedding").vector_distance([0.1, 0.2, 0.3]).alias("distance"))
            .from_(table)
            .where(
                (sql.column("embedding").vector_distance([0.1, 0.2, 0.3]) < 1.0)
                & (sql.column("content").in_(["doc1", "doc2"]))
            )
            .order_by("distance")
        )
        assert len((await async_driver.execute(combined)).get_data()) == 2

        await run_async_vector_residuals(async_driver, case, table)
    finally:
        await _drop_vector_table_async(async_driver, case, table)


DRIVER_FEATURES_SCOPE = "driver_features"


def assert_sync_driver_features_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-feature proofs (COPY, SET-variable persistence, native types), if any."""
    dispatch_sync_extra_assertions(driver, case, DRIVER_FEATURES_SCOPE)


async def assert_async_driver_features_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-feature proofs (COPY, SET-variable persistence, native types), if any."""
    await dispatch_async_extra_assertions(driver, case, DRIVER_FEATURES_SCOPE)


class _ColumnCaseRow(msgspec.Struct):
    """Lowercase-field struct used to probe implicit uppercase column-name casing."""

    id: int
    name: str


def _column_case_table(case: DriverCase) -> str:
    return f"colcase_{case.adapter}_{case.mode}"


def _column_case_sql(case: DriverCase, table: str) -> "tuple[str, str]":
    """Return the dialect's CREATE TABLE and parameterized INSERT for the column-casing table."""
    if case.dialect == "db2":
        return (
            f"CREATE TABLE {table} (id INTEGER NOT NULL PRIMARY KEY, name VARCHAR(50))",
            f"INSERT INTO {table} (id, name) VALUES (?, ?)",
        )
    if case.dialect == "snowflake":
        return (f"CREATE TABLE {table} (id INTEGER, name VARCHAR(50))", f"INSERT INTO {table} (id, name) VALUES (?, ?)")
    return (
        f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))",
        f"INSERT INTO {table} (id, name) VALUES (:1, :2)",
    )


def assert_sync_lowercase_columns_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert implicit uppercase columns hydrate lowercase by default and uppercase when the feature is disabled."""
    table = _column_case_table(case)
    create, insert = _column_case_sql(case, table)

    default_config = make_config()
    try:
        with default_config.provide_session() as session:
            _drop_column_case_table_sync(session, case, table)
            session.execute_script(create)
            session.execute(insert, (1, "widget"))
            result = session.execute(f"SELECT id, name FROM {table}")
            row = result.get_first()
            assert row is not None
            assert "id" in row and "ID" not in row
            hydrated = result.get_first(schema_type=_ColumnCaseRow)
            assert hydrated is not None
            assert hydrated.id == 1
            assert hydrated.name == "widget"
            _drop_column_case_table_sync(session, case, table)
    finally:
        default_config.close_pool()

    disabled_config = make_config(driver_features={"enable_lowercase_column_names": False})
    try:
        with disabled_config.provide_session() as session:
            _drop_column_case_table_sync(session, case, table)
            session.execute_script(create)
            session.execute(insert, (1, "widget"))
            result = session.execute(f"SELECT id, name FROM {table}")
            row = result.get_first()
            assert row is not None
            assert "ID" in row and "id" not in row
            with pytest.raises(msgspec.ValidationError):
                result.get_first(schema_type=_ColumnCaseRow)
            _drop_column_case_table_sync(session, case, table)
    finally:
        disabled_config.close_pool()


async def assert_async_lowercase_columns_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Async mirror of assert_sync_lowercase_columns_contract."""
    table = _column_case_table(case)
    create, insert = _column_case_sql(case, table)

    default_config = make_config()
    try:
        async with default_config.provide_session() as session:
            await _drop_column_case_table_async(session, case, table)
            await session.execute_script(create)
            await session.execute(insert, (1, "widget"))
            result = await session.execute(f"SELECT id, name FROM {table}")
            row = result.get_first()
            assert row is not None
            assert "id" in row and "ID" not in row
            hydrated = result.get_first(schema_type=_ColumnCaseRow)
            assert hydrated is not None
            assert hydrated.id == 1
            assert hydrated.name == "widget"
            await _drop_column_case_table_async(session, case, table)
    finally:
        await default_config.close_pool()

    disabled_config = make_config(driver_features={"enable_lowercase_column_names": False})
    try:
        async with disabled_config.provide_session() as session:
            await _drop_column_case_table_async(session, case, table)
            await session.execute_script(create)
            await session.execute(insert, (1, "widget"))
            result = await session.execute(f"SELECT id, name FROM {table}")
            row = result.get_first()
            assert row is not None
            assert "ID" in row and "id" not in row
            with pytest.raises(msgspec.ValidationError):
                result.get_first(schema_type=_ColumnCaseRow)
            await _drop_column_case_table_async(session, case, table)
    finally:
        await disabled_config.close_pool()


def _marking_deserializer(value: "str | bytes") -> object:
    decoded = from_json(value)
    if isinstance(decoded, dict):
        decoded["extra_marker"] = True
    return decoded


def _assert_json_serializer_read(case: DriverCase, stored: object, payload: "dict[str, str]") -> None:
    """DuckDB returns the serialized JSON string; sqlite/mysql deserialize (custom deserializer adds a marker)."""
    if case.dialect == "duckdb":
        assert stored == to_json(payload)
    else:
        assert isinstance(stored, dict)
        assert stored["foo"] == "bar"
        assert stored["extra_marker"] is True


def assert_sync_custom_json_serializer_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert a custom json_serializer driver feature is invoked when binding a dict to a JSON column."""
    payloads: list[object] = []

    def tracking_serializer(value: object) -> str:
        payloads.append(value)
        return to_json(value)

    features: dict[str, Any] = {"json_serializer": tracking_serializer, "json_deserializer": _marking_deserializer}
    if case.dialect == "sqlite":
        import sqlite3

        features["enable_custom_adapters"] = True
        config = make_config(driver_features=features, connection_overrides={"detect_types": sqlite3.PARSE_DECLTYPES})
    else:
        config = make_config(driver_features=features)

    table = _pc_table(case, "jsonser")
    payload = {"foo": "bar"}
    try:
        with config.provide_session() as session:
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
            session.execute_script(f"CREATE TABLE {table} (data JSON)")
            session.execute(f"INSERT INTO {table} (data) VALUES (?)", (payload,))
            session.commit()
            assert payloads
            assert payloads[0] == payload
            stored = session.execute(f"SELECT data FROM {table}").get_data()[0]["data"]
            _assert_json_serializer_read(case, stored, payload)
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
    finally:
        config.close_pool()


async def assert_async_custom_json_serializer_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Async mirror of assert_sync_custom_json_serializer_contract (mysql adapters)."""
    payloads: list[object] = []

    def tracking_serializer(value: object) -> str:
        payloads.append(value)
        return to_json(value)

    features: dict[str, Any] = {"json_serializer": tracking_serializer, "json_deserializer": _marking_deserializer}
    config = make_config(driver_features=features)

    table = _pc_table(case, "jsonser")
    payload = {"foo": "bar"}
    try:
        async with config.provide_session() as session:
            await session.execute_script(f"DROP TABLE IF EXISTS {table}")
            await session.execute_script(f"CREATE TABLE {table} (data JSON)")
            await session.execute(f"INSERT INTO {table} (data) VALUES (?)", (payload,))
            await session.commit()
            assert payloads
            assert payloads[0] == payload
            stored = (await session.execute(f"SELECT data FROM {table}")).get_data()[0]["data"]
            _assert_json_serializer_read(case, stored, payload)
            await session.execute_script(f"DROP TABLE IF EXISTS {table}")
    finally:
        await config.close_pool()


def assert_sync_custom_type_adapters_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert the sqlite enable_custom_adapters feature hydrates JSON columns to dict/list (str without it)."""
    import sqlite3

    table = _pc_table(case, "adapters")
    test_dict = {"key": "value", "count": 42}
    test_list = [1, 2, 3, "four"]

    enabled = make_config(
        driver_features={"enable_custom_adapters": True}, connection_overrides={"detect_types": sqlite3.PARSE_DECLTYPES}
    )
    try:
        with enabled.provide_session() as session:
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
            session.execute(f"CREATE TABLE {table} (id INTEGER, data JSON, items JSON)")
            session.execute(
                f"INSERT INTO {table} (id, data, items) VALUES (?, ?, ?)",
                (1, json.dumps(test_dict), json.dumps(test_list)),
            )
            session.commit()
            row = session.select_one(f"SELECT data, items FROM {table} WHERE id = 1")
            assert row["data"] == test_dict
            assert row["items"] == test_list
    finally:
        enabled.close_pool()

    disabled = make_config()
    try:
        with disabled.provide_session() as session:
            session.execute_script(f"DROP TABLE IF EXISTS {table}")
            session.execute(f"CREATE TABLE {table} (id INTEGER, data TEXT)")
            session.execute(f"INSERT INTO {table} (id, data) VALUES (?, ?)", (1, json.dumps(test_dict)))
            session.commit()
            row = session.select_one(f"SELECT data FROM {table} WHERE id = 1")
            assert isinstance(row["data"], str)
            assert json.loads(row["data"]) == test_dict
    finally:
        disabled.close_pool()


async def assert_async_custom_type_adapters_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Async mirror of the sqlite custom-adapter enable-false semantics contract."""
    import sqlite3

    table = _pc_table(case, "adapters")
    test_dict = {"key": "value", "count": 42}
    test_list = [1, 2, 3, "four"]

    enabled = make_config(
        driver_features={"enable_custom_adapters": True}, connection_overrides={"detect_types": sqlite3.PARSE_DECLTYPES}
    )
    try:
        async with enabled.provide_session() as session:
            await session.execute_script(f"DROP TABLE IF EXISTS {table}")
            await session.execute(f"CREATE TABLE {table} (id INTEGER, data JSON, items JSON)")
            await session.execute(
                f"INSERT INTO {table} (id, data, items) VALUES (?, ?, ?)",
                (1, json.dumps(test_dict), json.dumps(test_list)),
            )
            await session.commit()
            row = await session.select_one(f"SELECT data, items FROM {table} WHERE id = 1")
            assert row["data"] == test_dict
            assert row["items"] == test_list
    finally:
        await enabled.close_pool()

    disabled = make_config()
    try:
        async with disabled.provide_session() as session:
            await session.execute_script(f"DROP TABLE IF EXISTS {table}")
            await session.execute(f"CREATE TABLE {table} (id INTEGER, data TEXT)")
            await session.execute(f"INSERT INTO {table} (id, data) VALUES (?, ?)", (1, json.dumps(test_dict)))
            await session.commit()
            row = await session.select_one(f"SELECT data FROM {table} WHERE id = 1")
            assert isinstance(row["data"], str)
            assert json.loads(row["data"]) == test_dict
    finally:
        await disabled.close_pool()


_DRIVER_FEATURE_PARITY_ROWS = (
    ContractRow("feature-a", 1, "note-a"),
    ContractRow("feature-b", 2, None),
    ContractRow("feature-c", 3, "note-c"),
)


def _expected_feature_rows(rows: tuple[ContractRow, ...] = _DRIVER_FEATURE_PARITY_ROWS) -> list[dict[str, object]]:
    return [{"name": row.name, "value": row.value, "note": row.note} for row in rows]


def _assert_row_format_matches_data(result: SQLResult, expected_rows: list[dict[str, object]]) -> None:
    assert result.get_data() == expected_rows
    assert result.data is not None
    if not result.data:
        return
    row_format = result._row_format  # pyright: ignore[reportPrivateUsage]
    first = result.data[0]
    if isinstance(first, dict):
        assert row_format == "dict"
        return
    if isinstance(first, Mapping):
        assert row_format in {"dict", "record"}
        return
    if hasattr(first, "keys"):
        assert row_format == "record"
        return
    assert row_format == "tuple"


def _row_format_config_kwargs(case: DriverCase) -> dict[str, Any]:
    if case.row_format_config == "psycopg":
        from psycopg.rows import dict_row

        return {"connection_overrides": {"row_factory": dict_row}}
    if case.row_format_config == "sqlite":
        return {"driver_features": {"row_factory": "dict"}}
    return {}


def _async_row_format_config_kwargs(case: DriverCase) -> dict[str, Any]:
    if case.row_format_config == "psycopg":
        from psycopg.rows import dict_row

        return {"connection_overrides": {"row_factory": dict_row}}
    if case.row_format_config == "aiosqlite":
        return {"driver_features": {"row_factory": "dict"}}
    return {}


def assert_sync_driver_feature_parity_contract(driver: object, case: DriverCase) -> None:
    """Assert buffered, native row-stream, and Arrow rows agree for one canonical fixture."""
    if not (case.supports_native_row_streaming or case.supports_arrow):
        pytest.skip(f"{case.adapter} has no row-stream or Arrow feature path")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    _seed_sync(sync_driver, _DRIVER_FEATURE_PARITY_ROWS, table, case)
    expected = _expected_feature_rows()

    buffered = sync_driver.execute(table.select_ordered_sql).get_data()
    assert buffered == expected

    if case.supports_native_row_streaming:
        with sync_driver.select_stream(table.select_ordered_sql, chunk_size=1) as stream:
            assert list(stream) == expected

    if case.supports_arrow:
        assert sync_driver.select_to_arrow(table.select_ordered_sql).data.to_pylist() == expected


async def assert_async_driver_feature_parity_contract(driver: object, case: DriverCase) -> None:
    """Async mirror of the buffered/native-stream/Arrow parity contract."""
    if not (case.supports_native_row_streaming or case.supports_arrow):
        pytest.skip(f"{case.adapter} has no row-stream or Arrow feature path")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    await _seed_async(async_driver, _DRIVER_FEATURE_PARITY_ROWS, table, case)
    expected = _expected_feature_rows()

    buffered = (await async_driver.execute(table.select_ordered_sql)).get_data()
    assert buffered == expected

    if case.supports_native_row_streaming:
        async with async_driver.select_stream(table.select_ordered_sql, chunk_size=1) as stream:
            assert [row async for row in stream] == expected

    if case.supports_arrow:
        assert (await async_driver.select_to_arrow(table.select_ordered_sql)).data.to_pylist() == expected


def assert_sync_driver_feature_row_format_contract(make_config: SyncConfigFactory | None, case: DriverCase) -> None:
    """Assert configured row factories are tagged consistently with their materialized data."""
    if make_config is None:
        pytest.skip(f"{case.adapter} has no config factory for row-format verification")
    config = make_config(**_row_format_config_kwargs(case))
    try:
        with config.provide_session() as session:
            sync_driver = session
            _reset_contract_table_sync(sync_driver, case)
            _seed_sync(sync_driver, _DRIVER_FEATURE_PARITY_ROWS, case.table, case)
            result = assert_sql_result(sync_driver.execute(case.table.select_ordered_sql))
            _assert_row_format_matches_data(result, _expected_feature_rows())
    finally:
        config.close_pool()


async def assert_async_driver_feature_row_format_contract(
    make_config: AsyncConfigFactory | None, case: DriverCase
) -> None:
    """Async mirror of the configured row-factory row-format contract."""
    if make_config is None:
        pytest.skip(f"{case.adapter} has no config factory for row-format verification")
    config = make_config(**_async_row_format_config_kwargs(case))
    try:
        async with config.provide_session() as session:
            async_driver = session
            await _reset_contract_table_async(async_driver, case)
            await _seed_async(async_driver, _DRIVER_FEATURE_PARITY_ROWS, case.table, case)
            result = assert_sql_result(await async_driver.execute(case.table.select_ordered_sql))
            _assert_row_format_matches_data(result, _expected_feature_rows())
    finally:
        await config.close_pool()


__all__ = (
    "DRIVER_FEATURES_SCOPE",
    "PARAM_CODECS_SCOPE",
    "_drop_vector_table_async",
    "_drop_vector_table_sync",
    "_insert_vector_async",
    "_insert_vector_sync",
    "_vector_table_sql",
    "assert_async_custom_json_serializer_contract",
    "assert_async_custom_type_adapters_contract",
    "assert_async_driver_feature_parity_contract",
    "assert_async_driver_feature_row_format_contract",
    "assert_async_driver_features_contract",
    "assert_async_lowercase_columns_contract",
    "assert_async_param_codecs_contract",
    "assert_async_parameter_contract",
    "assert_async_parameter_style_contract",
    "assert_async_parameter_values_are_data_contract",
    "assert_async_uuid_feature_contract",
    "assert_async_vector_contract",
    "assert_sync_custom_json_serializer_contract",
    "assert_sync_custom_type_adapters_contract",
    "assert_sync_driver_feature_parity_contract",
    "assert_sync_driver_feature_row_format_contract",
    "assert_sync_driver_features_contract",
    "assert_sync_lowercase_columns_contract",
    "assert_sync_param_codecs_contract",
    "assert_sync_parameter_contract",
    "assert_sync_parameter_style_contract",
    "assert_sync_parameter_values_are_data_contract",
    "assert_sync_uuid_feature_contract",
    "assert_sync_vector_contract",
)
