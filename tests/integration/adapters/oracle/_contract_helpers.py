"""Oracle-owned dialect contract helpers and extra-assertion registrations."""

import contextlib
import inspect
from collections.abc import Generator, Mapping
from decimal import Decimal
from typing import Any, cast
from uuid import NAMESPACE_DNS, UUID, uuid1, uuid4, uuid5

import pytest

from sqlspec import SQLResult, StackExecutionError, StatementStack
from sqlspec.builder import Explain
from sqlspec.utils.serializers import from_json, to_json
from tests.integration.adapters._shared._assertions import assert_sql_result
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncConfigFactory,
    AsyncContractDriver,
    SyncConfigFactory,
    SyncContractDriver,
    _arrow_spec_table,
    _as_json_obj,
    _async_drop_table,
    _lower_keys,
    _pc_table,
    _sync_drop_table,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
    register_async_extra_assertion,
    register_async_table_dropper,
    register_async_uuid_feature_verifier,
    register_sync_extra_assertion,
    register_sync_table_dropper,
    register_sync_uuid_feature_verifier,
)
from tests.integration.adapters._shared.behaviors.arrow import ARROW_SPECIFICS_SCOPE
from tests.integration.adapters._shared.behaviors.crud import STATEMENT_STACK_SCOPE
from tests.integration.adapters._shared.behaviors.explain import EXPLAIN_MODIFIERS_SCOPE, _explain_select_sql
from tests.integration.adapters._shared.behaviors.streaming import _STREAMING_SCOPE
from tests.integration.adapters._shared.behaviors.types import DRIVER_FEATURES_SCOPE, PARAM_CODECS_SCOPE


def _assert_oracledb_arraysize(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        next(iter(stream))
        assert stream._source._cursor.arraysize == 10  # pyright: ignore[reportPrivateUsage]
    finally:
        stream.close()


async def _assert_oracledb_arraysize_async(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    stream = async_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        await anext(aiter(stream))
        assert stream._source._cursor.arraysize == 10  # pyright: ignore[reportPrivateUsage]
    finally:
        await stream.aclose()


async def _oracle_native_statement_stack(driver: object, case: DriverCase) -> None:
    """Fold Oracle async native pipeline and continue-on-error stack proofs."""
    async_driver = cast("AsyncContractDriver", driver)
    driver_any = cast("Any", driver)
    if not await driver_any._pipeline_native_supported():
        pytest.skip("Oracle native pipeline unavailable")

    native_table = _pc_table(case, "stack_native")
    error_table = _pc_table(case, "stack_errors")
    await _async_drop_table(async_driver, native_table)
    await _async_drop_table(async_driver, error_table)
    await async_driver.execute(f"CREATE TABLE {native_table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    await async_driver.execute(f"CREATE TABLE {error_table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    await async_driver.commit()

    driver_type = type(driver)
    original_execute_stack_native = getattr(driver_type, "_execute_stack_native")
    call_counter = {"count": 0}

    async def tracking_execute_stack_native(
        self: object, stack: StatementStack, *, continue_on_error: bool
    ) -> tuple[Any, ...]:
        call_counter["count"] += 1
        result = await original_execute_stack_native(self, stack, continue_on_error=continue_on_error)
        return cast("tuple[Any, ...]", result)

    setattr(driver_type, "_execute_stack_native", tracking_execute_stack_native)
    try:
        stack = (
            StatementStack()
            .push_execute(f"INSERT INTO {native_table} (id, name) VALUES (:id, :name)", {"id": 1, "name": "alpha"})
            .push_execute(f"INSERT INTO {native_table} (id, name) VALUES (:id, :name)", {"id": 2, "name": "beta"})
            .push_execute(f"SELECT name FROM {native_table} WHERE id = :id", {"id": 2})
        )
        results = await async_driver.execute_stack(stack)
        assert call_counter["count"] == 1
        assert len(results) == 3
        assert results[0].rows_affected == 1
        assert results[1].rows_affected == 1
        last_result = results[2].result
        assert isinstance(last_result, SQLResult)
        assert last_result.get_data()[0]["name"] == "beta"

        error_stack = (
            StatementStack()
            .push_execute(f"INSERT INTO {error_table} (id, name) VALUES (:id, :name)", {"id": 1, "name": "alpha"})
            .push_execute(f"INSERT INTO {error_table} (id, name) VALUES (:id, :name)", {"id": 1, "name": "duplicate"})
            .push_execute(f"INSERT INTO {error_table} (id, name) VALUES (:id, :name)", {"id": 2, "name": "beta"})
        )
        error_results = await async_driver.execute_stack(error_stack, continue_on_error=True)
        assert len(error_results) == 3
        assert error_results[0].rows_affected == 1
        assert isinstance(error_results[1].error, StackExecutionError)
        assert error_results[2].rows_affected == 1

        verify_result = await async_driver.execute(
            f"SELECT COUNT(*) AS total_rows FROM {error_table} WHERE id = :id", {"id": 2}
        )
        assert verify_result.get_data()[0]["total_rows"] == 1
    finally:
        setattr(driver_type, "_execute_stack_native", original_execute_stack_native)
        await _async_drop_table(async_driver, native_table)
        await _async_drop_table(async_driver, error_table)


def _lower_row(row: "dict[str, Any]") -> "dict[str, Any]":
    return {key.lower(): value for key, value in row.items()}


def _read_lob_sync(value: object) -> object:
    if hasattr(value, "read"):
        return cast(Any, value).read()
    return value


async def _read_lob_async(value: object) -> object:
    import inspect

    if not hasattr(value, "read"):
        return value
    maybe_value = cast(Any, value).read()
    if inspect.isawaitable(maybe_value):
        return await maybe_value
    return maybe_value


_ORACLE_TYPED_DDL = (
    "CREATE TABLE {table} (id NUMBER PRIMARY KEY, text_field VARCHAR2(100), number_field NUMBER, "
    "date_field DATE, clob_field CLOB, raw_field RAW(16))"
)


_ORACLE_TYPED_INSERT = (
    "INSERT INTO {table} (id, text_field, number_field, date_field, clob_field, raw_field) "
    "VALUES (:id, :text_field, :number_field, TO_DATE(:date_text, 'YYYY-MM-DD'), :clob_field, HEXTORAW(:raw_hex))"
)


_ORACLE_TYPED_SELECT = (
    "SELECT id, text_field, number_field, TO_CHAR(date_field, 'YYYY-MM-DD') AS date_text, "
    "clob_field, RAWTOHEX(raw_field) AS raw_hex FROM {table} ORDER BY id"
)


def _oracle_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold Oracle params: typed DATE/CLOB/RAW/NUMBER + NULL binds, identifier-case, bind-count-mismatch (sync)."""
    sync_driver = cast("SyncContractDriver", driver)

    typed = _pc_table(case, "typed")
    _sync_drop_table(sync_driver, typed)
    sync_driver.execute_script(_ORACLE_TYPED_DDL.format(table=typed))
    try:
        sync_driver.execute(
            _ORACLE_TYPED_INSERT.format(table=typed),
            {
                "id": 1,
                "text_field": "typed values",
                "number_field": 42,
                "date_text": "2024-06-15",
                "clob_field": "CLOB content",
                "raw_hex": "DEADBEEF",
            },
        )
        sync_driver.execute(
            _ORACLE_TYPED_INSERT.format(table=typed),
            {"id": 2, "text_field": None, "number_field": None, "date_text": None, "clob_field": None, "raw_hex": None},
        )
        rows = [_lower_row(row) for row in sync_driver.execute(_ORACLE_TYPED_SELECT.format(table=typed)).get_data()]
        assert rows[0]["text_field"] == "typed values"
        assert rows[0]["number_field"] == 42
        assert rows[0]["date_text"] == "2024-06-15"
        assert _read_lob_sync(rows[0]["clob_field"]) == "CLOB content"
        assert rows[0]["raw_hex"] == "DEADBEEF"
        assert rows[1] == {
            "id": 2,
            "text_field": None,
            "number_field": None,
            "date_text": None,
            "clob_field": None,
            "raw_hex": None,
        }
    finally:
        _sync_drop_table(sync_driver, typed)

    ident = sync_driver.execute(
        'SELECT :upper_value AS UPPER_VALUE, :mixed_value AS "MixedCaseValue" FROM dual',
        {"upper_value": "upper", "mixed_value": "mixed"},
    ).get_data()[0]
    assert ident["upper_value"] == "upper"
    assert ident["MixedCaseValue"] == "mixed"

    with pytest.raises(Exception):
        sync_driver.execute("SELECT ? AS first_value, ? AS second_value FROM dual", None)


async def _oracle_param_codecs_async(driver: object, case: DriverCase) -> None:
    """Fold Oracle params: typed DATE/CLOB/RAW/NUMBER + NULL binds, JSON column NULL, identifier-case (async)."""
    async_driver = cast("AsyncContractDriver", driver)

    typed = _pc_table(case, "typed")
    await _async_drop_table(async_driver, typed)
    await async_driver.execute_script(_ORACLE_TYPED_DDL.format(table=typed))
    try:
        await async_driver.execute(
            _ORACLE_TYPED_INSERT.format(table=typed),
            {
                "id": 1,
                "text_field": "async typed values",
                "number_field": 84,
                "date_text": "2025-01-21",
                "clob_field": "Async CLOB content",
                "raw_hex": "FEEDFACE",
            },
        )
        await async_driver.execute(
            _ORACLE_TYPED_INSERT.format(table=typed),
            {"id": 2, "text_field": None, "number_field": None, "date_text": None, "clob_field": None, "raw_hex": None},
        )
        rows = [
            _lower_row(row) for row in (await async_driver.execute(_ORACLE_TYPED_SELECT.format(table=typed))).get_data()
        ]
        assert rows[0]["text_field"] == "async typed values"
        assert rows[0]["number_field"] == 84
        assert rows[0]["date_text"] == "2025-01-21"
        assert await _read_lob_async(rows[0]["clob_field"]) == "Async CLOB content"
        assert rows[0]["raw_hex"] == "FEEDFACE"
        assert rows[1] == {
            "id": 2,
            "text_field": None,
            "number_field": None,
            "date_text": None,
            "clob_field": None,
            "raw_hex": None,
        }
    finally:
        await _async_drop_table(async_driver, typed)

    json_t = _pc_table(case, "json")
    await _async_drop_table(async_driver, json_t)
    await async_driver.execute_script(f"CREATE TABLE {json_t} (id NUMBER PRIMARY KEY, payload JSON)")
    try:
        await async_driver.execute(
            f"INSERT INTO {json_t} (id, payload) VALUES (:id, :payload)", {"id": 1, "payload": None}
        )
        await async_driver.execute(
            f"INSERT INTO {json_t} (id, payload) VALUES (:id, :payload)",
            {"id": 2, "payload": {"status": "ok", "missing": None}},
        )
        json_rows = [
            _lower_row(row)
            for row in (await async_driver.execute(f"SELECT id, payload FROM {json_t} ORDER BY id")).get_data()
        ]
        assert json_rows[0] == {"id": 1, "payload": None}
        assert json_rows[1]["payload"] == {"status": "ok", "missing": None}
    finally:
        await _async_drop_table(async_driver, json_t)

    ident = (
        await async_driver.execute(
            'SELECT :upper_value AS UPPER_VALUE, :mixed_value AS "MixedCaseValue" FROM dual',
            {"upper_value": "upper", "mixed_value": "mixed"},
        )
    ).get_data()[0]
    assert ident["upper_value"] == "upper"
    assert ident["MixedCaseValue"] == "mixed"

    with pytest.raises(Exception):
        await async_driver.execute("SELECT ? AS first_value, ? AS second_value FROM dual", None)


_ORACLE_DROP_CODE = {"TABLE": -942, "SEQUENCE": -2289, "PROCEDURE": -4043}


def _oracle_drop_sql(kind: str, name: str) -> str:
    return (
        f"BEGIN EXECUTE IMMEDIATE 'DROP {kind} {name}'; "
        f"EXCEPTION WHEN OTHERS THEN IF SQLCODE != {_ORACLE_DROP_CODE[kind]} THEN RAISE; END IF; END;"
    )


def _oracle_sequence(driver: object, case: DriverCase) -> None:
    """Fold Oracle sequences: insert via seq.NEXTVAL, read seq.CURRVAL FROM dual, verify the row round-trips."""
    sync_driver = cast("SyncContractDriver", driver)
    seq = f"contract_seq_{case.adapter}_{case.mode}"
    table = _pc_table(case, "seq")
    sync_driver.execute_script(_oracle_drop_sql("TABLE", table))
    sync_driver.execute_script(_oracle_drop_sql("SEQUENCE", seq))
    sync_driver.execute_script(f"CREATE SEQUENCE {seq} START WITH 1 INCREMENT BY 1")
    sync_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    try:
        sync_driver.execute(f"INSERT INTO {table} (id, name) VALUES ({seq}.NEXTVAL, :1)", ("seq_name",))
        last_id = sync_driver.select_value(f"SELECT {seq}.CURRVAL FROM dual")
        row = sync_driver.select_one(f"SELECT id, name FROM {table} WHERE id = :1", (last_id,))
        assert row["name"] == "seq_name"
        assert row["id"] == last_id
    finally:
        sync_driver.execute_script(_oracle_drop_sql("TABLE", table))
        sync_driver.execute_script(_oracle_drop_sql("SEQUENCE", seq))


async def _oracle_sequence_async(driver: object, case: DriverCase) -> None:
    """Async mirror of _oracle_sequence."""
    async_driver = cast("AsyncContractDriver", driver)
    seq = f"contract_seq_{case.adapter}_{case.mode}"
    table = _pc_table(case, "seq")
    await async_driver.execute_script(_oracle_drop_sql("TABLE", table))
    await async_driver.execute_script(_oracle_drop_sql("SEQUENCE", seq))
    await async_driver.execute_script(f"CREATE SEQUENCE {seq} START WITH 1 INCREMENT BY 1")
    await async_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    try:
        await async_driver.execute(f"INSERT INTO {table} (id, name) VALUES ({seq}.NEXTVAL, :1)", ("seq_name",))
        last_id = await async_driver.select_value(f"SELECT {seq}.CURRVAL FROM dual")
        row = await async_driver.select_one(f"SELECT id, name FROM {table} WHERE id = :1", (last_id,))
        assert row["name"] == "seq_name"
        assert row["id"] == last_id
    finally:
        await async_driver.execute_script(_oracle_drop_sql("TABLE", table))
        await async_driver.execute_script(_oracle_drop_sql("SEQUENCE", seq))


def _assert_oracle_batch_errors_result(result: SQLResult) -> None:
    """Verify Oracle batch-errors metadata from a three-row insert with one duplicate."""
    assert result.rows_affected == 2
    errors = result.metadata["oracle_batch_errors"]
    assert len(errors) == 1
    assert errors[0]["offset"] == 1
    assert errors[0]["code"] == 1
    assert "ORA-" in errors[0]["message"]

    row_counts = result.metadata["oracle_dml_row_counts"]
    assert sum(row_counts) == 2


def _oracle_batch_errors(driver: object, case: DriverCase) -> None:
    """Fold Oracle batcherrors/arraydmlrowcounts metadata via per-call execution_args."""
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "batcherr")
    sync_driver.execute_script(_oracle_drop_sql("TABLE", table))
    sync_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    config = sync_driver.statement_config.replace(
        execution_args={"oracle_batch_errors": True, "oracle_array_dml_row_counts": True}
    )
    try:
        result = sync_driver.execute_many(
            f"INSERT INTO {table} (id, name) VALUES (:1, :2)",
            [(1, "first"), (1, "duplicate"), (3, "third")],
            statement_config=config,
        )
        _assert_oracle_batch_errors_result(result)
    finally:
        sync_driver.execute_script(_oracle_drop_sql("TABLE", table))


async def _oracle_batch_errors_async(driver: object, case: DriverCase) -> None:
    """Async mirror of _oracle_batch_errors."""
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "batcherr")
    await async_driver.execute_script(_oracle_drop_sql("TABLE", table))
    await async_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
    config = async_driver.statement_config.replace(
        execution_args={"oracle_batch_errors": True, "oracle_array_dml_row_counts": True}
    )
    try:
        result = await async_driver.execute_many(
            f"INSERT INTO {table} (id, name) VALUES (:1, :2)",
            [(1, "first"), (1, "duplicate"), (3, "third")],
            statement_config=config,
        )
        _assert_oracle_batch_errors_result(result)
    finally:
        await async_driver.execute_script(_oracle_drop_sql("TABLE", table))


def _oracle_plsql(driver: object, case: DriverCase) -> None:
    """Fold Oracle PL/SQL script execution with local variables, control flow, loops, and DML."""
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "plsql")
    sync_driver.execute_script(_oracle_drop_sql("TABLE", table))
    sync_driver.execute_script(
        f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, name VARCHAR2(50), calculated_value NUMBER)"
    )
    try:
        result = sync_driver.execute_script(
            f"""
            DECLARE
                v_base_value NUMBER := 10;
                v_multiplier NUMBER := 3;
                v_result NUMBER;
                v_name VARCHAR2(50) := 'plsql_test';
            BEGIN
                v_result := v_base_value * v_multiplier;

                IF v_result > 25 THEN
                    v_result := v_result + 100;
                END IF;

                INSERT INTO {table} (id, name, calculated_value)
                VALUES (1, v_name, v_result);

                FOR i IN 2..4 LOOP
                    INSERT INTO {table} (id, name, calculated_value)
                    VALUES (i, v_name || '_' || i, v_result + i);
                END LOOP;

                COMMIT;
            END;
            """
        )
        assert isinstance(result, SQLResult)
        rows = [_lower_keys(row) for row in sync_driver.execute(f"SELECT * FROM {table} ORDER BY id").get_data()]
        assert len(rows) == 4
        assert rows[0]["name"] == "plsql_test"
        assert rows[0]["calculated_value"] == 130
    finally:
        sync_driver.execute_script(_oracle_drop_sql("TABLE", table))


async def _oracle_plsql_async(driver: object, case: DriverCase) -> None:
    """Async mirror of _oracle_plsql with a stored procedure invocation path."""
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "proc")
    procedure = _pc_table(case, "plsql_proc")
    await async_driver.execute_script(_oracle_drop_sql("PROCEDURE", procedure))
    await async_driver.execute_script(_oracle_drop_sql("TABLE", table))
    await async_driver.execute_script(
        f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, input_value NUMBER, output_value NUMBER)"
    )
    try:
        await async_driver.execute_script(
            f"""
            CREATE OR REPLACE PROCEDURE {procedure}(
                p_input IN NUMBER,
                p_output OUT NUMBER
            ) AS
            BEGIN
                p_output := p_input * 2 + 10;

                INSERT INTO {table} (id, input_value, output_value)
                VALUES (p_input, p_input, p_output);

                COMMIT;
            END {procedure};
            """
        )
        result = await async_driver.execute_script(
            f"""
            DECLARE
                v_output NUMBER;
            BEGIN
                {procedure}(5, v_output);
                {procedure}(10, v_output);
            END;
            """
        )
        assert isinstance(result, SQLResult)
        rows = [
            _lower_keys(row) for row in (await async_driver.execute(f"SELECT * FROM {table} ORDER BY id")).get_data()
        ]
        assert len(rows) == 2
        assert rows[0]["input_value"] == 5
        assert rows[0]["output_value"] == 20
        assert rows[1]["input_value"] == 10
        assert rows[1]["output_value"] == 30
    finally:
        await async_driver.execute_script(_oracle_drop_sql("PROCEDURE", procedure))
        await async_driver.execute_script(_oracle_drop_sql("TABLE", table))


def _oracle_json_payloads() -> "list[object]":
    """Payloads exercising the native DB_TYPE_JSON path: dict, list[dict], >4000B dict, special values."""
    return [
        {"foo": "bar", "n": 42, "nested": {"x": [1, 2, 3]}},
        [{"a": 1}, {"b": 2}, {"c": [10, 20, 30]}],
        {"big": "x" * 8000, "n": list(range(500))},
        {
            "active": True,
            "deleted": False,
            "missing": None,
            "count": 42,
            "tags": ["alpha", "beta", "gamma"],
            "labels": {"env": "prod", "tier": "primary"},
        },
    ]


def _oracle_json_native(driver: object, case: DriverCase) -> None:
    """Fold Oracle native JSON: dict / list[dict] / >4000B / special-value payloads + executemany round-trip."""
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "json")
    sync_driver.execute_script(_oracle_drop_sql("TABLE", table))
    sync_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, payload JSON)")
    try:
        for row_id, payload in enumerate(_oracle_json_payloads(), start=1):
            sync_driver.execute(f"INSERT INTO {table} (id, payload) VALUES (:1, :2)", (row_id, payload))
            stored = sync_driver.select_one(f"SELECT payload FROM {table} WHERE id = :1", (row_id,))
            assert stored["payload"] == payload
        sync_driver.execute_script(f"DELETE FROM {table}")
        many = [(i, {"index": i, "label": f"row-{i}"}) for i in range(1, 6)]
        sync_driver.execute_many(f"INSERT INTO {table} (id, payload) VALUES (:1, :2)", many)
        rows = sync_driver.execute(f"SELECT id, payload FROM {table} ORDER BY id").get_data()
        assert [(r["id"], r["payload"]) for r in rows] == many
    finally:
        sync_driver.execute_script(_oracle_drop_sql("TABLE", table))


async def _oracle_json_native_async(driver: object, case: DriverCase) -> None:
    """Async mirror of _oracle_json_native."""
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "json")
    await async_driver.execute_script(_oracle_drop_sql("TABLE", table))
    await async_driver.execute_script(f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, payload JSON)")
    try:
        for row_id, payload in enumerate(_oracle_json_payloads(), start=1):
            await async_driver.execute(f"INSERT INTO {table} (id, payload) VALUES (:1, :2)", (row_id, payload))
            stored = await async_driver.select_one(f"SELECT payload FROM {table} WHERE id = :1", (row_id,))
            assert stored["payload"] == payload
        await async_driver.execute_script(f"DELETE FROM {table}")
        many = [(i, {"index": i, "label": f"row-{i}"}) for i in range(1, 6)]
        await async_driver.execute_many(f"INSERT INTO {table} (id, payload) VALUES (:1, :2)", many)
        rows = (await async_driver.execute(f"SELECT id, payload FROM {table} ORDER BY id")).get_data()
        assert [(r["id"], r["payload"]) for r in rows] == many
    finally:
        await async_driver.execute_script(_oracle_drop_sql("TABLE", table))


ORACLE_LOB_FETCH_SCOPE = "oracle_lob_fetch"


_ORACLE_LOB_JSON_PAYLOAD: dict[str, object] = {"integer": 42, "fraction": 1.25, "nested": {"label": "metadata-driven"}}


_ORACLE_OSON_PAYLOAD: dict[str, object] = {"kind": "oson", "tags": ["contract", "oracle"]}


_ORACLE_PLAIN_JSON_TEXT = to_json({"looks": "json", "but": "plain-clob"})


_ORACLE_LONG_CLOB_TEXT = "long oracle clob " + ("x" * 5000)


_ORACLE_PLAIN_BLOB_BYTES = b"plain-oracle-blob"


def _oracle_lob_table(case: DriverCase, suffix: str) -> str:
    return _pc_table(case, f"lob_{suffix}")


def _oracle_lob_select_sql(table: str) -> str:
    return f"SELECT native_json, json_clob, json_blob, plain_clob, plain_blob, long_clob FROM {table} WHERE id = 1"


@contextlib.contextmanager
def _oracle_driver_feature(driver: object, key: str, value: object) -> "Generator[None, None, None]":
    features = cast("Any", driver).driver_features
    missing = object()
    previous = features.get(key, missing)
    features[key] = value
    try:
        yield
    finally:
        if previous is missing:
            features.pop(key, None)
        else:
            features[key] = previous


def _json_dict(value: object) -> dict[str, Any]:
    if isinstance(value, memoryview):
        return cast("dict[str, Any]", from_json(value.tobytes()))
    if isinstance(value, bytes | bytearray):
        return cast("dict[str, Any]", from_json(bytes(value)))
    if isinstance(value, str):
        return cast("dict[str, Any]", from_json(value))
    return cast("dict[str, Any]", value)


def _bytes_value(value: object) -> bytes:
    if isinstance(value, memoryview):
        return value.tobytes()
    if isinstance(value, bytearray):
        return bytes(value)
    return cast("bytes", value)


def _assert_oracle_json_lanes(row: dict[str, object]) -> None:
    native_json = _json_dict(row["native_json"])
    json_clob = _json_dict(row["json_clob"])
    json_blob = _json_dict(row["json_blob"])

    assert native_json["nested"] == _ORACLE_LOB_JSON_PAYLOAD["nested"]
    assert isinstance(native_json["integer"], Decimal)
    assert isinstance(native_json["fraction"], Decimal)
    assert json_clob == _ORACLE_LOB_JSON_PAYLOAD
    assert json_blob == _ORACLE_LOB_JSON_PAYLOAD
    assert type(json_clob["integer"]) is int
    assert type(json_clob["fraction"]) is float
    assert type(json_blob["integer"]) is int
    assert type(json_blob["fraction"]) is float


def _assert_oracle_lob_materialized_row(row: Mapping[str, object]) -> None:
    normalized = _lower_keys(dict(row))
    _assert_oracle_json_lanes(normalized)
    assert normalized["plain_clob"] == _ORACLE_PLAIN_JSON_TEXT
    assert _bytes_value(normalized["plain_blob"]) == _ORACLE_PLAIN_BLOB_BYTES
    assert normalized["long_clob"] == _ORACLE_LONG_CLOB_TEXT


def _assert_oracle_lob_arrow_row(row: Mapping[str, object]) -> None:
    normalized = _lower_keys(dict(row))
    assert normalized["plain_clob"] == _ORACLE_PLAIN_JSON_TEXT
    assert _bytes_value(normalized["plain_blob"]) == _ORACLE_PLAIN_BLOB_BYTES
    assert normalized["long_clob"] == _ORACLE_LONG_CLOB_TEXT


def _read_sync_lob(value: object) -> object:
    read = getattr(value, "read", None)
    assert callable(read)
    return read()


async def _read_async_lob(value: object) -> object:
    read = getattr(value, "read", None)
    assert callable(read)
    result = read()
    if inspect.isawaitable(result):
        result = await result
    return result


def _seed_oracle_lob_fetch_sync(driver: "SyncContractDriver", case: DriverCase, table: str) -> None:
    from sqlspec.adapters.oracledb import OracleBlob, OracleClob

    _sync_drop_table(driver, table)
    driver.execute_script(
        f"""
        CREATE TABLE {table} (
            id NUMBER PRIMARY KEY,
            native_json JSON,
            json_clob CLOB CHECK (json_clob IS JSON),
            json_blob BLOB CHECK (json_blob IS JSON),
            plain_clob CLOB,
            plain_blob BLOB,
            long_clob CLOB
        )
        """
    )
    driver.execute(
        f"""
        INSERT INTO {table}
            (id, native_json, json_clob, json_blob, plain_clob, plain_blob, long_clob)
        VALUES
            (:id, :native_json, :json_clob, :json_blob, :plain_clob, :plain_blob, :long_clob)
        """,
        {
            "id": 1,
            "native_json": _ORACLE_LOB_JSON_PAYLOAD,
            "json_clob": OracleClob(to_json(_ORACLE_LOB_JSON_PAYLOAD)),
            "json_blob": OracleBlob(to_json(_ORACLE_LOB_JSON_PAYLOAD, as_bytes=True)),
            "plain_clob": OracleClob(_ORACLE_PLAIN_JSON_TEXT),
            "plain_blob": OracleBlob(_ORACLE_PLAIN_BLOB_BYTES),
            "long_clob": _ORACLE_LONG_CLOB_TEXT,
        },
    )
    driver.commit()


async def _seed_oracle_lob_fetch_async(driver: "AsyncContractDriver", case: DriverCase, table: str) -> None:
    from sqlspec.adapters.oracledb import OracleBlob, OracleClob

    await _async_drop_table(driver, table)
    await driver.execute_script(
        f"""
        CREATE TABLE {table} (
            id NUMBER PRIMARY KEY,
            native_json JSON,
            json_clob CLOB CHECK (json_clob IS JSON),
            json_blob BLOB CHECK (json_blob IS JSON),
            plain_clob CLOB,
            plain_blob BLOB,
            long_clob CLOB
        )
        """
    )
    await driver.execute(
        f"""
        INSERT INTO {table}
            (id, native_json, json_clob, json_blob, plain_clob, plain_blob, long_clob)
        VALUES
            (:id, :native_json, :json_clob, :json_blob, :plain_clob, :plain_blob, :long_clob)
        """,
        {
            "id": 1,
            "native_json": _ORACLE_LOB_JSON_PAYLOAD,
            "json_clob": OracleClob(to_json(_ORACLE_LOB_JSON_PAYLOAD)),
            "json_blob": OracleBlob(to_json(_ORACLE_LOB_JSON_PAYLOAD, as_bytes=True)),
            "plain_clob": OracleClob(_ORACLE_PLAIN_JSON_TEXT),
            "plain_blob": OracleBlob(_ORACLE_PLAIN_BLOB_BYTES),
            "long_clob": _ORACLE_LONG_CLOB_TEXT,
        },
    )
    await driver.commit()


def _assert_oracle_lob_fetch_true_stream_sync(driver: "SyncContractDriver", table: str) -> None:
    with driver.select_stream(
        f"SELECT plain_clob, plain_blob FROM {table} WHERE id = 1", chunk_size=1, fetch_lobs=True
    ) as stream:
        row = _lower_keys(next(iter(stream)))
        assert _read_sync_lob(row["plain_clob"]) == _ORACLE_PLAIN_JSON_TEXT
        assert _read_sync_lob(row["plain_blob"]) == _ORACLE_PLAIN_BLOB_BYTES


async def _assert_oracle_lob_fetch_true_stream_async(driver: "AsyncContractDriver", table: str) -> None:
    async with driver.select_stream(
        f"SELECT plain_clob, plain_blob FROM {table} WHERE id = 1", chunk_size=1, fetch_lobs=True
    ) as stream:
        row = _lower_keys(await anext(aiter(stream)))
        assert await _read_async_lob(row["plain_clob"]) == _ORACLE_PLAIN_JSON_TEXT
        assert await _read_async_lob(row["plain_blob"]) == _ORACLE_PLAIN_BLOB_BYTES


def _assert_oracle_lob_oson_sync(driver: "SyncContractDriver", case: DriverCase) -> None:
    from sqlspec.adapters.oracledb import OracleBlob

    connection = cast("Any", driver).connection
    encode_oson = getattr(connection, "encode_oson", None)
    if not callable(encode_oson):
        return
    table = _oracle_lob_table(case, "oson")
    _sync_drop_table(driver, table)
    try:
        try:
            driver.execute_script(
                f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, payload BLOB CHECK (payload IS JSON FORMAT OSON))"
            )
        except Exception as exc:
            if "ORA-" in str(exc):
                return
            raise
        driver.execute(
            f"INSERT INTO {table} (id, payload) VALUES (:id, :payload)",
            {"id": 1, "payload": OracleBlob(cast("bytes", encode_oson(_ORACLE_OSON_PAYLOAD)))},
        )
        row = _lower_keys(driver.select_one(f"SELECT payload FROM {table} WHERE id = 1"))
        assert _json_dict(row["payload"]) == _ORACLE_OSON_PAYLOAD
    finally:
        _sync_drop_table(driver, table)


async def _assert_oracle_lob_oson_async(driver: "AsyncContractDriver", case: DriverCase) -> None:
    from sqlspec.adapters.oracledb import OracleBlob

    connection = cast("Any", driver).connection
    encode_oson = getattr(connection, "encode_oson", None)
    if not callable(encode_oson):
        return
    encoded = encode_oson(_ORACLE_OSON_PAYLOAD)
    if inspect.isawaitable(encoded):
        encoded = await encoded
    table = _oracle_lob_table(case, "oson")
    await _async_drop_table(driver, table)
    try:
        try:
            await driver.execute_script(
                f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, payload BLOB CHECK (payload IS JSON FORMAT OSON))"
            )
        except Exception as exc:
            if "ORA-" in str(exc):
                return
            raise
        await driver.execute(
            f"INSERT INTO {table} (id, payload) VALUES (:id, :payload)",
            {"id": 1, "payload": OracleBlob(cast("bytes", encoded))},
        )
        row = _lower_keys(await driver.select_one(f"SELECT payload FROM {table} WHERE id = 1"))
        assert _json_dict(row["payload"]) == _ORACLE_OSON_PAYLOAD
    finally:
        await _async_drop_table(driver, table)


def _oracle_lob_fetch_matrix(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    table = _oracle_lob_table(case, "matrix")
    _seed_oracle_lob_fetch_sync(sync_driver, case, table)
    select_sql = _oracle_lob_select_sql(table)
    try:
        _assert_oracle_lob_materialized_row(sync_driver.select_one(select_sql))
        with _oracle_driver_feature(sync_driver, "fetch_lobs", True):
            _assert_oracle_lob_materialized_row(sync_driver.select_one(select_sql))
        with sync_driver.select_stream(select_sql, chunk_size=1) as stream:
            _assert_oracle_lob_materialized_row(next(iter(stream)))
        _assert_oracle_lob_fetch_true_stream_sync(sync_driver, table)
        _assert_oracle_lob_arrow_row(
            sync_driver.select_to_arrow(
                f"SELECT plain_clob, plain_blob, long_clob FROM {table} WHERE id = 1"
            ).data.to_pylist()[0]
        )
        with _oracle_driver_feature(sync_driver, "fetch_lobs", True):
            _assert_oracle_lob_arrow_row(
                sync_driver.select_to_arrow(
                    f"SELECT plain_clob, plain_blob, long_clob FROM {table} WHERE id = 1"
                ).data.to_pylist()[0]
            )
        _assert_oracle_lob_oson_sync(sync_driver, case)
    finally:
        _sync_drop_table(sync_driver, table)


async def _oracle_lob_fetch_matrix_async(driver: object, case: DriverCase) -> None:
    async_driver = cast("AsyncContractDriver", driver)
    table = _oracle_lob_table(case, "matrix")
    await _seed_oracle_lob_fetch_async(async_driver, case, table)
    select_sql = _oracle_lob_select_sql(table)
    try:
        _assert_oracle_lob_materialized_row(await async_driver.select_one(select_sql))
        with _oracle_driver_feature(async_driver, "fetch_lobs", True):
            _assert_oracle_lob_materialized_row(await async_driver.select_one(select_sql))
        async with async_driver.select_stream(select_sql, chunk_size=1) as stream:
            _assert_oracle_lob_materialized_row(await anext(aiter(stream)))
        await _assert_oracle_lob_fetch_true_stream_async(async_driver, table)
        _assert_oracle_lob_arrow_row(
            (
                await async_driver.select_to_arrow(
                    f"SELECT plain_clob, plain_blob, long_clob FROM {table} WHERE id = 1"
                )
            ).data.to_pylist()[0]
        )
        with _oracle_driver_feature(async_driver, "fetch_lobs", True):
            _assert_oracle_lob_arrow_row(
                (
                    await async_driver.select_to_arrow(
                        f"SELECT plain_clob, plain_blob, long_clob FROM {table} WHERE id = 1"
                    )
                ).data.to_pylist()[0]
            )
        await _assert_oracle_lob_oson_async(async_driver, case)
    finally:
        await _async_drop_table(async_driver, table)


def assert_sync_oracle_lob_fetch_contract(driver: object, case: DriverCase) -> None:
    """Run Oracle's shared LOB fetch matrix proof."""
    dispatch_sync_extra_assertions(driver, case, ORACLE_LOB_FETCH_SCOPE)


async def assert_async_oracle_lob_fetch_contract(driver: object, case: DriverCase) -> None:
    """Run Oracle's shared async LOB fetch matrix proof."""
    await dispatch_async_extra_assertions(driver, case, ORACLE_LOB_FETCH_SCOPE)


def _oracle_uuid_variants() -> "list[tuple[int, UUID]]":
    return [(10, uuid1()), (11, uuid4()), (12, uuid5(NAMESPACE_DNS, "example.com"))]


def _oracle_uuid_sync(make_config: SyncConfigFactory, case: DriverCase) -> None:
    table = _pc_table(case, "uuid")
    create = f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, uuid_col RAW(16))"

    enabled = make_config(driver_features={"enable_uuid_binary": True})
    try:
        with enabled.provide_session() as session:
            session.execute_script(_oracle_drop_sql("TABLE", table))
            session.execute_script(create)
            value = uuid4()
            session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (1, value))
            session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (2, None))
            row = session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (1,))
            assert isinstance(row["uuid_col"], UUID)
            assert row["uuid_col"] == value
            null_row = session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (2,))
            assert null_row["uuid_col"] is None
            batch = _oracle_uuid_variants() + [(i, uuid4()) for i in range(100, 150)]
            session.execute_many(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", batch)
            stored = {
                r["id"]: r["uuid_col"]
                for r in session.execute(f"SELECT id, uuid_col FROM {table} WHERE id >= 10 ORDER BY id").get_data()
            }
            for rid, expected in batch:
                assert isinstance(stored[rid], UUID)
                assert stored[rid] == expected
            assert session.select_value(f"SELECT COUNT(*) FROM {table} WHERE id >= 100") == 50
            session.execute_script(_oracle_drop_sql("TABLE", table))
    finally:
        enabled.close_pool()

    disabled = make_config(driver_features={"enable_uuid_binary": False})
    try:
        with disabled.provide_session() as session:
            session.execute_script(_oracle_drop_sql("TABLE", table))
            session.execute_script(create)
            value = uuid4()
            session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (1, value.bytes))
            row = session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (1,))
            assert isinstance(row["uuid_col"], bytes)
            assert row["uuid_col"] == value.bytes
            session.execute_script(_oracle_drop_sql("TABLE", table))
    finally:
        disabled.close_pool()


async def _oracle_uuid_async(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    table = _pc_table(case, "uuid")
    create = f"CREATE TABLE {table} (id NUMBER PRIMARY KEY, uuid_col RAW(16))"

    enabled = make_config(driver_features={"enable_uuid_binary": True})
    try:
        async with enabled.provide_session() as session:
            await session.execute_script(_oracle_drop_sql("TABLE", table))
            await session.execute_script(create)
            value = uuid4()
            await session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (1, value))
            await session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (2, None))
            row = await session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (1,))
            assert isinstance(row["uuid_col"], UUID)
            assert row["uuid_col"] == value
            null_row = await session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (2,))
            assert null_row["uuid_col"] is None
            batch = _oracle_uuid_variants() + [(i, uuid4()) for i in range(100, 150)]
            await session.execute_many(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", batch)
            stored = {
                r["id"]: r["uuid_col"]
                for r in (
                    await session.execute(f"SELECT id, uuid_col FROM {table} WHERE id >= 10 ORDER BY id")
                ).get_data()
            }
            for rid, expected in batch:
                assert isinstance(stored[rid], UUID)
                assert stored[rid] == expected
            assert await session.select_value(f"SELECT COUNT(*) FROM {table} WHERE id >= 100") == 50
            await session.execute_script(_oracle_drop_sql("TABLE", table))
    finally:
        await enabled.close_pool()

    disabled = make_config(driver_features={"enable_uuid_binary": False})
    try:
        async with disabled.provide_session() as session:
            await session.execute_script(_oracle_drop_sql("TABLE", table))
            await session.execute_script(create)
            value = uuid4()
            await session.execute(f"INSERT INTO {table} (id, uuid_col) VALUES (:1, :2)", (1, value.bytes))
            row = await session.select_one(f"SELECT uuid_col FROM {table} WHERE id = :1", (1,))
            assert isinstance(row["uuid_col"], bytes)
            assert row["uuid_col"] == value.bytes
            await session.execute_script(_oracle_drop_sql("TABLE", table))
    finally:
        await disabled.close_pool()


def _oracle_owned_plan_sql(table: ContractTable) -> str:
    return f"EXPLAIN PLAN SET STATEMENT_ID = 'contract_owned' FOR {_explain_select_sql(table)}"


def _sync_explain_oracle_display(driver: object, case: DriverCase) -> None:
    """Prove managed cleanup and caller-owned plan-table behavior."""
    sync_driver = cast("SyncContractDriver", driver)
    managed = assert_sql_result(sync_driver.execute(Explain(_explain_select_sql(case.table), dialect="oracle").build()))
    assert managed.data
    assert sync_driver.select_value("SELECT COUNT(*) FROM plan_table WHERE statement_id LIKE 'sqlspec_%'") == 0

    owned = assert_sql_result(sync_driver.execute(_oracle_owned_plan_sql(case.table)))
    assert not owned.data

    plan = assert_sql_result(
        sync_driver.execute("SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY(NULL, 'contract_owned', 'TYPICAL'))")
    )
    assert plan.data
    sync_driver.execute("DELETE FROM plan_table WHERE statement_id = 'contract_owned'")


async def _async_explain_oracle_display(driver: object, case: DriverCase) -> None:
    """Prove managed cleanup and caller-owned plan-table behavior (async)."""
    async_driver = cast("AsyncContractDriver", driver)
    managed = assert_sql_result(
        await async_driver.execute(Explain(_explain_select_sql(case.table), dialect="oracle").build())
    )
    assert managed.data
    assert await async_driver.select_value("SELECT COUNT(*) FROM plan_table WHERE statement_id LIKE 'sqlspec_%'") == 0

    owned = assert_sql_result(await async_driver.execute(_oracle_owned_plan_sql(case.table)))
    assert not owned.data

    plan = assert_sql_result(
        await async_driver.execute("SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY(NULL, 'contract_owned', 'TYPICAL'))")
    )
    assert plan.data
    await async_driver.execute("DELETE FROM plan_table WHERE statement_id = 'contract_owned'")


async def _oracle_arrow_specifics(driver: object, case: DriverCase) -> None:
    """Fold Oracle Arrow type preservation, CLOB streaming, and JSON load_from_arrow (async)."""
    import pyarrow as pa

    pytest.importorskip("pandas")
    from pandas.api.types import is_string_dtype

    async_driver = cast("AsyncContractDriver", driver)
    types_table = _arrow_spec_table(case, "types")
    await _async_drop_table(async_driver, types_table)
    await async_driver.execute(
        f"CREATE TABLE {types_table} (id NUMBER, name VARCHAR2(100), price NUMBER, created_at DATE, is_active NUMBER(1))"
    )
    await async_driver.execute(
        f"INSERT ALL INTO {types_table} VALUES (1, 'Item 1', 19.99, DATE '2025-01-01', 1) "
        f"INTO {types_table} VALUES (2, 'Item 2', 29.99, DATE '2025-01-02', 0) SELECT * FROM dual"
    )
    await async_driver.commit()
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {types_table} ORDER BY id")).to_pandas()
        assert len(df) == 2
        assert is_string_dtype(df["name"])
        assert set(df["is_active"].unique()) <= {0, 1}
    finally:
        await _async_drop_table(async_driver, types_table)

    clob_table = _arrow_spec_table(case, "clob")
    await _async_drop_table(async_driver, clob_table)
    await async_driver.execute(f"CREATE TABLE {clob_table} (id NUMBER, description CLOB)")
    await async_driver.execute(f"INSERT INTO {clob_table} VALUES (1, RPAD('A', 2048, 'A'))")
    await async_driver.commit()
    try:
        df = (await async_driver.select_to_arrow(f"SELECT * FROM {clob_table}")).to_pandas()
        assert len(df) == 1
        assert isinstance(df["description"].iloc[0], str)
    finally:
        await _async_drop_table(async_driver, clob_table)

    json_table = _arrow_spec_table(case, "json")
    await _async_drop_table(async_driver, json_table)
    await async_driver.execute(f"CREATE TABLE {json_table} (id NUMBER PRIMARY KEY, payload JSON)")
    await async_driver.commit()
    try:
        payload = {"name": "alpha", "tags": ["north", "east"]}
        arrow_table = pa.table({"id": [1], "payload": pa.array([payload])})
        job = await async_driver.load_from_arrow(json_table, arrow_table)
        row = await async_driver.select_one(f"SELECT payload FROM {json_table} WHERE id = 1")
        assert _as_json_obj(row["payload"]) == payload
        assert job.telemetry["rows_processed"] == arrow_table.num_rows
    finally:
        await _async_drop_table(async_driver, json_table)


def _drop_oracle_table_sync(driver: Any, table: str) -> None:
    driver.execute_script(_oracle_drop_sql("TABLE", table))


async def _drop_oracle_table_async(driver: Any, table: str) -> None:
    await driver.execute_script(_oracle_drop_sql("TABLE", table))


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register Oracle-owned extra assertions and dialect hooks once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_table_dropper("oracle", _drop_oracle_table_sync)
    register_async_table_dropper("oracle", _drop_oracle_table_async)
    register_sync_uuid_feature_verifier("oracle", _oracle_uuid_sync)
    register_async_uuid_feature_verifier("oracle", _oracle_uuid_async)
    register_sync_extra_assertion("streaming_native:oracledb", _STREAMING_SCOPE, _assert_oracledb_arraysize)
    register_async_extra_assertion("streaming_native:oracledb", _STREAMING_SCOPE, _assert_oracledb_arraysize_async)
    register_async_extra_assertion(
        "statement_stack:oracle_native", STATEMENT_STACK_SCOPE, _oracle_native_statement_stack
    )
    register_sync_extra_assertion("param_codecs:oracle", PARAM_CODECS_SCOPE, _oracle_param_codecs)
    register_async_extra_assertion("param_codecs:oracle", PARAM_CODECS_SCOPE, _oracle_param_codecs_async)
    register_sync_extra_assertion("driver_features:oracle_sequence", DRIVER_FEATURES_SCOPE, _oracle_sequence)
    register_async_extra_assertion("driver_features:oracle_sequence", DRIVER_FEATURES_SCOPE, _oracle_sequence_async)
    register_sync_extra_assertion("driver_features:oracle_batch_errors", DRIVER_FEATURES_SCOPE, _oracle_batch_errors)
    register_async_extra_assertion(
        "driver_features:oracle_batch_errors", DRIVER_FEATURES_SCOPE, _oracle_batch_errors_async
    )
    register_sync_extra_assertion("driver_features:oracle_plsql", DRIVER_FEATURES_SCOPE, _oracle_plsql)
    register_async_extra_assertion("driver_features:oracle_plsql", DRIVER_FEATURES_SCOPE, _oracle_plsql_async)
    register_sync_extra_assertion("driver_features:oracle_json_native", DRIVER_FEATURES_SCOPE, _oracle_json_native)
    register_async_extra_assertion(
        "driver_features:oracle_json_native", DRIVER_FEATURES_SCOPE, _oracle_json_native_async
    )
    register_sync_extra_assertion("oracle_lob_fetch:matrix", ORACLE_LOB_FETCH_SCOPE, _oracle_lob_fetch_matrix)
    register_async_extra_assertion("oracle_lob_fetch:matrix", ORACLE_LOB_FETCH_SCOPE, _oracle_lob_fetch_matrix_async)
    register_sync_extra_assertion("explain_modifiers:oracle", EXPLAIN_MODIFIERS_SCOPE, _sync_explain_oracle_display)
    register_async_extra_assertion("explain_modifiers:oracle", EXPLAIN_MODIFIERS_SCOPE, _async_explain_oracle_display)
    register_async_extra_assertion("arrow_specifics:oracle", ARROW_SPECIFICS_SCOPE, _oracle_arrow_specifics)


__all__ = (
    "ORACLE_LOB_FETCH_SCOPE",
    "assert_async_oracle_lob_fetch_contract",
    "assert_sync_oracle_lob_fetch_contract",
    "register_contract_helpers",
)
