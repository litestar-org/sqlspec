"""Unit tests for Databricks output conversion and offline DB-API/Arrow test fakes."""

import datetime as dt
import importlib
import os
import subprocess
import sys
from decimal import Decimal
from typing import Any

import pytest

from sqlspec.adapters.databricks.type_converter import DATABRICKS_SEMI_STRUCTURED_TYPE_CODES, DatabricksOutputConverter
from tests.unit.adapters.test_databricks.conftest import (
    DatabaseError,
    DatabricksConnectionFake,
    DataError,
    FakeDatabricksError,
    IntegrityError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    RequestError,
    ServerOperationError,
    SessionAlreadyClosedError,
    TransactionError,
)


def test_databricks_type_converter_public_exports() -> None:
    """type_converter exports expected semi-structured type codes and converter class."""
    module = importlib.import_module("sqlspec.adapters.databricks.type_converter")
    assert module.__all__ == ("DATABRICKS_SEMI_STRUCTURED_TYPE_CODES", "DatabricksOutputConverter")
    assert DATABRICKS_SEMI_STRUCTURED_TYPE_CODES == frozenset({"VARIANT", "STRUCT", "ARRAY", "MAP", "JSON"})


def test_databricks_type_converter_lazy_import_isolation() -> None:
    """Importing type_converter must not load databricks, pandas, or pyarrow."""
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_root
    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.adapters.databricks.type_converter'); "
        "forbidden = ('databricks', 'databricks.sql', 'pandas', 'pyarrow'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    ("value", "type_code", "expected"),
    [
        ('{"k": 1}', "VARIANT", {"k": 1}),
        ('  {"k": 1}  ', "variant", {"k": 1}),
        ('{"tier": "gold", "tags": [1, 2]}', "  JSON  ", {"tier": "gold", "tags": [1, 2]}),
        ("[1, 2]", "ARRAY<INT>", [1, 2]),
        (b"[1, 2]", "array<string>", [1, 2]),
        (bytearray(b'{"nested": [1, true, null]}'), "STRUCT<nested: ARRAY<STRING>>", {"nested": [1, True, None]}),
        ('{"a": 1, "b": 2}', "MAP<STRING, INT>", {"a": 1, "b": 2}),
        ("null", "VARIANT", None),
        ('"text"', "VARIANT", "text"),
        ("42", "JSON", 42),
    ],
)
def test_semi_structured_value_conversion(value: Any, type_code: str, expected: Any) -> None:
    """Semi-structured type codes decode JSON strings, bytes, and bytearrays."""
    converter = DatabricksOutputConverter()
    assert converter.convert_value(value, type_code=type_code) == expected


@pytest.mark.parametrize(
    ("value", "type_code"),
    [
        ({"a": [1, 2]}, "VARIANT"),
        ([{"id": 1}], "ARRAY<STRUCT<id: INT>>"),
        (None, "VARIANT"),
        (123, "VARIANT"),
        (True, "JSON"),
    ],
)
def test_already_decoded_complex_objects_preserved(value: Any, type_code: str) -> None:
    """Values already decoded by Arrow or Python remain untouched without re-parsing."""
    calls: list[str] = []

    def tracking_deserializer(raw: str) -> Any:
        calls.append(raw)
        return {"unexpected": raw}

    converter = DatabricksOutputConverter(json_deserializer=tracking_deserializer)
    result = converter.convert_value(value, type_code=type_code)
    assert result is value
    assert calls == []


@pytest.mark.parametrize(
    ("value", "type_code"),
    [
        ("{bad", "VARIANT"),
        ("", "VARIANT"),
        ("   ", "JSON"),
        ("unquoted", "STRUCT<a: INT>"),
        (b"\xff\xfe", "VARIANT"),
        (bytearray(b"\xff\xfe"), "ARRAY<STRING>"),
    ],
)
def test_malformed_json_or_non_utf8_returns_original(value: Any, type_code: str) -> None:
    """Malformed JSON payloads and invalid UTF-8 bytes are returned unchanged."""
    converter = DatabricksOutputConverter()
    assert converter.convert_value(value, type_code=type_code) is value


@pytest.mark.parametrize(
    ("value", "type_code"),
    [('{"raw": 1}', "STRING"), ('{"raw": 1}', None), ('{"raw": 1}', 5), ('{"raw": 1}', ""), ("[1, 2]", "VARCHAR(255)")],
)
def test_scalar_and_unknown_type_code_pass_through(value: Any, type_code: str | int | None) -> None:
    """Non-semi-structured, integer, or missing type codes return raw payloads unchanged."""
    converter = DatabricksOutputConverter()
    assert converter.convert_value(value, type_code=type_code) is value


@pytest.mark.parametrize(
    "value",
    [
        Decimal("12345678901234567890.123456"),
        dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        dt.date(2026, 1, 1),
        dt.time(12, 30),
        b"bytes",
        True,
        123,
        1.25,
        "text",
        None,
    ],
)
def test_native_scalars_preserved(value: Any) -> None:
    """Native scalar values pass through with object identity intact."""
    assert DatabricksOutputConverter().convert_value(value) is value


def test_custom_json_deserializer_invoked_with_stripped_text() -> None:
    """Custom json_deserializer receives stripped text on semi-structured values."""
    converter = DatabricksOutputConverter(json_deserializer=lambda text: {"decoded": text})
    assert converter.convert_value("  payload  ", type_code="VARIANT") == {"decoded": "payload"}
    assert converter.convert_variant(b"  bytes-payload  ") == {"decoded": "bytes-payload"}


@pytest.mark.parametrize("error_type", [ValueError, TypeError])
def test_custom_json_deserializer_error_falls_back(error_type: type[Exception]) -> None:
    """ValueError or TypeError from a custom deserializer returns the original value."""

    def failing_deserializer(_text: str) -> Any:
        raise error_type("cannot decode")

    converter = DatabricksOutputConverter(json_deserializer=failing_deserializer)
    raw = '{"k": 1}'
    assert converter.convert_value(raw, type_code="VARIANT") is raw


@pytest.mark.parametrize(
    "exc_cls",
    [
        ServerOperationError,
        RequestError,
        SessionAlreadyClosedError,
        TransactionError,
        DatabaseError,
        OperationalError,
        ProgrammingError,
        IntegrityError,
        DataError,
        NotSupportedError,
        InterfaceError,
    ],
)
def test_fake_databricks_exception_hierarchy(exc_cls: type[FakeDatabricksError]) -> None:
    """All fake Databricks exceptions inherit from FakeDatabricksError and populate metadata."""
    err = exc_cls("boom", sqlstate="42P01", http_status=429, error_class="TOO_MANY_REQUESTS", query_id="q-1")
    assert isinstance(err, FakeDatabricksError)
    assert err.sqlstate == "42P01"
    assert err.http_status == 429
    assert err.context == {"error-class": "TOO_MANY_REQUESTS", "http-status": 429, "query-id": "q-1"}


def test_fake_databricks_sql_module_fixture(fake_databricks_sql: Any) -> None:
    """fake_databricks_sql installs databricks.sql and databricks.sql.exc into sys.modules."""
    imported_sql = importlib.import_module("databricks.sql")
    imported_exc = importlib.import_module("databricks.sql.exc")
    assert imported_sql is fake_databricks_sql
    assert imported_exc.Error is FakeDatabricksError
    assert imported_exc.SessionAlreadyClosedError is SessionAlreadyClosedError

    conn = imported_sql.connect(server_hostname="example.cloud.databricks.com", http_path="/sql/1")
    assert isinstance(conn, DatabricksConnectionFake)
    assert conn.open is True
    conn.close()
    assert conn.open is False
    assert fake_databricks_sql.connect_calls == [
        {"server_hostname": "example.cloud.databricks.com", "http_path": "/sql/1"}
    ]


def test_databricks_cursor_and_connection_fakes(databricks_connection: DatabricksConnectionFake) -> None:
    """Connection and cursor fakes record calls, handle async queries, Arrow chunks, and errors."""
    databricks_connection.results["SELECT id FROM t"] = {
        "description": [("id", "INT", None, None, None, None, False)],
        "rows": [(1,), (2,)],
        "arrow_tables": ["chunk-1", "chunk-2"],
    }

    cursor = databricks_connection.cursor()
    cursor.execute("SELECT id FROM t", (1,), query_tags={"k": "v"})
    assert cursor.query_id == "dbx-query-1"
    assert cursor.fetchall() == [(1,), (2,)]
    assert cursor.fetchmany_arrow(2) == "chunk-1"
    assert cursor.fetchall_arrow() == "chunk-2"
    assert cursor.fetchall_arrow() is None
    assert cursor.fetchmany_arrow_sizes == [2]

    cursor.execute_async("SELECT 1")
    cursor.get_async_execution_result()
    cursor.cancel()
    assert cursor.async_result_fetched is True
    assert cursor.cancelled is True

    cursor.executemany("INSERT INTO t VALUES (?)", [(1,), (2,)])
    assert cursor.rowcount == 2

    databricks_connection.commit()
    databricks_connection.rollback()
    cursor.close()
    databricks_connection.close()
    assert cursor.closed is True
    assert databricks_connection.commits == 1
    assert databricks_connection.rollbacks == 1
    assert databricks_connection.open is False
