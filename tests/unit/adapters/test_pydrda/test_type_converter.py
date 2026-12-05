"""Unit tests for pyDRDA type converter and Db2 data dictionary wrappers."""

import ast
import datetime as dt
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from sqlspec.adapters.pydrda import data_dictionary, type_converter


class _FakeLob:
    """Minimal readable LOB handle stub."""

    __slots__ = ("_payload",)

    def __init__(self, payload: bytes | bytearray | str) -> None:
        self._payload = payload

    def read(self) -> bytes | bytearray | str:
        return self._payload


def test_utc_now_returns_naive_utc_datetime() -> None:
    """Verify utc_now returns a naive UTC datetime close to current UTC time."""
    before = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    actual = type_converter.utc_now()
    after = dt.datetime.now(dt.UTC).replace(tzinfo=None)

    assert isinstance(actual, dt.datetime)
    assert actual.tzinfo is None
    assert before <= actual <= after


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        (dt.datetime(2025, 6, 15, 10, 30, 0), dt.datetime(2025, 6, 15, 10, 30, 0)),
        (
            dt.datetime(2025, 6, 15, 12, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=2))),
            dt.datetime(2025, 6, 15, 10, 30, 0),
        ),
        (
            dt.datetime(2025, 6, 15, 5, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5))),
            dt.datetime(2025, 6, 15, 10, 30, 0),
        ),
        (dt.datetime(2025, 6, 15, 10, 30, 0, tzinfo=dt.UTC), dt.datetime(2025, 6, 15, 10, 30, 0)),
    ],
)
def test_to_db_timestamp(value: dt.datetime | None, expected: dt.datetime | None) -> None:
    """Verify aware datetimes convert to naive UTC while None and naive values pass through."""
    result = type_converter.to_db_timestamp(value)
    assert result == expected
    if result is not None:
        assert result.tzinfo is None
    if value is not None and value.tzinfo is None:
        assert result is value


@pytest.mark.parametrize(
    ("value", "expected", "expected_type"),
    [
        (UUID("12345678-1234-5678-1234-567812345678"), "12345678-1234-5678-1234-567812345678", str),
        (
            dt.datetime(2025, 6, 15, 14, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=2))),
            dt.datetime(2025, 6, 15, 12, 0, 0),
            dt.datetime,
        ),
        (dt.datetime(2025, 6, 15, 12, 0, 0), dt.datetime(2025, 6, 15, 12, 0, 0), dt.datetime),
        (bytearray(b"abc"), b"abc", bytes),
        (memoryview(b"xyz"), b"xyz", bytes),
        (None, None, type(None)),
        (True, True, bool),
        (False, False, bool),
        (42, 42, int),
        (3.14, 3.14, float),
        (Decimal("12.34"), Decimal("12.34"), Decimal),
        ("hello", "hello", str),
        (b"raw", b"raw", bytes),
        (dt.date(2025, 6, 15), dt.date(2025, 6, 15), dt.date),
        (dt.time(12, 30, 45), dt.time(12, 30, 45), dt.time),
    ],
)
def test_prepare_pydrda_parameter(value: Any, expected: Any, expected_type: type[Any]) -> None:
    """Verify parameter preparation normalizes UUIDs, aware datetimes, and buffers only."""
    result = type_converter.prepare_pydrda_parameter(value)
    assert result == expected
    assert type(result) is expected_type


@pytest.mark.parametrize(
    ("value", "expected", "expected_type"),
    [
        (bytearray(b"bin"), b"bin", bytes),
        (memoryview(b"mem"), b"mem", bytes),
        (None, None, type(None)),
        (True, True, bool),
        (42, 42, int),
        (3.14, 3.14, float),
        ("text", "text", str),
        (b"raw", b"raw", bytes),
        (Decimal("9.99"), Decimal("9.99"), Decimal),
        (dt.date(2025, 1, 2), dt.date(2025, 1, 2), dt.date),
        (dt.time(8, 15, 0), dt.time(8, 15, 0), dt.time),
        (dt.datetime(2025, 1, 2, 8, 15, 0), dt.datetime(2025, 1, 2, 8, 15, 0), dt.datetime),
    ],
)
def test_coerce_pydrda_value_scalars_and_buffers(value: Any, expected: Any, expected_type: type[Any]) -> None:
    """Verify buffers coerce to bytes while native scalars pass through unchanged."""
    result = type_converter.coerce_pydrda_value(value)
    assert result == expected
    assert type(result) is expected_type


@pytest.mark.parametrize(
    ("payload", "type_code", "expected"),
    [
        (b"\x00\x01\x02", 404, b"\x00\x01\x02"),
        (b"\x00\x01\x02", 405, b"\x00\x01\x02"),
        (b"\x00\x01\x02", "BLOB", b"\x00\x01\x02"),
        (b"\x00\x01\x02", None, b"\x00\x01\x02"),
        (bytearray(b"\xfe\xff"), "BLOB", b"\xfe\xff"),
        ("clob-\u00e9-utf8".encode(), "CLOB", "clob-\u00e9-utf8"),
        (b"dbclob-text", "DBCLOB", "dbclob-text"),
        (b'{"k":1}', "JSON", '{"k":1}'),
        (b"<root/>", "XML", "<root/>"),
        (b"clob-408", 408, "clob-408"),
        (b"clob-409", 409, "clob-409"),
        (b"dbclob-412", 412, "dbclob-412"),
        (b"dbclob-413", 413, "dbclob-413"),
        ("already-str", "CLOB", "already-str"),
    ],
)
def test_coerce_pydrda_value_lob_handles(payload: bytes | bytearray | str, type_code: Any, expected: Any) -> None:
    """Verify readable LOB handles materialize bytes for BLOBs and UTF-8 strings for character LOBs."""
    result = type_converter.coerce_pydrda_value(_FakeLob(payload), type_code=type_code)
    assert result == expected
    assert type(result) is type(expected)


@pytest.mark.parametrize("row", [(), (1, "alpha", None, Decimal("4.25"), dt.date(2025, 1, 1))])
def test_coerce_pydrda_row_preserves_scalar_tuple_identity(row: tuple[Any, ...]) -> None:
    """Verify scalar tuples take the zero-copy identity fast path."""
    result = type_converter.coerce_pydrda_row(row)
    assert result is row


def test_coerce_pydrda_row_coerces_buffers_lobs_and_lists() -> None:
    """Verify row coercion normalizes non-tuples, buffers, and LOB handles using description metadata."""
    assert type_converter.coerce_pydrda_row([1, "a"]) == (1, "a")

    description = (
        ("bin_col", 404, None, None, None, None, True),
        ("blob_col", "BLOB", None, None, None, None, True),
        ("clob_col", 409, None, None, None, None, True),
    )
    row: Any = (memoryview(b"raw"), _FakeLob(b"\x01\x02"), _FakeLob(b"hello"), "extra")
    result = type_converter.coerce_pydrda_row(row, description=description)

    assert result == (b"raw", b"\x01\x02", "hello", "extra")
    assert result is not row


@pytest.mark.parametrize(
    ("type_code", "precision", "scale", "expected"),
    [
        (500, None, None, "int16"),
        (501, None, None, "int16"),
        (496, None, None, "int32"),
        (497, None, None, "int32"),
        (492, None, None, "int64"),
        (493, None, None, "int64"),
        (480, None, None, "float64"),
        (481, None, None, "float64"),
        (484, 10, 2, "decimal(10,2)"),
        (485, 38, 0, "decimal(38,0)"),
        (485, 1, 1, "decimal(1,1)"),
        (996, None, None, "decimal"),
        (997, None, None, "decimal"),
        (384, None, None, "date"),
        (385, None, None, "date"),
        (388, None, None, "time"),
        (389, None, None, "time"),
        (392, None, None, "timestamp"),
        (393, None, None, "timestamp"),
        (404, None, None, "binary"),
        (405, None, None, "binary"),
        (908, None, None, "binary"),
        (909, None, None, "binary"),
        (912, None, None, "binary"),
        (913, None, None, "binary"),
        (2436, None, None, "bool"),
        (2437, None, None, "bool"),
        (448, None, None, "string"),
        (449, None, None, "string"),
        (408, None, None, "string"),
        (9999, None, None, "string"),
    ],
)
def test_extract_arrow_column_types_drda_sqltypes(
    type_code: int, precision: int | None, scale: int | None, expected: str
) -> None:
    """Verify DRDA SQLTYPE even/odd nullable pairs map to exact neutral Arrow tokens."""
    description = (("col", type_code, None, None, precision, scale, True),)
    assert type_converter.extract_arrow_column_types(description) == {"col": expected}


@pytest.mark.parametrize(
    ("type_code", "precision", "scale", "expected"),
    [
        (bool, None, None, "bool"),
        (int, None, None, "int64"),
        (float, None, None, "float64"),
        (Decimal, 10, 2, "decimal(10,2)"),
        (bytes, None, None, "binary"),
        (bytearray, None, None, "binary"),
        (memoryview, None, None, "binary"),
        (dt.datetime, None, None, "timestamp"),
        (dt.date, None, None, "date"),
        (dt.time, None, None, "time"),
        (str, None, None, "string"),
        ("BOOLEAN", None, None, "bool"),
        ("SMALLINT", None, None, "int16"),
        ("INTEGER", None, None, "int32"),
        ("BIGINT", None, None, "int64"),
        ("DOUBLE", None, None, "float64"),
        ("DECIMAL", 10, 2, "decimal(10,2)"),
        ("DECFLOAT", None, None, "decimal"),
        ("BLOB", None, None, "binary"),
        ("VARBINARY", None, None, "binary"),
        ("DATE", None, None, "date"),
        ("TIME", None, None, "time"),
        ("TIMESTAMP", None, None, "timestamp"),
        ("TIMESTAMP WITH TIME ZONE", None, None, "timestamptz"),
        ("VARCHAR", None, None, "string"),
        ("CLOB", None, None, "string"),
    ],
)
def test_extract_arrow_column_types_python_types_and_names(
    type_code: Any, precision: int | None, scale: int | None, expected: str
) -> None:
    """Verify Python type objects and string type names map to neutral Arrow tokens."""
    description = (("col", type_code, None, None, precision, scale, True),)
    assert type_converter.extract_arrow_column_types(description) == {"col": expected}


@pytest.mark.parametrize("type_code", [484, 485, Decimal, "DECIMAL"])
@pytest.mark.parametrize(("precision", "scale"), [(0, 0), (39, 2), (5, 6), (10, -1), (None, 2), (10, None), (True, 0)])
def test_extract_arrow_column_types_invalid_decimal_bounds(type_code: Any, precision: Any, scale: Any) -> None:
    """Verify out-of-range or missing decimal precision/scale degrades cleanly to 'decimal'."""
    description = (("amt", type_code, None, None, precision, scale, True),)
    assert type_converter.extract_arrow_column_types(description) == {"amt": "decimal"}


def test_extract_arrow_column_types_column_names_and_empty() -> None:
    """Verify column_names override keys and None/empty descriptions return empty dict."""
    assert type_converter.extract_arrow_column_types(None) == {}
    assert type_converter.extract_arrow_column_types(()) == {}

    description = (("ID", 492, None, None, None, None, False), ("AMOUNT", 484, None, None, 10, 2, True))
    assert type_converter.extract_arrow_column_types(description, column_names=("id", "amount")) == {
        "id": "int64",
        "amount": "decimal(10,2)",
    }


def test_data_dictionary_wrappers_and_reexports() -> None:
    """Verify sync and async pyDRDA data dictionaries expose Db2 dialect and metadata helpers."""
    sync_dict = data_dictionary.PydrdaSyncDataDictionary()
    async_dict = data_dictionary.PydrdaAsyncDataDictionary()

    assert sync_dict.dialect == "db2"
    assert async_dict.dialect == "db2"
    assert data_dictionary.DB2_CONFIG is not None
    assert data_dictionary.Db2VersionInfo is not None
    assert callable(data_dictionary.build_column_metadata)
    assert callable(data_dictionary.build_foreign_key_metadata)
    assert callable(data_dictionary.build_index_metadata)
    assert callable(data_dictionary.parse_db2_version)
    assert set(data_dictionary.__all__) == {
        "DB2_CONFIG",
        "Db2VersionInfo",
        "PydrdaAsyncDataDictionary",
        "PydrdaSyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_db2_version",
    }


def _collect_imported_modules(module_path: Path) -> set[str]:
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    return imported


@pytest.mark.parametrize(
    "module_path",
    [Path("sqlspec/adapters/pydrda/type_converter.py"), Path("sqlspec/adapters/pydrda/data_dictionary.py")],
)
def test_modules_forbid_pyarrow_and_db2_adapter_imports(module_path: Path) -> None:
    """Verify neither module imports pyarrow or sqlspec.adapters.db2."""
    imported_modules = _collect_imported_modules(module_path)

    assert not any(name == "pyarrow" or name.startswith("pyarrow.") for name in imported_modules)
    assert not any(
        name == "sqlspec.adapters.db2" or name.startswith("sqlspec.adapters.db2.") for name in imported_modules
    )
