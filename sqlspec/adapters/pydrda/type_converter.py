"""pyDRDA scalar coercion and Arrow column-type token conversion."""

import datetime as dt
from collections.abc import Sequence
from decimal import Decimal
from typing import Any, Final
from uuid import UUID

__all__ = (
    "coerce_pydrda_row",
    "coerce_pydrda_value",
    "extract_arrow_column_types",
    "prepare_pydrda_parameter",
    "to_db_timestamp",
    "utc_now",
)

_DECIMAL128_MAX_PRECISION: Final[int] = 38
_MIN_DECIMAL_DESCRIPTION_LEN: Final[int] = 6
_CHAR_LOB_SQLTYPES: Final[frozenset[int]] = frozenset({408, 409, 412, 413})
_CHAR_LOB_TYPE_NAMES: Final[tuple[str, ...]] = ("CLOB", "DBCLOB", "JSON", "XML")
_DRDA_DECIMAL_SQLTYPES: Final[frozenset[int]] = frozenset({484, 485})
_DRDA_SQLTYPE_TOKENS: Final[dict[int, str]] = {
    384: "date",
    385: "date",
    388: "time",
    389: "time",
    392: "timestamp",
    393: "timestamp",
    404: "binary",
    405: "binary",
    480: "float64",
    481: "float64",
    492: "int64",
    493: "int64",
    496: "int32",
    497: "int32",
    500: "int16",
    501: "int16",
    908: "binary",
    909: "binary",
    912: "binary",
    913: "binary",
    996: "decimal",
    997: "decimal",
    2436: "bool",
    2437: "bool",
}
_BOOL_TYPE_NAMES: Final[frozenset[str]] = frozenset({"BOOL", "BOOLEAN"})
_INT16_TYPE_NAMES: Final[frozenset[str]] = frozenset({"SMALLINT", "INT2", "INT16"})
_INT32_TYPE_NAMES: Final[frozenset[str]] = frozenset({"INT", "INTEGER", "INT4", "INT32"})
_INT64_TYPE_NAMES: Final[frozenset[str]] = frozenset({"BIGINT", "INT8", "INT64"})
_FLOAT32_TYPE_NAMES: Final[frozenset[str]] = frozenset({"FLOAT32"})
_FLOAT64_TYPE_NAMES: Final[frozenset[str]] = frozenset({"FLOAT", "FLOAT64", "DOUBLE", "DOUBLE PRECISION", "REAL"})
_DECIMAL_TYPE_NAMES: Final[frozenset[str]] = frozenset({"DECIMAL", "DEC", "NUMERIC", "NUMBER"})
_DECFLOAT_TYPE_NAMES: Final[frozenset[str]] = frozenset({"DECFLOAT"})
_BINARY_TYPE_NAMES: Final[frozenset[str]] = frozenset({"BINARY", "VARBINARY", "BLOB", "BYTE", "VARBYTE"})


def utc_now() -> dt.datetime:
    """Return the current UTC timestamp as a naive datetime."""
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def to_db_timestamp(value: dt.datetime | None) -> dt.datetime | None:
    """Convert timezone-aware datetimes to naive UTC for Db2 storage."""
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(dt.UTC).replace(tzinfo=None)


def prepare_pydrda_parameter(value: Any) -> Any:
    """Normalize Python parameter values for pyDRDA execution."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dt.datetime):
        return to_db_timestamp(value)
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    return value


def coerce_pydrda_value(value: Any, *, type_code: Any = None) -> Any:
    """Coerce pyDRDA output buffers and readable LOB handles."""
    if value is None or isinstance(value, (int, float, str, bytes, Decimal, dt.date, dt.time)):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    reader = getattr(value, "read", None)
    if callable(reader):
        materialized = reader()
        if isinstance(materialized, (bytearray, memoryview)):
            materialized = bytes(materialized)
        if isinstance(materialized, bytes) and _is_char_lob_type(type_code):
            return materialized.decode("utf-8")
        return materialized
    return value


def coerce_pydrda_row(row: Sequence[Any], *, description: Sequence[Any] | None = None) -> tuple[Any, ...]:
    """Coerce a DB-API row while returning clean scalar tuples by identity."""
    desc_len = len(description) if description is not None else 0
    values = tuple(
        coerce_pydrda_value(
            value,
            type_code=description[i][1]
            if description is not None and i < desc_len and len(description[i]) > 1
            else None,
        )
        for i, value in enumerate(row)
    )
    if isinstance(row, tuple) and all(orig is coerced for orig, coerced in zip(row, values, strict=False)):
        return row
    return values


def extract_arrow_column_types(
    description: Sequence[Any] | None, *, column_names: Sequence[str] | None = None
) -> dict[str, str]:
    """Map DB-API cursor description tuples to neutral Arrow column type tokens."""
    if not description:
        return {}
    result: dict[str, str] = {}
    name_count = len(column_names) if column_names is not None else 0
    for i, col in enumerate(description):
        col_name = column_names[i] if column_names is not None and i < name_count else str(col[0])
        result[col_name] = _resolve_arrow_token(col)
    return result


def _is_char_lob_type(type_code: Any) -> bool:
    if type_code is None:
        return False
    if isinstance(type_code, int) and not isinstance(type_code, bool):
        return type_code in _CHAR_LOB_SQLTYPES
    type_name = getattr(type_code, "__name__", str(type_code)).upper()
    return any(token in type_name for token in _CHAR_LOB_TYPE_NAMES)


def _format_decimal_token(col: Sequence[Any]) -> str:
    if len(col) < _MIN_DECIMAL_DESCRIPTION_LEN:
        return "decimal"
    precision = col[4]
    scale = col[5]
    if (
        isinstance(precision, int)
        and not isinstance(precision, bool)
        and isinstance(scale, int)
        and not isinstance(scale, bool)
        and 1 <= precision <= _DECIMAL128_MAX_PRECISION
        and 0 <= scale <= precision
    ):
        return f"decimal({precision},{scale})"
    return "decimal"


def _resolve_arrow_token(col: Sequence[Any]) -> str:
    code = col[1] if len(col) > 1 else None
    if isinstance(code, int) and not isinstance(code, bool):
        if code in _DRDA_DECIMAL_SQLTYPES:
            return _format_decimal_token(col)
        return _DRDA_SQLTYPE_TOKENS.get(code, "string")
    if code is bool:
        return "bool"
    if code is int:
        return "int64"
    if code is float:
        return "float64"
    if code is Decimal:
        return _format_decimal_token(col)
    if code is bytes or code is bytearray or code is memoryview:
        return "binary"
    if code is dt.datetime:
        return "timestamp"
    if code is dt.date:
        return "date"
    if code is dt.time:
        return "time"
    if code is None:
        return "string"
    type_name = getattr(code, "__name__", str(code)).upper()
    if type_name in _BOOL_TYPE_NAMES:
        return "bool"
    if type_name in _INT16_TYPE_NAMES:
        return "int16"
    if type_name in _INT32_TYPE_NAMES:
        return "int32"
    if type_name in _INT64_TYPE_NAMES:
        return "int64"
    if type_name in _DECIMAL_TYPE_NAMES:
        return _format_decimal_token(col)
    if type_name in _DECFLOAT_TYPE_NAMES:
        return "decimal"
    if type_name in _FLOAT32_TYPE_NAMES:
        return "float32"
    if type_name in _FLOAT64_TYPE_NAMES:
        return "float64"
    if type_name in _BINARY_TYPE_NAMES or "FOR BIT DATA" in type_name:
        return "binary"
    if "TIMESTAMP" in type_name and ("TIME ZONE" in type_name or "TZ" in type_name):
        return "timestamptz"
    if "TIMESTAMP" in type_name:
        return "timestamp"
    if type_name == "DATE":
        return "date"
    if type_name.startswith("TIME"):
        return "time"
    return "string"
