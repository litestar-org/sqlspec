"""Arrow type helpers for generic ODBC result sets."""

from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.typing import import_optional
from sqlspec.utils.module_loader import ensure_pyarrow

if TYPE_CHECKING:
    from pyarrow import DataType

__all__ = ("odbc_type_to_arrow",)

_MAX_DECIMAL128_PRECISION: Final[int] = 38
_MAX_DECIMAL256_PRECISION: Final[int] = 76
_ODBC_ARROW_TYPE_SPECS: Final[dict[str, tuple[str, tuple[Any, ...], dict[str, Any]]]] = {
    "bit": ("bool_", (), {}),
    "boolean": ("bool_", (), {}),
    "bool": ("bool_", (), {}),
    "tinyint": ("uint8", (), {}),
    "smallint": ("int16", (), {}),
    "integer": ("int32", (), {}),
    "int": ("int32", (), {}),
    "bigint": ("int64", (), {}),
    "float": ("float64", (), {}),
    "double": ("float64", (), {}),
    "double precision": ("float64", (), {}),
    "real": ("float32", (), {}),
    "smallmoney": ("decimal128", (10, 4), {}),
    "money": ("decimal128", (19, 4), {}),
    "decimal": ("decimal128", (38, 10), {}),
    "numeric": ("decimal128", (38, 10), {}),
    "date": ("date32", (), {}),
    "time": ("time64", ("us",), {}),
    "timestamp": ("timestamp", ("us",), {}),
    "datetime": ("timestamp", ("us",), {}),
    "datetime2": ("timestamp", ("us",), {}),
    "smalldatetime": ("timestamp", ("s",), {}),
    "datetimeoffset": ("timestamp", ("us",), {"tz": "UTC"}),
    "char": ("string", (), {}),
    "varchar": ("string", (), {}),
    "nchar": ("string", (), {}),
    "nvarchar": ("string", (), {}),
    "text": ("string", (), {}),
    "ntext": ("string", (), {}),
    "clob": ("string", (), {}),
    "character": ("string", (), {}),
    "character varying": ("string", (), {}),
    "graphic": ("string", (), {}),
    "vargraphic": ("string", (), {}),
    "dbclob": ("string", (), {}),
    "long varchar": ("string", (), {}),
    "long vargraphic": ("string", (), {}),
    "decfloat": ("string", (), {}),
    "xml": ("string", (), {}),
    "blob": ("binary", (), {}),
    "image": ("binary", (), {}),
    "binary": ("binary", (), {}),
    "varbinary": ("binary", (), {}),
    "rowversion": ("binary", (), {}),
    "uuid": ("string", (), {}),
    "uniqueidentifier": ("string", (), {}),
}

_ARROW_TYPE_CACHE: Final["dict[tuple[str, tuple[Any, ...], tuple[tuple[str, Any], ...]], Any]"] = {}


def odbc_type_to_arrow(sql_type: str, *, precision: int | None = None, scale: int | None = None) -> "DataType":
    """Resolve an ODBC SQL type name to an Arrow data type."""
    normalized_type = sql_type.lower().split("(", 1)[0].strip()
    if normalized_type in {"decimal", "numeric"} and precision is not None and scale is not None:
        if 1 <= precision <= _MAX_DECIMAL128_PRECISION and 0 <= scale <= precision:
            return _arrow_type("decimal128", (precision, scale))
        if _MAX_DECIMAL128_PRECISION < precision <= _MAX_DECIMAL256_PRECISION and 0 <= scale <= precision:
            return _arrow_type("decimal256", (precision, scale))
        return _arrow_type("string")
    spec = _ODBC_ARROW_TYPE_SPECS.get(normalized_type)
    if spec is None:
        return _arrow_type("string")
    name, args, kwargs = spec
    return _arrow_type(name, args, kwargs)


def _arrow_type(name: str, args: tuple[Any, ...] = (), kwargs: dict[str, Any] | None = None) -> "DataType":
    kwargs_key = tuple(sorted((kwargs or {}).items()))
    cache_key = (name, args, kwargs_key)
    cached = _ARROW_TYPE_CACHE.get(cache_key)
    if cached is not None:
        return cast("DataType", cached)

    ensure_pyarrow()
    pa = import_optional("pyarrow")
    if pa is None:
        msg = "pyarrow is required for Arrow type conversion"
        raise RuntimeError(msg)
    resolved = getattr(pa, name)(*args, **(kwargs or {}))
    _ARROW_TYPE_CACHE[cache_key] = resolved
    return cast("DataType", resolved)
