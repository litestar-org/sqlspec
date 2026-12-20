"""Compiled schema converter registry, value coercion, and unified tuple hydration."""

import datetime as dt
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast, final, overload
from uuid import UUID

from mypy_extensions import mypyc_attr
from typing_extensions import TypeVar

from sqlspec.exceptions import SQLSpecError, with_cause
from sqlspec.typing import MSGSPEC_INSTALLED, SchemaT
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.schema._attrs import ATTRS_CODEC
from sqlspec.utils.schema._coercers import (
    _convert_to_bool,
    _convert_to_date,
    _convert_to_datetime,
    _convert_to_decimal,
    _convert_to_dict,
    _convert_to_float,
    _convert_to_int,
    _convert_to_list,
    _convert_to_path,
    _convert_to_time,
    _convert_to_uuid,
    _ensure_json_parsed,
    partial_evict_dict,
)
from sqlspec.utils.schema._dataclass import DATACLASS_CODEC
from sqlspec.utils.schema._msgspec import _TUPLE_HYDRATE_FALLBACK, MSGSPEC_CODEC, _is_msgspec_target
from sqlspec.utils.schema._pydantic import PYDANTIC_CODEC
from sqlspec.utils.type_guards import is_attrs_schema, is_dataclass, is_pydantic_model, is_typed_dict

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import ForeignKeyMetadata

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "SCHEMA_CONVERTER_REGISTRY",
    "TUPLE_HYDRATOR",
    "DataT",
    "SchemaConverterRegistry",
    "TupleHydrator",
    "ValueT",
    "_get_schema_converter",
    "_reset_schema_caches",
    "to_schema",
    "to_value_type",
    "try_hydrate_tuple_row",
    "try_hydrate_tuple_row_to_msgspec",
    "try_hydrate_tuple_rows",
    "try_hydrate_tuple_rows_to_msgspec",
)

DataT = TypeVar("DataT", default=dict[str, Any])
ValueT = TypeVar("ValueT")

_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_CACHE_MISS: Final = object()
_MSGSPEC_CONVERT: Final[Callable[[Any, Any], Any]] = MSGSPEC_CODEC.convert
_PYDANTIC_CONVERT: Final[Callable[[Any, Any], Any]] = PYDANTIC_CODEC.convert
_DATACLASS_CONVERT: Final[Callable[[Any, Any], Any]] = DATACLASS_CODEC.convert
_TYPED_DICT_CONVERT: Final[Callable[[Any, Any], Any]] = DATACLASS_CODEC.convert_typed_dict
_FOREIGN_KEY_METADATA_CONVERT: Final[Callable[[Any, Any], Any]] = DATACLASS_CODEC.convert_foreign_key_metadata
_ATTRS_CONVERT: Final[Callable[[Any, Any], Any]] = ATTRS_CODEC.convert

_HydratorDispatch = tuple[
    Callable[[Any, list[str], Any], Any], Callable[[list[Any], list[str], Any], "list[Any] | None"]
]
_MSGSPEC_HYDRATORS: Final[_HydratorDispatch] = (MSGSPEC_CODEC.hydrate_row, MSGSPEC_CODEC.hydrate_rows)
_PYDANTIC_HYDRATORS: Final[_HydratorDispatch] = (PYDANTIC_CODEC.hydrate_row, PYDANTIC_CODEC.hydrate_rows)
_DATACLASS_HYDRATORS: Final[_HydratorDispatch] = (DATACLASS_CODEC.hydrate_row, DATACLASS_CODEC.hydrate_rows)
_ATTRS_HYDRATORS: Final[_HydratorDispatch] = (ATTRS_CODEC.hydrate_row, ATTRS_CODEC.hydrate_rows)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SchemaConverterRegistry:
    """Thread-safe copy-on-write registry mapping schema types to compiled converters."""

    __slots__ = ("_cache", "_foreign_key_metadata_type", "_lock")

    def __init__(self) -> None:
        self._lock: Final = _Lock()
        self._cache: dict[Any, Callable[[Any, Any], Any] | None] = {}
        self._foreign_key_metadata_type: type[ForeignKeyMetadata] | None = None

    def reset_cache(self) -> None:
        """Clear all cached schema converter entries."""
        with self._lock:
            self._cache = {}

    def set_converter(self, schema_type: Any, converter: "Callable[[Any, Any], Any] | None") -> None:
        """Register or override a converter entry for ``schema_type`` under the COW lock.

        Args:
            schema_type: Target schema type key.
            converter: Converter callable or ``None`` for unsupported types.
        """
        with self._lock:
            new_cache: dict[Any, Callable[[Any, Any], Any] | None] = partial_evict_dict(
                self._cache, _SCHEMA_CACHE_MAX_SIZE
            )
            new_cache[schema_type] = converter
            self._cache = new_cache

    def get_converter(self, schema_type: Any) -> "Callable[[Any, Any], Any] | None":
        """Get the converter function for a schema type with bounded COW caching.

        Args:
            schema_type: The schema type to resolve a converter for.

        Returns:
            Converter callable if ``schema_type`` is a supported schema, ``None`` otherwise.
        """
        cache_key: Any = schema_type
        cached = self._cache.get(cache_key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("Callable[[Any, Any], Any] | None", cached)

        if is_typed_dict(schema_type):
            conv: Callable[[Any, Any], Any] | None = _TYPED_DICT_CONVERT
        elif is_dataclass(schema_type):
            conv = _DATACLASS_CONVERT
        elif _is_msgspec_target(schema_type):
            conv = _MSGSPEC_CONVERT
        elif is_pydantic_model(schema_type):
            conv = _PYDANTIC_CONVERT
        elif is_attrs_schema(schema_type):
            conv = _ATTRS_CONVERT
        elif self._is_foreign_key_metadata_type(schema_type):
            conv = _FOREIGN_KEY_METADATA_CONVERT
        else:
            conv = None

        with self._lock:
            current = self._cache
            existing = current.get(cache_key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("Callable[[Any, Any], Any] | None", existing)
            new_cache: dict[Any, Callable[[Any, Any], Any] | None] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[cache_key] = conv
            self._cache = new_cache
        return conv

    def _is_foreign_key_metadata_type(self, schema_type: Any) -> bool:
        if not isinstance(schema_type, type):
            return False
        fk_type = self._foreign_key_metadata_type
        if fk_type is None:
            resolved = import_optional_attr("sqlspec.data_dictionary._types", "ForeignKeyMetadata")
            if resolved is None:
                return False
            fk_type = cast("type[ForeignKeyMetadata]", resolved)
            self._foreign_key_metadata_type = fk_type
        return issubclass(schema_type, fk_type)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class TupleHydrator:
    """Unified tuple hydrator dispatching across msgspec, Pydantic v2, dataclasses, and attrs."""

    __slots__ = ("_kind_cache", "_lock", "_registry")

    def __init__(self, registry: SchemaConverterRegistry) -> None:
        self._registry: Final[SchemaConverterRegistry] = registry
        self._lock: Final = _Lock()
        self._kind_cache: dict[Any, _HydratorDispatch | None] = {}

    def reset_cache(self) -> None:
        """Clear all cached tuple hydrator dispatch entries."""
        with self._lock:
            self._kind_cache = {}

    def hydrate_rows(self, rows: "list[Any]", column_names: "list[str]", schema_type: Any) -> "list[Any] | None":
        """Directly hydrate tuple rows into schema instances across supported schema libraries.

        Args:
            rows: Sequence of tuple rows returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target schema class.

        Returns:
            List of hydrated schema instances, or ``None`` when fallback is required.
        """
        cached = self._kind_cache.get(schema_type, _CACHE_MISS)
        dispatch = (
            self._resolve_dispatch(schema_type) if cached is _CACHE_MISS else cast("_HydratorDispatch | None", cached)
        )
        if dispatch is None:
            return None
        return dispatch[1](rows, column_names, schema_type)

    def hydrate_row(self, row: Any, column_names: "list[str]", schema_type: Any) -> Any:
        """Directly hydrate one tuple row into a schema instance across supported schema libraries.

        Args:
            row: Tuple row returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target schema class.

        Returns:
            Hydrated schema instance, or ``_TUPLE_HYDRATE_FALLBACK`` when fallback is required.
        """
        cached = self._kind_cache.get(schema_type, _CACHE_MISS)
        dispatch = (
            self._resolve_dispatch(schema_type) if cached is _CACHE_MISS else cast("_HydratorDispatch | None", cached)
        )
        if dispatch is None:
            return _TUPLE_HYDRATE_FALLBACK
        return dispatch[0](row, column_names, schema_type)

    def _resolve_dispatch(self, schema_type: Any) -> "_HydratorDispatch | None":
        conv = self._registry.get_converter(schema_type)
        if conv is _MSGSPEC_CONVERT or conv == _MSGSPEC_CONVERT:
            dispatch: _HydratorDispatch | None = _MSGSPEC_HYDRATORS if MSGSPEC_INSTALLED else None
        elif conv is _PYDANTIC_CONVERT or conv == _PYDANTIC_CONVERT:
            dispatch = _PYDANTIC_HYDRATORS
        elif conv is _DATACLASS_CONVERT or conv == _DATACLASS_CONVERT:
            dispatch = _DATACLASS_HYDRATORS
        elif conv is _ATTRS_CONVERT or conv == _ATTRS_CONVERT:
            dispatch = _ATTRS_HYDRATORS
        else:
            dispatch = None
        with self._lock:
            current = self._kind_cache
            existing = current.get(schema_type, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_HydratorDispatch | None", existing)
            new_cache: dict[Any, _HydratorDispatch | None] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = dispatch
            self._kind_cache = new_cache
        return dispatch


SCHEMA_CONVERTER_REGISTRY: Final[SchemaConverterRegistry] = SchemaConverterRegistry()
TUPLE_HYDRATOR: Final[TupleHydrator] = TupleHydrator(SCHEMA_CONVERTER_REGISTRY)


@overload
def to_schema(
    data: "list[DataT]", *, schema_type: "type[SchemaT]", normalize_nested: bool = False
) -> "list[SchemaT]": ...
@overload
def to_schema(data: "list[DataT]", *, schema_type: None = None, normalize_nested: bool = False) -> "list[DataT]": ...
@overload
def to_schema(data: "DataT", *, schema_type: "type[SchemaT]", normalize_nested: bool = False) -> "SchemaT": ...
@overload
def to_schema(data: "DataT", *, schema_type: None = None, normalize_nested: bool = False) -> "DataT": ...


def to_schema(data: Any, *, schema_type: Any = None, normalize_nested: bool = False) -> Any:
    """Convert data to a specified schema type.

    Supports transformation to various schema types including:
        - TypedDict
        - dataclasses
        - msgspec Structs
        - Pydantic models
        - attrs classes

    Args:
        data: Input data to convert (dict, list of dicts, or other).
        schema_type: Target schema type for conversion. If None, returns data unchanged.
        normalize_nested: Accept Python field names inside nested msgspec Structs in trusted input.
            Defaults to False. Only applies to msgspec Struct targets.

    Returns:
        Converted data in the specified schema type, or original data if schema_type is None.

    Raises:
        SQLSpecError: If schema_type is not a supported type.
    """
    if schema_type is None:
        return data

    conv = SCHEMA_CONVERTER_REGISTRY.get_converter(schema_type)
    if conv is None:
        msg = "`schema_type` should be a valid Dataclass, Pydantic model, Msgspec struct, Attrs class, or TypedDict"
        raise SQLSpecError(msg)

    if normalize_nested and (conv is _MSGSPEC_CONVERT or conv == _MSGSPEC_CONVERT):
        return MSGSPEC_CODEC.convert(data, schema_type, normalize_nested=True)
    return conv(data, schema_type)


def to_value_type(value: Any, value_type: "type[ValueT]") -> "ValueT":
    """Convert a database value to the specified Python type.

    This function handles type conversion for common database return values,
    providing runtime type safety for scalar queries. When the value is already
    the correct type, it is returned as-is without conversion overhead. Strict
    type identity check handles subclass gotchas (bool is subclass of int,
    datetime is subclass of date).

    Also supports schema types (Pydantic models, dataclasses, msgspec Structs,
    attrs classes, and TypedDict). For schema types, JSON strings are automatically
    parsed before conversion.

    Args:
        value: The value to convert.
        value_type: The target Python type. Supported types include:

            - Primitives: int, float, str, bool
            - Temporal: datetime, date, time
            - Numeric: Decimal
            - Identifiers: UUID, Path
            - Collections: dict, list (for JSON/JSONB columns)
            - Schema types: Pydantic models, dataclasses, msgspec Structs,
              attrs classes, TypedDict (for JSONB columns)

    Returns:
        The converted value of the specified type.

    Raises:
        TypeError: If the value cannot be converted to the specified type.
    """
    if type(value) is value_type:
        return value

    if value_type is int:
        return cast("ValueT", _convert_to_int(value))
    if value_type is str:
        return cast("ValueT", str(value))
    if value_type is float:
        return cast("ValueT", _convert_to_float(value))
    if value_type is bool:
        return cast("ValueT", _convert_to_bool(value))
    if value_type is dt.datetime:
        return cast("ValueT", _convert_to_datetime(value))
    if value_type is dt.date:
        return cast("ValueT", _convert_to_date(value))
    if value_type is dt.time:
        return cast("ValueT", _convert_to_time(value))
    if value_type is Decimal:
        return cast("ValueT", _convert_to_decimal(value))
    if value_type is UUID:
        return cast("ValueT", _convert_to_uuid(value))
    if value_type is Path:
        return cast("ValueT", _convert_to_path(value))
    if value_type is dict:
        return cast("ValueT", _convert_to_dict(value))
    if value_type is list:
        return cast("ValueT", _convert_to_list(value))

    schema_converter = SCHEMA_CONVERTER_REGISTRY.get_converter(value_type)
    if schema_converter is not None:
        if schema_converter is _MSGSPEC_CONVERT:
            if isinstance(value, (str, bytes, bytearray, memoryview)):
                return cast("ValueT", MSGSPEC_CODEC.decode_json_value(value, value_type))
        elif schema_converter is _PYDANTIC_CONVERT:
            if isinstance(value, (str, bytes)):
                return cast("ValueT", PYDANTIC_CODEC.validate_json_value(value, value_type))
        elif schema_converter == _MSGSPEC_CONVERT:
            if isinstance(value, (str, bytes, bytearray, memoryview)):
                return cast("ValueT", MSGSPEC_CODEC.decode_json_value(value, value_type))
        elif schema_converter == _PYDANTIC_CONVERT and isinstance(value, (str, bytes)):
            return cast("ValueT", PYDANTIC_CODEC.validate_json_value(value, value_type))
        parsed = _ensure_json_parsed(value)
        return cast("ValueT", schema_converter(parsed, value_type))

    try:
        return value_type(value)  # type: ignore[call-arg]
    except (TypeError, ValueError) as e:
        msg = f"Cannot convert {type(value).__name__} to {value_type.__name__}"
        raise with_cause(TypeError(msg), e) from e


def try_hydrate_tuple_rows(rows: "list[Any]", column_names: "list[str]", schema_type: Any) -> "list[Any] | None":
    """Directly hydrate tuple rows into flat schema instances across supported libraries.

    Dispatches across msgspec Structs, Pydantic v2 BaseModels, flat positional
    dataclasses, and flat primitive attrs classes. Returns ``None`` when direct
    hydration is not applicable so the caller falls back to :func:`to_schema`.

    Args:
        rows: Sequence of tuple rows returned by a database cursor.
        column_names: Column names corresponding to row positions.
        schema_type: Target schema class.

    Returns:
        List of hydrated schema instances, or ``None`` to fall back.
    """
    return TUPLE_HYDRATOR.hydrate_rows(rows, column_names, schema_type)


def try_hydrate_tuple_row(row: Any, column_names: "list[str]", schema_type: Any) -> Any:
    """Directly hydrate one tuple row into a flat schema instance across supported libraries.

    Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not applicable
    or fails safety preconditions so the caller falls back to :func:`to_schema`.

    Args:
        row: Tuple row returned by a database cursor.
        column_names: Column names corresponding to row positions.
        schema_type: Target schema class.

    Returns:
        Hydrated schema instance, or ``_TUPLE_HYDRATE_FALLBACK``.
    """
    return TUPLE_HYDRATOR.hydrate_row(row, column_names, schema_type)


def _warn_deprecated_msgspec_hydrator(deprecated_name: str, alternative: str) -> None:
    from sqlspec.utils.deprecation import warn_deprecation

    warn_deprecation(
        version="0.77.0", deprecated_name=deprecated_name, kind="function", removal_in="0.78.0", alternative=alternative
    )


def try_hydrate_tuple_rows_to_msgspec(
    rows: "list[Any]", column_names: "list[str]", schema_type: Any
) -> "list[Any] | None":
    """Directly hydrate tuple rows into flat ``msgspec.Struct`` instances without temporary dicts.

    .. deprecated:: 0.77.0
        Use :func:`try_hydrate_tuple_rows` instead. Will be removed in SQLSpec 0.78.0.

    Returns ``None`` when direct hydration is not applicable or structural preconditions fail
    so the caller falls back to :func:`to_schema`.
    """
    _warn_deprecated_msgspec_hydrator("try_hydrate_tuple_rows_to_msgspec", "try_hydrate_tuple_rows")
    if not MSGSPEC_INSTALLED:
        return None
    conv = SCHEMA_CONVERTER_REGISTRY.get_converter(schema_type)
    if conv is not _MSGSPEC_CONVERT and conv != _MSGSPEC_CONVERT:
        return None
    return MSGSPEC_CODEC.hydrate_rows(rows, column_names, schema_type)


def try_hydrate_tuple_row_to_msgspec(row: Any, column_names: "list[str]", schema_type: Any) -> Any:
    """Directly hydrate one tuple row into a flat ``msgspec.Struct`` instance.

    .. deprecated:: 0.77.0
        Use :func:`try_hydrate_tuple_row` instead. Will be removed in SQLSpec 0.78.0.

    Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not applicable or fails validation.
    """
    _warn_deprecated_msgspec_hydrator("try_hydrate_tuple_row_to_msgspec", "try_hydrate_tuple_row")
    if not MSGSPEC_INSTALLED:
        return _TUPLE_HYDRATE_FALLBACK
    conv = SCHEMA_CONVERTER_REGISTRY.get_converter(schema_type)
    if conv is not _MSGSPEC_CONVERT and conv != _MSGSPEC_CONVERT:
        return _TUPLE_HYDRATE_FALLBACK
    return MSGSPEC_CODEC.hydrate_row(row, column_names, schema_type)


def _get_schema_converter(schema_type: Any) -> "Callable[[Any, Any], Any] | None":
    """Get the cached converter function for a schema type."""
    return SCHEMA_CONVERTER_REGISTRY.get_converter(schema_type)


def _reset_schema_caches() -> None:
    """Clear internal schema converter, codec, and tuple hydrator caches."""
    MSGSPEC_CODEC.reset_cache()
    PYDANTIC_CODEC.reset_cache()
    DATACLASS_CODEC.reset_cache()
    ATTRS_CODEC.reset_cache()
    TUPLE_HYDRATOR.reset_cache()
    SCHEMA_CONVERTER_REGISTRY.reset_cache()
