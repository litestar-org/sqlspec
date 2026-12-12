"""Schema transformation utilities for converting data to various schema types."""

import datetime as dt
import inspect
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from decimal import Decimal, InvalidOperation
from enum import Enum
from functools import partial
from pathlib import Path, PurePath
from types import GenericAlias, UnionType
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, TypeGuard, Union, cast, get_args, get_origin, overload
from uuid import UUID

from typing_extensions import TypeVar

from sqlspec._typing import NODEFAULT
from sqlspec.exceptions import SQLSpecError, with_cause
from sqlspec.typing import (
    CATTRS_INSTALLED,
    MSGSPEC_INSTALLED,
    NUMPY_INSTALLED,
    MsgspecValidationError,
    SchemaT,
    UnsetType,
    convert,
    get_type_adapter,
)
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.serializers._json import from_json
from sqlspec.utils.type_guards import (
    is_attrs_instance,
    is_attrs_schema,
    is_dataclass,
    is_dict,
    is_msgspec_struct,
    is_pydantic_model,
    is_typed_dict,
)
from sqlspec.utils.uuids import uuid_from_bytes, uuid_from_string

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import ForeignKeyMetadata

__all__ = (
    "_DEFAULT_TYPE_DECODERS",
    "_TUPLE_HYDRATE_FALLBACK",
    "ValueT",
    "_convert_numpy_recursive",
    "_convert_numpy_to_list",
    "_default_msgspec_deserializer",
    "_is_list_type_target",
    "_reset_schema_caches",
    "to_schema",
    "to_value_type",
    "transform_dict_keys",
    "try_hydrate_tuple_row_to_msgspec",
    "try_hydrate_tuple_rows_to_msgspec",
)

DataT = TypeVar("DataT", default=dict[str, Any])
ValueT = TypeVar("ValueT")

_NONE_TYPE: Final[type[None]] = type(None)
_DATETIME_TYPES: Final[set[type]] = {dt.datetime, dt.date, dt.time}
_SAFE_FLAT_FIELD_TYPES: Final[frozenset[type]] = frozenset({
    int,
    str,
    float,
    bool,
    bytes,
    bytearray,
    Decimal,
    UUID,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    Path,
    PurePath,
    _NONE_TYPE,
})
_MSGSPEC_NATIVE_PRIMITIVE_TYPES: Final[frozenset[type]] = frozenset({
    int,
    str,
    float,
    bool,
    bytes,
    bytearray,
    Decimal,
    _NONE_TYPE,
})
_TUPLE_HYDRATION_LEAF_TYPES: Final[frozenset[type]] = frozenset({
    int,
    str,
    float,
    bool,
    bytes,
    bytearray,
    Decimal,
    UUID,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    _NONE_TYPE,
})
_MAPPING_TYPE_ARGUMENT_COUNT: Final = 2
_MAX_FIELD_TYPE_DEPTH: Final[int] = 8
_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_CACHE_MISS: Final = object()
_TUPLE_HYDRATE_FALLBACK: Final = object()
_SCHEMA_CACHE_LOCK = threading.Lock()
_MSGSPEC_FIELD_CACHE: "dict[type, tuple[tuple[tuple[str, str, Any], ...], frozenset[str], frozenset[str], bool, bool, bool, Any, tuple[Any, ...] | None]]" = {}
_NUMPY_NDARRAY_TYPE: "type[Any] | None" = None
_NUMPY_RECURSIVE_DISPATCHER: "TypeDispatcher[Callable[[Any], Any]] | None" = None
_NULLABLE_UNION_ARGUMENT_COUNT: Final = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5


def _get_numpy_ndarray_type() -> "type[Any] | None":
    """Return cached ``numpy.ndarray`` class when NumPy is imported, otherwise None."""
    global _NUMPY_NDARRAY_TYPE
    cached = _NUMPY_NDARRAY_TYPE
    if cached is not None:
        return cached
    if not NUMPY_INSTALLED or "numpy" not in sys.modules:
        return None
    ndarray = cast("type[Any] | None", import_optional_attr("numpy", "ndarray"))
    if ndarray is not None:
        _NUMPY_NDARRAY_TYPE = ndarray
    return ndarray


def _contains_numpy_array(obj: Any, ndarray_type: "type[Any]") -> bool:
    """Return whether ``obj`` contains any NumPy ndarray instance."""
    if isinstance(obj, ndarray_type):
        return True
    obj_type = type(obj)
    if obj_type is dict or isinstance(obj, dict):
        return any(_contains_numpy_array(val, ndarray_type) for val in obj.values())
    if obj_type is list or obj_type is tuple or isinstance(obj, (list, tuple)):
        return any(_contains_numpy_array(item, ndarray_type) for item in obj)
    return False


def _transform_dict_keys_dict(
    data: "dict[Any, Any]", converter: Callable[[str], str], key_cache: "dict[str, str]"
) -> "dict[Any, Any]":
    transformed: dict[Any, Any] = {}
    for key, value in data.items():
        if type(key) is str:
            cached_key = key_cache.get(key)
            if cached_key is None:
                try:
                    cached_key = converter(key)
                except (TypeError, ValueError, AttributeError):
                    cached_key = key
                key_cache[key] = cached_key
            converted_key: Any = cached_key
        elif isinstance(key, str):
            try:
                converted_key = converter(key)
            except (TypeError, ValueError, AttributeError):
                converted_key = key
        else:
            converted_key = key
        if isinstance(value, dict):
            transformed[converted_key] = _transform_dict_keys_dict(value, converter, key_cache)
        elif isinstance(value, list):
            transformed[converted_key] = _transform_dict_keys_list(value, converter, key_cache)
        else:
            transformed[converted_key] = value
    return transformed


def _transform_dict_keys_list(
    data: "list[Any]", converter: Callable[[str], str], key_cache: "dict[str, str]"
) -> "list[Any]":
    result: list[Any] = []
    for item in data:
        if isinstance(item, dict):
            result.append(_transform_dict_keys_dict(item, converter, key_cache))
        elif isinstance(item, list):
            result.append(_transform_dict_keys_list(item, converter, key_cache))
        else:
            result.append(item)
    return result


def transform_dict_keys(data: dict | list | Any, converter: Callable[[str], str]) -> dict | list | Any:
    """Transform dictionary keys using the provided converter function.

    Recursively transforms all dictionary keys in a data structure using
    the provided converter function. Handles nested dictionaries, lists
    of dictionaries, and preserves non-dict values unchanged.

    Args:
        data: The data structure to transform. Can be a dict, list, or any other type.
        converter: Function to convert string keys.

    Returns:
        The transformed data structure with converted keys. Non-dict values
        are returned unchanged.
    """
    if isinstance(data, dict):
        return _transform_dict_keys_dict(data, converter, {})
    if isinstance(data, list):
        return _transform_dict_keys_list(data, converter, {})
    return data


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
        data: Input data to convert (dict, list of dicts, or other)
        schema_type: Target schema type for conversion. If None, returns data unchanged.
        normalize_nested: Accept Python field names inside nested msgspec Structs in trusted input.
            Defaults to False. Only applies to msgspec Struct targets.

    Returns:
        Converted data in the specified schema type, or original data if schema_type is None

    Raises:
        SQLSpecError: If schema_type is not a supported type
    """
    if schema_type is None:
        return data

    conv = _get_schema_converter(schema_type)
    if conv is None:
        msg = "`schema_type` should be a valid Dataclass, Pydantic model, Msgspec struct, Attrs class, or TypedDict"
        raise SQLSpecError(msg)

    if normalize_nested and conv is _convert_msgspec:
        return _convert_msgspec(data, schema_type, normalize_nested=True)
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

    schema_converter = _get_schema_converter(value_type)
    if schema_converter is not None:
        parsed = _ensure_json_parsed(value)
        return cast("ValueT", schema_converter(parsed, value_type))

    try:
        return value_type(value)  # type: ignore[call-arg]
    except (TypeError, ValueError) as e:
        msg = f"Cannot convert {type(value).__name__} to {value_type.__name__}"
        raise with_cause(TypeError(msg), e) from e


def _is_sequence_input(data: Any) -> bool:
    """Check if data is a non-string, non-bytes sequence."""
    return isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray))


def _is_list_type_target(target_type: Any) -> "TypeGuard[list[object]]":
    """Check if target type is a list type."""
    try:
        origin = target_type.__origin__
    except (AttributeError, TypeError):
        return False
    return origin is list


def _convert_numpy_to_list(target_type: Any, value: Any) -> Any:
    """Convert numpy array to list if target is a list type."""
    ndarray_type = _get_numpy_ndarray_type()
    if ndarray_type is not None and isinstance(value, ndarray_type) and _is_list_type_target(target_type):
        return value.tolist()

    return value


def _convert_foreign_key_metadata(data: Any, schema_type: Any) -> Any:
    """Convert data to ForeignKeyMetadata schema type.

    Handles both single items and sequences for consistency with other converters.
    """
    if _is_sequence_input(data):
        return [_coerce_foreign_key_item(item, schema_type) for item in data]
    return _coerce_foreign_key_item(data, schema_type)


def _coerce_foreign_key_item(data: Any, schema_type: Any) -> Any:
    """Convert a single item to ForeignKeyMetadata via ``ForeignKeyMetadata.from_row``."""
    if not is_dict(data):
        return data
    return schema_type.from_row(data)


def _convert_typed_dict(data: Any, schema_type: Any) -> Any:
    """Convert data to TypedDict."""
    if isinstance(data, list):
        return data
    if _is_sequence_input(data):
        return [dict(item) if isinstance(item, Mapping) and not isinstance(item, dict) else item for item in data]
    if isinstance(data, Mapping) and not isinstance(item := data, dict):
        return dict(item)
    return data


def _convert_dataclass(data: Any, schema_type: Any) -> Any:
    """Convert data to dataclass."""
    if _is_sequence_input(data):
        return [schema_type(**item) if is_dict(item) else item for item in data]
    return schema_type(**data) if is_dict(data) else data


class _IsTypePredicate:
    """Callable predicate to check if a type matches a target type."""

    __slots__ = ("_type",)

    def __init__(self, target_type: type) -> None:
        self._type = target_type

    def __call__(self, x: Any) -> bool:
        return x is self._type


class _IsSubclassPredicate:
    """Callable predicate to check if a type is a subclass of a target type."""

    __slots__ = ("_type",)

    def __init__(self, target_type: type) -> None:
        self._type = target_type

    def __call__(self, x: Any) -> bool:
        return isinstance(x, type) and issubclass(x, self._type)


def _decode_uuid(t: type, v: Any) -> Any:
    """Decode a value into a UUID type."""
    if isinstance(v, t):
        return v
    if isinstance(v, UUID):
        return t(v.hex)
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw_bytes = bytes(v)
        return uuid_from_bytes(raw_bytes) if t is UUID else t(bytes=raw_bytes)
    if isinstance(v, int) and not isinstance(v, bool):
        return t(int=v)
    if isinstance(v, str):
        return uuid_from_string(v) if t is UUID else t(v)
    hex_attr = getattr(v, "hex", None)
    if isinstance(hex_attr, str):
        return t(hex_attr)
    return t(str(v))


def _decode_isoformat(t: type, v: Any) -> Any:
    """Decode a value into a type with an isoformat() method (datetime, date, time)."""
    if type(v) is t:
        return v
    if t is dt.date:
        return _convert_to_date(v)
    if t is dt.time:
        return _convert_to_time(v)
    if t is dt.datetime:
        return _convert_to_datetime(v)
    if isinstance(v, str) and hasattr(t, "fromisoformat"):
        return t.fromisoformat(v)
    iso_method = getattr(v, "isoformat", None)
    if callable(iso_method) and hasattr(t, "fromisoformat"):
        return t.fromisoformat(iso_method())
    return t(v)


def _decode_enum(t: type, v: Any) -> Any:
    """Decode a value into an Enum type."""
    if isinstance(v, t):
        return v
    if isinstance(v, Enum):
        return t(v.value)
    return t(v)


_DEFAULT_TYPE_DECODERS: Final[list[tuple[Callable[[Any], bool], Callable[[Any, Any], Any]]]] = [
    (_IsTypePredicate(UUID), _decode_uuid),
    (_IsTypePredicate(dt.datetime), _decode_isoformat),
    (_IsTypePredicate(dt.date), _decode_isoformat),
    (_IsTypePredicate(dt.time), _decode_isoformat),
    (_IsSubclassPredicate(Enum), _decode_enum),
    (_is_list_type_target, _convert_numpy_to_list),
]


def _default_msgspec_deserializer(
    target_type: Any, value: Any, type_decoders: "Sequence[tuple[Any, Any]] | None" = None
) -> Any:
    """Convert msgspec types with type decoder support.

    Args:
        target_type: Type to convert to
        value: Value to convert
        type_decoders: Optional sequence of (predicate, decoder) pairs

    Returns:
        Converted value or original value if conversion not applicable
    """
    ndarray_type = _get_numpy_ndarray_type()
    if ndarray_type is not None and isinstance(value, ndarray_type) and _is_list_type_target(target_type):
        return value.tolist()

    if type_decoders:
        for predicate, decoder in type_decoders:
            if predicate(target_type):
                return decoder(target_type, value)

    if target_type is UUID:
        return _decode_uuid(target_type, value)

    if target_type in _DATETIME_TYPES:
        return _decode_isoformat(target_type, value)

    if isinstance(target_type, type) and issubclass(target_type, Enum):
        return _decode_enum(target_type, value)

    try:
        if isinstance(target_type, type) and isinstance(value, target_type):
            return value
    except TypeError:
        pass

    if isinstance(target_type, type):
        try:
            if issubclass(target_type, (Path, PurePath)) or issubclass(target_type, UUID):
                return target_type(str(value))
        except (TypeError, ValueError):
            pass

    return value


_DEFAULT_MSGSPEC_DESERIALIZER: Final[Callable[[Any, Any], Any]] = partial(
    _default_msgspec_deserializer, type_decoders=_DEFAULT_TYPE_DECODERS
)


def _convert_numpy_recursive(obj: Any) -> Any:
    """Recursively convert numpy arrays to lists.

    This is a module-level function to avoid nested function definitions
    which are problematic for mypyc compilation.

    Args:
        obj: Object to convert (may contain numpy arrays nested in dicts/lists)

    Returns:
        Object with all numpy arrays converted to lists
    """
    if not NUMPY_INSTALLED:
        return obj

    handler = _get_numpy_recursive_dispatcher().get(obj)
    if handler is not None:
        return handler(obj)
    return obj


def _convert_numpy_array(obj: Any) -> Any:
    return obj.tolist()


def _convert_numpy_mapping(obj: Any) -> Any:
    return {key: _convert_numpy_recursive(value) for key, value in obj.items()}


def _convert_numpy_sequence(obj: Any) -> Any:
    converted = [_convert_numpy_recursive(item) for item in obj]
    return type(obj)(converted)


def _get_numpy_recursive_dispatcher() -> "TypeDispatcher[Callable[[Any], Any]]":
    global _NUMPY_RECURSIVE_DISPATCHER
    if _NUMPY_RECURSIVE_DISPATCHER is None:
        import numpy as np

        dispatcher = TypeDispatcher["Callable[[Any], Any]"]()
        dispatcher.register(np.ndarray, _convert_numpy_array)
        dispatcher.register(dict, _convert_numpy_mapping)
        dispatcher.register(list, _convert_numpy_sequence)
        dispatcher.register(tuple, _convert_numpy_sequence)
        _NUMPY_RECURSIVE_DISPATCHER = dispatcher
    return _NUMPY_RECURSIVE_DISPATCHER


def _convert_msgspec(data: Any, schema_type: Any, *, normalize_nested: bool = False) -> Any:
    """Convert data to msgspec Struct."""
    data_type = type(data)
    is_batch = data_type is list or data_type is tuple or _is_sequence_input(data)
    fields, python_names, encoded_names, has_renames, has_nested_struct, needs_dec_hook, list_type, _tuple_plan = (
        _msgspec_field_plan(schema_type)
    )
    skipped_normalization = not has_renames and (not normalize_nested or not has_nested_struct)
    if skipped_normalization:
        transformed_data = data
    elif is_batch:
        transformed_data = [
            _normalize_msgspec_struct_with_plan(
                item, fields, python_names, encoded_names, normalize_nested=normalize_nested
            )
            for item in data
        ]
    else:
        transformed_data = _normalize_msgspec_struct_with_plan(
            data, fields, python_names, encoded_names, normalize_nested=normalize_nested
        )

    target_type = list_type if is_batch else schema_type
    is_dict_input = (
        (type(transformed_data) is dict)
        if not is_batch
        else (not transformed_data or type(transformed_data[0]) is dict)
    )
    if not needs_dec_hook and is_dict_input:
        try:
            return convert(obj=transformed_data, type=target_type)
        except MsgspecValidationError:
            pass

    try:
        return convert(
            obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_DEFAULT_MSGSPEC_DESERIALIZER
        )
    except MsgspecValidationError:
        if skipped_normalization:
            normalized_data = (
                [
                    _normalize_msgspec_struct_with_plan(
                        item, fields, python_names, encoded_names, normalize_nested=normalize_nested
                    )
                    for item in data
                ]
                if is_batch
                else _normalize_msgspec_struct_with_plan(
                    data, fields, python_names, encoded_names, normalize_nested=normalize_nested
                )
            )
            transformed_data = normalized_data
            try:
                return convert(
                    obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_DEFAULT_MSGSPEC_DESERIALIZER
                )
            except MsgspecValidationError:
                ndarray_type = _get_numpy_ndarray_type()
                if ndarray_type is None or not _contains_numpy_array(transformed_data, ndarray_type):
                    raise
        else:
            ndarray_type = _get_numpy_ndarray_type()
            if ndarray_type is None or not _contains_numpy_array(transformed_data, ndarray_type):
                raise
        transformed_data = _convert_numpy_recursive(transformed_data)
        return convert(
            obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_DEFAULT_MSGSPEC_DESERIALIZER
        )


def _normalize_msgspec_input(data: Any, target_type: Any) -> Any:
    """Normalize Struct field aliases according to the declared target type."""
    target_type = _unwrap_msgspec_target(target_type)
    if target_type is None:
        return data

    if is_msgspec_struct(target_type):
        return _normalize_msgspec_struct(data, cast("type", target_type), normalize_nested=True)

    origin = get_origin(target_type)
    args = get_args(target_type)
    if origin is None or not args:
        return data

    if isinstance(origin, type) and issubclass(origin, Mapping):
        if not isinstance(data, Mapping) or len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
            return data
        value_type = args[1]
        return {key: _normalize_msgspec_input(value, value_type) for key, value in data.items()}

    if isinstance(origin, type) and issubclass(origin, Sequence):
        if not _is_sequence_input(data):
            return data
        if origin is tuple and len(args) > 1 and args[1] is not Ellipsis:
            return [
                _normalize_msgspec_input(value, args[index]) if index < len(args) else value
                for index, value in enumerate(data)
            ]
        item_type = next(iter(args), Any)
        return [_normalize_msgspec_input(value, item_type) for value in data]

    return data


def _normalize_msgspec_struct_with_plan(
    data: Any,
    fields: "tuple[tuple[str, str, Any], ...]",
    python_names: "frozenset[str]",
    encoded_names: "frozenset[str]",
    *,
    normalize_nested: bool,
) -> Any:
    if type(data) is not dict and not isinstance(data, Mapping):
        return data

    normalized = {key: value for key, value in data.items() if key not in python_names and key not in encoded_names}

    for name, encode_name, _ in fields:
        if encode_name in data:
            normalized[encode_name] = data[encode_name]
        elif name in data:
            normalized[encode_name] = data[name]

    if normalize_nested:
        for _, encode_name, field_type in fields:
            if encode_name in normalized:
                normalized[encode_name] = _normalize_msgspec_input(normalized[encode_name], field_type)

    return normalized


def _normalize_msgspec_struct(data: Any, schema_type: type, *, normalize_nested: bool) -> Any:
    if type(data) is not dict and not isinstance(data, Mapping):
        return data

    fields, python_names, encoded_names, has_renames, has_nested_struct, _needs_dec, _list_t, _tuple_plan = (
        _msgspec_field_plan(schema_type)
    )
    if not has_renames and (not normalize_nested or not has_nested_struct):
        return data
    return _normalize_msgspec_struct_with_plan(
        data, fields, python_names, encoded_names, normalize_nested=normalize_nested
    )


def _field_type_may_need_nested_normalization(field_type: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FIELD_TYPE_DEPTH:
        return True
    while get_origin(field_type) is Annotated:
        args = get_args(field_type)
        if not args:
            return True
        field_type = args[0]
    if field_type is UnsetType or field_type in _SAFE_FLAT_FIELD_TYPES:
        return False
    if isinstance(field_type, type):
        return not (issubclass(field_type, Enum) or field_type in _SAFE_FLAT_FIELD_TYPES)
    origin = get_origin(field_type)
    if origin is Literal:
        return False
    args = get_args(field_type)
    if origin is Union or origin is UnionType:
        return not args or any(_field_type_may_need_nested_normalization(arg, depth=depth + 1) for arg in args)
    if origin is not None and isinstance(origin, type) and args:
        if issubclass(origin, Mapping):
            if len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
                return True
            return _field_type_may_need_nested_normalization(args[1], depth=depth + 1)
        if issubclass(origin, (Sequence, AbstractSet, tuple)):
            filtered = tuple(arg for arg in args if arg is not Ellipsis)
            if not filtered:
                return True
            return any(_field_type_may_need_nested_normalization(arg, depth=depth + 1) for arg in filtered)
    return True


def _field_type_needs_dec_hook(field_type: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FIELD_TYPE_DEPTH:
        return True
    while get_origin(field_type) is Annotated:
        args = get_args(field_type)
        if not args:
            return True
        field_type = args[0]
    if field_type is Any or field_type is object:
        return True
    if field_type is UnsetType or field_type in _MSGSPEC_NATIVE_PRIMITIVE_TYPES:
        return False
    origin = get_origin(field_type)
    if origin is Literal:
        return False
    args = get_args(field_type)
    if origin is Union or origin is UnionType:
        return not args or any(_field_type_needs_dec_hook(arg, depth=depth + 1) for arg in args)
    if origin is not None and isinstance(origin, type) and args:
        if issubclass(origin, Mapping):
            return len(args) < _MAPPING_TYPE_ARGUMENT_COUNT or any(
                _field_type_needs_dec_hook(arg, depth=depth + 1) for arg in args[:2]
            )
        if issubclass(origin, (Sequence, AbstractSet, tuple)):
            filtered = tuple(arg for arg in args if arg is not Ellipsis)
            return not filtered or any(_field_type_needs_dec_hook(arg, depth=depth + 1) for arg in filtered)
    return True


def _resolve_tuple_field_types(field_type: Any, *, depth: int = 0) -> "tuple[type[Any], ...] | None":
    if depth > _MAX_FIELD_TYPE_DEPTH:
        return None
    if get_origin(field_type) is Annotated:
        return None
    if field_type in _TUPLE_HYDRATION_LEAF_TYPES:
        return (cast("type[Any]", field_type),)
    origin = get_origin(field_type)
    if origin is Union or origin is UnionType:
        args = get_args(field_type)
        if not args:
            return None
        resolved: list[type[Any]] = []
        for arg in args:
            if arg is UnsetType:
                continue
            sub_types = _resolve_tuple_field_types(arg, depth=depth + 1)
            if sub_types is None:
                return None
            resolved.extend(sub_types)
        return tuple(resolved) if resolved else None
    return None


def _build_tuple_hydration_plan(
    schema_type: type,
    raw_fields: "tuple[Any, ...]",
    has_renames: bool,
    has_nested_struct: bool,
    nodefault_sentinel: Any,
) -> "tuple[Any, ...] | None":
    if has_renames or has_nested_struct or not raw_fields:
        return None
    struct_cfg = getattr(schema_type, "__struct_config__", None)
    if struct_cfg is not None and getattr(struct_cfg, "tag_field", None) is not None:
        return None
    try:
        sig = inspect.signature(schema_type)
    except (ValueError, TypeError):
        return None
    params = list(sig.parameters.values())
    if len(params) != len(raw_fields):
        return None
    positional_kinds = {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
    field_specs: list[tuple[str, tuple[type[Any], ...], bool, Any]] = []
    for field, param in zip(raw_fields, params, strict=True):
        if param.kind not in positional_kinds or param.name != field.name:
            return None
        allowed_types = _resolve_tuple_field_types(field.type)
        if allowed_types is None:
            return None
        if field.required:
            has_default = False
            default_value = nodefault_sentinel
        elif field.default is not nodefault_sentinel and field.default_factory is nodefault_sentinel:
            has_default = True
            default_value = field.default
        else:
            has_default = False
            default_value = nodefault_sentinel
        field_specs.append((field.name, allowed_types, has_default, default_value))
    forbid_unknown = bool(struct_cfg is not None and getattr(struct_cfg, "forbid_unknown_fields", False))
    return (
        forbid_unknown,
        tuple(field_specs),
        tuple(spec[0] for spec in field_specs),
        tuple(spec[1] for spec in field_specs),
    )


def _msgspec_field_plan(
    schema_type: type,
) -> "tuple[tuple[tuple[str, str, Any], ...], frozenset[str], frozenset[str], bool, bool, bool, Any, tuple[Any, ...] | None]":
    global _MSGSPEC_FIELD_CACHE
    cached = _MSGSPEC_FIELD_CACHE.get(schema_type)
    if cached is not None:
        return cached
    from msgspec import structs

    raw_fields = structs.fields(cast("Any", schema_type))
    fields = tuple((field.name, field.encode_name, field.type) for field in raw_fields)
    has_renames = any(field[0] != field[1] for field in fields)
    has_nested_struct = any(_field_type_may_need_nested_normalization(field[2]) for field in fields)
    needs_dec_hook = any(_field_type_needs_dec_hook(field[2]) for field in fields)
    tuple_plan = _build_tuple_hydration_plan(schema_type, raw_fields, has_renames, has_nested_struct, NODEFAULT)
    plan = (
        fields,
        frozenset(field[0] for field in fields),
        frozenset(field[1] for field in fields),
        has_renames,
        has_nested_struct,
        needs_dec_hook,
        GenericAlias(list, (schema_type,)),
        tuple_plan,
    )
    with _SCHEMA_CACHE_LOCK:
        current = _MSGSPEC_FIELD_CACHE
        existing = current.get(schema_type)
        if existing is not None:
            return existing
        new_cache: dict[
            type,
            tuple[
                tuple[tuple[str, str, Any], ...],
                frozenset[str],
                frozenset[str],
                bool,
                bool,
                bool,
                Any,
                tuple[Any, ...] | None,
            ],
        ] = {} if len(current) >= _SCHEMA_CACHE_MAX_SIZE else dict(current)
        new_cache[schema_type] = plan
        _MSGSPEC_FIELD_CACHE = new_cache
    return plan


def _build_tuple_row_values(
    row: Any, mapping: "list[tuple[bool, int, tuple[type[Any], ...], Any]]", min_len: int
) -> "list[Any] | None":
    if type(row) is not tuple or len(row) < min_len:
        return None
    args: list[Any] = []
    append = args.append
    for is_col, col_idx, allowed_types, default_value in mapping:
        if is_col:
            val = row[col_idx]
            if type(val) not in allowed_types:
                return None
            append(val)
        else:
            append(default_value)
    return args


def _hydrate_tuple_exact_rows(
    rows: "list[Any]", schema_type: type[Any], allowed_types_seq: "tuple[tuple[type[Any], ...], ...]"
) -> "list[Any] | None":
    field_count = len(allowed_types_seq)
    result: list[Any] = []
    append = result.append
    if field_count == 1:
        allowed0 = allowed_types_seq[0]
        for row in rows:
            if type(row) is not tuple or len(row) != 1:
                return None
            v0 = row[0]
            if type(v0) not in allowed0:
                return None
            append(schema_type(v0))
        return result
    if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
        allowed0, allowed1 = allowed_types_seq
        for row in rows:
            if type(row) is not tuple or len(row) != _MAPPING_TYPE_ARGUMENT_COUNT:
                return None
            v0, v1 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1:
                return None
            append(schema_type(v0, v1))
        return result
    if field_count == _THREE_FIELDS:
        allowed0, allowed1, allowed2 = allowed_types_seq
        for row in rows:
            if type(row) is not tuple or len(row) != _THREE_FIELDS:
                return None
            v0, v1, v2 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1 or type(v2) not in allowed2:
                return None
            append(schema_type(v0, v1, v2))
        return result
    if field_count == _FOUR_FIELDS:
        allowed0, allowed1, allowed2, allowed3 = allowed_types_seq
        for row in rows:
            if type(row) is not tuple or len(row) != _FOUR_FIELDS:
                return None
            v0, v1, v2, v3 = row
            if (
                type(v0) not in allowed0
                or type(v1) not in allowed1
                or type(v2) not in allowed2
                or type(v3) not in allowed3
            ):
                return None
            append(schema_type(v0, v1, v2, v3))
        return result
    if field_count == _FIVE_FIELDS:
        allowed0, allowed1, allowed2, allowed3, allowed4 = allowed_types_seq
        for row in rows:
            if type(row) is not tuple or len(row) != _FIVE_FIELDS:
                return None
            v0, v1, v2, v3, v4 = row
            if (
                type(v0) not in allowed0
                or type(v1) not in allowed1
                or type(v2) not in allowed2
                or type(v3) not in allowed3
                or type(v4) not in allowed4
            ):
                return None
            append(schema_type(v0, v1, v2, v3, v4))
        return result
    for row in rows:
        if type(row) is not tuple or len(row) != field_count:
            return None
        for val, allowed in zip(row, allowed_types_seq, strict=False):
            if type(val) not in allowed:
                return None
        append(schema_type(*row))
    return result


def try_hydrate_tuple_rows_to_msgspec(
    rows: "list[Any]", column_names: "list[str]", schema_type: type[Any]
) -> "list[Any] | None":
    """Directly hydrate tuple rows into flat ``msgspec.Struct`` instances without temporary dicts.

    Returns ``None`` when direct hydration is not applicable or any value fails exact type validation
    so the caller falls back to :func:`to_schema`.
    """
    if not MSGSPEC_INSTALLED or _get_schema_converter(schema_type) is not _convert_msgspec:
        return None
    if not rows:
        return []
    _, python_names, _, _, _, _, _, tuple_plan = _msgspec_field_plan(schema_type)
    if tuple_plan is None:
        return None
    forbid_unknown, field_specs, field_names, allowed_types_seq = tuple_plan
    if forbid_unknown and any(col not in python_names for col in column_names):
        return None
    if tuple(column_names) == field_names:
        return _hydrate_tuple_exact_rows(rows, schema_type, allowed_types_seq)
    col_index = {col: idx for idx, col in enumerate(column_names)}
    mapping: list[tuple[bool, int, tuple[type[Any], ...], Any]] = []
    min_len = 0
    for field_name, allowed_types, has_default, default_value in field_specs:
        idx = col_index.get(field_name)
        if idx is not None:
            mapping.append((True, idx, allowed_types, None))
            min_len = max(min_len, idx + 1)
        elif has_default:
            mapping.append((False, 0, allowed_types, default_value))
        else:
            return None
    result: list[Any] = []
    append = result.append
    for row in rows:
        args = _build_tuple_row_values(row, mapping, min_len)
        if args is None:
            return None
        append(schema_type(*args))
    return result


def try_hydrate_tuple_row_to_msgspec(row: Any, column_names: "list[str]", schema_type: type[Any]) -> Any:
    """Directly hydrate one tuple row into a flat ``msgspec.Struct`` instance.

    Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not applicable or fails validation.
    """
    if type(row) is not tuple:
        return _TUPLE_HYDRATE_FALLBACK
    hydrated = try_hydrate_tuple_rows_to_msgspec([row], column_names, schema_type)
    if hydrated is None or not hydrated:
        return _TUPLE_HYDRATE_FALLBACK
    return hydrated[0]


def _unwrap_msgspec_target(target_type: Any) -> Any:
    while get_origin(target_type) is Annotated:
        target_type = get_args(target_type)[0]

    origin = get_origin(target_type)
    if origin is Union or origin is UnionType:
        args = get_args(target_type)
        non_null = tuple(arg for arg in args if arg is not type(None))
        if len(args) == _NULLABLE_UNION_ARGUMENT_COUNT and len(non_null) == 1:
            return _unwrap_msgspec_target(non_null[0])
        return None
    return target_type


def _convert_pydantic(data: Any, schema_type: Any) -> Any:
    """Convert data to Pydantic model."""
    if _is_sequence_input(data):
        return get_type_adapter(list[schema_type]).validate_python(data, from_attributes=True)
    return get_type_adapter(schema_type).validate_python(data, from_attributes=True)


def _coerce_attrs_item(item: Any, schema_type: Any, attrs_asdict: "Callable[[Any], dict[str, Any]]") -> Any:
    if isinstance(item, schema_type):
        return item
    if is_dict(item):
        return schema_type(**item)
    if is_attrs_instance(item):
        return schema_type(**attrs_asdict(item))
    msg = f"Cannot convert {type(item).__name__} to {schema_type.__name__}"
    raise TypeError(msg)


def _convert_attrs(data: Any, schema_type: Any) -> Any:
    """Convert data to attrs class."""
    if CATTRS_INSTALLED:
        cattrs_structure = import_optional_attr("cattrs", "structure")
        cattrs_unstructure = import_optional_attr("cattrs", "unstructure")
        if _is_sequence_input(data):
            for item in data:
                if not isinstance(item, (Mapping, schema_type)) and not is_attrs_instance(item):
                    msg = f"Cannot convert {type(item).__name__} to {schema_type.__name__}"
                    raise TypeError(msg)
            items = [cattrs_unstructure(item) if is_attrs_instance(item) else item for item in data]
            return cattrs_structure(items, list[schema_type])
        if not isinstance(data, (Mapping, schema_type)) and not is_attrs_instance(data):
            msg = f"Cannot convert {type(data).__name__} to {schema_type.__name__}"
            raise TypeError(msg)
        structured = cattrs_unstructure(data) if is_attrs_instance(data) else data
        return cattrs_structure(structured, schema_type)

    attrs_asdict = import_optional_attr("attrs", "asdict")
    if _is_sequence_input(data):
        return [_coerce_attrs_item(item, schema_type, attrs_asdict) for item in data]
    return _coerce_attrs_item(data, schema_type, attrs_asdict)


_SCHEMA_CONVERTER_CACHE: "dict[type, Callable[[Any, Any], Any] | None]" = {}
_FOREIGN_KEY_METADATA_TYPE: "type[ForeignKeyMetadata] | None" = None


def _is_foreign_key_metadata_type(schema_type: Any) -> bool:
    global _FOREIGN_KEY_METADATA_TYPE
    if not isinstance(schema_type, type):
        return False
    if _FOREIGN_KEY_METADATA_TYPE is None:
        resolved = import_optional_attr("sqlspec.data_dictionary._types", "ForeignKeyMetadata")
        if resolved is None:
            return False
        _FOREIGN_KEY_METADATA_TYPE = cast("type[ForeignKeyMetadata]", resolved)
    return issubclass(schema_type, _FOREIGN_KEY_METADATA_TYPE)


def _reset_schema_caches() -> None:
    """Clear internal schema converter and msgspec field caches."""
    global _MSGSPEC_FIELD_CACHE, _SCHEMA_CONVERTER_CACHE
    with _SCHEMA_CACHE_LOCK:
        _MSGSPEC_FIELD_CACHE = {}
        _SCHEMA_CONVERTER_CACHE = {}


def _get_schema_converter(schema_type: type) -> "Callable[[Any, Any], Any] | None":
    """Get the converter function for a schema type with caching.

    This is optimized for mypyc: uses a plain dict cache instead of lru_cache,
    and caches the callable directly instead of a string key.

    Args:
        schema_type: The schema type to get a converter for.

    Returns:
        Converter function if schema_type is a supported schema, None otherwise.
    """
    global _SCHEMA_CONVERTER_CACHE
    cache_key: type = schema_type
    cached = _SCHEMA_CONVERTER_CACHE.get(cache_key, _CACHE_MISS)
    if cached is not _CACHE_MISS:
        return cast("Callable[[Any, Any], Any] | None", cached)

    if is_typed_dict(schema_type):
        conv: Callable[[Any, Any], Any] | None = _convert_typed_dict
    elif is_dataclass(schema_type):
        conv = _convert_dataclass
    elif is_msgspec_struct(schema_type):
        conv = _convert_msgspec
    elif is_pydantic_model(schema_type):
        conv = _convert_pydantic
    elif is_attrs_schema(schema_type):
        conv = _convert_attrs
    elif _is_foreign_key_metadata_type(schema_type):
        conv = _convert_foreign_key_metadata
    else:
        conv = None
    with _SCHEMA_CACHE_LOCK:
        current = _SCHEMA_CONVERTER_CACHE
        existing = current.get(cache_key, _CACHE_MISS)
        if existing is not _CACHE_MISS:
            return cast("Callable[[Any, Any], Any] | None", existing)
        new_cache: dict[type, Callable[[Any, Any], Any] | None] = (
            {} if len(current) >= _SCHEMA_CACHE_MAX_SIZE else dict(current)
        )
        new_cache[cache_key] = conv
        _SCHEMA_CONVERTER_CACHE = new_cache
    return conv


def _ensure_json_parsed(value: Any) -> Any:
    """Parse JSON string if needed, otherwise return as-is.

    This helper is used when converting database values (potentially JSON strings
    from JSONB columns) to schema types like Pydantic models or dataclasses.

    Args:
        value: The value to potentially parse. If it's a string, attempts JSON parsing.

    Returns:
        Parsed JSON object if value was a valid JSON string, otherwise the original value.
    """
    if isinstance(value, str):
        try:
            return from_json(value)
        except Exception:
            return value
    return value


def _try_parse_json(value: str) -> Any:
    """Attempt to parse a JSON string, returning None on failure.

    Args:
        value: JSON string to parse.

    Returns:
        Parsed JSON value, or None if parsing fails.
    """
    try:
        return from_json(value)
    except Exception:
        return None


_BOOL_TRUE_VALUES: Final[frozenset[str]] = frozenset({"true", "1", "yes", "y", "t", "on"})
_BOOL_FALSE_VALUES: Final[frozenset[str]] = frozenset({"false", "0", "no", "n", "f", "off", ""})


def _convert_to_int(value: Any) -> int:
    """Convert a value to int.

    Args:
        value: Value to convert.

    Returns:
        Converted integer value.

    Raises:
        TypeError: If value cannot be converted to int.
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float, Decimal)):
        try:
            return int(value)
        except (ValueError, OverflowError) as e:
            msg = f"Cannot convert {type(value).__name__} to int"
            raise with_cause(TypeError(msg), e) from e
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            try:
                parsed_float = float(value)
                if parsed_float.is_integer():
                    return int(parsed_float)
            except (ValueError, OverflowError):
                pass
    msg = f"Cannot convert {type(value).__name__} to int"
    raise TypeError(msg)


def _convert_to_float(value: Any) -> float:
    """Convert a value to float.

    Args:
        value: Value to convert.

    Returns:
        Converted float value.

    Raises:
        TypeError: If value cannot be converted to float.
    """
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float, Decimal)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            pass
    msg = f"Cannot convert {type(value).__name__} to float"
    raise TypeError(msg)


def _convert_to_bool(value: Any) -> bool:
    """Convert a value to bool.

    Args:
        value: Value to convert.

    Returns:
        Converted boolean value.

    Raises:
        TypeError: If value cannot be converted to bool.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in _BOOL_TRUE_VALUES:
            return True
        if normalized in _BOOL_FALSE_VALUES:
            return False
    msg = f"Cannot convert {type(value).__name__} to bool"
    raise TypeError(msg)


def _convert_to_datetime(value: Any) -> dt.datetime:
    """Convert a value to datetime.

    Args:
        value: Value to convert.

    Returns:
        Converted datetime value.

    Raises:
        TypeError: If value cannot be converted to datetime.
    """
    if isinstance(value, dt.datetime):
        return value
    if isinstance(value, str):
        try:
            return dt.datetime.fromisoformat(value)
        except ValueError:
            pass
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return dt.datetime.combine(value, dt.time.min)
    msg = f"Cannot convert {type(value).__name__} to datetime"
    raise TypeError(msg)


def _convert_to_date(value: Any) -> dt.date:
    """Convert a value to date.

    Args:
        value: Value to convert.

    Returns:
        Converted date value.

    Raises:
        TypeError: If value cannot be converted to date.
    """
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        try:
            return dt.date.fromisoformat(value)
        except ValueError:
            try:
                return dt.datetime.fromisoformat(value).date()
            except ValueError:
                pass
    msg = f"Cannot convert {type(value).__name__} to date"
    raise TypeError(msg)


def _convert_to_time(value: Any) -> dt.time:
    """Convert a value to time.

    Args:
        value: Value to convert.

    Returns:
        Converted time value.

    Raises:
        TypeError: If value cannot be converted to time.
    """
    if isinstance(value, dt.datetime):
        return value.timetz() if value.tzinfo is not None else value.time()
    if isinstance(value, dt.time):
        return value
    if isinstance(value, str):
        try:
            return dt.time.fromisoformat(value)
        except ValueError:
            try:
                parsed_dt = dt.datetime.fromisoformat(value)
                return parsed_dt.timetz() if parsed_dt.tzinfo is not None else parsed_dt.time()
            except ValueError:
                pass
    msg = f"Cannot convert {type(value).__name__} to time"
    raise TypeError(msg)


def _convert_to_decimal(value: Any) -> Decimal:
    """Convert a value to Decimal.

    Args:
        value: Value to convert.

    Returns:
        Converted Decimal value.

    Raises:
        TypeError: If value cannot be converted to Decimal.
    """
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (int, float, str)):
        try:
            return Decimal(str(value))
        except InvalidOperation:
            pass
    msg = f"Cannot convert {type(value).__name__} to Decimal"
    raise TypeError(msg)


def _convert_to_uuid(value: Any) -> UUID:
    """Convert a value to UUID.

    Args:
        value: Value to convert.

    Returns:
        Converted UUID value.

    Raises:
        TypeError: If value cannot be converted to UUID.
    """
    if isinstance(value, UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid_from_string(value)
        except ValueError:
            pass
    if isinstance(value, bytes):
        try:
            return uuid_from_bytes(value)
        except ValueError:
            pass
    msg = f"Cannot convert {type(value).__name__} to UUID"
    raise TypeError(msg)


def _convert_to_path(value: Any) -> Path:
    """Convert a value to Path.

    Args:
        value: Value to convert.

    Returns:
        Converted Path value.

    Raises:
        TypeError: If value cannot be converted to Path.
    """
    if isinstance(value, Path):
        return value
    if isinstance(value, (str, PurePath)):
        return Path(value)
    msg = f"Cannot convert {type(value).__name__} to Path"
    raise TypeError(msg)


def _convert_to_dict(value: Any) -> dict[str, Any]:
    """Convert a value to dict.

    This is useful for JSON/JSONB database columns where the driver may return
    either a dict (already parsed) or a string (needs parsing).

    Args:
        value: Value to convert.

    Returns:
        Converted dict value.

    Raises:
        TypeError: If value cannot be converted to dict.
    """
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        parsed = _try_parse_json(value)
        if parsed is not None:
            if isinstance(parsed, dict):
                return parsed
            msg = f"JSON string did not parse to dict, got {type(parsed).__name__}"
            raise TypeError(msg)
    msg = f"Cannot convert {type(value).__name__} to dict"
    raise TypeError(msg)


def _convert_to_list(value: Any) -> list[Any]:
    """Convert a value to list.

    This is useful for JSON array database columns where the driver may return
    either a list (already parsed) or a string (needs parsing).

    Args:
        value: Value to convert.

    Returns:
        Converted list value.

    Raises:
        TypeError: If value cannot be converted to list.
    """
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        parsed = _try_parse_json(value)
        if parsed is not None:
            if isinstance(parsed, list):
                return parsed
            msg = f"JSON string did not parse to list, got {type(parsed).__name__}"
            raise TypeError(msg)
    if isinstance(value, (tuple, set, frozenset)):
        return list(value)
    msg = f"Cannot convert {type(value).__name__} to list"
    raise TypeError(msg)
