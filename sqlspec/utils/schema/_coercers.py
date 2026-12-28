"""Scalar coercion, cache eviction, and dictionary key transform helpers."""

import datetime as dt
from collections.abc import Callable, Sequence
from decimal import Decimal, InvalidOperation
from itertools import islice
from pathlib import Path, PurePath
from types import UnionType
from typing import Annotated, Any, Final, Union, cast, get_args, get_origin
from uuid import UUID

from sqlspec.exceptions import with_cause
from sqlspec.utils.serializers._json import from_json
from sqlspec.utils.uuids import uuid_from_bytes, uuid_from_string

__all__ = ("is_sequence_input", "partial_evict_dict", "resolve_union_leaf_types", "transform_dict_keys")

_BOOL_TRUE_VALUES: Final[frozenset[str]] = frozenset({"true", "1", "yes", "y", "t", "on"})
_BOOL_FALSE_VALUES: Final[frozenset[str]] = frozenset({"false", "0", "no", "n", "f", "off", ""})
_FAST_PATH_MIN_LIST_LEN: Final[int] = 2


def transform_dict_keys(
    data: dict[Any, Any] | list[Any] | Any, converter: Callable[[str], str]
) -> dict[Any, Any] | list[Any] | Any:
    """Transform dictionary keys using the provided converter function.

    Recursively transforms all dictionary keys in a data structure using
    the provided converter function. Handles nested dictionaries, lists
    of dictionaries, and preserves non-dict values unchanged. Uses a flat
    insertion-order-verified fast path for homogeneous lists of plain dicts.

    Args:
        data: The data structure to transform. Can be a dict, list, or any other type.
        converter: Function to convert string keys.

    Returns:
        The transformed data structure with converted keys. Non-dict values
        are returned unchanged.
    """
    if isinstance(data, dict):
        return _transform_dict_keys_dict(data, converter, {})
    if type(data) is list and len(data) >= _FAST_PATH_MIN_LIST_LEN and type(data[0]) is dict:
        return _transform_dict_keys_list_fast(data, converter, {})
    if isinstance(data, list):
        return _transform_dict_keys_list(data, converter, {})
    return data


def is_sequence_input(data: Any) -> bool:
    """Check if data is a non-string, non-bytes sequence.

    Args:
        data: Candidate input value.

    Returns:
        True when ``data`` is a sequence other than str, bytes, or bytearray.
    """
    data_type = type(data)
    if data_type is list or data_type is tuple:
        return True
    if data_type is dict or data_type is str or data_type is bytes or data_type is bytearray:
        return False
    return isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray))


def partial_evict_dict(cache: dict[Any, Any], max_size: int) -> dict[Any, Any]:
    """Copy a bounded cache dictionary, retaining the newest half when full.

    Args:
        cache: Existing cache dictionary to copy or trim.
        max_size: Entry count threshold at which the oldest half is evicted.

    Returns:
        A shallow copy of ``cache`` when below ``max_size``, or a new dictionary
        retaining the newest ``max_size // 2`` entries when at or above capacity.
    """
    if len(cache) < max_size:
        return cache.copy()
    keep = max_size // 2
    if keep <= 0:
        return {}
    return dict(islice(cache.items(), len(cache) - keep, None))


def resolve_union_leaf_types(
    annotation: Any,
    leaf_types: frozenset[type[Any]],
    *,
    skip_types: frozenset[type[Any]] = frozenset(),
    max_depth: int = 8,
    depth: int = 0,
) -> tuple[type[Any], ...] | None:
    """Resolve an annotation made of allowed leaf types and unions into a flat tuple of types.

    Args:
        annotation: Field type annotation to inspect.
        leaf_types: Exact types permitted for direct tuple hydration.
        skip_types: Union members ignored when flattening (such as ``UnsetType``).
        max_depth: Maximum union nesting depth permitted.
        depth: Current recursion depth.

    Returns:
        Tuple of permitted concrete leaf types, or ``None`` if any member is unsupported.
    """
    if depth > max_depth or annotation is None:
        return None
    if get_origin(annotation) is Annotated:
        return None
    if annotation in leaf_types:
        return (cast("type[Any]", annotation),)
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        args = get_args(annotation)
        if not args:
            return None
        resolved: list[type[Any]] = []
        for arg in args:
            if arg in skip_types:
                continue
            sub_types = resolve_union_leaf_types(
                arg, leaf_types, skip_types=skip_types, max_depth=max_depth, depth=depth + 1
            )
            if sub_types is None:
                return None
            resolved.extend(sub_types)
        return tuple(resolved) if resolved else None
    return None


def _ensure_json_parsed(value: Any) -> Any:
    """Parse JSON string or buffer if needed, otherwise return as-is.

    This helper is used when converting database values (potentially JSON strings
    or byte buffers from JSONB columns) to schema types like Pydantic models or dataclasses.

    Args:
        value: The value to potentially parse. If it's a string or buffer, attempts JSON parsing.

    Returns:
        Parsed JSON object if value was valid JSON, otherwise the original value.
    """
    if isinstance(value, (str, bytes, bytearray, memoryview)):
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


def _transform_dict_keys_list_fast(
    data: list[Any], converter: Callable[[str], str], key_cache: dict[str, str]
) -> list[Any]:
    """Transform a list of plain dicts using an insertion-order-verified fast path."""
    first_row: dict[Any, Any] = data[0]
    first_keys_list = list(first_row)
    mapped_list: list[str] = []
    for key in first_keys_list:
        if type(key) is not str:
            return _transform_dict_keys_list(data, converter, key_cache)
        cached_key = key_cache.get(key)
        if cached_key is None:
            try:
                cached_key = converter(key)
            except (TypeError, ValueError, AttributeError):
                key_cache[key] = key
                return _transform_dict_keys_list(data, converter, key_cache)
            key_cache[key] = cached_key
        mapped_list.append(cached_key)

    mapped_keys = tuple(mapped_list)
    first_len = len(first_keys_list)
    result: list[Any] = []
    append = result.append

    first_values = first_row.values()
    if _has_nested_container(first_values):
        append(_transform_dict_keys_dict(first_row, converter, key_cache))
    else:
        append(dict(zip(mapped_keys, first_values, strict=True)))

    for idx in range(1, len(data)):
        row = data[idx]
        if type(row) is dict and len(row) == first_len and list(row) == first_keys_list:
            values = row.values()
            if not _has_nested_container(values):
                append(dict(zip(mapped_keys, values, strict=True)))
                continue
        if isinstance(row, dict):
            append(_transform_dict_keys_dict(row, converter, key_cache))
        elif isinstance(row, list):
            append(_transform_dict_keys_list(row, converter, key_cache))
        else:
            append(row)
    return result


def _transform_dict_keys_dict(
    data: dict[Any, Any], converter: Callable[[str], str], key_cache: dict[str, str]
) -> dict[Any, Any]:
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
            if type(value) is list and len(value) >= _FAST_PATH_MIN_LIST_LEN and type(value[0]) is dict:
                transformed[converted_key] = _transform_dict_keys_list_fast(value, converter, key_cache)
            else:
                transformed[converted_key] = _transform_dict_keys_list(value, converter, key_cache)
        else:
            transformed[converted_key] = value
    return transformed


def _has_nested_container(values: Any) -> bool:
    found = False
    for value in values:
        if isinstance(value, (dict, list)):
            found = True
            break
    return found


def _transform_dict_keys_list(data: list[Any], converter: Callable[[str], str], key_cache: dict[str, str]) -> list[Any]:
    result: list[Any] = []
    for item in data:
        if isinstance(item, dict):
            result.append(_transform_dict_keys_dict(item, converter, key_cache))
        elif isinstance(item, list):
            result.append(_transform_dict_keys_list(item, converter, key_cache))
        else:
            result.append(item)
    return result
