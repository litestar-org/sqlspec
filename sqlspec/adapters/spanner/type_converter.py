"""Spanner type conversion - output and input handling.

Combines output conversion (database results → Python) and input conversion
(Python params → Spanner format) in a single module. Designed for mypyc
compilation with no nested functions.

Output conversion handles:
    - UUID detection and conversion from strings/bytes
    - JSON detection and deserialization

Input conversion handles:
    - UUID → 36-character strings (when automatic conversion is enabled)
    - bytes → base64-encoded bytes
    - datetime timezone awareness
    - dict/list → JsonObject wrapping
    - param_types inference
"""

import base64
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, cast
from uuid import UUID

from sqlspec.adapters.spanner._typing import SpannerInterval as Interval
from sqlspec.adapters.spanner._typing import SpannerJsonObject as JsonObject
from sqlspec.adapters.spanner._typing import spanner_param_types as param_types
from sqlspec.core.parameters._types import TypedParameter
from sqlspec.core.type_converter import should_json_encode_sequence
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.serializers._json import from_json, normalize_json_builtins, to_json
from sqlspec.utils.uuids import uuid_from_bytes

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.protocols import SpannerParamTypesProtocol

try:
    from librt.base64 import b64encode as _b64encode
except ImportError:
    from base64 import b64encode as _b64encode

__all__ = (
    "bytes_to_spanner",
    "coerce_params_for_spanner",
    "infer_spanner_param_types",
    "spanner_json",
    "spanner_to_bytes",
    "spanner_to_uuid",
    "uuid_to_spanner",
)

_UUID_TYPES: "tuple[type[Any], ...]" = (UUID,)
_uuid_utils_uuid = import_optional_attr("uuid_utils", "UUID")
if _uuid_utils_uuid is not None:
    _UUID_TYPES = (UUID, _uuid_utils_uuid)

_STRING_PARAM_TYPES: Final["tuple[type[Any], ...]"] = (str, *_UUID_TYPES)

_NULL_PARAM_TYPE_NAMES: Final["dict[type[Any], str]"] = {
    bool: "BOOL",
    int: "INT64",
    float: "FLOAT64",
    str: "STRING",
    bytes: "BYTES",
    datetime: "TIMESTAMP",
    date: "DATE",
    timedelta: "INTERVAL",
    Decimal: "NUMERIC",
    dict: "JSON",
    **dict.fromkeys(_UUID_TYPES, "STRING"),
}

UUID_BYTE_LENGTH: Final[int] = 16
_PARAM_TYPES: Final["SpannerParamTypesProtocol"] = cast("SpannerParamTypesProtocol", param_types)


def bytes_to_spanner(value: "bytes | None") -> "bytes | None":
    """Convert Python bytes to Spanner BYTES format.

    The Spanner Python client requires base64-encoded bytes when
    param_types.BYTES is specified.

    Args:
        value: Python bytes or None.

    Returns:
        Base64-encoded bytes or None.
    """
    if value is None:
        return None
    return _b64encode(value)


def spanner_to_bytes(value: Any) -> "bytes | None":
    """Convert Spanner BYTES result to Python bytes.

    Handles both raw bytes and base64-encoded bytes or strings.

    Args:
        value: Value from Spanner (bytes, str, or None).

    Returns:
        Python bytes or None.
    """
    if value is None:
        return None
    if isinstance(value, (bytes, str)):
        try:
            return base64.b64decode(value, validate=True)
        except Exception:
            return value if isinstance(value, bytes) else value.encode("utf-8")
    return None


def uuid_to_spanner(value: UUID) -> bytes:
    """Convert Python UUID to 16-byte binary for Spanner BYTES(16).

    Args:
        value: Python UUID object.

    Returns:
        16-byte binary representation (RFC 4122 big-endian).
    """
    return value.bytes


def spanner_to_uuid(value: "bytes | None") -> "UUID | bytes | None":
    """Convert 16-byte binary from Spanner to Python UUID.

    Falls back to bytes if value is not valid UUID format.

    Args:
        value: 16-byte binary from Spanner or None.

    Returns:
        Python UUID if valid, original bytes if invalid, None if NULL.
    """
    if value is None:
        return None
    if not isinstance(value, bytes):
        return None
    if len(value) != UUID_BYTE_LENGTH:
        return value
    try:
        return uuid_from_bytes(value)
    except (ValueError, TypeError):
        return value


def spanner_json(value: Any, json_serializer: "Callable[[Any], str] | None" = None) -> Any:
    """Wrap JSON values for Spanner JSON parameters.

    Args:
        value: JSON-compatible value (dict, list, tuple, or scalar).
        json_serializer: Optional custom JSON serializer used to normalize values
            before constructing ``JsonObject``.

    Returns:
        JsonObject wrapper when available, otherwise the original value.
    """
    json_type = cast("type[Any]", JsonObject)
    if isinstance(value, json_type):
        return value
    return json_type(_normalize_json_value(value, json_serializer))


def coerce_params_for_spanner(
    params: "dict[str, Any] | None",
    json_serializer: "Callable[[Any], str] | None" = None,
    enable_uuid_conversion: bool = True,
) -> "dict[str, Any] | None":
    """Coerce Python types to Spanner-compatible formats.

    Handles:
        - UUID → 36-character string (when enable_uuid_conversion is active)
        - bytes → base64-encoded bytes
        - datetime timezone awareness
        - dict → JsonObject for JSON columns
        - nested sequences → JsonObject for JSON arrays
        - TypedParameter ``semantic_name`` FLOAT32, ARRAY<FLOAT32>/VECTOR, and JSON/JSONB coercion

    Args:
        params: Parameter dictionary or None.
        json_serializer: Optional JSON serializer used to normalize JSON dicts/lists.
        enable_uuid_conversion: Enable automatic UUID string conversion.

    Returns:
        Coerced parameter dictionary or None.
    """
    if params is None:
        return None

    json_object_type = JsonObject
    coerced: dict[str, Any] | None = None
    for key, raw_value in params.items():
        value = raw_value
        val_changed = False
        new_val = value
        if type(raw_value) is TypedParameter:
            value = raw_value.value
            new_val = value
            val_changed = True
            declared = raw_value.semantic_name
            if declared is not None:
                normalized_declared = declared.strip().upper()
                if normalized_declared in {"ARRAY<FLOAT32>", "VECTOR"} and isinstance(value, (list, tuple)):
                    new_val = [float(item) for item in value]
                    if coerced is None:
                        coerced = dict(params)
                    coerced[key] = new_val
                    continue
                if normalized_declared == "FLOAT32" and value is not None:
                    new_val = float(value)
                    if coerced is None:
                        coerced = dict(params)
                    coerced[key] = new_val
                    continue
                if normalized_declared in {"JSON", "JSONB"}:
                    if value is not None and not isinstance(value, (str, json_object_type)):
                        new_val = spanner_json(value, json_serializer=json_serializer)
                    if coerced is None:
                        coerced = dict(params)
                    coerced[key] = new_val
                    continue
        if isinstance(value, _UUID_TYPES):
            if enable_uuid_conversion:
                new_val = str(value)
                val_changed = True
        elif isinstance(value, bytes):
            new_val = bytes_to_spanner(value)
            val_changed = True
        elif isinstance(value, datetime) and value.tzinfo is None:
            new_val = value.replace(tzinfo=UTC)
            val_changed = True
        elif isinstance(value, timedelta):
            new_val = Interval(days=value.days, nanos=(value.seconds * 1_000_000 + value.microseconds) * 1000)
            val_changed = True
        elif isinstance(value, json_object_type):
            pass
        elif isinstance(value, dict):
            new_val = spanner_json(value, json_serializer=json_serializer)
            val_changed = True
        elif isinstance(value, (list, tuple)):
            if should_json_encode_sequence(value):
                new_val = spanner_json(list(value), json_serializer=json_serializer)
                val_changed = True
            else:
                coerced_seq, seq_changed = _coerce_sequence_elements(
                    value, enable_uuid_conversion=enable_uuid_conversion
                )
                if seq_changed:
                    new_val = coerced_seq
                    val_changed = True

        if val_changed:
            if coerced is None:
                coerced = dict(params)
            coerced[key] = new_val

    return coerced if coerced is not None else params


def infer_spanner_param_types(params: "dict[str, Any] | None") -> "dict[str, Any]":
    """Infer Spanner param_types from Python values.

    Args:
        params: Parameter dictionary or None.

    Returns:
        Dictionary mapping parameter names to Spanner param_types.
    """
    if not params:
        return {}

    param_types = _PARAM_TYPES
    json_object_type = JsonObject
    types: dict[str, Any] = {}
    json_type = _json_param_type()
    for key, raw_value in params.items():
        is_typed = type(raw_value) is TypedParameter
        value = raw_value.value if is_typed else raw_value
        if is_typed:
            declared_param_type = _resolve_declared_param_type(raw_value, param_types)
            if declared_param_type is not None:
                types[key] = declared_param_type
                continue
        if value is None:
            continue
        if isinstance(value, bool):
            types[key] = param_types.BOOL
        elif isinstance(value, int):
            types[key] = param_types.INT64
        elif isinstance(value, float):
            types[key] = param_types.FLOAT64
        elif isinstance(value, Decimal):
            types[key] = param_types.NUMERIC
        elif isinstance(value, _STRING_PARAM_TYPES):
            types[key] = param_types.STRING
        elif isinstance(value, bytes):
            types[key] = param_types.BYTES
        elif isinstance(value, datetime):
            types[key] = param_types.TIMESTAMP
        elif isinstance(value, date):
            types[key] = param_types.DATE
        elif isinstance(value, timedelta):
            types[key] = param_types.INTERVAL
        elif isinstance(value, (dict, json_object_type)):
            types[key] = json_type
        elif isinstance(value, (list, tuple)):
            seq_type = _infer_sequence_param_type(value, param_types, json_type)
            if seq_type is not None:
                types[key] = seq_type
    return types


def _normalize_json_value(value: Any, json_serializer: "Callable[[Any], str] | None" = None) -> Any:
    if json_serializer is None or json_serializer is to_json:
        return normalize_json_builtins(value)
    return from_json(json_serializer(value))


def _coerce_sequence_elements(
    value: "list[Any] | tuple[Any, ...]", *, enable_uuid_conversion: bool
) -> "tuple[list[Any] | tuple[Any, ...], bool]":
    """Coerce elements inside a 1-D sequence parameter when required by Spanner."""
    needs_element_coercion = False
    for item in value:
        if (
            isinstance(item, (timedelta, bytes))
            or (enable_uuid_conversion and isinstance(item, _UUID_TYPES))
            or (isinstance(item, datetime) and item.tzinfo is None)
        ):
            needs_element_coercion = True
            break
    if not needs_element_coercion:
        if isinstance(value, tuple):
            return list(value), True
        return value, False
    coerced_items: list[Any] = []
    for item in value:
        if isinstance(item, timedelta):
            coerced_items.append(Interval(days=item.days, nanos=(item.seconds * 1_000_000 + item.microseconds) * 1000))
        elif enable_uuid_conversion and isinstance(item, _UUID_TYPES):
            coerced_items.append(str(item))
        elif isinstance(item, bytes):
            coerced_items.append(bytes_to_spanner(item))
        elif isinstance(item, datetime) and item.tzinfo is None:
            coerced_items.append(item.replace(tzinfo=UTC))
        else:
            coerced_items.append(item)
    return coerced_items, True


def _resolve_declared_param_type(
    raw_value: TypedParameter, param_types_mod: "SpannerParamTypesProtocol"
) -> "Any | None":
    """Resolve a TypedParameter's declared Spanner type.

    ``semantic_name`` names a Spanner type such as ``"FLOAT32"``,
    ``"ARRAY<FLOAT32>"``, ``"VECTOR"``, ``"INTERVAL"``, or ``"JSON"``; without
    one, the declared Python ``original_type`` maps to its Spanner type.

    Args:
        raw_value: The typed parameter.
        param_types_mod: The Spanner param_types module.

    Returns:
        The Spanner param type, or None when nothing is declared.
    """
    semantic_name = raw_value.semantic_name
    if semantic_name is not None:
        normalized = semantic_name.strip().upper()
        if normalized == "FLOAT32":
            return param_types_mod.FLOAT32
        if normalized in {"ARRAY<FLOAT32>", "VECTOR"}:
            return param_types_mod.Array(param_types_mod.FLOAT32)
        if normalized == "INTERVAL":
            return param_types_mod.INTERVAL
        if normalized in {"JSON", "JSONB"}:
            return _json_param_type()
        return getattr(param_types_mod, normalized, None)
    resolver = _NULL_PARAM_TYPE_NAMES.get(raw_value.original_type)
    if resolver == "JSON":
        return _json_param_type()
    return getattr(param_types_mod, resolver, None) if resolver is not None else None


def _infer_sequence_param_type(value: Any, param_types: Any, json_type: Any) -> Any | None:
    """Infer Spanner parameter type for sequence values.

    Args:
        value: Sequence value to inspect.
        param_types: The Spanner param_types module.
        json_type: The Spanner JSON param type.

    Returns:
        Spanner Array type, JSON type, or None if sequence is empty or unhandled.
    """
    if should_json_encode_sequence(value):
        return json_type
    if not value:
        return None
    first = None
    for item in value:
        if item is not None:
            first = item
            break
    if first is None:
        return None
    if isinstance(first, bool):
        return param_types.Array(param_types.BOOL)
    if isinstance(first, int):
        return param_types.Array(param_types.INT64)
    if isinstance(first, _STRING_PARAM_TYPES):
        return param_types.Array(param_types.STRING)
    if isinstance(first, float):
        return param_types.Array(param_types.FLOAT64)
    if isinstance(first, Decimal):
        return param_types.Array(param_types.NUMERIC)
    if isinstance(first, bytes):
        return param_types.Array(param_types.BYTES)
    if isinstance(first, datetime):
        return param_types.Array(param_types.TIMESTAMP)
    if isinstance(first, date):
        return param_types.Array(param_types.DATE)
    if isinstance(first, timedelta):
        return param_types.Array(param_types.INTERVAL)
    return None


def _json_param_type() -> Any:
    """Get Spanner JSON param type with fallback to STRING.

    Returns:
        JSON param type or STRING as fallback.
    """
    try:
        return _PARAM_TYPES.JSON
    except AttributeError:
        return _PARAM_TYPES.STRING
