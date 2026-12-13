"""Compiled msgspec Struct conversion, field-plan caching, and tuple hydration codec."""

import datetime as dt
import inspect
import threading
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from decimal import Decimal
from enum import Enum
from pathlib import Path, PurePath
from types import GenericAlias, UnionType
from typing import Annotated, Any, Final, Literal, TypeAlias, Union, cast, final, get_args, get_origin
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec._typing import NODEFAULT
from sqlspec.typing import MsgspecValidationError, UnsetType, convert
from sqlspec.utils.schema import _numpy
from sqlspec.utils.schema._coercers import (
    _convert_to_date,
    _convert_to_datetime,
    _convert_to_time,
    is_sequence_input,
    partial_evict_dict,
)
from sqlspec.utils.schema._numpy import _convert_numpy_to_list, _is_list_type_target
from sqlspec.utils.type_guards import is_msgspec_struct
from sqlspec.utils.uuids import uuid_from_bytes, uuid_from_string

__all__ = (
    "MSGSPEC_CODEC",
    "_DEFAULT_TYPE_DECODERS",
    "_TUPLE_HYDRATE_FALLBACK",
    "MsgspecCodec",
    "_default_msgspec_deserializer",
)

_NONE_TYPE: Final[type[None]] = type(None)
_DATETIME_TYPES: Final[frozenset[type]] = frozenset({dt.datetime, dt.date, dt.time})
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
_MAPPING_TYPE_ARGUMENT_COUNT: Final[int] = 2
_MAX_FIELD_TYPE_DEPTH: Final[int] = 8
_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_NULLABLE_UNION_ARGUMENT_COUNT: Final[int] = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5
_TUPLE_HYDRATE_FALLBACK: Final = object()

_MsgspecFieldPlan: TypeAlias = tuple[
    tuple[tuple[str, str, Any], ...],
    tuple[tuple[str, str, Any], ...],
    frozenset[str],
    frozenset[str],
    bool,
    bool,
    bool,
    Any,
    tuple[Any, ...] | None,
]


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class MsgspecCodec:
    """Compiled msgspec Struct conversion, field-plan caching, and tuple hydration codec."""

    __slots__ = ("_field_cache", "_lock")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._field_cache: dict[type, _MsgspecFieldPlan] = {}

    def reset_cache(self) -> None:
        """Clear cached msgspec field and tuple hydration plans."""
        with self._lock:
            self._field_cache = {}

    def convert(self, data: Any, schema_type: Any, *, normalize_nested: bool = False) -> Any:
        """Convert data to msgspec Struct instances."""
        data_type = type(data)
        is_batch = data_type is list or data_type is tuple or is_sequence_input(data)
        (
            fields,
            nested_fields,
            python_names,
            encoded_names,
            has_renames,
            has_nested_struct,
            needs_dec_hook,
            list_type,
            _tuple_plan,
        ) = self.field_plan(schema_type)
        skipped_normalization = not has_renames and (not normalize_nested or not has_nested_struct)
        if skipped_normalization:
            transformed_data = data
        elif is_batch:
            transformed_data = [
                self._normalize_struct_with_plan(
                    item, fields, nested_fields, python_names, encoded_names, normalize_nested=normalize_nested
                )
                for item in data
            ]
        else:
            transformed_data = self._normalize_struct_with_plan(
                data, fields, nested_fields, python_names, encoded_names, normalize_nested=normalize_nested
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
                obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_default_msgspec_deserializer
            )
        except MsgspecValidationError:
            if skipped_normalization:
                transformed_data = (
                    [
                        self._normalize_struct_with_plan(
                            item, fields, nested_fields, python_names, encoded_names, normalize_nested=normalize_nested
                        )
                        for item in data
                    ]
                    if is_batch
                    else self._normalize_struct_with_plan(
                        data, fields, nested_fields, python_names, encoded_names, normalize_nested=normalize_nested
                    )
                )
                try:
                    return convert(
                        obj=transformed_data,
                        type=target_type,
                        from_attributes=True,
                        dec_hook=_default_msgspec_deserializer,
                    )
                except MsgspecValidationError:
                    ndarray_type = _numpy.NUMPY_CONVERTER.ndarray_type()
                    if ndarray_type is None or not _numpy.NUMPY_CONVERTER.contains_ndarray(
                        transformed_data, ndarray_type
                    ):
                        raise
            else:
                ndarray_type = _numpy.NUMPY_CONVERTER.ndarray_type()
                if ndarray_type is None or not _numpy.NUMPY_CONVERTER.contains_ndarray(transformed_data, ndarray_type):
                    raise
            transformed_data = _numpy._convert_numpy_recursive(transformed_data)
            return convert(
                obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_default_msgspec_deserializer
            )

    def field_plan(self, schema_type: type) -> _MsgspecFieldPlan:
        """Return or compute the cached field, nested-normalization, and tuple-hydration plan."""
        cached = self._field_cache.get(schema_type)
        if cached is not None:
            return cached
        from msgspec import structs

        raw_fields = structs.fields(cast("Any", schema_type))
        fields = tuple((field.name, field.encode_name, field.type) for field in raw_fields)
        has_renames = any(field[0] != field[1] for field in fields)
        nested_fields = tuple(field for field in fields if self.field_type_may_need_nested_normalization(field[2]))
        has_nested_struct = bool(nested_fields)
        needs_dec_hook = any(self._field_type_needs_dec_hook(field[2]) for field in fields)
        tuple_plan = self.build_tuple_plan(schema_type, raw_fields, has_renames, has_nested_struct, NODEFAULT)
        plan: _MsgspecFieldPlan = (
            fields,
            nested_fields,
            frozenset(field[0] for field in fields),
            frozenset(field[1] for field in fields),
            has_renames,
            has_nested_struct,
            needs_dec_hook,
            GenericAlias(list, (schema_type,)),
            tuple_plan,
        )
        with self._lock:
            current = self._field_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[type, _MsgspecFieldPlan] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = plan
            self._field_cache = new_cache
        return plan

    def build_tuple_plan(
        self,
        schema_type: type,
        raw_fields: "tuple[Any, ...]",
        has_renames: bool,
        has_nested_struct: bool,
        nodefault_sentinel: Any,
    ) -> "tuple[Any, ...] | None":
        """Build a direct positional tuple-hydration plan when safe, otherwise return None."""
        if has_renames or has_nested_struct or not raw_fields:
            return None
        if getattr(schema_type, "__post_init__", None) is not None:
            return None
        struct_cfg = getattr(schema_type, "__struct_config__", None)
        if struct_cfg is not None and (
            getattr(struct_cfg, "array_like", False)
            or getattr(struct_cfg, "tag", None) is not None
            or getattr(struct_cfg, "tag_field", None) is not None
        ):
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

    def hydrate_row(self, row: Any, column_names: "list[str]", schema_type: type[Any]) -> Any:
        """Directly hydrate one tuple row into a flat ``msgspec.Struct`` without list wrappers.

        Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not applicable or fails validation.
        """
        if type(row) is not tuple:
            return _TUPLE_HYDRATE_FALLBACK
        _, _, python_names, _, _, _, _, _, tuple_plan = self.field_plan(schema_type)
        if tuple_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        forbid_unknown, field_specs, field_names, allowed_types_seq = tuple_plan
        if forbid_unknown and any(col not in python_names for col in column_names):
            return _TUPLE_HYDRATE_FALLBACK
        if tuple(column_names) == field_names:
            return _hydrate_single_exact_row(row, schema_type, allowed_types_seq)
        return _hydrate_single_mapped_row(row, column_names, schema_type, field_specs)

    def hydrate_rows(self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any]) -> "list[Any] | None":
        """Directly hydrate tuple rows into flat ``msgspec.Struct`` instances without temporary dicts.

        Returns ``None`` only when structural preconditions fail (unsupported plan, forbidden unknown
        columns, missing required column, non-tuple row, or mismatched row length). Individual rows
        failing exact leaf-type checks are converted via :meth:`convert` without discarding earlier rows.
        """
        if not rows:
            return []
        _, _, python_names, _, _, _, _, _, tuple_plan = self.field_plan(schema_type)
        if tuple_plan is None:
            return None
        forbid_unknown, field_specs, field_names, allowed_types_seq = tuple_plan
        if forbid_unknown and any(col not in python_names for col in column_names):
            return None
        if tuple(column_names) == field_names:
            return self._hydrate_exact_rows(rows, column_names, schema_type, allowed_types_seq)
        col_index = {col: idx for idx, col in enumerate(column_names)}
        mapping: list[tuple[bool, int, tuple[type[Any], ...], Any]] = []
        for field_name, allowed_types, has_default, default_value in field_specs:
            idx = col_index.get(field_name)
            if idx is not None:
                mapping.append((True, idx, allowed_types, None))
            elif has_default:
                mapping.append((False, 0, allowed_types, default_value))
            else:
                return None
        expected_len = len(column_names)
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            args = _build_tuple_row_values(row, mapping)
            if args is None:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(*args))
        return result

    def normalize_input(self, data: Any, target_type: Any) -> Any:
        """Normalize Struct field aliases according to the declared target type."""
        target_type = _unwrap_msgspec_target(target_type)
        if target_type is None:
            return data

        if is_msgspec_struct(target_type):
            return self._normalize_struct(data, cast("type", target_type), normalize_nested=True)

        origin = get_origin(target_type)
        args = get_args(target_type)
        if origin is None or not args:
            return data

        if isinstance(origin, type) and issubclass(origin, Mapping):
            if not isinstance(data, Mapping) or len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
                return data
            value_type = args[1]
            return {key: self.normalize_input(value, value_type) for key, value in data.items()}

        if isinstance(origin, type) and issubclass(origin, Sequence):
            if not is_sequence_input(data):
                return data
            if origin is tuple and len(args) > 1 and args[1] is not Ellipsis:
                return [
                    self.normalize_input(value, args[index]) if index < len(args) else value
                    for index, value in enumerate(data)
                ]
            item_type = next(iter(args), Any)
            return [self.normalize_input(value, item_type) for value in data]

        return data

    def field_type_may_need_nested_normalization(self, field_type: Any, *, depth: int = 0) -> bool:
        """Return whether a declared field annotation may require nested Struct normalization."""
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
            return not args or any(self.field_type_may_need_nested_normalization(arg, depth=depth + 1) for arg in args)
        if origin is not None and isinstance(origin, type) and args:
            if issubclass(origin, Mapping):
                if len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
                    return True
                return self.field_type_may_need_nested_normalization(args[1], depth=depth + 1)
            if issubclass(origin, (Sequence, AbstractSet, tuple)):
                filtered = tuple(arg for arg in args if arg is not Ellipsis)
                if not filtered:
                    return True
                return any(self.field_type_may_need_nested_normalization(arg, depth=depth + 1) for arg in filtered)
        return True

    def _normalize_struct(self, data: Any, schema_type: type, *, normalize_nested: bool) -> Any:
        if type(data) is not dict and not isinstance(data, Mapping):
            return data

        fields, nested_fields, python_names, encoded_names, has_renames, has_nested_struct, _needs_dec, _list_t, _ = (
            self.field_plan(schema_type)
        )
        if not has_renames and (not normalize_nested or not has_nested_struct):
            return data
        return self._normalize_struct_with_plan(
            data, fields, nested_fields, python_names, encoded_names, normalize_nested=normalize_nested
        )

    def _normalize_struct_with_plan(
        self,
        data: Any,
        fields: "tuple[tuple[str, str, Any], ...]",
        nested_fields: "tuple[tuple[str, str, Any], ...]",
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

        if normalize_nested and nested_fields:
            for _, encode_name, field_type in nested_fields:
                if encode_name in normalized:
                    normalized[encode_name] = self.normalize_input(normalized[encode_name], field_type)

        return normalized

    def _hydrate_exact_rows(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        field_count = len(allowed_types_seq)
        if field_count == 1:
            return self._hydrate_exact_rows_1(rows, column_names, schema_type, allowed_types_seq[0])
        if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
            return self._hydrate_exact_rows_2(rows, column_names, schema_type, allowed_types_seq)
        if field_count == _THREE_FIELDS:
            return self._hydrate_exact_rows_3(rows, column_names, schema_type, allowed_types_seq)
        if field_count == _FOUR_FIELDS:
            return self._hydrate_exact_rows_4(rows, column_names, schema_type, allowed_types_seq)
        if field_count == _FIVE_FIELDS:
            return self._hydrate_exact_rows_5(rows, column_names, schema_type, allowed_types_seq)
        return self._hydrate_exact_rows_many(rows, column_names, schema_type, allowed_types_seq, field_count)

    def _hydrate_exact_rows_1(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], allowed0: "tuple[type[Any], ...]"
    ) -> "list[Any] | None":
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != 1:
                return None
            v0 = row[0]
            if type(v0) not in allowed0:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(v0))
        return result

    def _hydrate_exact_rows_2(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        allowed0, allowed1 = allowed_types_seq
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _MAPPING_TYPE_ARGUMENT_COUNT:
                return None
            v0, v1 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(v0, v1))
        return result

    def _hydrate_exact_rows_3(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2 = allowed_types_seq
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _THREE_FIELDS:
                return None
            v0, v1, v2 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1 or type(v2) not in allowed2:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(v0, v1, v2))
        return result

    def _hydrate_exact_rows_4(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2, allowed3 = allowed_types_seq
        result: list[Any] = []
        append = result.append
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
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(v0, v1, v2, v3))
        return result

    def _hydrate_exact_rows_5(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2, allowed3, allowed4 = allowed_types_seq
        result: list[Any] = []
        append = result.append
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
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(v0, v1, v2, v3, v4))
        return result

    def _hydrate_exact_rows_many(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
        field_count: int,
    ) -> "list[Any] | None":
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != field_count:
                return None
            exact = True
            for val, allowed in zip(row, allowed_types_seq, strict=False):
                if type(val) not in allowed:
                    exact = False
                    break
            if not exact:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(schema_type(*row))
        return result

    def _field_type_needs_dec_hook(self, field_type: Any, *, depth: int = 0) -> bool:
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
            return not args or any(self._field_type_needs_dec_hook(arg, depth=depth + 1) for arg in args)
        if origin is not None and isinstance(origin, type) and args:
            if issubclass(origin, Mapping):
                return len(args) < _MAPPING_TYPE_ARGUMENT_COUNT or any(
                    self._field_type_needs_dec_hook(arg, depth=depth + 1) for arg in args[:2]
                )
            if issubclass(origin, (Sequence, AbstractSet, tuple)):
                filtered = tuple(arg for arg in args if arg is not Ellipsis)
                return not filtered or any(self._field_type_needs_dec_hook(arg, depth=depth + 1) for arg in filtered)
        return True


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _IsTypePredicate:
    """Callable predicate to check if a type matches a target type."""

    __slots__ = ("_type",)

    def __init__(self, target_type: type) -> None:
        self._type = target_type

    def __call__(self, x: Any) -> bool:
        return x is self._type


@final
@mypyc_attr(allow_interpreted_subclasses=False)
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

    Exact-type shortcuts for ``UUID``, ``datetime``, ``date``, and ``time`` run
    only when ``type_decoders`` is ``None`` or ``_DEFAULT_TYPE_DECODERS`` so custom
    decoders take precedence over built-in defaults.

    Args:
        target_type: Type to convert to.
        value: Value to convert.
        type_decoders: Optional sequence of ``(predicate, decoder)`` pairs.

    Returns:
        Converted value or original value if conversion is not applicable.
    """
    use_default_shortcuts = type_decoders is None or type_decoders is _DEFAULT_TYPE_DECODERS
    if use_default_shortcuts:
        if target_type is UUID:
            return _decode_uuid(target_type, value)
        if target_type is dt.datetime or target_type is dt.date or target_type is dt.time:
            return _decode_isoformat(target_type, value)
    elif type_decoders:
        for predicate, decoder in type_decoders:
            if predicate(target_type):
                return decoder(target_type, value)

    ndarray_type = _numpy.NUMPY_CONVERTER.ndarray_type()
    if (
        ndarray_type is not None
        and isinstance(value, ndarray_type)
        and _numpy.NUMPY_CONVERTER.is_list_type_target(target_type)
    ):
        return value.tolist()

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


def _build_tuple_row_values(
    row: tuple[Any, ...], mapping: "list[tuple[bool, int, tuple[type[Any], ...], Any]]"
) -> "list[Any] | None":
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


def _hydrate_single_exact_row(
    row: tuple[Any, ...], schema_type: type[Any], allowed_types_seq: "tuple[tuple[type[Any], ...], ...]"
) -> Any:
    field_count = len(allowed_types_seq)
    if len(row) != field_count:
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == 1:
        v0 = row[0]
        return schema_type(v0) if type(v0) in allowed_types_seq[0] else _TUPLE_HYDRATE_FALLBACK
    if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
        v0, v1 = row
        if type(v0) in allowed_types_seq[0] and type(v1) in allowed_types_seq[1]:
            return schema_type(v0, v1)
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == _THREE_FIELDS:
        v0, v1, v2 = row
        if type(v0) in allowed_types_seq[0] and type(v1) in allowed_types_seq[1] and type(v2) in allowed_types_seq[2]:
            return schema_type(v0, v1, v2)
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == _FOUR_FIELDS:
        v0, v1, v2, v3 = row
        if (
            type(v0) in allowed_types_seq[0]
            and type(v1) in allowed_types_seq[1]
            and type(v2) in allowed_types_seq[2]
            and type(v3) in allowed_types_seq[3]
        ):
            return schema_type(v0, v1, v2, v3)
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == _FIVE_FIELDS:
        v0, v1, v2, v3, v4 = row
        if (
            type(v0) in allowed_types_seq[0]
            and type(v1) in allowed_types_seq[1]
            and type(v2) in allowed_types_seq[2]
            and type(v3) in allowed_types_seq[3]
            and type(v4) in allowed_types_seq[4]
        ):
            return schema_type(v0, v1, v2, v3, v4)
        return _TUPLE_HYDRATE_FALLBACK
    for val, allowed in zip(row, allowed_types_seq, strict=False):
        if type(val) not in allowed:
            return _TUPLE_HYDRATE_FALLBACK
    return schema_type(*row)


def _hydrate_single_mapped_row(
    row: tuple[Any, ...],
    column_names: "list[str]",
    schema_type: type[Any],
    field_specs: "tuple[tuple[str, tuple[type[Any], ...], bool, Any], ...]",
) -> Any:
    if len(row) != len(column_names):
        return _TUPLE_HYDRATE_FALLBACK
    col_index = {col: idx for idx, col in enumerate(column_names)}
    args: list[Any] = []
    append = args.append
    for field_name, allowed_types, has_default, default_value in field_specs:
        idx = col_index.get(field_name)
        if idx is not None:
            val = row[idx]
            if type(val) not in allowed_types:
                return _TUPLE_HYDRATE_FALLBACK
            append(val)
        elif has_default:
            append(default_value)
        else:
            return _TUPLE_HYDRATE_FALLBACK
    return schema_type(*args)


MSGSPEC_CODEC: Final[MsgspecCodec] = MsgspecCodec()
