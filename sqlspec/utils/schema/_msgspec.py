"""Compiled msgspec Struct conversion, field-plan caching, and tuple hydration codec."""

import datetime as dt
import inspect
import itertools
import sys
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from decimal import Decimal
from enum import Enum
from importlib.machinery import EXTENSION_SUFFIXES
from operator import itemgetter
from pathlib import Path, PurePath
from types import GenericAlias, UnionType
from typing import Annotated, Any, Final, Literal, Union, cast, final, get_args, get_origin
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec._typing import NODEFAULT
from sqlspec.typing import MSGSPEC_INSTALLED, MsgspecValidationError, UnsetType, convert
from sqlspec.utils import module_loader
from sqlspec.utils.schema import _numpy
from sqlspec.utils.schema._coercers import (
    _convert_to_date,
    _convert_to_datetime,
    _convert_to_time,
    is_sequence_input,
    partial_evict_dict,
    resolve_union_leaf_types,
)
from sqlspec.utils.schema._numpy import _convert_numpy_to_list, _is_list_type_target
from sqlspec.utils.type_guards import is_msgspec_struct
from sqlspec.utils.uuids import uuid_from_bytes, uuid_from_string

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "MSGSPEC_CODEC",
    "_DEFAULT_TYPE_DECODERS",
    "_TUPLE_HYDRATE_FALLBACK",
    "MsgspecCodec",
    "_default_msgspec_deserializer",
    "_is_msgspec_target",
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
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5
_KW_BATCH_CONVERT_THRESHOLD: Final[int] = 16
_USE_NATIVE_HYDRATION: bool = (__file__ or "").endswith(tuple(EXTENSION_SUFFIXES))
_CACHE_MISS: Final = object()
_TUPLE_HYDRATE_FALLBACK: Final = object()
_UNSET_SKIP_TYPES: Final[frozenset[type[Any]]] = frozenset({UnsetType})
_UUID_UTILS_CACHE_LOCK: Final = _Lock()
_UUID_UTILS_TYPE_CACHE: "tuple[int, type[Any] | None] | None" = None


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class MsgspecCodec:
    """Compiled msgspec Struct conversion, field-plan caching, and tuple hydration codec."""

    __slots__ = ("_decoder_cache", "_field_cache", "_lock", "_mapped_plan_cache")

    def __init__(self) -> None:
        self._lock = _Lock()
        self._field_cache: dict[Any, _MsgspecPlan] = {}
        self._mapped_plan_cache: dict[tuple[Any, tuple[str, ...]], _MsgspecMappedPlan | None] = {}
        self._decoder_cache: dict[Any, Any] = {}

    def reset_cache(self) -> None:
        """Clear cached msgspec field plans, mapped layout plans, and JSON decoders."""
        global _UUID_UTILS_TYPE_CACHE
        with self._lock:
            self._field_cache = {}
            self._mapped_plan_cache = {}
            self._decoder_cache = {}
        with _UUID_UTILS_CACHE_LOCK:
            _UUID_UTILS_TYPE_CACHE = None

    def decode_json_value(self, value: "str | bytes | bytearray | memoryview", schema_type: Any) -> Any:
        """Decode a JSON string or buffer into a msgspec target.

        Uses a single-pass ``msgspec.json.Decoder`` when ``schema_type`` has no field renames,
        falling back to :meth:`convert` for JSON array payloads. When ``plan.has_renames`` is
        True, parses JSON first and delegates to :meth:`convert` so Python-named, encoded, and
        mixed keys on defaulted or optional fields are never silently dropped.
        """
        plan = self.get_plan(schema_type)
        if plan.has_renames:
            from msgspec.json import decode as json_decode

            parsed = json_decode(value)
            return self.convert(parsed, schema_type)
        decoder = self._get_json_decoder(schema_type)
        try:
            return decoder.decode(value)
        except MsgspecValidationError:
            from msgspec.json import decode as json_decode

            parsed = json_decode(value)
            if is_sequence_input(parsed):
                return self.convert(parsed, schema_type)
            raise

    def convert(self, data: Any, schema_type: Any, *, normalize_nested: bool = False) -> Any:
        """Convert data to msgspec Struct instances."""
        data_type = type(data)
        is_batch = data_type is list or data_type is tuple or is_sequence_input(data)
        plan = self.get_plan(schema_type)
        skipped_normalization = not plan.has_renames and (not normalize_nested or not plan.has_nested_struct)
        if skipped_normalization:
            transformed_data = data
        elif is_batch:
            transformed_data = [
                self._normalize_struct_with_plan(item, plan, normalize_nested=normalize_nested) for item in data
            ]
        else:
            transformed_data = self._normalize_struct_with_plan(data, plan, normalize_nested=normalize_nested)

        target_type = plan.list_type if is_batch else schema_type
        is_single_dict = not is_batch and type(transformed_data) is dict
        is_dict_input = is_single_dict or (is_batch and (not transformed_data or type(transformed_data[0]) is dict))

        if not plan.needs_dec_hook and is_dict_input:
            try:
                return convert(obj=transformed_data, type=target_type)
            except MsgspecValidationError:
                if is_single_dict:
                    ndarray_type = _numpy.NUMPY_CONVERTER.ndarray_type()
                    if ndarray_type is None or not _numpy.NUMPY_CONVERTER.contains_ndarray(
                        transformed_data, ndarray_type
                    ):
                        raise
                    transformed_data = _numpy._convert_numpy_recursive(transformed_data)
                    return convert(
                        obj=transformed_data,
                        type=target_type,
                        from_attributes=True,
                        dec_hook=_default_msgspec_deserializer,
                    )

        try:
            return convert(
                obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_default_msgspec_deserializer
            )
        except MsgspecValidationError:
            if skipped_normalization and not is_single_dict:
                materialized = _materialize_non_dict_mappings(data, is_batch=is_batch)
                if materialized is not None:
                    transformed_data = materialized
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
                        transformed_data = _numpy._convert_numpy_recursive(transformed_data)
                        return convert(
                            obj=transformed_data,
                            type=target_type,
                            from_attributes=True,
                            dec_hook=_default_msgspec_deserializer,
                        )
            ndarray_type = _numpy.NUMPY_CONVERTER.ndarray_type()
            if ndarray_type is None or not _numpy.NUMPY_CONVERTER.contains_ndarray(transformed_data, ndarray_type):
                raise
            transformed_data = _numpy._convert_numpy_recursive(transformed_data)
            return convert(
                obj=transformed_data, type=target_type, from_attributes=True, dec_hook=_default_msgspec_deserializer
            )

    def get_plan(self, schema_type: Any) -> "_MsgspecPlan":
        """Return or compute the cached field, nested-normalization, and tuple-hydration plan."""
        cached = self._field_cache.get(schema_type)
        if cached is not None:
            return cached

        is_annotated = get_origin(schema_type) is Annotated
        unwrapped = schema_type
        while get_origin(unwrapped) is Annotated:
            ann_args = get_args(unwrapped)
            if not ann_args:
                break
            unwrapped = ann_args[0]

        unwrapped_origin = get_origin(unwrapped)
        is_union_target = unwrapped_origin is Union or unwrapped_origin is UnionType
        struct_target: Any = None
        if is_union_target:
            candidate_target = _unwrap_msgspec_target(unwrapped)
            if candidate_target is not None and is_msgspec_struct(candidate_target):
                struct_target = candidate_target
        else:
            struct_target = unwrapped

        if struct_target is None:
            plan = _MsgspecPlan(
                fields=(),
                nested_fields=(),
                python_names=frozenset(),
                encoded_names=frozenset(),
                has_renames=False,
                has_nested_struct=False,
                needs_dec_hook=True,
                list_type=GenericAlias(list, (schema_type,)),
                tuple_plan=None,
            )
        else:
            from msgspec import structs

            raw_fields = structs.fields(cast("Any", struct_target))
            fields_list: list[tuple[str, str, Any]] = []
            nested_fields_list: list[tuple[str, str, Any]] = []
            python_names_set: set[str] = set()
            encoded_names_set: set[str] = set()
            has_renames = False
            needs_dec_hook = is_union_target
            for field in raw_fields:
                field_name = field.name
                encode_name = field.encode_name
                field_type = field.type
                entry = (field_name, encode_name, field_type)
                fields_list.append(entry)
                python_names_set.add(field_name)
                encoded_names_set.add(encode_name)
                if field_name != encode_name:
                    has_renames = True
                if self._field_type_needs_nested_normalization(field_type):
                    nested_fields_list.append(entry)
                if not needs_dec_hook and self._field_type_needs_dec_hook(field_type):
                    needs_dec_hook = True
            python_names = frozenset(python_names_set)
            encoded_names = frozenset(encoded_names_set)
            has_nested_struct = bool(nested_fields_list)
            tuple_plan = (
                None
                if (is_annotated or is_union_target)
                else _build_msgspec_tuple_plan(struct_target, raw_fields, has_nested_struct, python_names, NODEFAULT)
            )
            plan = _MsgspecPlan(
                fields=tuple(fields_list),
                nested_fields=tuple(nested_fields_list),
                python_names=python_names,
                encoded_names=encoded_names,
                has_renames=has_renames,
                has_nested_struct=has_nested_struct,
                needs_dec_hook=needs_dec_hook,
                list_type=GenericAlias(list, (schema_type,)),
                tuple_plan=tuple_plan,
            )

        with self._lock:
            current = self._field_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[Any, _MsgspecPlan] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = plan
            self._field_cache = new_cache
        return plan

    def hydrate_row(self, row: Any, column_names: "list[str]", schema_type: Any) -> Any:
        """Directly hydrate one tuple row into a flat ``msgspec.Struct`` without list wrappers.

        Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not applicable or fails validation.
        """
        if type(row) is not tuple:
            return _TUPLE_HYDRATE_FALLBACK
        plan = self.get_plan(schema_type)
        tuple_plan = plan.tuple_plan
        if tuple_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        col_tuple = tuple(column_names)
        if not tuple_plan.is_kw_only and (
            col_tuple == tuple_plan.encode_names
            or (tuple_plan.can_use_exact_python_names and col_tuple == tuple_plan.field_names)
        ):
            return _hydrate_single_exact_row(row, tuple_plan.constructor, tuple_plan.allowed_types_seq)
        mapped_plan = self._get_mapped_plan(schema_type, col_tuple, plan, tuple_plan)
        if mapped_plan is None or len(row) != mapped_plan.expected_len:
            return _TUPLE_HYDRATE_FALLBACK
        if mapped_plan.is_kw_only:
            kwargs: dict[str, Any] = {}
            for field_name, col_idx, allowed_types in mapped_plan.kw_mapping:
                val = row[col_idx]
                if type(val) not in allowed_types:
                    return _TUPLE_HYDRATE_FALLBACK
                kwargs[field_name] = val
            return tuple_plan.constructor(**kwargs)
        args = _build_tuple_row_values(row, mapped_plan.pos_mapping)
        if args is None:
            return _TUPLE_HYDRATE_FALLBACK
        return tuple_plan.constructor(*args)

    def hydrate_rows(self, rows: "list[Any]", column_names: "list[str]", schema_type: Any) -> "list[Any] | None":
        """Directly hydrate tuple rows into flat ``msgspec.Struct`` instances without temporary dicts.

        Returns ``None`` only when structural preconditions fail (unsupported plan, forbidden unknown
        columns, missing required column, non-tuple row, or mismatched row length). Individual rows
        failing exact leaf-type checks are converted via :meth:`convert` without discarding earlier rows.
        """
        if not rows:
            return []
        plan = self.get_plan(schema_type)
        tuple_plan = plan.tuple_plan
        if tuple_plan is None:
            return None
        col_tuple = tuple(column_names)
        if not tuple_plan.is_kw_only and (
            col_tuple == tuple_plan.encode_names
            or (tuple_plan.can_use_exact_python_names and col_tuple == tuple_plan.field_names)
        ):
            return self._hydrate_exact_rows(
                rows, column_names, schema_type, tuple_plan.constructor, tuple_plan.allowed_types_seq
            )
        mapped_plan = self._get_mapped_plan(schema_type, col_tuple, plan, tuple_plan)
        if mapped_plan is None:
            return None
        expected_len = mapped_plan.expected_len
        constructor = tuple_plan.constructor
        if mapped_plan.is_kw_only:
            return self._hydrate_kw_rows(rows, column_names, schema_type, plan, constructor, mapped_plan)
        result: list[Any] = []
        append = result.append
        pos_mapping = mapped_plan.pos_mapping
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            args = _build_tuple_row_values(row, pos_mapping)
            if args is None:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(constructor(*args))
        return result

    def normalize_input(self, data: Any, target_type: Any) -> Any:
        """Normalize Struct field aliases according to the declared target type."""
        target_type = _unwrap_msgspec_target(target_type)
        if target_type is None:
            return data

        if is_msgspec_struct(target_type):
            return self._normalize_struct(data, target_type, normalize_nested=True)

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

    def _get_json_decoder(self, schema_type: Any) -> Any:
        cached = self._decoder_cache.get(schema_type)
        if cached is not None:
            return cached
        from msgspec.json import Decoder

        decoder = Decoder(schema_type, dec_hook=_default_msgspec_deserializer)
        with self._lock:
            current = self._decoder_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[Any, Any] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = decoder
            self._decoder_cache = new_cache
        return decoder

    def _get_mapped_plan(
        self, schema_type: Any, col_tuple: "tuple[str, ...]", plan: "_MsgspecPlan", tuple_plan: "_MsgspecTuplePlan"
    ) -> "_MsgspecMappedPlan | None":
        cache_key = (schema_type, col_tuple)
        cached = self._mapped_plan_cache.get(cache_key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("_MsgspecMappedPlan | None", cached)
        mapped_plan = _resolve_msgspec_mapped_plan(col_tuple, plan, tuple_plan)
        with self._lock:
            current = self._mapped_plan_cache
            existing = current.get(cache_key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_MsgspecMappedPlan | None", existing)
            new_cache: dict[tuple[Any, tuple[str, ...]], _MsgspecMappedPlan | None] = partial_evict_dict(
                current, _SCHEMA_CACHE_MAX_SIZE
            )
            new_cache[cache_key] = mapped_plan
            self._mapped_plan_cache = new_cache
        return mapped_plan

    def _field_type_needs_nested_normalization(self, field_type: Any, *, depth: int = 0) -> bool:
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
            if not args:
                return True
            needs_norm = False
            for arg in args:
                if self._field_type_needs_nested_normalization(arg, depth=depth + 1):
                    needs_norm = True
                    break
            return needs_norm
        if origin is not None and isinstance(origin, type) and args:
            if issubclass(origin, Mapping):
                if len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
                    return True
                return self._field_type_needs_nested_normalization(args[1], depth=depth + 1)
            if issubclass(origin, (Sequence, AbstractSet, tuple)):
                has_non_ellipsis = False
                needs_norm = False
                for arg in args:
                    if arg is Ellipsis:
                        continue
                    has_non_ellipsis = True
                    if self._field_type_needs_nested_normalization(arg, depth=depth + 1):
                        needs_norm = True
                        break
                return (not has_non_ellipsis) or needs_norm
        return True

    def _normalize_struct(self, data: Any, schema_type: Any, *, normalize_nested: bool) -> Any:
        if type(data) is not dict and not isinstance(data, Mapping):
            return data

        plan = self.get_plan(schema_type)
        if not plan.has_renames and (not normalize_nested or not plan.has_nested_struct):
            return data
        return self._normalize_struct_with_plan(data, plan, normalize_nested=normalize_nested)

    def _normalize_struct_with_plan(self, data: Any, plan: "_MsgspecPlan", *, normalize_nested: bool) -> Any:
        if type(data) is not dict and not isinstance(data, Mapping):
            return data

        python_names = plan.python_names
        encoded_names = plan.encoded_names
        normalized = {key: value for key, value in data.items() if key not in python_names and key not in encoded_names}

        for name, encode_name, _ in plan.fields:
            if encode_name in data:
                normalized[encode_name] = data[encode_name]
            elif name in data:
                normalized[encode_name] = data[name]

        if normalize_nested and plan.nested_fields:
            for _, encode_name, field_type in plan.nested_fields:
                if encode_name in normalized:
                    normalized[encode_name] = self.normalize_input(normalized[encode_name], field_type)

        return normalized

    def _hydrate_exact_rows(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> "list[Any] | None":
        field_count = len(allowed_types_seq)
        if field_count == 1:
            return self._hydrate_exact_rows_1(rows, column_names, schema_type, constructor, allowed_types_seq[0])
        if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
            return self._hydrate_exact_rows_2(rows, column_names, schema_type, constructor, allowed_types_seq)
        if field_count == _THREE_FIELDS:
            return self._hydrate_exact_rows_3(rows, column_names, schema_type, constructor, allowed_types_seq)
        if field_count == _FOUR_FIELDS:
            return self._hydrate_exact_rows_4(rows, column_names, schema_type, constructor, allowed_types_seq)
        if field_count == _FIVE_FIELDS:
            return self._hydrate_exact_rows_5(rows, column_names, schema_type, constructor, allowed_types_seq)
        return self._hydrate_exact_rows_many(
            rows, column_names, schema_type, constructor, allowed_types_seq, field_count
        )

    def _hydrate_exact_rows_1(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        allowed0: "tuple[type[Any], ...]",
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
            append(constructor(v0))
        return result

    def _hydrate_exact_rows_2(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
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
            append(constructor(v0, v1))
        return result

    def _hydrate_exact_rows_3(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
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
            append(constructor(v0, v1, v2))
        return result

    def _hydrate_exact_rows_4(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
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
            append(constructor(v0, v1, v2, v3))
        return result

    def _hydrate_exact_rows_5(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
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
            append(constructor(v0, v1, v2, v3, v4))
        return result

    def _hydrate_exact_rows_many(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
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
            append(constructor(*row))
        return result

    def _hydrate_kw_rows(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        plan: "_MsgspecPlan",
        constructor: "type[Any]",
        mapped_plan: "_MsgspecMappedPlan",
    ) -> "list[Any] | None":
        """Hydrate tuple rows into a ``kw_only`` Struct without per-row helper calls.

        Compiled builds and small batches reuse one local keyword dict across
        rows with unrolled loops for 1 to 5 mapped fields. Interpreted batches
        of at least ``_KW_BATCH_CONVERT_THRESHOLD`` rows delegate to a single
        ``msgspec.convert`` call when no custom ``dec_hook`` is required,
        falling back to the per-row loop on ``MsgspecValidationError``.
        """
        if not _USE_NATIVE_HYDRATION and len(rows) >= _KW_BATCH_CONVERT_THRESHOLD and not plan.needs_dec_hook:
            dicts = self._build_kw_batch_dicts(rows, mapped_plan)
            if dicts is None:
                return None
            try:
                return cast("list[Any]", convert(dicts, plan.list_type))
            except MsgspecValidationError:
                pass
        kw_mapping = mapped_plan.kw_mapping
        expected_len = mapped_plan.expected_len
        field_count = len(kw_mapping)
        if field_count == _FIVE_FIELDS:
            return self._hydrate_kw_rows_5(rows, column_names, schema_type, constructor, expected_len, kw_mapping)
        if field_count == _FOUR_FIELDS:
            return self._hydrate_kw_rows_4(rows, column_names, schema_type, constructor, expected_len, kw_mapping)
        if field_count == _THREE_FIELDS:
            return self._hydrate_kw_rows_3(rows, column_names, schema_type, constructor, expected_len, kw_mapping)
        if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
            return self._hydrate_kw_rows_2(rows, column_names, schema_type, constructor, expected_len, kw_mapping)
        if field_count == 1:
            return self._hydrate_kw_rows_1(rows, column_names, schema_type, constructor, expected_len, kw_mapping[0])
        return self._hydrate_kw_rows_many(rows, column_names, schema_type, constructor, expected_len, kw_mapping)

    @staticmethod
    def _build_kw_batch_dicts(rows: "list[Any]", mapped_plan: "_MsgspecMappedPlan") -> "list[dict[str, Any]] | None":
        """Build encoded-key dicts for batch ``msgspec.convert``, returning ``None`` on malformed rows."""
        expected_len = mapped_plan.expected_len
        encode_names = mapped_plan.kw_encode_names
        indices = mapped_plan.kw_indices
        field_count = len(encode_names)
        if field_count == _FIVE_FIELDS:
            k0, k1, k2, k3, k4 = encode_names
            i0, i1, i2, i3, i4 = indices
            dicts = [
                {k0: row[i0], k1: row[i1], k2: row[i2], k3: row[i3], k4: row[i4]}
                for row in rows
                if type(row) is tuple and len(row) == expected_len
            ]
        elif field_count == _FOUR_FIELDS:
            k0, k1, k2, k3 = encode_names
            i0, i1, i2, i3 = indices
            dicts = [
                {k0: row[i0], k1: row[i1], k2: row[i2], k3: row[i3]}
                for row in rows
                if type(row) is tuple and len(row) == expected_len
            ]
        elif field_count == _THREE_FIELDS:
            k0, k1, k2 = encode_names
            i0, i1, i2 = indices
            dicts = [
                {k0: row[i0], k1: row[i1], k2: row[i2]}
                for row in rows
                if type(row) is tuple and len(row) == expected_len
            ]
        elif field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
            k0, k1 = encode_names
            i0, i1 = indices
            dicts = [{k0: row[i0], k1: row[i1]} for row in rows if type(row) is tuple and len(row) == expected_len]
        elif field_count == 1:
            k0 = encode_names[0]
            i0 = indices[0]
            dicts = [{k0: row[i0]} for row in rows if type(row) is tuple and len(row) == expected_len]
        elif field_count == 0:
            dicts = [{} for row in rows if type(row) is tuple and len(row) == expected_len]
        elif mapped_plan.kw_exact_order:
            dicts = [
                dict(zip(encode_names, row, strict=False))
                for row in rows
                if type(row) is tuple and len(row) == expected_len
            ]
        else:
            getter = itemgetter(*indices)
            dicts = [
                dict(zip(encode_names, getter(row), strict=False))
                for row in rows
                if type(row) is tuple and len(row) == expected_len
            ]
        return dicts if len(dicts) == len(rows) else None

    def _hydrate_kw_rows_1(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        spec0: "tuple[str, int, tuple[type[Any], ...]]",
    ) -> "list[Any] | None":
        k0, i0, a0 = spec0
        kwargs: dict[str, Any] = {k0: None}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            v0 = row[i0]
            if type(v0) not in a0:
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            kwargs[k0] = v0
            result.append(constructor(**kwargs))
        return result

    def _hydrate_kw_rows_2(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
    ) -> "list[Any] | None":
        (k0, i0, a0), (k1, i1, a1) = kw_mapping
        kwargs: dict[str, Any] = {k0: None, k1: None}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            v0 = row[i0]
            v1 = row[i1]
            if type(v0) not in a0 or type(v1) not in a1:
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            kwargs[k0] = v0
            kwargs[k1] = v1
            result.append(constructor(**kwargs))
        return result

    def _hydrate_kw_rows_3(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
    ) -> "list[Any] | None":
        (k0, i0, a0), (k1, i1, a1), (k2, i2, a2) = kw_mapping
        kwargs: dict[str, Any] = {k0: None, k1: None, k2: None}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            v0 = row[i0]
            v1 = row[i1]
            v2 = row[i2]
            if type(v0) not in a0 or type(v1) not in a1 or type(v2) not in a2:
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            kwargs[k0] = v0
            kwargs[k1] = v1
            kwargs[k2] = v2
            result.append(constructor(**kwargs))
        return result

    def _hydrate_kw_rows_4(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
    ) -> "list[Any] | None":
        (k0, i0, a0), (k1, i1, a1), (k2, i2, a2), (k3, i3, a3) = kw_mapping
        kwargs: dict[str, Any] = {k0: None, k1: None, k2: None, k3: None}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            v0 = row[i0]
            v1 = row[i1]
            v2 = row[i2]
            v3 = row[i3]
            if type(v0) not in a0 or type(v1) not in a1 or type(v2) not in a2 or type(v3) not in a3:
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            kwargs[k0] = v0
            kwargs[k1] = v1
            kwargs[k2] = v2
            kwargs[k3] = v3
            result.append(constructor(**kwargs))
        return result

    def _hydrate_kw_rows_5(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
    ) -> "list[Any] | None":
        (k0, i0, a0), (k1, i1, a1), (k2, i2, a2), (k3, i3, a3), (k4, i4, a4) = kw_mapping
        kwargs: dict[str, Any] = {k0: None, k1: None, k2: None, k3: None, k4: None}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            v0 = row[i0]
            v1 = row[i1]
            v2 = row[i2]
            v3 = row[i3]
            v4 = row[i4]
            if (
                type(v0) not in a0
                or type(v1) not in a1
                or type(v2) not in a2
                or type(v3) not in a3
                or type(v4) not in a4
            ):
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            kwargs[k0] = v0
            kwargs[k1] = v1
            kwargs[k2] = v2
            kwargs[k3] = v3
            kwargs[k4] = v4
            result.append(constructor(**kwargs))
        return result

    def _hydrate_kw_rows_many(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: Any,
        constructor: "type[Any]",
        expected_len: int,
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
    ) -> "list[Any] | None":
        kwargs: dict[str, Any] = {field_name: None for field_name, _, _ in kw_mapping}
        result: list[Any] = []
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            exact = True
            for field_name, col_idx, allowed_types in kw_mapping:
                val = row[col_idx]
                if type(val) not in allowed_types:
                    exact = False
                    break
                kwargs[field_name] = val
            if not exact:
                result.append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            result.append(constructor(**kwargs))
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
            if not args:
                return True
            needs_hook = False
            for arg in args:
                if self._field_type_needs_dec_hook(arg, depth=depth + 1):
                    needs_hook = True
                    break
            return needs_hook
        if origin is not None and isinstance(origin, type) and args:
            if issubclass(origin, Mapping):
                if len(args) < _MAPPING_TYPE_ARGUMENT_COUNT:
                    return True
                return self._field_type_needs_dec_hook(args[0], depth=depth + 1) or self._field_type_needs_dec_hook(
                    args[1], depth=depth + 1
                )
            if issubclass(origin, (Sequence, AbstractSet, tuple)):
                has_non_ellipsis = False
                needs_hook = False
                for arg in args:
                    if arg is Ellipsis:
                        continue
                    has_non_ellipsis = True
                    if self._field_type_needs_dec_hook(arg, depth=depth + 1):
                        needs_hook = True
                        break
                return (not has_non_ellipsis) or needs_hook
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

    uuid_utils_type = _resolve_uuid_utils_type()
    if uuid_utils_type is not None and (
        target_type is uuid_utils_type or (isinstance(target_type, type) and issubclass(target_type, uuid_utils_type))
    ):
        return _decode_uuid(target_type, value)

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


def _resolve_tuple_field_types(field_type: Any) -> "tuple[type[Any], ...] | None":
    return resolve_union_leaf_types(
        field_type, _TUPLE_HYDRATION_LEAF_TYPES, skip_types=_UNSET_SKIP_TYPES, max_depth=_MAX_FIELD_TYPE_DEPTH
    )


def _unwrap_msgspec_target(target_type: Any) -> Any:
    while get_origin(target_type) is Annotated:
        args = get_args(target_type)
        if not args:
            return None
        target_type = args[0]

    origin = get_origin(target_type)
    if origin is Union or origin is UnionType:
        remaining: list[Any] = []
        for arg in get_args(target_type):
            candidate = arg
            while get_origin(candidate) is Annotated:
                ann_args = get_args(candidate)
                if not ann_args:
                    break
                candidate = ann_args[0]
            if candidate is _NONE_TYPE or candidate is UnsetType:
                continue
            remaining.append(candidate)
        if len(remaining) == 1:
            return _unwrap_msgspec_target(remaining[0])
        return None
    return target_type


def _build_tuple_row_values(
    row: tuple[Any, ...], mapping: "tuple[tuple[bool, int, tuple[type[Any], ...], Any], ...]"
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
    row: tuple[Any, ...], constructor: "type[Any]", allowed_types_seq: "tuple[tuple[type[Any], ...], ...]"
) -> Any:
    field_count = len(allowed_types_seq)
    if len(row) != field_count:
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == 1:
        v0 = row[0]
        return constructor(v0) if type(v0) in allowed_types_seq[0] else _TUPLE_HYDRATE_FALLBACK
    if field_count == _MAPPING_TYPE_ARGUMENT_COUNT:
        v0, v1 = row
        if type(v0) in allowed_types_seq[0] and type(v1) in allowed_types_seq[1]:
            return constructor(v0, v1)
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == _THREE_FIELDS:
        v0, v1, v2 = row
        if type(v0) in allowed_types_seq[0] and type(v1) in allowed_types_seq[1] and type(v2) in allowed_types_seq[2]:
            return constructor(v0, v1, v2)
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == _FOUR_FIELDS:
        v0, v1, v2, v3 = row
        if (
            type(v0) in allowed_types_seq[0]
            and type(v1) in allowed_types_seq[1]
            and type(v2) in allowed_types_seq[2]
            and type(v3) in allowed_types_seq[3]
        ):
            return constructor(v0, v1, v2, v3)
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
            return constructor(v0, v1, v2, v3, v4)
        return _TUPLE_HYDRATE_FALLBACK
    for val, allowed in zip(row, allowed_types_seq, strict=False):
        if type(val) not in allowed:
            return _TUPLE_HYDRATE_FALLBACK
    return constructor(*row)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _MsgspecTuplePlan:
    """Compiled tuple-hydration metadata for a flat msgspec Struct."""

    __slots__ = (
        "allowed_types_seq",
        "can_use_exact_python_names",
        "constructor",
        "encode_names",
        "field_names",
        "field_specs",
        "forbid_unknown",
        "is_kw_only",
    )

    def __init__(
        self,
        constructor: "type[Any]",
        forbid_unknown: bool,
        is_kw_only: bool,
        can_use_exact_python_names: bool,
        field_specs: "tuple[tuple[str, str, tuple[type[Any], ...], bool, Any, bool], ...]",
        field_names: "tuple[str, ...]",
        encode_names: "tuple[str, ...]",
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
    ) -> None:
        self.constructor = constructor
        self.forbid_unknown = forbid_unknown
        self.is_kw_only = is_kw_only
        self.can_use_exact_python_names = can_use_exact_python_names
        self.field_specs = field_specs
        self.field_names = field_names
        self.encode_names = encode_names
        self.allowed_types_seq = allowed_types_seq


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _MsgspecMappedPlan:
    """Cached column-to-field layout plan for mapped or kw_only msgspec tuple hydration."""

    __slots__ = (
        "expected_len",
        "is_kw_only",
        "kw_encode_names",
        "kw_exact_order",
        "kw_indices",
        "kw_mapping",
        "pos_mapping",
    )

    def __init__(
        self,
        expected_len: int,
        is_kw_only: bool,
        pos_mapping: "tuple[tuple[bool, int, tuple[type[Any], ...], Any], ...]",
        kw_mapping: "tuple[tuple[str, int, tuple[type[Any], ...]], ...]",
        kw_encode_names: "tuple[str, ...]" = (),
        kw_indices: "tuple[int, ...]" = (),
        kw_exact_order: bool = False,
    ) -> None:
        self.expected_len = expected_len
        self.is_kw_only = is_kw_only
        self.pos_mapping = pos_mapping
        self.kw_mapping = kw_mapping
        self.kw_encode_names = kw_encode_names
        self.kw_indices = kw_indices
        self.kw_exact_order = kw_exact_order


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _MsgspecPlan:
    """Cached field, alias-normalization, and tuple-hydration plan for a msgspec target."""

    __slots__ = (
        "encoded_names",
        "fields",
        "has_nested_struct",
        "has_renames",
        "list_type",
        "needs_dec_hook",
        "nested_fields",
        "python_names",
        "tuple_plan",
    )

    def __init__(
        self,
        fields: "tuple[tuple[str, str, Any], ...]",
        nested_fields: "tuple[tuple[str, str, Any], ...]",
        python_names: "frozenset[str]",
        encoded_names: "frozenset[str]",
        has_renames: bool,
        has_nested_struct: bool,
        needs_dec_hook: bool,
        list_type: Any,
        tuple_plan: "_MsgspecTuplePlan | None",
    ) -> None:
        self.fields = fields
        self.nested_fields = nested_fields
        self.python_names = python_names
        self.encoded_names = encoded_names
        self.has_renames = has_renames
        self.has_nested_struct = has_nested_struct
        self.needs_dec_hook = needs_dec_hook
        self.list_type = list_type
        self.tuple_plan = tuple_plan


def _is_msgspec_target(target_type: Any, *, depth: int = 0) -> bool:
    """Return whether ``target_type`` is a msgspec Struct, generic Struct, Annotated Struct, or Struct union."""
    if not MSGSPEC_INSTALLED or depth > _MAX_FIELD_TYPE_DEPTH:
        return False
    if is_msgspec_struct(target_type):
        return True
    origin = get_origin(target_type)
    if origin is Annotated:
        args = get_args(target_type)
        return bool(args) and _is_msgspec_target(args[0], depth=depth + 1)
    if origin is Union or origin is UnionType:
        args = get_args(target_type)
        if not args:
            return False
        has_struct = False
        for arg in args:
            if arg is _NONE_TYPE:
                continue
            if not _is_msgspec_target(arg, depth=depth + 1):
                return False
            has_struct = True
        return has_struct
    return False


def _build_msgspec_tuple_plan(
    schema_type: Any,
    raw_fields: "tuple[Any, ...]",
    has_nested_struct: bool,
    python_names: "frozenset[str]",
    nodefault_sentinel: Any,
) -> "_MsgspecTuplePlan | None":
    """Build a direct tuple-hydration plan when safe, otherwise return None."""
    if has_nested_struct or not raw_fields:
        return None
    origin = get_origin(schema_type) or schema_type
    if not isinstance(origin, type):
        return None
    if getattr(origin, "__post_init__", None) is not None:
        return None
    struct_cfg = getattr(origin, "__struct_config__", None)
    if struct_cfg is not None and (
        getattr(struct_cfg, "array_like", False)
        or getattr(struct_cfg, "tag", None) is not None
        or getattr(struct_cfg, "tag_field", None) is not None
    ):
        return None
    try:
        sig = inspect.signature(origin)
    except (ValueError, TypeError):
        return None
    params = list(sig.parameters.values())
    if len(params) != len(raw_fields):
        return None

    has_kw_only = False
    has_pos_only = False
    for param in params:
        kind = param.kind
        if kind is inspect.Parameter.KEYWORD_ONLY:
            has_kw_only = True
        elif kind is inspect.Parameter.POSITIONAL_ONLY:
            has_pos_only = True
        elif kind is not inspect.Parameter.POSITIONAL_OR_KEYWORD:
            return None
    if has_kw_only and has_pos_only:
        return None

    field_specs: list[tuple[str, str, tuple[type[Any], ...], bool, Any, bool]] = []
    field_names_list: list[str] = []
    encode_names_list: list[str] = []
    allowed_types_list: list[tuple[type[Any], ...]] = []
    can_use_exact_python_names = True

    for field, param in zip(raw_fields, params, strict=True):
        if param.name != field.name:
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
        if field.encode_name != field.name and field.encode_name in python_names:
            can_use_exact_python_names = False
        field_specs.append((field.name, field.encode_name, allowed_types, has_default, default_value, field.required))
        field_names_list.append(field.name)
        encode_names_list.append(field.encode_name)
        allowed_types_list.append(allowed_types)

    forbid_unknown = bool(struct_cfg is not None and getattr(struct_cfg, "forbid_unknown_fields", False))
    return _MsgspecTuplePlan(
        constructor=origin,
        forbid_unknown=forbid_unknown,
        is_kw_only=has_kw_only,
        can_use_exact_python_names=can_use_exact_python_names,
        field_specs=tuple(field_specs),
        field_names=tuple(field_names_list),
        encode_names=tuple(encode_names_list),
        allowed_types_seq=tuple(allowed_types_list),
    )


def _resolve_msgspec_mapped_plan(
    col_tuple: "tuple[str, ...]", plan: "_MsgspecPlan", tuple_plan: "_MsgspecTuplePlan"
) -> "_MsgspecMappedPlan | None":
    if tuple_plan.forbid_unknown:
        for col in col_tuple:
            if col not in plan.python_names and col not in plan.encoded_names:
                return None
    col_index = {col: idx for idx, col in enumerate(col_tuple)}
    if tuple_plan.is_kw_only:
        kw_mapping: list[tuple[str, int, tuple[type[Any], ...]]] = []
        kw_encode_names: list[str] = []
        kw_indices: list[int] = []
        for field_name, encode_name, allowed_types, _has_default, _default_value, required in tuple_plan.field_specs:
            idx = col_index.get(encode_name)
            if idx is None and encode_name != field_name:
                idx = col_index.get(field_name)
            if idx is not None:
                kw_mapping.append((field_name, idx, allowed_types))
                kw_encode_names.append(encode_name)
                kw_indices.append(idx)
            elif required:
                return None
        expected_len = len(col_tuple)
        indices_tuple = tuple(kw_indices)
        return _MsgspecMappedPlan(
            expected_len=expected_len,
            is_kw_only=True,
            pos_mapping=(),
            kw_mapping=tuple(kw_mapping),
            kw_encode_names=tuple(kw_encode_names),
            kw_indices=indices_tuple,
            kw_exact_order=indices_tuple == tuple(range(expected_len)),
        )
    pos_mapping: list[tuple[bool, int, tuple[type[Any], ...], Any]] = []
    for field_name, encode_name, allowed_types, has_default, default_value, _required in tuple_plan.field_specs:
        idx = col_index.get(encode_name)
        if idx is None and encode_name != field_name:
            idx = col_index.get(field_name)
        if idx is not None:
            pos_mapping.append((True, idx, allowed_types, None))
        elif has_default:
            pos_mapping.append((False, 0, allowed_types, default_value))
        else:
            return None
    return _MsgspecMappedPlan(
        expected_len=len(col_tuple), is_kw_only=False, pos_mapping=tuple(pos_mapping), kw_mapping=()
    )


def _materialize_non_dict_mappings(data: Any, *, is_batch: bool) -> Any:
    """Convert non-dict Mapping inputs to plain dicts, returning None when no copy is needed."""
    if is_batch:
        converted: list[Any] | None = None
        for index, item in enumerate(data):
            if type(item) is not dict and isinstance(item, Mapping):
                if converted is None:
                    data_type = type(data)
                    converted = (
                        list(data[:index])
                        if (data_type is list or data_type is tuple)
                        else list(itertools.islice(data, index))
                    )
                converted.append(dict(item))
            elif converted is not None:
                converted.append(item)
        return converted
    if type(data) is not dict and isinstance(data, Mapping):
        return dict(data)
    return None


def _resolve_uuid_utils_type() -> "type[Any] | None":
    """Return ``uuid_utils.UUID`` lazily, respecting dependency cache invalidation."""
    global _UUID_UTILS_TYPE_CACHE
    generation = module_loader._dependency_cache_generation
    cached = _UUID_UTILS_TYPE_CACHE
    if cached is not None and cached[0] == generation:
        return cached[1]
    uuid_utils_mod = sys.modules.get("uuid_utils")
    uuid_cls = getattr(uuid_utils_mod, "UUID", None) if uuid_utils_mod is not None else None
    resolved = uuid_cls if isinstance(uuid_cls, type) else None
    with _UUID_UTILS_CACHE_LOCK:
        current = _UUID_UTILS_TYPE_CACHE
        if current is not None and current[0] == generation:
            return current[1]
        if module_loader._dependency_cache_generation == generation:
            _UUID_UTILS_TYPE_CACHE = (generation, resolved)
    return resolved


MSGSPEC_CODEC: Final[MsgspecCodec] = MsgspecCodec()
