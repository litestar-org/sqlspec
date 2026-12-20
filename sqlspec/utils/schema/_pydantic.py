"""Compiled Pydantic v2 validation, plan caching, and tuple hydration codec."""

import datetime as dt
import sys
from collections.abc import Mapping, Sequence
from decimal import Decimal
from enum import Enum
from pathlib import Path, PurePath
from types import GenericAlias, UnionType
from typing import Annotated, Any, Final, Literal, Union, cast, final, get_args, get_origin
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec import _typing
from sqlspec import typing as sqlspec_typing
from sqlspec.utils.schema._coercers import _ensure_json_parsed, is_sequence_input, partial_evict_dict
from sqlspec.utils.schema._msgspec import _TUPLE_HYDRATE_FALLBACK
from sqlspec.utils.serializers._json import from_json

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("PYDANTIC_CODEC", "PydanticCodec")

_NONE_TYPE: Final[type[None]] = type(None)
_PYDANTIC_FLAT_LEAF_TYPES: Final[frozenset[type[Any]]] = frozenset({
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
_PYDANTIC_TUPLE_LEAF_TYPES: Final[frozenset[type[Any]]] = frozenset({
    int,
    str,
    float,
    bool,
    bytes,
    Decimal,
    UUID,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    _NONE_TYPE,
})
_MAX_FIELD_TYPE_DEPTH: Final[int] = 8
_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_TWO_FIELDS: Final[int] = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5
_CACHE_MISS: Final = object()
_JSON_VALIDATE_FALLBACK: Final = object()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PydanticCodec:
    """Compiled Pydantic v2 validation, plan caching, and tuple hydration codec.

    Caches per-model validation plans in separate fail-fast and standard
    dictionaries keyed directly by ``schema_type`` under a copy-on-write lock,
    alongside bounded mapped-column layout plans. Incomplete models backed by
    ``MockValSer`` (for example ``defer_build=True`` models prior to rebuild)
    bypass the cache and fall back to ``get_type_adapter`` until complete.
    """

    __slots__ = ("_lock", "_mapped_plan_cache", "_plan_cache_fail_fast", "_plan_cache_standard")

    def __init__(self) -> None:
        self._lock = _Lock()
        self._plan_cache_fail_fast: dict[type[Any], _PydanticPlan] = {}
        self._plan_cache_standard: dict[type[Any], _PydanticPlan] = {}
        self._mapped_plan_cache: dict[tuple[type[Any], tuple[str, ...]], _PydanticMappedPlan | None] = {}

    def reset_cache(self) -> None:
        """Clear all cached Pydantic validation, tuple, and mapped-column plans."""
        with self._lock:
            self._plan_cache_fail_fast = {}
            self._plan_cache_standard = {}
            self._mapped_plan_cache = {}

    def get_plan(self, schema_type: type[Any]) -> "_PydanticPlan | None":
        """Return or compute a cached validation plan for a complete Pydantic v2 model.

        Reads ``sqlspec.typing.PYDANTIC_USE_FAILFAST`` dynamically so runtime
        toggling is always honored without allocating tuple cache keys. Returns
        ``None`` without caching when the model is incomplete or backed by
        ``MockValSer``.

        Args:
            schema_type: Target Pydantic v2 model class.

        Returns:
            Cached ``_PydanticPlan`` for complete models, or ``None`` if incomplete.
        """
        fail_fast = bool(sqlspec_typing.PYDANTIC_USE_FAILFAST)
        cache = self._plan_cache_fail_fast if fail_fast else self._plan_cache_standard
        cached = cache.get(schema_type)
        if cached is not None:
            return cached
        plan = _build_pydantic_plan(schema_type, fail_fast=fail_fast)
        if plan is None:
            return None
        with self._lock:
            current = self._plan_cache_fail_fast if fail_fast else self._plan_cache_standard
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[type[Any], _PydanticPlan] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = plan
            if fail_fast:
                self._plan_cache_fail_fast = new_cache
            else:
                self._plan_cache_standard = new_cache
        return plan

    def convert(self, data: Any, schema_type: type[Any]) -> Any:
        """Convert a single item or sequence into Pydantic v2 model instances.

        Skips ``from_attributes=True`` only when the model is flat and the input
        is an exact ``dict`` or a homogeneous ``list`` of exact ``dict`` instances.

        Args:
            data: Input mapping, object, or sequence of items.
            schema_type: Target Pydantic v2 model class.

        Returns:
            Validated Pydantic model instance or list of model instances.
        """
        data_type = type(data)
        is_batch = data_type is list or data_type is tuple or is_sequence_input(data)
        plan = self.get_plan(schema_type)
        if plan is None:
            return _convert_incomplete(data, schema_type, is_batch=is_batch)
        if is_batch:
            if plan.is_flat and data_type is list and _all_exact_dicts(data):
                return plan.list_validator.validate_python(data)
            return plan.list_validator.validate_python(data, from_attributes=True)
        if plan.is_flat and data_type is dict:
            return plan.validator.validate_python(data)
        return plan.validator.validate_python(data, from_attributes=True)

    def validate_json_value(self, value: str | bytes, schema_type: type[Any]) -> Any:
        """Validate a JSON string or bytes payload directly via ``validate_json``.

        Falls back to parsed JSON conversion through :meth:`convert` if
        ``validate_json`` raises an exception.

        Args:
            value: Raw JSON string or bytes payload.
            schema_type: Target Pydantic v2 model class.

        Returns:
            Validated Pydantic model instance or collection.
        """
        plan = self.get_plan(schema_type)
        validator = plan.validator if plan is not None else _resolve_incomplete_single_adapter(schema_type)
        validated: Any = _JSON_VALIDATE_FALLBACK
        try:
            validated = validator.validate_json(value)
        except Exception:
            validated = _JSON_VALIDATE_FALLBACK
        if validated is not _JSON_VALIDATE_FALLBACK:
            return validated
        parsed = _parse_json_fallback(value)
        return self.convert(parsed, schema_type)

    def hydrate_row(self, row: Any, column_names: "Sequence[str]", schema_type: type[Any]) -> Any:
        """Directly hydrate one tuple row into a flat Pydantic v2 model instance.

        Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct hydration is not safe or
        when exact leaf-type validation fails.

        Args:
            row: Tuple row returned by a database cursor.
            column_names: Column names corresponding to positions in ``row``.
            schema_type: Target Pydantic v2 model class.

        Returns:
            Constructed model instance, or ``_TUPLE_HYDRATE_FALLBACK``.
        """
        if type(row) is not tuple:
            return _TUPLE_HYDRATE_FALLBACK
        plan = self.get_plan(schema_type)
        if plan is None or plan.tuple_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        tuple_plan = plan.tuple_plan
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return _hydrate_single_exact_row(row, schema_type, tuple_plan)
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan)
        if mapped_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        return _hydrate_single_mapped_row(row, schema_type, mapped_plan)

    def hydrate_rows(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any]
    ) -> "list[Any] | None":
        """Directly hydrate tuple rows into flat Pydantic v2 model instances.

        Returns ``None`` when structural preconditions fail (unsafe model options,
        forbidden extra columns, missing required or ``default_factory`` column,
        non-tuple row, or mismatched row length). Individual rows failing exact
        leaf-type checks fall back to :meth:`convert`.

        Args:
            rows: Sequence of tuple rows returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target Pydantic v2 model class.

        Returns:
            List of hydrated Pydantic model instances, or ``None`` to fall back.
        """
        if not rows:
            return []
        plan = self.get_plan(schema_type)
        if plan is None or plan.tuple_plan is None:
            return None
        tuple_plan = plan.tuple_plan
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return self._hydrate_exact_rows(rows, column_names, schema_type, tuple_plan)
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan)
        if mapped_plan is None:
            return None
        copy_fields_set = mapped_plan.base_fields_set.copy
        expected_len = mapped_plan.expected_len
        mapping = mapped_plan.mapping
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            row_dict = _build_mapped_row_dict(row, mapping)
            if row_dict is None:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(_construct_pydantic_instance(schema_type, new_instance, set_attr, row_dict, copy_fields_set()))
        return result

    def _get_mapped_plan(
        self, schema_type: type[Any], column_names: "Sequence[str]", tuple_plan: "_PydanticTuplePlan"
    ) -> "_PydanticMappedPlan | None":
        cache_key = (schema_type, tuple(column_names))
        cached = self._mapped_plan_cache.get(cache_key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("_PydanticMappedPlan | None", cached)
        mapped_plan = _build_pydantic_mapped_plan(column_names, tuple_plan)
        with self._lock:
            current = self._mapped_plan_cache
            existing = current.get(cache_key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_PydanticMappedPlan | None", existing)
            new_cache: dict[tuple[type[Any], tuple[str, ...]], _PydanticMappedPlan | None] = partial_evict_dict(
                current, _SCHEMA_CACHE_MAX_SIZE
            )
            new_cache[cache_key] = mapped_plan
            self._mapped_plan_cache = new_cache
        return mapped_plan

    def _hydrate_exact_rows(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        field_count = len(tuple_plan.field_names)
        if field_count == 1:
            return self._hydrate_exact_rows_1(rows, column_names, schema_type, tuple_plan)
        if field_count == _TWO_FIELDS:
            return self._hydrate_exact_rows_2(rows, column_names, schema_type, tuple_plan)
        if field_count == _THREE_FIELDS:
            return self._hydrate_exact_rows_3(rows, column_names, schema_type, tuple_plan)
        if field_count == _FOUR_FIELDS:
            return self._hydrate_exact_rows_4(rows, column_names, schema_type, tuple_plan)
        if field_count == _FIVE_FIELDS:
            return self._hydrate_exact_rows_5(rows, column_names, schema_type, tuple_plan)
        return self._hydrate_exact_rows_many(rows, column_names, schema_type, tuple_plan, field_count)

    def _hydrate_exact_rows_1(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        k0 = tuple_plan.field_names[0]
        allowed0 = tuple_plan.allowed_types_seq[0]
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != 1:
                return None
            v0 = row[0]
            if type(v0) not in allowed0:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(_construct_pydantic_instance(schema_type, new_instance, set_attr, {k0: v0}, copy_fields_set()))
        return result

    def _hydrate_exact_rows_2(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        k0, k1 = tuple_plan.field_names
        allowed0, allowed1 = tuple_plan.allowed_types_seq
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _TWO_FIELDS:
                return None
            v0, v1 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(
                _construct_pydantic_instance(schema_type, new_instance, set_attr, {k0: v0, k1: v1}, copy_fields_set())
            )
        return result

    def _hydrate_exact_rows_3(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        k0, k1, k2 = tuple_plan.field_names
        allowed0, allowed1, allowed2 = tuple_plan.allowed_types_seq
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _THREE_FIELDS:
                return None
            v0, v1, v2 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1 or type(v2) not in allowed2:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            append(
                _construct_pydantic_instance(
                    schema_type, new_instance, set_attr, {k0: v0, k1: v1, k2: v2}, copy_fields_set()
                )
            )
        return result

    def _hydrate_exact_rows_4(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        k0, k1, k2, k3 = tuple_plan.field_names
        allowed0, allowed1, allowed2, allowed3 = tuple_plan.allowed_types_seq
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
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
            append(
                _construct_pydantic_instance(
                    schema_type, new_instance, set_attr, {k0: v0, k1: v1, k2: v2, k3: v3}, copy_fields_set()
                )
            )
        return result

    def _hydrate_exact_rows_5(
        self, rows: "list[Any]", column_names: "Sequence[str]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan"
    ) -> "list[Any] | None":
        k0, k1, k2, k3, k4 = tuple_plan.field_names
        allowed0, allowed1, allowed2, allowed3, allowed4 = tuple_plan.allowed_types_seq
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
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
            append(
                _construct_pydantic_instance(
                    schema_type, new_instance, set_attr, {k0: v0, k1: v1, k2: v2, k3: v3, k4: v4}, copy_fields_set()
                )
            )
        return result

    def _hydrate_exact_rows_many(
        self,
        rows: "list[Any]",
        column_names: "Sequence[str]",
        schema_type: type[Any],
        tuple_plan: "_PydanticTuplePlan",
        field_count: int,
    ) -> "list[Any] | None":
        field_names = tuple_plan.field_names
        allowed_types_seq = tuple_plan.allowed_types_seq
        copy_fields_set = tuple_plan.base_fields_set.copy
        new_instance = schema_type.__new__
        set_attr = object.__setattr__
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
            row_dict = dict(zip(field_names, row, strict=False))
            append(_construct_pydantic_instance(schema_type, new_instance, set_attr, row_dict, copy_fields_set()))
        return result


PYDANTIC_CODEC: Final[PydanticCodec] = PydanticCodec()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PydanticTuplePlan:
    """Precomputed safe tuple-hydration plan for a flat Pydantic v2 BaseModel.

    ``base_fields_set`` is an immutable template that must only be copied per
    constructed instance via ``.copy()`` and never shared across instances.
    """

    __slots__ = (
        "allowed_types_seq",
        "base_fields_set",
        "extra_forbid",
        "field_names",
        "field_names_list",
        "field_names_set",
        "field_specs",
    )

    def __init__(
        self,
        extra_forbid: bool,
        field_names: "tuple[str, ...]",
        field_names_set: "frozenset[str]",
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
        field_specs: "tuple[tuple[str, tuple[type[Any], ...], bool, Any], ...]",
    ) -> None:
        self.extra_forbid = extra_forbid
        self.field_names = field_names
        self.field_names_list = list(field_names)
        self.field_names_set = field_names_set
        self.base_fields_set = set(field_names)
        self.allowed_types_seq = allowed_types_seq
        self.field_specs = field_specs


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PydanticMappedPlan:
    """Precomputed mapped-column hydration plan for a flat Pydantic v2 BaseModel.

    ``base_fields_set`` is a read-only template containing only present column
    names; callers must pass ``base_fields_set.copy()`` to each constructed
    instance so ``__pydantic_fields_set__`` stays isolated per instance.
    """

    __slots__ = ("base_fields_set", "expected_len", "mapping")

    def __init__(
        self,
        expected_len: int,
        mapping: "tuple[tuple[str, bool, int, tuple[type[Any], ...], Any], ...]",
        base_fields_set: "set[str]",
    ) -> None:
        self.expected_len = expected_len
        self.mapping = mapping
        self.base_fields_set = base_fields_set


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PydanticPlan:
    """Cached validation and hydration plan for a complete Pydantic v2 BaseModel."""

    __slots__ = ("is_flat", "list_validator", "tuple_plan", "validator")

    def __init__(
        self, validator: Any, list_validator: Any, is_flat: bool, tuple_plan: "_PydanticTuplePlan | None"
    ) -> None:
        self.validator = validator
        self.list_validator = list_validator
        self.is_flat = is_flat
        self.tuple_plan = tuple_plan


def _all_exact_dicts(items: "list[Any]") -> bool:
    exact = True
    for item in items:
        if type(item) is not dict:
            exact = False
            break
    return exact


def _build_pydantic_plan(schema_type: type[Any], *, fail_fast: bool) -> "_PydanticPlan | None":
    if not getattr(schema_type, "__pydantic_complete__", False):
        return None
    raw_validator = getattr(schema_type, "__pydantic_validator__", None)
    if raw_validator is None or type(raw_validator).__name__ == "MockValSer":
        return None
    list_type: Any = GenericAlias(list, (schema_type,))
    if fail_fast:
        validator = _resolve_fail_fast_single_validator(schema_type, raw_validator)
        list_validator = _resolve_fail_fast_list_validator(list_type)
    else:
        validator = raw_validator
        type_adapter_cls: Any = _typing.TypeAdapter
        list_validator = type_adapter_cls(list_type).validator
    if validator is None or type(validator).__name__ == "MockValSer":
        return None
    inner_list_validator = getattr(list_validator, "validator", list_validator)
    if inner_list_validator is None or type(inner_list_validator).__name__ == "MockValSer":
        return None
    is_flat = _is_flat_pydantic_model(schema_type)
    tuple_plan = _build_pydantic_tuple_plan(schema_type, raw_validator)
    return _PydanticPlan(validator, list_validator, is_flat, tuple_plan)


def _resolve_fail_fast_single_validator(schema_type: type[Any], fallback_validator: Any) -> Any:
    """Resolve single-record fail-fast adapter, falling back when Pydantic rejects FailFast on models."""
    target: Any = schema_type
    adapter: Any = None
    try:
        adapter = sqlspec_typing.get_type_adapter(target)
    except RuntimeError:
        adapter = None
    if adapter is None:
        return fallback_validator
    return adapter


def _resolve_fail_fast_list_validator(list_type: Any) -> Any:
    """Resolve list fail-fast adapter, bypassing stale non-fail-fast TypeAdapter cache entries."""
    adapter = sqlspec_typing.get_type_adapter(list_type)
    core_schema = getattr(adapter, "core_schema", None)
    if isinstance(core_schema, dict) and not core_schema.get("fail_fast"):
        annotated_type: Any = Annotated
        type_adapter_cls: Any = _typing.TypeAdapter
        return type_adapter_cls(annotated_type[list_type, _typing.FailFast()])
    return adapter


def _resolve_incomplete_single_adapter(schema_type: type[Any]) -> Any:
    target: Any = schema_type
    adapter: Any = None
    try:
        adapter = sqlspec_typing.get_type_adapter(target)
    except RuntimeError:
        adapter = None
    if adapter is None:
        type_adapter_cls: Any = _typing.TypeAdapter
        return type_adapter_cls(target)
    return adapter


def _convert_incomplete(data: Any, schema_type: type[Any], *, is_batch: bool) -> Any:
    if is_batch:
        list_type: Any = GenericAlias(list, (schema_type,))
        if sqlspec_typing.PYDANTIC_USE_FAILFAST:
            adapter = _resolve_fail_fast_list_validator(list_type)
        else:
            adapter = sqlspec_typing.get_type_adapter(list_type)
            core_schema = getattr(adapter, "core_schema", None)
            if isinstance(core_schema, dict) and core_schema.get("fail_fast"):
                type_adapter_cls: Any = _typing.TypeAdapter
                adapter = type_adapter_cls(list_type)
        return adapter.validate_python(data, from_attributes=True)
    adapter = _resolve_incomplete_single_adapter(schema_type)
    return adapter.validate_python(data, from_attributes=True)


def _parse_json_fallback(value: str | bytes) -> Any:
    if isinstance(value, str):
        return _ensure_json_parsed(value)
    try:
        return from_json(value)
    except Exception:
        return value


def _is_flat_pydantic_model(schema_type: type[Any]) -> bool:
    pydantic_mod = sys.modules.get("pydantic")
    root_model_cls = getattr(pydantic_mod, "RootModel", None) if pydantic_mod is not None else None
    if root_model_cls is not None and issubclass(schema_type, root_model_cls):
        return False
    if getattr(schema_type, "__pydantic_root_model__", False):
        return False
    model_fields = getattr(schema_type, "model_fields", None)
    if not isinstance(model_fields, Mapping):
        return False
    return all(_is_flat_field_annotation(field_info.annotation) for field_info in model_fields.values())


def _is_flat_field_annotation(annotation: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FIELD_TYPE_DEPTH or annotation is None:
        return False
    while get_origin(annotation) is Annotated:
        args = get_args(annotation)
        if not args:
            return False
        annotation = args[0]
    if annotation in _PYDANTIC_FLAT_LEAF_TYPES:
        return True
    if isinstance(annotation, type):
        return issubclass(annotation, Enum)
    origin = get_origin(annotation)
    if origin is Literal:
        return True
    if origin is Union or origin is UnionType:
        args = get_args(annotation)
        return bool(args) and all(_is_flat_field_annotation(arg, depth=depth + 1) for arg in args)
    return False


def _build_pydantic_tuple_plan(schema_type: type[Any], raw_validator: Any) -> "_PydanticTuplePlan | None":
    """Build a direct tuple-hydration plan when every Pydantic v2 safety guard holds."""
    if type(raw_validator).__name__ != "SchemaValidator":
        return None
    pydantic_mod = sys.modules.get("pydantic")
    base_model_cls = getattr(pydantic_mod, "BaseModel", None) if pydantic_mod is not None else None
    if base_model_cls is None or not issubclass(schema_type, base_model_cls):
        return None
    root_model_cls = getattr(pydantic_mod, "RootModel", None)
    if root_model_cls is not None and issubclass(schema_type, root_model_cls):
        return None
    if getattr(schema_type, "__pydantic_root_model__", False):
        return None
    if schema_type.__new__ is not base_model_cls.__new__:
        return None
    if schema_type.__init__ is not base_model_cls.__init__:
        return None
    if schema_type.model_post_init is not base_model_cls.model_post_init:
        return None
    if getattr(schema_type, "__private_attributes__", None):
        return None
    decorators = getattr(schema_type, "__pydantic_decorators__", None)
    if decorators is None:
        return None
    if (
        getattr(decorators, "validators", None)
        or getattr(decorators, "field_validators", None)
        or getattr(decorators, "root_validators", None)
        or getattr(decorators, "model_validators", None)
        or getattr(decorators, "computed_fields", None)
    ):
        return None
    model_config = getattr(schema_type, "model_config", None) or {}
    extra_mode = model_config.get("extra")
    if extra_mode == "allow":
        return None
    if (
        model_config.get("str_strip_whitespace")
        or model_config.get("str_to_lower")
        or model_config.get("str_to_upper")
        or model_config.get("str_min_length") is not None
        or model_config.get("str_max_length") is not None
        or model_config.get("allow_inf_nan") is False
        or model_config.get("alias_generator") is not None
        or model_config.get("validate_default")
    ):
        return None
    model_fields = getattr(schema_type, "model_fields", None)
    if not isinstance(model_fields, Mapping) or not model_fields:
        return None
    field_specs: list[tuple[str, tuple[type[Any], ...], bool, Any]] = []
    for field_name, field_info in model_fields.items():
        if field_info.alias is not None or field_info.validation_alias is not None:
            return None
        if field_info.metadata:
            return None
        if field_info.init is False or field_info.init_var or field_info.validate_default:
            return None
        if getattr(field_info, "discriminator", None) is not None:
            return None
        allowed_types = _resolve_pydantic_tuple_field_types(field_info.annotation)
        if allowed_types is None:
            return None
        if field_info.default_factory is not None or field_info.is_required():
            has_default = False
            default_value: Any = None
        elif type(field_info.default) in _PYDANTIC_TUPLE_LEAF_TYPES:
            has_default = True
            default_value = field_info.default
        else:
            has_default = False
            default_value = None
        field_specs.append((field_name, allowed_types, has_default, default_value))
    specs_tuple = tuple(field_specs)
    field_names = tuple(spec[0] for spec in specs_tuple)
    allowed_types_seq = tuple(spec[1] for spec in specs_tuple)
    return _PydanticTuplePlan(
        extra_mode == "forbid", field_names, frozenset(field_names), allowed_types_seq, specs_tuple
    )


def _resolve_pydantic_tuple_field_types(annotation: Any, *, depth: int = 0) -> "tuple[type[Any], ...] | None":
    if depth > _MAX_FIELD_TYPE_DEPTH or annotation is None:
        return None
    if get_origin(annotation) is Annotated:
        return None
    if annotation in _PYDANTIC_TUPLE_LEAF_TYPES:
        return (cast("type[Any]", annotation),)
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        args = get_args(annotation)
        if not args:
            return None
        resolved: list[type[Any]] = []
        for arg in args:
            sub_types = _resolve_pydantic_tuple_field_types(arg, depth=depth + 1)
            if sub_types is None:
                return None
            resolved.extend(sub_types)
        return tuple(resolved) if resolved else None
    return None


def _construct_pydantic_instance(
    schema_type: type[Any], new_instance: Any, set_attr: Any, row_dict: "dict[str, Any]", fields_set: "set[str]"
) -> Any:
    """Construct a Pydantic v2 model from a validated dict and instance-owned fields set.

    Callers must supply a fresh ``set[str]`` owned exclusively by the newly
    created instance so ``__pydantic_fields_set__`` is never shared across
    instances while avoiding a redundant second ``.copy()``.
    """
    obj = new_instance(schema_type)
    set_attr(obj, "__dict__", row_dict)
    set_attr(obj, "__pydantic_fields_set__", fields_set)
    set_attr(obj, "__pydantic_extra__", None)
    set_attr(obj, "__pydantic_private__", None)
    return obj


def _hydrate_single_exact_row(row: "tuple[Any, ...]", schema_type: type[Any], tuple_plan: "_PydanticTuplePlan") -> Any:
    field_names = tuple_plan.field_names
    allowed_types_seq = tuple_plan.allowed_types_seq
    field_count = len(field_names)
    if len(row) != field_count:
        return _TUPLE_HYDRATE_FALLBACK
    new_instance = schema_type.__new__
    set_attr = object.__setattr__
    if field_count == 1:
        v0 = row[0]
        if type(v0) not in allowed_types_seq[0]:
            return _TUPLE_HYDRATE_FALLBACK
        k0 = field_names[0]
        return _construct_pydantic_instance(
            schema_type, new_instance, set_attr, {k0: v0}, tuple_plan.base_fields_set.copy()
        )
    if field_count == _TWO_FIELDS:
        v0, v1 = row
        if type(v0) not in allowed_types_seq[0] or type(v1) not in allowed_types_seq[1]:
            return _TUPLE_HYDRATE_FALLBACK
        k0, k1 = field_names
        return _construct_pydantic_instance(
            schema_type, new_instance, set_attr, {k0: v0, k1: v1}, tuple_plan.base_fields_set.copy()
        )
    if field_count == _THREE_FIELDS:
        v0, v1, v2 = row
        if (
            type(v0) not in allowed_types_seq[0]
            or type(v1) not in allowed_types_seq[1]
            or type(v2) not in allowed_types_seq[2]
        ):
            return _TUPLE_HYDRATE_FALLBACK
        k0, k1, k2 = field_names
        return _construct_pydantic_instance(
            schema_type, new_instance, set_attr, {k0: v0, k1: v1, k2: v2}, tuple_plan.base_fields_set.copy()
        )
    if field_count == _FOUR_FIELDS:
        v0, v1, v2, v3 = row
        if (
            type(v0) not in allowed_types_seq[0]
            or type(v1) not in allowed_types_seq[1]
            or type(v2) not in allowed_types_seq[2]
            or type(v3) not in allowed_types_seq[3]
        ):
            return _TUPLE_HYDRATE_FALLBACK
        k0, k1, k2, k3 = field_names
        return _construct_pydantic_instance(
            schema_type, new_instance, set_attr, {k0: v0, k1: v1, k2: v2, k3: v3}, tuple_plan.base_fields_set.copy()
        )
    if field_count == _FIVE_FIELDS:
        v0, v1, v2, v3, v4 = row
        if (
            type(v0) not in allowed_types_seq[0]
            or type(v1) not in allowed_types_seq[1]
            or type(v2) not in allowed_types_seq[2]
            or type(v3) not in allowed_types_seq[3]
            or type(v4) not in allowed_types_seq[4]
        ):
            return _TUPLE_HYDRATE_FALLBACK
        k0, k1, k2, k3, k4 = field_names
        return _construct_pydantic_instance(
            schema_type,
            new_instance,
            set_attr,
            {k0: v0, k1: v1, k2: v2, k3: v3, k4: v4},
            tuple_plan.base_fields_set.copy(),
        )
    for val, allowed in zip(row, allowed_types_seq, strict=False):
        if type(val) not in allowed:
            return _TUPLE_HYDRATE_FALLBACK
    return _construct_pydantic_instance(
        schema_type,
        new_instance,
        set_attr,
        dict(zip(field_names, row, strict=False)),
        tuple_plan.base_fields_set.copy(),
    )


def _build_pydantic_mapped_plan(
    column_names: "Sequence[str]", tuple_plan: "_PydanticTuplePlan"
) -> "_PydanticMappedPlan | None":
    col_index = {col: idx for idx, col in enumerate(column_names)}
    if tuple_plan.extra_forbid:
        field_names_set = tuple_plan.field_names_set
        for col in col_index:
            if col not in field_names_set:
                return None
    mapping: list[tuple[str, bool, int, tuple[type[Any], ...], Any]] = []
    present_fields: list[str] = []
    for field_name, allowed_types, has_default, default_value in tuple_plan.field_specs:
        idx = col_index.get(field_name)
        if idx is not None:
            mapping.append((field_name, True, idx, allowed_types, None))
            present_fields.append(field_name)
        elif has_default:
            mapping.append((field_name, False, 0, allowed_types, default_value))
        else:
            return None
    return _PydanticMappedPlan(len(column_names), tuple(mapping), set(present_fields))


def _hydrate_single_mapped_row(row: "tuple[Any, ...]", schema_type: type[Any], mapped_plan: _PydanticMappedPlan) -> Any:
    if len(row) != mapped_plan.expected_len:
        return _TUPLE_HYDRATE_FALLBACK
    row_dict = _build_mapped_row_dict(row, mapped_plan.mapping)
    if row_dict is None:
        return _TUPLE_HYDRATE_FALLBACK
    return _construct_pydantic_instance(
        schema_type, schema_type.__new__, object.__setattr__, row_dict, mapped_plan.base_fields_set.copy()
    )


def _build_mapped_row_dict(
    row: "tuple[Any, ...]", mapping: "tuple[tuple[str, bool, int, tuple[type[Any], ...], Any], ...]"
) -> "dict[str, Any] | None":
    row_dict: dict[str, Any] = {}
    for field_name, is_col, col_idx, allowed_types, default_value in mapping:
        if is_col:
            val = row[col_idx]
            if type(val) not in allowed_types:
                return None
            row_dict[field_name] = val
        else:
            row_dict[field_name] = default_value
    return row_dict
