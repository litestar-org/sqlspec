"""Compiled dataclass, TypedDict, and ForeignKeyMetadata conversion codec."""

import inspect
import itertools
from collections.abc import Mapping
from dataclasses import MISSING, fields
from typing import Any, Final, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.utils.schema._coercers import is_sequence_input, partial_evict_dict
from sqlspec.utils.schema._msgspec import _TUPLE_HYDRATE_FALLBACK

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("DATACLASS_CODEC", "DataclassCodec")

_CACHE_MISS: Final = object()
_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_TWO_FIELDS: Final[int] = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DataclassCodec:
    """Compiled codec for dataclasses, TypedDicts, and ForeignKeyMetadata.

    Inlines exact ``dict`` identity checks for batch and single-item conversion,
    short-circuits exact ``dict`` and ``list`` inputs for ``TypedDict`` targets,
    and caches flat positional dataclass tuple-hydration plans under a
    copy-on-write lock.
    """

    __slots__ = ("_lock", "_mapped_plan_cache", "_tuple_plan_cache")

    def __init__(self) -> None:
        self._lock = _Lock()
        self._tuple_plan_cache: dict[type[Any], _DataclassTuplePlan | None] = {}
        self._mapped_plan_cache: dict[tuple[type[Any], tuple[str, ...]], _DataclassMappedPlan | None] = {}

    def reset_cache(self) -> None:
        """Clear all cached dataclass tuple and mapped-column hydration plans."""
        with self._lock:
            self._tuple_plan_cache = {}
            self._mapped_plan_cache = {}

    def get_tuple_plan(self, schema_type: type[Any]) -> "_DataclassTuplePlan | None":
        """Return or compute a cached flat positional tuple-hydration plan.

        Args:
            schema_type: Target dataclass type.

        Returns:
            Cached ``_DataclassTuplePlan`` when direct positional construction
            is exact, otherwise ``None``.
        """
        cached = self._tuple_plan_cache.get(schema_type, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("_DataclassTuplePlan | None", cached)
        plan = _build_dataclass_tuple_plan(schema_type)
        with self._lock:
            current = self._tuple_plan_cache
            existing = current.get(schema_type, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_DataclassTuplePlan | None", existing)
            new_cache: dict[type[Any], _DataclassTuplePlan | None] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = plan
            self._tuple_plan_cache = new_cache
        return plan

    def convert(self, data: Any, schema_type: Any) -> Any:
        """Convert a single item or sequence into dataclass instances.

        Inlines ``type(item) is dict`` before ``isinstance(item, dict)`` to avoid
        per-row type-guard call overhead in batch conversions.

        Args:
            data: Input dictionary, sequence of dictionaries, or existing instance.
            schema_type: Target dataclass type.

        Returns:
            Dataclass instance, list of dataclass instances, or original non-dict value.
        """
        data_type = type(data)
        if data_type is dict:
            return schema_type(**data)
        if data_type is list or data_type is tuple or is_sequence_input(data):
            return [schema_type(**item) if (type(item) is dict or isinstance(item, Mapping)) else item for item in data]
        if isinstance(data, Mapping):
            return schema_type(**data)
        return data

    def convert_typed_dict(self, data: Any, schema_type: Any = None) -> Any:
        """Convert data to a TypedDict representation.

        Short-circuits exact ``dict`` inputs and avoids copying lists that
        already contain only exact ``dict`` elements while normalizing non-dict
        ``Mapping`` entries inside lists or sequences.

        Args:
            data: Input mapping, sequence, or passthrough value.
            schema_type: Target TypedDict type (unused at runtime).

        Returns:
            Converted dict or list of dicts, or original value.
        """
        data_type = type(data)
        if data_type is dict:
            return data
        if data_type is list or data_type is tuple or is_sequence_input(data):
            converted: list[Any] | None = None
            for index, item in enumerate(data):
                if type(item) is not dict and isinstance(item, Mapping):
                    if converted is None:
                        converted = (
                            list(data[:index])
                            if (data_type is list or data_type is tuple)
                            else list(itertools.islice(data, index))
                        )
                    converted.append(dict(item))
                elif converted is not None:
                    converted.append(item)
            if converted is not None:
                return converted
            return data if (data_type is list or isinstance(data, list)) else list(data)
        if isinstance(data, Mapping) and not isinstance(data, dict):
            return dict(data)
        return data

    def convert_foreign_key_metadata(self, data: Any, schema_type: Any) -> Any:
        """Convert a single row or sequence into ``ForeignKeyMetadata`` instances.

        Args:
            data: Input dictionary, sequence of dictionaries, or passthrough value.
            schema_type: ``ForeignKeyMetadata`` class or subclass providing ``from_row``.

        Returns:
            Converted ``ForeignKeyMetadata`` instance or list of instances.
        """
        data_type = type(data)
        if data_type is dict:
            return schema_type.from_row(data)
        if data_type is list or data_type is tuple or is_sequence_input(data):
            from_row = schema_type.from_row
            return [from_row(item) if (type(item) is dict or isinstance(item, dict)) else item for item in data]
        if isinstance(data, dict):
            return schema_type.from_row(data)
        return data

    def hydrate_row(self, row: Any, column_names: "list[str]", schema_type: type[Any]) -> Any:
        """Directly hydrate one tuple row into a flat positional dataclass instance.

        Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct positional construction
        is not applicable.

        Args:
            row: Tuple row returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target dataclass type.

        Returns:
            Constructed dataclass instance, or ``_TUPLE_HYDRATE_FALLBACK``.
        """
        if type(row) is not tuple:
            return _TUPLE_HYDRATE_FALLBACK
        tuple_plan = self.get_tuple_plan(schema_type)
        if tuple_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return _hydrate_dataclass_single_exact_row(row, schema_type, len(tuple_plan.field_names))
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan)
        if mapped_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        return _hydrate_dataclass_mapped_row(row, schema_type, mapped_plan)

    def hydrate_rows(self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any]) -> "list[Any] | None":
        """Directly hydrate tuple rows into flat positional dataclass instances.

        Returns ``None`` when the dataclass is ineligible or when column layout,
        extra/duplicate columns, missing required fields, or non-tuple rows require
        dict-based fallback.

        Args:
            rows: Sequence of tuple rows returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target dataclass type.

        Returns:
            List of constructed dataclass instances, or ``None`` to fall back.
        """
        if not rows:
            return []
        tuple_plan = self.get_tuple_plan(schema_type)
        if tuple_plan is None:
            return None
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return _hydrate_dataclass_exact_rows(rows, schema_type, len(tuple_plan.field_names))
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan)
        if mapped_plan is None:
            return None
        return _hydrate_dataclass_mapped_rows(rows, schema_type, mapped_plan)

    def _get_mapped_plan(
        self, schema_type: type[Any], column_names: "list[str]", tuple_plan: "_DataclassTuplePlan"
    ) -> "_DataclassMappedPlan | None":
        cache_key = (schema_type, tuple(column_names))
        cached = self._mapped_plan_cache.get(cache_key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("_DataclassMappedPlan | None", cached)
        mapped_plan = _build_dataclass_mapped_plan(column_names, tuple_plan)
        with self._lock:
            current = self._mapped_plan_cache
            existing = current.get(cache_key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_DataclassMappedPlan | None", existing)
            new_cache: dict[tuple[type[Any], tuple[str, ...]], _DataclassMappedPlan | None] = partial_evict_dict(
                current, _SCHEMA_CACHE_MAX_SIZE
            )
            new_cache[cache_key] = mapped_plan
            self._mapped_plan_cache = new_cache
        return mapped_plan


DATACLASS_CODEC: Final[DataclassCodec] = DataclassCodec()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DataclassTuplePlan:
    """Precomputed positional tuple-hydration plan for a flat stdlib dataclass."""

    __slots__ = ("field_names", "field_names_list", "field_names_set", "field_specs")

    def __init__(
        self,
        field_names: "tuple[str, ...]",
        field_names_set: "frozenset[str]",
        field_specs: "tuple[tuple[str, bool, bool, Any], ...]",
    ) -> None:
        self.field_names = field_names
        self.field_names_list = list(field_names)
        self.field_names_set = field_names_set
        self.field_specs = field_specs


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DataclassMappedPlan:
    """Precomputed mapped-column hydration plan for a flat stdlib dataclass."""

    __slots__ = ("expected_len", "mapping")

    def __init__(self, expected_len: int, mapping: "tuple[tuple[bool, int, Any], ...]") -> None:
        self.expected_len = expected_len
        self.mapping = mapping


def _build_dataclass_tuple_plan(schema_type: type[Any]) -> "_DataclassTuplePlan | None":
    """Build a positional tuple-hydration plan when direct ``cls(*row)`` is exact."""
    dc_params = getattr(schema_type, "__dataclass_params__", None)
    if dc_params is None or not getattr(dc_params, "init", False) or getattr(dc_params, "kw_only", False):
        return None
    if hasattr(schema_type, "__pydantic_validator__"):
        return None
    new_fn: Any = schema_type.__new__
    if new_fn is not object.__new__:
        return None
    init_fn = getattr(schema_type, "__init__", None)
    init_code = getattr(init_fn, "__code__", None)
    if init_code is None or init_code.co_filename != "<string>":
        return None
    try:
        raw_fields = fields(schema_type)
    except TypeError:
        return None
    if not raw_fields:
        return None
    try:
        sig = inspect.signature(schema_type)
    except (ValueError, TypeError):
        return None
    params = list(sig.parameters.values())
    if len(params) != len(raw_fields):
        return None
    field_specs: list[tuple[str, bool, bool, Any]] = []
    seen_default_factory = False
    for dc_field, param in zip(raw_fields, params, strict=True):
        if not dc_field.init or dc_field.kw_only:
            return None
        if param.kind is not inspect.Parameter.POSITIONAL_OR_KEYWORD or param.name != dc_field.name:
            return None
        has_default_factory = dc_field.default_factory is not MISSING
        has_default = dc_field.default is not MISSING
        if seen_default_factory and not has_default_factory:
            return None
        if has_default_factory:
            seen_default_factory = True
            default_value: Any = None
        elif has_default:
            default_value = dc_field.default
        else:
            default_value = None
        field_specs.append((dc_field.name, has_default, has_default_factory, default_value))
    specs_tuple = tuple(field_specs)
    field_names = tuple(spec[0] for spec in specs_tuple)
    return _DataclassTuplePlan(field_names, frozenset(field_names), specs_tuple)


def _build_dataclass_mapped_plan(
    column_names: "list[str]", tuple_plan: "_DataclassTuplePlan"
) -> "_DataclassMappedPlan | None":
    col_index = {col: idx for idx, col in enumerate(column_names)}
    if len(col_index) != len(column_names):
        return None
    field_names_set = tuple_plan.field_names_set
    for col in col_index:
        if col not in field_names_set:
            return None
    mapping: list[tuple[bool, int, Any]] = []
    omitted_factory_seen = False
    for field_name, has_default, has_default_factory, default_value in tuple_plan.field_specs:
        idx = col_index.get(field_name)
        if idx is not None:
            if omitted_factory_seen:
                return None
            mapping.append((True, idx, None))
        elif has_default_factory:
            omitted_factory_seen = True
        elif has_default:
            if not omitted_factory_seen:
                mapping.append((False, 0, default_value))
        else:
            return None
    return _DataclassMappedPlan(len(column_names), tuple(mapping))


def _hydrate_dataclass_mapped_row(
    row: "tuple[Any, ...]", schema_type: type[Any], mapped_plan: _DataclassMappedPlan
) -> Any:
    if len(row) != mapped_plan.expected_len:
        return _TUPLE_HYDRATE_FALLBACK
    mapping = mapped_plan.mapping
    count = len(mapping)
    if count == 1:
        is0, i0, d0 = mapping[0]
        return schema_type(row[i0] if is0 else d0)
    if count == _TWO_FIELDS:
        (is0, i0, d0), (is1, i1, d1) = mapping
        return schema_type(row[i0] if is0 else d0, row[i1] if is1 else d1)
    if count == _THREE_FIELDS:
        (is0, i0, d0), (is1, i1, d1), (is2, i2, d2) = mapping
        return schema_type(row[i0] if is0 else d0, row[i1] if is1 else d1, row[i2] if is2 else d2)
    args = [row[idx] if is_col else default_val for is_col, idx, default_val in mapping]
    return schema_type(*args)


def _hydrate_dataclass_mapped_rows(
    rows: "list[Any]", schema_type: type[Any], mapped_plan: _DataclassMappedPlan
) -> "list[Any] | None":
    expected_len = mapped_plan.expected_len
    mapping = mapped_plan.mapping
    count = len(mapping)
    result: list[Any] = []
    append = result.append
    if count == 1:
        is0, i0, d0 = mapping[0]
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            append(schema_type(row[i0] if is0 else d0))
        return result
    if count == _TWO_FIELDS:
        (is0, i0, d0), (is1, i1, d1) = mapping
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            append(schema_type(row[i0] if is0 else d0, row[i1] if is1 else d1))
        return result
    if count == _THREE_FIELDS:
        (is0, i0, d0), (is1, i1, d1), (is2, i2, d2) = mapping
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            append(schema_type(row[i0] if is0 else d0, row[i1] if is1 else d1, row[i2] if is2 else d2))
        return result
    for row in rows:
        if type(row) is not tuple or len(row) != expected_len:
            return None
        args = [row[idx] if is_col else default_val for is_col, idx, default_val in mapping]
        append(schema_type(*args))
    return result


def _hydrate_dataclass_exact_rows(rows: "list[Any]", schema_type: type[Any], field_count: int) -> "list[Any] | None":
    result: list[Any] = []
    append = result.append
    if field_count == 1:
        for row in rows:
            if type(row) is not tuple or len(row) != 1:
                return None
            append(schema_type(row[0]))
        return result
    if field_count == _TWO_FIELDS:
        for row in rows:
            if type(row) is not tuple or len(row) != _TWO_FIELDS:
                return None
            append(schema_type(row[0], row[1]))
        return result
    if field_count == _THREE_FIELDS:
        for row in rows:
            if type(row) is not tuple or len(row) != _THREE_FIELDS:
                return None
            append(schema_type(row[0], row[1], row[2]))
        return result
    if field_count == _FOUR_FIELDS:
        for row in rows:
            if type(row) is not tuple or len(row) != _FOUR_FIELDS:
                return None
            append(schema_type(row[0], row[1], row[2], row[3]))
        return result
    if field_count == _FIVE_FIELDS:
        for row in rows:
            if type(row) is not tuple or len(row) != _FIVE_FIELDS:
                return None
            append(schema_type(row[0], row[1], row[2], row[3], row[4]))
        return result
    for row in rows:
        if type(row) is not tuple or len(row) != field_count:
            return None
        append(schema_type(*row))
    return result


def _hydrate_dataclass_single_exact_row(row: "tuple[Any, ...]", schema_type: type[Any], field_count: int) -> Any:
    if len(row) != field_count:
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == 1:
        return schema_type(row[0])
    if field_count == _TWO_FIELDS:
        return schema_type(row[0], row[1])
    if field_count == _THREE_FIELDS:
        return schema_type(row[0], row[1], row[2])
    if field_count == _FOUR_FIELDS:
        return schema_type(row[0], row[1], row[2], row[3])
    if field_count == _FIVE_FIELDS:
        return schema_type(row[0], row[1], row[2], row[3], row[4])
    return schema_type(*row)
