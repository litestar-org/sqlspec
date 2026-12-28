"""Compiled attrs and cattrs conversion, plan caching, and tuple hydration codec."""

import datetime as dt
import inspect
from collections.abc import Callable, Mapping, Sized
from decimal import Decimal
from types import GenericAlias
from typing import Any, Final, cast, final
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec import typing as sqlspec_typing
from sqlspec.utils import module_loader
from sqlspec.utils.module_loader import import_optional, import_optional_attr
from sqlspec.utils.schema._coercers import (
    _convert_to_date,
    _convert_to_datetime,
    _convert_to_decimal,
    _convert_to_time,
    _convert_to_uuid,
    is_sequence_input,
    partial_evict_dict,
    resolve_union_leaf_types,
)
from sqlspec.utils.schema._msgspec import _TUPLE_HYDRATE_FALLBACK
from sqlspec.utils.type_guards import is_attrs_instance

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("ATTRS_CODEC", "AttrsCodec")

_NONE_TYPE: Final[type[None]] = type(None)
_ATTRS_TUPLE_LEAF_TYPES: Final[frozenset[type[Any]]] = frozenset({int, str, float, bool, bytes, _NONE_TYPE})
_MAX_FIELD_TYPE_DEPTH: Final[int] = 8
_SCHEMA_CACHE_MAX_SIZE: Final[int] = 1024
_TWO_FIELDS: Final[int] = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5
_CACHE_MISS: Final = object()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class AttrsCodec:
    """Compiled attrs/cattrs conversion, plan caching, and tuple hydration codec.

    Caches resolved ``cattrs.structure``, ``cattrs.unstructure``, and
    ``attrs.asdict`` callables keyed by
    ``sqlspec.utils.module_loader._dependency_cache_generation`` so hot calls
    never re-invoke ``import_optional_attr``. Precomputes per-class
    ``_AttrsPlan`` entries under a copy-on-write lock with partial eviction.
    """

    __slots__ = (
        "_lock",
        "_mapped_plan_cache_allow_extra",
        "_mapped_plan_cache_strict",
        "_plan_cache",
        "_runtime_state",
    )

    def __init__(self) -> None:
        self._lock = _Lock()
        self._plan_cache: dict[type[Any], _AttrsPlan] = {}
        self._mapped_plan_cache_allow_extra: dict[tuple[type[Any], tuple[str, ...]], _AttrsMappedPlan | None] = {}
        self._mapped_plan_cache_strict: dict[tuple[type[Any], tuple[str, ...]], _AttrsMappedPlan | None] = {}
        self._runtime_state: _AttrsRuntimeState | None = None

    def reset_cache(self) -> None:
        """Clear cached attrs plans, mapped-column plans, and resolved runtime dependency callables."""
        with self._lock:
            self._plan_cache = {}
            self._mapped_plan_cache_allow_extra = {}
            self._mapped_plan_cache_strict = {}
            self._runtime_state = None

    def get_plan(self, schema_type: type[Any]) -> "_AttrsPlan":
        """Return or compute a cached conversion and tuple-hydration plan for an attrs class.

        Args:
            schema_type: Target attrs class.

        Returns:
            Cached ``_AttrsPlan`` containing the prebuilt list alias and optional tuple plan.
        """
        cached = self._plan_cache.get(schema_type)
        if cached is not None:
            return cached
        state = self._get_runtime_state()
        plan = _build_attrs_plan(schema_type, state.attrs_nothing, state.attrs_factory_type)
        with self._lock:
            current = self._plan_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[type[Any], _AttrsPlan] = partial_evict_dict(current, _SCHEMA_CACHE_MAX_SIZE)
            new_cache[schema_type] = plan
            self._plan_cache = new_cache
        return plan

    def convert(self, data: Any, schema_type: Any) -> Any:
        """Convert a single item or sequence into attrs class instances.

        Uses generation-cached ``cattrs.structure``/``cattrs.unstructure`` when
        ``cattrs`` is installed, or generation-cached ``attrs.asdict`` fallback
        otherwise.

        Args:
            data: Input mapping, attrs instance, or sequence of items.
            schema_type: Target attrs class.

        Returns:
            Converted attrs instance or list of attrs instances.

        Raises:
            TypeError: If input items cannot be converted to ``schema_type``.
        """
        state = self._get_runtime_state()
        data_type = type(data)
        is_batch = data_type is list or data_type is tuple or is_sequence_input(data)
        if state.cattrs_installed and state.cattrs_structure is not None and state.cattrs_unstructure is not None:
            cattrs_structure = (
                state.default_converter_structure
                if state.default_converter_structure is not None and _is_unmodified_global_converter(state)
                else state.cattrs_structure
            )
            if not is_batch:
                if data_type is dict:
                    return cattrs_structure(data, schema_type)
                if not isinstance(data, (Mapping, schema_type)) and not is_attrs_instance(data):
                    msg = f"Cannot convert {data_type.__name__} to {schema_type.__name__}"
                    raise TypeError(msg)
                structured = state.cattrs_unstructure(data) if is_attrs_instance(data) else data
                return cattrs_structure(structured, schema_type)
            plan = self.get_plan(schema_type)
            if _all_exact_dicts(data):
                return cattrs_structure(data, plan.list_type)
            cattrs_unstructure = state.cattrs_unstructure
            items: list[Any] = []
            append = items.append
            for item in data:
                if type(item) is dict:
                    append(item)
                elif is_attrs_instance(item):
                    append(cattrs_unstructure(item))
                elif isinstance(item, (Mapping, schema_type)):
                    append(item)
                else:
                    msg = f"Cannot convert {type(item).__name__} to {schema_type.__name__}"
                    raise TypeError(msg)
            return cattrs_structure(items, plan.list_type)

        attrs_asdict = state.attrs_asdict
        if attrs_asdict is None:
            msg = f"Cannot convert {data_type.__name__} to {schema_type.__name__}"
            raise TypeError(msg)
        if not is_batch:
            if data_type is dict:
                return schema_type(**data)
            return _coerce_attrs_item(data, schema_type, attrs_asdict)
        return [_coerce_attrs_item(item, schema_type, attrs_asdict) for item in data]

    def hydrate_row(self, row: Any, column_names: "list[str]", schema_type: type[Any]) -> Any:
        """Directly hydrate one tuple row into a flat primitive attrs instance.

        Returns ``_TUPLE_HYDRATE_FALLBACK`` when direct construction is unsafe,
        when ``cattrs.global_converter`` has been customized, when exact leaf-type
        checks fail, or if the constructor raises an unexpected exception so the
        caller falls back to ``cattrs.structure``.

        Args:
            row: Tuple row returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target attrs class.

        Returns:
            Constructed attrs instance, or ``_TUPLE_HYDRATE_FALLBACK``.
        """
        if type(row) is not tuple:
            return _TUPLE_HYDRATE_FALLBACK
        state = self._get_runtime_state()
        if not _is_unmodified_global_converter(state):
            return _TUPLE_HYDRATE_FALLBACK
        plan = self.get_plan(schema_type)
        tuple_plan = plan.tuple_plan
        if tuple_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return _hydrate_single_exact_row(row, schema_type, tuple_plan)
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan, allow_extra=state.cattrs_installed)
        if mapped_plan is None:
            return _TUPLE_HYDRATE_FALLBACK
        return _hydrate_single_mapped_row(row, schema_type, mapped_plan)

    def hydrate_rows(self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any]) -> "list[Any] | None":
        """Directly hydrate tuple rows into flat primitive attrs instances.

        Returns ``None`` when ``cattrs.global_converter`` is modified, when the
        attrs class is ineligible, or when structural preconditions fail. Per-row
        exact leaf-type mismatches or unexpected constructor exceptions fall back
        to :meth:`convert` so ``cattrs.ClassValidationError`` is always preserved.

        Args:
            rows: Sequence of tuple rows returned by a database cursor.
            column_names: Column names corresponding to row positions.
            schema_type: Target attrs class.

        Returns:
            List of hydrated attrs instances, or ``None`` to fall back.
        """
        if not rows:
            return []
        state = self._get_runtime_state()
        if not _is_unmodified_global_converter(state):
            return None
        plan = self.get_plan(schema_type)
        tuple_plan = plan.tuple_plan
        if tuple_plan is None:
            return None
        is_exact = (
            column_names == tuple_plan.field_names_list
            if type(column_names) is list
            else tuple(column_names) == tuple_plan.field_names
        )
        if is_exact:
            return self._hydrate_exact_rows(rows, column_names, schema_type, tuple_plan)
        mapped_plan = self._get_mapped_plan(schema_type, column_names, tuple_plan, allow_extra=state.cattrs_installed)
        if mapped_plan is None:
            return None
        expected_len = mapped_plan.expected_len
        mapping = mapped_plan.mapping
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != expected_len:
                return None
            args = _build_mapped_row_args(row, mapping)
            if args is None:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            try:
                append(schema_type(*args))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _get_mapped_plan(
        self, schema_type: type[Any], column_names: "list[str]", tuple_plan: "_AttrsTuplePlan", *, allow_extra: bool
    ) -> "_AttrsMappedPlan | None":
        cache_key = (schema_type, tuple(column_names))
        cache = self._mapped_plan_cache_allow_extra if allow_extra else self._mapped_plan_cache_strict
        cached = cache.get(cache_key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("_AttrsMappedPlan | None", cached)
        mapped_plan = _build_attrs_mapped_plan(column_names, tuple_plan, allow_extra=allow_extra)
        with self._lock:
            current = self._mapped_plan_cache_allow_extra if allow_extra else self._mapped_plan_cache_strict
            existing = current.get(cache_key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("_AttrsMappedPlan | None", existing)
            new_cache: dict[tuple[type[Any], tuple[str, ...]], _AttrsMappedPlan | None] = partial_evict_dict(
                current, _SCHEMA_CACHE_MAX_SIZE
            )
            new_cache[cache_key] = mapped_plan
            if allow_extra:
                self._mapped_plan_cache_allow_extra = new_cache
            else:
                self._mapped_plan_cache_strict = new_cache
        return mapped_plan

    def _get_runtime_state(self) -> "_AttrsRuntimeState":
        generation = module_loader._dependency_cache_generation
        cattrs_installed = bool(sqlspec_typing.CATTRS_INSTALLED)
        state = self._runtime_state
        if state is not None and state.generation == generation and state.cattrs_installed == cattrs_installed:
            return state
        new_state = _build_runtime_state(generation, cattrs_installed)
        with self._lock:
            current = self._runtime_state
            if (
                current is not None
                and current.generation == generation
                and current.cattrs_installed == cattrs_installed
            ):
                return current
            self._runtime_state = new_state
        return new_state

    def _hydrate_exact_rows(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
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
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
    ) -> "list[Any] | None":
        allowed0 = tuple_plan.allowed_types_seq[0]
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != 1:
                return None
            v0 = row[0]
            if type(v0) not in allowed0:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            try:
                append(schema_type(v0))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _hydrate_exact_rows_2(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
    ) -> "list[Any] | None":
        allowed0, allowed1 = tuple_plan.allowed_types_seq
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _TWO_FIELDS:
                return None
            v0, v1 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            try:
                append(schema_type(v0, v1))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _hydrate_exact_rows_3(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2 = tuple_plan.allowed_types_seq
        result: list[Any] = []
        append = result.append
        for row in rows:
            if type(row) is not tuple or len(row) != _THREE_FIELDS:
                return None
            v0, v1, v2 = row
            if type(v0) not in allowed0 or type(v1) not in allowed1 or type(v2) not in allowed2:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
                continue
            try:
                append(schema_type(v0, v1, v2))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _hydrate_exact_rows_4(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2, allowed3 = tuple_plan.allowed_types_seq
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
            try:
                append(schema_type(v0, v1, v2, v3))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _hydrate_exact_rows_5(
        self, rows: "list[Any]", column_names: "list[str]", schema_type: type[Any], tuple_plan: "_AttrsTuplePlan"
    ) -> "list[Any] | None":
        allowed0, allowed1, allowed2, allowed3, allowed4 = tuple_plan.allowed_types_seq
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
            try:
                append(schema_type(v0, v1, v2, v3, v4))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result

    def _hydrate_exact_rows_many(
        self,
        rows: "list[Any]",
        column_names: "list[str]",
        schema_type: type[Any],
        tuple_plan: "_AttrsTuplePlan",
        field_count: int,
    ) -> "list[Any] | None":
        allowed_types_seq = tuple_plan.allowed_types_seq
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
            try:
                append(schema_type(*row))
            except Exception:
                append(self.convert(dict(zip(column_names, row, strict=False)), schema_type))
        return result


ATTRS_CODEC: Final[AttrsCodec] = AttrsCodec()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AttrsRuntimeState:
    """Generation-keyed attrs/cattrs callables and baseline global converter snapshot."""

    __slots__ = (
        "attrs_asdict",
        "attrs_factory_type",
        "attrs_nothing",
        "cattrs_installed",
        "cattrs_mod_dict",
        "cattrs_structure",
        "cattrs_unstructure",
        "default_converter_structure",
        "default_handler_count",
        "default_single_registry",
        "generation",
        "global_converter",
        "global_converter_valid",
        "global_function_dispatch",
        "global_handler_pairs",
        "global_single_registry",
        "global_structure_func",
        "has_union_registry",
    )

    def __init__(
        self,
        generation: int,
        cattrs_installed: bool,
        cattrs_mod_dict: "dict[str, Any] | None",
        cattrs_structure: "Callable[[Any, Any], Any] | None",
        cattrs_unstructure: "Callable[[Any], Any] | None",
        default_converter_structure: "Callable[[Any, Any], Any] | None",
        global_converter: Any,
        global_converter_valid: bool,
        global_structure_func: Any,
        global_single_registry: Any,
        global_function_dispatch: Any,
        global_handler_pairs: "Sized | None",
        has_union_registry: bool,
        default_single_registry: "dict[Any, Any] | None",
        default_handler_count: int,
        attrs_asdict: "Callable[[Any], dict[str, Any]] | None",
        attrs_nothing: Any,
        attrs_factory_type: "type[Any] | None",
    ) -> None:
        self.generation = generation
        self.cattrs_installed = cattrs_installed
        self.cattrs_mod_dict = cattrs_mod_dict
        self.cattrs_structure = cattrs_structure
        self.cattrs_unstructure = cattrs_unstructure
        self.default_converter_structure = default_converter_structure
        self.global_converter = global_converter
        self.global_converter_valid = global_converter_valid
        self.global_structure_func = global_structure_func
        self.global_single_registry = global_single_registry
        self.global_function_dispatch = global_function_dispatch
        self.global_handler_pairs = global_handler_pairs
        self.has_union_registry = has_union_registry
        self.default_single_registry = default_single_registry
        self.default_handler_count = default_handler_count
        self.attrs_asdict = attrs_asdict
        self.attrs_nothing = attrs_nothing
        self.attrs_factory_type = attrs_factory_type


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AttrsTuplePlan:
    """Precomputed safe positional tuple-hydration plan for a flat primitive attrs class."""

    __slots__ = ("allowed_types_seq", "field_names", "field_names_list", "field_names_set", "field_specs")

    def __init__(
        self,
        field_names: "tuple[str, ...]",
        field_names_set: "frozenset[str]",
        allowed_types_seq: "tuple[tuple[type[Any], ...], ...]",
        field_specs: "tuple[tuple[str, tuple[type[Any], ...], bool, Any], ...]",
    ) -> None:
        self.field_names = field_names
        self.field_names_list = list(field_names)
        self.field_names_set = field_names_set
        self.allowed_types_seq = allowed_types_seq
        self.field_specs = field_specs


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AttrsMappedPlan:
    """Precomputed mapped-column hydration plan for a flat primitive attrs class."""

    __slots__ = ("expected_len", "mapping")

    def __init__(self, expected_len: int, mapping: "tuple[tuple[bool, int, tuple[type[Any], ...], Any], ...]") -> None:
        self.expected_len = expected_len
        self.mapping = mapping


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AttrsPlan:
    """Cached conversion and optional tuple-hydration plan for an attrs class."""

    __slots__ = ("list_type", "tuple_plan")

    def __init__(self, list_type: Any, tuple_plan: "_AttrsTuplePlan | None") -> None:
        self.list_type = list_type
        self.tuple_plan = tuple_plan


def _build_runtime_state(generation: int, cattrs_installed: bool) -> _AttrsRuntimeState:
    cattrs_mod = import_optional("cattrs") if cattrs_installed else None
    cattrs_mod_dict: dict[str, Any] | None = cattrs_mod.__dict__ if cattrs_mod is not None else None
    cattrs_structure = (
        cast("Callable[[Any, Any], Any] | None", import_optional_attr("cattrs", "structure"))
        if cattrs_installed
        else None
    )
    cattrs_unstructure = (
        cast("Callable[[Any], Any] | None", import_optional_attr("cattrs", "unstructure")) if cattrs_installed else None
    )
    default_single_registry: dict[Any, Any] | None = None
    default_handler_count = -1
    global_converter: Any = None
    global_converter_valid = False
    global_structure_func: Any = None
    global_single_registry: Any = None
    global_function_dispatch: Any = None
    global_handler_pairs: Sized | None = None
    has_union_registry = False
    if cattrs_mod is not None and cattrs_structure is not None:
        converter_cls = getattr(cattrs_mod, "Converter", None)
        base_converter_cls = getattr(cattrs_mod, "BaseConverter", None)
        if isinstance(converter_cls, type) and isinstance(base_converter_cls, type):
            try:
                fresh = converter_cls()
                fresh_structure_func = getattr(fresh, "_structure_func", None)
                fresh_single_dispatch = getattr(fresh_structure_func, "_single_dispatch", None)
                fresh_function_dispatch = getattr(fresh_structure_func, "_function_dispatch", None)
                fresh_registry = getattr(fresh_single_dispatch, "registry", None)
                fresh_handler_pairs = getattr(fresh_function_dispatch, "_handler_pairs", None)
                if fresh_registry is not None and fresh_handler_pairs is not None:
                    default_single_registry = dict(fresh_registry)
                    default_handler_count = len(fresh_handler_pairs)
            except Exception:
                default_single_registry = None
                default_handler_count = -1
            if default_single_registry is not None and default_handler_count >= 0:
                candidate_converter = getattr(cattrs_mod, "global_converter", None)
                if (
                    type(candidate_converter) is converter_cls
                    and hasattr(candidate_converter, "forbid_extra_keys")
                    and getattr(cattrs_structure, "__self__", None) is candidate_converter
                    and getattr(cattrs_structure, "__func__", None) is getattr(base_converter_cls, "structure", None)
                ):
                    structure_func = getattr(candidate_converter, "_structure_func", None)
                    single_dispatch = getattr(structure_func, "_single_dispatch", None)
                    function_dispatch = getattr(structure_func, "_function_dispatch", None)
                    registry = getattr(single_dispatch, "registry", None)
                    handler_pairs = getattr(function_dispatch, "_handler_pairs", None)
                    if (
                        structure_func is not None
                        and hasattr(structure_func, "_direct_dispatch")
                        and registry is not None
                        and function_dispatch is not None
                        and isinstance(handler_pairs, Sized)
                    ):
                        global_converter = candidate_converter
                        global_structure_func = structure_func
                        global_single_registry = registry
                        global_function_dispatch = function_dispatch
                        global_handler_pairs = handler_pairs
                        has_union_registry = hasattr(candidate_converter, "_union_struct_registry")
                        global_converter_valid = True
    default_converter_structure: Callable[[Any, Any], Any] | None = None
    if global_converter_valid and global_converter is not None:
        default_converter_structure = _build_default_cattrs_structure(global_converter)
    attrs_asdict = cast("Callable[[Any], dict[str, Any]] | None", import_optional_attr("attrs", "asdict"))
    attrs_nothing = import_optional_attr("attrs", "NOTHING")
    attrs_factory_type = cast("type[Any] | None", import_optional_attr("attrs", "Factory"))
    return _AttrsRuntimeState(
        generation=generation,
        cattrs_installed=cattrs_installed,
        cattrs_mod_dict=cattrs_mod_dict,
        cattrs_structure=cattrs_structure,
        cattrs_unstructure=cattrs_unstructure,
        default_converter_structure=default_converter_structure,
        global_converter=global_converter,
        global_converter_valid=global_converter_valid,
        global_structure_func=global_structure_func,
        global_single_registry=global_single_registry,
        global_function_dispatch=global_function_dispatch,
        global_handler_pairs=global_handler_pairs,
        has_union_registry=has_union_registry,
        default_single_registry=default_single_registry,
        default_handler_count=default_handler_count,
        attrs_asdict=attrs_asdict,
        attrs_nothing=attrs_nothing,
        attrs_factory_type=attrs_factory_type,
    )


def _is_unmodified_global_converter(state: _AttrsRuntimeState) -> bool:
    """Return whether ``cattrs.global_converter`` matches an unmodified default converter.

    Verifies cached converter identity, ``forbid_extra_keys``, direct and union
    dispatch maps, function-dispatch handler count, and C-level single-dispatch
    registry equality in O(1) without Python-level registry iteration, while
    immediately triggering fallback when custom structure hooks are registered.
    """
    if not state.cattrs_installed:
        return True
    if not state.global_converter_valid:
        return False
    mod_dict = state.cattrs_mod_dict
    if mod_dict is None or mod_dict.get("structure") is not state.cattrs_structure:
        return False
    global_converter = state.global_converter
    if mod_dict.get("global_converter") is not global_converter or global_converter is None:
        return False
    if global_converter.forbid_extra_keys:
        return False
    structure_func = state.global_structure_func
    if global_converter._structure_func is not structure_func:
        return False
    if structure_func._direct_dispatch:
        return False
    if state.has_union_registry and global_converter._union_struct_registry:
        return False
    handler_pairs = state.global_handler_pairs
    if handler_pairs is None or len(handler_pairs) != state.default_handler_count:
        return False
    if state.global_function_dispatch._handler_pairs is not handler_pairs:
        return False
    default_registry = state.default_single_registry
    return default_registry is not None and bool(state.global_single_registry == default_registry)


def _build_attrs_plan(schema_type: type[Any], attrs_nothing: Any, attrs_factory_type: "type[Any] | None") -> _AttrsPlan:
    list_type: Any = GenericAlias(list, (schema_type,))
    tuple_plan = _build_attrs_tuple_plan(schema_type, attrs_nothing, attrs_factory_type)
    return _AttrsPlan(list_type, tuple_plan)


def _build_attrs_tuple_plan(
    schema_type: type[Any], attrs_nothing: Any, attrs_factory_type: "type[Any] | None"
) -> "_AttrsTuplePlan | None":
    if attrs_nothing is None or attrs_factory_type is None:
        return None
    raw_fields = getattr(schema_type, "__attrs_attrs__", None)
    if not raw_fields:
        return None
    if getattr(schema_type, "__attrs_post_init__", None) is not None:
        return None
    if getattr(schema_type, "__attrs_pre_init__", None) is not None:
        return None
    new_fn: Any = schema_type.__new__
    if new_fn is not object.__new__:
        return None
    init_fn = getattr(schema_type, "__init__", None)
    init_code = getattr(init_fn, "__code__", None)
    if init_code is None or not str(init_code.co_filename).startswith("<attrs generated "):
        return None
    try:
        sig = inspect.signature(schema_type)
    except (ValueError, TypeError):
        return None
    params = list(sig.parameters.values())
    if len(params) != len(raw_fields):
        return None
    field_specs: list[tuple[str, tuple[type[Any], ...], bool, Any]] = []
    for attrib, param in zip(raw_fields, params, strict=True):
        if not getattr(attrib, "init", False):
            return None
        if getattr(attrib, "alias", None) != attrib.name:
            return None
        if getattr(attrib, "converter", None) is not None:
            return None
        if getattr(attrib, "validator", None) is not None:
            return None
        if getattr(attrib, "kw_only", False):
            return None
        if param.kind is not inspect.Parameter.POSITIONAL_OR_KEYWORD or param.name != attrib.name:
            return None
        allowed_types = _resolve_attrs_tuple_field_types(getattr(attrib, "type", None))
        if allowed_types is None:
            return None
        default = attrib.default
        if default is attrs_nothing or isinstance(default, attrs_factory_type):
            has_default = False
            default_value: Any = None
        elif type(default) in allowed_types:
            has_default = True
            default_value = default
        else:
            has_default = False
            default_value = None
        field_specs.append((attrib.name, allowed_types, has_default, default_value))
    specs_tuple = tuple(field_specs)
    field_names = tuple(spec[0] for spec in specs_tuple)
    allowed_types_seq = tuple(spec[1] for spec in specs_tuple)
    return _AttrsTuplePlan(field_names, frozenset(field_names), allowed_types_seq, specs_tuple)


def _build_default_cattrs_structure(global_converter: Any) -> "Callable[[Any, Any], Any] | None":
    """Return ``structure`` from a copy of ``global_converter`` with scalar pass-through/parse hooks."""
    copy_fn = getattr(global_converter, "copy", None)
    if not callable(copy_fn):
        return None
    try:
        converter: Any = copy_fn()
        converter.register_structure_hook(
            dt.datetime, lambda value, _cls: value if type(value) is dt.datetime else _convert_to_datetime(value)
        )
        converter.register_structure_hook(
            dt.date, lambda value, _cls: value if type(value) is dt.date else _convert_to_date(value)
        )
        converter.register_structure_hook(
            dt.time, lambda value, _cls: value if type(value) is dt.time else _convert_to_time(value)
        )
        converter.register_structure_hook(
            UUID, lambda value, _cls: value if type(value) is UUID else _convert_to_uuid(value)
        )
        converter.register_structure_hook(
            Decimal, lambda value, _cls: value if type(value) is Decimal else _convert_to_decimal(value)
        )
        return cast("Callable[[Any, Any], Any]", converter.structure)
    except Exception:
        return None


def _resolve_attrs_tuple_field_types(annotation: Any) -> "tuple[type[Any], ...] | None":
    return resolve_union_leaf_types(annotation, _ATTRS_TUPLE_LEAF_TYPES, max_depth=_MAX_FIELD_TYPE_DEPTH)


def _all_exact_dicts(items: Any) -> bool:
    exact = True
    for item in items:
        if type(item) is not dict:
            exact = False
            break
    return exact


def _coerce_attrs_item(item: Any, schema_type: Any, attrs_asdict: "Callable[[Any], dict[str, Any]]") -> Any:
    if isinstance(item, schema_type):
        return item
    if isinstance(item, Mapping):
        return schema_type(**item)
    if is_attrs_instance(item):
        return schema_type(**attrs_asdict(item))
    msg = f"Cannot convert {type(item).__name__} to {schema_type.__name__}"
    raise TypeError(msg)


def _hydrate_single_exact_row(row: "tuple[Any, ...]", schema_type: type[Any], tuple_plan: _AttrsTuplePlan) -> Any:
    allowed_types_seq = tuple_plan.allowed_types_seq
    field_count = len(allowed_types_seq)
    if len(row) != field_count:
        return _TUPLE_HYDRATE_FALLBACK
    if field_count == 1:
        v0 = row[0]
        if type(v0) not in allowed_types_seq[0]:
            return _TUPLE_HYDRATE_FALLBACK
        try:
            return schema_type(v0)
        except Exception:
            return _TUPLE_HYDRATE_FALLBACK
    if field_count == _TWO_FIELDS:
        v0, v1 = row
        if type(v0) not in allowed_types_seq[0] or type(v1) not in allowed_types_seq[1]:
            return _TUPLE_HYDRATE_FALLBACK
        try:
            return schema_type(v0, v1)
        except Exception:
            return _TUPLE_HYDRATE_FALLBACK
    if field_count == _THREE_FIELDS:
        v0, v1, v2 = row
        if (
            type(v0) not in allowed_types_seq[0]
            or type(v1) not in allowed_types_seq[1]
            or type(v2) not in allowed_types_seq[2]
        ):
            return _TUPLE_HYDRATE_FALLBACK
        try:
            return schema_type(v0, v1, v2)
        except Exception:
            return _TUPLE_HYDRATE_FALLBACK
    if field_count == _FOUR_FIELDS:
        v0, v1, v2, v3 = row
        if (
            type(v0) not in allowed_types_seq[0]
            or type(v1) not in allowed_types_seq[1]
            or type(v2) not in allowed_types_seq[2]
            or type(v3) not in allowed_types_seq[3]
        ):
            return _TUPLE_HYDRATE_FALLBACK
        try:
            return schema_type(v0, v1, v2, v3)
        except Exception:
            return _TUPLE_HYDRATE_FALLBACK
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
        try:
            return schema_type(v0, v1, v2, v3, v4)
        except Exception:
            return _TUPLE_HYDRATE_FALLBACK
    for val, allowed in zip(row, allowed_types_seq, strict=False):
        if type(val) not in allowed:
            return _TUPLE_HYDRATE_FALLBACK
    try:
        return schema_type(*row)
    except Exception:
        return _TUPLE_HYDRATE_FALLBACK


def _build_attrs_mapped_plan(
    column_names: "list[str]", tuple_plan: _AttrsTuplePlan, *, allow_extra: bool
) -> "_AttrsMappedPlan | None":
    col_index = {col: idx for idx, col in enumerate(column_names)}
    if len(col_index) != len(column_names):
        return None
    if not allow_extra:
        field_names_set = tuple_plan.field_names_set
        for col in col_index:
            if col not in field_names_set:
                return None
    mapping: list[tuple[bool, int, tuple[type[Any], ...], Any]] = []
    for field_name, allowed_types, has_default, default_value in tuple_plan.field_specs:
        idx = col_index.get(field_name)
        if idx is not None:
            mapping.append((True, idx, allowed_types, None))
        elif has_default:
            mapping.append((False, 0, allowed_types, default_value))
        else:
            return None
    return _AttrsMappedPlan(len(column_names), tuple(mapping))


def _hydrate_single_mapped_row(row: "tuple[Any, ...]", schema_type: type[Any], mapped_plan: _AttrsMappedPlan) -> Any:
    if len(row) != mapped_plan.expected_len:
        return _TUPLE_HYDRATE_FALLBACK
    args = _build_mapped_row_args(row, mapped_plan.mapping)
    if args is None:
        return _TUPLE_HYDRATE_FALLBACK
    try:
        return schema_type(*args)
    except Exception:
        return _TUPLE_HYDRATE_FALLBACK


def _build_mapped_row_args(
    row: "tuple[Any, ...]", mapping: "tuple[tuple[bool, int, tuple[type[Any], ...], Any], ...]"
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
