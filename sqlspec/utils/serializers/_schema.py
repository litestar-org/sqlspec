"""Schema dumping and cache helpers for ``sqlspec.utils.serializers``."""

import datetime as dt
import os
import sys
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import fields as dataclasses_fields
from decimal import Decimal
from enum import Enum
from threading import RLock
from types import GenericAlias, UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Final,
    Literal,
    Union,
    cast,
    final,
    get_args,
    get_origin,
    get_type_hints,
)
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec._typing import msgspec_asdict, msgspec_to_builtins
from sqlspec.typing import MSGSPEC_INSTALLED, UNSET, ArrowReturnFormat, Empty, UnsetType, msgspec_fields
from sqlspec.utils import module_loader
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.schema._coercers import partial_evict_dict
from sqlspec.utils.serializers._json import JSONTypeEncoder
from sqlspec.utils.type_guards import (
    _reset_msgspec_rename_caches,
    dataclass_to_dict,
    has_dict_attribute,
    is_attrs_instance,
    is_dataclass_instance,
    is_dict,
    is_msgspec_struct,
    is_pydantic_model,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

__all__ = (
    "AttrsDumper",
    "DataclassDumper",
    "MsgspecDumper",
    "PydanticDumper",
    "SchemaSerializer",
    "get_collection_serializer",
    "get_serializer_metrics",
    "reset_serializer_cache",
    "schema_dump",
    "serialize_collection",
)

DEBUG_ENV_FLAG: Final[str] = "SQLSPEC_DEBUG_PIPELINE_CACHE"
_PRIMITIVE_TYPES: Final[tuple[type[Any], ...]] = (str, bytes, int, float, bool)
_PRIMITIVE_TYPES_SET: Final[frozenset[type[Any]]] = frozenset(_PRIMITIVE_TYPES)
_SCALAR_PASSTHROUGH_TYPES: Final[frozenset[type[Any]]] = frozenset((
    str,
    bytes,
    int,
    float,
    bool,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    Decimal,
    UUID,
))
_TO_BUILTINS_PASSTHROUGH_TYPES: Final[tuple[type[Any], ...]] = (
    bytes,
    bytearray,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    Decimal,
    UUID,
)
_DATACLASS_PASSTHROUGH_TYPES: Final[frozenset[type[Any]]] = _SCALAR_PASSTHROUGH_TYPES | frozenset((
    dict,
    list,
    tuple,
    set,
    frozenset,
))
_SCHEMA_SERIALIZER_CACHE_MAX_SIZE: Final[int] = 1000
_DUMPER_CACHE_MAX_SIZE: Final[int] = 1024
_NONE_TYPE: Final[type[None]] = type(None)
_TO_BUILTINS_SAFE_SCALARS: Final[frozenset[type[Any]]] = frozenset((
    int,
    str,
    float,
    bool,
    _NONE_TYPE,
    UnsetType,
    bytes,
    bytearray,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    Decimal,
    UUID,
))
_TO_BUILTINS_SAFE_DICT_KEY_SCALARS: Final[frozenset[type[Any]]] = frozenset((
    int,
    str,
    float,
    bool,
    _NONE_TYPE,
    bytes,
    dt.datetime,
    dt.date,
    dt.time,
    dt.timedelta,
    Decimal,
    UUID,
))
_TO_BUILTINS_SAFE_LITERAL_TYPES: Final[frozenset[type[Any]]] = frozenset((int, str, bool, bytes, _NONE_TYPE))
_CACHE_MISS: Final = object()
_MAPPING_TYPE_ARGS: Final[int] = 2
_MAX_FLAT_TYPE_DEPTH: Final[int] = 8
_TWO_FIELDS: Final[int] = 2
_THREE_FIELDS: Final[int] = 3
_FOUR_FIELDS: Final[int] = 4
_FIVE_FIELDS: Final[int] = 5


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class MsgspecDumper:
    """Compiled ``msgspec.Struct`` dumper with unified field-pair, flatness, and ``to_builtins`` caching.

    Stores ``(field_pairs, is_flat, supports_to_builtins)`` together in a single
    copy-on-write cache keyed by ``(schema_type, wire_format)`` with partial
    half-eviction. Unrolls 1 to 5 flat field dumps directly for both
    ``exclude_unset=True`` and ``exclude_unset=False`` modes, and delegates
    wide flat structs, nested pure-scalar structs, and exact homogeneous lists
    to C-level ``msgspec.to_builtins(..., builtin_types=...)`` only when all
    semantic safety invariants hold.
    """

    _plan_cache: ClassVar["dict[tuple[type[Any], bool], tuple[tuple[tuple[str, str], ...], bool, bool]]"] = {}
    _cache_max_size: ClassVar[int] = _DUMPER_CACHE_MAX_SIZE

    __slots__ = (
        "_arity",
        "_exclude_unset",
        "_f0",
        "_f1",
        "_f2",
        "_f3",
        "_f4",
        "_field_pairs",
        "_is_flat",
        "_k0",
        "_k1",
        "_k2",
        "_k3",
        "_k4",
        "_schema_type",
        "_use_to_builtins",
        "_wire_format",
    )

    def __init__(
        self,
        field_pairs: "tuple[tuple[str, str], ...]",
        *,
        exclude_unset: bool,
        wire_format: bool,
        is_flat: bool,
        schema_type: "type[Any] | None" = None,
        use_to_builtins: bool = False,
    ) -> None:
        self._field_pairs = field_pairs
        self._exclude_unset = exclude_unset
        self._wire_format = wire_format
        self._is_flat = is_flat
        self._schema_type = schema_type
        self._use_to_builtins = use_to_builtins and exclude_unset and msgspec_to_builtins is not None
        arity = len(field_pairs)
        self._arity = arity
        self._k0 = field_pairs[0][0] if arity >= 1 else ""
        self._f0 = field_pairs[0][1] if arity >= 1 else ""
        self._k1 = field_pairs[1][0] if arity >= _TWO_FIELDS else ""
        self._f1 = field_pairs[1][1] if arity >= _TWO_FIELDS else ""
        self._k2 = field_pairs[2][0] if arity >= _THREE_FIELDS else ""
        self._f2 = field_pairs[2][1] if arity >= _THREE_FIELDS else ""
        self._k3 = field_pairs[3][0] if arity >= _FOUR_FIELDS else ""
        self._f3 = field_pairs[3][1] if arity >= _FOUR_FIELDS else ""
        self._k4 = field_pairs[4][0] if arity >= _FIVE_FIELDS else ""
        self._f4 = field_pairs[4][1] if arity >= _FIVE_FIELDS else ""

    @classmethod
    def reset_cache(cls) -> None:
        """Clear cached msgspec struct dumping plans."""
        with _SERIALIZER_LOCK:
            cls._plan_cache = {}

    @classmethod
    def resolve_plan(
        cls, schema_type: type[Any], *, wire_format: bool
    ) -> "tuple[tuple[tuple[str, str], ...], bool, bool]":
        """Return or compute ``(field_pairs, is_flat, supports_to_builtins)`` for a msgspec Struct type."""
        cache_key = (schema_type, wire_format)
        cached = cls._plan_cache.get(cache_key)
        if cached is not None:
            return cached
        if not MSGSPEC_INSTALLED:
            msg = "msgspec is required to serialize msgspec.Struct values"
            raise RuntimeError(msg)

        generation = _SERIALIZER_RESET_GENERATION
        raw_fields = msgspec_fields(schema_type)
        if wire_format:
            pairs = tuple((field.encode_name, field.name) for field in raw_fields)
        else:
            pairs = tuple((field.name, field.name) for field in raw_fields)
        is_flat = True
        for field in raw_fields:
            if _field_type_has_nested_struct(field.type):
                is_flat = False
                break
        supports_to_builtins = msgspec_to_builtins is not None and _struct_supports_to_builtins(
            schema_type, wire_format=wire_format, raw_fields=raw_fields
        )
        plan = (pairs, is_flat, supports_to_builtins)

        with _SERIALIZER_LOCK:
            if generation != _SERIALIZER_RESET_GENERATION:
                return plan
            current = cls._plan_cache
            existing = current.get(cache_key)
            if existing is not None:
                return existing
            new_cache: dict[tuple[type[Any], bool], tuple[tuple[tuple[str, str], ...], bool, bool]] = (
                partial_evict_dict(current, cls._cache_max_size)
            )
            new_cache[cache_key] = plan
            cls._plan_cache = new_cache
        return plan

    @classmethod
    def for_type(
        cls, schema_type: type[Any], *, exclude_unset: bool, wire_format: bool
    ) -> "Callable[[Any], dict[str, Any]]":
        """Build a msgspec dumper or return ``msgspec.structs.asdict`` for flat defaults."""
        field_pairs, is_flat, supports_to_builtins = cls.resolve_plan(schema_type, wire_format=wire_format)
        if is_flat and not exclude_unset and not wire_format and msgspec_asdict is not None:
            return msgspec_asdict
        return cls(
            field_pairs,
            exclude_unset=exclude_unset,
            wire_format=wire_format,
            is_flat=is_flat,
            schema_type=schema_type,
            use_to_builtins=supports_to_builtins and exclude_unset,
        )

    def __call__(self, value: Any) -> "dict[str, Any]":
        """Dump one msgspec Struct instance into a dictionary."""
        if self._is_flat:
            if not self._exclude_unset:
                return self._dump_flat_include_unset_one(value)
            if self._arity <= _FIVE_FIELDS:
                return self._dump_flat_exclude_unset_one(value)
            if self._use_to_builtins and type(value) is self._schema_type and msgspec_to_builtins is not None:
                try:
                    return cast(
                        "dict[str, Any]", msgspec_to_builtins(value, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES)
                    )
                except TypeError:
                    pass
            return self._dump_flat_exclude_unset_one(value)
        if self._use_to_builtins and type(value) is self._schema_type and msgspec_to_builtins is not None:
            try:
                return cast("dict[str, Any]", msgspec_to_builtins(value, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES))
            except TypeError:
                pass
        return self._dump_struct(value, self._field_pairs, self._exclude_unset, self._wire_format)

    def dump_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        """Dump an iterable of msgspec Struct instances into dictionaries."""
        if self._is_flat:
            if not self._exclude_unset:
                return self._dump_flat_include_unset_many(items)
            if self._arity <= _FIVE_FIELDS:
                return self._dump_flat_exclude_unset_many(items)
        if self._use_to_builtins and msgspec_to_builtins is not None and type(items) is list:
            if not items:
                return []
            schema_type = self._schema_type
            all_exact = True
            for item in items:
                if type(item) is not schema_type:
                    all_exact = False
                    break
            if all_exact:
                try:
                    return cast(
                        "list[dict[str, Any]]", msgspec_to_builtins(items, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES)
                    )
                except TypeError:
                    pass
        if self._is_flat:
            return self._dump_flat_exclude_unset_many(items)
        field_pairs = self._field_pairs
        exclude_unset = self._exclude_unset
        wire_format = self._wire_format
        if self._use_to_builtins and msgspec_to_builtins is not None:
            schema_type = self._schema_type
            to_builtins = msgspec_to_builtins
            results: list[dict[str, Any]] = []
            append = results.append
            for item in items:
                if type(item) is schema_type:
                    try:
                        append(cast("dict[str, Any]", to_builtins(item, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES)))
                        continue
                    except TypeError:
                        pass
                append(self._dump_struct(item, field_pairs, exclude_unset, wire_format))
            return results
        return [self._dump_struct(item, field_pairs, exclude_unset, wire_format) for item in items]

    def _dump_exact_list(self, items: "list[Any]") -> "list[dict[str, Any]]":
        if self._is_flat:
            if not self._exclude_unset:
                return self._dump_flat_include_unset_many(items)
            if self._arity <= _FIVE_FIELDS:
                return self._dump_flat_exclude_unset_many(items)
        if self._use_to_builtins and msgspec_to_builtins is not None:
            try:
                return cast(
                    "list[dict[str, Any]]", msgspec_to_builtins(items, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES)
                )
            except TypeError:
                pass
        if self._is_flat:
            return self._dump_flat_exclude_unset_many(items)
        field_pairs = self._field_pairs
        exclude_unset = self._exclude_unset
        wire_format = self._wire_format
        return [self._dump_struct(item, field_pairs, exclude_unset, wire_format) for item in items]

    def _dump_flat_include_unset_one(self, value: Any) -> "dict[str, Any]":
        arity = self._arity
        if arity == 1:
            return {self._k0: getattr(value, self._f0)}
        if arity == _TWO_FIELDS:
            return {self._k0: getattr(value, self._f0), self._k1: getattr(value, self._f1)}
        if arity == _THREE_FIELDS:
            return {
                self._k0: getattr(value, self._f0),
                self._k1: getattr(value, self._f1),
                self._k2: getattr(value, self._f2),
            }
        if arity == _FOUR_FIELDS:
            return {
                self._k0: getattr(value, self._f0),
                self._k1: getattr(value, self._f1),
                self._k2: getattr(value, self._f2),
                self._k3: getattr(value, self._f3),
            }
        if arity == _FIVE_FIELDS:
            return {
                self._k0: getattr(value, self._f0),
                self._k1: getattr(value, self._f1),
                self._k2: getattr(value, self._f2),
                self._k3: getattr(value, self._f3),
                self._k4: getattr(value, self._f4),
            }
        if arity == 0:
            return {}
        return {output_name: getattr(value, field_name) for output_name, field_name in self._field_pairs}

    def _dump_flat_include_unset_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        arity = self._arity
        if arity == 1:
            k0, f0 = self._k0, self._f0
            return [{k0: getattr(item, f0)} for item in items]
        if arity == _TWO_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            return [{k0: getattr(item, f0), k1: getattr(item, f1)} for item in items]
        if arity == _THREE_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            return [{k0: getattr(item, f0), k1: getattr(item, f1), k2: getattr(item, f2)} for item in items]
        if arity == _FOUR_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            k3, f3 = self._k3, self._f3
            return [
                {k0: getattr(item, f0), k1: getattr(item, f1), k2: getattr(item, f2), k3: getattr(item, f3)}
                for item in items
            ]
        if arity == _FIVE_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            k3, f3 = self._k3, self._f3
            k4, f4 = self._k4, self._f4
            return [
                {
                    k0: getattr(item, f0),
                    k1: getattr(item, f1),
                    k2: getattr(item, f2),
                    k3: getattr(item, f3),
                    k4: getattr(item, f4),
                }
                for item in items
            ]
        if arity == 0:
            return [{} for _ in items]
        field_pairs = self._field_pairs
        return [{output_name: getattr(item, field_name) for output_name, field_name in field_pairs} for item in items]

    def _dump_flat_exclude_unset_one(self, value: Any) -> "dict[str, Any]":
        arity = self._arity
        if arity == 0:
            return {}
        if arity == 1:
            v0 = getattr(value, self._f0)
            return {} if v0 is UNSET else {self._k0: v0}
        result: dict[str, Any] = {}
        if arity == _TWO_FIELDS:
            v0 = getattr(value, self._f0)
            if v0 is not UNSET:
                result[self._k0] = v0
            v1 = getattr(value, self._f1)
            if v1 is not UNSET:
                result[self._k1] = v1
            return result
        if arity == _THREE_FIELDS:
            v0 = getattr(value, self._f0)
            if v0 is not UNSET:
                result[self._k0] = v0
            v1 = getattr(value, self._f1)
            if v1 is not UNSET:
                result[self._k1] = v1
            v2 = getattr(value, self._f2)
            if v2 is not UNSET:
                result[self._k2] = v2
            return result
        if arity == _FOUR_FIELDS:
            v0 = getattr(value, self._f0)
            if v0 is not UNSET:
                result[self._k0] = v0
            v1 = getattr(value, self._f1)
            if v1 is not UNSET:
                result[self._k1] = v1
            v2 = getattr(value, self._f2)
            if v2 is not UNSET:
                result[self._k2] = v2
            v3 = getattr(value, self._f3)
            if v3 is not UNSET:
                result[self._k3] = v3
            return result
        if arity == _FIVE_FIELDS:
            v0 = getattr(value, self._f0)
            if v0 is not UNSET:
                result[self._k0] = v0
            v1 = getattr(value, self._f1)
            if v1 is not UNSET:
                result[self._k1] = v1
            v2 = getattr(value, self._f2)
            if v2 is not UNSET:
                result[self._k2] = v2
            v3 = getattr(value, self._f3)
            if v3 is not UNSET:
                result[self._k3] = v3
            v4 = getattr(value, self._f4)
            if v4 is not UNSET:
                result[self._k4] = v4
            return result
        for output_name, field_name in self._field_pairs:
            field_value = getattr(value, field_name)
            if field_value is not UNSET:
                result[output_name] = field_value
        return result

    def _dump_flat_exclude_unset_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        arity = self._arity
        if arity == 0:
            return [{} for _ in items]
        unset = UNSET
        if arity == 1:
            k0, f0 = self._k0, self._f0
            return [{} if (v0 := getattr(item, f0)) is unset else {k0: v0} for item in items]
        results: list[dict[str, Any]] = []
        append = results.append
        if arity == _TWO_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            for item in items:
                row: dict[str, Any] = {}
                v0 = getattr(item, f0)
                if v0 is not unset:
                    row[k0] = v0
                v1 = getattr(item, f1)
                if v1 is not unset:
                    row[k1] = v1
                append(row)
            return results
        if arity == _THREE_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            for item in items:
                row = {}
                v0 = getattr(item, f0)
                if v0 is not unset:
                    row[k0] = v0
                v1 = getattr(item, f1)
                if v1 is not unset:
                    row[k1] = v1
                v2 = getattr(item, f2)
                if v2 is not unset:
                    row[k2] = v2
                append(row)
            return results
        if arity == _FOUR_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            k3, f3 = self._k3, self._f3
            for item in items:
                row = {}
                v0 = getattr(item, f0)
                if v0 is not unset:
                    row[k0] = v0
                v1 = getattr(item, f1)
                if v1 is not unset:
                    row[k1] = v1
                v2 = getattr(item, f2)
                if v2 is not unset:
                    row[k2] = v2
                v3 = getattr(item, f3)
                if v3 is not unset:
                    row[k3] = v3
                append(row)
            return results
        if arity == _FIVE_FIELDS:
            k0, f0 = self._k0, self._f0
            k1, f1 = self._k1, self._f1
            k2, f2 = self._k2, self._f2
            k3, f3 = self._k3, self._f3
            k4, f4 = self._k4, self._f4
            for item in items:
                row = {}
                v0 = getattr(item, f0)
                if v0 is not unset:
                    row[k0] = v0
                v1 = getattr(item, f1)
                if v1 is not unset:
                    row[k1] = v1
                v2 = getattr(item, f2)
                if v2 is not unset:
                    row[k2] = v2
                v3 = getattr(item, f3)
                if v3 is not unset:
                    row[k3] = v3
                v4 = getattr(item, f4)
                if v4 is not unset:
                    row[k4] = v4
                append(row)
            return results
        field_pairs = self._field_pairs
        return [
            {
                output_name: field_value
                for output_name, field_name in field_pairs
                if (field_value := getattr(item, field_name)) is not unset
            }
            for item in items
        ]

    @classmethod
    def _dump_nested(cls, value: Any, *, exclude_unset: bool, wire_format: bool) -> Any:
        if value is None or isinstance(value, type):
            return value
        value_type = type(value)
        if value_type in _SCALAR_PASSTHROUGH_TYPES:
            return value
        if hasattr(value_type, "__struct_fields__") and is_msgspec_struct(value):
            field_pairs, is_flat, supports_to_builtins = cls.resolve_plan(value_type, wire_format=wire_format)
            if is_flat and not exclude_unset and not wire_format and msgspec_asdict is not None:
                return msgspec_asdict(value)
            if exclude_unset and supports_to_builtins and msgspec_to_builtins is not None:
                try:
                    return cast(
                        "dict[str, Any]", msgspec_to_builtins(value, builtin_types=_TO_BUILTINS_PASSTHROUGH_TYPES)
                    )
                except TypeError:
                    pass
            return cls._dump_struct(value, field_pairs, exclude_unset, wire_format)
        if value_type is list or isinstance(value, list):
            return [cls._dump_nested(item, exclude_unset=exclude_unset, wire_format=wire_format) for item in value]
        if value_type is tuple or isinstance(value, tuple):
            return tuple(cls._dump_nested(item, exclude_unset=exclude_unset, wire_format=wire_format) for item in value)
        if value_type is dict or isinstance(value, dict):
            return {
                key: cls._dump_nested(item, exclude_unset=exclude_unset, wire_format=wire_format)
                for key, item in value.items()
            }
        return value

    @classmethod
    def _dump_struct(
        cls, value: Any, field_pairs: "tuple[tuple[str, str], ...]", exclude_unset: bool, wire_format: bool
    ) -> "dict[str, Any]":
        scalars = _SCALAR_PASSTHROUGH_TYPES
        result: dict[str, Any] = {}
        if not exclude_unset:
            for output_name, field_name in field_pairs:
                field_value = getattr(value, field_name)
                result[output_name] = (
                    field_value
                    if (field_value is None or type(field_value) in scalars)
                    else cls._dump_nested(field_value, exclude_unset=False, wire_format=wire_format)
                )
            return result
        for output_name, field_name in field_pairs:
            field_value = getattr(value, field_name)
            if field_value is UNSET:
                continue
            result[output_name] = (
                field_value
                if (field_value is None or type(field_value) in scalars)
                else cls._dump_nested(field_value, exclude_unset=True, wire_format=wire_format)
            )
        return result


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PydanticDumper:
    """Compiled Pydantic v2 dumper backed by ``SchemaSerializer`` fast paths.

    Uses ``cls.__pydantic_serializer__.to_python`` for single items and
    ``TypeAdapter(list[cls]).serializer.to_python`` for homogeneous exact-type
    batches when ``cls.__pydantic_complete__`` is ``True``, the serializer is a
    native ``SchemaSerializer``, ``cls.model_dump is BaseModel.model_dump``, and
    ``exclude_unset`` is ``False``. Falls back to ``obj.model_dump`` otherwise
    without caching incomplete ``MockValSer`` entries.
    """

    _plan_cache: ClassVar["dict[type[Any], tuple[Any, Any] | None]"] = {}
    _cache_max_size: ClassVar[int] = _DUMPER_CACHE_MAX_SIZE

    __slots__ = ("_exclude_unset", "_is_cacheable", "_list_serializer", "_schema_type", "_serializer")

    def __init__(
        self, schema_type: type[Any], *, exclude_unset: bool, serializer: Any, list_serializer: Any, is_cacheable: bool
    ) -> None:
        self._schema_type = schema_type
        self._exclude_unset = exclude_unset
        self._serializer = serializer
        self._list_serializer = list_serializer
        self._is_cacheable = is_cacheable

    @property
    def is_cacheable(self) -> bool:
        """Whether this dumper may be stored in the pipeline cache."""
        return self._is_cacheable

    @classmethod
    def reset_cache(cls) -> None:
        """Clear cached Pydantic serializer plans."""
        with _SERIALIZER_LOCK:
            cls._plan_cache = {}

    @classmethod
    def resolve_plan(cls, schema_type: type[Any]) -> "tuple[Any, Any] | None":
        """Return cached ``(item_serializer, list_serializer)`` when fast path is safe."""
        if getattr(schema_type, "__pydantic_complete__", False) is not True:
            return None
        cached = cls._plan_cache.get(schema_type, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("tuple[Any, Any] | None", cached)

        generation = _SERIALIZER_RESET_GENERATION
        plan = cls._build_plan(schema_type)
        with _SERIALIZER_LOCK:
            if generation != _SERIALIZER_RESET_GENERATION:
                return plan
            current = cls._plan_cache
            existing = current.get(schema_type, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("tuple[Any, Any] | None", existing)
            new_cache: dict[type[Any], tuple[Any, Any] | None] = partial_evict_dict(current, cls._cache_max_size)
            new_cache[schema_type] = plan
            cls._plan_cache = new_cache
        return plan

    @classmethod
    def for_type(cls, schema_type: type[Any], *, exclude_unset: bool) -> "PydanticDumper":
        """Construct a Pydantic v2 dumper for ``schema_type`` and ``exclude_unset``."""
        if getattr(schema_type, "__pydantic_complete__", False) is not True:
            return cls(
                schema_type, exclude_unset=exclude_unset, serializer=None, list_serializer=None, is_cacheable=False
            )
        if exclude_unset:
            return cls(schema_type, exclude_unset=True, serializer=None, list_serializer=None, is_cacheable=True)
        plan = cls.resolve_plan(schema_type)
        if plan is not None:
            return cls(schema_type, exclude_unset=False, serializer=plan[0], list_serializer=plan[1], is_cacheable=True)
        return cls(schema_type, exclude_unset=False, serializer=None, list_serializer=None, is_cacheable=True)

    def __call__(self, value: Any) -> "dict[str, Any]":
        """Dump one Pydantic v2 model instance into a dictionary."""
        serializer = self._serializer
        if serializer is not None and type(value) is self._schema_type:
            return cast("dict[str, Any]", serializer.to_python(value, mode="python"))
        return cast("dict[str, Any]", value.model_dump(exclude_unset=self._exclude_unset))

    def dump_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        """Dump an iterable of Pydantic v2 model instances into dictionaries."""
        list_serializer = self._list_serializer
        schema_type = self._schema_type
        if list_serializer is not None and type(items) is list:
            if not items:
                return []
            all_exact = True
            for item in items:
                if type(item) is not schema_type:
                    all_exact = False
                    break
            if all_exact:
                return cast("list[dict[str, Any]]", list_serializer.to_python(items, mode="python"))
        serializer = self._serializer
        exclude_unset = self._exclude_unset
        if serializer is not None:
            return [
                cast("dict[str, Any]", serializer.to_python(item, mode="python"))
                if type(item) is schema_type
                else cast("dict[str, Any]", item.model_dump(exclude_unset=exclude_unset))
                for item in items
            ]
        return [cast("dict[str, Any]", item.model_dump(exclude_unset=exclude_unset)) for item in items]

    def _dump_exact_list(self, items: "list[Any]") -> "list[dict[str, Any]]":
        list_serializer = self._list_serializer
        if list_serializer is not None:
            return cast("list[dict[str, Any]]", list_serializer.to_python(items, mode="python"))
        serializer = self._serializer
        if serializer is not None:
            return [cast("dict[str, Any]", serializer.to_python(item, mode="python")) for item in items]
        exclude_unset = self._exclude_unset
        return [cast("dict[str, Any]", item.model_dump(exclude_unset=exclude_unset)) for item in items]

    @staticmethod
    def _build_plan(schema_type: type[Any]) -> "tuple[Any, Any] | None":
        raw_serializer = getattr(schema_type, "__pydantic_serializer__", None)
        if raw_serializer is None or type(raw_serializer).__name__ != "SchemaSerializer":
            return None
        pydantic_mod = sys.modules.get("pydantic")
        base_model_cls = getattr(pydantic_mod, "BaseModel", None) if pydantic_mod is not None else None
        if base_model_cls is None or not issubclass(schema_type, base_model_cls):
            return None
        if schema_type.model_dump is not base_model_cls.model_dump:
            return None

        list_serializer: Any = None
        type_adapter_cls = getattr(pydantic_mod, "TypeAdapter", None)
        if type_adapter_cls is not None:
            list_type: Any = GenericAlias(list, (schema_type,))
            adapter: Any = None
            try:
                adapter = type_adapter_cls(list_type)
            except Exception:
                adapter = None
            if adapter is not None:
                candidate = getattr(adapter, "serializer", None)
                if candidate is not None and type(candidate).__name__ == "SchemaSerializer":
                    list_serializer = candidate
        return (raw_serializer, list_serializer)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DataclassDumper:
    """Compiled dataclass dumper with unrolled builders for flat scalar models.

    Caches ``(field_names, is_flat)`` per dataclass type via module-level
    ``dataclasses_fields``, unrolls direct dict construction for 1 to 5 flat
    scalar fields when ``exclude_unset`` is ``False``, and preserves full
    ``slots=True``, nested container/dataclass, and ``exclude_unset=True``
    semantics.
    """

    _plan_cache: ClassVar["dict[type[Any], tuple[tuple[str, ...], bool]]"] = {}
    _cache_max_size: ClassVar[int] = _DUMPER_CACHE_MAX_SIZE

    __slots__ = ("_arity", "_exclude_unset", "_f0", "_f1", "_f2", "_f3", "_f4", "_field_names", "_is_flat")

    def __init__(self, field_names: "tuple[str, ...]", *, exclude_unset: bool, is_flat: bool) -> None:
        self._field_names = field_names
        self._exclude_unset = exclude_unset
        self._is_flat = is_flat
        arity = len(field_names)
        self._arity = arity
        self._f0 = field_names[0] if arity >= 1 else ""
        self._f1 = field_names[1] if arity >= _TWO_FIELDS else ""
        self._f2 = field_names[2] if arity >= _THREE_FIELDS else ""
        self._f3 = field_names[3] if arity >= _FOUR_FIELDS else ""
        self._f4 = field_names[4] if arity >= _FIVE_FIELDS else ""

    @classmethod
    def reset_cache(cls) -> None:
        """Clear cached dataclass dumping plans."""
        with _SERIALIZER_LOCK:
            cls._plan_cache = {}

    @classmethod
    def resolve_plan(cls, schema_type: type[Any]) -> "tuple[tuple[str, ...], bool]":
        """Return or compute ``(field_names, is_flat)`` for a dataclass type."""
        cached = cls._plan_cache.get(schema_type)
        if cached is not None:
            return cached

        generation = _SERIALIZER_RESET_GENERATION
        raw_fields = dataclasses_fields(schema_type)
        field_names = tuple(field.name for field in raw_fields)
        if not raw_fields:
            is_flat = True
        else:
            raw_types = tuple((field.name, field.type) for field in raw_fields)
            resolved_types = _resolve_field_types(schema_type, raw_types)
            is_flat = resolved_types is not None and all(
                _field_type_is_flat_scalar(field_type) for field_type in resolved_types
            )
        plan = (field_names, is_flat)

        with _SERIALIZER_LOCK:
            if generation != _SERIALIZER_RESET_GENERATION:
                return plan
            current = cls._plan_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[type[Any], tuple[tuple[str, ...], bool]] = partial_evict_dict(current, cls._cache_max_size)
            new_cache[schema_type] = plan
            cls._plan_cache = new_cache
        return plan

    @classmethod
    def for_type(cls, schema_type: type[Any], *, exclude_unset: bool) -> "DataclassDumper":
        """Construct a dataclass dumper for ``schema_type`` and ``exclude_unset``."""
        field_names, is_flat = cls.resolve_plan(schema_type)
        return cls(field_names, exclude_unset=exclude_unset, is_flat=is_flat)

    def __call__(self, value: Any) -> "dict[str, Any]":
        """Dump one dataclass instance into a dictionary."""
        if self._is_flat and not self._exclude_unset:
            return self._dump_flat_one(value)
        return self._dump_general_one(value)

    def dump_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        """Dump an iterable of dataclass instances into dictionaries."""
        if self._is_flat and not self._exclude_unset:
            return self._dump_flat_many(items)
        return [self._dump_general_one(item) for item in items]

    def _dump_flat_one(self, value: Any) -> "dict[str, Any]":
        arity = self._arity
        if arity == 1:
            f0 = self._f0
            return {f0: getattr(value, f0)}
        if arity == _TWO_FIELDS:
            f0 = self._f0
            f1 = self._f1
            return {f0: getattr(value, f0), f1: getattr(value, f1)}
        if arity == _THREE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            return {f0: getattr(value, f0), f1: getattr(value, f1), f2: getattr(value, f2)}
        if arity == _FOUR_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            return {f0: getattr(value, f0), f1: getattr(value, f1), f2: getattr(value, f2), f3: getattr(value, f3)}
        if arity == _FIVE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            f4 = self._f4
            return {
                f0: getattr(value, f0),
                f1: getattr(value, f1),
                f2: getattr(value, f2),
                f3: getattr(value, f3),
                f4: getattr(value, f4),
            }
        if arity == 0:
            return {}
        return {name: getattr(value, name) for name in self._field_names}

    def _dump_flat_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        arity = self._arity
        if arity == 1:
            f0 = self._f0
            return [{f0: getattr(item, f0)} for item in items]
        if arity == _TWO_FIELDS:
            f0 = self._f0
            f1 = self._f1
            return [{f0: getattr(item, f0), f1: getattr(item, f1)} for item in items]
        if arity == _THREE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            return [{f0: getattr(item, f0), f1: getattr(item, f1), f2: getattr(item, f2)} for item in items]
        if arity == _FOUR_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            return [
                {f0: getattr(item, f0), f1: getattr(item, f1), f2: getattr(item, f2), f3: getattr(item, f3)}
                for item in items
            ]
        if arity == _FIVE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            f4 = self._f4
            return [
                {
                    f0: getattr(item, f0),
                    f1: getattr(item, f1),
                    f2: getattr(item, f2),
                    f3: getattr(item, f3),
                    f4: getattr(item, f4),
                }
                for item in items
            ]
        if arity == 0:
            return [{} for _ in items]
        names = self._field_names
        return [{name: getattr(item, name) for name in names} for item in items]

    def _dump_general_one(self, value: Any) -> "dict[str, Any]":
        result: dict[str, Any] = {}
        exclude_unset = self._exclude_unset
        if self._is_flat:
            for name in self._field_names:
                field_value = getattr(value, name)
                if field_value is not Empty:
                    result[name] = field_value
            return result
        passthrough = _DATACLASS_PASSTHROUGH_TYPES
        for name in self._field_names:
            field_value = getattr(value, name)
            if exclude_unset and field_value is Empty:
                continue
            if field_value is None or type(field_value) in passthrough:
                result[name] = field_value
            elif is_dataclass_instance(field_value):
                result[name] = dataclass_to_dict(field_value, exclude_empty=exclude_unset)
            else:
                result[name] = field_value
        return result


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class AttrsDumper:
    """Compiled ``attrs`` dumper with flat-scalar fast paths.

    Inspects ``cls.__attrs_attrs__`` once per class under a copy-on-write lock
    with partial half-eviction, emits direct dictionaries for flat scalar
    classes without invoking ``attrs.asdict``, and falls back to a
    generation-cached ``attrs.asdict(..., recurse=True)`` handle otherwise.
    """

    _plan_cache: ClassVar["dict[type[Any], tuple[tuple[str, ...], bool]]"] = {}
    _cache_max_size: ClassVar[int] = _DUMPER_CACHE_MAX_SIZE
    _asdict_cache: ClassVar["tuple[int, int, Callable[..., dict[str, Any]] | None] | None"] = None

    __slots__ = ("_arity", "_asdict_fn", "_attr_names", "_f0", "_f1", "_f2", "_f3", "_f4", "_is_flat")

    def __init__(
        self, attr_names: "tuple[str, ...]", *, is_flat: bool, asdict_fn: "Callable[..., dict[str, Any]] | None"
    ) -> None:
        self._attr_names = attr_names
        self._is_flat = is_flat
        self._asdict_fn = asdict_fn
        arity = len(attr_names)
        self._arity = arity
        self._f0 = attr_names[0] if arity >= 1 else ""
        self._f1 = attr_names[1] if arity >= _TWO_FIELDS else ""
        self._f2 = attr_names[2] if arity >= _THREE_FIELDS else ""
        self._f3 = attr_names[3] if arity >= _FOUR_FIELDS else ""
        self._f4 = attr_names[4] if arity >= _FIVE_FIELDS else ""

    @classmethod
    def reset_cache(cls) -> None:
        """Clear cached attrs dumping plans and resolved ``attrs.asdict`` handle."""
        with _SERIALIZER_LOCK:
            cls._plan_cache = {}
            cls._asdict_cache = None

    @classmethod
    def resolve_plan(cls, schema_type: type[Any]) -> "tuple[tuple[str, ...], bool]":
        """Return or compute ``(attr_names, is_flat)`` for an attrs class."""
        cached = cls._plan_cache.get(schema_type)
        if cached is not None:
            return cached

        generation = _SERIALIZER_RESET_GENERATION
        raw_attrs = getattr(schema_type, "__attrs_attrs__", ())
        attr_names = tuple(attr.name for attr in raw_attrs)
        if not raw_attrs:
            is_flat = True
        else:
            raw_types = tuple((attr.name, getattr(attr, "type", None)) for attr in raw_attrs)
            resolved_types = _resolve_field_types(schema_type, raw_types)
            is_flat = resolved_types is not None and all(
                _field_type_is_flat_scalar(field_type) for field_type in resolved_types
            )
        plan = (attr_names, is_flat)

        with _SERIALIZER_LOCK:
            if generation != _SERIALIZER_RESET_GENERATION:
                return plan
            current = cls._plan_cache
            existing = current.get(schema_type)
            if existing is not None:
                return existing
            new_cache: dict[type[Any], tuple[tuple[str, ...], bool]] = partial_evict_dict(current, cls._cache_max_size)
            new_cache[schema_type] = plan
            cls._plan_cache = new_cache
        return plan

    @classmethod
    def for_type(cls, schema_type: type[Any]) -> "AttrsDumper":
        """Construct an attrs dumper for ``schema_type``."""
        attr_names, is_flat = cls.resolve_plan(schema_type)
        if is_flat:
            return cls(attr_names, is_flat=True, asdict_fn=None)
        return cls(attr_names, is_flat=False, asdict_fn=cls._resolve_asdict())

    def __call__(self, value: Any) -> "dict[str, Any]":
        """Dump one attrs instance into a dictionary."""
        if self._is_flat or self._asdict_fn is None:
            return self._dump_flat_one(value)
        return self._asdict_fn(value, recurse=True)

    def dump_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        """Dump an iterable of attrs instances into dictionaries."""
        if self._is_flat or self._asdict_fn is None:
            return self._dump_flat_many(items)
        asdict_fn = self._asdict_fn
        return [asdict_fn(item, recurse=True) for item in items]

    def _dump_flat_one(self, value: Any) -> "dict[str, Any]":
        arity = self._arity
        if arity == 1:
            f0 = self._f0
            return {f0: getattr(value, f0)}
        if arity == _TWO_FIELDS:
            f0 = self._f0
            f1 = self._f1
            return {f0: getattr(value, f0), f1: getattr(value, f1)}
        if arity == _THREE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            return {f0: getattr(value, f0), f1: getattr(value, f1), f2: getattr(value, f2)}
        if arity == _FOUR_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            return {f0: getattr(value, f0), f1: getattr(value, f1), f2: getattr(value, f2), f3: getattr(value, f3)}
        if arity == _FIVE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            f4 = self._f4
            return {
                f0: getattr(value, f0),
                f1: getattr(value, f1),
                f2: getattr(value, f2),
                f3: getattr(value, f3),
                f4: getattr(value, f4),
            }
        if arity == 0:
            return {}
        return {name: getattr(value, name) for name in self._attr_names}

    def _dump_flat_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        arity = self._arity
        if arity == 1:
            f0 = self._f0
            return [{f0: getattr(item, f0)} for item in items]
        if arity == _TWO_FIELDS:
            f0 = self._f0
            f1 = self._f1
            return [{f0: getattr(item, f0), f1: getattr(item, f1)} for item in items]
        if arity == _THREE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            return [{f0: getattr(item, f0), f1: getattr(item, f1), f2: getattr(item, f2)} for item in items]
        if arity == _FOUR_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            return [
                {f0: getattr(item, f0), f1: getattr(item, f1), f2: getattr(item, f2), f3: getattr(item, f3)}
                for item in items
            ]
        if arity == _FIVE_FIELDS:
            f0 = self._f0
            f1 = self._f1
            f2 = self._f2
            f3 = self._f3
            f4 = self._f4
            return [
                {
                    f0: getattr(item, f0),
                    f1: getattr(item, f1),
                    f2: getattr(item, f2),
                    f3: getattr(item, f3),
                    f4: getattr(item, f4),
                }
                for item in items
            ]
        if arity == 0:
            return [{} for _ in items]
        names = self._attr_names
        return [{name: getattr(item, name) for name in names} for item in items]

    @classmethod
    def _resolve_asdict(cls) -> "Callable[..., dict[str, Any]] | None":
        dep_generation = module_loader._dependency_cache_generation
        reset_generation = _SERIALIZER_RESET_GENERATION
        cached = cls._asdict_cache
        if cached is not None and cached[0] == dep_generation and cached[1] == reset_generation:
            return cached[2]
        asdict_fn = cast("Callable[..., dict[str, Any]] | None", import_optional_attr("attrs", "asdict"))
        with _SERIALIZER_LOCK:
            if reset_generation != _SERIALIZER_RESET_GENERATION:
                return asdict_fn
            cls._asdict_cache = (dep_generation, reset_generation, asdict_fn)
        return asdict_fn


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SchemaSerializer:
    """Serializer pipeline that caches conversions for repeated schema dumps."""

    __slots__ = ("_dump", "_key")

    def __init__(self, key: "tuple[type[Any] | None, bool, bool]", dump: "Callable[[Any], dict[str, Any]]") -> None:
        self._key = key
        self._dump = dump

    @property
    def key(self) -> "tuple[type[Any] | None, bool, bool]":
        """Cache key identifying this serializer pipeline."""
        return self._key

    @classmethod
    def resolve_dumper(
        cls, sample: Any, exclude_unset: bool, wire_format: bool
    ) -> "tuple[Callable[[Any], dict[str, Any]], bool]":
        """Resolve the dumper callable and cacheability flag for ``sample``."""
        if sample is None or isinstance(sample, dict):
            return (cls._identity_dict, True)
        if is_dataclass_instance(sample):
            return (DataclassDumper.for_type(type(sample), exclude_unset=exclude_unset), True)
        if is_pydantic_model(sample):
            dumper = PydanticDumper.for_type(type(sample), exclude_unset=exclude_unset)
            return (dumper, dumper.is_cacheable)
        if not isinstance(sample, type) and hasattr(type(sample), "__struct_fields__") and is_msgspec_struct(sample):
            return (MsgspecDumper.for_type(type(sample), exclude_unset=exclude_unset, wire_format=wire_format), True)
        if is_attrs_instance(sample):
            return (AttrsDumper.for_type(type(sample)), True)
        if isinstance(sample, Mapping):
            return (cls._mapping, True)
        if has_dict_attribute(sample):
            return (cls._dict_attr, True)
        return (cls._mapping, True)

    def dump_one(self, item: Any) -> "dict[str, Any]":
        """Dump a single schema object into a dictionary."""
        return self._dump(item)

    def dump_many(self, items: "Iterable[Any]") -> "list[dict[str, Any]]":
        """Dump an iterable of schema objects using batch fast paths when available."""
        dump = self._dump
        if isinstance(dump, PydanticDumper):
            return dump.dump_many(items)
        if isinstance(dump, DataclassDumper):
            return dump.dump_many(items)
        if isinstance(dump, AttrsDumper):
            return dump.dump_many(items)
        if isinstance(dump, MsgspecDumper):
            return dump.dump_many(items)
        if msgspec_asdict is not None and dump is msgspec_asdict:
            return list(map(dump, items))
        return [dump(item) for item in items]

    def to_arrow(
        self, items: "Iterable[Any]", *, return_format: "ArrowReturnFormat" = "table", batch_size: int | None = None
    ) -> Any:
        """Convert an iterable of schema objects into a PyArrow table or record batch."""
        payload = self.dump_many(items)
        convert_dict_to_arrow = import_optional_attr("sqlspec.utils.arrow_helpers", "convert_dict_to_arrow")
        return convert_dict_to_arrow(payload, return_format=return_format, batch_size=batch_size)

    @staticmethod
    def _identity_dict(value: Any) -> "dict[str, Any]":
        return cast("dict[str, Any]", value)

    @staticmethod
    def _dict_attr(value: Any) -> "dict[str, Any]":
        return dict(value.__dict__)

    @staticmethod
    def _mapping(value: Any) -> "dict[str, Any]":
        return dict(value)


def get_collection_serializer(
    sample: Any, *, exclude_unset: bool = True, wire_format: bool = False
) -> "SchemaSerializer":
    """Return cached serializer pipeline for the provided sample object.

    Uses a lock-free copy-on-write snapshot dictionary on cache hits when
    pipeline metrics are disabled, acquiring ``_SERIALIZER_LOCK`` only on cold
    misses or when ``SQLSPEC_DEBUG_PIPELINE_CACHE`` metrics recording is active.
    """
    global _SCHEMA_SERIALIZERS
    key = _make_serializer_key(sample, exclude_unset, wire_format)
    pipeline = _SCHEMA_SERIALIZERS.get(key)
    if pipeline is not None:
        if _METRICS_ENABLED:
            with _SERIALIZER_LOCK:
                _SERIALIZER_METRICS.record_hit(len(_SCHEMA_SERIALIZERS))
        return pipeline

    generation = _SERIALIZER_RESET_GENERATION
    dump, cacheable = SchemaSerializer.resolve_dumper(sample, exclude_unset, wire_format)
    pipeline = SchemaSerializer(key, dump)

    with _SERIALIZER_LOCK:
        current = _SCHEMA_SERIALIZERS
        existing = current.get(key)
        if existing is not None:
            _SERIALIZER_METRICS.record_hit(len(current))
            return existing
        if cacheable and generation == _SERIALIZER_RESET_GENERATION:
            new_cache: dict[tuple[type[Any] | None, bool, bool], SchemaSerializer] = partial_evict_dict(
                current, _SCHEMA_SERIALIZER_CACHE_MAX_SIZE
            )
            new_cache[key] = pipeline
            _SCHEMA_SERIALIZERS = new_cache
            current = new_cache
        _SERIALIZER_METRICS.record_miss(len(current))
        return pipeline


def serialize_collection(
    items: "Iterable[Any]", *, exclude_unset: bool = True, wire_format: bool = False
) -> "list[Any]":
    """Serialize a collection using cached pipelines keyed by item type."""
    primitives = _PRIMITIVE_TYPES_SET
    cache: dict[type[Any], Callable[[Any], dict[str, Any]]] = {}
    last_type: type[Any] | None = None
    last_dump: Callable[[Any], dict[str, Any]] | None = None

    if type(items) is list:
        if not items:
            return []
        first = items[0]
        first_type = type(first)
        if (
            first_type is not dict
            and first is not None
            and first_type not in primitives
            and not isinstance(first, dict)
        ):
            pipeline = get_collection_serializer(first, exclude_unset=exclude_unset, wire_format=wire_format)
            first_dump = pipeline._dump
            if len(items) == 1:
                return [first_dump(first)]
            homogeneous = True
            for item in items:
                if type(item) is not first_type:
                    homogeneous = False
                    break
            if homogeneous:
                if isinstance(first_dump, PydanticDumper):
                    return first_dump._dump_exact_list(items)
                if isinstance(first_dump, MsgspecDumper):
                    return first_dump._dump_exact_list(items)
                return pipeline.dump_many(items)
            last_type = first_type
            last_dump = first_dump
            cache[first_type] = first_dump

    serialized: list[Any] = []
    append = serialized.append
    for item in items:
        item_type = type(item)
        if item_type is last_type and last_dump is not None:
            append(last_dump(item))
            continue

        if item_type is dict or item is None or item_type in primitives or isinstance(item, dict):
            append(item)
            continue

        dump = cache.get(item_type)
        if dump is None:
            pipeline = get_collection_serializer(item, exclude_unset=exclude_unset, wire_format=wire_format)
            dump = pipeline._dump
            cache[item_type] = dump
        last_type = item_type
        last_dump = dump
        append(dump(item))
    return serialized


def reset_serializer_cache() -> None:
    """Clear cached serializer pipelines and dumper metadata caches."""
    global _SCHEMA_SERIALIZERS, _SERIALIZER_RESET_GENERATION
    with _SERIALIZER_LOCK:
        _SERIALIZER_RESET_GENERATION += 1
        _SCHEMA_SERIALIZERS = {}
        MsgspecDumper.reset_cache()
        PydanticDumper.reset_cache()
        DataclassDumper.reset_cache()
        AttrsDumper.reset_cache()
        _SERIALIZER_METRICS.reset()
        schema_module = sys.modules.get("sqlspec.utils.schema")
        if schema_module is not None:
            schema_module._reset_schema_caches()
        JSONTypeEncoder.reset_structural_cache()
        _reset_msgspec_rename_caches()


def get_serializer_metrics() -> "dict[str, int]":
    """Return cache metrics aligned with the core pipeline counters."""
    with _SERIALIZER_LOCK:
        metrics = _SERIALIZER_METRICS.snapshot()
        metrics["size"] = len(_SCHEMA_SERIALIZERS)
        return metrics


def schema_dump(data: Any, *, exclude_unset: bool = True, wire_format: bool = False) -> Any:
    """Dump a schema model or dict to a plain representation.

    Args:
        data: A schema instance (msgspec.Struct, Pydantic BaseModel, dataclass, attrs class)
            or plain dict / primitive.
        exclude_unset: If True, exclude fields that were never set (msgspec UNSET, Pydantic
            model_fields_set semantics). No-op for attrs (attrs has no unset concept).
        wire_format: msgspec-only knob. Default ``False`` emits Python attribute names
            (``field.name``) for cross-library consistency — keys match Pydantic, dataclass,
            and attrs output regardless of the Struct's ``rename=`` meta. Pass
            ``wire_format=True`` to emit ``field.encode_name`` (honours ``rename=`` on the
            Struct) for wire-aligned JSON / API payloads. Pydantic, dataclass, and attrs
            branches always use Python attribute names regardless of this flag.
    """
    if is_dict(data):
        return data
    if type(data) in _PRIMITIVE_TYPES_SET or data is None:
        return data

    serializer = get_collection_serializer(data, exclude_unset=exclude_unset, wire_format=wire_format)
    return serializer.dump_one(data)


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class _SerializerCacheMetrics:
    """Internal hit/miss/size counter for ``_SCHEMA_SERIALIZERS``."""

    __slots__ = ("hits", "max_size", "misses", "size")

    def __init__(self) -> None:
        self.hits = 0
        self.misses = 0
        self.size = 0
        self.max_size = 0

    def record_hit(self, cache_size: int) -> None:
        if not _METRICS_ENABLED:
            return
        self.hits += 1
        self.size = cache_size
        self.max_size = max(self.max_size, cache_size)

    def record_miss(self, cache_size: int) -> None:
        if not _METRICS_ENABLED:
            return
        self.misses += 1
        self.size = cache_size
        self.max_size = max(self.max_size, cache_size)

    def reset(self) -> None:
        self.hits = 0
        self.misses = 0
        self.size = 0
        self.max_size = 0

    def snapshot(self) -> "dict[str, int]":
        return {
            "hits": self.hits if _METRICS_ENABLED else 0,
            "misses": self.misses if _METRICS_ENABLED else 0,
            "max_size": self.max_size if _METRICS_ENABLED else 0,
            "size": self.size if _METRICS_ENABLED else 0,
        }


_SERIALIZER_LOCK: RLock = RLock()
_SCHEMA_SERIALIZERS: "dict[tuple[type[Any] | None, bool, bool], SchemaSerializer]" = {}
_SERIALIZER_METRICS = _SerializerCacheMetrics()
_SERIALIZER_RESET_GENERATION: int = 0
_METRICS_ENABLED: Final[bool] = (os.getenv(DEBUG_ENV_FLAG) or "").strip().lower() in {"1", "true", "yes", "on"}


def _make_serializer_key(sample: Any, exclude_unset: bool, wire_format: bool) -> "tuple[type[Any] | None, bool, bool]":
    if sample is None or isinstance(sample, dict):
        return (None, exclude_unset, wire_format)
    return (type(sample), exclude_unset, wire_format)


def _resolve_field_types(schema_type: type[Any], raw_types: "tuple[tuple[str, Any], ...]") -> "tuple[Any, ...] | None":
    if not any(isinstance(field_type, str) for _, field_type in raw_types):
        return tuple(field_type for _, field_type in raw_types)
    hints: dict[str, Any] | None = None
    try:
        hints = get_type_hints(schema_type)
    except Exception:
        hints = None
    if hints is None:
        return None
    return tuple(hints.get(name) for name, _ in raw_types)


def _field_type_is_flat_scalar(field_type: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FLAT_TYPE_DEPTH or field_type is None:
        return False
    while get_origin(field_type) is Annotated:
        args = get_args(field_type)
        if not args:
            return False
        field_type = args[0]
    if field_type is Any or field_type is object:
        return False
    if field_type is _NONE_TYPE or field_type in _SCALAR_PASSTHROUGH_TYPES:
        return True
    if isinstance(field_type, type):
        return issubclass(field_type, Enum) or field_type in _SCALAR_PASSTHROUGH_TYPES
    origin = get_origin(field_type)
    if origin is Literal:
        return True
    if origin is Union or origin is UnionType:
        args = get_args(field_type)
        return bool(args) and all(_field_type_is_flat_scalar(arg, depth=depth + 1) for arg in args)
    return False


def _field_type_has_nested_struct(field_type: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FLAT_TYPE_DEPTH:
        return True
    while get_origin(field_type) is Annotated:
        args = get_args(field_type)
        if not args:
            return True
        field_type = args[0]
    if field_type is Any or field_type is object:
        return True
    if field_type is _NONE_TYPE or field_type is UnsetType or field_type in _SCALAR_PASSTHROUGH_TYPES:
        return False
    if isinstance(field_type, type):
        return not (issubclass(field_type, Enum) or field_type in _SCALAR_PASSTHROUGH_TYPES)
    origin = get_origin(field_type)
    if origin is Literal:
        return False
    args = get_args(field_type)
    if origin is Union or origin is UnionType:
        return not args or any(_field_type_has_nested_struct(arg, depth=depth + 1) for arg in args)
    if origin is not None and isinstance(origin, type) and args:
        if issubclass(origin, Mapping):
            if len(args) < _MAPPING_TYPE_ARGS:
                return True
            return _field_type_has_nested_struct(args[0], depth=depth + 1) or _field_type_has_nested_struct(
                args[1], depth=depth + 1
            )
        if issubclass(origin, (Sequence, AbstractSet, tuple)):
            found_non_ellipsis = False
            for arg in args:
                if arg is Ellipsis:
                    continue
                found_non_ellipsis = True
                if _field_type_has_nested_struct(arg, depth=depth + 1):
                    return True
            return not found_non_ellipsis
    return True


def _struct_supports_to_builtins(
    schema_type: Any,
    *,
    wire_format: bool,
    raw_fields: "Sequence[Any] | None" = None,
    depth: int = 0,
    seen: "frozenset[Any]" = frozenset(),
) -> bool:
    """Return True when ``msgspec.to_builtins`` is 100% semantically identical to ``MsgspecDumper`` for ``exclude_unset=True``.

    Restricts the fast path to structs where ``omit_defaults`` is False,
    ``array_like`` is False, ``tag`` and ``tag_field`` are None, field names
    match ``encode_name`` (or ``wire_format`` is True), nested structs have no
    polymorphic subclasses, and every field type is strictly within
    ``_TO_BUILTINS_SAFE_SCALARS``, compliant ``list``/``tuple``/``dict``
    containers, non-Enum ``Literal`` values, or compliant nested Structs.
    """
    if depth > _MAX_FLAT_TYPE_DEPTH:
        return False
    if schema_type in seen:
        return True
    origin = get_origin(schema_type)
    struct_cls = origin if isinstance(origin, type) else schema_type
    if not isinstance(struct_cls, type):
        return False
    if depth > 0 and struct_cls.__subclasses__():
        return False
    struct_cfg = getattr(struct_cls, "__struct_config__", None)
    if struct_cfg is None:
        return False
    if (
        getattr(struct_cfg, "omit_defaults", True)
        or getattr(struct_cfg, "array_like", True)
        or getattr(struct_cfg, "tag", None) is not None
        or getattr(struct_cfg, "tag_field", None) is not None
    ):
        return False
    fields_seq = raw_fields
    if fields_seq is None:
        try:
            fields_seq = msgspec_fields(schema_type)
        except Exception:
            return False
    if not wire_format:
        for field in fields_seq:
            if field.name != field.encode_name:
                return False
    next_seen = seen | {schema_type}
    for field in fields_seq:
        if not _field_type_supports_to_builtins(field.type, wire_format=wire_format, depth=depth + 1, seen=next_seen):
            return False
    return True


def _dict_key_supports_to_builtins(key_type: Any, *, depth: int = 0) -> bool:
    if depth > _MAX_FLAT_TYPE_DEPTH:
        return False
    while get_origin(key_type) is Annotated:
        args = get_args(key_type)
        if not args:
            return False
        key_type = args[0]
    if key_type is None or key_type in _TO_BUILTINS_SAFE_DICT_KEY_SCALARS:
        return True
    origin = get_origin(key_type)
    args = get_args(key_type)
    if origin is Literal:
        return bool(args) and all(type(arg) in _TO_BUILTINS_SAFE_LITERAL_TYPES for arg in args)
    if origin is Union or origin is UnionType:
        return bool(args) and all(_dict_key_supports_to_builtins(arg, depth=depth + 1) for arg in args)
    return False


def _field_type_supports_to_builtins(
    field_type: Any, *, wire_format: bool, depth: int = 0, seen: "frozenset[Any]" = frozenset()
) -> bool:
    if depth > _MAX_FLAT_TYPE_DEPTH:
        return False
    while get_origin(field_type) is Annotated:
        args = get_args(field_type)
        if not args:
            return False
        field_type = args[0]
    if field_type is Any or field_type is object:
        return False
    if field_type is None or field_type in _TO_BUILTINS_SAFE_SCALARS:
        return True
    if isinstance(field_type, type):
        if is_msgspec_struct(field_type):
            return _struct_supports_to_builtins(field_type, wire_format=wire_format, depth=depth + 1, seen=seen)
        return False
    origin = get_origin(field_type)
    args = get_args(field_type)
    if origin is Literal:
        return bool(args) and all(type(arg) in _TO_BUILTINS_SAFE_LITERAL_TYPES for arg in args)
    if origin is Union or origin is UnionType:
        if not args:
            return False
        for arg in args:
            if not _field_type_supports_to_builtins(arg, wire_format=wire_format, depth=depth + 1, seen=seen):
                return False
        return True
    if origin is list:
        return len(args) == 1 and _field_type_supports_to_builtins(
            args[0], wire_format=wire_format, depth=depth + 1, seen=seen
        )
    if origin is tuple:
        if getattr(field_type, "__args__", None) is None:
            return False
        if not args or args == ((),):
            return True
        found_non_ellipsis = False
        for arg in args:
            if arg is Ellipsis:
                continue
            found_non_ellipsis = True
            if not _field_type_supports_to_builtins(arg, wire_format=wire_format, depth=depth + 1, seen=seen):
                return False
        return found_non_ellipsis
    if origin is dict:
        return (
            len(args) == _MAPPING_TYPE_ARGS
            and _dict_key_supports_to_builtins(args[0], depth=depth + 1)
            and _field_type_supports_to_builtins(args[1], wire_format=wire_format, depth=depth + 1, seen=seen)
        )
    if origin is not None and isinstance(origin, type) and is_msgspec_struct(origin):
        return _struct_supports_to_builtins(field_type, wire_format=wire_format, depth=depth + 1, seen=seen)
    return False
