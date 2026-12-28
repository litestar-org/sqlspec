"""Core parameter data structures and utilities."""

from collections.abc import Callable, Collection, Generator, Iterable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from enum import StrEnum
from itertools import count
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, TypeAlias, final

from mypy_extensions import mypyc_attr

from sqlspec.core.type_converter import hash_callable

if TYPE_CHECKING:
    from sqlspec.utils.dispatch import TypeDispatcher

__all__ = (
    "_EXPANDING_POSITIONAL_STYLES",
    "ConvertedParameters",
    "DriverParameterProfile",
    "NamedParameterOutput",
    "ParameterInfo",
    "ParameterMapping",
    "ParameterPayload",
    "ParameterProcessingResult",
    "ParameterProfile",
    "ParameterSequence",
    "ParameterStyle",
    "ParameterStyleConfig",
    "PositionalParameterOutput",
    "TypedParameter",
    "is_iterable_parameters",
    "wrap_with_type",
)


ParameterMapping: TypeAlias = Mapping[str, Any]
"""Type alias for mapping-based parameter payloads."""


ParameterSequence: TypeAlias = Sequence[Any]
"""Type alias for sequence-based parameter payloads."""


ParameterPayload: TypeAlias = ParameterMapping | ParameterSequence | Any | None
"""Type alias for parameter payloads accepted by the processing pipeline."""


ConvertedParameters: TypeAlias = dict[str, Any] | Sequence[Any] | Any | None
"""
Type alias for parameters after conversion to driver-consumable format.

This type represents the concrete output of parameter conversion functions.
Unlike :data:`ParameterPayload` (which represents inputs and can include abstract
Mapping/Sequence types), :data:`ConvertedParameters` includes concrete container
types and scalar objects that database drivers can directly consume.

The union includes:

- ``dict[str, Any]``: Named parameters
- ``Sequence[Any]``: Positional parameters as list or tuple
- ``Any``: Scalar parameter payloads after type coercion
- ``None``: When parameters are statically embedded in SQL string
"""


PositionalParameterOutput: TypeAlias = Sequence[Any]
"""Type alias for positional-only parameter outputs.

Used when a function is known to return only positional (not named) parameters.
This is narrower than :data:`ConvertedParameters` and excludes ``dict`` and ``None``.
"""


NamedParameterOutput: TypeAlias = dict[str, Any]
"""Type alias for named-only parameter outputs.

Used when a function is known to return only named (not positional) parameters.
This is narrower than :data:`ConvertedParameters` and excludes ``list``, ``tuple``, and ``None``.
"""

TYPED_PARAMETER_SLOTS: Final[tuple[str, ...]] = ("_hash", "original_type", "semantic_name", "value")
PARAMETER_INFO_SLOTS: Final[tuple[str, ...]] = ("name", "ordinal", "placeholder_text", "position", "style")
PARAMETER_STYLE_CONFIG_SLOTS: Final[tuple[str, ...]] = (
    "_coercion_dispatcher",
    "_coercion_fallbacks",
    "_coercion_version",
    "_default_execution_style_value",
    "_default_style_value",
    "_hash_cache",
    "_positional_default_execution",
    "_supports_named_execution",
    "allow_mixed_parameter_styles",
    "ast_transformer",
    "declared_json_coercer",
    "default_execution_parameter_style",
    "default_parameter_style",
    "has_native_list_expansion",
    "json_deserializer",
    "json_serializer",
    "needs_static_script_compilation",
    "output_transformer",
    "preserve_original_params_for_many",
    "preserve_parameter_format",
    "strict_named_parameters",
    "supported_execution_parameter_styles",
    "supported_parameter_styles",
    "type_coercion_map",
)
DRIVER_PARAMETER_PROFILE_SLOTS: Final[tuple[str, ...]] = (
    "allow_mixed_parameter_styles",
    "custom_type_coercions",
    "default_ast_transformer",
    "default_dialect",
    "default_execution_style",
    "default_output_transformer",
    "default_style",
    "extras",
    "has_native_list_expansion",
    "json_serializer_strategy",
    "name",
    "needs_static_script_compilation",
    "preserve_original_params_for_many",
    "preserve_parameter_format",
    "statement_kwargs",
    "strict_named_parameters",
    "supported_execution_styles",
    "supported_styles",
)
PARAMETER_PROFILE_SLOTS: Final[tuple[str, ...]] = (
    "_all_occurrence_keyed",
    "_expected_named_keys",
    "_explicit_named_parameters",
    "_has_named_style",
    "_has_positional_style",
    "_index_order",
    "_ordinal_by_name",
    "_parameters",
    "_placeholder_counts",
    "_simple_positional_count",
    "_slot_indexes",
    "_unique_named_parameters",
    "is_positional_only",
    "named_parameters",
    "reused_ordinals",
    "styles",
)
PARAMETER_PROCESSING_RESULT_SLOTS: Final[tuple[str, ...]] = (
    "_coercion_version",
    "_index_order",
    "applied_wrap_types",
    "input_named_parameters",
    "needs_coercion",
    "parameter_profile",
    "parameters",
    "parsed_expression",
    "placeholder_only",
    "sql",
    "sqlglot_sql",
)

_NEXT_COERCION_VERSION: Final[Callable[[], int]] = count(1).__next__


class _CoercionMap(dict[type, Callable[[Any], Any]]):
    """Tracked coercion mapping that bumps a monotonic version token on mutation.

    Maintains a cached fallback tuple alongside ``_version`` so ``ParameterStyleConfig``
    and ``type_coercion_fallbacks`` validate coercion dispatchers in O(1) without
    dict-equality comparisons or stale ``(id, len)`` aliasing.
    """

    __slots__ = ("_fallbacks", "_version")
    _fallbacks: "tuple[tuple[type, Callable[[Any], Any]], ...] | None"
    _version: int

    def __init__(
        self, mapping: "Mapping[type, Callable[[Any], Any]] | None" = None, *, version: int | None = None
    ) -> None:
        if mapping:
            super().__init__(mapping)
        else:
            super().__init__()
        self._version = version if version is not None else _NEXT_COERCION_VERSION()
        self._fallbacks = None

    def __setitem__(self, key: type, value: "Callable[[Any], Any]") -> None:
        super().__setitem__(key, value)
        self._bump_version()

    def __delitem__(self, key: type) -> None:
        super().__delitem__(key)
        self._bump_version()

    def __or__(self, value: Any, /) -> Any:
        return super().__or__(value)

    def __ior__(self, value: Any, /) -> Any:
        super().__ior__(value)
        self._bump_version()
        return self

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_CoercionMap, (dict(self),))

    def clear(self) -> None:
        super().clear()
        self._bump_version()

    def pop(self, *args: Any, **kwargs: Any) -> Any:
        result = super().pop(*args, **kwargs)
        self._bump_version()
        return result

    def popitem(self) -> "tuple[type, Callable[[Any], Any]]":
        result = super().popitem()
        self._bump_version()
        return result

    def setdefault(self, key: type, default: Any = None, /) -> Any:
        if key in self:
            return self[key]
        super().__setitem__(key, default)
        self._bump_version()
        return default

    def update(self, *args: Any, **kwargs: Any) -> None:
        super().update(*args, **kwargs)
        self._bump_version()

    def _bump_version(self) -> None:
        self._version = _NEXT_COERCION_VERSION()
        self._fallbacks = None


@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterStyle(StrEnum):
    """Enumeration of supported SQL parameter placeholder styles."""

    NONE = "none"
    STATIC = "static"
    QMARK = "qmark"
    NUMERIC = "numeric"
    NAMED_COLON = "named_colon"
    POSITIONAL_COLON = "positional_colon"
    NAMED_AT = "named_at"
    NAMED_DOLLAR = "named_dollar"
    NAMED_PYFORMAT = "pyformat_named"
    POSITIONAL_PYFORMAT = "pyformat_positional"


_NAMED_STYLES: Final[frozenset["ParameterStyle"]] = frozenset({
    ParameterStyle.NAMED_COLON,
    ParameterStyle.NAMED_AT,
    ParameterStyle.NAMED_DOLLAR,
    ParameterStyle.NAMED_PYFORMAT,
})
_POSITIONAL_STYLES: Final[frozenset["ParameterStyle"]] = frozenset({
    ParameterStyle.QMARK,
    ParameterStyle.NUMERIC,
    ParameterStyle.POSITIONAL_COLON,
    ParameterStyle.POSITIONAL_PYFORMAT,
})
_POSITIONAL_STYLE_VALUES: Final[frozenset[str]] = frozenset(style.value for style in _POSITIONAL_STYLES)
_SIMPLE_OCCURRENCE_STYLES: Final[frozenset[ParameterStyle]] = frozenset({
    ParameterStyle.QMARK,
    ParameterStyle.POSITIONAL_PYFORMAT,
})
_EXPANDING_POSITIONAL_STYLES: Final[frozenset[ParameterStyle]] = frozenset({
    ParameterStyle.QMARK,
    ParameterStyle.POSITIONAL_PYFORMAT,
    ParameterStyle.POSITIONAL_COLON,
})


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class TypedParameter:
    """Wrapper that preserves original parameter type information."""

    __slots__ = TYPED_PARAMETER_SLOTS

    def __init__(self, value: Any, original_type: "type | None" = None, semantic_name: "str | None" = None) -> None:
        self.value = value
        self.original_type = original_type or type(value)
        self.semantic_name = semantic_name
        self._hash: int | None = None

    def __hash__(self) -> int:
        if self._hash is None:
            try:
                value_hash = hash(self.value)
            except TypeError:
                value_hash = id(self.value)
            self._hash = hash((value_hash, self.original_type, self.semantic_name))
        return self._hash

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TypedParameter):
            return False
        return (
            self.value == other.value
            and self.original_type == other.original_type
            and self.semantic_name == other.semantic_name
        )

    def __repr__(self) -> str:
        name_part = f", semantic_name='{self.semantic_name}'" if self.semantic_name else ""
        return f"TypedParameter({self.value!r}, original_type={self.original_type.__name__}{name_part})"

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via ``TypedParameter(value, original_type, semantic_name)``."""
        return (TypedParameter, (self.value, self.original_type, self.semantic_name))


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class ParameterInfo:
    """Metadata describing a single detected SQL parameter."""

    __slots__ = PARAMETER_INFO_SLOTS

    def __init__(
        self, name: "str | None", style: "ParameterStyle", position: int, ordinal: int, placeholder_text: str
    ) -> None:
        self.name: Final[str | None] = name
        self.style: Final[ParameterStyle] = style
        self.position: Final[int] = position
        self.ordinal: Final[int] = ordinal
        self.placeholder_text: Final[str] = placeholder_text

    def __repr__(self) -> str:
        return (
            "ParameterInfo("
            f"name={self.name!r}, style={self.style!r}, position={self.position}, "
            f"ordinal={self.ordinal}, placeholder_text={self.placeholder_text!r}"
            ")"
        )

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via ``ParameterInfo(name, style, position, ordinal, placeholder_text)``."""
        return (ParameterInfo, (self.name, self.style, self.position, self.ordinal, self.placeholder_text))


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterStyleConfig:
    """Configuration describing parameter behaviour for a statement."""

    __slots__ = PARAMETER_STYLE_CONFIG_SLOTS

    def __init__(
        self,
        default_parameter_style: "ParameterStyle",
        supported_parameter_styles: "Collection[ParameterStyle] | None" = None,
        supported_execution_parameter_styles: "Collection[ParameterStyle] | None" = None,
        default_execution_parameter_style: "ParameterStyle | None" = None,
        type_coercion_map: "Mapping[type, Callable[[Any], Any]] | None" = None,
        has_native_list_expansion: bool = False,
        needs_static_script_compilation: bool = False,
        allow_mixed_parameter_styles: bool = False,
        preserve_parameter_format: bool = True,
        preserve_original_params_for_many: bool = False,
        output_transformer: "Callable[[str, Any], tuple[str, Any]] | None" = None,
        ast_transformer: "Callable[[Any, Any, ParameterProfile, bool], tuple[Any, Any]] | None" = None,
        json_serializer: "Callable[[Any], str] | None" = None,
        json_deserializer: "Callable[[str], Any] | None" = None,
        strict_named_parameters: bool = True,
        declared_json_coercer: "Callable[[Any, str], Any] | None" = None,
    ) -> None:
        self.default_parameter_style: Final[ParameterStyle] = default_parameter_style
        self.supported_parameter_styles: Final[frozenset[ParameterStyle]] = frozenset(
            supported_parameter_styles or (default_parameter_style,)
        )
        self.supported_execution_parameter_styles: Final[frozenset[ParameterStyle] | None] = (
            frozenset(supported_execution_parameter_styles) if supported_execution_parameter_styles else None
        )
        self.default_execution_parameter_style: Final[ParameterStyle] = (
            default_execution_parameter_style or default_parameter_style
        )
        self.type_coercion_map: dict[type, Callable[[Any], Any]] = _CoercionMap(type_coercion_map)
        self.has_native_list_expansion: Final[bool] = has_native_list_expansion
        self.output_transformer: Final[Callable[[str, Any], tuple[str, Any]] | None] = output_transformer
        self.ast_transformer: Final[Callable[[Any, Any, ParameterProfile, bool], tuple[Any, Any]] | None] = (
            ast_transformer
        )
        self.needs_static_script_compilation: Final[bool] = needs_static_script_compilation
        self.allow_mixed_parameter_styles: Final[bool] = allow_mixed_parameter_styles
        self.preserve_parameter_format: Final[bool] = preserve_parameter_format
        self.preserve_original_params_for_many: Final[bool] = preserve_original_params_for_many
        self.strict_named_parameters: Final[bool] = strict_named_parameters
        self.json_serializer: Final[Callable[[Any], str] | None] = json_serializer
        self.json_deserializer: Final[Callable[[str], Any] | None] = json_deserializer
        self.declared_json_coercer: Final[Callable[[Any, str], Any] | None] = declared_json_coercer
        self._hash_cache: int | None = None
        self._coercion_dispatcher: TypeDispatcher[Callable[[Any], Any]] | None = None
        self._coercion_fallbacks: tuple[tuple[type, Callable[[Any], Any]], ...] | None = None
        self._coercion_version: int = 0
        self._default_style_value: Final[str] = default_parameter_style.value
        self._default_execution_style_value: Final[str] = self.default_execution_parameter_style.value
        self._positional_default_execution: Final[bool] = self.default_execution_parameter_style in _POSITIONAL_STYLES
        self._supports_named_execution: Final[bool] = bool(
            self.supported_execution_parameter_styles
            and (
                ParameterStyle.NAMED_PYFORMAT in self.supported_execution_parameter_styles
                or ParameterStyle.NAMED_COLON in self.supported_execution_parameter_styles
            )
        )

    def __hash__(self) -> int:
        if self._hash_cache is None:
            coercion_items: tuple[tuple[type, int], ...] | None = None
            if self.type_coercion_map:
                coercion_items = tuple(
                    (key, hash_callable(value))
                    for key, value in sorted(self.type_coercion_map.items(), key=_coercion_item_sort_key)
                )
            hash_components = (
                self.default_parameter_style.value,
                frozenset(style.value for style in self.supported_parameter_styles),
                (
                    frozenset(style.value for style in self.supported_execution_parameter_styles)
                    if self.supported_execution_parameter_styles is not None
                    else None
                ),
                self.default_execution_parameter_style.value,
                coercion_items,
                self.has_native_list_expansion,
                self.preserve_original_params_for_many,
                hash_callable(self.output_transformer) if self.output_transformer is not None else None,
                self.needs_static_script_compilation,
                self.allow_mixed_parameter_styles,
                self.preserve_parameter_format,
                self.strict_named_parameters,
                hash_callable(self.ast_transformer) if self.ast_transformer is not None else None,
                hash_callable(self.json_serializer) if self.json_serializer is not None else None,
                hash_callable(self.json_deserializer) if self.json_deserializer is not None else None,
                hash_callable(self.declared_json_coercer) if self.declared_json_coercer is not None else None,
            )
            self._hash_cache = hash(hash_components)
        return self._hash_cache

    def __eq__(self, other: object) -> bool:
        if type(other) is not ParameterStyleConfig:
            return NotImplemented
        if self is other:
            return True
        return (
            self.default_parameter_style == other.default_parameter_style
            and self.supported_parameter_styles == other.supported_parameter_styles
            and self.supported_execution_parameter_styles == other.supported_execution_parameter_styles
            and self.default_execution_parameter_style == other.default_execution_parameter_style
            and self.type_coercion_map == other.type_coercion_map
            and self.has_native_list_expansion == other.has_native_list_expansion
            and self.needs_static_script_compilation == other.needs_static_script_compilation
            and self.allow_mixed_parameter_styles == other.allow_mixed_parameter_styles
            and self.preserve_parameter_format == other.preserve_parameter_format
            and self.preserve_original_params_for_many == other.preserve_original_params_for_many
            and self.output_transformer == other.output_transformer
            and self.ast_transformer == other.ast_transformer
            and self.json_serializer == other.json_serializer
            and self.json_deserializer == other.json_deserializer
            and self.strict_named_parameters == other.strict_named_parameters
            and self.declared_json_coercer == other.declared_json_coercer
        )

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor so copy/pickle work on mypyc native classes."""
        return (
            ParameterStyleConfig,
            (
                self.default_parameter_style,
                tuple(self.supported_parameter_styles),
                (
                    tuple(self.supported_execution_parameter_styles)
                    if self.supported_execution_parameter_styles is not None
                    else None
                ),
                self.default_execution_parameter_style,
                dict(self.type_coercion_map),
                self.has_native_list_expansion,
                self.needs_static_script_compilation,
                self.allow_mixed_parameter_styles,
                self.preserve_parameter_format,
                self.preserve_original_params_for_many,
                self.output_transformer,
                self.ast_transformer,
                self.json_serializer,
                self.json_deserializer,
                self.strict_named_parameters,
                self.declared_json_coercer,
            ),
        )

    def replace(self, **overrides: Any) -> "ParameterStyleConfig":
        coercion_map = self.type_coercion_map
        inherited_version: int | None = None
        if "type_coercion_map" not in overrides and type(coercion_map) is _CoercionMap:
            version_before = coercion_map._version
            copied_coercion_map = dict(coercion_map)
            if coercion_map._version == version_before:
                inherited_version = version_before
        else:
            copied_coercion_map = dict(coercion_map)
        data: dict[str, Any] = {
            "default_parameter_style": self.default_parameter_style,
            "supported_parameter_styles": set(self.supported_parameter_styles),
            "supported_execution_parameter_styles": (
                set(self.supported_execution_parameter_styles)
                if self.supported_execution_parameter_styles is not None
                else None
            ),
            "default_execution_parameter_style": self.default_execution_parameter_style,
            "type_coercion_map": copied_coercion_map,
            "has_native_list_expansion": self.has_native_list_expansion,
            "needs_static_script_compilation": self.needs_static_script_compilation,
            "allow_mixed_parameter_styles": self.allow_mixed_parameter_styles,
            "preserve_parameter_format": self.preserve_parameter_format,
            "preserve_original_params_for_many": self.preserve_original_params_for_many,
            "strict_named_parameters": self.strict_named_parameters,
            "output_transformer": self.output_transformer,
            "ast_transformer": self.ast_transformer,
            "json_serializer": self.json_serializer,
            "json_deserializer": self.json_deserializer,
            "declared_json_coercer": self.declared_json_coercer,
        }
        data.update(overrides)
        result = ParameterStyleConfig(**data)
        if inherited_version is not None and type(result.type_coercion_map) is _CoercionMap:
            result.type_coercion_map._version = inherited_version
        return result

    def with_json_serializers(
        self,
        serializer: "Callable[[Any], str]",
        *,
        tuple_strategy: "Literal['list', 'tuple']" = "list",
        deserializer: "Callable[[str], Any] | None" = None,
    ) -> "ParameterStyleConfig":
        """Return a copy configured with JSON serializers for complex parameters."""

        if tuple_strategy == "list":
            tuple_adapter = _TupleAdapter(serializer, True)
        elif tuple_strategy == "tuple":
            tuple_adapter = _TupleAdapter(serializer, False)
        else:
            msg = f"Unsupported tuple_strategy: {tuple_strategy}"
            raise ValueError(msg)

        updated_type_map = dict(self.type_coercion_map)
        updated_type_map[dict] = serializer
        updated_type_map[list] = serializer
        updated_type_map[tuple] = tuple_adapter

        return self.replace(
            type_coercion_map=updated_type_map,
            json_serializer=serializer,
            json_deserializer=deserializer or self.json_deserializer,
        )


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DriverParameterProfile:
    """Immutable adapter profile describing parameter defaults."""

    __slots__ = DRIVER_PARAMETER_PROFILE_SLOTS

    def __init__(
        self,
        name: str,
        default_style: "ParameterStyle",
        supported_styles: "Collection[ParameterStyle]",
        default_execution_style: "ParameterStyle",
        supported_execution_styles: "Collection[ParameterStyle] | None",
        has_native_list_expansion: bool,
        preserve_parameter_format: bool,
        needs_static_script_compilation: bool,
        allow_mixed_parameter_styles: bool,
        preserve_original_params_for_many: bool,
        json_serializer_strategy: "Literal['driver', 'helper', 'none']",
        custom_type_coercions: "Mapping[type, Callable[[Any], Any]] | None" = None,
        default_output_transformer: "Callable[[str, Any], tuple[str, Any]] | None" = None,
        default_ast_transformer: "Callable[[Any, Any, ParameterProfile, bool], tuple[Any, Any]] | None" = None,
        extras: "Mapping[str, object] | None" = None,
        default_dialect: "str | None" = None,
        statement_kwargs: "Mapping[str, object] | None" = None,
        strict_named_parameters: bool = True,
    ) -> None:
        self.name: Final[str] = name
        self.default_style: Final[ParameterStyle] = default_style
        self.supported_styles: Final[frozenset[ParameterStyle]] = frozenset(supported_styles)
        self.default_execution_style: Final[ParameterStyle] = default_execution_style
        self.supported_execution_styles: Final[frozenset[ParameterStyle] | None] = (
            frozenset(supported_execution_styles) if supported_execution_styles is not None else None
        )
        self.has_native_list_expansion: Final[bool] = has_native_list_expansion
        self.preserve_parameter_format: Final[bool] = preserve_parameter_format
        self.needs_static_script_compilation: Final[bool] = needs_static_script_compilation
        self.allow_mixed_parameter_styles: Final[bool] = allow_mixed_parameter_styles
        self.preserve_original_params_for_many: Final[bool] = preserve_original_params_for_many
        self.strict_named_parameters: Final[bool] = strict_named_parameters
        self.json_serializer_strategy: Final[Literal["driver", "helper", "none"]] = json_serializer_strategy
        self.custom_type_coercions: Final[Mapping[type, Callable[[Any], Any]]] = (
            MappingProxyType(dict(custom_type_coercions)) if custom_type_coercions else MappingProxyType({})
        )
        self.default_output_transformer: Final[Callable[[str, Any], tuple[str, Any]] | None] = (
            default_output_transformer
        )
        self.default_ast_transformer: Final[Callable[[Any, Any, ParameterProfile, bool], tuple[Any, Any]] | None] = (
            default_ast_transformer
        )
        self.extras: Final[Mapping[str, object]] = MappingProxyType(dict(extras)) if extras else MappingProxyType({})
        self.default_dialect: Final[str | None] = default_dialect
        self.statement_kwargs: Final[Mapping[str, object]] = (
            MappingProxyType(dict(statement_kwargs)) if statement_kwargs else MappingProxyType({})
        )

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor so copy/pickle work on mypyc native classes."""
        return (
            DriverParameterProfile,
            (
                self.name,
                self.default_style,
                tuple(self.supported_styles),
                self.default_execution_style,
                tuple(self.supported_execution_styles) if self.supported_execution_styles is not None else None,
                self.has_native_list_expansion,
                self.preserve_parameter_format,
                self.needs_static_script_compilation,
                self.allow_mixed_parameter_styles,
                self.preserve_original_params_for_many,
                self.json_serializer_strategy,
                dict(self.custom_type_coercions),
                self.default_output_transformer,
                self.default_ast_transformer,
                dict(self.extras),
                self.default_dialect,
                dict(self.statement_kwargs),
                self.strict_named_parameters,
            ),
        )


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class ParameterProfile:
    """Aggregate metadata describing detected parameters."""

    __slots__ = PARAMETER_PROFILE_SLOTS
    _all_occurrence_keyed: Final[bool]
    _expected_named_keys: Final[frozenset[str] | None]
    _explicit_named_parameters: Final[tuple[str, ...]]
    _has_named_style: Final[bool]
    _has_positional_style: Final[bool]
    _index_order: Final[tuple[int, ...]]
    _ordinal_by_name: Final[dict[str, int] | None]
    _parameters: Final[tuple[ParameterInfo, ...]]
    _placeholder_counts: Final[dict[str, int]]
    _simple_positional_count: Final[int]
    _slot_indexes: Final[tuple[int, ...]]
    _unique_named_parameters: Final[tuple[str, ...]]
    is_positional_only: Final[bool]
    named_parameters: Final[tuple[str, ...]]
    reused_ordinals: Final[tuple[int, ...]]
    styles: Final[tuple[str, ...]]

    def __init__(self, parameters: "Sequence[ParameterInfo] | None" = None) -> None:
        param_tuple: tuple[ParameterInfo, ...] = (
            parameters if type(parameters) is tuple else tuple(parameters) if parameters else ()
        )
        self._parameters = param_tuple

        if not param_tuple:
            styles: tuple[str, ...] = ()
            is_positional_only = False
            placeholder_counts: dict[str, int] = {}
            reused_ordinals_tuple: tuple[int, ...] = ()
            named_tuple: tuple[str, ...] = ()
            has_positional = False
            has_named = False
            all_occurrence_keyed = True
            simple_positional_count = 0
            expected_named_keys: frozenset[str] | None = None
            index_order: tuple[int, ...] = ()
            slot_indexes: tuple[int, ...] = ()
            unique_named_parameters: tuple[str, ...] = ()
            explicit_named: tuple[str, ...] = ()
            ordinal_by_name: dict[str, int] | None = None
        else:
            first_style = param_tuple[0].style
            first_style_value = first_style.value
            unique_styles: set[str] | None = None
            placeholder_counts = {}
            reused_ordinals_list: list[int] = []
            named_parameters_list: list[str] = []
            ordinal_by_name = None
            has_positional = False
            has_named = False
            all_occurrence_keyed = True
            all_simple_occurrence = first_style in _SIMPLE_OCCURRENCE_STYLES
            all_indexed = first_style is ParameterStyle.NUMERIC or first_style is ParameterStyle.POSITIONAL_COLON
            index_values: set[int] | None = set() if all_indexed else None
            all_plain_named = first_style in _NAMED_STYLES

            for idx, param in enumerate(param_tuple):
                style = param.style
                if style is not first_style:
                    all_simple_occurrence = False
                    all_indexed = False
                    if unique_styles is None:
                        unique_styles = {first_style_value, style.value}
                    else:
                        unique_styles.add(style.value)
                if style in _POSITIONAL_STYLES:
                    has_positional = True
                    if style not in _SIMPLE_OCCURRENCE_STYLES:
                        all_occurrence_keyed = False
                else:
                    all_occurrence_keyed = False
                    if style in _NAMED_STYLES:
                        has_named = True

                placeholder = param.placeholder_text
                current_count = placeholder_counts.get(placeholder, 0)
                placeholder_counts[placeholder] = current_count + 1
                if current_count:
                    reused_ordinals_list.append(param.ordinal)

                name = param.name
                if name is not None:
                    named_parameters_list.append(name)
                    if ordinal_by_name is None:
                        ordinal_by_name = {name: param.ordinal}
                    elif name not in ordinal_by_name:
                        ordinal_by_name[name] = param.ordinal

                if all_simple_occurrence and param.ordinal != idx:
                    all_simple_occurrence = False
                if all_indexed and index_values is not None:
                    if name and name.isascii() and name.isdigit():
                        parsed_index = int(name) - 1
                        if parsed_index >= 0:
                            index_values.add(parsed_index)
                        else:
                            all_indexed = False
                    else:
                        all_indexed = False
                if all_plain_named and (
                    style not in _NAMED_STYLES
                    or not name
                    or name.startswith("$")
                    or name.isdigit()
                    or placeholder == name
                ):
                    all_plain_named = False

            if unique_styles is None:
                styles = (first_style_value,)
                is_positional_only = has_positional
            else:
                styles = tuple(sorted(unique_styles))
                is_positional_only = all(style in _POSITIONAL_STYLE_VALUES for style in styles)

            reused_ordinals_tuple = tuple(reused_ordinals_list)
            named_tuple = tuple(named_parameters_list)
            explicit_named = tuple(ordinal_by_name) if ordinal_by_name is not None else ()
            if named_tuple and not all_simple_occurrence:
                index_order, slot_indexes = _compute_profile_name_indexes(named_tuple)
            else:
                index_order = ()
                slot_indexes = ()

            if not has_named:
                unique_named_parameters = ()
            elif all_plain_named or (len(named_parameters_list) == len(param_tuple) and all(named_parameters_list)):
                unique_named_parameters = explicit_named
            else:
                unique_named_parameters = tuple(
                    dict.fromkeys([param.name or f"param_{param.ordinal}" for param in param_tuple])
                )

            if all_simple_occurrence:
                simple_positional_count = len(param_tuple)
            elif all_indexed and index_values and min(index_values) == 0 and max(index_values) == len(index_values) - 1:
                simple_positional_count = len(index_values)
            else:
                simple_positional_count = -1

            if all_plain_named:
                expected_named = frozenset(explicit_named)
                expected_named_keys = (
                    None if any(param.placeholder_text in expected_named for param in param_tuple) else expected_named
                )
            else:
                expected_named_keys = None

        self.styles = styles
        self.is_positional_only = is_positional_only
        self._placeholder_counts = placeholder_counts
        self.reused_ordinals = reused_ordinals_tuple
        self.named_parameters = named_tuple
        self._has_positional_style = has_positional
        self._has_named_style = has_named
        self._all_occurrence_keyed = all_occurrence_keyed
        self._ordinal_by_name = ordinal_by_name
        self._explicit_named_parameters = explicit_named
        self._index_order = index_order
        self._slot_indexes = slot_indexes
        self._unique_named_parameters = unique_named_parameters
        self._simple_positional_count = simple_positional_count
        self._expected_named_keys = expected_named_keys

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via ``ParameterProfile(parameters)`` — fully rebuilds derived state."""
        return (ParameterProfile, (self._parameters,))

    @property
    def parameters(self) -> "tuple[ParameterInfo, ...]":
        return self._parameters

    @property
    def total_count(self) -> int:
        return len(self._parameters)

    @classmethod
    def empty(cls) -> "ParameterProfile":
        return _EMPTY_PARAMETER_PROFILE

    def placeholder_count(self, placeholder: str) -> int:
        return self._placeholder_counts.get(placeholder, 0)

    def is_empty(self) -> bool:
        return not self._parameters


_EMPTY_PARAMETER_PROFILE: Final[ParameterProfile] = ParameterProfile(())


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterProcessingResult:
    """Return container for parameter processing output."""

    __slots__ = PARAMETER_PROCESSING_RESULT_SLOTS

    def __init__(
        self,
        sql: str,
        parameters: Any,
        parameter_profile: "ParameterProfile",
        sqlglot_sql: str | None = None,
        parsed_expression: Any = None,
        input_named_parameters: "tuple[str, ...] | None" = None,
        applied_wrap_types: bool = False,
        placeholder_only: bool = False,
        needs_coercion: bool = True,
        coercion_version: int = 0,
        index_order: "tuple[int, ...] | None" = None,
    ) -> None:
        self.sql: Final[str] = sql
        self.parameters: Final[Any] = parameters
        self.parameter_profile: Final[ParameterProfile] = parameter_profile
        self.sqlglot_sql: Final[str] = sqlglot_sql or sql
        self.parsed_expression: Final[Any] = parsed_expression
        named_params = input_named_parameters or ()
        self.input_named_parameters: Final[tuple[str, ...]] = named_params
        self.applied_wrap_types: Final[bool] = applied_wrap_types
        self.placeholder_only: Final[bool] = placeholder_only
        self.needs_coercion: Final[bool] = needs_coercion
        self._coercion_version: Final[int] = coercion_version
        expands_by_occurrence = parameter_profile._all_occurrence_keyed or parameter_profile.styles == (
            ParameterStyle.POSITIONAL_COLON.value,
        )
        if index_order is not None:
            resolved_index_order = index_order
        elif expands_by_occurrence and named_params and named_params == parameter_profile.named_parameters:
            resolved_index_order = parameter_profile._index_order
        else:
            resolved_index_order = _compute_index_order(named_params, expands_by_occurrence)
        self._index_order: Final[tuple[int, ...]] = resolved_index_order

    def __iter__(self) -> "Generator[str | Any, Any, None]":
        yield self.sql
        yield self.parameters

    def __len__(self) -> int:
        return 2

    def __getitem__(self, index: int) -> Any:
        if index == 0:
            return self.sql
        if index == 1:
            return self.parameters
        msg = "ParameterProcessingResult exposes exactly two positional items"
        raise IndexError(msg)

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor so copy/pickle work on mypyc native classes."""
        return (
            ParameterProcessingResult,
            (
                self.sql,
                self.parameters,
                self.parameter_profile,
                self.sqlglot_sql,
                self.parsed_expression,
                self.input_named_parameters,
                self.applied_wrap_types,
                self.placeholder_only,
                self.needs_coercion,
            ),
        )


def is_iterable_parameters(obj: Any) -> bool:
    """Return True when the object behaves like an iterable parameter payload."""

    return isinstance(obj, (list, tuple, set)) or (
        isinstance(obj, Iterable) and not isinstance(obj, (str, bytes, Mapping))
    )


def wrap_with_type(value: Any, semantic_name: "str | None" = None) -> Any:
    """Wrap value with :class:`TypedParameter` if it benefits downstream processing."""
    if value is None:
        return None
    value_type = type(value)
    if value_type is str or value_type is int or value_type is float:
        return value
    if isinstance(value, bool):
        return TypedParameter(value, bool, semantic_name)
    if isinstance(value, Decimal):
        return TypedParameter(value, Decimal, semantic_name)
    if isinstance(value, datetime):
        return TypedParameter(value, datetime, semantic_name)
    if isinstance(value, date):
        return TypedParameter(value, date, semantic_name)
    if isinstance(value, time):
        return TypedParameter(value, time, semantic_name)
    if isinstance(value, bytes):
        return TypedParameter(value, bytes, semantic_name)
    return value


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _TupleAdapter:
    __slots__ = ("_as_list", "_serializer")

    def __init__(self, serializer: "Callable[[Any], str]", as_list: bool) -> None:
        self._serializer = serializer
        self._as_list = as_list

    def __call__(self, value: Any) -> "Any":
        if self._as_list:
            return self._serializer(list(value))
        return self._serializer(value)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _TupleAdapter:
            return NotImplemented
        return self._serializer == other._serializer and self._as_list == other._as_list

    def __hash__(self) -> int:
        return hash((_TupleAdapter, hash_callable(self._serializer), self._as_list))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_TupleAdapter, (self._serializer, self._as_list))


def _coercion_item_sort_key(item: "tuple[type, Callable[[Any], Any]]") -> str:
    return str(item[0])


def _compute_profile_name_indexes(named_parameters: "tuple[str, ...]") -> "tuple[tuple[int, ...], tuple[int, ...]]":
    """Return ``(explicit_index_order, repeated_slot_indexes)`` for non-empty named parameters."""
    explicit_indexes: list[int] = []
    all_explicit = True
    slot_map: dict[str, int] = {}
    slot_order: list[int] = []
    has_duplicate = False
    for name in named_parameters:
        existing_slot = slot_map.get(name)
        if existing_slot is None:
            new_slot = len(slot_map)
            slot_map[name] = new_slot
            slot_order.append(new_slot)
        else:
            has_duplicate = True
            slot_order.append(existing_slot)
        if all_explicit:
            if name and name.isascii() and name.isdigit():
                parsed = int(name)
                if parsed > 0:
                    explicit_indexes.append(parsed - 1)
                else:
                    all_explicit = False
            else:
                all_explicit = False
    return (tuple(explicit_indexes) if all_explicit else (), tuple(slot_order) if has_duplicate else ())


def _compute_index_order(input_named_parameters: "tuple[str, ...]", all_occurrence_keyed: bool) -> "tuple[int, ...]":
    """Precompute 0-based positional slot indexes for explicit numbered or repeated named inputs."""
    if not input_named_parameters:
        return ()
    first = input_named_parameters[0]
    if first and first[0].isdigit():
        indexes: list[int] = []
        all_pos_digits = True
        for name in input_named_parameters:
            if not name.isascii() or not name.isdigit():
                all_pos_digits = False
                break
            parsed = int(name)
            if parsed <= 0:
                all_pos_digits = False
                break
            indexes.append(parsed - 1)
        if all_pos_digits:
            return tuple(indexes)
    if all_occurrence_keyed and len(input_named_parameters) > 1:
        slot_indexes: dict[str, int] = {}
        order: list[int] = []
        has_duplicate = False
        for name in input_named_parameters:
            slot = slot_indexes.get(name)
            if slot is None:
                slot = len(slot_indexes)
                slot_indexes[name] = slot
            else:
                has_duplicate = True
            order.append(slot)
        if has_duplicate:
            return tuple(order)
    return ()
