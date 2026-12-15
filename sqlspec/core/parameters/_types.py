"""Core parameter data structures and utilities."""

from collections.abc import Callable, Collection, Generator, Iterable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, TypeAlias, final

from mypy_extensions import mypyc_attr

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
    "hash_callable",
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
    "_default_execution_style_value",
    "_default_style_value",
    "_hash_cache",
    "_positional_default_execution",
    "_supports_named_execution",
    "allow_mixed_parameter_styles",
    "ast_transformer",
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
    "_has_named_style",
    "_has_positional_style",
    "_parameters",
    "_placeholder_counts",
    "_simple_positional_count",
    "is_positional_only",
    "named_parameters",
    "reused_ordinals",
    "styles",
)
PARAMETER_PROCESSING_RESULT_SLOTS: Final[tuple[str, ...]] = (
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
_NAMED_STYLE_VALUES: Final[frozenset[str]] = frozenset(style.value for style in _NAMED_STYLES)
_POSITIONAL_STYLE_VALUES: Final[frozenset[str]] = frozenset(style.value for style in _POSITIONAL_STYLES)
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
            value_id = id(self.value)
            self._hash = hash((value_id, self.original_type, self.semantic_name))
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
        self.name = name
        self.style = style
        self.position = position
        self.ordinal = ordinal
        self.placeholder_text = placeholder_text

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
    ) -> None:
        self.default_parameter_style = default_parameter_style
        self.supported_parameter_styles = frozenset(supported_parameter_styles or (default_parameter_style,))
        self.supported_execution_parameter_styles = (
            frozenset(supported_execution_parameter_styles) if supported_execution_parameter_styles else None
        )
        self.default_execution_parameter_style = default_execution_parameter_style or default_parameter_style
        self.type_coercion_map = dict(type_coercion_map or {})
        self.has_native_list_expansion = has_native_list_expansion
        self.output_transformer = output_transformer
        self.ast_transformer = ast_transformer
        self.needs_static_script_compilation = needs_static_script_compilation
        self.allow_mixed_parameter_styles = allow_mixed_parameter_styles
        self.preserve_parameter_format = preserve_parameter_format
        self.preserve_original_params_for_many = preserve_original_params_for_many
        self.strict_named_parameters = strict_named_parameters
        self.json_serializer = json_serializer
        self.json_deserializer = json_deserializer
        self._hash_cache: int | None = None
        self._coercion_dispatcher: TypeDispatcher[Callable[[Any], Any]] | None = None
        self._coercion_fallbacks: tuple[tuple[type, Callable[[Any], Any]], ...] | None = None
        self._default_style_value: str = default_parameter_style.value
        self._default_execution_style_value: str = self.default_execution_parameter_style.value
        self._positional_default_execution: bool = self.default_execution_parameter_style in _POSITIONAL_STYLES
        self._supports_named_execution: bool = bool(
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
            ),
        )

    def replace(self, **overrides: Any) -> "ParameterStyleConfig":
        data: dict[str, Any] = {
            "default_parameter_style": self.default_parameter_style,
            "supported_parameter_styles": set(self.supported_parameter_styles),
            "supported_execution_parameter_styles": (
                set(self.supported_execution_parameter_styles)
                if self.supported_execution_parameter_styles is not None
                else None
            ),
            "default_execution_parameter_style": self.default_execution_parameter_style,
            "type_coercion_map": dict(self.type_coercion_map),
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
        }
        data.update(overrides)
        return ParameterStyleConfig(**data)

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
        self.name = name
        self.default_style = default_style
        self.supported_styles = frozenset(supported_styles)
        self.default_execution_style = default_execution_style
        self.supported_execution_styles = (
            frozenset(supported_execution_styles) if supported_execution_styles is not None else None
        )
        self.has_native_list_expansion = has_native_list_expansion
        self.preserve_parameter_format = preserve_parameter_format
        self.needs_static_script_compilation = needs_static_script_compilation
        self.allow_mixed_parameter_styles = allow_mixed_parameter_styles
        self.preserve_original_params_for_many = preserve_original_params_for_many
        self.strict_named_parameters = strict_named_parameters
        self.json_serializer_strategy = json_serializer_strategy
        self.custom_type_coercions = (
            MappingProxyType(dict(custom_type_coercions)) if custom_type_coercions else MappingProxyType({})
        )
        self.default_output_transformer = default_output_transformer
        self.default_ast_transformer = default_ast_transformer
        self.extras = MappingProxyType(dict(extras)) if extras else MappingProxyType({})
        self.default_dialect = default_dialect
        self.statement_kwargs = MappingProxyType(dict(statement_kwargs)) if statement_kwargs else MappingProxyType({})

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
    _all_occurrence_keyed: bool
    _expected_named_keys: "frozenset[str] | None"
    _has_named_style: bool
    _has_positional_style: bool
    _simple_positional_count: int
    is_positional_only: bool
    named_parameters: tuple[str, ...]
    reused_ordinals: tuple[int, ...]
    styles: tuple[str, ...]

    def __init__(self, parameters: "Sequence[ParameterInfo] | None" = None) -> None:
        param_tuple: tuple[ParameterInfo, ...] = (
            parameters if type(parameters) is tuple else tuple(parameters) if parameters else ()
        )
        self._parameters = param_tuple

        if not param_tuple:
            self.styles = ()
            self.is_positional_only = False
            self._placeholder_counts = {}
            self.reused_ordinals = ()
            self.named_parameters = ()
            self._has_positional_style = False
            self._has_named_style = False
            self._all_occurrence_keyed = True
            self._simple_positional_count = 0
            self._expected_named_keys = None
            return

        first_style = param_tuple[0].style
        first_style_value = first_style.value
        unique_styles: set[str] | None = None
        placeholder_counts: dict[str, int] = {}
        reused_ordinals: list[int] = []
        named_parameters: list[str] = []
        has_positional = False
        has_named = False
        all_occurrence_keyed = True
        all_simple_occurrence = first_style is ParameterStyle.QMARK or first_style is ParameterStyle.POSITIONAL_PYFORMAT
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
                if style is not ParameterStyle.QMARK and style is not ParameterStyle.POSITIONAL_PYFORMAT:
                    all_occurrence_keyed = False
            else:
                all_occurrence_keyed = False
                if style in _NAMED_STYLES:
                    has_named = True

            placeholder = param.placeholder_text
            current_count = placeholder_counts.get(placeholder, 0)
            placeholder_counts[placeholder] = current_count + 1
            if current_count:
                reused_ordinals.append(param.ordinal)

            name = param.name
            if name is not None:
                named_parameters.append(name)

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
                style not in _NAMED_STYLES or not name or name.startswith("$") or name.isdigit() or placeholder == name
            ):
                all_plain_named = False

        if unique_styles is None:
            self.styles = (first_style_value,)
            self.is_positional_only = has_positional
        else:
            self.styles = tuple(sorted(unique_styles))
            self.is_positional_only = all(style in _POSITIONAL_STYLE_VALUES for style in self.styles)

        self._placeholder_counts = placeholder_counts
        self.reused_ordinals = tuple(reused_ordinals)
        self.named_parameters = tuple(named_parameters)
        self._has_positional_style = has_positional
        self._has_named_style = has_named
        self._all_occurrence_keyed = all_occurrence_keyed

        if all_simple_occurrence:
            self._simple_positional_count = len(param_tuple)
        elif all_indexed and index_values and min(index_values) == 0 and max(index_values) == len(index_values) - 1:
            self._simple_positional_count = len(index_values)
        else:
            self._simple_positional_count = -1

        if all_plain_named:
            expected_named = frozenset(named_parameters)
            if any(param.placeholder_text in expected_named for param in param_tuple):
                self._expected_named_keys = None
            else:
                self._expected_named_keys = expected_named
        else:
            self._expected_named_keys = None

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
    ) -> None:
        self.sql = sql
        self.parameters = parameters
        self.parameter_profile = parameter_profile
        self.sqlglot_sql = sqlglot_sql or sql
        self.parsed_expression = parsed_expression
        self.input_named_parameters = input_named_parameters or ()
        self.applied_wrap_types = applied_wrap_types
        self.placeholder_only = placeholder_only
        self.needs_coercion = needs_coercion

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


def hash_callable(value: Any) -> int:
    """Return a hash for a callable or converter, falling back to object identity."""
    try:
        return hash(value)
    except TypeError:
        return id(value)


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
