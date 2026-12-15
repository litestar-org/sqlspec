"""Reusable converter builders for parameter configuration."""

import decimal
from typing import TYPE_CHECKING, Any, Protocol, final
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.uuids import uuid_from_int

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import Callable, Sequence


class _UUIDLike(Protocol):
    """Structural UUID shape shared by stdlib and uuid-utils."""

    int: int


__all__ = (
    "build_decimal_converter",
    "build_json_list_converter",
    "build_json_tuple_converter",
    "build_nested_decimal_normalizer",
    "build_uuid_coercions",
    "hash_callable",
    "should_json_encode_sequence",
    "time_iso_convert",
)

JSON_NESTED_TYPES: "tuple[type[Any], ...]" = (dict, list, tuple)

DEFAULT_DECIMAL_MODE: str = "preserve"

_DECIMAL_NORMALIZER_DISPATCHER = TypeDispatcher["Callable[['_DecimalNormalizer', Any], Any]"]()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DecimalNormalizer:
    __slots__ = ("_decimal_converter",)

    def __init__(self, decimal_converter: "Callable[[decimal.Decimal], Any]") -> None:
        self._decimal_converter = decimal_converter

    def __call__(self, value: Any) -> Any:
        handler = _DECIMAL_NORMALIZER_DISPATCHER.get(value)
        if handler is None:
            return value
        return handler(self, value)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _DecimalNormalizer:
            return NotImplemented
        return self._decimal_converter == other._decimal_converter

    def __hash__(self) -> int:
        return hash((_DecimalNormalizer, hash_callable(self._decimal_converter)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_DecimalNormalizer, (self._decimal_converter,))

    def convert_decimal(self, value: "decimal.Decimal") -> Any:
        return self._decimal_converter(value)


def hash_callable(value: Any) -> int:
    """Return a hash for a callable or converter, falling back to object identity."""
    try:
        return hash(value)
    except TypeError:
        return id(value)


def time_iso_convert(value: "dt.date | dt.datetime | dt.time") -> str:
    return value.isoformat()


def should_json_encode_sequence(sequence: "Sequence[Any]") -> bool:
    """Return ``True`` when a sequence should be JSON serialized."""

    return any(isinstance(item, JSON_NESTED_TYPES) for item in sequence if item is not None)


def build_json_list_converter(
    serializer: "Callable[[Any], str]", *, preserve_arrays: bool = True
) -> "Callable[[list[Any]], Any]":
    """Create a converter that serializes lists containing nested structures."""
    return _JsonListConverter(serializer, preserve_arrays)


def build_json_tuple_converter(
    serializer: "Callable[[Any], str]", *, preserve_arrays: bool = True
) -> "Callable[[tuple[Any, ...]], Any]":
    """Create a converter that mirrors list handling for tuples."""
    list_converter = _JsonListConverter(serializer, preserve_arrays)
    return _JsonTupleConverter(list_converter)


def build_decimal_converter(*, mode: str = DEFAULT_DECIMAL_MODE) -> "Callable[[decimal.Decimal], Any]":
    """Create a Decimal converter according to the desired mode."""

    if mode == "preserve":
        return _decimal_identity
    if mode == "string":
        return _decimal_to_string
    if mode == "float":
        return _decimal_to_float

    msg = f"Unsupported decimal converter mode: {mode}"
    raise ValueError(msg)


def build_nested_decimal_normalizer(*, mode: str = DEFAULT_DECIMAL_MODE) -> "Callable[[Any], Any]":
    """Return a callable that coerces ``Decimal`` values within nested structures."""
    decimal_converter = build_decimal_converter(mode=mode)
    return _DecimalNormalizer(decimal_converter)


def build_uuid_coercions(*, native: bool = False) -> "dict[type[Any], Callable[[Any], Any]]":
    """Return coercions for UUID parameter binding.

    Includes coercions for ``uuid_utils.UUID`` (if installed) and standard
    library ``uuid.UUID``.

    Args:
        native: When ``True``, convert ``uuid_utils.UUID`` → ``uuid.UUID``
            (via ``.bytes``, for drivers that bind ``uuid.UUID`` natively).
            When ``False`` (default), convert to ``str`` (for drivers that
            need a plain string.
    """
    coercions: dict[type[Any], Callable[[Any], Any]] = {}

    if not native:
        coercions[UUID] = _uuid_to_string

    uuid_utils_uuid = import_optional_attr("uuid_utils", "UUID")
    if uuid_utils_uuid is not None:
        coercions[uuid_utils_uuid] = _uuid_utils_to_stdlib if native else _uuid_to_string

    return coercions


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonListConverter:
    __slots__ = ("_preserve_arrays", "_serializer")

    def __init__(self, serializer: "Callable[[Any], str]", preserve_arrays: bool) -> None:
        self._serializer = serializer
        self._preserve_arrays = preserve_arrays

    def __call__(self, value: "list[Any]") -> Any:
        if not value:
            return value
        if self._preserve_arrays and not should_json_encode_sequence(value):
            return value
        return self._serializer(value)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _JsonListConverter:
            return NotImplemented
        return self._serializer == other._serializer and self._preserve_arrays == other._preserve_arrays

    def __hash__(self) -> int:
        return hash((_JsonListConverter, hash_callable(self._serializer), self._preserve_arrays))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_JsonListConverter, (self._serializer, self._preserve_arrays))


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _JsonTupleConverter:
    __slots__ = ("_list_converter",)

    def __init__(self, list_converter: _JsonListConverter) -> None:
        self._list_converter = list_converter

    def __call__(self, value: "tuple[Any, ...]") -> Any:
        if not value:
            return value
        return self._list_converter(list(value))

    def __eq__(self, other: object) -> bool:
        if type(other) is not _JsonTupleConverter:
            return NotImplemented
        return self._list_converter == other._list_converter

    def __hash__(self) -> int:
        return hash((_JsonTupleConverter, hash(self._list_converter)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_JsonTupleConverter, (self._list_converter,))


def _normalize_decimal_value(normalizer: "_DecimalNormalizer", value: Any) -> Any:
    return normalizer.convert_decimal(value)


def _normalize_decimal_sequence(normalizer: "_DecimalNormalizer", value: Any) -> Any:
    normalized: list[Any] | None = None
    for index, item in enumerate(value):
        normalized_item = normalizer(item)
        if normalized is None:
            if normalized_item is item:
                continue
            normalized = list(value[:index])
        normalized.append(normalized_item)
    if normalized is None:
        return value
    return tuple(normalized) if isinstance(value, tuple) else normalized


def _normalize_decimal_dict(normalizer: "_DecimalNormalizer", value: Any) -> Any:
    normalized_dict: dict[Any, Any] | None = None
    for key, item in value.items():
        normalized_item = normalizer(item)
        if normalized_dict is None:
            if normalized_item is item:
                continue
            normalized_dict = dict(value)
        normalized_dict[key] = normalized_item
    return value if normalized_dict is None else normalized_dict


_DECIMAL_NORMALIZER_DISPATCHER.register(decimal.Decimal, _normalize_decimal_value)

_DECIMAL_NORMALIZER_DISPATCHER.register(list, _normalize_decimal_sequence)

_DECIMAL_NORMALIZER_DISPATCHER.register(tuple, _normalize_decimal_sequence)

_DECIMAL_NORMALIZER_DISPATCHER.register(dict, _normalize_decimal_dict)


def _decimal_identity(value: "decimal.Decimal") -> "decimal.Decimal":
    return value


def _decimal_to_string(value: "decimal.Decimal") -> str:
    return str(value)


def _decimal_to_float(value: "decimal.Decimal") -> float:
    return float(value)


def _uuid_to_string(value: object) -> str:
    return str(value)


def _uuid_utils_to_stdlib(value: _UUIDLike) -> UUID:
    return uuid_from_int(value.int)
