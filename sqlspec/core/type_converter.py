"""Base classes, scalar helpers, and converter builders for type conversion."""

from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, Protocol, final
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec._typing import msgspec_json_decode
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.uuids import uuid_from_int, uuid_from_string

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

__all__ = (
    "BaseInputConverter",
    "build_decimal_converter",
    "build_json_list_converter",
    "build_json_tuple_converter",
    "build_nested_decimal_normalizer",
    "build_uuid_coercions",
    "convert_decimal",
    "convert_iso_date",
    "convert_iso_datetime",
    "convert_iso_time",
    "convert_json",
    "convert_uuid",
    "format_datetime_rfc3339",
    "hash_callable",
    "parse_datetime_rfc3339",
    "should_json_encode_sequence",
    "time_iso_convert",
)

JSON_NESTED_TYPES: Final[tuple[type[Any], ...]] = (dict, list, tuple)
DEFAULT_DECIMAL_MODE: Final[str] = "preserve"


@mypyc_attr(allow_interpreted_subclasses=True)
class BaseInputConverter:
    """Base class for converting Python params to database format.

    .. deprecated:: 0.80.0
        Will be removed in SQLSpec 0.81.0.
    """

    __slots__ = ()

    def __init__(self) -> None:
        """Initialize the base input converter."""
        if type(self) is BaseInputConverter:
            warn_deprecation("0.80.0", "BaseInputConverter", "class", removal_in="0.81.0")

    def convert_params(self, params: "dict[str, Any] | None") -> "dict[str, Any] | None":
        """Convert parameters for database execution.

        .. deprecated:: 0.80.0
            Will be removed in SQLSpec 0.81.0.

        Args:
            params: Dictionary of parameters to convert.

        Returns:
            Converted parameters dictionary, or None if input was None.
        """
        warn_deprecation("0.80.0", "BaseInputConverter.convert_params", "method", removal_in="0.81.0")
        return params


def convert_uuid(value: str) -> UUID:
    """Convert UUID string to UUID object.

    Args:
        value: UUID string.

    Returns:
        UUID object.
    """
    return uuid_from_string(value)


def convert_iso_datetime(value: str) -> "datetime":
    """Convert ISO 8601 datetime string to datetime object.

    Args:
        value: ISO datetime string.

    Returns:
        datetime object.
    """
    is_utc = value.endswith("Z")
    if is_utc:
        value = value[:-1] + "+00:00"

    if " " in value and "T" not in value:
        value = value.replace(" ", "T")

    result = datetime.fromisoformat(value)
    if is_utc and result.tzinfo is None:
        return result.replace(tzinfo=UTC)
    return result


def convert_iso_date(value: str) -> "date":
    """Convert ISO date string to date object.

    Args:
        value: ISO date string.

    Returns:
        date object.
    """
    return date.fromisoformat(value)


def convert_iso_time(value: str) -> "time":
    """Convert ISO time string to time object.

    Args:
        value: ISO time string.

    Returns:
        time object.
    """
    return time.fromisoformat(value)


def convert_json(value: "str | bytes") -> "Any":
    """Convert JSON string or bytes to Python object.

    Args:
        value: JSON string or UTF-8 JSON bytes.

    Returns:
        Decoded Python object.
    """
    return msgspec_json_decode(value)


def convert_decimal(value: str) -> "Decimal":
    """Convert string to Decimal for precise arithmetic.

    Args:
        value: Decimal string.

    Returns:
        Decimal object.
    """
    return Decimal(value)


def format_datetime_rfc3339(dt: "datetime") -> str:
    """Format datetime as RFC 3339 compliant string.

    Args:
        dt: datetime object.

    Returns:
        RFC 3339 formatted datetime string.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.isoformat()


def parse_datetime_rfc3339(dt_str: str) -> "datetime":
    """Parse RFC 3339 datetime string.

    Args:
        dt_str: RFC 3339 datetime string.

    Returns:
        datetime object.
    """
    return convert_iso_datetime(dt_str)


def hash_callable(value: Any) -> int:
    """Return a hash for a callable or converter, falling back to object identity."""
    try:
        return hash(value)
    except TypeError:
        return id(value)


def time_iso_convert(value: "date | datetime | time") -> str:
    """Format a date, datetime, or time value as an ISO 8601 string."""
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


def build_decimal_converter(*, mode: str = DEFAULT_DECIMAL_MODE) -> "Callable[[Decimal], Any]":
    """Create a Decimal converter according to the desired mode."""
    if mode == "preserve":
        return _decimal_identity
    if mode == "string":
        return str
    if mode == "float":
        return float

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
        native: When ``True``, convert ``uuid_utils.UUID`` to ``uuid.UUID``
            for drivers that bind ``uuid.UUID`` natively.
            When ``False`` (default), convert to ``str`` for drivers that
            need a plain string.
    """
    coercions: dict[type[Any], Callable[[Any], Any]] = {}

    if not native:
        coercions[UUID] = str

    uuid_utils_uuid = import_optional_attr("uuid_utils", "UUID")
    if uuid_utils_uuid is not None:
        coercions[uuid_utils_uuid] = _uuid_utils_to_stdlib if native else str

    return coercions


class _UUIDLike(Protocol):
    """Structural UUID shape shared by stdlib and uuid-utils."""

    int: int


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DecimalNormalizer:
    __slots__ = ("_decimal_converter",)

    def __init__(self, decimal_converter: "Callable[[Decimal], Any]") -> None:
        self._decimal_converter = decimal_converter

    def __call__(self, value: Any) -> Any:
        if isinstance(value, Decimal):
            return self._decimal_converter(value)
        if isinstance(value, (list, tuple)):
            normalized: list[Any] | None = None
            for index, item in enumerate(value):
                normalized_item = self(item)
                if normalized is None:
                    if normalized_item is item:
                        continue
                    normalized = list(value[:index])
                normalized.append(normalized_item)
            if normalized is None:
                return value
            return tuple(normalized) if isinstance(value, tuple) else normalized
        if isinstance(value, dict):
            normalized_dict: dict[Any, Any] | None = None
            for key, item in value.items():
                normalized_item = self(item)
                if normalized_dict is None:
                    if normalized_item is item:
                        continue
                    normalized_dict = dict(value)
                normalized_dict[key] = normalized_item
            return value if normalized_dict is None else normalized_dict
        return value

    def __eq__(self, other: object) -> bool:
        if type(other) is not _DecimalNormalizer:
            return NotImplemented
        return self._decimal_converter == other._decimal_converter

    def __hash__(self) -> int:
        return hash((_DecimalNormalizer, hash_callable(self._decimal_converter)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_DecimalNormalizer, (self._decimal_converter,))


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


def _decimal_identity(value: "Decimal") -> "Decimal":
    return value


def _uuid_utils_to_stdlib(value: _UUIDLike) -> UUID:
    return uuid_from_int(value.int)
