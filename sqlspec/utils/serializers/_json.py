"""Private JSON serialization engine for ``sqlspec.utils.serializers``."""

import contextlib
import datetime as dt
import enum
import json
import threading
import uuid as uuid_mod
from abc import abstractmethod
from collections.abc import Callable, Iterable, Iterator, Mapping
from decimal import Decimal
from ipaddress import IPv4Address, IPv4Interface, IPv4Network, IPv6Address, IPv6Interface, IPv6Network
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast, overload

if TYPE_CHECKING:
    from typing import Self

from sqlspec.exceptions import with_cause
from sqlspec.typing import MSGSPEC_INSTALLED, NUMPY_INSTALLED, ORJSON_INSTALLED, PYDANTIC_INSTALLED, UNSET
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.serializers._numpy import numpy_array_enc_hook
from sqlspec.utils.type_guards import dataclass_to_dict, is_attrs_instance, is_dataclass_instance, is_msgspec_struct

__all__ = (
    "DEFAULT_TYPE_ENCODERS",
    "BaseJSONSerializer",
    "JSONSerializer",
    "MsgspecSerializer",
    "OrjsonSerializer",
    "StandardLibSerializer",
    "TypeEncodersMap",
    "convert_date_to_iso",
    "convert_datetime_to_gmt_iso",
    "from_json",
    "get_default_serializer",
    "to_json",
    "to_jsonl",
)


TypeEncodersMap = Mapping[type, Callable[[Any], Any]]
StructuralEncoder = Callable[[Any], Any]


logger = get_logger(__name__)


def convert_datetime_to_gmt_iso(value: dt.datetime) -> str:
    """Normalize datetime values to ISO 8601 strings."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.UTC)
    return value.isoformat().replace("+00:00", "Z")


def convert_date_to_iso(value: dt.date) -> str:
    """Normalize date values to ISO 8601 strings."""
    return value.isoformat()


class _LazyTypeEncoders(dict[type, Callable[[Any], Any]]):
    """Load optional type keys when the public registry is first used."""

    __slots__ = ("_load_lock", "_loaded")
    __hash__ = None

    def __init__(self, encoders: "dict[type, Callable[[Any], Any]]") -> None:
        super().__init__(encoders)
        self._load_lock = threading.Lock()
        self._loaded = False

    def __contains__(self, key: object) -> bool:
        self._ensure_loaded()
        return super().__contains__(key)

    def __delitem__(self, key: type) -> None:
        self._ensure_loaded()
        super().__delitem__(key)

    def __eq__(self, other: object) -> bool:
        self._ensure_loaded()
        if isinstance(other, _LazyTypeEncoders):
            other._ensure_loaded()
        return super().__eq__(other)

    def __getitem__(self, key: type) -> "Callable[[Any], Any]":
        self._ensure_loaded()
        return super().__getitem__(key)

    def __iter__(self) -> "Iterator[type]":
        self._ensure_loaded()
        return super().__iter__()

    def __len__(self) -> int:
        self._ensure_loaded()
        return super().__len__()

    def __ne__(self, other: object) -> bool:
        return not self == other

    def __or__(self, other: Any, /) -> Any:
        self._ensure_loaded()
        return super().__or__(other)

    def __ror__(self, other: Any, /) -> Any:
        self._ensure_loaded()
        return super().__ror__(other)

    def __repr__(self) -> str:
        self._ensure_loaded()
        return super().__repr__()

    def __setitem__(self, key: type, value: "Callable[[Any], Any]") -> None:
        self._ensure_loaded()
        super().__setitem__(key, value)

    def __ior__(self, other: Any) -> "Self":  # type: ignore[override]
        self._ensure_loaded()
        super().__ior__(other)
        return self

    def clear(self) -> None:
        self._ensure_loaded()
        super().clear()

    def copy(self) -> "dict[type, Callable[[Any], Any]]":
        self._ensure_loaded()
        return super().copy()

    def get(self, key: type, default: Any = None) -> Any:
        self._ensure_loaded()
        return super().get(key, default)

    def items(self) -> "Any":
        self._ensure_loaded()
        return super().items()

    def keys(self) -> "Any":
        self._ensure_loaded()
        return super().keys()

    def pop(self, key: type, *args: Any) -> Any:
        self._ensure_loaded()
        return super().pop(key, *args)

    def popitem(self) -> "tuple[type, Callable[[Any], Any]]":
        self._ensure_loaded()
        return super().popitem()

    def setdefault(self, key: type, default: Any = None) -> Any:
        self._ensure_loaded()
        return super().setdefault(key, default)

    def update(self, *args: Any, **kwargs: Any) -> None:
        self._ensure_loaded()
        super().update(*args, **kwargs)

    def values(self) -> "Any":
        self._ensure_loaded()
        return super().values()

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        with self._load_lock:
            if self._loaded:
                return
            optional_encoders: dict[type, Callable[[Any], Any]] = {}
            with contextlib.suppress(ImportError):
                from asyncpg.pgproto import pgproto  # pyright: ignore[reportMissingImports]

                optional_encoders[pgproto.UUID] = str
            if NUMPY_INSTALLED:
                ndarray = cast("type[Any]", import_optional_attr("numpy", "ndarray"))
                generic = cast("type[Any]", import_optional_attr("numpy", "generic"))
                optional_encoders[ndarray] = numpy_array_enc_hook
                optional_encoders[generic] = numpy_array_enc_hook
            if PYDANTIC_INSTALLED:
                base_model = cast("type[Any]", import_optional_attr("pydantic", "BaseModel"))
                optional_encoders[base_model] = _dump_pydantic_model
            dict.update(self, optional_encoders)
            self._loaded = True


_STRUCTURAL_ENCODER_CACHE: Final["dict[type[Any], StructuralEncoder | None]"] = {}


class JSONSerializer(Protocol):
    """Protocol for JSON serializer implementations."""

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        """Encode Python data into JSON."""
        ...

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        """Decode JSON into Python data."""
        ...


class BaseJSONSerializer:
    """Base class shared by JSON serializer implementations."""

    __slots__ = ()

    @abstractmethod
    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        """Encode Python data into JSON."""
        ...

    @abstractmethod
    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        """Decode JSON into Python data."""
        ...

    def encode_jsonl(self, rows: "Iterable[Any]") -> bytes:
        """Encode an iterable of rows into newline-delimited UTF-8 JSON bytes."""
        buffer = bytearray()
        for row in rows:
            encoded = self.encode(row, as_bytes=True)
            buffer.extend(encoded if isinstance(encoded, bytes) else encoded.encode("utf-8"))
            buffer.append(_NEWLINE_BYTE)
        return bytes(buffer)


_NEWLINE_BYTE: Final[int] = 10


_orjson_fallback_serializer: "OrjsonSerializer | None" = None

_stdlib_fallback_serializer: "StandardLibSerializer | None" = None

_default_serializer: "JSONSerializer | None" = None


class MsgspecSerializer(BaseJSONSerializer):
    """Msgspec-based JSON serializer."""

    __slots__ = ("_decoder", "_enc_hook", "_encoder")

    def __init__(self, type_encoders: "TypeEncodersMap | None" = None) -> None:
        from msgspec.json import Decoder, Encoder

        self._enc_hook: Callable[[Any], Any] = _merge_type_encoders(type_encoders)
        self._encoder: Final[Encoder] = Encoder(enc_hook=self._enc_hook)
        self._decoder: Final[Decoder] = Decoder()

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        try:
            encoded = self._encoder.encode(data)
        except (TypeError, ValueError) as exc:
            if isinstance(exc, TypeError) and _is_explicit_unsupported_error(exc):
                raise
            _log_encode_fallback(exc)
            if ORJSON_INSTALLED:
                return _orjson_fallback().encode(data, as_bytes=as_bytes)
            return _stdlib_fallback().encode(data, as_bytes=as_bytes)
        return encoded if as_bytes else encoded.decode("utf-8")

    def encode_jsonl(self, rows: "Iterable[Any]") -> bytes:
        """Encode rows into newline-delimited UTF-8 JSON bytes using ``encode_into``."""
        buffer = bytearray()
        encode_into = self._encoder.encode_into
        for row in rows:
            start_len = len(buffer)
            try:
                encode_into(row, buffer, -1)
            except (TypeError, ValueError) as exc:
                del buffer[start_len:]
                if isinstance(exc, TypeError) and _is_explicit_unsupported_error(exc):
                    raise
                _log_encode_fallback(exc)
                fallback = _orjson_fallback() if ORJSON_INSTALLED else _stdlib_fallback()
                encoded = fallback.encode(row, as_bytes=True)
                buffer.extend(encoded if isinstance(encoded, bytes) else encoded.encode("utf-8"))
            buffer.append(_NEWLINE_BYTE)
        return bytes(buffer)

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        if isinstance(data, bytes):
            if not decode_bytes:
                return data
            try:
                return self._decoder.decode(data)
            except (TypeError, ValueError):
                if ORJSON_INSTALLED:
                    return _orjson_fallback().decode(data, decode_bytes=decode_bytes)
                return _stdlib_fallback().decode(data, decode_bytes=decode_bytes)
        try:
            return self._decoder.decode(data.encode("utf-8"))
        except (TypeError, ValueError):
            if ORJSON_INSTALLED:
                return _orjson_fallback().decode(data, decode_bytes=decode_bytes)
            return _stdlib_fallback().decode(data, decode_bytes=decode_bytes)


class OrjsonSerializer(BaseJSONSerializer):
    """Orjson-based JSON serializer."""

    __slots__ = ("_enc_hook",)

    def __init__(self, type_encoders: "TypeEncodersMap | None" = None) -> None:
        self._enc_hook: Callable[[Any], Any] = _merge_type_encoders(type_encoders)

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        from orjson import OPT_NAIVE_UTC, OPT_SERIALIZE_UUID
        from orjson import dumps as orjson_dumps  # pyright: ignore[reportMissingImports]

        options = OPT_NAIVE_UTC | OPT_SERIALIZE_UUID
        if NUMPY_INSTALLED:
            from orjson import OPT_SERIALIZE_NUMPY

            options |= OPT_SERIALIZE_NUMPY

        try:
            encoded = orjson_dumps(data, default=self._enc_hook, option=options)
        except TypeError as exc:
            if _is_explicit_unsupported_error(exc):
                raise
            if "type is not json serializable" in str(exc).lower():
                unsupported_msg = "unsupported JSON value"
                raise with_cause(TypeError(unsupported_msg), exc) from exc
            raise
        return encoded if as_bytes else encoded.decode("utf-8")

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        from orjson import loads as orjson_loads  # pyright: ignore[reportMissingImports]

        if isinstance(data, bytes) and not decode_bytes:
            return data
        return orjson_loads(data)


class StandardLibSerializer(BaseJSONSerializer):
    """Standard library JSON serializer fallback."""

    __slots__ = ("_enc_hook",)

    def __init__(self, type_encoders: "TypeEncodersMap | None" = None) -> None:
        self._enc_hook: Callable[[Any], Any] = _merge_type_encoders(type_encoders)

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        encoded = json.dumps(data, default=self._enc_hook)
        return encoded.encode("utf-8") if as_bytes else encoded

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        if isinstance(data, bytes):
            if not decode_bytes:
                return data
            return json.loads(data.decode("utf-8"))
        return json.loads(data)


def get_default_serializer() -> JSONSerializer:
    """Return the best available JSON serializer."""
    global _default_serializer

    if _default_serializer is None:
        if MSGSPEC_INSTALLED:
            with contextlib.suppress(ImportError):
                _default_serializer = MsgspecSerializer()
        if _default_serializer is None and ORJSON_INSTALLED:
            with contextlib.suppress(ImportError):
                _default_serializer = OrjsonSerializer()
        if _default_serializer is None:
            _default_serializer = StandardLibSerializer()

    if _default_serializer is None:
        msg = "No JSON serializer available; this should be unreachable"
        raise RuntimeError(msg)
    return _default_serializer


@overload
def to_json(data: Any, *, as_bytes: Literal[False] = ...) -> str: ...


@overload
def to_json(data: Any, *, as_bytes: Literal[True]) -> bytes: ...


def to_json(data: Any, *, as_bytes: bool = False) -> "str | bytes":
    """Encode Python data into JSON."""
    return get_default_serializer().encode(data, as_bytes=as_bytes)


def to_jsonl(rows: "Iterable[Any]") -> bytes:
    """Encode an iterable of rows into newline-delimited UTF-8 JSON bytes."""
    serializer = get_default_serializer()
    if isinstance(serializer, BaseJSONSerializer):
        return serializer.encode_jsonl(rows)
    buffer = bytearray()
    for row in rows:
        encoded = serializer.encode(row, as_bytes=True)
        buffer.extend(encoded if isinstance(encoded, bytes) else encoded.encode("utf-8"))
        buffer.append(_NEWLINE_BYTE)
    return bytes(buffer)


def from_json(data: "str | bytes", *, decode_bytes: bool = True) -> Any:
    """Decode JSON input into Python data."""
    return get_default_serializer().decode(data, decode_bytes=decode_bytes)


def _uuid_utils_type() -> "type[Any] | None":
    return cast("type[Any] | None", import_optional_attr("uuid_utils", "UUID"))


_UUID_UTILS_TYPE: "type[Any] | None" = _uuid_utils_type()


def _dump_pydantic_model(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return value.dict()


def _dump_msgspec_struct_fields(value: Any) -> "dict[str, Any]":
    return {
        field_name: field_val
        for field_name in value.__struct_fields__
        if (field_val := value.__getattribute__(field_name)) is not UNSET
    }


def _default_type_encoders() -> "dict[type, Callable[[Any], Any]]":
    """Construct the default type encoder registry.

    Mirrors ``advanced_alchemy.utils.serialization.DEFAULT_TYPE_ENCODERS`` in
    shape, with one deliberate divergence: ``Decimal`` encodes to ``float`` to
    preserve SQLSpec's historical JSON normalization behavior.
    """
    encoders: dict[type, Callable[[Any], Any]] = {
        dt.datetime: convert_datetime_to_gmt_iso,
        dt.date: convert_date_to_iso,
        dt.time: lambda v: v.isoformat(),
        dt.timedelta: lambda v: v.total_seconds(),
        Decimal: float,
        uuid_mod.UUID: str,
        Path: str,
        PurePath: str,
        IPv4Address: str,
        IPv4Interface: str,
        IPv4Network: str,
        IPv6Address: str,
        IPv6Interface: str,
        IPv6Network: str,
        frozenset: list,
        set: list,
        bytes: lambda v: v.decode("utf-8", errors="replace"),
        enum.Enum: lambda v: v.value,
    }

    if _UUID_UTILS_TYPE is not None:
        encoders[_UUID_UTILS_TYPE] = str

    return encoders


DEFAULT_TYPE_ENCODERS: Final["dict[type, Callable[[Any], Any]]"] = _LazyTypeEncoders(_default_type_encoders())
_STRUCTURAL_ENCODER_CACHE_MAX_SIZE: Final[int] = 1024


def _reset_structural_encoder_cache() -> None:
    _STRUCTURAL_ENCODER_CACHE.clear()


def _dump_attrs_instance(value: Any) -> Any:
    attrs_asdict = import_optional_attr("attrs", "asdict")
    return attrs_asdict(value, recurse=True)


def _structural_encoder(value: Any) -> Any:
    """Probe-based fallback for types that aren't keyed by class.

    ``dataclass``/``attrs``/``msgspec.Struct`` rely on ``is_*`` runtime probes
    rather than ``isinstance`` against a single base type, so they can't live
    in the type-keyed registry.
    """
    value_type = type(value)
    encoder = _STRUCTURAL_ENCODER_CACHE.get(value_type)
    if encoder is not None:
        return encoder(value)
    if value_type in _STRUCTURAL_ENCODER_CACHE:
        return None

    if len(_STRUCTURAL_ENCODER_CACHE) >= _STRUCTURAL_ENCODER_CACHE_MAX_SIZE:
        _STRUCTURAL_ENCODER_CACHE.clear()
    if is_dataclass_instance(value):
        _STRUCTURAL_ENCODER_CACHE[value_type] = dataclass_to_dict
        return dataclass_to_dict(value)
    if is_attrs_instance(value):
        _STRUCTURAL_ENCODER_CACHE[value_type] = _dump_attrs_instance
        return _dump_attrs_instance(value)
    if is_msgspec_struct(value):
        _STRUCTURAL_ENCODER_CACHE[value_type] = _dump_msgspec_struct_fields
        return _dump_msgspec_struct_fields(value)
    _STRUCTURAL_ENCODER_CACHE[value_type] = None
    return None


def _enc_hook(type_encoders: "Mapping[type, Callable[[Any], Any]]") -> "Callable[[Any], Any]":
    """Build an MRO-walking enc_hook bound to the supplied registry.

    Walks ``value.__class__.__mro__[:-1]`` (skipping ``object``) and returns
    the first matching encoder. Falls through to structural probes
    (dataclass / attrs / msgspec.Struct), then raises
    ``TypeError("unsupported JSON value: ...")`` — strict sqlspec semantics,
    divergent from advanced-alchemy's ``str`` fallback.
    """

    def enc_hook(value: Any) -> Any:
        for base in value.__class__.__mro__[:-1]:
            encoder = type_encoders.get(base)
            if encoder is not None:
                return encoder(value)
        structural = _structural_encoder(value)
        if structural is not None:
            return structural
        msg = f"unsupported JSON value: {type(value).__name__}"
        raise TypeError(msg)

    return enc_hook


_DEFAULT_ENC_HOOK: Final["Callable[[Any], Any]"] = _enc_hook(DEFAULT_TYPE_ENCODERS)


def _is_explicit_unsupported_error(exc: Exception) -> bool:
    return "unsupported json value" in str(exc).lower()


def _log_encode_fallback(exc: Exception) -> None:
    fallback_name = "orjson" if ORJSON_INSTALLED else "standard library json"
    logger.debug(
        "Msgspec JSON encode failed with %s: %s; falling back to %s",
        exc.__class__.__name__,
        exc,
        fallback_name,
        exc_info=(type(exc), exc, exc.__traceback__),
    )


def _orjson_fallback() -> "OrjsonSerializer":
    global _orjson_fallback_serializer
    if _orjson_fallback_serializer is None:
        _orjson_fallback_serializer = OrjsonSerializer()
    return _orjson_fallback_serializer


def _stdlib_fallback() -> "StandardLibSerializer":
    global _stdlib_fallback_serializer
    if _stdlib_fallback_serializer is None:
        _stdlib_fallback_serializer = StandardLibSerializer()
    return _stdlib_fallback_serializer


def _merge_type_encoders(type_encoders: "TypeEncodersMap | None") -> "Callable[[Any], Any]":
    """Return an enc_hook bound to defaults merged with caller overrides."""
    if not type_encoders:
        return _DEFAULT_ENC_HOOK
    merged: dict[type, Callable[[Any], Any]] = {**DEFAULT_TYPE_ENCODERS, **type_encoders}
    return _enc_hook(merged)
