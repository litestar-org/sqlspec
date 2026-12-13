"""Private JSON serialization engine for ``sqlspec.utils.serializers``."""

import contextlib
import datetime as dt
import enum
import json
import math
import threading
import uuid as uuid_mod
from abc import abstractmethod
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from decimal import Decimal
from ipaddress import IPv4Address, IPv4Interface, IPv4Network, IPv6Address, IPv6Interface, IPv6Network
from itertools import islice
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, cast, final, overload

from mypy_extensions import mypyc_attr

from sqlspec._typing import MsgspecDecodeError, msgspec_to_builtins
from sqlspec.exceptions import with_cause
from sqlspec.typing import MSGSPEC_INSTALLED, NUMPY_INSTALLED, PYDANTIC_INSTALLED, UNSET
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional_attr
from sqlspec.utils.serializers._numpy import numpy_array_enc_hook
from sqlspec.utils.type_guards import dataclass_to_dict, is_attrs_instance, is_dataclass_instance, is_msgspec_struct

if TYPE_CHECKING:
    from typing import Self

__all__ = (
    "DEFAULT_TYPE_ENCODERS",
    "BaseJSONSerializer",
    "JSONSerializer",
    "JSONTypeEncoder",
    "MsgspecSerializer",
    "OrjsonSerializer",
    "StandardLibSerializer",
    "TypeEncodersMap",
    "convert_date_to_iso",
    "convert_datetime_to_gmt_iso",
    "from_json",
    "from_jsonl",
    "get_default_serializer",
    "normalize_json_builtins",
    "to_json",
    "to_jsonl",
)


TypeEncodersMap = Mapping[type, Callable[[Any], Any]]
StructuralEncoder = Callable[[Any], Any]


logger = get_logger(__name__)

_NEWLINE_BYTE: Final[int] = 10
_MSGSPEC_ENCODE_LINES_MIN_VERSION: Final[tuple[int, int]] = (0, 23)
_MSGSPEC_VERSION_PAIR_LEN: Final[int] = 2
_BUILTIN_NORMALIZE_TYPES: Final[tuple[type[Any], ...]] = (Decimal,)
_default_serializer: "JSONSerializer | None" = None


def convert_datetime_to_gmt_iso(value: dt.datetime) -> str:
    """Normalize datetime values to ISO 8601 strings."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.UTC)
    return value.isoformat().replace("+00:00", "Z")


def convert_date_to_iso(value: dt.date) -> str:
    """Normalize date values to ISO 8601 strings."""
    return value.isoformat()


class JSONSerializer(Protocol):
    """Protocol for JSON serializer implementations."""

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        """Encode Python data into JSON."""
        ...

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        """Decode JSON into Python data."""
        ...


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class JSONTypeEncoder:
    """MRO-walking JSON type encoder with cached structural fallbacks.

    Resolves exact ``type(value)`` registrations first, walks
    ``type(value).__mro__[1:-1]`` (skipping ``object``), and falls through to
    probe-cached structural encoders for ``dataclass``, ``attrs``, and
    ``msgspec.Struct`` instances before raising ``TypeError``.
    """

    __slots__ = ("_lazy", "_type_encoders")

    _structural_cache_lock: ClassVar[threading.Lock] = threading.Lock()
    _structural_cache: ClassVar["dict[type[Any], StructuralEncoder | None]"] = {}
    _structural_cache_max_size: ClassVar[int] = 1024
    _cache_miss: ClassVar[object] = object()

    def __init__(self, type_encoders: "Mapping[type, Callable[[Any], Any]]") -> None:
        self._lazy: _LazyTypeEncoders | None = type_encoders if isinstance(type_encoders, _LazyTypeEncoders) else None
        self._type_encoders: Mapping[type, Callable[[Any], Any]] = type_encoders

    def __call__(self, value: Any) -> Any:
        lookup = self._lazy.snapshot() if self._lazy is not None else self._type_encoders
        value_type = type(value)
        encoder = lookup.get(value_type)
        if encoder is not None:
            return encoder(value)
        for base in value_type.__mro__[1:-1]:
            encoder = lookup.get(base)
            if encoder is not None:
                return encoder(value)
        structural = self._structural_encoder(value)
        if structural is not None:
            return structural
        msg = f"unsupported JSON value: {value_type.__name__}"
        raise TypeError(msg)

    @classmethod
    def reset_structural_cache(cls) -> None:
        """Clear the shared structural encoder cache."""
        with cls._structural_cache_lock:
            cls._structural_cache = {}

    @classmethod
    def _structural_encoder(cls, value: Any) -> Any:
        raw_value: Any = value
        value_type = type(raw_value)
        cache_miss = cls._cache_miss
        encoder = cls._structural_cache.get(value_type, cache_miss)
        if encoder is not cache_miss:
            if encoder is None:
                return None
            return cast("StructuralEncoder", encoder)(raw_value)

        with cls._structural_cache_lock:
            current = cls._structural_cache
            cached = current.get(value_type, cache_miss)
            if cached is not cache_miss:
                resolved = cast("StructuralEncoder | None", cached)
            else:
                if is_dataclass_instance(value):
                    resolved = dataclass_to_dict
                elif is_attrs_instance(value):
                    resolved = _dump_attrs_instance
                elif not isinstance(value, type) and is_msgspec_struct(value):
                    resolved = _dump_msgspec_struct_fields
                else:
                    resolved = None

                max_size = cls._structural_cache_max_size
                if len(current) >= max_size:
                    keep = max_size // 2
                    new_cache: dict[type[Any], StructuralEncoder | None] = (
                        dict(islice(current.items(), len(current) - keep, None)) if keep > 0 else {}
                    )
                else:
                    new_cache = dict(current)
                new_cache[value_type] = resolved
                cls._structural_cache = new_cache

        return resolved(raw_value) if resolved is not None else None


class BaseJSONSerializer:
    """Base class shared by JSON serializer implementations."""

    __slots__ = ()

    _stdlib_fallback_serializer: ClassVar["StandardLibSerializer | None"] = None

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

    def decode_jsonl(self, data: "str | bytes") -> "list[Any]":
        """Decode newline-delimited JSON rows into a list of Python objects."""
        if not data:
            return []
        return [self.decode(line) for line in data.splitlines() if line.strip()]

    @classmethod
    def _stdlib_fallback(cls) -> "StandardLibSerializer":
        serializer = BaseJSONSerializer._stdlib_fallback_serializer
        if serializer is None:
            serializer = StandardLibSerializer()
            BaseJSONSerializer._stdlib_fallback_serializer = serializer
        return serializer

    @staticmethod
    def _is_explicit_unsupported_error(exc: Exception) -> bool:
        message = str(exc).lower()
        return "unsupported json value" in message and not message.endswith((": bool", ": nonetype"))

    @staticmethod
    def _merge_type_encoders(type_encoders: "TypeEncodersMap | None") -> JSONTypeEncoder:
        if not type_encoders:
            return _DEFAULT_ENC_HOOK
        merged: dict[type, Callable[[Any], Any]] = {**DEFAULT_TYPE_ENCODERS, **type_encoders}
        return JSONTypeEncoder(merged)


class MsgspecSerializer(BaseJSONSerializer):
    """Msgspec-based JSON serializer."""

    __slots__ = (
        "_decode_error",
        "_decoder",
        "_enc_hook",
        "_encode_lines_fallback_logged",
        "_encoder",
        "_use_decode_lines",
        "_use_encode_lines",
    )

    def __init__(self, type_encoders: "TypeEncodersMap | None" = None) -> None:
        from msgspec.json import Decoder, Encoder

        self._enc_hook: JSONTypeEncoder = self._merge_type_encoders(type_encoders)
        decimal_format = self._resolve_decimal_format(type_encoders)
        try:
            encoder = Encoder(enc_hook=self._enc_hook, decimal_format=decimal_format)
        except TypeError:
            encoder = Encoder(enc_hook=self._enc_hook)
        self._encoder: Final[Encoder] = encoder
        decoder = Decoder()
        self._decoder: Final[Decoder] = decoder
        self._decode_error: Final[type[Exception]] = MsgspecDecodeError
        self._use_encode_lines: bool = self._msgspec_supports_encode_lines(Encoder)
        self._use_decode_lines: bool = hasattr(decoder, "decode_lines")
        self._encode_lines_fallback_logged: bool = False

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        fallback_exc: Exception | None = None
        try:
            encoded = self._encoder.encode(data)
        except (TypeError, ValueError) as exc:
            if isinstance(exc, TypeError) and self._is_explicit_unsupported_error(exc):
                raise
            fallback_exc = exc
        else:
            return encoded if as_bytes else encoded.decode("utf-8")
        if fallback_exc is not None:
            self._log_encode_fallback(fallback_exc)
        return self._stdlib_fallback().encode(data, as_bytes=as_bytes)

    def encode_jsonl(self, rows: "Iterable[Any]") -> bytes:
        """Encode rows into newline-delimited UTF-8 JSON bytes using ``encode_lines`` or ``encode_into``."""
        logged_encode_lines_fallback = False
        if self._use_encode_lines and isinstance(rows, Sequence):
            encode_lines_exc: Exception | None = None
            try:
                return self._encoder.encode_lines(rows)
            except (TypeError, ValueError) as exc:
                if isinstance(exc, TypeError) and self._is_explicit_unsupported_error(exc):
                    raise
                encode_lines_exc = exc
            if encode_lines_exc is not None:
                logged_encode_lines_fallback = True
                if not self._encode_lines_fallback_logged:
                    self._encode_lines_fallback_logged = True
                    self._log_encode_fallback(encode_lines_exc)
        buffer = bytearray()
        encode_into = self._encoder.encode_into
        for row in rows:
            start_len = len(buffer)
            row_exc: Exception | None = None
            try:
                encode_into(row, buffer, -1)
            except (TypeError, ValueError) as exc:
                del buffer[start_len:]
                if isinstance(exc, TypeError) and self._is_explicit_unsupported_error(exc):
                    raise
                row_exc = exc
            if row_exc is not None:
                if not logged_encode_lines_fallback:
                    logged_encode_lines_fallback = True
                    if not self._encode_lines_fallback_logged:
                        self._encode_lines_fallback_logged = True
                        self._log_encode_fallback(row_exc)
                encoded = self._stdlib_fallback().encode(row, as_bytes=True)
                buffer.extend(encoded if isinstance(encoded, bytes) else encoded.encode("utf-8"))
            buffer.append(_NEWLINE_BYTE)
        return bytes(buffer)

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        if isinstance(data, bytes) and not decode_bytes:
            return data
        try:
            return self._decoder.decode(data)
        except self._decode_error:
            raise
        except (TypeError, ValueError):
            pass
        return self._stdlib_fallback().decode(data, decode_bytes=decode_bytes)

    def decode_jsonl(self, data: "str | bytes") -> "list[Any]":
        """Decode newline-delimited JSON rows using ``Decoder.decode_lines`` when available."""
        if not data:
            return []
        if self._use_decode_lines:
            return self._decoder.decode_lines(data)
        return super().decode_jsonl(data)

    @staticmethod
    def _msgspec_supports_encode_lines(encoder_cls: type[Any]) -> bool:
        if not hasattr(encoder_cls, "encode_lines"):
            return False
        try:
            import msgspec
        except ImportError:
            return False
        version_str = getattr(msgspec, "__version__", "")
        parts: list[int] = []
        for token in version_str.split("."):
            digits = ""
            for ch in token:
                if ch.isdigit():
                    digits += ch
                else:
                    break
            if not digits:
                break
            parts.append(int(digits))
            if len(parts) == _MSGSPEC_VERSION_PAIR_LEN:
                break
        return tuple(parts) >= _MSGSPEC_ENCODE_LINES_MIN_VERSION

    @staticmethod
    def _has_decimal_subclass(type_encoders: "TypeEncodersMap | None") -> bool:
        for key in dict.keys(DEFAULT_TYPE_ENCODERS):
            if isinstance(key, type) and key is not Decimal and issubclass(key, Decimal):
                return True
        if type_encoders is None or type_encoders is DEFAULT_TYPE_ENCODERS:
            return False
        keys: Iterable[type] = (
            dict.keys(type_encoders) if isinstance(type_encoders, _LazyTypeEncoders) else type_encoders
        )
        return any(isinstance(key, type) and key is not Decimal and issubclass(key, Decimal) for key in keys)

    def _resolve_decimal_format(self, type_encoders: "TypeEncodersMap | None") -> Any:
        if self._has_decimal_subclass(type_encoders):
            return self._enc_hook
        decimal_encoder: Callable[[Any], Any] | None
        if type_encoders is None:
            decimal_encoder = dict.get(DEFAULT_TYPE_ENCODERS, Decimal)
        elif isinstance(type_encoders, _LazyTypeEncoders):
            decimal_encoder = dict.get(type_encoders, Decimal)
            if decimal_encoder is None:
                decimal_encoder = dict.get(DEFAULT_TYPE_ENCODERS, Decimal)
        elif Decimal in type_encoders:
            decimal_encoder = type_encoders[Decimal]
        else:
            decimal_encoder = dict.get(DEFAULT_TYPE_ENCODERS, Decimal)
        if decimal_encoder is None or decimal_encoder is str:
            return "string"
        return decimal_encoder

    @staticmethod
    def _log_encode_fallback(exc: Exception) -> None:
        logger.debug(
            "Msgspec JSON encode failed with %s: %s; falling back to standard library json",
            exc.__class__.__name__,
            exc,
            exc_info=(type(exc), exc, exc.__traceback__),
        )


class OrjsonSerializer(BaseJSONSerializer):
    """Opt-in Orjson-based JSON serializer."""

    __slots__ = ("_enc_hook",)

    def __init__(self, type_encoders: "TypeEncodersMap | None" = None) -> None:
        self._enc_hook: JSONTypeEncoder = self._merge_type_encoders(type_encoders)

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
            if self._is_explicit_unsupported_error(exc):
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
        self._enc_hook: JSONTypeEncoder = self._merge_type_encoders(type_encoders)

    def encode(self, data: Any, *, as_bytes: bool = False) -> "str | bytes":
        encoded = json.dumps(data, default=self._enc_hook, ensure_ascii=False)
        return encoded.encode("utf-8") if as_bytes else encoded

    def decode(self, data: "str | bytes", *, decode_bytes: bool = True) -> Any:
        if isinstance(data, bytes):
            if not decode_bytes:
                return data
            return json.loads(data.decode("utf-8"))
        return json.loads(data)


def get_default_serializer() -> JSONSerializer:
    """Return the default JSON serializer (``MsgspecSerializer`` or ``StandardLibSerializer``)."""
    global _default_serializer

    if _default_serializer is None:
        if MSGSPEC_INSTALLED:
            with contextlib.suppress(ImportError):
                _default_serializer = MsgspecSerializer()
        if _default_serializer is None:
            _default_serializer = StandardLibSerializer()

    if _default_serializer is None:
        msg = "No JSON serializer available; this should be unreachable"
        raise RuntimeError(msg)
    return _default_serializer


def normalize_json_builtins(obj: Any) -> Any:
    """Normalize Python objects into JSON-compatible builtin values.

    Matches ``from_json(to_json(obj))`` semantics for exact ``Decimal``,
    ``Decimal`` subclasses, non-finite floats (``NaN``, ``Inf``, ``-Inf``),
    and registered type encoders without a JSON encode/decode round-trip when
    ``msgspec`` is installed.
    """
    if MSGSPEC_INSTALLED and msgspec_to_builtins is not None:
        try:
            normalized = msgspec_to_builtins(
                obj, str_keys=True, builtin_types=_BUILTIN_NORMALIZE_TYPES, enc_hook=_DEFAULT_ENC_HOOK
            )
        except (TypeError, ValueError) as exc:
            if isinstance(exc, TypeError) and BaseJSONSerializer._is_explicit_unsupported_error(exc):
                raise
        else:
            return _sanitize_json_builtins(normalized)
    return _sanitize_json_builtins(json.loads(BaseJSONSerializer._stdlib_fallback().encode(obj)))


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


def from_jsonl(data: "str | bytes") -> "list[Any]":
    """Decode newline-delimited JSON input into a list of Python objects."""
    serializer = get_default_serializer()
    if isinstance(serializer, BaseJSONSerializer):
        return serializer.decode_jsonl(data)
    if not data:
        return []
    return [serializer.decode(line) for line in data.splitlines() if line.strip()]


class _LazyTypeEncoders(dict[type, Callable[[Any], Any]]):
    """Load optional type keys on first use and serve reads from atomic dict snapshots."""

    __slots__ = ("_load_lock", "_loaded", "_snapshot")
    __hash__ = None

    def __init__(self, encoders: "dict[type, Callable[[Any], Any]]") -> None:
        super().__init__(encoders)
        self._load_lock = threading.Lock()
        self._loaded = False
        self._snapshot: dict[type, Callable[[Any], Any]] | None = None

    def __contains__(self, key: object) -> bool:
        return key in self.snapshot()

    def __delitem__(self, key: type) -> None:
        self._ensure_loaded()
        with self._load_lock:
            super().__delitem__(key)
            self._snapshot = dict(dict.items(self))

    def __eq__(self, other: object) -> bool:
        snap = self.snapshot()
        if isinstance(other, _LazyTypeEncoders):
            return snap == other.snapshot()
        return snap == other

    def __getitem__(self, key: type) -> "Callable[[Any], Any]":
        return self.snapshot()[key]

    def __iter__(self) -> "Iterator[type]":
        return iter(self.snapshot())

    def __len__(self) -> int:
        return len(self.snapshot())

    def __ne__(self, other: object) -> bool:
        return not self == other

    def __or__(self, other: Any, /) -> Any:
        rhs = other.snapshot() if isinstance(other, _LazyTypeEncoders) else other
        return self.snapshot().__or__(rhs)

    def __ror__(self, other: Any, /) -> Any:
        lhs = other.snapshot() if isinstance(other, _LazyTypeEncoders) else other
        return self.snapshot().__ror__(lhs)

    def __repr__(self) -> str:
        return repr(self.snapshot())

    def __setitem__(self, key: type, value: "Callable[[Any], Any]") -> None:
        self._ensure_loaded()
        with self._load_lock:
            super().__setitem__(key, value)
            self._snapshot = dict(dict.items(self))

    def __ior__(self, other: Any) -> "Self":  # type: ignore[override]
        self._ensure_loaded()
        source = other.snapshot() if isinstance(other, _LazyTypeEncoders) else other
        with self._load_lock:
            super().__ior__(source)
            self._snapshot = dict(dict.items(self))
        return self

    def clear(self) -> None:
        self._ensure_loaded()
        with self._load_lock:
            super().clear()
            self._snapshot = {}

    def copy(self) -> "dict[type, Callable[[Any], Any]]":
        return self.snapshot().copy()

    def get(self, key: type, default: Any = None) -> Any:
        return self.snapshot().get(key, default)

    def items(self) -> "Any":
        return self.snapshot().items()

    def keys(self) -> "Any":
        return self.snapshot().keys()

    def pop(self, key: type, *args: Any) -> Any:
        self._ensure_loaded()
        with self._load_lock:
            value = super().pop(key, *args)
            self._snapshot = dict(dict.items(self))
            return value

    def popitem(self) -> "tuple[type, Callable[[Any], Any]]":
        self._ensure_loaded()
        with self._load_lock:
            item = super().popitem()
            self._snapshot = dict(dict.items(self))
            return item

    def setdefault(self, key: type, default: Any = None) -> Any:
        self._ensure_loaded()
        with self._load_lock:
            existed = super().__contains__(key)
            value = super().setdefault(key, default)
            if not existed:
                self._snapshot = dict(dict.items(self))
            return value

    def update(self, *args: Any, **kwargs: Any) -> None:
        self._ensure_loaded()
        if args and isinstance(args[0], _LazyTypeEncoders):
            args = (args[0].snapshot(), *args[1:])
        with self._load_lock:
            super().update(*args, **kwargs)
            self._snapshot = dict(dict.items(self))

    def values(self) -> "Any":
        return self.snapshot().values()

    def snapshot(self) -> "dict[type, Callable[[Any], Any]]":
        """Return a plain dict snapshot of loaded encoders for lock-free lookups."""
        snap = self._snapshot
        if snap is not None:
            return snap
        self._ensure_loaded()
        with self._load_lock:
            snap = self._snapshot
            if snap is None:
                snap = dict(dict.items(self))
                self._snapshot = snap
            return snap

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
            self._snapshot = dict(dict.items(self))
            self._loaded = True


def _uuid_utils_type() -> "type[Any] | None":
    return cast("type[Any] | None", import_optional_attr("uuid_utils", "UUID"))


_UUID_UTILS_TYPE: "type[Any] | None" = _uuid_utils_type()


def _dump_pydantic_model(value: Any) -> Any:
    return value.model_dump(mode="json")


def _dump_attrs_instance(value: Any) -> Any:
    attrs_asdict = import_optional_attr("attrs", "asdict")
    return attrs_asdict(value, recurse=True)


def _dump_msgspec_struct_fields(value: Any) -> "dict[str, Any]":
    return {
        field_name: field_val
        for field_name in value.__struct_fields__
        if (field_val := value.__getattribute__(field_name)) is not UNSET
    }


def _sanitize_json_builtins(value: Any) -> Any:
    val_type = type(value)
    if val_type is str or val_type is int or val_type is bool or value is None:
        return value
    if val_type is float:
        return value if math.isfinite(value) else None
    if val_type is Decimal:
        encoder = dict.get(DEFAULT_TYPE_ENCODERS, Decimal)
        if encoder is not float:
            return str(value) if encoder is None else from_json(to_json(encoder(value)))
        if not value.is_finite():
            return None
        converted = float(value)
        return converted if math.isfinite(converted) else None
    if val_type is dict:
        changed = False
        sanitized_dict: dict[Any, Any] | None = None
        for key, item in value.items():
            sanitized_item = _sanitize_json_builtins(item)
            if sanitized_item is not item:
                if not changed:
                    changed = True
                    sanitized_dict = dict(value)
                if sanitized_dict is not None:
                    sanitized_dict[key] = sanitized_item
        return sanitized_dict if changed else value
    if val_type is list:
        changed = False
        sanitized_list: list[Any] | None = None
        for idx, item in enumerate(value):
            sanitized_item = _sanitize_json_builtins(item)
            if sanitized_item is not item:
                if not changed:
                    changed = True
                    sanitized_list = list(value)
                if sanitized_list is not None:
                    sanitized_list[idx] = sanitized_item
        return sanitized_list if changed else value
    if val_type is tuple:
        return [_sanitize_json_builtins(item) for item in value]
    if isinstance(value, float):
        converted_float = float(value)
        return converted_float if math.isfinite(converted_float) else None
    return value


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
_DEFAULT_ENC_HOOK: Final[JSONTypeEncoder] = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
