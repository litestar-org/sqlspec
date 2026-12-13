# ruff: noqa: RUF100, PLR0913, A002, DOC201, PLR6301, PLR0917, ARG004, ARG003, ARG002, ARG001
"""Private implementation for SQLSpec typing and optional dependency shims.

Public consumers should import from :mod:`sqlspec.typing`. This module is kept
private because it centralizes optional dependency fallbacks, compatibility
aliases, and mypyc-excluded type boundaries for package internals.
"""

import enum
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, cast, runtime_checkable

from typing_extensions import TypeVar, dataclass_transform

from sqlspec.utils.module_loader import (
    dependency_flag,
    import_optional,
    import_optional_attr,
    module_available,
    resolve_optional_attr,
)

if TYPE_CHECKING:
    from attrs import AttrsInstance
    from attrs import asdict as attrs_asdict
    from attrs import define as attrs_define
    from attrs import field as attrs_field
    from attrs import fields as attrs_fields
    from attrs import has as attrs_has
    from cattrs import structure as cattrs_structure
    from cattrs import unstructure as cattrs_unstructure
    from litestar.dto.data_structures import DTOData
    from numpy import ndarray as NumpyArray  # noqa: N812
    from opentelemetry import trace
    from opentelemetry.trace import Span, Status, StatusCode, Tracer
    from pandas import DataFrame as PandasDataFrame
    from polars import DataFrame as PolarsDataFrame
    from prometheus_client import Counter, Gauge, Histogram
    from pyarrow import ArrowException
    from pyarrow import RecordBatch as ArrowRecordBatch
    from pyarrow import RecordBatchReader as ArrowRecordBatchReader
    from pyarrow import Schema as ArrowSchema
    from pyarrow import Table as ArrowTable
    from pydantic import BaseModel, FailFast, TypeAdapter

    from sqlspec.utils.module_loader import OptionalDependencyFlag

    ALLOYDB_CONNECTOR_INSTALLED: OptionalDependencyFlag
    ATTRS_INSTALLED: OptionalDependencyFlag
    CATTRS_INSTALLED: OptionalDependencyFlag
    CLOUD_SQL_CONNECTOR_INSTALLED: OptionalDependencyFlag
    FSSPEC_INSTALLED: OptionalDependencyFlag
    IBM_DB_INSTALLED: OptionalDependencyFlag
    LITESTAR_INSTALLED: OptionalDependencyFlag
    MSGSPEC_INSTALLED: OptionalDependencyFlag
    NANOID_INSTALLED: OptionalDependencyFlag
    NUMPY_INSTALLED: OptionalDependencyFlag
    OBSTORE_INSTALLED: OptionalDependencyFlag
    OPENTELEMETRY_INSTALLED: OptionalDependencyFlag
    ORJSON_INSTALLED: OptionalDependencyFlag
    PANDAS_INSTALLED: OptionalDependencyFlag
    PG8000_INSTALLED: OptionalDependencyFlag
    PGVECTOR_INSTALLED: OptionalDependencyFlag
    POLARS_INSTALLED: OptionalDependencyFlag
    PROMETHEUS_INSTALLED: OptionalDependencyFlag
    PYARROW_INSTALLED: OptionalDependencyFlag
    PYDANTIC_INSTALLED: OptionalDependencyFlag
    PYDRDA_INSTALLED: OptionalDependencyFlag
    UUID_UTILS_INSTALLED: OptionalDependencyFlag
    msgspec_asdict: Callable[[Any], dict[str, Any]] | None
    msgspec_cursor_decode: Callable[[bytes], Any]
    msgspec_cursor_encode: Callable[[dict[str, Any]], bytes]
    msgspec_is_struct: Callable[[object], bool] | None
    msgspec_is_struct_type: Callable[[object], bool] | None
    msgspec_json_decode: Callable[[str | bytes], Any]
    msgspec_to_builtins: Callable[..., Any] | None

__all__ = (
    "ALLOYDB_CONNECTOR_INSTALLED",
    "ATTRS_INSTALLED",
    "CATTRS_INSTALLED",
    "CLOUD_SQL_CONNECTOR_INSTALLED",
    "FSSPEC_INSTALLED",
    "IBM_DB_INSTALLED",
    "LITESTAR_INSTALLED",
    "MSGSPEC_INSTALLED",
    "NANOID_INSTALLED",
    "NODEFAULT",
    "NUMPY_INSTALLED",
    "OBSTORE_INSTALLED",
    "OPENTELEMETRY_INSTALLED",
    "ORJSON_INSTALLED",
    "PANDAS_INSTALLED",
    "PG8000_INSTALLED",
    "PGVECTOR_INSTALLED",
    "POLARS_INSTALLED",
    "PROMETHEUS_INSTALLED",
    "PYARROW_INSTALLED",
    "PYDANTIC_INSTALLED",
    "PYDRDA_INSTALLED",
    "UNSET",
    "UNSET_STUB",
    "UUID_UTILS_INSTALLED",
    "ArrowException",
    "ArrowRecordBatch",
    "ArrowRecordBatchReader",
    "ArrowRecordBatchReaderProtocol",
    "ArrowRecordBatchResult",
    "ArrowSchema",
    "ArrowSchemaProtocol",
    "ArrowTable",
    "ArrowTableResult",
    "AttrsInstance",
    "AttrsInstanceStub",
    "BaseModel",
    "BaseModelStub",
    "Counter",
    "DTOData",
    "DTODataStub",
    "DataclassProtocol",
    "Empty",
    "EmptyEnum",
    "EmptyType",
    "FailFast",
    "FailFastStub",
    "FieldInfoStub",
    "Gauge",
    "Histogram",
    "MsgspecDecodeError",
    "MsgspecValidationError",
    "NumpyArray",
    "NumpyArrayStub",
    "PandasDataFrame",
    "PandasDataFrameProtocol",
    "PolarsDataFrame",
    "PolarsDataFrameProtocol",
    "Span",
    "Status",
    "StatusCode",
    "Struct",
    "StructStub",
    "T",
    "Tracer",
    "TypeAdapter",
    "TypeAdapterStub",
    "UnsetType",
    "UnsetTypeStub",
    "attrs_asdict",
    "attrs_asdict_stub",
    "attrs_define",
    "attrs_define_stub",
    "attrs_field",
    "attrs_field_stub",
    "attrs_fields",
    "attrs_fields_stub",
    "attrs_has",
    "attrs_has_stub",
    "cattrs_structure",
    "cattrs_unstructure",
    "convert",
    "convert_stub",
    "import_optional",
    "import_optional_attr",
    "module_available",
    "msgspec_asdict",
    "msgspec_cursor_decode",
    "msgspec_cursor_encode",
    "msgspec_fields",
    "msgspec_fields_stub",
    "msgspec_is_struct",
    "msgspec_is_struct_type",
    "msgspec_json_decode",
    "msgspec_to_builtins",
    "trace",
)


T = TypeVar("T")
_NODEFAULT_STUB: Final[object] = object()
_LAZY_DEPENDENCY_FLAGS: Final[dict[str, str]] = {
    "ALLOYDB_CONNECTOR_INSTALLED": "google.cloud.alloydb.connector",
    "ATTRS_INSTALLED": "attrs",
    "CATTRS_INSTALLED": "cattrs",
    "CLOUD_SQL_CONNECTOR_INSTALLED": "google.cloud.sql.connector",
    "FSSPEC_INSTALLED": "fsspec",
    "IBM_DB_INSTALLED": "ibm_db",
    "LITESTAR_INSTALLED": "litestar",
    "MSGSPEC_INSTALLED": "msgspec",
    "NANOID_INSTALLED": "fastnanoid",
    "NUMPY_INSTALLED": "numpy",
    "OBSTORE_INSTALLED": "obstore",
    "OPENTELEMETRY_INSTALLED": "opentelemetry",
    "ORJSON_INSTALLED": "orjson",
    "PANDAS_INSTALLED": "pandas",
    "PG8000_INSTALLED": "pg8000",
    "PGVECTOR_INSTALLED": "pgvector",
    "POLARS_INSTALLED": "polars",
    "PROMETHEUS_INSTALLED": "prometheus_client",
    "PYARROW_INSTALLED": "pyarrow",
    "PYDANTIC_INSTALLED": "pydantic",
    "PYDRDA_INSTALLED": "drda",
    "UUID_UTILS_INSTALLED": "uuid_utils",
}


@runtime_checkable
class DataclassProtocol(Protocol):
    """Protocol for instance checking dataclasses."""

    __dataclass_fields__: "ClassVar[dict[str, Any]]"


class BaseModelStub:
    """Placeholder implementation for pydantic.BaseModel."""

    model_fields: ClassVar[dict[str, Any]] = {}
    model_config: ClassVar[dict[str, Any]] = {}
    __pydantic_fields__: ClassVar[dict[str, Any]] = {}
    __pydantic_complete__: ClassVar[bool] = True
    __pydantic_validator__: ClassVar[Any] = None
    __pydantic_serializer__: ClassVar[Any] = None
    __pydantic_decorators__: ClassVar[Any] = None
    __slots__ = ("__dict__", "__pydantic_extra__", "__pydantic_fields_set__", "__pydantic_private__")

    def __init__(self, **data: Any) -> None:
        self.__pydantic_extra__: dict[str, Any] | None = None
        self.__pydantic_fields_set__: set[str] = set(data.keys())
        self.__pydantic_private__: dict[str, Any] | None = None
        for key, value in data.items():
            setattr(self, key, value)

    @classmethod
    def model_validate(
        cls,
        obj: Any,
        *,
        strict: "bool | None" = None,
        extra: "Literal['allow', 'ignore', 'forbid'] | None" = None,
        from_attributes: "bool | None" = None,
        context: "Any | None" = None,
        by_alias: "bool | None" = None,
        by_name: "bool | None" = None,
    ) -> Self:
        """Validate and instantiate a model from a Python object."""
        if isinstance(obj, cls):
            return obj
        if isinstance(obj, Mapping):
            return cls(**obj)
        if from_attributes and hasattr(obj, "__dict__"):
            return cls(**{k: v for k, v in vars(obj).items() if not k.startswith("_")})
        return cls()

    @classmethod
    def model_validate_json(
        cls,
        json_data: "str | bytes | bytearray",
        *,
        strict: "bool | None" = None,
        extra: "Literal['allow', 'ignore', 'forbid'] | None" = None,
        context: "Any | None" = None,
        by_alias: "bool | None" = None,
        by_name: "bool | None" = None,
    ) -> Self:
        """Validate and instantiate a model from a JSON payload."""
        import json

        data = json.loads(json_data)
        if isinstance(data, Mapping):
            return cls(**data)
        return cls()

    @classmethod
    def model_construct(cls, _fields_set: "set[str] | None" = None, **values: Any) -> Self:
        """Construct a model instance without running validation."""
        instance = cls(**values)
        if _fields_set is not None:
            instance.__pydantic_fields_set__ = set(_fields_set)
        return instance

    @classmethod
    def model_rebuild(
        cls,
        *,
        force: bool = False,
        raise_errors: bool = True,
        _parent_namespace_depth: int = 2,
        _types_namespace: "Mapping[str, Any] | None" = None,
    ) -> "bool | None":
        """Rebuild the model schema when incomplete or forced."""
        if not force and cls.__pydantic_complete__:
            return None
        return True

    def model_post_init(self, context: Any, /) -> None:
        """Placeholder post-initialization hook."""

    def model_dump(
        self,
        /,
        *,
        mode: str = "python",
        include: "Any | None" = None,
        exclude: "Any | None" = None,
        context: "Any | None" = None,
        by_alias: "bool | None" = None,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_computed_fields: bool = False,
        round_trip: bool = False,
        warnings: "bool | Literal['none', 'warn', 'error']" = True,
        fallback: "Callable[[Any], Any] | None" = None,
        serialize_as_any: bool = False,
    ) -> "dict[str, Any]":
        """Placeholder implementation."""
        return {k: v for k, v in self.__dict__.items() if not k.startswith("_")}

    def model_dump_json(
        self,
        /,
        *,
        indent: "int | None" = None,
        ensure_ascii: bool = False,
        include: "Any | None" = None,
        exclude: "Any | None" = None,
        context: "Any | None" = None,
        by_alias: "bool | None" = None,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_computed_fields: bool = False,
        round_trip: bool = False,
        warnings: "bool | Literal['none', 'warn', 'error']" = True,
        fallback: "Callable[[Any], Any] | None" = None,
        serialize_as_any: bool = False,
    ) -> str:
        """Placeholder implementation."""
        import json

        return json.dumps(self.model_dump(), indent=indent, ensure_ascii=ensure_ascii, default=fallback)


class TypeAdapterStub:
    """Placeholder implementation for pydantic.TypeAdapter."""

    __slots__ = ("_type", "core_schema", "serializer", "validator")

    def __init__(
        self, type: Any, *, config: "Any | None" = None, _parent_depth: int = 2, module: "str | None" = None
    ) -> None:
        """Initialize."""
        self._type = type
        self.core_schema: Any = None
        self.serializer: Any = None
        self.validator: Any = None

    def validate_python(
        self,
        object: Any,
        /,
        *,
        strict: "bool | None" = None,
        extra: "Literal['allow', 'ignore', 'forbid'] | None" = None,
        from_attributes: "bool | None" = None,
        context: "dict[str, Any] | None" = None,
        experimental_allow_partial: "bool | Literal['off', 'on', 'trailing-strings']" = False,
        by_alias: "bool | None" = None,
        by_name: "bool | None" = None,
    ) -> Any:
        """Validate Python object."""
        return object

    def validate_json(
        self,
        data: "str | bytes | bytearray",
        /,
        *,
        strict: "bool | None" = None,
        extra: "Literal['allow', 'ignore', 'forbid'] | None" = None,
        context: "dict[str, Any] | None" = None,
        experimental_allow_partial: "bool | Literal['off', 'on', 'trailing-strings']" = False,
        by_alias: "bool | None" = None,
        by_name: "bool | None" = None,
    ) -> Any:
        """Validate JSON data."""
        import json

        return json.loads(data)

    def dump_python(
        self,
        instance: Any,
        /,
        *,
        mode: "Literal['json', 'python']" = "python",
        include: "Any | None" = None,
        exclude: "Any | None" = None,
        by_alias: "bool | None" = None,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_computed_fields: bool = False,
        round_trip: bool = False,
        warnings: "bool | Literal['none', 'warn', 'error']" = True,
        fallback: "Callable[[Any], Any] | None" = None,
        serialize_as_any: bool = False,
        context: "dict[str, Any] | None" = None,
    ) -> Any:
        """Dump Python object."""
        return instance

    def dump_json(
        self,
        instance: Any,
        /,
        *,
        indent: "int | None" = None,
        ensure_ascii: bool = False,
        include: "Any | None" = None,
        exclude: "Any | None" = None,
        by_alias: "bool | None" = None,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_computed_fields: bool = False,
        round_trip: bool = False,
        warnings: "bool | Literal['none', 'warn', 'error']" = True,
        fallback: "Callable[[Any], Any] | None" = None,
        serialize_as_any: bool = False,
        context: "dict[str, Any] | None" = None,
    ) -> bytes:
        """Dump object to JSON bytes."""
        import json

        return json.dumps(instance, indent=indent, ensure_ascii=ensure_ascii, default=fallback).encode("utf-8")


@dataclass
class FailFastStub:
    """Placeholder implementation for FailFast."""

    fail_fast: bool = True


class FieldInfoStub:
    """Placeholder implementation for msgspec.structs.FieldInfo."""

    __slots__ = ("default", "default_factory", "encode_name", "name", "type")

    def __init__(
        self,
        name: str = "",
        encode_name: str = "",
        type: Any = Any,
        default: Any = _NODEFAULT_STUB,
        default_factory: Any = _NODEFAULT_STUB,
    ) -> None:
        self.name = name
        self.encode_name = encode_name or name
        self.type = type
        self.default = default
        self.default_factory = default_factory

    @property
    def required(self) -> bool:
        """Return whether the field has no default."""
        return self.default is _NODEFAULT_STUB and self.default_factory is _NODEFAULT_STUB


@dataclass_transform()
class StructStub:
    """Placeholder implementation."""

    __struct_fields__: ClassVar[tuple[str, ...]] = ()
    __struct_encode_fields__: ClassVar[tuple[str, ...]] = ()
    __struct_defaults__: ClassVar[tuple[Any, ...]] = ()
    __slots__ = ()

    def __init__(self, **kwargs: Any) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)


def convert_stub(
    obj: Any,
    type: Any,
    *,
    strict: bool = True,
    from_attributes: bool = False,
    dec_hook: "Any | None" = None,
    builtin_types: "Any | None" = None,
    str_keys: bool = False,
) -> Any:
    """Placeholder implementation."""
    return obj


def msgspec_fields_stub(type_: Any, /) -> "tuple[FieldInfoStub, ...]":
    """Placeholder implementation."""
    return ()


class UnsetTypeStub(enum.Enum):
    UNSET = "UNSET"


UNSET_STUB = UnsetTypeStub.UNSET


try:
    from msgspec import NODEFAULT as _REAL_NODEFAULT
    from msgspec import UNSET as _REAL_UNSET
    from msgspec import DecodeError as _RealMsgspecDecodeError
    from msgspec import Struct as _RealStruct
    from msgspec import UnsetType as _RealUnsetType
    from msgspec import ValidationError as _RealMsgspecValidationError
    from msgspec import convert as _real_convert
    from msgspec.structs import fields as _real_msgspec_fields

    MsgspecDecodeError: type[Exception] = _RealMsgspecDecodeError
    MsgspecValidationError: type[Exception] = _RealMsgspecValidationError
    NODEFAULT: Any = _REAL_NODEFAULT
    Struct = _RealStruct
    UnsetType = _RealUnsetType
    UNSET = _REAL_UNSET
    convert = _real_convert
    msgspec_fields = _real_msgspec_fields
except ImportError:
    MsgspecDecodeError = ValueError
    MsgspecValidationError = ValueError
    NODEFAULT = _NODEFAULT_STUB
    Struct = StructStub  # type: ignore[assignment,misc]
    UnsetType = UnsetTypeStub  # type: ignore[assignment,misc]
    UNSET = UNSET_STUB  # type: ignore[assignment] # pyright: ignore[reportConstantRedefinition]
    convert = convert_stub
    msgspec_fields = msgspec_fields_stub  # type: ignore[assignment]


@runtime_checkable
class DTODataStub(Protocol[T]):
    """Placeholder implementation."""

    __slots__ = ("_backend", "_data_as_builtins")

    def __init__(self, backend: Any, data_as_builtins: Any) -> None:
        """Initialize."""

    def create_instance(self, **kwargs: Any) -> T:
        return cast("T", kwargs)

    def update_instance(self, instance: T, **kwargs: Any) -> T:
        """Update instance."""
        return cast("T", kwargs)

    def as_builtins(self) -> Any:
        """Convert to builtins."""
        return {}


@dataclass_transform()
class AttrsInstanceStub:
    """Placeholder Implementation for attrs classes"""

    __attrs_attrs__: ClassVar[tuple[Any, ...]] = ()
    __slots__ = ()

    def __init__(self, **kwargs: Any) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}()"


def attrs_asdict_stub(*args: Any, **kwargs: Any) -> "dict[str, Any]":  # noqa: ARG001
    """Placeholder implementation"""
    return {}


def attrs_define_stub(*args: Any, **kwargs: Any) -> Any:  # noqa: ARG001
    """Placeholder implementation"""
    return _attrs_define_identity


def attrs_field_stub(*args: Any, **kwargs: Any) -> Any:  # noqa: ARG001
    """Placeholder implementation"""
    return None


def attrs_fields_stub(*args: Any, **kwargs: Any) -> "tuple[Any, ...]":  # noqa: ARG001
    """Placeholder implementation"""
    return ()


def attrs_has_stub(*args: Any, **kwargs: Any) -> bool:  # noqa: ARG001
    """Placeholder implementation"""
    return False


def cattrs_unstructure_stub(*args: Any, **kwargs: Any) -> Any:  # noqa: ARG001
    """Placeholder implementation"""
    return {}


def cattrs_structure_stub(*args: Any, **kwargs: Any) -> Any:  # noqa: ARG001
    """Placeholder implementation"""
    return {}


class EmptyEnum(Enum):
    """A sentinel enum used as placeholder."""

    EMPTY = 0


EmptyType = Literal[EmptyEnum.EMPTY] | UnsetType
Empty: Final = EmptyEnum.EMPTY


@runtime_checkable
class ArrowTableResult(Protocol):
    """This is a typed shim for pyarrow.Table."""

    @property
    def num_rows(self) -> int:
        return 0

    @property
    def num_columns(self) -> int:
        return 0

    def to_batches(self, batch_size: int) -> Any:
        return None

    def to_pydict(self) -> dict[str, Any]:
        return {}

    def to_string(self) -> str:
        return ""

    def from_arrays(
        self,
        arrays: list[Any],
        names: "list[str] | None" = None,
        schema: "Any | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
    ) -> Any:
        return None

    def from_pydict(
        self, mapping: dict[str, Any], schema: "Any | None" = None, metadata: "Mapping[str, Any] | None" = None
    ) -> Any:
        return None

    def from_batches(self, batches: Iterable[Any], schema: Any | None = None) -> Any:
        return None


@runtime_checkable
class ArrowRecordBatchResult(Protocol):
    """This is a typed shim for pyarrow.RecordBatch."""

    def num_rows(self) -> int:
        return 0

    def num_columns(self) -> int:
        return 0

    def to_pydict(self) -> dict[str, Any]:
        return {}

    def to_pandas(self) -> Any:
        return None

    def schema(self) -> Any:
        return None

    def column(self, i: int) -> Any:
        return None

    def slice(self, offset: int = 0, length: "int | None" = None) -> Any:
        return None


@runtime_checkable
class ArrowSchemaProtocol(Protocol):
    """Typed shim for pyarrow.Schema."""

    def __len__(self) -> int:
        """Get number of fields."""
        return 0

    @property
    def names(self) -> "list[str]":
        """Get list of field names."""
        ...

    def field(self, i: int) -> Any:
        """Get field by index."""
        ...


@runtime_checkable
class ArrowRecordBatchReaderProtocol(Protocol):
    """Typed shim for pyarrow.RecordBatchReader."""

    def __iter__(self) -> "Iterable[Any]":
        """Iterate over batches."""
        ...

    def read_all(self) -> Any:
        """Read all batches into a table."""
        ...

    def read_next_batch(self) -> Any:
        """Read next batch."""
        ...


class ArrowExceptionStubError(Exception):
    """Placeholder for ``pyarrow.ArrowException`` that no runtime error is an instance of."""


@runtime_checkable
class PandasDataFrameProtocol(Protocol):
    """Typed shim for pandas.DataFrame."""

    def __len__(self) -> int:
        """Get number of rows."""
        ...

    def __getitem__(self, key: Any) -> Any:
        """Get column or row."""
        ...


@runtime_checkable
class PolarsDataFrameProtocol(Protocol):
    """Typed shim for polars.DataFrame."""

    def __len__(self) -> int:
        """Get number of rows."""
        ...

    def __getitem__(self, key: Any) -> Any:
        """Get column or row."""
        ...


@runtime_checkable
class NumpyArrayStub(Protocol):
    """Protocol stub for numpy.ndarray when numpy is not installed.

    Provides minimal interface for type checking and serialization support.
    """

    def tolist(self) -> "list[Any]":
        """Convert array to Python list."""
        ...


def __getattr__(name: str) -> Any:
    """Resolve optional dependency flags, codecs, and symbols lazily on first access."""
    if name in _LAZY_DEPENDENCY_FLAGS:
        flag = dependency_flag(_LAZY_DEPENDENCY_FLAGS[name])
        globals()[name] = flag
        return flag

    if name in {"msgspec_json_decode", "msgspec_cursor_decode"}:
        try:
            from msgspec.json import Decoder

            decode_fn: Any = Decoder().decode
            globals()["msgspec_json_decode"] = decode_fn
            globals()["msgspec_cursor_decode"] = decode_fn
        except ImportError:
            import json

            globals()["msgspec_json_decode"] = json.loads
            globals()["msgspec_cursor_decode"] = _stdlib_cursor_decode
        return globals()[name]

    if name == "msgspec_cursor_encode":
        try:
            from msgspec.json import Encoder

            encode_fn: Any = Encoder(order="deterministic").encode
        except ImportError:
            encode_fn = _stdlib_cursor_encode
        globals()["msgspec_cursor_encode"] = encode_fn
        return encode_fn

    try:
        module_name, attr_name, fallback = _LAZY_EXPORTS[name]
    except KeyError:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg) from None

    resolved = resolve_optional_attr(module_name, attr_name, fallback)
    globals()[name] = resolved
    return resolved


def __dir__() -> "list[str]":
    """Expose the public surface for autocomplete and ``dir()``."""
    return sorted(set(globals()) | set(__all__))


class _SpanShim:
    __slots__ = ()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None

    def set_attribute(self, key: str, value: Any) -> None:
        return None

    def record_exception(
        self,
        exception: "Exception",
        attributes: "Mapping[str, Any] | None" = None,
        timestamp: "int | None" = None,
        escaped: bool = False,
    ) -> None:
        return None

    def set_status(self, status: Any, description: "str | None" = None) -> None:
        return None

    def end(self, end_time: "int | None" = None) -> None:
        return None


_SpanShim.__name__ = "Span"
_SpanShim.__qualname__ = "Span"


class _TracerShim:
    __slots__ = ()

    def start_span(
        self,
        name: str,
        context: Any = None,
        kind: Any = None,
        attributes: Any = None,
        links: Any = None,
        start_time: Any = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
    ) -> "_SpanShim":
        return _SpanShim()


_TracerShim.__name__ = "Tracer"
_TracerShim.__qualname__ = "Tracer"


class _TraceModule:
    __slots__ = ()
    TracerProvider = type(None)
    StatusCode = type(None)
    Status = type(None)

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: "str | None" = None,
        schema_url: "str | None" = None,
        tracer_provider: Any = None,
    ) -> "_TracerShim":
        return _TracerShim()  # pragma: no cover

    def get_tracer_provider(self) -> Any:  # pragma: no cover
        return None


class _Metric:
    __slots__ = ()

    def __init__(
        self,
        name: str,
        documentation: str,
        labelnames: tuple[str, ...] = (),
        namespace: str = "",
        subsystem: str = "",
        unit: str = "",
        registry: Any = None,
        exemplar_fn: Any = None,
        buckets: Any = None,
        **_: Any,
    ) -> None:
        return None

    def labels(self, *labelvalues: str, **labelkwargs: str) -> "_MetricInstance":
        return _MetricInstance()


class _MetricInstance:
    __slots__ = ()

    def inc(self, amount: float = 1) -> None:
        return None

    def dec(self, amount: float = 1) -> None:
        return None

    def set(self, value: float) -> None:
        return None

    def observe(self, amount: float) -> None:
        return None


class _CounterShim(_Metric):
    __slots__ = ()


_CounterShim.__name__ = "Counter"
_CounterShim.__qualname__ = "Counter"


class _GaugeShim(_Metric):
    __slots__ = ()


_GaugeShim.__name__ = "Gauge"
_GaugeShim.__qualname__ = "Gauge"


class _HistogramShim(_Metric):
    __slots__ = ()


_HistogramShim.__name__ = "Histogram"
_HistogramShim.__qualname__ = "Histogram"


def _stdlib_cursor_encode(payload: "dict[str, Any]") -> bytes:
    """Encode cursor payload deterministically using stdlib JSON with raw UTF-8 output."""
    import json

    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode(
        "utf-8"
    )


def _stdlib_cursor_decode(raw_bytes: bytes) -> Any:
    """Decode UTF-8 JSON cursor bytes using stdlib JSON."""
    import json

    return json.loads(raw_bytes.decode("utf-8"))


def _attrs_define_identity(cls: Any) -> Any:
    return cls


cattrs_structure_stub.__name__ = "cattrs_structure"
cattrs_structure_stub.__qualname__ = "cattrs_structure"
cattrs_unstructure_stub.__name__ = "cattrs_unstructure"
cattrs_unstructure_stub.__qualname__ = "cattrs_unstructure"

_LAZY_EXPORTS: "Final[dict[str, tuple[str, str | None, Any]]]" = {
    "ArrowException": ("pyarrow", "ArrowException", ArrowExceptionStubError),
    "ArrowRecordBatch": ("pyarrow", "RecordBatch", ArrowRecordBatchResult),
    "ArrowRecordBatchReader": ("pyarrow", "RecordBatchReader", ArrowRecordBatchReaderProtocol),
    "ArrowSchema": ("pyarrow", "Schema", ArrowSchemaProtocol),
    "ArrowTable": ("pyarrow", "Table", ArrowTableResult),
    "AttrsInstance": ("attrs", "AttrsInstance", AttrsInstanceStub),
    "BaseModel": ("pydantic", "BaseModel", BaseModelStub),
    "Counter": ("prometheus_client", "Counter", _CounterShim),
    "DTOData": ("litestar.dto.data_structures", "DTOData", DTODataStub),
    "FailFast": ("pydantic", "FailFast", FailFastStub),
    "Gauge": ("prometheus_client", "Gauge", _GaugeShim),
    "Histogram": ("prometheus_client", "Histogram", _HistogramShim),
    "NumpyArray": ("numpy", "ndarray", NumpyArrayStub),
    "PandasDataFrame": ("pandas", "DataFrame", PandasDataFrameProtocol),
    "PolarsDataFrame": ("polars", "DataFrame", PolarsDataFrameProtocol),
    "Span": ("opentelemetry.trace", "Span", _SpanShim),
    "Status": ("opentelemetry.trace", "Status", type(None)),
    "StatusCode": ("opentelemetry.trace", "StatusCode", type(None)),
    "Tracer": ("opentelemetry.trace", "Tracer", _TracerShim),
    "TypeAdapter": ("pydantic", "TypeAdapter", TypeAdapterStub),
    "attrs_asdict": ("attrs", "asdict", attrs_asdict_stub),
    "attrs_define": ("attrs", "define", attrs_define_stub),
    "attrs_field": ("attrs", "field", attrs_field_stub),
    "attrs_fields": ("attrs", "fields", attrs_fields_stub),
    "attrs_has": ("attrs", "has", attrs_has_stub),
    "cattrs_structure": ("cattrs", "structure", cattrs_structure_stub),
    "cattrs_unstructure": ("cattrs", "unstructure", cattrs_unstructure_stub),
    "msgspec_asdict": ("msgspec.structs", "asdict", None),
    "msgspec_is_struct": ("msgspec.inspect", "is_struct", None),
    "msgspec_is_struct_type": ("msgspec.inspect", "is_struct_type", None),
    "msgspec_to_builtins": ("msgspec", "to_builtins", None),
    "trace": ("opentelemetry.trace", None, _TraceModule()),
}
