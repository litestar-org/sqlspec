# ruff: noqa: RUF100, PLR0913, A002, DOC201, PLR6301, PLR0917, ARG004, ARG002, ARG001
"""Private implementation for SQLSpec typing and optional dependency shims.

Public consumers should import from :mod:`sqlspec.typing`. This module is kept
private because it centralizes optional dependency fallbacks, compatibility
aliases, and mypyc-excluded type boundaries for package internals.
"""

import enum
import json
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


@runtime_checkable
class DataclassProtocol(Protocol):
    """Protocol for instance checking dataclasses."""

    __dataclass_fields__: "ClassVar[dict[str, Any]]"


T = TypeVar("T")


class BaseModelStub:
    """Placeholder implementation."""

    model_fields: ClassVar[dict[str, Any]] = {}
    __slots__ = ("__dict__", "__pydantic_extra__", "__pydantic_fields_set__", "__pydantic_private__")

    def __init__(self, **data: Any) -> None:
        for key, value in data.items():
            setattr(self, key, value)

    def model_dump(  # noqa: PLR0913
        self,
        /,
        *,
        include: "Any | None" = None,  # noqa: ARG002
        exclude: "Any | None" = None,  # noqa: ARG002
        context: "Any | None" = None,  # noqa: ARG002
        by_alias: bool = False,  # noqa: ARG002
        exclude_unset: bool = False,  # noqa: ARG002
        exclude_defaults: bool = False,  # noqa: ARG002
        exclude_none: bool = False,  # noqa: ARG002
        round_trip: bool = False,  # noqa: ARG002
        warnings: "bool | Literal['none', 'warn', 'error']" = True,  # noqa: ARG002
        serialize_as_any: bool = False,  # noqa: ARG002
    ) -> "dict[str, Any]":
        """Placeholder implementation."""
        return {k: v for k, v in self.__dict__.items() if not k.startswith("_")}

    def model_dump_json(  # noqa: PLR0913
        self,
        /,
        *,
        include: "Any | None" = None,  # noqa: ARG002
        exclude: "Any | None" = None,  # noqa: ARG002
        context: "Any | None" = None,  # noqa: ARG002
        by_alias: bool = False,  # noqa: ARG002
        exclude_unset: bool = False,  # noqa: ARG002
        exclude_defaults: bool = False,  # noqa: ARG002
        exclude_none: bool = False,  # noqa: ARG002
        round_trip: bool = False,  # noqa: ARG002
        warnings: "bool | Literal['none', 'warn', 'error']" = True,  # noqa: ARG002
        serialize_as_any: bool = False,  # noqa: ARG002
    ) -> str:
        """Placeholder implementation."""
        return "{}"


class TypeAdapterStub:
    """Placeholder implementation."""

    __slots__ = ("_type",)

    def __init__(
        self,
        type: Any,  # noqa: A002
        *,
        config: "Any | None" = None,  # noqa: ARG002
        _parent_depth: int = 2,  # noqa: ARG002
        module: "str | None" = None,  # noqa: ARG002
    ) -> None:
        """Initialize."""
        self._type = type

    def validate_python(  # noqa: PLR0913
        self,
        object: Any,
        /,
        *,
        strict: "bool | None" = None,  # noqa: ARG002
        from_attributes: "bool | None" = None,  # noqa: ARG002
        context: "dict[str, Any] | None" = None,  # noqa: ARG002
        experimental_allow_partial: "bool | Literal['off', 'on', 'trailing-strings']" = False,  # noqa: ARG002
    ) -> Any:
        """Validate Python object."""
        return object


@dataclass
class FailFastStub:
    """Placeholder implementation for FailFast."""

    fail_fast: bool = True


class FieldInfoStub:
    """Placeholder implementation for msgspec.structs.FieldInfo."""

    __slots__ = ("default", "default_factory", "encode_name", "name", "type")

    def __init__(
        self, name: str = "", encode_name: str = "", type: Any = Any, default: Any = None, default_factory: Any = None
    ) -> None:
        self.name = name
        self.encode_name = encode_name or name
        self.type = type
        self.default = default
        self.default_factory = default_factory

    @property
    def required(self) -> bool:
        """Return whether the field has no default."""
        return self.default is None and self.default_factory is None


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


def convert_stub(  # noqa: PLR0913
    obj: Any,
    type: Any,  # noqa: A002,ARG001
    *,
    strict: bool = True,  # noqa: ARG001
    from_attributes: bool = False,  # noqa: ARG001
    dec_hook: "Any | None" = None,  # noqa: ARG001
    builtin_types: "Any | None" = None,  # noqa: ARG001
    str_keys: bool = False,  # noqa: ARG001
) -> Any:
    """Placeholder implementation."""
    return obj


def msgspec_fields_stub(type_: Any, /) -> "tuple[FieldInfoStub, ...]":  # noqa: ARG001
    """Placeholder implementation."""
    return ()


class UnsetTypeStub(enum.Enum):
    UNSET = "UNSET"


UNSET_STUB = UnsetTypeStub.UNSET
_NODEFAULT_STUB: Final[object] = object()


def _stdlib_cursor_encode(payload: "dict[str, Any]") -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _stdlib_cursor_decode(raw_bytes: bytes) -> Any:
    return json.loads(raw_bytes.decode("utf-8"))


try:
    from msgspec import NODEFAULT as _REAL_NODEFAULT
    from msgspec import UNSET as _REAL_UNSET
    from msgspec import DecodeError as _RealMsgspecDecodeError
    from msgspec import Struct as _RealStruct
    from msgspec import UnsetType as _RealUnsetType
    from msgspec import ValidationError as _RealMsgspecValidationError
    from msgspec import convert as _real_convert
    from msgspec import to_builtins as _real_to_builtins
    from msgspec.json import Decoder as _RealMsgspecDecoder
    from msgspec.json import Encoder as _RealMsgspecEncoder
    from msgspec.structs import asdict as _real_msgspec_asdict
    from msgspec.structs import fields as _real_msgspec_fields

    MsgspecDecodeError: type[Exception] = _RealMsgspecDecodeError
    MsgspecValidationError: type[Exception] = _RealMsgspecValidationError
    NODEFAULT: Any = _REAL_NODEFAULT
    Struct = _RealStruct
    UnsetType = _RealUnsetType
    UNSET = _REAL_UNSET
    convert = _real_convert
    msgspec_asdict: "Callable[[Any], dict[str, Any]] | None" = _real_msgspec_asdict
    msgspec_cursor_decode: "Callable[[bytes], Any]" = _RealMsgspecDecoder().decode
    msgspec_cursor_encode: "Callable[[dict[str, Any]], bytes]" = _RealMsgspecEncoder(order="deterministic").encode
    msgspec_fields = _real_msgspec_fields
    msgspec_json_decode: "Callable[[str | bytes], Any]" = _RealMsgspecDecoder().decode
    msgspec_to_builtins: "Callable[..., Any] | None" = _real_to_builtins
    try:
        from msgspec.inspect import is_struct as _real_is_struct
        from msgspec.inspect import is_struct_type as _real_is_struct_type

        msgspec_is_struct: "Callable[[object], bool] | None" = _real_is_struct
        msgspec_is_struct_type: "Callable[[object], bool] | None" = _real_is_struct_type
    except ImportError:
        msgspec_is_struct = None
        msgspec_is_struct_type = None
except ImportError:
    MsgspecDecodeError = ValueError
    MsgspecValidationError = ValueError
    NODEFAULT = _NODEFAULT_STUB
    Struct = StructStub  # type: ignore[assignment,misc]
    UnsetType = UnsetTypeStub  # type: ignore[assignment,misc]
    UNSET = UNSET_STUB  # type: ignore[assignment] # pyright: ignore[reportConstantRedefinition]
    convert = convert_stub
    msgspec_asdict = None
    msgspec_cursor_decode = _stdlib_cursor_decode
    msgspec_cursor_encode = _stdlib_cursor_encode
    msgspec_fields = msgspec_fields_stub  # type: ignore[assignment]
    msgspec_is_struct = None
    msgspec_is_struct_type = None
    msgspec_json_decode = json.loads
    msgspec_to_builtins = None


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

    TracerProvider = type(None)
    StatusCode = type(None)
    Status = type(None)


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


ATTRS_INSTALLED = dependency_flag("attrs")
CATTRS_INSTALLED = dependency_flag("cattrs")
CLOUD_SQL_CONNECTOR_INSTALLED = dependency_flag("google.cloud.sql.connector")
FSSPEC_INSTALLED = dependency_flag("fsspec")
IBM_DB_INSTALLED = dependency_flag("ibm_db")
LITESTAR_INSTALLED = dependency_flag("litestar")
MSGSPEC_INSTALLED = dependency_flag("msgspec")
NUMPY_INSTALLED = dependency_flag("numpy")
OBSTORE_INSTALLED = dependency_flag("obstore")
OPENTELEMETRY_INSTALLED = dependency_flag("opentelemetry")
ORJSON_INSTALLED = dependency_flag("orjson")
PANDAS_INSTALLED = dependency_flag("pandas")
PG8000_INSTALLED = dependency_flag("pg8000")
PGVECTOR_INSTALLED = dependency_flag("pgvector")
POLARS_INSTALLED = dependency_flag("polars")
PROMETHEUS_INSTALLED = dependency_flag("prometheus_client")
PYARROW_INSTALLED = dependency_flag("pyarrow")
PYDANTIC_INSTALLED = dependency_flag("pydantic")
PYDRDA_INSTALLED = dependency_flag("drda")
ALLOYDB_CONNECTOR_INSTALLED = dependency_flag("google.cloud.alloydb.connector")
NANOID_INSTALLED = dependency_flag("fastnanoid")
UUID_UTILS_INSTALLED = dependency_flag("uuid_utils")

cattrs_structure_stub.__name__ = "cattrs_structure"
cattrs_structure_stub.__qualname__ = "cattrs_structure"
cattrs_unstructure_stub.__name__ = "cattrs_unstructure"
cattrs_unstructure_stub.__qualname__ = "cattrs_unstructure"
_LAZY_EXPORTS: "dict[str, tuple[str, str | None, Any]]" = {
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
    "trace": ("opentelemetry.trace", None, _TraceModule()),
}


def __getattr__(name: str) -> Any:
    """Resolve optional dependency symbols lazily on first access."""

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


def _attrs_define_identity(cls: Any) -> Any:
    return cls
