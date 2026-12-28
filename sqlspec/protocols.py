"""Runtime-checkable protocols for type safety and runtime checks.

This module provides protocols that can be used for static type checking
and runtime isinstance() checks.
"""

from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, Self, overload, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable, Iterator, Mapping, Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from pathlib import Path

    from sqlglot import exp
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.config import ExtensionConfigs
    from sqlspec.core import ArrowResult, StatementConfig
    from sqlspec.data_dictionary import (
        ColumnMetadata,
        DDLResult,
        ForeignKeyMetadata,
        IndexMetadata,
        MetadataCapabilityProfile,
        MetadataResult,
        SystemMetadataCapability,
        SystemMetadataRequest,
        SystemMetadataResult,
        TableMetadata,
        VersionInfo,
    )
    from sqlspec.storage._arrow_payload import StorageFormat
    from sqlspec.typing import ArrowRecordBatch, ArrowTable

__all__ = (
    "ArrowTableStatsProtocol",
    "AsyncDataDictionaryProtocol",
    "AsyncDeleteProtocol",
    "AsyncReadBytesProtocol",
    "AsyncReadableProtocol",
    "AsyncWritableBytesSink",
    "AsyncWriteBytesProtocol",
    "CursorMetadataProtocol",
    "DictProtocol",
    "DirectStreamWriteProtocol",
    "HasAddListenerProtocol",
    "HasAsDictProtocol",
    "HasConfigProtocol",
    "HasConnectionConfigProtocol",
    "HasDatabaseUrlAndBindKeyProtocol",
    "HasErrnoProtocol",
    "HasErrorsProtocol",
    "HasExpressionAndParametersProtocol",
    "HasExpressionAndSQLProtocol",
    "HasExpressionProtocol",
    "HasExtensionConfigProtocol",
    "HasFieldNameProtocol",
    "HasFilterAttributesProtocol",
    "HasGetDataProtocol",
    "HasLastRowIdProtocol",
    "HasMigrationConfigProtocol",
    "HasNameProtocol",
    "HasNotifiesProtocol",
    "HasParameterBuilderProtocol",
    "HasRowcountProtocol",
    "HasSQLGlotExpressionProtocol",
    "HasSqlStateProtocol",
    "HasSqliteErrorProtocol",
    "HasStatementConfigFactoryProtocol",
    "HasStatementConfigProtocol",
    "HasStatementTypeProtocol",
    "HasTracerProviderProtocol",
    "HasTypeCodeProtocol",
    "HasTypecodeProtocol",
    "HasTypecodeSizedProtocol",
    "HasValueProtocol",
    "HasWhereProtocol",
    "MappingLikeProtocol",
    "NotificationProtocol",
    "ObjectStoreProtocol",
    "PipelineCapableProtocol",
    "QueryResultProtocol",
    "ReadableProtocol",
    "ReplicaRoutableConfigProtocol",
    "SQLBuilderProtocol",
    "SpanAttributeProtocol",
    "SpannerParamTypesProtocol",
    "StatementProtocol",
    "SupportsArrayProtocol",
    "SupportsArrowResults",
    "SupportsCloseProtocol",
    "SupportsDtypeStrProtocol",
    "SupportsJsonTypeProtocol",
    "SyncDataDictionaryProtocol",
    "WithMethodProtocol",
    "WritableBytesSink",
)


@runtime_checkable
class ReadableProtocol(Protocol):
    """Protocol for objects that have a read method."""

    def read(self, size: "int | None" = None) -> "bytes | str":
        """Read content from the object."""
        ...


@runtime_checkable
class AsyncReadableProtocol(Protocol):
    """Protocol for objects that have an async read method."""

    async def read(self, size: "int | None" = None) -> "bytes | str":
        """Read content from the object."""
        ...


@runtime_checkable
class SupportsArrayProtocol(Protocol):
    """Protocol for NumPy-like arrays."""

    dtype: Any
    shape: tuple[int, ...]
    __array__: Any

    def __len__(self) -> int:
        """Return the length of the array."""
        ...


@runtime_checkable
class CursorMetadataProtocol(Protocol):
    """Protocol for cursor metadata access."""

    @property
    def description(self) -> "Sequence[Any] | None": ...


@runtime_checkable
class NotificationProtocol(Protocol):
    """Protocol for database event notifications."""

    channel: str
    payload: str


@runtime_checkable
class QueryResultProtocol(Protocol):
    """Protocol for query execution results."""

    tag: "str | None"
    status: "str | None"


@runtime_checkable
class HasStatementConfigProtocol(Protocol):
    """Protocol for objects holding statement configuration."""

    statement_config: "StatementConfig"


@runtime_checkable
class PipelineCapableProtocol(Protocol):
    """Protocol for connections supporting pipeline execution."""

    def run_pipeline(self, pipeline: Any, *, continue_on_error: bool = False) -> Any: ...


@runtime_checkable
class HasStatementTypeProtocol(Protocol):
    """Protocol for cursors exposing statement_type metadata."""

    statement_type: "str | None"


@runtime_checkable
class HasTypecodeProtocol(Protocol):
    """Protocol for array-like objects exposing typecode."""

    typecode: Any


@runtime_checkable
class HasTypecodeSizedProtocol(Protocol):
    """Protocol for array-like objects exposing typecode and length."""

    typecode: Any

    def __len__(self) -> int:
        """Return the length of the array-like object."""
        ...


@runtime_checkable
class HasTypeCodeProtocol(Protocol):
    """Protocol for objects exposing type_code metadata."""

    type_code: Any


@runtime_checkable
class HasRowcountProtocol(Protocol):
    """Protocol for cursors exposing rowcount metadata."""

    rowcount: int


@runtime_checkable
class HasLastRowIdProtocol(Protocol):
    """Protocol for cursors exposing lastrowid metadata."""

    lastrowid: int | None


@runtime_checkable
class HasSqlStateProtocol(Protocol):
    """Protocol for exceptions exposing sqlstate."""

    sqlstate: "str | None"


@runtime_checkable
class HasSqliteErrorProtocol(Protocol):
    """Protocol for sqlite errors exposing sqlite error details."""

    sqlite_errorcode: "int | None"
    sqlite_errorname: "str | None"


@runtime_checkable
class HasValueProtocol(Protocol):
    """Protocol for wrapper objects exposing a value attribute."""

    value: Any


@runtime_checkable
class HasErrorsProtocol(Protocol):
    """Protocol for exceptions exposing structured errors."""

    errors: "list[dict[str, Any]] | None"


@runtime_checkable
class HasErrnoProtocol(Protocol):
    """Protocol for objects exposing errno details."""

    errno: int | None


@runtime_checkable
class HasNameProtocol(Protocol):
    """Protocol for objects exposing a __name__ attribute."""

    __name__: str


@runtime_checkable
class HasNotifiesProtocol(Protocol):
    """Protocol for asyncpg-like connections exposing notifications."""

    notifies: Any

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        """Execute a SQL command on the connection."""
        ...


@runtime_checkable
class HasAddListenerProtocol(Protocol):
    """Protocol for asyncpg-like connections exposing add_listener."""

    def add_listener(self, channel: str, callback: Any) -> Any: ...


@runtime_checkable
class SupportsJsonTypeProtocol(Protocol):
    """Protocol for parameter type modules exposing JSON."""

    JSON: Any


@runtime_checkable
class SpannerParamTypesProtocol(SupportsJsonTypeProtocol, Protocol):
    """Protocol for Google Spanner param_types module."""

    BOOL: Any
    INT64: Any
    FLOAT32: Any
    FLOAT64: Any
    NUMERIC: Any
    STRING: Any
    BYTES: Any
    TIMESTAMP: Any
    DATE: Any
    INTERVAL: Any
    Array: "Callable[[Any], Any]"


@runtime_checkable
class SupportsCloseProtocol(Protocol):
    """Protocol for objects exposing close()."""

    def close(self) -> None: ...


@runtime_checkable
class SupportsDtypeStrProtocol(Protocol):
    """Protocol for dtype objects exposing string descriptor."""

    str: str


@runtime_checkable
class ArrowTableStatsProtocol(Protocol):
    """Protocol for Arrow objects exposing row and byte counts."""

    num_rows: int
    nbytes: int


@runtime_checkable
class SpanAttributeProtocol(Protocol):
    """Protocol for span objects supporting attribute mutation."""

    def set_attribute(self, key: str, value: Any) -> None: ...


@runtime_checkable
class HasTracerProviderProtocol(Protocol):
    """Protocol for tracer providers exposing get_tracer."""

    def get_tracer(self, name: str) -> Any: ...


@runtime_checkable
class AsyncReadBytesProtocol(Protocol):
    """Protocol for async read_bytes support."""

    async def read_bytes_async(self, path: "str | Path", **kwargs: Any) -> bytes: ...


@runtime_checkable
class AsyncWriteBytesProtocol(Protocol):
    """Protocol for async write_bytes support."""

    async def write_bytes_async(
        self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any
    ) -> None: ...


@runtime_checkable
class AsyncDeleteProtocol(Protocol):
    """Protocol for async delete support."""

    async def delete_async(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None: ...


@runtime_checkable
class WritableBytesSink(Protocol):
    """Synchronous writable byte sink returned by DirectStreamWriteProtocol."""

    def write(self, data: bytes, /) -> int | None:
        """Write a contiguous byte buffer to the underlying stream.

        Args:
            data: Raw byte payload to write.

        Returns:
            Number of bytes written, or None if the sink does not report byte counts.
        """
        ...


@runtime_checkable
class AsyncWritableBytesSink(Protocol):
    """Asynchronous writable byte sink returned by DirectStreamWriteProtocol."""

    async def write(self, data: bytes, /) -> int | None:
        """Write a contiguous byte buffer to the underlying stream asynchronously.

        Args:
            data: Raw byte payload to write.

        Returns:
            Number of bytes written, or None if the sink does not report byte counts.
        """
        ...


@runtime_checkable
class DirectStreamWriteProtocol(Protocol):
    """Optional capability protocol for backends supporting streaming Arrow writes."""

    def supports_direct_arrow_write(self, file_format: "StorageFormat", *, overwrite: bool = True) -> bool:
        """Return whether the backend can stream the requested Arrow format directly.

        Args:
            file_format: Target storage format (such as parquet, arrow-ipc, or csv).
            overwrite: Whether replacing an existing destination object is permitted.

        Returns:
            True when the backend supports direct streaming for the format and overwrite mode.
        """
        ...

    def open_write_stream_sync(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractContextManager[WritableBytesSink]":
        """Open a synchronous streaming byte-sink session that aborts on unhandled exceptions.

        Args:
            path: Destination object path or URI segment.
            overwrite: Whether replacing an existing destination object is permitted.
            **kwargs: Backend-specific writer configuration options.

        Returns:
            Context manager yielding a synchronous writable byte sink.
        """
        ...

    def open_write_stream_async(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractAsyncContextManager[AsyncWritableBytesSink]":
        """Open an asynchronous streaming byte-sink session that aborts on errors or cancellation.

        Args:
            path: Destination object path or URI segment.
            overwrite: Whether replacing an existing destination object is permitted.
            **kwargs: Backend-specific writer configuration options.

        Returns:
            Async context manager yielding an asynchronous writable byte sink.
        """
        ...


@runtime_checkable
class StatementProtocol(Protocol):
    """Protocol for statement attribute access."""

    @property
    def raw_sql(self) -> "str | None": ...

    @property
    def operation_type(self) -> str: ...


@runtime_checkable
class WithMethodProtocol(Protocol):
    """Protocol for objects with a with_ method (SQLGlot expressions)."""

    def with_(self, *args: Any, **kwargs: Any) -> Any:
        """Add WITH clause to expression."""
        ...


@runtime_checkable
class HasWhereProtocol(Protocol):
    """Protocol for SQL expressions that support WHERE clauses."""

    def where(self, *args: Any, **kwargs: Any) -> Any:
        """Add WHERE clause to expression."""
        ...


@runtime_checkable
class DictProtocol(Protocol):
    """Protocol for objects with a __dict__ attribute."""

    __dict__: dict[str, Any]


@runtime_checkable
class MappingLikeProtocol(Protocol):
    """Protocol for objects that can be converted to dict via dict() constructor.

    This matches database row types like sqlite3.Row, asyncpg.Record, psycopg.Row
    that support dictionary-like access with keys() method.
    """

    def __getitem__(self, key: str) -> Any:
        """Get item by key."""
        ...

    def keys(self) -> "Iterator[str]":
        """Return an iterator over the keys."""
        ...


@runtime_checkable
class HasAsDictProtocol(Protocol):
    """Protocol for objects with _asdict() method.

    Used for row types that don't support dict() constructor directly
    but can be converted via _asdict() method.
    """

    def _asdict(self) -> "dict[str, Any]":
        """Convert to dictionary."""
        ...


@runtime_checkable
class HasConfigProtocol(Protocol):
    """Protocol for wrapper objects exposing a config attribute."""

    config: Any


@runtime_checkable
class HasConnectionConfigProtocol(Protocol):
    """Protocol for configs exposing connection_config mapping."""

    connection_config: "Mapping[str, object]"


@runtime_checkable
class HasDatabaseUrlAndBindKeyProtocol(Protocol):
    """Protocol for configs exposing database_url and bind_key."""

    database_url: str
    bind_key: "str | None"


@runtime_checkable
class HasExtensionConfigProtocol(Protocol):
    """Protocol for configs exposing extension_config mapping."""

    @property
    def extension_config(self) -> "ExtensionConfigs":
        """Return extension configuration mapping."""
        ...


@runtime_checkable
class HasFieldNameProtocol(Protocol):
    """Protocol for objects exposing field_name attribute."""

    field_name: Any


@runtime_checkable
class HasFilterAttributesProtocol(Protocol):
    """Protocol for filter-like objects exposing field attributes."""

    field_name: Any
    operation: Any
    value: Any


@runtime_checkable
class HasGetDataProtocol(Protocol):
    """Protocol for results exposing get_data()."""

    def get_data(self) -> Any: ...


@runtime_checkable
class ObjectStoreProtocol(Protocol):
    """Protocol for object storage operations.

    All synchronous methods use the `*_sync` suffix for consistency with async methods.
    Listing and glob methods return sorted POSIX keys relative to the backend root and
    configured `base_path`. Pass returned keys directly to read, write, and `resolve_uri()`
    calls.
    """

    protocol: str
    backend_type: ClassVar[str]

    def __init__(self, uri: str, **kwargs: Any) -> None:
        return

    @property
    def supports_signing(self) -> bool:
        """Whether this backend supports URL signing.

        Returns:
            True if the backend supports generating signed URLs, False otherwise.
            Only S3, GCS, and Azure backends via obstore support signing.
        """
        return False

    def resolve_uri(self, path: "str | Path") -> str:
        """Resolve a backend-relative path to its unsigned address."""
        return ""

    def read_bytes_sync(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Read bytes from an object synchronously."""
        return b""

    def write_bytes_sync(self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any) -> None:
        """Write bytes to an object synchronously."""
        return

    def read_text_sync(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read text from an object synchronously."""
        return ""

    def write_text_sync(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write text to an object synchronously."""
        return

    def exists_sync(self, path: "str | Path", **kwargs: Any) -> bool:
        """Check if an object exists synchronously."""
        return False

    def delete_sync(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Delete an object synchronously."""
        return

    def delete_many_sync(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Delete multiple objects synchronously."""
        return

    def copy_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Copy an object synchronously."""
        return

    def move_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Move an object synchronously."""
        return

    def list_objects_sync(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> list[str]:
        """List objects with optional prefix synchronously.

        Returns sorted POSIX keys relative to the backend root and `base_path`,
        ready to pass to read, write, and `resolve_uri()` calls.
        """
        return []

    def glob_sync(self, pattern: str, **kwargs: Any) -> list[str]:
        """Find objects matching a glob pattern synchronously.

        Returns sorted POSIX keys relative to the backend root and `base_path`,
        ready to pass to read, write, and `resolve_uri()` calls.
        """
        return []

    def is_object_sync(self, path: "str | Path") -> bool:
        """Check if path points to an object synchronously."""
        return False

    def is_path_sync(self, path: "str | Path") -> bool:
        """Check if path points to a prefix (directory-like) synchronously."""
        return False

    def get_metadata_sync(self, path: "str | Path", **kwargs: Any) -> dict[str, object]:
        """Get object metadata synchronously."""
        return {}

    def read_arrow_sync(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Read an Arrow table from storage synchronously."""
        msg = "Arrow reading not implemented"
        raise NotImplementedError(msg)

    def write_arrow_sync(self, path: "str | Path", table: "ArrowTable", **kwargs: Any) -> None:
        """Write an Arrow table to storage synchronously."""
        msg = "Arrow writing not implemented"
        raise NotImplementedError(msg)

    def stream_arrow_sync(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> "Iterator[ArrowRecordBatch]":
        """Stream Arrow record batches from matching objects synchronously."""
        msg = "Arrow streaming not implemented"
        raise NotImplementedError(msg)

    def stream_read_sync(self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any) -> "Iterator[bytes]":
        """Stream bytes from an object synchronously."""
        msg = "Stream reading not implemented"
        raise NotImplementedError(msg)

    async def read_bytes_async(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Async read bytes from an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def write_bytes_async(
        self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Async write bytes to an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def read_text_async(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Async read text from an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def write_text_async(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Async write text to an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def stream_read_async(
        self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any
    ) -> "AsyncIterator[bytes]":
        """Stream bytes from an object asynchronously."""
        msg = "Async stream reading not implemented"
        raise NotImplementedError(msg)

    async def exists_async(self, path: "str | Path", **kwargs: Any) -> bool:
        """Async check if an object exists."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def delete_async(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Async delete an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def delete_many_async(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Async delete multiple objects."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def list_objects_async(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> list[str]:
        """Async list objects with optional prefix.

        Returns sorted POSIX keys relative to the backend root and `base_path`,
        ready to pass to read, write, and `resolve_uri()` calls.
        """
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def copy_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Async copy an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def move_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Async move an object."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def get_metadata_async(self, path: "str | Path", **kwargs: Any) -> dict[str, object]:
        """Async get object metadata."""
        msg = "Async operations not implemented"
        raise NotImplementedError(msg)

    async def read_arrow_async(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Async read an Arrow table from storage."""
        msg = "Async arrow reading not implemented"
        raise NotImplementedError(msg)

    async def write_arrow_async(self, path: "str | Path", table: "ArrowTable", **kwargs: Any) -> None:
        """Async write an Arrow table to storage."""
        msg = "Async arrow writing not implemented"
        raise NotImplementedError(msg)

    def stream_arrow_async(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> "AsyncIterator[ArrowRecordBatch]":
        """Stream Arrow record batches from matching objects.

        Returns AsyncIterator directly (not a coroutine).
        """
        msg = "Async arrow streaming not implemented"
        raise NotImplementedError(msg)

    @overload
    def sign_sync(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    def sign_sync(self, paths: list[str], expires_in: int = 3600, for_upload: bool = False) -> list[str]: ...
    def sign_sync(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) for object(s).

        Args:
            paths: Single object path or list of paths to sign.
            expires_in: URL expiration time in seconds (default: 3600, max: 604800 = 7 days).
            for_upload: Whether the URL is for upload (PUT) vs download (GET).

        Returns:
            Single signed URL string if paths is a string, or list of signed URLs
            if paths is a list. Preserves input type for convenience.

        Raises:
            NotImplementedError: If the backend does not support URL signing.
        """
        msg = "URL signing not supported by this backend"
        raise NotImplementedError(msg)

    @overload
    async def sign_async(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    async def sign_async(self, paths: list[str], expires_in: int = 3600, for_upload: bool = False) -> list[str]: ...
    async def sign_async(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) asynchronously.

        Args:
            paths: Single object path or list of paths to sign.
            expires_in: URL expiration time in seconds (default: 3600, max: 604800 = 7 days).
            for_upload: Whether the URL is for upload (PUT) vs download (GET).

        Returns:
            Single signed URL string if paths is a string, or list of signed URLs
            if paths is a list. Preserves input type for convenience.

        Raises:
            NotImplementedError: If the backend does not support URL signing.
        """
        msg = "URL signing not supported by this backend"
        raise NotImplementedError(msg)


@runtime_checkable
class HasSQLGlotExpressionProtocol(Protocol):
    """Protocol for objects with a sqlglot_expression property."""

    @property
    def sqlglot_expression(self) -> "exp.Expr | None":
        """Return the SQLGlot expression for this object."""
        ...


@runtime_checkable
class HasParameterBuilderProtocol(Protocol):
    """Protocol for objects that can add parameters and build queries."""

    @property
    def parameters(self) -> dict[str, Any]:
        """Return the current parameters dictionary."""
        ...

    def add_parameter(self, value: Any, name: "str | None" = None) -> tuple[Any, str]:
        """Add a parameter to the builder."""
        ...

    def generate_unique_parameter_name(self, base_name: str) -> str:
        """Generate a unique public parameter name."""
        ...

    def get_expression(self) -> "exp.Expr | None":
        """Return the underlying SQLGlot expression."""
        ...

    def set_expression(self, expression: "exp.Expr") -> None:
        """Replace the underlying SQLGlot expression."""
        ...

    def build(self, dialect: Any = None) -> Any:
        """Build the SQL query and return a BuiltQuery-like object."""
        ...


@runtime_checkable
class HasExpressionProtocol(Protocol):
    """Protocol for objects with an _expression attribute."""

    _expression: "exp.Expr | None"


@runtime_checkable
class SQLBuilderProtocol(Protocol):
    """Protocol for SQL query builders."""

    _parameters: dict[str, Any]
    _parameter_counter: int
    _parameter_name_counters: dict[str, int]
    _with_ctes: Any
    dialect: Any

    @property
    def _expression(self) -> "exp.Expr | None": ...

    @_expression.setter
    def _expression(self, value: "exp.Expr | None") -> None: ...

    @property
    def dialect_name(self) -> "str | None":
        """Return the name of the dialect."""
        ...

    @property
    def parameters(self) -> dict[str, Any]:
        """Public access to query parameters."""
        ...

    def get_expression(self) -> "exp.Expr | None":
        """Return the current SQLGlot expression."""
        ...

    def add_parameter(self, value: Any, name: "str | None" = None) -> tuple[Any, str]:
        """Add a parameter to the builder."""
        ...

    def create_placeholder(self, value: Any, base_name: str) -> "tuple[exp.Placeholder, str]":
        """Create placeholder expression with bound parameter (public)."""
        ...

    def build(self) -> "exp.Expr | Any":
        """Build and return the final expression."""
        ...

    def set_expression(self, expression: "exp.Expr") -> None:
        """Replace the underlying SQLGlot expression."""
        ...

    def generate_unique_parameter_name(self, base_name: str) -> str:
        """Generate a unique parameter name exposed via public API."""
        ...

    def build_static_expression(
        self,
        expression: "exp.Expr | None" = None,
        parameters: dict[str, Any] | None = None,
        *,
        cache_key: str | None = None,
        expression_factory: "Callable[[], exp.Expr] | None" = None,
        copy: bool = True,
        optimize_expression: bool | None = None,
        dialect: "DialectType | None" = None,
    ) -> Any:
        """Compile a pre-built expression with optional caching and parameters."""
        ...

    def _next_parameter_name(self, base_name: str) -> str:
        """Generate a unique parameter name."""
        ...

    def _parameterize_expression(self, expression: "exp.Expr") -> "exp.Expr":
        """Replace literal values in an expression with bound parameters."""
        ...

    def _merge_parameters(self, sql_obj: Any) -> Any:
        """Merge parameters from SQL objects into the builder."""
        ...

    def _build_final_expression(self, *, copy: bool = False) -> "exp.Expr":
        """Return the expression with attached CTEs."""
        ...

    def _spawn_like_self(self) -> "Self":
        """Create a new builder with matching configuration."""
        ...


@runtime_checkable
class SupportsArrowResults(Protocol):
    """Protocol for adapters that support Arrow result format.

    Adapters implementing this protocol can return query results in Apache Arrow
    format via the select_to_arrow() method, enabling zero-copy data transfer and
    efficient integration with data science tools.
    """

    def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: Any | None = None,
        return_format: str = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow Table or RecordBatch.

        Args:
            statement: SQL statement to execute.
            *parameters: Query parameters and filters.
            statement_config: Optional statement configuration override.
            return_format: Output format - "table", "reader", or "batches".
            native_only: If True, raise error when native Arrow path unavailable.
            batch_size: Chunk size for streaming modes.
            arrow_schema: Optional target Arrow schema for type casting.
            **kwargs: Additional keyword arguments.

        Returns:
            ArrowResult containing Arrow data.
        """
        ...


@runtime_checkable
class HasExpressionAndSQLProtocol(Protocol):
    """Protocol for objects with both expression and sql attributes (like SQL class)."""

    expression: Any
    sql: str


@runtime_checkable
class HasExpressionAndParametersProtocol(Protocol):
    """Protocol for objects with both expression and parameters attributes."""

    expression: Any
    parameters: Any


@runtime_checkable
class HasStatementConfigFactoryProtocol(Protocol):
    """Protocol for objects that can create a StatementConfig.

    Used for config objects that have a factory method to create statement configs.
    """

    def _create_statement_config(self) -> "StatementConfig":
        """Create a new StatementConfig instance."""
        ...


@runtime_checkable
class HasMigrationConfigProtocol(Protocol):
    """Protocol for database configurations that support migrations.

    Used to check if a config object has migration_config attribute.
    """

    migration_config: "Mapping[str, Any] | None"


@runtime_checkable
class SyncDataDictionaryProtocol(Protocol):
    """Protocol for sync data dictionary implementations."""

    dialect: "ClassVar[str]"

    def get_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile": ...

    def get_schemas(self, driver: Any) -> "MetadataResult": ...

    def get_objects(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    def get_table_details(self, driver: Any, table: str, schema: "str | None" = None) -> "MetadataResult": ...

    def get_constraints(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    def get_views(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    def get_routines(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    def get_privileges(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    def get_dependencies(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    def get_sequences(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    def get_types(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    def get_ddl(
        self,
        driver: Any,
        object_name: str,
        schema: "str | None" = None,
        *,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult": ...

    def get_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: "str | None" = None,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult": ...

    def get_schema_ddl(
        self,
        driver: Any,
        schema: "str | None" = None,
        *,
        include_domains: "Sequence[str] | None" = None,
        exclude_domains: "Sequence[str] | None" = None,
        exclude_tables: "Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "MetadataResult": ...

    def get_system_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "tuple[SystemMetadataCapability, ...]": ...

    def get_system_metadata(
        self, driver: Any, request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult": ...

    def get_version(self, driver: Any) -> "VersionInfo | None": ...

    def get_feature_flag(self, driver: Any, feature: str) -> bool: ...

    def get_optimal_type(self, driver: Any, type_category: str) -> str: ...

    def get_tables(self, driver: Any, schema: "str | None" = None) -> "list[TableMetadata]": ...

    def get_columns(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]": ...

    def get_indexes(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]": ...

    def get_foreign_keys(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]": ...

    def list_available_features(self) -> "list[str]": ...


@runtime_checkable
class AsyncDataDictionaryProtocol(Protocol):
    """Protocol for async data dictionary implementations."""

    dialect: "ClassVar[str]"

    async def get_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile": ...

    async def get_schemas(self, driver: Any) -> "MetadataResult": ...

    async def get_objects(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_table_details(self, driver: Any, table: str, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_constraints(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    async def get_views(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_routines(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_privileges(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    async def get_dependencies(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult": ...

    async def get_sequences(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_types(self, driver: Any, schema: "str | None" = None) -> "MetadataResult": ...

    async def get_ddl(
        self,
        driver: Any,
        object_name: str,
        schema: "str | None" = None,
        *,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult": ...

    async def get_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: "str | None" = None,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult": ...

    async def get_schema_ddl(
        self,
        driver: Any,
        schema: "str | None" = None,
        *,
        include_domains: "Sequence[str] | None" = None,
        exclude_domains: "Sequence[str] | None" = None,
        exclude_tables: "Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "MetadataResult": ...

    async def get_system_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "tuple[SystemMetadataCapability, ...]": ...

    async def get_system_metadata(
        self, driver: Any, request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult": ...

    async def get_version(self, driver: Any) -> "VersionInfo | None": ...

    async def get_feature_flag(self, driver: Any, feature: str) -> bool: ...

    async def get_optimal_type(self, driver: Any, type_category: str) -> str: ...

    async def get_tables(self, driver: Any, schema: "str | None" = None) -> "list[TableMetadata]": ...

    async def get_columns(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]": ...

    async def get_indexes(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]": ...

    async def get_foreign_keys(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]": ...

    def list_available_features(self) -> "list[str]": ...


@runtime_checkable
class ReplicaRoutableConfigProtocol(Protocol):
    """Structural contract for configuration-level replica read routing."""

    @property
    def is_replica(self) -> bool: ...

    @property
    def has_replicas(self) -> bool: ...

    @property
    def replica_groups(self) -> "Mapping[str, Any]": ...

    def provide_replica_connection(self, *args: Any, replica_group: str | None = None, **kwargs: Any) -> Any: ...

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: "StatementConfig | None" = None,
        tenant: Any = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> Any: ...
