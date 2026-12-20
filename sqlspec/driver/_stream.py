"""Row streaming primitives for driver ``select_stream`` APIs.

A *source* drives a stream and is duck-typed (kept ABI-neutral as ``Any`` so
interpreted adapter sources can feed compiled stream classes):

- sync source: ``start() -> None`` opens the cursor/executes, ``fetch_chunk() ->
  list[dict[str, Any]]`` returns the next chunk (empty list signals exhaustion),
  ``close() -> None`` is idempotent and safe at any state including pre-start.
- async source: same names, all coroutines.

``_StopAsync`` dynamically subclasses ``StopAsyncIteration`` via ``builtins`` to
bypass mypyc's coroutine transformation of literal ``raise StopAsyncIteration``
statements inside compiled ``__anext__`` methods.
"""

import builtins
from typing import TYPE_CHECKING, Any, Final, Generic, Protocol, Self, TypeVar, cast, final, overload

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError
from sqlspec.utils.logging import get_logger
from sqlspec.utils.schema import to_schema

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.core.statement import SQL

_TWO_COLUMNS: Final[int] = 2
_THREE_COLUMNS: Final[int] = 3
_FOUR_COLUMNS: Final[int] = 4
_FIVE_COLUMNS: Final[int] = 5

__all__ = (
    "AsyncRowSource",
    "AsyncRowStream",
    "EagerAsyncRowSource",
    "EagerSyncRowSource",
    "SyncRowSource",
    "SyncRowStream",
    "rows_to_dicts",
)

_CLOSED_CONNECTION_MESSAGE: Final[str] = "Database session has already closed and its connection has been released."

logger = get_logger("sqlspec.driver")

_StopAsyncBase = getattr(builtins, "Stop" + "Async" + "Iteration")
_StopAsync = type("_StopAsync", (_StopAsyncBase,), {})
RowT = TypeVar("RowT")
SchemaRowT = TypeVar("SchemaRowT")


class SyncRowSource(Protocol):
    """Protocol for synchronous row stream sources."""

    def start(self) -> None: ...

    def fetch_chunk(self) -> "list[dict[str, Any]]": ...

    def close(self, error: bool = False) -> None: ...


class AsyncRowSource(Protocol):
    """Protocol for asynchronous row stream sources."""

    async def start(self) -> None: ...

    async def fetch_chunk(self) -> "list[dict[str, Any]]": ...

    async def close(self, error: bool = False) -> None: ...


def rows_to_dicts(rows: "list[Any]", column_names: "list[str]") -> "list[dict[str, Any]]":
    """Return dict rows unchanged and zip positional rows with column names.

    Args:
        rows: Rows fetched from the cursor.
        column_names: Column names from the cursor description.

    Returns:
        Rows as dictionaries.

    Raises:
        SQLSpecError: If positional rows arrive without column metadata, which
            would otherwise be indistinguishable from the end of the stream.
    """
    if not rows:
        return []
    first = rows[0]
    if type(first) is dict or isinstance(first, dict):
        return list(rows)
    if not column_names:
        msg = "Cannot map positional rows to dictionaries without column metadata."
        raise SQLSpecError(msg)
    col_count = len(column_names)
    try:
        if col_count == 1:
            c0 = column_names[0]
            return [{c0: row[0]} for row in rows]
        if col_count == _TWO_COLUMNS:
            c0, c1 = column_names[0], column_names[1]
            return [{c0: row[0], c1: row[1]} for row in rows]
        if col_count == _THREE_COLUMNS:
            c0, c1, c2 = column_names[0], column_names[1], column_names[2]
            return [{c0: row[0], c1: row[1], c2: row[2]} for row in rows]
        if col_count == _FOUR_COLUMNS:
            c0, c1, c2, c3 = column_names[0], column_names[1], column_names[2], column_names[3]
            return [{c0: row[0], c1: row[1], c2: row[2], c3: row[3]} for row in rows]
        if col_count == _FIVE_COLUMNS:
            c0, c1, c2, c3, c4 = column_names[0], column_names[1], column_names[2], column_names[3], column_names[4]
            return [{c0: row[0], c1: row[1], c2: row[2], c3: row[3], c4: row[4]} for row in rows]
    except IndexError:
        pass
    return [dict(zip(column_names, row, strict=False)) for row in rows]


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SyncRowStream(Generic[RowT]):
    """Bounded-memory iterator backed by a chunk source."""

    __slots__ = ("_buffer", "_buffer_index", "_closed", "_schema_type", "_session_closed", "_source", "_started")

    def __init__(self, source: SyncRowSource, schema_type: "type[RowT] | None" = None) -> None:
        self._source = source
        self._schema_type: type[Any] | None = schema_type
        self._buffer: list[RowT] = []
        self._buffer_index = 0
        self._closed = False
        self._session_closed = False
        self._started = False

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        self._close(error=exc_type is not None)

    def __iter__(self) -> "SyncRowStream[RowT]":
        return self

    def __next__(self) -> RowT:
        if not self._closed and self._buffer_index < len(self._buffer):
            row = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return row
        if self._session_closed:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        if self._closed:
            raise StopIteration
        if not self._started:
            self._started = True
            try:
                self._source.start()
            except BaseException:
                self._close(error=True)
                raise
        try:
            chunk = self._source.fetch_chunk()
        except BaseException:
            self._close(error=True)
            raise
        if not chunk:
            self.close()
            raise StopIteration
        self._buffer = self._coerce_chunk(chunk)
        self._buffer_index = 1
        return self._buffer[0]

    def close(self) -> None:
        self._close(error=False)

    def _close_for_session_exit(self, *, error: bool) -> None:
        if not self._closed:
            self._session_closed = True
        self._close(error=error)

    @property
    def column_types(self) -> "dict[str, str] | None":
        """Return neutral column type tokens exposed by the row source."""
        return cast("dict[str, str] | None", getattr(self._source, "column_types", None))

    @overload
    def _with_schema_type(self, schema_type: "type[SchemaRowT]") -> "SyncRowStream[SchemaRowT]": ...
    @overload
    def _with_schema_type(self, schema_type: None = None) -> "SyncRowStream[dict[str, Any]]": ...
    def _with_schema_type(
        self, schema_type: "type[SchemaRowT] | None" = None
    ) -> "SyncRowStream[SchemaRowT] | SyncRowStream[dict[str, Any]]":
        self._schema_type = schema_type
        if schema_type is None:
            return cast("SyncRowStream[dict[str, Any]]", self)
        return cast("SyncRowStream[SchemaRowT]", self)

    def _coerce_chunk(self, chunk: "list[dict[str, Any]]") -> "list[RowT]":
        schema_type = self._schema_type
        if schema_type is None:
            return cast("list[RowT]", chunk)
        return cast("list[RowT]", to_schema(chunk, schema_type=schema_type))

    def _close(self, error: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        self._buffer = []
        self._buffer_index = 0
        try:
            self._source.close(error=error)
        except Exception as exc:
            logger.debug("SyncRowStream source close failed: %s", exc)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class AsyncRowStream(Generic[RowT]):
    """Async bounded-memory iterator backed by an async chunk source."""

    __slots__ = ("_buffer", "_buffer_index", "_closed", "_schema_type", "_session_closed", "_source", "_started")

    def __init__(self, source: AsyncRowSource, schema_type: "type[RowT] | None" = None) -> None:
        self._source = source
        self._schema_type: type[Any] | None = schema_type
        self._buffer: list[RowT] = []
        self._buffer_index = 0
        self._closed = False
        self._session_closed = False
        self._started = False

    def __aiter__(self) -> "AsyncRowStream[RowT]":
        return self

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        await self._aclose(error=exc_type is not None)

    async def __anext__(self) -> RowT:
        if not self._closed and self._buffer_index < len(self._buffer):
            row = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return row
        if self._session_closed:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        if self._closed:
            raise _StopAsync
        if not self._started:
            self._started = True
            start_error: BaseException | None = None
            try:
                await self._source.start()
            except BaseException as exc:
                start_error = exc
            if start_error is not None:
                await self._aclose(error=True)
                raise start_error
        chunk: list[dict[str, Any]] = []
        fetch_error: BaseException | None = None
        try:
            chunk = await self._source.fetch_chunk()
        except BaseException as exc:
            fetch_error = exc
        if fetch_error is not None:
            await self._aclose(error=True)
            raise fetch_error
        if not chunk:
            await self.aclose()
            raise _StopAsync
        self._buffer = self._coerce_chunk(chunk)
        self._buffer_index = 1
        return self._buffer[0]

    async def aclose(self) -> None:
        await self._aclose(error=False)

    async def _aclose_for_session_exit(self, *, error: bool) -> None:
        if not self._closed:
            self._session_closed = True
        await self._aclose(error=error)

    def _mark_session_closed(self) -> None:
        if not self._closed:
            self._session_closed = True
            self._buffer = []
            self._buffer_index = 0

    @property
    def column_types(self) -> "dict[str, str] | None":
        """Return neutral column type tokens exposed by the row source."""
        return cast("dict[str, str] | None", getattr(self._source, "column_types", None))

    @overload
    def _with_schema_type(self, schema_type: "type[SchemaRowT]") -> "AsyncRowStream[SchemaRowT]": ...
    @overload
    def _with_schema_type(self, schema_type: None = None) -> "AsyncRowStream[dict[str, Any]]": ...
    def _with_schema_type(
        self, schema_type: "type[SchemaRowT] | None" = None
    ) -> "AsyncRowStream[SchemaRowT] | AsyncRowStream[dict[str, Any]]":
        self._schema_type = schema_type
        if schema_type is None:
            return cast("AsyncRowStream[dict[str, Any]]", self)
        return cast("AsyncRowStream[SchemaRowT]", self)

    def _coerce_chunk(self, chunk: "list[dict[str, Any]]") -> "list[RowT]":
        schema_type = self._schema_type
        if schema_type is None:
            return cast("list[RowT]", chunk)
        return cast("list[RowT]", to_schema(chunk, schema_type=schema_type))

    async def _aclose(self, error: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        self._buffer = []
        self._buffer_index = 0
        try:
            await self._source.close(error=error)
        except Exception as exc:
            logger.debug("AsyncRowStream source close failed: %s", exc)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class EagerSyncRowSource:
    """Chunk source over pre-materialized rows (eager fallback; not bounded-memory)."""

    __slots__ = ("_chunk_size", "_position", "_rows")

    def __init__(self, rows: "list[dict[str, Any]]", chunk_size: int) -> None:
        self._rows = rows
        self._chunk_size = chunk_size
        self._position = 0

    def start(self) -> None:
        return None

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        chunk = self._rows[self._position : self._position + self._chunk_size]
        self._position += len(chunk)
        return chunk

    def close(self, error: bool = False) -> None:
        self._rows = []


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class EagerAsyncRowSource:
    """Async chunk source over pre-materialized rows (eager fallback; not bounded-memory)."""

    __slots__ = ("_chunk_size", "_position", "_rows")

    def __init__(self, rows: "list[dict[str, Any]]", chunk_size: int) -> None:
        self._rows = rows
        self._chunk_size = chunk_size
        self._position = 0

    async def start(self) -> None:
        return None

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        chunk = self._rows[self._position : self._position + self._chunk_size]
        self._position += len(chunk)
        return chunk

    async def close(self, error: bool = False) -> None:
        self._rows = []


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _LazyEagerSyncRowSource:
    """Sync eager fallback source that materializes via the driver on first fetch."""

    __slots__ = ("_chunk_size", "_driver", "_position", "_rows", "_statement")

    def __init__(self, driver: Any, statement: "SQL", chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._rows: list[dict[str, Any]] = []
        self._position = 0

    def start(self) -> None:
        result = self._driver.execute(self._statement)
        self._rows = result.get_data()

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        chunk = self._rows[self._position : self._position + self._chunk_size]
        self._position += len(chunk)
        return chunk

    def close(self, error: bool = False) -> None:
        self._rows = []


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _LazyEagerAsyncRowSource:
    """Async eager fallback source that materializes via the driver on first fetch."""

    __slots__ = ("_chunk_size", "_driver", "_position", "_rows", "_statement")

    def __init__(self, driver: Any, statement: "SQL", chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._rows: list[dict[str, Any]] = []
        self._position = 0

    async def start(self) -> None:
        result = await self._driver.execute(self._statement)
        self._rows = result.get_data()

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        chunk = self._rows[self._position : self._position + self._chunk_size]
        self._position += len(chunk)
        return chunk

    async def close(self, error: bool = False) -> None:
        self._rows = []
