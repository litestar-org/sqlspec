"""Base class for storage backends."""

import asyncio
import contextlib
import threading
from abc import abstractmethod
from collections.abc import AsyncIterator, Iterable, Iterator
from typing import TYPE_CHECKING, Any, Literal, Self, cast, overload

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import FileNotFoundInStorageError
from sqlspec.utils.sync_tools import get_default_async_executor

if TYPE_CHECKING:
    from pathlib import Path
    from types import TracebackType

    from sqlspec.typing import ArrowRecordBatch, ArrowTable

__all__ = ("AsyncArrowBatchIterator", "AsyncObStoreStreamIterator", "AsyncThreadedBytesIterator", "ObjectStoreBase")


class AsyncArrowBatchIterator:
    """Async iterator wrapper for sync Arrow batch iterators.

    Serializes :meth:`aclose` behind any in-flight executor step using both an
    awaited future reference and an internal lock so cancelling iteration never
    triggers concurrent generator access.
    """

    __slots__ = ("_closed", "_in_flight", "_iter_lock", "_sync_iter")

    def __init__(self, sync_iterator: "Iterator[ArrowRecordBatch]") -> None:
        self._sync_iter = sync_iterator
        self._closed = False
        self._in_flight: asyncio.Future[Any] | None = None
        self._iter_lock = threading.Lock()

    def __aiter__(self) -> "AsyncArrowBatchIterator":
        return self

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        await self.aclose()

    async def __anext__(self) -> "ArrowRecordBatch":
        if self._closed:
            raise StopAsyncIteration
        future = asyncio.get_running_loop().run_in_executor(get_default_async_executor(), self._sync_next)
        self._in_flight = future
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            if not future.done():
                future.add_done_callback(_consume_cancelled_future)
            raise
        finally:
            if future.done() and self._in_flight is future:
                self._in_flight = None

    async def aclose(self) -> None:
        """Close the underlying generator and its active storage reader after any in-flight next step."""
        if self._closed:
            return
        self._closed = True
        in_flight = self._in_flight
        if in_flight is not None and not in_flight.done():
            with contextlib.suppress(Exception):
                await asyncio.shield(in_flight)
            if self._in_flight is in_flight:
                self._in_flight = None
        close = getattr(self._sync_iter, "close", None)
        if close is not None:
            await asyncio.get_running_loop().run_in_executor(get_default_async_executor(), self._sync_close, close)

    def _sync_next(self) -> "ArrowRecordBatch":
        with self._iter_lock:
            if self._closed:
                raise StopAsyncIteration
            try:
                return next(self._sync_iter)
            except StopIteration:
                self._closed = True
        raise StopAsyncIteration

    def _sync_close(self, close: Any) -> None:
        with self._iter_lock:
            close()


class AsyncObStoreStreamIterator:
    """Async iterator wrapper for obstore streaming."""

    __slots__ = ("_stream",)

    def __init__(self, stream: Any, chunk_size: "int | None" = None) -> None:
        del chunk_size
        self._stream = stream

    def __aiter__(self) -> "AsyncObStoreStreamIterator":
        return self

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        await self.aclose()

    async def __anext__(self) -> bytes:
        if self._stream is None:
            raise StopAsyncIteration
        chunk = await self._stream.__anext__()
        return chunk if type(chunk) is bytes else bytes(chunk)

    async def aclose(self) -> None:
        """Close the underlying stream if it exposes a close hook."""
        stream = self._stream
        if stream is None:
            return
        self._stream = None
        aclose: Any = getattr(stream, "aclose", None)
        if aclose is not None:
            with contextlib.suppress(Exception):
                await aclose()
            return
        close: Any = getattr(stream, "close", None)
        if close is not None:
            with contextlib.suppress(Exception):
                close()


class AsyncThreadedBytesIterator:
    """Async iterator that reads from a synchronous file-like object in a thread pool."""

    __slots__ = ("_chunk_size", "_closed", "_file_obj")

    def __init__(self, file_obj: Any, chunk_size: int = 65536) -> None:
        self._file_obj = file_obj
        self._chunk_size = chunk_size
        self._closed = False

    def __aiter__(self) -> "AsyncThreadedBytesIterator":
        return self

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        await self.aclose()

    def __anext__(self) -> Any:
        return asyncio.get_running_loop().run_in_executor(get_default_async_executor(), self._sync_read)

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            await asyncio.get_running_loop().run_in_executor(get_default_async_executor(), self._file_obj.close)

    def _sync_read(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        try:
            chunk = self._file_obj.read(self._chunk_size)
        except EOFError:
            chunk = b""
        if chunk:
            return cast("bytes", chunk)
        self._closed = True
        with contextlib.suppress(Exception):
            self._file_obj.close()
        raise StopAsyncIteration


@mypyc_attr(allow_interpreted_subclasses=True)
class ObjectStoreBase:
    """Base class for storage backends.

    All synchronous methods follow the *_sync naming convention for consistency
    with their async counterparts. Listing and glob methods return sorted POSIX
    keys relative to the backend root and configured `base_path`. Pass returned
    keys directly to read, write, and `resolve_uri()` calls.
    """

    __slots__ = ()

    @property
    @abstractmethod
    def supports_signing(self) -> bool:
        """Whether this backend supports URL signing."""
        raise NotImplementedError

    @abstractmethod
    def resolve_uri(self, path: "str | Path") -> str:
        """Resolve a backend-relative path to its unsigned address."""
        raise NotImplementedError

    @abstractmethod
    def read_bytes_sync(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Read bytes from storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def write_bytes_sync(self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any) -> None:
        """Write bytes to storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def stream_read_sync(self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any) -> Iterator[bytes]:
        """Stream bytes from storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def read_text_sync(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read text from storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def write_text_sync(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write text to storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def list_objects_sync(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> "list[str]":
        """List objects in storage synchronously.

        Returns sorted POSIX keys relative to the backend root and `base_path`.
        """
        raise NotImplementedError

    @abstractmethod
    def exists_sync(self, path: "str | Path", **kwargs: Any) -> bool:
        """Check if object exists in storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def delete_sync(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Delete object from storage synchronously."""
        raise NotImplementedError

    def delete_many_sync(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Delete multiple objects from storage synchronously.

        Subclasses with native batch deletion override this method. The default
        implementation deletes each key via ``delete_sync()``.
        """
        for path in paths:
            if missing_ok:
                with contextlib.suppress(FileNotFoundInStorageError):
                    self.delete_sync(path, missing_ok=True, **kwargs)
            else:
                self.delete_sync(path, missing_ok=False, **kwargs)

    @abstractmethod
    def copy_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Copy object within storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def move_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Move object within storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def glob_sync(self, pattern: str, **kwargs: Any) -> "list[str]":
        """Find objects matching pattern synchronously.

        Returns sorted POSIX keys relative to the backend root and `base_path`.
        """
        raise NotImplementedError

    @abstractmethod
    def get_metadata_sync(self, path: "str | Path", **kwargs: Any) -> "dict[str, object]":
        """Get object metadata from storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def is_object_sync(self, path: "str | Path") -> bool:
        """Check if path points to an object synchronously."""
        raise NotImplementedError

    @abstractmethod
    def is_path_sync(self, path: "str | Path") -> bool:
        """Check if path points to a directory synchronously."""
        raise NotImplementedError

    @abstractmethod
    def read_arrow_sync(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Read Arrow table from storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def write_arrow_sync(self, path: "str | Path", table: "ArrowTable", **kwargs: Any) -> None:
        """Write Arrow table to storage synchronously."""
        raise NotImplementedError

    @abstractmethod
    def stream_arrow_sync(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> "Iterator[ArrowRecordBatch]":
        """Stream Arrow record batches from storage synchronously."""
        raise NotImplementedError

    @overload
    def sign_sync(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    def sign_sync(self, paths: "list[str]", expires_in: int = 3600, for_upload: bool = False) -> "list[str]": ...
    @abstractmethod
    def sign_sync(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) synchronously."""
        raise NotImplementedError

    @abstractmethod
    async def read_bytes_async(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Read bytes from storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def write_bytes_async(
        self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write bytes to storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def read_text_async(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read text from storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def write_text_async(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write text to storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def stream_read_async(
        self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any
    ) -> AsyncIterator[bytes]:
        """Stream bytes from storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def list_objects_async(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> "list[str]":
        """List objects in storage asynchronously.

        Returns sorted POSIX keys relative to the backend root and `base_path`.
        """
        raise NotImplementedError

    @abstractmethod
    async def exists_async(self, path: "str | Path", **kwargs: Any) -> bool:
        """Check if object exists in storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def delete_async(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Delete object from storage asynchronously."""
        raise NotImplementedError

    async def delete_many_async(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Delete multiple objects from storage asynchronously.

        Subclasses with native batch deletion override this method. The default
        implementation deletes each key via ``delete_async()``.
        """
        for path in paths:
            if missing_ok:
                with contextlib.suppress(FileNotFoundInStorageError):
                    await self.delete_async(path, missing_ok=True, **kwargs)
            else:
                await self.delete_async(path, missing_ok=False, **kwargs)

    @abstractmethod
    async def copy_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Copy object within storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def move_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Move object within storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def get_metadata_async(self, path: "str | Path", **kwargs: Any) -> "dict[str, object]":
        """Get object metadata from storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def read_arrow_async(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Read Arrow table from storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    async def write_arrow_async(self, path: "str | Path", table: "ArrowTable", **kwargs: Any) -> None:
        """Write Arrow table to storage asynchronously."""
        raise NotImplementedError

    @abstractmethod
    def stream_arrow_async(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> "AsyncIterator[ArrowRecordBatch]":
        """Stream Arrow record batches from storage asynchronously.

        Returns AsyncIterator directly (not a coroutine).
        """
        raise NotImplementedError

    @overload
    async def sign_async(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    async def sign_async(self, paths: "list[str]", expires_in: int = 3600, for_upload: bool = False) -> "list[str]": ...
    @abstractmethod
    async def sign_async(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) asynchronously."""
        raise NotImplementedError


def _consume_cancelled_future(future: "asyncio.Future[Any]") -> None:
    """Retrieve exceptions from abandoned executor futures to prevent unretrieved-exception warnings."""
    if not future.cancelled():
        future.exception()
