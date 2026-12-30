"""Shared helpers for bounded Arrow batch streaming."""

from pathlib import PurePath
from typing import TYPE_CHECKING, Any, Final

from sqlspec.exceptions import StorageCapabilityError
from sqlspec.storage._utils import import_pyarrow, import_pyarrow_csv, import_pyarrow_json, import_pyarrow_parquet

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from sqlspec.typing import ArrowRecordBatch

__all__ = (
    "iter_parquet_row_groups",
    "iter_streamed_arrow_batches",
    "open_parquet_file",
    "validate_parquet_stream_options",
)

_NON_PARQUET_SUFFIXES: Final[frozenset[str]] = frozenset({
    ".arrow",
    ".csv",
    ".feather",
    ".ipc",
    ".json",
    ".jsonl",
    ".ndjson",
})
_SUPPORTED_STREAM_FORMATS: Final[frozenset[str]] = frozenset({"jsonl", "ndjson", "csv", "arrow-ipc", "arrow", "ipc"})
_ARROW_IPC_FILE_MAGIC: Final[bytes] = b"ARROW1"

_STREAM_REMEDIATION: Final[str] = "Read this format with the Arrow read APIs instead of batch streaming."

_JSONL_CHUNK_TARGET_BYTES = 8 * 1024 * 1024


def validate_parquet_stream_options(pattern: str, file_format: str, batch_size: int) -> None:
    """Validate a Parquet streaming request before storage is accessed.

    Args:
        pattern: Glob pattern selecting objects to stream.
        file_format: Requested storage format.
        batch_size: Maximum number of rows in each yielded record batch.

    Raises:
        StorageCapabilityError: If a non-Parquet format is requested.
        ValueError: If ``batch_size`` is not greater than zero.
    """
    if file_format != "parquet":
        msg = f"Arrow batch streaming supports only Parquet files; received file_format={file_format!r}"
        raise StorageCapabilityError(msg, capability="arrow_batch_streaming", remediation=_STREAM_REMEDIATION)
    if batch_size <= 0:
        msg = f"batch_size must be greater than zero; received {batch_size}"
        raise ValueError(msg)

    suffix = PurePath(pattern).suffix.lower()
    if suffix in _NON_PARQUET_SUFFIXES:
        msg = f"Arrow batch streaming supports only Parquet files; pattern {pattern!r} selects {suffix} files"
        raise StorageCapabilityError(msg, capability="arrow_batch_streaming", remediation=_STREAM_REMEDIATION)


def open_parquet_file(source: Any, *, pq_module: Any = None) -> Any:
    """Open a ``pyarrow.parquet.ParquetFile`` over a path or seekable binary stream."""
    pq = pq_module if pq_module is not None else import_pyarrow_parquet()
    return pq.ParquetFile(source)


def iter_parquet_row_groups(
    parquet_file: Any, *, batch_size: int, arrow_schema: Any = None, **kwargs: Any
) -> "Iterator[ArrowRecordBatch]":
    """Yield batches while limiting each PyArrow read to one row group."""
    for row_group in range(parquet_file.num_row_groups):
        for batch in parquet_file.iter_batches(batch_size=batch_size, row_groups=[row_group], **kwargs):
            yield batch.cast(arrow_schema) if arrow_schema is not None else batch


def iter_streamed_arrow_batches(
    byte_chunks: "Iterable[bytes]", *, file_format: str, batch_size: int = 65_536, arrow_schema: Any = None
) -> "Iterator[ArrowRecordBatch]":
    """Stream RecordBatches from byte chunks for JSONL, CSV, and Arrow IPC formats.

    Args:
        byte_chunks: Iterable of raw byte chunks from a storage backend.
        file_format: Storage format (``"jsonl"``, ``"ndjson"``, ``"csv"``, ``"arrow-ipc"``, ``"arrow"``, ``"ipc"``).
        batch_size: Maximum rows per yielded RecordBatch.
        arrow_schema: Optional explicit ``pyarrow.Schema`` to pin column types (such as ``float32`` vectors).

    Yields:
        Arrow ``RecordBatch`` instances.
    """
    if batch_size <= 0:
        msg = f"batch_size must be greater than zero; received {batch_size}"
        raise ValueError(msg)
    normalized = file_format.lower()
    if normalized not in _SUPPORTED_STREAM_FORMATS:
        msg = f"Unsupported streaming Arrow format: {file_format!r}"
        raise ValueError(msg)
    pa = import_pyarrow()
    chunk_iter = iter(byte_chunks)
    try:
        if normalized in {"jsonl", "ndjson"}:
            pa_json = import_pyarrow_json()
            parse_options = pa_json.ParseOptions(explicit_schema=arrow_schema) if arrow_schema is not None else None
            pending = bytearray()
            for chunk in chunk_iter:
                if not chunk:
                    continue
                pending.extend(chunk)
                if len(pending) < _JSONL_CHUNK_TARGET_BYTES:
                    continue
                last_nl = pending.rfind(b"\n")
                if last_nl <= 0:
                    continue
                complete_block = bytes(pending[: last_nl + 1])
                del pending[: last_nl + 1]
                if complete_block.strip():
                    read_options = pa_json.ReadOptions(block_size=max(1 << 20, len(complete_block)))
                    table = pa_json.read_json(
                        pa.BufferReader(complete_block), read_options=read_options, parse_options=parse_options
                    )
                    yield from table.to_batches(max_chunksize=batch_size)
            if pending.strip():
                final_block = bytes(pending)
                read_options = pa_json.ReadOptions(block_size=max(1 << 20, len(final_block)))
                table = pa_json.read_json(
                    pa.BufferReader(final_block), read_options=read_options, parse_options=parse_options
                )
                yield from table.to_batches(max_chunksize=batch_size)
            return

        if normalized == "csv":
            first_chunk = _read_prefix(chunk_iter, 1)
            if not first_chunk:
                return
            pa_csv = import_pyarrow_csv()
            convert_options = pa_csv.ConvertOptions(column_types=arrow_schema) if arrow_schema is not None else None
            csv_stream = _ChunkedByteStream(first_chunk, chunk_iter)
            reader: Any = None
            try:
                reader = pa_csv.open_csv(csv_stream, convert_options=convert_options)
                for batch in reader:
                    yield from _iter_sized_batches(batch, batch_size)
            finally:
                reader_close = getattr(reader, "close", None)
                if callable(reader_close):
                    reader_close()
                csv_stream.close()
            return

        prefix = _read_prefix(chunk_iter, len(_ARROW_IPC_FILE_MAGIC))
        if not prefix:
            return
        if prefix.startswith(_ARROW_IPC_FILE_MAGIC):
            parts = [prefix]
            parts.extend(chunk for chunk in chunk_iter if chunk)
            payload = b"".join(parts)
            parts.clear()
            ipc_reader: Any = None
            try:
                ipc_reader = pa.ipc.open_file(pa.BufferReader(payload))
            except (pa.ArrowInvalid, pa.ArrowException):
                ipc_reader = None
            if ipc_reader is not None:
                with ipc_reader:
                    for idx in range(ipc_reader.num_record_batches):
                        batch = ipc_reader.get_batch(idx)
                        if arrow_schema is not None:
                            batch = batch.cast(arrow_schema)
                        yield from _iter_sized_batches(batch, batch_size)
                return
            stream_source: Any = pa.BufferReader(payload)
        else:
            stream_source = _ChunkedByteStream(prefix, chunk_iter)
        try:
            with pa.ipc.open_stream(stream_source) as stream_reader:
                for batch in stream_reader:
                    if arrow_schema is not None:
                        batch = batch.cast(arrow_schema)
                    yield from _iter_sized_batches(batch, batch_size)
        finally:
            source_close = getattr(stream_source, "close", None)
            if callable(source_close):
                source_close()
    finally:
        iter_close = getattr(chunk_iter, "close", None)
        if callable(iter_close):
            iter_close()


class _ChunkedByteStream:
    """Non-seekable streaming binary reader over an iterator of byte chunks."""

    __slots__ = ("_buf", "_closed", "_it", "_pos")

    def __init__(self, prefix: bytes, chunks: "Iterator[bytes]") -> None:
        self._buf = memoryview(prefix) if prefix else memoryview(b"")
        self._pos = 0
        self._it = chunks
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def writable(self) -> bool:
        return False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close_fn = getattr(self._it, "close", None)
        if callable(close_fn):
            close_fn()

    def read(self, size: int | None = -1) -> bytes:
        if self._closed:
            return b""
        if size is None or size < 0:
            parts: list[bytes] = []
            if self._pos < len(self._buf):
                parts.append(bytes(self._buf[self._pos :]))
                self._pos = len(self._buf)
            parts.extend(chunk for chunk in self._it if chunk)
            return b"".join(parts)
        if size == 0:
            return b""
        avail = len(self._buf) - self._pos
        if avail >= size:
            end = self._pos + size
            result = bytes(self._buf[self._pos : end])
            self._pos = end
            return result
        out = bytearray()
        remaining = size
        while remaining > 0:
            avail = len(self._buf) - self._pos
            if avail == 0:
                try:
                    nxt = next(self._it)
                except StopIteration:
                    break
                if not nxt:
                    continue
                self._buf = memoryview(nxt)
                self._pos = 0
                avail = len(self._buf)
            take = min(remaining, avail)
            out.extend(self._buf[self._pos : self._pos + take])
            self._pos += take
            remaining -= take
        return bytes(out)

    def readinto(self, buffer: Any) -> int:
        if self._closed:
            return 0
        target = memoryview(buffer).cast("B")
        size = len(target)
        if size == 0:
            return 0
        written = 0
        while written < size:
            avail = len(self._buf) - self._pos
            if avail == 0:
                try:
                    nxt = next(self._it)
                except StopIteration:
                    break
                if not nxt:
                    continue
                self._buf = memoryview(nxt)
                self._pos = 0
                avail = len(self._buf)
            take = min(size - written, avail)
            target[written : written + take] = self._buf[self._pos : self._pos + take]
            self._pos += take
            written += take
        return written


def _iter_sized_batches(batch: Any, batch_size: int) -> "Iterator[ArrowRecordBatch]":
    """Yield zero-copy RecordBatch slices bounded by ``batch_size`` rows."""
    num_rows: int = batch.num_rows
    if num_rows == 0:
        return
    if num_rows <= batch_size:
        yield batch
        return
    for offset in range(0, num_rows, batch_size):
        yield batch.slice(offset, min(batch_size, num_rows - offset))


def _read_prefix(chunks: "Iterator[bytes]", min_bytes: int) -> bytes:
    """Pull chunks until at least ``min_bytes`` non-empty bytes are collected or EOF."""
    prefix = bytearray()
    while len(prefix) < min_bytes:
        try:
            chunk = next(chunks)
        except StopIteration:
            break
        if chunk:
            prefix.extend(chunk)
    return bytes(prefix)
