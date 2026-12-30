"""Cross-backend tests for bounded Parquet streaming."""

import contextlib
import io
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.exceptions import StorageCapabilityError
from sqlspec.storage._arrow_stream import iter_parquet_row_groups, iter_streamed_arrow_batches
from sqlspec.storage.backends.fsspec import FSSpecBackend
from sqlspec.storage.backends.local import LocalStore
from sqlspec.storage.backends.obstore import ObStoreBackend
from sqlspec.typing import FSSPEC_INSTALLED, OBSTORE_INSTALLED, PYARROW_INSTALLED
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.uuids import uuid4

pyarrow_module: Any = import_optional("pyarrow")


class _TrackedParquetFile:
    num_row_groups = 3

    def __init__(self) -> None:
        self.calls: list[tuple[int, list[int]]] = []

    def iter_batches(self, *, batch_size: int, row_groups: list[int], **kwargs: Any) -> Iterator[Any]:
        _ = kwargs
        self.calls.append((batch_size, row_groups))
        yield row_groups[0]


def test_row_group_iterator_does_not_touch_later_groups_before_first_batch() -> None:
    parquet_file = _TrackedParquetFile()
    batches = iter_parquet_row_groups(parquet_file, batch_size=17)

    assert cast("Any", next(batches)) == 0
    assert parquet_file.calls == [(17, [0])]

    assert cast("Any", list(batches)) == [1, 2]
    assert parquet_file.calls == [(17, [0]), (17, [1]), (17, [2])]


@pytest.mark.parametrize("batch_size", [0, -1])
def test_local_stream_rejects_nonpositive_batch_size_before_glob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, batch_size: int
) -> None:
    store = LocalStore(str(tmp_path))
    monkeypatch.setattr(LocalStore, "glob_sync", lambda *_args, **_kwargs: pytest.fail("storage accessed"))

    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        list(store.stream_arrow_sync("*.parquet", batch_size=batch_size))


@pytest.mark.parametrize("pattern", ["*.csv", "data.jsonl", "data.arrow", "data.ipc"])
def test_local_stream_rejects_recognized_non_parquet_suffix_before_glob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pattern: str
) -> None:
    store = LocalStore(str(tmp_path))
    monkeypatch.setattr(LocalStore, "glob_sync", lambda *_args, **_kwargs: pytest.fail("storage accessed"))

    with pytest.raises(StorageCapabilityError, match="supports only Parquet"):
        list(store.stream_arrow_sync(pattern))


def test_local_stream_rejects_non_parquet_format_before_glob(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = LocalStore(str(tmp_path))
    monkeypatch.setattr(LocalStore, "glob_sync", lambda *_args, **_kwargs: pytest.fail("storage accessed"))

    with pytest.raises(StorageCapabilityError, match="file_format='csv'"):
        list(store.stream_arrow_sync("*", file_format=cast("Any", "csv")))


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow missing")
def test_local_stream_preserves_multi_file_multi_row_group_order(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"value": [0, 1, 2]}), tmp_path / "a.parquet", row_group_size=2)
    pq.write_table(pa.table({"value": [3, 4, 5]}), tmp_path / "b.parquet", row_group_size=2)
    store = LocalStore(str(tmp_path))

    batches = list(store.stream_arrow_sync("*.parquet", batch_size=1))

    assert [value for batch in batches for value in batch.column(0).to_pylist()] == list(range(6))
    assert [batch.num_rows for batch in batches] == [1, 1, 1, 1, 1, 1]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow missing")
async def test_local_async_stream_matches_sync(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"value": [0, 1, 2, 3]}), tmp_path / "data.parquet", row_group_size=2)
    store = LocalStore(str(tmp_path))

    sync_values = [
        value for batch in store.stream_arrow_sync("*.parquet", batch_size=1) for value in batch[0].to_pylist()
    ]
    async_values = [
        value async for batch in store.stream_arrow_async("*.parquet", batch_size=1) for value in batch[0].to_pylist()
    ]

    assert async_values == sync_values == [0, 1, 2, 3]


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or PyArrow missing")
def test_fsspec_stream_preserves_base_path_and_order(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    data_path = tmp_path / "nested"
    data_path.mkdir()
    pq.write_table(pa.table({"value": [1, 2, 3]}), data_path / "data.parquet", row_group_size=2)

    store = FSSpecBackend(f"file://{tmp_path}", base_path="nested")
    values = [value for batch in store.stream_arrow_sync("*.parquet", batch_size=1) for value in batch[0].to_pylist()]

    assert values == [1, 2, 3]


@pytest.mark.skipif(not OBSTORE_INSTALLED or not PYARROW_INSTALLED, reason="obstore or PyArrow missing")
def test_obstore_stream_preserves_base_path_without_full_object_drain(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from sqlspec.storage.backends.obstore import ObStoreBackend

    data_path = tmp_path / "nested"
    data_path.mkdir()
    pq.write_table(pa.table({"value": [1, 2, 3]}), data_path / "data.parquet", row_group_size=2)

    store = ObStoreBackend(f"file://{tmp_path}", base_path="nested")
    values = [value for batch in store.stream_arrow_sync("*.parquet", batch_size=1) for value in batch[0].to_pylist()]

    assert values == [1, 2, 3]


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
def test_obstore_stream_closes_reader_on_early_generator_close(monkeypatch: pytest.MonkeyPatch) -> None:
    import obstore

    from sqlspec.storage.backends import obstore as backend_module
    from sqlspec.storage.backends.obstore import ObStoreBackend

    class Reader:
        closed = False

        def close(self) -> None:
            self.closed = True

        def seekable(self) -> bool:
            return True

    class ParquetFile:
        num_row_groups = 2

        def __init__(self, _stream: Any) -> None:
            pass

        def iter_batches(self, **kwargs: Any) -> Iterator[Any]:
            yield kwargs["row_groups"][0]

    reader = Reader()
    opened_paths: list[str] = []

    def open_reader(_store: Any, path: str) -> Reader:
        opened_paths.append(path)
        return reader

    monkeypatch.setattr(obstore, "open_reader", open_reader)
    monkeypatch.setattr(backend_module, "import_pyarrow_parquet", lambda: type("PQ", (), {"ParquetFile": ParquetFile}))
    monkeypatch.setattr(ObStoreBackend, "glob_sync", lambda *_args, **_kwargs: ["data.parquet"])
    store = ObStoreBackend("memory://", base_path="mybase")

    batches = store.stream_arrow_sync("*.parquet")
    assert cast("Any", next(batches)) == 0
    cast("Any", batches).close()

    assert reader.closed
    assert opened_paths == ["mybase/data.parquet"]


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
def test_obstore_stream_closes_reader_when_batch_iteration_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    import obstore

    from sqlspec.storage.backends import obstore as backend_module
    from sqlspec.storage.backends.obstore import ObStoreBackend

    class Reader:
        closed = False

        def close(self) -> None:
            self.closed = True

        def seekable(self) -> bool:
            return True

    class ParquetFile:
        num_row_groups = 1

        def __init__(self, _stream: Any) -> None:
            pass

        def iter_batches(self, **kwargs: Any) -> Iterator[Any]:
            _ = kwargs
            msg = "reader failed"
            raise OSError(msg)
            yield

    reader = Reader()
    monkeypatch.setattr(obstore, "open_reader", lambda *_args, **_kwargs: reader)
    monkeypatch.setattr(backend_module, "import_pyarrow_parquet", lambda: type("PQ", (), {"ParquetFile": ParquetFile}))
    monkeypatch.setattr(ObStoreBackend, "glob_sync", lambda *_args, **_kwargs: ["data.parquet"])
    store = ObStoreBackend("memory://")

    with pytest.raises(OSError, match="reader failed"):
        list(store.stream_arrow_sync("*.parquet"))

    assert reader.closed


@pytest.mark.skipif(not OBSTORE_INSTALLED or not PYARROW_INSTALLED, reason="obstore or PyArrow missing")
def test_obstore_first_batch_does_not_read_later_row_group_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import obstore
    import pyarrow as pa
    import pyarrow.parquet as pq

    from sqlspec.storage.backends.obstore import ObStoreBackend

    path = tmp_path / "tracked.parquet"
    pq.write_table(
        pa.table({"value": [f"row-{index}-" + ("x" * 65_536) for index in range(12)]}),
        path,
        row_group_size=4,
        compression="none",
    )
    payload = path.read_bytes()
    metadata = pq.ParquetFile(path).metadata
    row_group_ranges: list[tuple[int, int]] = []
    for index in range(metadata.num_row_groups):
        column = metadata.row_group(index).column(0)
        dictionary_offset = column.dictionary_page_offset
        assert dictionary_offset is not None
        start = min(dictionary_offset, column.data_page_offset)
        row_group_ranges.append((start, start + column.total_compressed_size))

    class TrackedReader(io.BytesIO):
        def __init__(self, data: bytes) -> None:
            super().__init__(data)
            self.read_ranges: list[tuple[int, int]] = []

        def read(self, size: int | None = -1) -> bytes:
            start = self.tell()
            data = super().read(size)
            self.read_ranges.append((start, start + len(data)))
            return data

        def readall(self) -> bytes:
            return self.read()

    reader = TrackedReader(payload)
    monkeypatch.setattr(obstore, "open_reader", lambda *_args, **_kwargs: reader)
    monkeypatch.setattr(ObStoreBackend, "glob_sync", lambda *_args, **_kwargs: ["tracked.parquet"])
    store = ObStoreBackend("memory://")

    batches = store.stream_arrow_sync("*.parquet", batch_size=2)
    assert next(batches)[0].to_pylist() == ["row-0-" + ("x" * 65_536), "row-1-" + ("x" * 65_536)]

    data_reads = [(start, end) for start, end in reader.read_ranges if end != len(payload)]
    first_start, first_end = row_group_ranges[0]
    assert any(read_start < first_end and first_start < read_end for read_start, read_end in data_reads)
    assert not any(
        read_start < group_end and group_start < read_end
        for read_start, read_end in data_reads
        for group_start, group_end in row_group_ranges[1:]
    )
    cast("Any", batches).close()


@pytest.mark.parametrize("backend_name", ["local", "fsspec", "obstore"])
@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow missing")
async def test_backend_matrix_multi_file_row_group_sync_async_parity(tmp_path: Path, backend_name: str) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    nested = tmp_path / "nested"
    nested.mkdir()
    pq.write_table(pa.table({"value": [0, 1, 2]}), nested / "a.parquet", row_group_size=2)
    pq.write_table(pa.table({"value": [3, 4, 5]}), nested / "b.parquet", row_group_size=2)

    if backend_name == "local":
        store: Any = LocalStore(str(tmp_path), base_path="nested")
    elif backend_name == "fsspec":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        store = FSSpecBackend(f"file://{tmp_path}", base_path="nested")
    else:
        if not OBSTORE_INSTALLED:
            pytest.skip("obstore missing")
        from sqlspec.storage.backends.obstore import ObStoreBackend

        store = ObStoreBackend(f"file://{tmp_path}", base_path="nested")

    sync_batches = list(store.stream_arrow_sync("*.parquet", batch_size=1))
    async_batches = [batch async for batch in store.stream_arrow_async("*.parquet", batch_size=1)]

    assert [value for batch in sync_batches for value in batch[0].to_pylist()] == list(range(6))
    assert [value for batch in async_batches for value in batch[0].to_pylist()] == list(range(6))
    assert [batch.num_rows for batch in sync_batches] == [1] * 6


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow missing")
@pytest.mark.parametrize(
    ("backend_name", "base_template"),
    [
        ("fsspec", "{root}"),
        ("fsspec", "/{root}"),
        ("obstore", "mybase"),
        ("obstore", "/mybase"),
        ("obstore", "tenant[1]"),
    ],
    ids=["fsspec-bare", "fsspec-leading-slash", "obstore-bare", "obstore-leading-slash", "obstore-bracketed"],
)
async def test_non_local_stream_arrow_resolves_relative_glob_keys(backend_name: str, base_template: str) -> None:
    """Non-local stream_arrow_sync and stream_arrow_async resolve relative glob keys against base_path."""
    root = f"arrow_stream_{uuid4().hex}"
    base_path = base_template.format(root=root)
    if backend_name == "fsspec":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        store: Any = FSSpecBackend("memory", base_path=base_path)
    else:
        if not OBSTORE_INSTALLED:
            pytest.skip("obstore missing")
        store = ObStoreBackend("memory://", base_path=base_path)

    try:
        store.write_arrow_sync("dir/a.parquet", pyarrow_module.table({"value": [0, 1]}))
        store.write_arrow_sync("dir/b.parquet", pyarrow_module.table({"value": [2, 3]}))

        sync_values = [
            value for batch in store.stream_arrow_sync("dir/*.parquet", batch_size=1) for value in batch[0].to_pylist()
        ]
        async_values = [
            value
            async for batch in store.stream_arrow_async("dir/*.parquet", batch_size=1)
            for value in batch[0].to_pylist()
        ]
        assert sync_values == [0, 1, 2, 3]
        assert async_values == [0, 1, 2, 3]
    finally:
        if backend_name == "fsspec":
            with contextlib.suppress(FileNotFoundError):
                store.fs.rm(root, recursive=True)


@pytest.mark.parametrize("backend_name", ["local", "fsspec", "obstore"])
def test_backend_matrix_validation_precedes_object_open(
    tmp_path: Path, backend_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend_name == "local":
        backend_type: Any = LocalStore
        store: Any = LocalStore(str(tmp_path))
    elif backend_name == "fsspec":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        backend_type = FSSpecBackend
        store = FSSpecBackend("memory")
    else:
        if not OBSTORE_INSTALLED:
            pytest.skip("obstore missing")
        from sqlspec.storage.backends.obstore import ObStoreBackend

        backend_type = ObStoreBackend
        store = ObStoreBackend("memory://")

    monkeypatch.setattr(backend_type, "glob_sync", lambda *_args, **_kwargs: pytest.fail("storage accessed"))

    with pytest.raises(StorageCapabilityError, match="supports only Parquet"):
        list(store.stream_arrow_sync("*.csv"))
    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        list(store.stream_arrow_sync("*.parquet", batch_size=0))


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
async def test_obstore_async_close_closes_active_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    import obstore

    from sqlspec.storage.backends import obstore as backend_module
    from sqlspec.storage.backends.obstore import ObStoreBackend

    class Reader:
        closed = False

        def close(self) -> None:
            self.closed = True

        def seekable(self) -> bool:
            return True

    class ParquetFile:
        num_row_groups = 2

        def __init__(self, _stream: Any) -> None:
            pass

        def iter_batches(self, **kwargs: Any) -> Iterator[Any]:
            yield kwargs["row_groups"][0]

    reader = Reader()
    monkeypatch.setattr(obstore, "open_reader", lambda *_args, **_kwargs: reader)
    monkeypatch.setattr(backend_module, "import_pyarrow_parquet", lambda: type("PQ", (), {"ParquetFile": ParquetFile}))
    monkeypatch.setattr(ObStoreBackend, "glob_sync", lambda *_args, **_kwargs: ["data.parquet"])
    iterator = ObStoreBackend("memory://").stream_arrow_async("*.parquet")

    assert cast("Any", await anext(iterator)) == 0
    await cast("Any", iterator).aclose()

    assert reader.closed


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
async def test_obstore_async_reader_exception_closes_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    import obstore

    from sqlspec.storage.backends import obstore as backend_module
    from sqlspec.storage.backends.obstore import ObStoreBackend

    class Reader:
        closed = False

        def close(self) -> None:
            self.closed = True

        def seekable(self) -> bool:
            return True

    class ParquetFile:
        num_row_groups = 1

        def __init__(self, _stream: Any) -> None:
            pass

        def iter_batches(self, **kwargs: Any) -> Iterator[Any]:
            _ = kwargs
            raise OSError("async reader failed")
            yield

    reader = Reader()
    monkeypatch.setattr(obstore, "open_reader", lambda *_args, **_kwargs: reader)
    monkeypatch.setattr(backend_module, "import_pyarrow_parquet", lambda: type("PQ", (), {"ParquetFile": ParquetFile}))
    monkeypatch.setattr(ObStoreBackend, "glob_sync", lambda *_args, **_kwargs: ["data.parquet"])
    iterator = ObStoreBackend("memory://").stream_arrow_async("*.parquet")

    with pytest.raises(OSError, match="async reader failed"):
        await anext(iterator)

    assert reader.closed


def test_async_arrow_iterator_close_closes_active_sync_generator() -> None:
    from sqlspec.storage.backends.base import AsyncArrowBatchIterator

    closed = False

    def batches() -> Iterator[Any]:
        nonlocal closed
        try:
            yield object()
            yield object()
        finally:
            closed = True

    async def exercise() -> None:
        iterator = AsyncArrowBatchIterator(batches())
        await anext(iterator)
        await iterator.aclose()

    import asyncio

    asyncio.run(exercise())
    assert closed


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
@pytest.mark.parametrize("ipc_format", ["file", "stream"])
def test_iter_streamed_arrow_batches_reports_cast_error_for_ipc_payload(ipc_format: str) -> None:
    import pyarrow as pa

    table = pa.table({"a": ["x", "y"]})
    sink = pa.BufferOutputStream()
    writer_factory = pa.ipc.new_file if ipc_format == "file" else pa.ipc.new_stream
    with writer_factory(sink, table.schema) as writer:
        writer.write_table(table)
    payload = sink.getvalue().to_pybytes()

    with pytest.raises(pa.ArrowInvalid, match="Failed to parse string"):
        list(
            iter_streamed_arrow_batches(
                [payload], file_format="arrow-ipc", batch_size=10, arrow_schema=pa.schema([("a", pa.int32())])
            )
        )


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_iter_parquet_row_groups_casts_batches_to_explicit_schema(tmp_path: Path) -> None:
    """iter_parquet_row_groups casts batches when an explicit arrow_schema is supplied."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    parquet_path = tmp_path / "cast.parquet"
    pq.write_table(pa.table({"value": [1, 2, 3]}), parquet_path, row_group_size=2)
    target_schema = pa.schema([("value", pa.float64())])

    batches = list(iter_parquet_row_groups(pq.ParquetFile(parquet_path), batch_size=2, arrow_schema=target_schema))

    assert [batch.schema for batch in batches] == [target_schema, target_schema]
    assert [v for batch in batches for v in batch.column(0).to_pylist()] == [1.0, 2.0, 3.0]


@pytest.mark.parametrize("batch_size", [0, -5])
def test_iter_streamed_arrow_batches_rejects_nonpositive_batch_size(batch_size: int) -> None:
    """iter_streamed_arrow_batches validates batch_size before parsing."""
    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        list(iter_streamed_arrow_batches([b'{"a": 1}\n'], file_format="jsonl", batch_size=batch_size))


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_iter_streamed_arrow_batches_rejects_unsupported_format() -> None:
    """iter_streamed_arrow_batches raises ValueError for unsupported formats."""
    with pytest.raises(ValueError, match="Unsupported streaming Arrow format: 'xml'"):
        list(iter_streamed_arrow_batches([b"<row/>"], file_format="xml", batch_size=10))


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
@pytest.mark.parametrize("file_format", ["jsonl", "ndjson", "csv", "arrow-ipc"])
def test_iter_streamed_arrow_batches_empty_input_yields_nothing(file_format: str) -> None:
    """Empty byte chunk streams produce zero RecordBatches across formats."""
    assert list(iter_streamed_arrow_batches([], file_format=file_format, batch_size=4)) == []
    assert list(iter_streamed_arrow_batches([b""], file_format=file_format, batch_size=4)) == []


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
@pytest.mark.parametrize("file_format", ["jsonl", "ndjson"])
def test_iter_streamed_arrow_batches_jsonl_flushes_across_chunk_boundaries(
    monkeypatch: pytest.MonkeyPatch, file_format: str
) -> None:
    """JSONL streaming handles empty chunks, long lines without newlines, whitespace blocks, and schema casting."""
    import pyarrow as pa

    from sqlspec.storage import _arrow_stream

    monkeypatch.setattr(_arrow_stream, "_JSONL_CHUNK_TARGET_BYTES", 20)
    fields: list[tuple[str, pa.DataType]] = [("id", pa.int64()), ("score", pa.float32())]
    schema = pa.schema(fields)
    chunks = [
        b"",
        b"                       \n",
        b'{"id": 1, "score": 1.5}',
        b'\n{"id": 2, "score": 2.5}\n',
        b'{"id": 3, "score": 3.5}\n{"id": 4, "score": 4.5}',
    ]

    batches = list(iter_streamed_arrow_batches(chunks, file_format=file_format, batch_size=1, arrow_schema=schema))

    assert [batch.num_rows for batch in batches] == [1, 1, 1, 1]
    assert all(batch.schema == schema for batch in batches)
    assert [batch.column("id").to_pylist()[0] for batch in batches] == [1, 2, 3, 4]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_iter_streamed_arrow_batches_jsonl_without_schema_and_trailing_whitespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """JSONL streaming works without explicit schema and skips whitespace-only trailing data."""
    from sqlspec.storage import _arrow_stream

    monkeypatch.setattr(_arrow_stream, "_JSONL_CHUNK_TARGET_BYTES", 16)
    chunks = [b'{"x": 10}\n{"x": 20}\n', b"   \n  "]

    batches = list(iter_streamed_arrow_batches(chunks, file_format="jsonl", batch_size=2))

    assert [v for batch in batches for v in batch.column("x").to_pylist()] == [10, 20]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_iter_streamed_arrow_batches_csv_with_and_without_schema() -> None:
    """CSV streaming yields bounded RecordBatches with optional explicit schema."""
    import pyarrow as pa

    csv_payload = [b"id,score\n1,1.5\n", b"2,2.5\n3,3.5\n"]

    untyped = list(iter_streamed_arrow_batches(csv_payload, file_format="csv", batch_size=2))
    assert [batch.num_rows for batch in untyped] == [2, 1]
    assert [v for batch in untyped for v in batch.column("id").to_pylist()] == [1, 2, 3]

    fields: list[tuple[str, pa.DataType]] = [("id", pa.int32()), ("score", pa.float32())]
    schema = pa.schema(fields)
    typed = list(iter_streamed_arrow_batches(csv_payload, file_format="csv", batch_size=2, arrow_schema=schema))
    assert all(batch.schema == schema for batch in typed)
    assert [v for batch in typed for v in batch.column("id").to_pylist()] == [1, 2, 3]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
@pytest.mark.parametrize("ipc_kind", ["file", "stream"])
@pytest.mark.parametrize("use_schema", [False, True])
def test_iter_streamed_arrow_batches_ipc_file_and_stream(ipc_kind: str, use_schema: bool) -> None:
    """Arrow IPC streaming supports both file and stream encodings with optional schema casting."""
    import pyarrow as pa

    table = pa.table({"id": [1, 2, 3, 4]})
    sink = pa.BufferOutputStream()
    writer_factory = pa.ipc.new_file if ipc_kind == "file" else pa.ipc.new_stream
    with writer_factory(sink, table.schema) as writer:
        writer.write_table(table)
    payload = sink.getvalue().to_pybytes()
    target_schema = pa.schema([("id", pa.float64())]) if use_schema else None

    batches = list(
        iter_streamed_arrow_batches(
            [payload[:16], payload[16:]], file_format="ipc", batch_size=2, arrow_schema=target_schema
        )
    )

    assert [batch.num_rows for batch in batches] == [2, 2]
    if target_schema is not None:
        assert all(batch.schema == target_schema for batch in batches)
        assert [v for batch in batches for v in batch.column(0).to_pylist()] == [1.0, 2.0, 3.0, 4.0]
    else:
        assert [v for batch in batches for v in batch.column(0).to_pylist()] == [1, 2, 3, 4]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_iter_streamed_arrow_batches_ipc_stream_yields_before_draining_all_chunks() -> None:
    """Arrow IPC stream format yields initial batches without buffering the entire chunk iterator upfront."""
    import pyarrow as pa

    schema = pa.schema([("id", pa.int64())])
    batch_one = pa.record_batch([pa.array([1, 2, 3])], schema=schema)
    batch_two = pa.record_batch([pa.array([4, 5, 6])], schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_batch(batch_one)
        first_offset = sink.tell()
        writer.write_batch(batch_two)
    payload = sink.getvalue().to_pybytes()

    yielded_tail = False

    def _chunks() -> Iterator[bytes]:
        nonlocal yielded_tail
        yield payload[:first_offset]
        yielded_tail = True
        yield payload[first_offset:]

    batches = iter_streamed_arrow_batches(_chunks(), file_format="arrow-ipc", batch_size=2)
    first = next(batches)
    assert first.column(0).to_pylist() == [1, 2]
    assert yielded_tail is False

    rest = list(batches)
    assert yielded_tail is True
    assert [v for b in rest for v in b.column(0).to_pylist()] == [3, 4, 5, 6]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow missing")
def test_chunked_byte_stream_and_csv_reader_close_on_early_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    """_ChunkedByteStream.close() and CSV streaming close underlying readers and iterators."""
    from sqlspec.storage import _arrow_stream

    closed_iter: list[bool] = []

    def _csv_chunks() -> Iterator[bytes]:
        try:
            yield b"id,name\n1,a\n"
            yield b"2,b\n"
        finally:
            closed_iter.append(True)

    gen = _csv_chunks()
    first = next(gen)
    stream = _arrow_stream._ChunkedByteStream(first, gen)
    stream.close()
    assert closed_iter == [True]

    closed_iter.clear()
    reader_closed: list[bool] = []
    import pyarrow.csv as pa_csv

    real_open_csv = pa_csv.open_csv

    def _tracking_open_csv(source: Any, **kw: Any) -> Any:
        real_reader = real_open_csv(source, **kw)

        class _Proxy:
            def __iter__(self) -> Iterator[Any]:
                return iter(real_reader)

            def close(self) -> None:
                reader_closed.append(True)
                close_fn = getattr(real_reader, "close", None)
                if callable(close_fn):
                    close_fn()

        return _Proxy()

    monkeypatch.setattr(pa_csv, "open_csv", _tracking_open_csv)
    batches = iter_streamed_arrow_batches(_csv_chunks(), file_format="csv", batch_size=1)
    assert next(batches).num_rows == 1
    getattr(batches, "close")()
    assert reader_closed == [True]
    assert closed_iter == [True]


async def test_async_arrow_batch_iterator_serializes_aclose_behind_in_flight_next() -> None:
    """AsyncArrowBatchIterator.aclose() waits for an active _sync_next step before closing."""
    import asyncio
    import threading

    from sqlspec.storage.backends.base import AsyncArrowBatchIterator

    entered_next = threading.Event()
    release_next = threading.Event()
    events: list[str] = []

    def _blocking_gen() -> Iterator[Any]:
        try:
            entered_next.set()
            release_next.wait(timeout=2.0)
            events.append("next_done")
            yield "batch-1"
            yield "batch-2"
        finally:
            events.append("closed")

    iterator = AsyncArrowBatchIterator(_blocking_gen())
    next_task = asyncio.create_task(iterator.__anext__())
    await asyncio.to_thread(entered_next.wait, 2.0)

    close_task = asyncio.create_task(iterator.aclose())
    await asyncio.sleep(0.05)
    assert "closed" not in events
    release_next.set()

    first_item: Any = await next_task
    assert first_item == "batch-1"
    await close_task
    assert events == ["next_done", "closed"]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow missing")
def test_iter_streamed_arrow_batches_handles_invalid_arrow_file_magic_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Invalid ARROW1 payloads narrow open_file handling to Arrow exceptions and fall back cleanly."""
    import io

    from sqlspec.storage._arrow_stream import iter_streamed_arrow_batches

    table = pyarrow_module.table({"value": [1, 2]})
    stream_buf = io.BytesIO()
    with pyarrow_module.ipc.new_stream(stream_buf, table.schema) as writer:
        writer.write_table(table)
    stream_bytes = stream_buf.getvalue()

    with pytest.raises(pyarrow_module.ArrowInvalid):
        list(iter_streamed_arrow_batches(iter([b"ARROW1\x00\x00not-a-valid-ipc-file"]), file_format="ipc"))

    valid_batches = list(iter_streamed_arrow_batches(iter([stream_bytes]), file_format="ipc"))
    assert [row for batch in valid_batches for row in batch.to_pylist()] == [{"value": 1}, {"value": 2}]

    def _boom(_source: Any) -> Any:
        msg = "unexpected open_file failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(pyarrow_module.ipc, "open_file", _boom)
    with pytest.raises(RuntimeError, match="unexpected open_file failure"):
        list(iter_streamed_arrow_batches(iter([b"ARROW1\x00\x00payload"]), file_format="ipc"))
