"""Unit tests for FSSpecBackend."""

import contextlib
import gzip
from pathlib import Path
from typing import Any, Self

import pytest

from sqlspec.exceptions import (
    FileExistsInStorageError,
    FileNotFoundInStorageError,
    MissingDependencyError,
    StorageOperationFailedError,
)
from sqlspec.storage.backends.fsspec import FSSpecBackend
from sqlspec.typing import FSSPEC_INSTALLED, PYARROW_INSTALLED
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.uuids import uuid4

fsspec_module: Any = import_optional("fsspec")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_init_with_filesystem_string() -> None:
    """Test initialization with filesystem string."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file")
    assert store.protocol == "file"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_init_with_uri() -> None:
    """Test initialization with URI."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file:///tmp")
    assert store.protocol == "file"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_from_config() -> None:
    """Test from_config class method."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    config = {"protocol": "file", "base_path": "/tmp/test", "fs_config": {}}
    store = FSSpecBackend.from_config(config)
    assert store.protocol == "file"
    assert store.base_path == str(Path("/tmp/test").resolve())


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_write_and_read_bytes(tmp_path: Path) -> None:
    """Test write and read bytes operations."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_data = b"test data content"

    store.write_bytes_sync("test_file.bin", test_data)
    result = store.read_bytes_sync("test_file.bin")

    assert result == test_data


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_write_and_read_text(tmp_path: Path) -> None:
    """Test write and read text operations."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_text = "test text content\nwith multiple lines"

    store.write_text_sync("test_file.txt", test_text)
    result = store.read_text_sync("test_file.txt")

    assert result == test_text


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_exists(tmp_path: Path) -> None:
    """Test exists operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    assert not store.exists_sync("nonexistent.txt")

    store.write_text_sync("existing.txt", "content")
    assert store.exists_sync("existing.txt")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_delete(tmp_path: Path) -> None:
    """Test delete operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    store.write_text_sync("to_delete.txt", "content")
    assert store.exists_sync("to_delete.txt")

    store.delete_sync("to_delete.txt")
    assert not store.exists_sync("to_delete.txt")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_copy(tmp_path: Path) -> None:
    """Test copy operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    original_content = "original content"

    store.write_text_sync("original.txt", original_content)
    store.copy_sync("original.txt", "copied.txt")

    assert store.exists_sync("copied.txt")
    assert store.read_text_sync("copied.txt") == original_content


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_move(tmp_path: Path) -> None:
    """Test move operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    original_content = "content to move"

    store.write_text_sync("original.txt", original_content)
    store.move_sync("original.txt", "moved.txt")

    assert not store.exists_sync("original.txt")
    assert store.exists_sync("moved.txt")
    assert store.read_text_sync("moved.txt") == original_content


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_list_objects(tmp_path: Path) -> None:
    """Test list_objects operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    store.write_text_sync("file1.txt", "content1")
    store.write_text_sync("file2.txt", "content2")
    store.write_text_sync("subdir/file3.txt", "content3")

    assert store.list_objects_sync() == ["file1.txt", "file2.txt", "subdir/file3.txt"]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_glob(tmp_path: Path) -> None:
    """Test glob pattern matching."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    store.write_text_sync("test1.sql", "SELECT 1")
    store.write_text_sync("test2.sql", "SELECT 2")
    store.write_text_sync("config.json", "{}")

    assert store.glob_sync("*.sql") == ["test1.sql", "test2.sql"]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_get_metadata(tmp_path: Path) -> None:
    """Test get_metadata operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_content = "test content for metadata"

    store.write_text_sync("test_file.txt", test_content)
    metadata = store.get_metadata_sync("test_file.txt")

    assert "size" in metadata
    assert "exists" in metadata
    assert metadata["exists"] is True


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_is_object_and_is_path(tmp_path: Path) -> None:
    """Test is_object and is_path operations."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    store.write_text_sync("file.txt", "content")
    (tmp_path / "subdir").mkdir()

    assert store.is_object_sync("file.txt")
    assert not store.is_object_sync("subdir")
    assert not store.is_path_sync("file.txt")
    assert store.is_path_sync("subdir")


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or PyArrow missing")
def test_write_and_read_arrow(tmp_path: Path) -> None:
    """Test write and read Arrow table operations."""
    import pyarrow as pa

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    # Create test Arrow table
    data: dict[str, Any] = {"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"], "score": [95.5, 87.0, 92.3]}
    table = pa.table(data)

    store.write_arrow_sync("test_data.parquet", table)
    result = store.read_arrow_sync("test_data.parquet")

    assert result.equals(table)


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or PyArrow missing")
def test_stream_arrow(tmp_path: Path) -> None:
    """Test stream Arrow record batches."""
    import pyarrow as pa

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    # Create test Arrow table
    data: dict[str, Any] = {"id": [1, 2, 3, 4, 5], "value": ["a", "b", "c", "d", "e"]}
    table = pa.table(data)

    store.write_arrow_sync("stream_test.parquet", table)

    # Stream record batches
    batches = list(store.stream_arrow_sync("stream_test.parquet"))
    assert len(batches) > 0

    # Verify we can read the data
    reconstructed = pa.Table.from_batches(batches)
    assert reconstructed.equals(table)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_sign_returns_uri(tmp_path: Path) -> None:
    """Test sign_sync raises NotImplementedError for fsspec backends."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    store.write_text_sync("test.txt", "content")

    # FSSpec backends do not support URL signing
    assert store.supports_signing is False

    with pytest.raises(NotImplementedError, match="URL signing is not supported for fsspec backend"):
        store.sign_sync("test.txt")


def test_fsspec_not_installed() -> None:
    """Test error when fsspec is not installed."""
    if FSSPEC_INSTALLED:
        pytest.skip("fsspec is installed")

    with pytest.raises(MissingDependencyError, match="fsspec"):
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        FSSpecBackend("file")


# Async tests


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_write_and_read_bytes(tmp_path: Path) -> None:
    """Test async write and read bytes operations."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_data = b"async test data content"

    await store.write_bytes_async("async_test_file.bin", test_data)
    result = await store.read_bytes_async("async_test_file.bin")

    assert result == test_data


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_write_and_read_text(tmp_path: Path) -> None:
    """Test async write and read text operations."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_text = "async test text content\nwith multiple lines"

    await store.write_text_async("async_test_file.txt", test_text)
    result = await store.read_text_async("async_test_file.txt")

    assert result == test_text


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_exists(tmp_path: Path) -> None:
    """Test async exists operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    assert not await store.exists_async("async_nonexistent.txt")

    await store.write_text_async("async_existing.txt", "content")
    assert await store.exists_async("async_existing.txt")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_delete(tmp_path: Path) -> None:
    """Test async delete operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    await store.write_text_async("async_to_delete.txt", "content")
    assert await store.exists_async("async_to_delete.txt")

    await store.delete_async("async_to_delete.txt")
    assert not await store.exists_async("async_to_delete.txt")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_copy(tmp_path: Path) -> None:
    """Test async copy operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    original_content = "async original content"

    await store.write_text_async("async_original.txt", original_content)
    await store.copy_async("async_original.txt", "async_copied.txt")

    assert await store.exists_async("async_copied.txt")
    assert await store.read_text_async("async_copied.txt") == original_content


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_move(tmp_path: Path) -> None:
    """Test async move operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    original_content = "async content to move"

    await store.write_text_async("async_original.txt", original_content)
    await store.move_async("async_original.txt", "async_moved.txt")

    assert not await store.exists_async("async_original.txt")
    assert await store.exists_async("async_moved.txt")
    assert await store.read_text_async("async_moved.txt") == original_content


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_list_objects(tmp_path: Path) -> None:
    """Test async list_objects operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    await store.write_text_async("async_file1.txt", "content1")
    await store.write_text_async("async_file2.txt", "content2")
    await store.write_text_async("async_subdir/file3.txt", "content3")

    assert await store.list_objects_async() == ["async_file1.txt", "async_file2.txt", "async_subdir/file3.txt"]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_get_metadata(tmp_path: Path) -> None:
    """Test async get_metadata operation."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    test_content = "async test content for metadata"

    await store.write_text_async("async_test_file.txt", test_content)
    metadata = await store.get_metadata_async("async_test_file.txt")

    assert "size" in metadata
    assert "exists" in metadata
    assert metadata["exists"] is True


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or PyArrow missing")
async def test_async_write_and_read_arrow(tmp_path: Path) -> None:
    """Test async write and read Arrow table operations."""
    import pyarrow as pa

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    # Create test Arrow table
    data: dict[str, Any] = {
        "id": [1, 2, 3, 4],
        "name": ["Alice", "Bob", "Charlie", "David"],
        "score": [95.5, 87.0, 92.3, 89.7],
    }
    table = pa.table(data)

    await store.write_arrow_async("async_test_data.parquet", table)
    result = await store.read_arrow_async("async_test_data.parquet")

    assert result.equals(table)


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or PyArrow missing")
async def test_async_stream_arrow(tmp_path: Path) -> None:
    """Test async stream Arrow record batches."""
    import pyarrow as pa

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    # Create test Arrow table
    data: dict[str, Any] = {"id": [1, 2, 3, 4, 5, 6], "value": ["a", "b", "c", "d", "e", "f"]}
    table = pa.table(data)

    await store.write_arrow_async("async_stream_test.parquet", table)

    # Stream record batches
    batches = [batch async for batch in store.stream_arrow_async("async_stream_test.parquet")]

    assert len(batches) > 0

    # Verify we can read the data
    reconstructed = pa.Table.from_batches(batches)
    assert reconstructed.equals(table)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_async_sign_raises_not_implemented(tmp_path: Path) -> None:
    """Test async sign_async raises NotImplementedError for fsspec backends."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    await store.write_text_async("async_test.txt", "content")

    with pytest.raises(NotImplementedError, match="URL signing is not supported for fsspec backend"):
        await store.sign_async("async_test.txt")


def test_fsspec_operations_without_fsspec() -> None:
    """Test operations raise proper error without fsspec."""
    if FSSPEC_INSTALLED:
        pytest.skip("fsspec is installed")

    with pytest.raises(MissingDependencyError, match="fsspec"):
        FSSpecBackend("file")  # type: ignore


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_arrow_operations_without_pyarrow(tmp_path: Path) -> None:
    """Test Arrow operations raise proper error without PyArrow."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    if PYARROW_INSTALLED:
        pytest.skip("PyArrow is installed")

    store = FSSpecBackend("file", base_path=str(tmp_path))

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        store.read_arrow_sync("test.parquet")

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        store.write_arrow_sync("test.parquet", None)  # type: ignore

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        list(store.stream_arrow_sync("*.parquet"))


# Tests for file:// URI auto-derive base_path fix


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_file_uri_auto_derives_base_path(tmp_path: Path) -> None:
    """Test that file:// URI automatically derives base_path."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend(f"file://{tmp_path}")

    assert store.base_path == str(tmp_path.resolve())


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_file_uri_with_explicit_base_path_combination(tmp_path: Path) -> None:
    """Test that file:// URI + explicit base_path are combined."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend(f"file://{tmp_path}", base_path="subdir")

    expected_base_path = str((tmp_path / "subdir").resolve())
    assert store.base_path == expected_base_path


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_file_uri_base_path_full_workflow(tmp_path: Path) -> None:
    """Test full read/write workflow with file:// URI auto-derived base_path."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    # Create subdirectory for the test
    subdir = tmp_path / "data"
    subdir.mkdir()

    store = FSSpecBackend(f"file://{tmp_path}", base_path="data")

    # Write and read should work correctly
    test_data = b"test content"
    store.write_bytes_sync("test.bin", test_data)
    result = store.read_bytes_sync("test.bin")

    assert result == test_data
    # Verify file is in the correct location
    assert (subdir / "test.bin").exists()


# Tests for async streaming non-blocking fix


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_stream_read_async_does_not_block_event_loop(tmp_path: Path) -> None:
    """Test that stream_read_async doesn't block the event loop."""
    import asyncio

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    # Write a reasonably sized file
    test_data = b"x" * 100_000
    store.write_bytes_sync("large_file.bin", test_data)

    # Track if concurrent task runs during streaming
    concurrent_task_ran = False

    async def concurrent_task() -> None:
        nonlocal concurrent_task_ran
        await asyncio.sleep(0)
        concurrent_task_ran = True

    async def stream_file() -> bytes:
        chunks = [chunk async for chunk in await store.stream_read_async("large_file.bin", chunk_size=1000)]
        return b"".join(chunks)

    # Run streaming and concurrent task together
    result, _ = await asyncio.gather(stream_file(), concurrent_task())

    assert result == test_data
    assert concurrent_task_ran, "Concurrent task should have run during streaming"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_stream_read_async_respects_chunk_size(tmp_path: Path) -> None:
    """Test that stream_read_async respects the chunk_size parameter."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))

    test_data = b"x" * 10_000
    store.write_bytes_sync("chunked_file.bin", test_data)

    chunk_size = 1000
    chunks = [chunk async for chunk in await store.stream_read_async("chunked_file.bin", chunk_size=chunk_size)]

    # All chunks except possibly the last should be exactly chunk_size
    for chunk in chunks[:-1]:
        assert len(chunk) == chunk_size

    # Reassemble and verify
    assert b"".join(chunks) == test_data


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_stream_read_async_with_file_uri_base_path(tmp_path: Path) -> None:
    """Test async streaming works correctly with file:// URI base_path."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    subdir = tmp_path / "data"
    subdir.mkdir()

    store = FSSpecBackend(f"file://{tmp_path}", base_path="data")

    test_data = b"streaming test data"
    store.write_bytes_sync("stream_test.bin", test_data)

    chunks = [chunk async for chunk in await store.stream_read_async("stream_test.bin")]

    assert b"".join(chunks) == test_data


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
def test_write_sync_overwrite_false_creates_and_rejects_existing(tmp_path: Path, protocol_kind: str) -> None:
    """Verify write_bytes_sync and write_text_sync honor overwrite=False on file and memory protocols."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/fsspec_sync_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)

    store.write_bytes_sync("exclusive.bin", b"first", overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        store.write_bytes_sync("exclusive.bin", b"second", overwrite=False)
    assert store.read_bytes_sync("exclusive.bin") == b"first"

    store.write_text_sync("exclusive.txt", "first", overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        store.write_text_sync("exclusive.txt", "second", overwrite=False)
    assert store.read_text_sync("exclusive.txt") == "first"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
async def test_write_async_overwrite_false_creates_and_rejects_existing(tmp_path: Path, protocol_kind: str) -> None:
    """Verify write_bytes_async and write_text_async honor overwrite=False on file and memory protocols."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/fsspec_async_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)

    await store.write_bytes_async("exclusive.bin", b"first", overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        await store.write_bytes_async("exclusive.bin", b"second", overwrite=False)
    assert await store.read_bytes_async("exclusive.bin") == b"first"

    await store.write_text_async("exclusive.txt", "first", overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        await store.write_text_async("exclusive.txt", "second", overwrite=False)
    assert await store.read_text_async("exclusive.txt") == "first"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_write_bytes_sync_forwards_supported_open_options(tmp_path: Path) -> None:
    """Verify supported fsspec open options such as compression are forwarded."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    store.write_bytes_sync("compressed.bin.gz", b"hello compressed", compression="gzip")

    raw_bytes = (tmp_path / "compressed.bin.gz").read_bytes()
    assert gzip.decompress(raw_bytes) == b"hello compressed"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
def test_write_rejects_mode_and_unknown_kwargs_on_local_and_memory(tmp_path: Path, protocol_kind: str) -> None:
    """Verify mode and unknown kwargs raise TypeError on file and memory protocols."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/fsspec_invalid_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)

    with pytest.raises(TypeError, match="Unsupported keyword argument 'mode'"):
        store.write_bytes_sync("item.bin", b"data", mode="wb")

    with pytest.raises(TypeError, match="Unsupported write keyword argument"):
        store.write_bytes_sync("item.bin", b"data", bogus_option=123)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_write_async_rejects_invalid_kwargs_and_forwards_remote_options(tmp_path: Path) -> None:
    """Verify async writes reject invalid kwargs and remote protocols forward custom open options."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path))
    with pytest.raises(TypeError, match="Unsupported write keyword argument"):
        await store.write_bytes_async("item.bin", b"data", bogus_option=123)

    captured: list[tuple[str, str, dict[str, Any]]] = []

    class _FakeFile:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_: Any) -> None:
            return None

        def write(self, data: bytes) -> int:
            return len(data)

    class _FakeRemoteFS:
        def open(self, path: str, mode: str = "rb", **kwargs: Any) -> _FakeFile:
            captured.append((path, mode, kwargs))
            return _FakeFile()

    remote_store = FSSpecBackend.__new__(FSSpecBackend)
    remote_store.protocol = "s3"
    remote_store.base_path = "my-bucket"
    remote_store._fs_uri = "s3://my-bucket"
    remote_store.fs = _FakeRemoteFS()

    remote_store.write_bytes_sync("obj.bin", b"payload", overwrite=False, acl="private")
    assert captured == [("my-bucket/obj.bin", "xb", {"acl": "private"})]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_write_strategy_and_initial_capabilities(tmp_path: Path) -> None:
    """_fsspec_write_strategy maps protocols cleanly and supports_direct_arrow_write matches strategy capabilities."""
    from sqlspec.exceptions import StorageCapabilityError
    from sqlspec.storage._arrow_payload import StorageFormat
    from sqlspec.storage.backends.fsspec import FSSpecBackend, _fsspec_write_strategy
    from sqlspec.utils.type_guards import supports_direct_stream_write

    expected_map = {
        "file": "local",
        "local": "local",
        "s3": "commit",
        "s3a": "commit",
        "gs": "commit",
        "gcs": "commit",
        "az": "block",
        "abfs": "block",
        "abfss": "block",
        "memory": "staged",
        "dropbox": "staged",
    }
    for proto, expected_strategy in expected_map.items():
        assert _fsspec_write_strategy(proto) == expected_strategy

    mem_store = FSSpecBackend("memory", base_path=f"/cap_{tmp_path.name}")
    file_store = FSSpecBackend(f"file://{tmp_path}")
    assert supports_direct_stream_write(mem_store) is True
    assert supports_direct_stream_write(file_store) is True

    arrow_formats: tuple[StorageFormat, ...] = ("parquet", "arrow-ipc", "csv")
    for fmt in arrow_formats:
        assert mem_store.supports_direct_arrow_write(fmt, overwrite=True) is True
        assert mem_store.supports_direct_arrow_write(fmt, overwrite=False) is False
        assert file_store.supports_direct_arrow_write(fmt, overwrite=True) is True
        assert file_store.supports_direct_arrow_write(fmt, overwrite=False) is True

    assert mem_store.supports_direct_arrow_write("json", overwrite=True) is False
    assert file_store.supports_direct_arrow_write("json", overwrite=True) is False

    with pytest.raises(StorageCapabilityError):
        mem_store.open_write_stream_sync("x.bin", overwrite=False)
    with pytest.raises(StorageCapabilityError):
        mem_store.open_write_stream_async("x.bin", overwrite=False)
    with pytest.raises(TypeError, match="autocommit"):
        file_store.open_write_stream_sync("x.bin", autocommit=True)
    with pytest.raises(TypeError, match="autocommit"):
        file_store.open_write_stream_async("x.bin", autocommit=False)


def _fsspec_stage_entries(store: "FSSpecBackend", directory_or_prefix: str = "") -> list[str]:
    items = store.list_objects_sync(prefix=directory_or_prefix)
    return [item for item in items if ".sqlspec-stage-" in item]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
async def test_fsspec_local_and_staged_streams_round_trip_abort_and_cancel(tmp_path: Path, protocol_kind: str) -> None:
    """FSSpec local and staged write streams publish atomically and preserve existing objects on abort or cancel."""
    import asyncio
    from typing import cast

    from sqlspec.storage.backends.fsspec import FSSpecBackend, _AsyncFsspecSink, _FsspecSink

    base = str(tmp_path) if protocol_kind == "file" else f"/stream_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)

    with store.open_write_stream_sync("nested/sync.bin") as sink:
        assert isinstance(sink, _FsspecSink)
        assert sink.write(b"a") == 1
        assert sink.write(cast("Any", memoryview(b"b"))) == 1
        sink.flush()

    assert store.read_bytes_sync("nested/sync.bin") == b"ab"
    assert _fsspec_stage_entries(store) == []

    async with store.open_write_stream_async("nested/async.bin") as async_sink:
        assert isinstance(async_sink, _AsyncFsspecSink)
        assert await async_sink.write(cast("Any", bytearray(b"a"))) == 1
        assert await async_sink.write(b"b") == 1
        await async_sink.flush()

    assert await store.read_bytes_async("nested/async.bin") == b"ab"
    assert _fsspec_stage_entries(store) == []

    store.write_bytes_sync("existing.bin", b"v1")

    with pytest.raises(RuntimeError, match="abort-sync"), store.open_write_stream_sync("existing.bin") as sink:
        sink.write(b"partial")
        raise RuntimeError("abort-sync")

    assert store.read_bytes_sync("existing.bin") == b"v1"
    assert _fsspec_stage_entries(store) == []

    with pytest.raises(RuntimeError, match="abort-async"):
        async with store.open_write_stream_async("existing.bin") as async_sink:
            await async_sink.write(b"partial-async")
            raise RuntimeError("abort-async")

    assert store.read_bytes_sync("existing.bin") == b"v1"
    assert _fsspec_stage_entries(store) == []

    started = asyncio.Event()
    park = asyncio.Event()

    async def _parked_write() -> None:
        async with store.open_write_stream_async("existing.bin") as async_sink:
            await async_sink.write(b"partial-cancel")
            started.set()
            await park.wait()

    task = asyncio.create_task(_parked_write())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert store.read_bytes_sync("existing.bin") == b"v1"
    assert _fsspec_stage_entries(store) == []


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_fsspec_sink_errors_open_errors_and_cancelled_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_FsspecSink/_AsyncFsspecSink and open errors normalize to StorageOperationFailedError; cancelled open removes stage."""
    import asyncio
    import errno
    import time

    from sqlspec.exceptions import StorageOperationFailedError
    from sqlspec.storage.backends import fsspec as fsspec_mod
    from sqlspec.storage.backends.fsspec import FSSpecBackend, _AsyncFsspecSink, _FsspecSink

    class _FailingDouble:
        closed = False

        def write(self, _data: Any) -> int:
            raise OSError(errno.ENOSPC, "full")

        def flush(self) -> None:
            raise OSError(errno.EIO, "io")

    sync_sink = _FsspecSink(_FailingDouble(), backend="fsspec", path="x")
    with pytest.raises(StorageOperationFailedError):
        sync_sink.write(b"data")
    with pytest.raises(StorageOperationFailedError):
        sync_sink.flush()

    async_sink = _AsyncFsspecSink(_FailingDouble(), backend="fsspec", path="x")
    with pytest.raises(StorageOperationFailedError):
        await async_sink.write(b"data")
    with pytest.raises(StorageOperationFailedError):
        await async_sink.flush()

    file_store = FSSpecBackend(f"file://{tmp_path}")
    file_store.write_bytes_sync("blocked", b"regular-file")
    with pytest.raises(StorageOperationFailedError), file_store.open_write_stream_sync("blocked/x.bin"):
        pass
    with pytest.raises(StorageOperationFailedError):
        async with file_store.open_write_stream_async("blocked/x.bin"):
            pass

    orig_open_stage = fsspec_mod._open_local_stage
    entered_open = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _delayed_open(destination: Path) -> Any:
        result = orig_open_stage(destination)
        loop.call_soon_threadsafe(entered_open.set)
        time.sleep(0.05)
        return result

    monkeypatch.setattr(fsspec_mod, "_open_local_stage", _delayed_open)

    async def _open_then_cancel() -> None:
        async with file_store.open_write_stream_async("cancel_open.bin") as s:
            await s.write(b"x")

    cancel_task = asyncio.create_task(_open_then_cancel())
    await entered_open.wait()
    cancel_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancel_task

    assert not file_store.exists_sync("cancel_open.bin")
    assert _fsspec_stage_entries(file_store) == []


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
async def test_fsspec_commit_and_block_strategies_and_conflict_mapping() -> None:
    """FSSpec commit (s3/gs) and block (az) strategies commit, discard on abort/error, map conflicts, and clear fs.transaction.files."""
    from collections import deque
    from collections.abc import Callable

    from sqlspec.exceptions import StorageOperationFailedError
    from sqlspec.storage._arrow_payload import StorageFormat
    from sqlspec.storage.backends.fsspec import FSSpecBackend, _forget_transaction_file

    class _TxHolder:
        def __init__(self) -> None:
            self.files: deque[Any] = deque()

    class _CommitFileDouble:
        def __init__(self, *, commit_exc: Exception | None = None) -> None:
            self.calls: list[str] = []
            self.closed = False
            self._commit_exc = commit_exc

        def write(self, data: bytes) -> int:
            self.calls.append(f"write:{len(data)}")
            return len(data)

        def close(self) -> None:
            self.calls.append("close")
            self.closed = True

        def commit(self) -> None:
            self.calls.append("commit")
            if self._commit_exc is not None:
                raise self._commit_exc

        def discard(self) -> None:
            self.calls.append("discard")

    class _CommitFSDouble:
        def __init__(self, factory: Callable[[], _CommitFileDouble]) -> None:
            self.transaction = _TxHolder()
            self._factory = factory
            self.opened: list[tuple[str, str, dict[str, Any], _CommitFileDouble]] = []

        def open(self, path: str, mode: str = "rb", **kwargs: Any) -> _CommitFileDouble:
            f = self._factory()
            if kwargs.get("autocommit") is False:
                self.transaction.files.append(f)
            self.opened.append((path, mode, kwargs, f))
            return f

    def _make_remote_store(protocol: str, fs_double: Any) -> FSSpecBackend:
        st = FSSpecBackend.__new__(FSSpecBackend)
        st.protocol = protocol
        st.base_path = "bucket"
        st._fs_uri = f"{protocol}://bucket"
        st.fs = fs_double
        return st

    s3_fs = _CommitFSDouble(_CommitFileDouble)
    s3_store = _make_remote_store("s3", s3_fs)
    formats: tuple[StorageFormat, ...] = ("parquet", "arrow-ipc", "csv")
    for fmt in formats:
        assert s3_store.supports_direct_arrow_write(fmt, overwrite=True) is True
        assert s3_store.supports_direct_arrow_write(fmt, overwrite=False) is True

    with s3_store.open_write_stream_sync("ok.parquet", overwrite=True) as sink:
        assert len(s3_fs.transaction.files) == 0
        sink.write(b"abc")
    path_0, mode_0, kw_0, file_0 = s3_fs.opened[0]
    assert path_0 == "bucket/ok.parquet"
    assert mode_0 == "wb"
    assert kw_0 == {"autocommit": False}
    assert file_0.calls == ["write:3", "close", "commit"]
    assert len(s3_fs.transaction.files) == 0

    with pytest.raises(RuntimeError, match="caller-abort"), s3_store.open_write_stream_sync("abort.parquet") as sink:
        sink.write(b"xyz")
        raise RuntimeError("caller-abort")
    file_1 = s3_fs.opened[1][3]
    assert file_1.calls == ["write:3", "discard"]
    assert file_1.closed is True
    assert len(s3_fs.transaction.files) == 0

    with pytest.raises(RuntimeError, match="async-abort"):
        async with s3_store.open_write_stream_async("abort_async.parquet", overwrite=False) as async_sink:
            await async_sink.write(b"xy")
            raise RuntimeError("async-abort")
    _, mode_2, _, file_2 = s3_fs.opened[2]
    assert mode_2 == "xb"
    assert file_2.calls == ["write:2", "discard"]
    assert file_2.closed is True
    assert len(s3_fs.transaction.files) == 0

    fail_commit_fs = _CommitFSDouble(lambda: _CommitFileDouble(commit_exc=OSError(5, "io")))
    fail_commit_store = _make_remote_store("s3", fail_commit_fs)
    with pytest.raises(StorageOperationFailedError), fail_commit_store.open_write_stream_sync("fail.parquet") as sink:
        sink.write(b"123")
    fail_file = fail_commit_fs.opened[0][3]
    assert fail_file.calls == ["write:3", "close", "commit", "discard"]
    assert fail_file.closed is True

    class _ClientErrorLike(Exception):
        def __init__(self) -> None:
            super().__init__("PreconditionFailed")
            self.response = {"Error": {"Code": "PreconditionFailed"}}

    def _s3_precondition_file() -> _CommitFileDouble:
        outer = OSError(22, "PreconditionFailed")
        outer.__cause__ = _ClientErrorLike()
        return _CommitFileDouble(commit_exc=outer)

    conflict_s3_fs = _CommitFSDouble(_s3_precondition_file)
    conflict_s3_store = _make_remote_store("s3", conflict_s3_fs)
    with (
        pytest.raises(FileExistsInStorageError),
        conflict_s3_store.open_write_stream_sync("dup.parquet", overwrite=False) as sink,
    ):
        sink.write(b"dup")
    assert "discard" in conflict_s3_fs.opened[0][3].calls
    assert conflict_s3_fs.opened[0][3].closed is True

    gcs_conflict_fs = _CommitFSDouble(lambda: _CommitFileDouble(commit_exc=FileExistsError("bucket/dup_gcs.parquet")))
    gcs_store = _make_remote_store("gs", gcs_conflict_fs)
    with pytest.raises(FileExistsInStorageError):
        async with gcs_store.open_write_stream_async("dup_gcs.parquet", overwrite=False) as async_sink:
            await async_sink.write(b"dup")
    assert "discard" in gcs_conflict_fs.opened[0][3].calls
    assert gcs_conflict_fs.opened[0][3].closed is True

    class _BlockFileDouble:
        def __init__(self) -> None:
            self.forced = False
            self.closed = False
            self.close_forced_snapshots: list[bool] = []

        def write(self, data: bytes) -> int:
            return len(data)

        def close(self) -> None:
            self.close_forced_snapshots.append(self.forced)
            self.closed = True

    class _BlockFSDouble:
        def __init__(self) -> None:
            self.opened: list[tuple[str, str, _BlockFileDouble]] = []

        def open(self, path: str, mode: str = "rb", **_kwargs: Any) -> _BlockFileDouble:
            f = _BlockFileDouble()
            self.opened.append((path, mode, f))
            return f

    az_fs = _BlockFSDouble()
    az_store = _make_remote_store("az", az_fs)
    assert az_store.supports_direct_arrow_write("parquet", overwrite=True) is True
    assert az_store.supports_direct_arrow_write("parquet", overwrite=False) is True

    with az_store.open_write_stream_sync("ok_az.parquet", overwrite=False) as sink:
        sink.write(b"123")
    assert az_fs.opened[0][1] == "xb"
    assert az_fs.opened[0][2].close_forced_snapshots == [False]

    with pytest.raises(RuntimeError, match="az-abort"), az_store.open_write_stream_sync("bad_az.parquet") as sink:
        sink.write(b"123")
        raise RuntimeError("az-abort")
    assert az_fs.opened[1][2].forced is True
    assert az_fs.opened[1][2].close_forced_snapshots == [True]

    class _FlakyTxFiles:
        def __init__(self) -> None:
            self.attempts = 0
            self.items = ["sentinel"]

        def remove(self, item: Any) -> None:
            self.attempts += 1
            if self.attempts == 1:
                raise IndexError("concurrent deque mutation")
            self.items.remove(item)

    class _FlakyTxHolder:
        def __init__(self) -> None:
            self.files = _FlakyTxFiles()

    class _FlakyTxFS:
        def __init__(self) -> None:
            self.transaction = _FlakyTxHolder()

    flaky_fs = _FlakyTxFS()
    _forget_transaction_file(flaky_fs, "sentinel")
    assert flaky_fs.transaction.files.items == []
    assert flaky_fs.transaction.files.attempts == 2
    _forget_transaction_file(flaky_fs, "missing")


@pytest.mark.skipif(not FSSPEC_INSTALLED or not PYARROW_INSTALLED, reason="fsspec or pyarrow missing")
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
async def test_fsspec_write_arrow_parity_formats_overwrite_and_failure_preservation(
    tmp_path: Path, protocol_kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FSSpecBackend.write_arrow_* supports parquet/arrow-ipc/csv, overwrite=False, single telemetry event, and atomic failure preservation."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from sqlspec.exceptions import StorageCapabilityError, StorageOperationFailedError
    from sqlspec.storage._arrow_payload import StorageFormat, decode_arrow_payload
    from sqlspec.storage.backends import fsspec as fsspec_mod
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/arrow_parity_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)

    events: list[tuple[str, dict[str, Any]]] = []
    orig_log = fsspec_mod.log_storage_event

    def _capture_log(event_name: str, **fields: Any) -> None:
        events.append((event_name, fields))
        orig_log(event_name, **fields)

    monkeypatch.setattr(fsspec_mod, "log_storage_event", _capture_log)

    table = pa.table({"id": [1, 2, 3], "name": ["x", "y", "z"]})
    formats: tuple[StorageFormat, ...] = ("parquet", "arrow-ipc", "csv")

    for fmt in formats:
        events.clear()
        sync_key = f"sync_item.{fmt}"
        store.write_arrow_sync(sync_key, table, format_hint=fmt)
        write_events = [e for e in events if e[0] == "storage.write"]
        assert len(write_events) == 1
        assert write_events[0][1]["operation"] == "write_arrow"
        decoded_sync = decode_arrow_payload(store.read_bytes_sync(sync_key), fmt)
        assert decoded_sync.to_pylist() == table.to_pylist()

        events.clear()
        async_key = f"async_item.{fmt}"
        await store.write_arrow_async(async_key, table, format_hint=fmt)
        async_write_events = [e for e in events if e[0] == "storage.write"]
        assert len(async_write_events) == 1
        assert async_write_events[0][1]["operation"] == "write_arrow"
        decoded_async = decode_arrow_payload(await store.read_bytes_async(async_key), fmt)
        assert decoded_async.to_pylist() == table.to_pylist()

    other_table = pa.table({"id": [99], "name": ["other"]})
    store.write_arrow_sync("create_only_sync.parquet", table, overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        store.write_arrow_sync("create_only_sync.parquet", other_table, overwrite=False)
    assert store.read_arrow_sync("create_only_sync.parquet").to_pylist() == table.to_pylist()

    await store.write_arrow_async("create_only_async.parquet", table, overwrite=False)
    with pytest.raises(FileExistsInStorageError):
        await store.write_arrow_async("create_only_async.parquet", other_table, overwrite=False)
    assert (await store.read_arrow_async("create_only_async.parquet")).to_pylist() == table.to_pylist()

    store.write_arrow_sync("zstd.parquet", table, write_options={"compression": "zstd"})
    zstd_meta = pq.read_metadata(pa.BufferReader(store.read_bytes_sync("zstd.parquet")))
    assert zstd_meta.row_group(0).column(0).compression == "ZSTD"

    store.write_arrow_sync("default_comp.parquet", table)
    default_meta = pq.read_metadata(pa.BufferReader(store.read_bytes_sync("default_comp.parquet")))
    assert default_meta.row_group(0).column(0).compression == "SNAPPY"

    with pytest.raises(TypeError):
        store.write_arrow_sync("bad_opt.parquet", table, unknown_parquet_kwarg=123)
    with pytest.raises(TypeError):
        await store.write_arrow_async("bad_opt.parquet", table, unknown_parquet_kwarg=123)

    with pytest.raises(StorageCapabilityError):
        store.write_arrow_sync("bad_fmt.json", table, format_hint="json")
    assert not store.exists_sync("bad_fmt.json")

    sparse_union = pa.UnionArray.from_sparse(pa.array([0, 1], type=pa.int8()), [pa.array([1, 2]), pa.array(["a", "b"])])
    bad_table = pa.table({"u": sparse_union})

    store.write_bytes_sync("seeded.parquet", b"original-bytes")
    with pytest.raises(StorageOperationFailedError):
        store.write_arrow_sync("seeded.parquet", bad_table, format_hint="parquet")
    assert store.read_bytes_sync("seeded.parquet") == b"original-bytes"
    assert _fsspec_stage_entries(store) == []

    with pytest.raises(StorageOperationFailedError):
        await store.write_arrow_async("seeded.parquet", bad_table, format_hint="parquet")
    assert store.read_bytes_sync("seeded.parquet") == b"original-bytes"
    assert _fsspec_stage_entries(store) == []


def _delete_layout(root: Path) -> None:
    (root / "a").mkdir()
    (root / "a" / "f.txt").write_text("x")
    (root / "keep.txt").write_text("k")


def test_fsspec_file_root_refused_even_recursive(tmp_path: Path) -> None:
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    _delete_layout(tmp_path)
    backend = FSSpecBackend(f"file://{tmp_path}")

    with pytest.raises(StorageOperationFailedError):
        backend.delete_sync(".", recursive=True)

    assert (tmp_path / "keep.txt").exists()


def test_fsspec_local_protocol_root_refused_even_recursive(tmp_path: Path) -> None:
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    _delete_layout(tmp_path)
    backend = FSSpecBackend(f"local://{tmp_path}")

    with pytest.raises(StorageOperationFailedError):
        backend.delete_sync(".", recursive=True)
    with pytest.raises(StorageOperationFailedError):
        backend.delete_sync("a")

    assert (tmp_path / "keep.txt").exists()
    assert (tmp_path / "a" / "f.txt").exists()


def test_fsspec_file_directory_requires_recursive(tmp_path: Path) -> None:
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    _delete_layout(tmp_path)
    backend = FSSpecBackend(f"file://{tmp_path}")

    with pytest.raises(StorageOperationFailedError):
        backend.delete_sync("a")
    assert (tmp_path / "a" / "f.txt").exists()

    backend.delete_sync("a", recursive=True)
    assert not (tmp_path / "a").exists()


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_prefers_cat_file_and_rm_file_for_glob_chars() -> None:
    """Single-object read_bytes_sync and non-recursive delete_sync prefer cat_file/rm_file over globbing cat/rm."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    calls: list[tuple[str, str]] = []

    class _FakeFS:
        protocol = "memory"

        def cat_file(self, path: str, **_kwargs: Any) -> bytes:
            calls.append(("cat_file", path))
            return b"ok"

        def cat(self, path: str, **_kwargs: Any) -> bytes:
            calls.append(("cat", path))
            return b"glob"

        def rm_file(self, path: str, **_kwargs: Any) -> None:
            calls.append(("rm_file", path))

        def rm(self, path: str, *, recursive: bool = False, **_kwargs: Any) -> None:
            calls.append((f"rm:{recursive}", path))

        def unstrip_protocol(self, path: str) -> str:
            return path

    backend = FSSpecBackend("memory://globtest")
    backend.write_bytes_sync("dir/[meta].bin", b"real")
    assert backend.read_bytes_sync("dir/[meta].bin") == b"real"
    backend.delete_sync("dir/[meta].bin")

    backend.fs = _FakeFS()
    assert backend.read_bytes_sync("dir/[meta].bin") == b"ok"
    backend.delete_sync("dir/[meta].bin")
    backend.delete_sync("dir", recursive=True)

    assert calls == [("cat_file", "dir/[meta].bin"), ("rm_file", "dir/[meta].bin"), ("rm:True", "dir")]


async def _call_store(store: "FSSpecBackend", operation: str, use_async: bool, *args: Any, **kwargs: Any) -> Any:
    """Invoke ``<operation>_async`` or ``<operation>_sync`` on ``store``."""
    if use_async:
        return await getattr(store, f"{operation}_async")(*args, **kwargs)
    return getattr(store, f"{operation}_sync")(*args, **kwargs)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
@pytest.mark.parametrize("key", ["t/[ab].bin", "t/*.bin", "t/?.bin"], ids=["brackets", "star", "question"])
async def test_fsspec_copy_move_delete_treat_glob_characters_literally(
    tmp_path: Path, protocol_kind: str, key: str, use_async: bool
) -> None:
    """Copy, move, and delete act on the one literal key and leave glob-matching siblings alone."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/literal_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)
    store.write_bytes_sync("t/a.bin", b"sibling-a")
    store.write_bytes_sync("t/b.bin", b"sibling-b")
    store.write_bytes_sync(key, b"literal")
    siblings = {"t/a.bin": b"sibling-a", "t/b.bin": b"sibling-b"}
    if protocol_kind == "file":
        (tmp_path / "out").mkdir()

    await _call_store(store, "copy", use_async, key, "out/copy.bin")
    assert store.read_bytes_sync("out/copy.bin") == b"literal"
    assert len(store.list_objects_sync("out")) == 1

    await _call_store(store, "move", use_async, key, key)
    assert store.read_bytes_sync(key) == b"literal"

    await _call_store(store, "move", use_async, key, "out/moved.bin")
    assert store.read_bytes_sync("out/moved.bin") == b"literal"
    assert not store.exists_sync(key)
    assert {name: store.read_bytes_sync(name) for name in siblings} == siblings

    store.write_bytes_sync(key, b"literal")
    await _call_store(store, "delete", use_async, key)
    assert not store.exists_sync(key)
    assert {name: store.read_bytes_sync(name) for name in siblings} == siblings


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("protocol_kind", ["file", "memory"])
@pytest.mark.parametrize("prefix", ["tenants/*", "tenants/[to]??", "tenants/?ne"], ids=["star", "brackets", "question"])
async def test_fsspec_recursive_delete_treats_glob_characters_literally(
    tmp_path: Path, protocol_kind: str, prefix: str, use_async: bool
) -> None:
    """Recursive delete removes only the literal prefix, not the prefixes its glob characters would match."""
    from sqlspec.exceptions import FileNotFoundInStorageError
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    base = str(tmp_path) if protocol_kind == "file" else f"/literal_tree_{tmp_path.name}"
    store = FSSpecBackend(protocol_kind, base_path=base)
    store.write_bytes_sync("tenants/one/data.bin", b"one")
    store.write_bytes_sync("tenants/two/nested/data.bin", b"two")
    store.write_bytes_sync(f"{prefix}/data.bin", b"literal")
    store.write_bytes_sync(f"{prefix}/nested/data.bin", b"literal-nested")

    await _call_store(store, "delete", use_async, prefix, recursive=True)

    assert not store.exists_sync(prefix)
    assert store.read_bytes_sync("tenants/one/data.bin") == b"one"
    assert store.read_bytes_sync("tenants/two/nested/data.bin") == b"two"
    assert len(store.list_objects_sync("tenants")) == 2
    if protocol_kind == "memory":
        with pytest.raises(FileNotFoundInStorageError):
            await _call_store(store, "delete", use_async, prefix, recursive=True)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_recursive_delete_handles_find_returning_a_list(tmp_path: Path) -> None:
    """Recursive delete of a literal key works on a filesystem whose ``find`` lists a single file as a list."""
    from fsspec.implementations.memory import MemoryFileSystem

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    class _ListFindFileSystem(MemoryFileSystem):  # type: ignore[misc]
        def find(self, path: str, *args: Any, **kwargs: Any) -> Any:
            found = super().find(path, *args, **kwargs)
            return list(found) if self.isfile(path) else found

    store = FSSpecBackend("memory", base_path=f"/list_find_{tmp_path.name}")
    store.fs = _ListFindFileSystem()
    store.write_bytes_sync("exports/report[2026].parquet", b"report")
    store.write_bytes_sync("exports/report2.parquet", b"sibling")

    store.delete_sync("exports/report[2026].parquet", recursive=True)

    assert not store.exists_sync("exports/report[2026].parquet")
    assert store.read_bytes_sync("exports/report2.parquet") == b"sibling"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_delete_and_move_fall_back_to_rm_without_rm_file(tmp_path: Path) -> None:
    """Delete and move work on a filesystem that implements ``rm`` but not ``rm_file``."""
    from fsspec.implementations.memory import MemoryFileSystem

    from sqlspec.storage.backends.fsspec import FSSpecBackend

    class _RmOnlyFileSystem(MemoryFileSystem):  # type: ignore[misc]
        def rm_file(self, path: str) -> None:
            raise NotImplementedError

        def rm(self, path: Any, recursive: bool = False, maxdepth: "int | None" = None) -> None:
            self._rm(path)

    store = FSSpecBackend("memory", base_path=f"/rm_only_{tmp_path.name}")
    store.fs = _RmOnlyFileSystem()
    store.write_bytes_sync("plain.bin", b"plain")
    store.write_bytes_sync("glob[1].bin", b"glob")

    store.delete_sync("plain.bin")
    assert not store.exists_sync("plain.bin")

    store.move_sync("glob[1].bin", "moved.bin")
    assert store.read_bytes_sync("moved.bin") == b"glob"
    assert not store.exists_sync("glob[1].bin")


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_staged_stream_publishes_under_prefix_with_glob_characters(tmp_path: Path) -> None:
    """A staged write stream publishes to a destination whose parent prefix contains glob characters."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("memory", base_path=f"/staged_glob_{tmp_path.name}")
    store.write_bytes_sync("part/a/keep.bin", b"keep")

    with store.open_write_stream_sync("part/[ab]/out.bin") as sink:
        sink.write(b"payload")

    assert store.read_bytes_sync("part/[ab]/out.bin") == b"payload"
    assert store.read_bytes_sync("part/a/keep.bin") == b"keep"
    assert _fsspec_stage_entries(store) == []


class _StubRemoteListingFS:
    """Minimal fsspec-like filesystem returning raw prefixed keys for listing tests."""

    def __init__(
        self,
        protocol: str,
        objects: dict[str, bytes],
        *,
        find_results: list[str],
        ls_results: list[str] | None = None,
        glob_results: list[str] | None = None,
        root_marker: str = "",
    ) -> None:
        self.protocol = protocol
        self.root_marker = root_marker
        self._objects = objects
        self._find_results = find_results
        self._ls_results = find_results if ls_results is None else ls_results
        self._glob_results = find_results if glob_results is None else glob_results
        self.read_paths: list[str] = []
        self.glob_calls: list[str] = []

    def find(self, path: str, **kwargs: Any) -> list[str]:
        _ = (path, kwargs)
        return list(self._find_results)

    def ls(self, path: str, detail: bool = False, **kwargs: Any) -> list[str]:
        _ = (path, detail, kwargs)
        return list(self._ls_results)

    def glob(self, pattern: str, **kwargs: Any) -> list[str]:
        _ = kwargs
        self.glob_calls.append(pattern)
        return list(self._glob_results)

    def cat_file(self, path: str, **kwargs: Any) -> bytes:
        _ = kwargs
        self.read_paths.append(path)
        if path not in self._objects:
            raise FileNotFoundError(path)
        return self._objects[path]

    def unstrip_protocol(self, name: str) -> str:
        return f"{self.protocol}://{name}"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize(
    "base_template",
    ["{root}", "/{root}", "{root}/", "{root}/sub"],
    ids=["bare", "leading-slash", "trailing-slash", "nested"],
)
async def test_fsspec_memory_listing_and_glob_round_trip_with_base_path(base_template: str) -> None:
    """Memory FSSpecBackend strips base_path and leading slashes across sync/async listing and glob."""
    root = f"rel_{uuid4().hex}"
    base_path = base_template.format(root=root)
    store = FSSpecBackend("memory", base_path=base_path)
    clean_base = base_path.strip("/")
    sibling_key = f"{clean_base}-other/x.json"
    repeated_key = f"{clean_base}/repeat.json"
    try:
        store.write_text_sync("dir/a.json", "alpha")
        store.write_text_sync("top.json", "top")
        store.write_text_sync(repeated_key, "repeat")
        store.fs.pipe(sibling_key, b"sibling")

        expected_all = sorted(["dir/a.json", "top.json", repeated_key])
        assert store.list_objects_sync() == expected_all
        assert await store.list_objects_async() == expected_all
        assert store.list_objects_sync(recursive=False) == ["top.json"]
        assert store.list_objects_sync("dir/") == ["dir/a.json"]
        assert await store.list_objects_async("dir/") == ["dir/a.json"]
        assert store.glob_sync("*.json") == ["top.json"]
        assert store.glob_sync("dir/*.json") == ["dir/a.json"]
        assert store.glob_sync("**/*.json") == expected_all
        assert "" not in store.list_objects_sync(withdirs=True)
        assert "" not in store.glob_sync("**")

        listed_key = store.list_objects_sync("dir/")[0]
        assert store.read_text_sync(listed_key) == "alpha"
        assert await store.read_text_async(listed_key) == "alpha"
        assert store.read_text_sync(repeated_key) == "repeat"
        assert store.resolve_uri(listed_key) == f"memory://{store.base_path}/dir/a.json"
    finally:
        with contextlib.suppress(FileNotFoundError):
            store.fs.rm(root, recursive=True)
        with contextlib.suppress(FileNotFoundError):
            store.fs.rm(f"{clean_base}-other", recursive=True)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("base_path", ["", "/"], ids=["empty", "slash"])
async def test_fsspec_memory_listing_and_glob_round_trip_without_base_path(base_path: str) -> None:
    """Memory FSSpecBackend with empty or slash base_path strips the leading root-marker slash."""
    prefix = f"rel_empty_{uuid4().hex}"
    store = FSSpecBackend("memory", base_path=base_path)
    key = f"{prefix}/a.json"
    nested_key = f"{prefix}/sub/b.json"
    try:
        store.write_text_sync(key, "alpha")
        store.write_text_sync(nested_key, "beta")

        assert store.list_objects_sync(f"{prefix}/") == [key, nested_key]
        assert await store.list_objects_async(f"{prefix}/") == [key, nested_key]
        assert store.list_objects_sync(f"{prefix}/", recursive=False) == [key]
        assert store.glob_sync(f"{prefix}/*.json") == [key]

        assert store.read_text_sync(key) == "alpha"
        assert await store.read_text_async(nested_key) == "beta"
        assert store.resolve_uri(key) == f"memory://{key}"
    finally:
        with contextlib.suppress(FileNotFoundError):
            store.fs.rm(prefix, recursive=True)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize(
    ("uri", "explicit_base", "expected_base"),
    [
        ("s3://my-bucket", "", "my-bucket"),
        ("gs://my-bucket", "", "my-bucket"),
        ("gcs://my-bucket/prefix", "", "my-bucket/prefix"),
        ("az://my-container", "tenant", "my-container/tenant"),
        ("gs://my-bucket/prefix/", "tenant/", "my-bucket/prefix/tenant"),
    ],
    ids=["s3-bucket", "gs-bucket", "gcs-uri-prefix", "az-base-path", "gs-uri-and-base"],
)
async def test_fsspec_cloud_listing_and_glob_strip_bucket_and_base_path(
    monkeypatch: pytest.MonkeyPatch, uri: str, explicit_base: str, expected_base: str
) -> None:
    """Cloud FSSpecBackend strips derived bucket and base_path prefixes once and omits root or sibling entries."""
    protocol = uri.split("://", maxsplit=1)[0]
    repeated_rel = f"{expected_base}/repeat.json"
    objects = {f"{expected_base}/dir/a.json": b'{"ok": true}', f"{expected_base}/{repeated_rel}": b'{"repeat": true}'}
    raw_entries = [
        expected_base,
        f"{expected_base}/",
        f"{expected_base}-other/skip.json",
        f"{expected_base}/dir/a.json",
        f"{expected_base}/{repeated_rel}",
    ]
    stub = _StubRemoteListingFS(protocol, objects, find_results=raw_entries, glob_results=raw_entries)
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)

    kwargs = {"base_path": explicit_base} if explicit_base else {}
    store = FSSpecBackend(uri, **kwargs)

    expected_keys = sorted(["dir/a.json", repeated_rel])
    assert store.list_objects_sync() == expected_keys
    assert await store.list_objects_async() == expected_keys
    assert store.list_objects_sync(recursive=False) == expected_keys
    assert store.glob_sync("**/*.json") == expected_keys

    assert store.read_bytes_sync("dir/a.json") == b'{"ok": true}'
    assert store.read_bytes_sync(repeated_rel) == b'{"repeat": true}'
    assert store.resolve_uri("dir/a.json") == f"{protocol}://{expected_base}/dir/a.json"
    assert stub.read_paths == [f"{expected_base}/dir/a.json", f"{expected_base}/{repeated_rel}"]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("scheme", ["file", "local"])
def test_fsspec_local_listing_preserves_in_root_symlink_and_omits_root(tmp_path: Path, scheme: str) -> None:
    """Local FSSpecBackend returns relative POSIX keys, preserves in-root symlink names, and omits the root."""
    real_root = tmp_path / "real"
    (real_root / "dir").mkdir(parents=True)
    (real_root / "dir" / "a.json").write_text("ok", encoding="utf-8")
    (real_root / "top.json").write_text("top", encoding="utf-8")
    (real_root / "link.json").symlink_to(real_root / "top.json")
    linked_root = tmp_path / "linked"
    linked_root.symlink_to(real_root)

    store = FSSpecBackend(f"{scheme}://{linked_root}")

    assert store.list_objects_sync() == ["dir/a.json", "link.json", "top.json"]
    assert store.list_objects_sync(withdirs=True) == ["dir", "dir/a.json", "link.json", "top.json"]
    assert store.glob_sync("**") == ["dir/a.json", "link.json", "top.json"]
    assert store.glob_sync("*.json") == ["link.json", "top.json"]
    assert store.read_text_sync("link.json") == "top"
    assert store.read_text_sync("dir/a.json") == "ok"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_glob_empty_pattern_returns_empty_without_calling_fs(monkeypatch: pytest.MonkeyPatch) -> None:
    """FSSpecBackend.glob_sync returns [] on an empty pattern without invoking the filesystem."""
    stub = _StubRemoteListingFS("gs", {}, find_results=["my-bucket"])
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)

    store = FSSpecBackend("gs://my-bucket")

    assert store.glob_sync("") == []
    assert stub.glob_calls == []


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize(
    ("base_path", "expected_key"),
    [("", "/srv/data/a.txt"), ("/srv/data", "a.txt")],
    ids=["empty-base-keeps-absolute", "configured-base-strips"],
)
def test_fsspec_empty_root_marker_preserves_leading_slash_without_base_path(
    monkeypatch: pytest.MonkeyPatch, base_path: str, expected_key: str
) -> None:
    """Filesystems with an empty root_marker keep leading slashes only when base_path is empty."""
    stub = _StubRemoteListingFS(
        "sftp", {"/srv/data/a.txt": b"payload"}, find_results=["/srv/data/a.txt"], root_marker=""
    )
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)

    store = FSSpecBackend("sftp", base_path=base_path)
    listed = store.list_objects_sync("/srv/data" if not base_path else "")

    assert listed == [expected_key]
    assert store.glob_sync("/srv/data/*.txt" if not base_path else "*.txt") == [expected_key]
    assert store.read_bytes_sync(listed[0]) == b"payload"
    assert stub.read_paths == ["/srv/data/a.txt"]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize(
    ("uri", "expected_base"),
    [
        ("s3://bucket/prefix", "bucket/prefix"),
        ("s3a://bucket/prefix", "bucket/prefix"),
        ("gs://bucket/prefix", "bucket/prefix"),
        ("gcs://bucket/prefix", "bucket/prefix"),
        ("az://container/path", "container/path"),
        ("abfs://container@account.dfs.core.windows.net/path", "container@account.dfs.core.windows.net/path"),
        ("abfss://container@account.dfs.core.windows.net/path/", "container@account.dfs.core.windows.net/path"),
    ],
)
def test_fsspec_object_store_protocols_derive_base_path(
    monkeypatch: pytest.MonkeyPatch, uri: str, expected_base: str
) -> None:
    """All supported object-store schemes derive base_path from netloc and path."""
    protocol = uri.split("://", maxsplit=1)[0]
    stub = _StubRemoteListingFS(protocol, {}, find_results=[])
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)

    store = FSSpecBackend(uri)

    assert store.base_path == expected_base


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize(
    ("ls_entries", "expected"),
    [
        (
            [
                {"name": "bucket/file.json", "type": "file"},
                {"name": "bucket/subdir", "type": "directory"},
                {"name": "bucket/link.json", "type": "other"},
            ],
            ["file.json", "link.json"],
        ),
        (["bucket/file.json", "bucket/other.json"], ["file.json", "other.json"]),
    ],
    ids=["detail-dicts", "string-fallback"],
)
def test_fsspec_list_objects_non_recursive_filters_directories(
    monkeypatch: pytest.MonkeyPatch, ls_entries: list[Any], expected: list[str]
) -> None:
    """list_objects_sync(recursive=False) requests detail=True, drops directories, and supports string fallbacks."""
    seen_detail: list[bool] = []

    class _DetailStubFS(_StubRemoteListingFS):
        def ls(self, path: str, detail: bool = False, **kwargs: Any) -> Any:
            _ = (path, kwargs)
            seen_detail.append(detail)
            return list(ls_entries)

    stub = _DetailStubFS("s3", {}, find_results=[])
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)
    store = FSSpecBackend("s3://bucket")

    assert store.list_objects_sync(recursive=False) == expected
    assert seen_detail == [True]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("strategy", ["local", "staged"])
def test_fsspec_close_and_publish_raises_when_stage_missing(strategy: Any) -> None:
    """_close_and_publish_fsspec_stream raises RuntimeError instead of asserting when stage is None."""
    from sqlspec.storage.backends.fsspec import _close_and_publish_fsspec_stream

    with pytest.raises(RuntimeError, match="Missing"):
        _close_and_publish_fsspec_stream(strategy, object(), None, object(), "dest.bin", overwrite=True)


_GCSFS_404_PAYLOAD = (
    '{ "code": 404, "message": "The specified key does not exist.", "errors": [ { "reason": "notFound" } ] }'
)
_GCSFS_403_PAYLOAD = '{ "code": 403, "message": "Forbidden", "errors": [ { "reason": "forbidden" } ] }'


class _FakeGcsBatchDeleteFS:
    """Minimal fsspec double simulating gcsfs batch rm 404 OSError behavior."""

    protocol = "gs"
    root_marker = ""

    def __init__(self, initial_keys: set[str], *, forbidden_keys: set[str] | None = None) -> None:
        self.keys = set(initial_keys)
        self.forbidden_keys = set(forbidden_keys or ())
        self.rm_calls: list[tuple[Any, bool]] = []
        self.rm_file_calls: list[str] = []

    def rm(self, path: Any, *, recursive: bool = False, **_kwargs: Any) -> None:
        self.rm_calls.append((path, recursive))
        if isinstance(path, list):
            missing = [item for item in path if item not in self.keys]
            if missing:
                if path[0] in self.keys and path[0] not in self.forbidden_keys:
                    self.keys.discard(path[0])
                raise OSError(_GCSFS_404_PAYLOAD)
            for item in path:
                if item in self.forbidden_keys:
                    raise OSError(_GCSFS_403_PAYLOAD)
                self.keys.discard(item)
            return
        if recursive:
            prefix = f"{str(path).rstrip('/')}/"
            matches = sorted(item for item in self.keys if item == path or item.startswith(prefix))
            if not matches:
                raise OSError(_GCSFS_404_PAYLOAD)
            if matches[0] not in self.forbidden_keys:
                self.keys.discard(matches[0])
            raise OSError(_GCSFS_404_PAYLOAD)
        self.rm_file(str(path))

    def rm_file(self, path: str, **_kwargs: Any) -> None:
        self.rm_file_calls.append(path)
        if path in self.forbidden_keys:
            raise OSError(_GCSFS_403_PAYLOAD)
        if path not in self.keys:
            raise FileNotFoundError(path)
        self.keys.discard(path)

    def find(self, path: str, withdirs: bool = False, detail: bool = False, **_kwargs: Any) -> Any:
        _ = withdirs
        prefix = f"{str(path).rstrip('/')}/"
        matches = sorted(item for item in self.keys if item == path or item.startswith(prefix))
        if detail:
            return {item: {"name": item, "type": "file"} for item in matches}
        return matches

    def unstrip_protocol(self, path: str) -> str:
        return f"gs://{path}"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_fsspec_delete_missing_ok_and_gcsfs_404_normalization(
    monkeypatch: pytest.MonkeyPatch, use_async: bool
) -> None:
    """Single and recursive deletes normalize gcsfs 404 OSErrors and fall back per-key when missing_ok=True."""
    stub = _FakeGcsBatchDeleteFS({"bucket/runs/job-1/a.parquet", "bucket/runs/job-1/b.parquet", "bucket/keep.parquet"})
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)
    store = FSSpecBackend("gs://bucket")

    with pytest.raises(FileNotFoundInStorageError):
        await _call_store(store, "delete", use_async, "runs/missing.parquet")

    await _call_store(store, "delete", use_async, "runs/missing.parquet", missing_ok=True)

    with pytest.raises(FileNotFoundInStorageError):
        await _call_store(store, "delete", use_async, "runs/empty-prefix", recursive=True)

    await _call_store(store, "delete", use_async, "runs/job-1", recursive=True, missing_ok=True)
    assert stub.keys == {"bucket/keep.parquet"}
    assert "bucket/runs/job-1/b.parquet" in stub.rm_file_calls


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_fsspec_delete_many_falls_back_per_key_on_gcsfs_404_and_surfaces_non_404(
    monkeypatch: pytest.MonkeyPatch, use_async: bool
) -> None:
    """delete_many uses batch fs.rm, falls back per-key on gcsfs 404, and surfaces non-404 failures."""
    stub = _FakeGcsBatchDeleteFS({"bucket/a.parquet", "bucket/c.parquet", "bucket/keep.parquet"})
    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)
    store = FSSpecBackend("gs://bucket")

    await _call_store(store, "delete_many", use_async, [])
    assert stub.rm_calls == []

    await _call_store(store, "delete_many", use_async, ["a.parquet", "b.parquet", "c.parquet"])
    assert stub.keys == {"bucket/keep.parquet"}
    assert stub.rm_calls == [(["bucket/a.parquet", "bucket/b.parquet", "bucket/c.parquet"], False)]
    assert stub.rm_file_calls == ["bucket/a.parquet", "bucket/b.parquet", "bucket/c.parquet"]

    strict_stub = _FakeGcsBatchDeleteFS({"bucket/a.parquet"})
    store.fs = strict_stub
    with pytest.raises(FileNotFoundInStorageError):
        await _call_store(store, "delete_many", use_async, ["a.parquet", "missing.parquet"], missing_ok=False)

    forbidden_stub = _FakeGcsBatchDeleteFS(
        {"bucket/a.parquet", "bucket/secret.parquet"}, forbidden_keys={"bucket/secret.parquet"}
    )
    store.fs = forbidden_stub
    with pytest.raises(StorageOperationFailedError) as excinfo:
        await _call_store(store, "delete_many", use_async, ["a.parquet", "missing.parquet", "secret.parquet"])
    assert not isinstance(excinfo.value, FileNotFoundInStorageError)
    assert forbidden_stub.keys == {"bucket/secret.parquet"}


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_fsspec_delete_many_treats_glob_keys_literally_and_guards_local_targets(
    tmp_path: Path, use_async: bool
) -> None:
    """delete_many never globs bracket/wildcard keys and refuses local roots and directories."""
    mem_store = FSSpecBackend("memory", base_path=f"/delete_many_{tmp_path.name}")
    mem_store.write_bytes_sync("t/a.bin", b"a")
    mem_store.write_bytes_sync("t/b.bin", b"b")
    mem_store.write_bytes_sync("t/[ab].bin", b"literal")
    mem_store.write_bytes_sync("t/c.bin", b"c")

    await _call_store(mem_store, "delete_many", use_async, ["t/[ab].bin", "t/missing.bin", "t/c.bin"])
    assert mem_store.list_objects_sync("t") == ["t/a.bin", "t/b.bin"]

    _delete_layout(tmp_path)
    local_store = FSSpecBackend(f"file://{tmp_path}")
    with pytest.raises(StorageOperationFailedError):
        await _call_store(local_store, "delete_many", use_async, ["keep.txt", "a"])
    assert (tmp_path / "keep.txt").exists()
    assert (tmp_path / "a" / "f.txt").exists()


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("scheme", ["file", "local", "LOCAL"])
def test_fsspec_local_scheme_parity_for_mkdir_resolve_and_kwargs(tmp_path: Path, scheme: str) -> None:
    """file://, local://, and uppercase LOCAL:// share resolve_uri, mkdir, and write kwarg validation."""
    store = FSSpecBackend(f"{scheme}://{tmp_path}")
    assert store.protocol in {"file", "local"}
    assert store.resolve_uri("nested/a.txt") == str((tmp_path / "nested" / "a.txt").resolve())

    store.write_bytes_sync("nested/a.txt", b"hello")
    store.copy_sync("nested/a.txt", "copy_dir/sub/a.txt")
    store.move_sync("copy_dir/sub/a.txt", "move_dir/sub/a.txt")
    assert store.read_bytes_sync("move_dir/sub/a.txt") == b"hello"

    with pytest.raises(TypeError, match="Unsupported write keyword argument"):
        store.write_bytes_sync("bad.txt", b"x", bogus_option=True)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("root_path", ["", ".", "./.", "/./.", "file:///", "file:///."])
def test_fsspec_remote_rejects_normalized_root_delete(tmp_path: Path, root_path: str) -> None:
    """FSSpecBackend refuses recursive deletion of normalized remote root paths."""
    store = FSSpecBackend("memory", base_path=f"/root_guard_{tmp_path.name}")
    store.write_bytes_sync("keep.txt", b"keep")

    with pytest.raises(StorageOperationFailedError, match="storage root"):
        store.delete_sync(root_path, recursive=True)

    assert store.read_bytes_sync("keep.txt") == b"keep"


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
def test_fsspec_glob_filters_remote_directories_without_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    """FSSpecBackend.glob_sync filters directories when a filesystem does not accept detail=True."""

    class _NoDetailFS:
        protocol = "s3"
        root_marker = ""

        def glob(self, _pattern: str, **_kwargs: Any) -> list[str]:
            return ["bucket/dir", "bucket/dir/", "bucket/dir/a.parquet"]

        def isdir(self, path: str) -> bool:
            return path.rstrip("/") == "bucket/dir"

    monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: _NoDetailFS())
    store = FSSpecBackend("s3://bucket")
    assert store.glob_sync("**") == ["dir/a.parquet"]
