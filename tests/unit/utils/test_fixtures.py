"""Tests for sqlspec.utils.fixtures module."""

import gzip
import json
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock, Mock, patch

import pytest

import sqlspec.utils.fixtures as fixture_module
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.protocols import ObjectStoreProtocol
from sqlspec.storage.registry import storage_registry
from sqlspec.utils.concurrency._pool import _AsyncWrapper
from sqlspec.utils.fixtures import (
    _async_compress,
    _async_read_compressed,
    _async_read_text,
    _async_serialize,
    _FixtureFileReader,
    _serialize_data,
    load_table_fixtures_async,
    load_table_fixtures_sync,
    open_fixture_async,
    open_fixture_sync,
    write_fixture_async,
    write_fixture_sync,
)
from sqlspec.utils.serializers import from_json, to_json

TABLE_FIXTURE_DDL = (
    "PRAGMA foreign_keys = ON",
    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id), title TEXT NOT NULL)",
)

USER_ROWS: "list[dict[str, Any]]" = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

POST_ROWS: "list[dict[str, Any]]" = [
    {"id": 10, "user_id": 1, "title": "Hello"},
    {"id": 11, "user_id": 2, "title": "World"},
    {"id": 12, "user_id": 1, "title": "Again"},
]


def test_fixture_helpers_use_explicit_sync_and_async_names() -> None:
    """The clean-break API names both execution modes explicitly."""
    assert fixture_module.__all__ == (
        "export_table_fixtures_async",
        "export_table_fixtures_sync",
        "load_table_fixtures_async",
        "load_table_fixtures_sync",
        "open_fixture_async",
        "open_fixture_sync",
        "write_fixture_async",
        "write_fixture_sync",
    )


def test_importing_fixtures_defers_sqlglot_dialects_and_query_modifiers(tmp_path: Path) -> None:
    """Importing sqlspec.utils.fixtures in a clean process defers sqlglot, dialects, and query_modifiers."""
    fixture_file = tmp_path / "sample.json"
    fixture_file.write_text('{"ok": true}', encoding="utf-8")
    code = (
        "import sys; "
        "import sqlspec.utils.fixtures as fx; "
        "assert 'sqlglot' not in sys.modules; "
        "assert 'sqlspec.dialects' not in sys.modules; "
        "assert 'sqlspec.core.query_modifiers' not in sys.modules; "
        f"assert fx.open_fixture_sync({str(tmp_path)!r}, 'sample') == {{'ok': True}}; "
        "assert 'sqlglot' not in sys.modules; "
        "assert 'sqlspec.dialects' not in sys.modules; "
        "assert 'sqlspec.core.query_modifiers' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_find_fixture_file_json(tmp_path: Path) -> None:
    """Test finding regular .json fixture file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "test.json"
    fixture_file.write_text('{"test": "data"}')

    result = _FixtureFileReader(fixtures_path).find_fixture_file("test")
    assert result == fixture_file


def test_find_fixture_file_gz_priority(tmp_path: Path) -> None:
    """Test .json.gz takes priority over .json when both exist."""
    fixtures_path = tmp_path
    json_file = fixtures_path / "test.json"
    gz_file = fixtures_path / "test.json.gz"

    json_file.write_text('{"test": "json"}')
    with gzip.open(gz_file, "wt") as f:
        json.dump({"test": "gz"}, f)

    result = _FixtureFileReader(fixtures_path).find_fixture_file("test")
    assert result == json_file  # .json has highest priority


def test_find_fixture_file_zip_fallback(tmp_path: Path) -> None:
    """Test .json.zip is found when .json and .json.gz don't exist."""
    fixtures_path = tmp_path
    zip_file = fixtures_path / "test.json.zip"

    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("test.json", '{"test": "zip"}')

    result = _FixtureFileReader(fixtures_path).find_fixture_file("test")
    assert result == zip_file


def test_find_fixture_file_not_found(tmp_path: Path) -> None:
    """Test FileNotFoundError when no fixture file exists."""
    fixtures_path = tmp_path

    with pytest.raises(FileNotFoundError, match="Could not find the missing fixture"):
        _FixtureFileReader(fixtures_path).find_fixture_file("missing")


def test_read_gzip_file(tmp_path: Path) -> None:
    """Test reading gzipped JSON file."""
    gz_file = tmp_path / "test.json.gz"
    test_data = {"test": "gzipped data", "number": 42}

    with gzip.open(gz_file, "wt", encoding="utf-8") as f:
        json.dump(test_data, f)

    result = _FixtureFileReader.read_compressed_file(gz_file)
    assert json.loads(result) == test_data


def test_read_zip_file_with_matching_name(tmp_path: Path) -> None:
    """Test reading ZIP file with matching JSON filename."""
    zip_file = tmp_path / "test.json.zip"
    test_data = {"test": "zipped data", "array": [1, 2, 3]}

    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("test.json", json.dumps(test_data))

    result = _FixtureFileReader.read_compressed_file(zip_file)
    assert json.loads(result) == test_data


def test_read_zip_file_first_json(tmp_path: Path) -> None:
    """Test reading ZIP file with first JSON file when no matching name."""
    zip_file = tmp_path / "archive.zip"
    test_data = {"test": "first json file"}

    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("data.json", json.dumps(test_data))
        zf.writestr("other.txt", "not json")

    result = _FixtureFileReader.read_compressed_file(zip_file)
    assert json.loads(result) == test_data


def test_read_zip_file_no_json(tmp_path: Path) -> None:
    """Test error when ZIP file contains no JSON files."""
    zip_file = tmp_path / "empty.zip"

    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("data.txt", "not json")

    with pytest.raises(ValueError, match="No JSON file found in ZIP archive"):
        _FixtureFileReader.read_compressed_file(zip_file)


def test_read_unsupported_format(tmp_path: Path) -> None:
    """Test error for unsupported compression format."""
    unsupported_file = tmp_path / "test.tar.gz"
    unsupported_file.write_text("data")

    # gzip module attempts to read .tar.gz files and raises BadGzipFile
    with pytest.raises(gzip.BadGzipFile):
        _FixtureFileReader.read_compressed_file(unsupported_file)


def test_async_fixture_wrappers_are_hoisted() -> None:
    assert isinstance(_async_read_text, _AsyncWrapper)
    assert isinstance(_async_read_compressed, _AsyncWrapper)
    assert isinstance(_async_serialize, _AsyncWrapper)
    assert isinstance(_async_compress, _AsyncWrapper)


def test_serialize_dict() -> None:
    """Test serializing a simple dictionary."""
    data = {"name": "test", "value": 42}
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_list_of_dicts() -> None:
    """Test serializing a list of dictionaries."""
    data = [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}]
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_tuple() -> None:
    """Test serializing a tuple (treated as list)."""
    data = ({"id": 1}, {"id": 2})
    result = _serialize_data(data)
    assert json.loads(result) == [{"id": 1}, {"id": 2}]


@pytest.mark.skipif(
    not hasattr(__import__("sys").modules.get("pydantic", None), "BaseModel"), reason="Pydantic not available"
)
def test_serialize_pydantic_model() -> None:
    """Test serializing a Pydantic model."""
    try:
        from pydantic import BaseModel

        class FixtureModel(BaseModel):
            name: str
            value: int

        model = FixtureModel(name="test", value=42)
        result = _serialize_data(model)
        assert json.loads(result) == {"name": "test", "value": 42}
    except ImportError:
        pytest.skip("Pydantic not available")


@pytest.mark.skipif(
    not hasattr(__import__("sys").modules.get("msgspec", None), "Struct"), reason="msgspec not available"
)
def test_serialize_msgspec_struct() -> None:
    """Test serializing a msgspec Struct."""
    try:
        import msgspec

        class FixtureStruct(msgspec.Struct):
            name: str
            value: int

        struct = FixtureStruct(name="test", value=42)
        result = _serialize_data(struct)
        assert json.loads(result) == {"name": "test", "value": 42}
    except ImportError:
        pytest.skip("msgspec not available")


def test_serialize_list_mixed_types() -> None:
    """Test serializing a list with mixed types."""
    data = [{"id": 1}, "string", 42, True, None]
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_primitive_string() -> None:
    """Test serializing a primitive string."""
    data = "hello world"
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_primitive_number() -> None:
    """Test serializing a primitive number."""
    data = 42
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_primitive_boolean() -> None:
    """Test serializing a primitive boolean."""
    data = True
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_serialize_primitive_none() -> None:
    """Test serializing None."""
    data = None
    result = _serialize_data(data)
    assert json.loads(result) == data


def test_open_fixture_valid_file(tmp_path: Path) -> None:
    """Test open_fixture_sync with valid JSON fixture file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "test_fixture.json"

    test_data = {"name": "test", "value": 42, "items": [1, 2, 3]}
    with fixture_file.open("w") as f:
        json.dump(test_data, f)

    result = open_fixture_sync(fixtures_path, "test_fixture")
    assert result == test_data


def test_open_fixture_gzipped(tmp_path: Path) -> None:
    """Test open_fixture_sync with gzipped JSON file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "test.json.gz"

    test_data = {"compressed": True, "data": [1, 2, 3]}
    with gzip.open(fixture_file, "wt", encoding="utf-8") as f:
        json.dump(test_data, f)

    result = open_fixture_sync(fixtures_path, "test")
    assert result == test_data


def test_open_fixture_zipped(tmp_path: Path) -> None:
    """Test open_fixture_sync with zipped JSON file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "test.json.zip"

    test_data = {"zipped": True, "values": ["a", "b", "c"]}
    with zipfile.ZipFile(fixture_file, "w") as zf:
        zf.writestr("test.json", json.dumps(test_data))

    result = open_fixture_sync(fixtures_path, "test")
    assert result == test_data


def test_open_fixture_missing_file(tmp_path: Path) -> None:
    """Test open_fixture_sync with missing fixture file."""
    fixtures_path = tmp_path

    with pytest.raises(FileNotFoundError, match="Could not find the nonexistent fixture"):
        open_fixture_sync(fixtures_path, "nonexistent")


def test_open_fixture_invalid_json(tmp_path: Path) -> None:
    """Test open_fixture_sync with invalid JSON."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "invalid.json"

    with fixture_file.open("w") as f:
        f.write("{ invalid json content")

    with pytest.raises(Exception):
        open_fixture_sync(fixtures_path, "invalid")


async def test_open_fixture_async_valid_file(tmp_path: Path) -> None:
    """Test open_fixture_async with valid JSON fixture file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "test_async.json"

    test_data = {"async": True, "data": {"nested": "value"}}
    with fixture_file.open("w") as f:
        json.dump(test_data, f)

    result = await open_fixture_async(fixtures_path, "test_async")
    assert result == test_data


async def test_open_fixture_async_gzipped(tmp_path: Path) -> None:
    """Test open_fixture_async with gzipped file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "async_gz.json.gz"

    test_data = {"async_compressed": True, "numbers": [1, 2, 3, 4, 5]}
    with gzip.open(fixture_file, "wt", encoding="utf-8") as f:
        json.dump(test_data, f)

    result = await open_fixture_async(fixtures_path, "async_gz")
    assert result == test_data


async def test_open_fixture_async_zipped(tmp_path: Path) -> None:
    """Test open_fixture_async with zipped file."""
    fixtures_path = tmp_path
    fixture_file = fixtures_path / "async_zip.json.zip"

    test_data = {"async_zipped": True, "items": ["x", "y", "z"]}
    with zipfile.ZipFile(fixture_file, "w") as zf:
        zf.writestr("async_zip.json", json.dumps(test_data))

    result = await open_fixture_async(fixtures_path, "async_zip")
    assert result == test_data


async def test_open_fixture_async_missing_file(tmp_path: Path) -> None:
    """Test open_fixture_async with missing fixture file."""
    fixtures_path = tmp_path

    with pytest.raises(FileNotFoundError, match="Could not find the missing_async fixture"):
        await open_fixture_async(fixtures_path, "missing_async")


def test_write_fixture_dict(tmp_path: Path) -> None:
    """Test writing a dictionary fixture."""
    test_data: Any = {"name": "test", "value": 42, "active": True}

    write_fixture_sync(str(tmp_path), "test_dict", test_data)

    # Verify file was created
    fixture_file = tmp_path / "test_dict.json"
    assert fixture_file.exists()

    # Verify content
    loaded_data = open_fixture_sync(tmp_path, "test_dict")
    assert loaded_data == test_data


def test_write_fixture_list(tmp_path: Path) -> None:
    """Test writing a list fixture."""
    test_data: Any = [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}]

    write_fixture_sync(str(tmp_path), "test_list", test_data)
    loaded_data = open_fixture_sync(tmp_path, "test_list")
    assert loaded_data == test_data


def test_write_fixture_compressed(tmp_path: Path) -> None:
    """Test writing a compressed fixture."""
    test_data: Any = {"compressed": True, "data": list(range(100))}

    write_fixture_sync(str(tmp_path), "test_compressed", test_data, compress=True)

    # Verify gzipped file was created
    fixture_file = tmp_path / "test_compressed.json.gz"
    assert fixture_file.exists()

    # Verify content can be read
    loaded_data = open_fixture_sync(tmp_path, "test_compressed")
    assert loaded_data == test_data


def test_write_fixture_storage_backend_error(tmp_path: Path) -> None:
    """Test error handling for invalid storage backend."""
    test_data: Any = {"test": "data"}

    with pytest.raises(ValueError, match="Failed to get storage backend"):
        write_fixture_sync(str(tmp_path), "test", test_data, storage_backend="invalid://backend")


@patch("sqlspec.utils.fixtures.storage_registry")
def test_write_fixture_with_custom_backend(mock_registry: Mock) -> None:
    """Test write_fixture_sync with custom storage backend."""
    mock_storage = Mock()
    mock_registry.get.return_value = mock_storage

    test_data: Any = {"custom": "backend"}
    write_fixture_sync("/tmp", "test", test_data, storage_backend="s3://bucket", custom_param="value")

    # Verify storage backend was called correctly
    mock_registry.get.assert_called_once_with("s3://bucket", custom_param="value")
    mock_storage.write_text_sync.assert_called_once()


async def test_write_fixture_async_dict(tmp_path: Path) -> None:
    """Test async writing a dictionary fixture."""
    test_data: Any = {"async_write": True, "value": 123}

    await write_fixture_async(str(tmp_path), "async_test", test_data)

    # Verify file was created and content is correct
    loaded_data = await open_fixture_async(tmp_path, "async_test")
    assert loaded_data == test_data


async def test_write_fixture_async_compressed(tmp_path: Path) -> None:
    """Test async writing a compressed fixture."""
    test_data: Any = {"async_compressed": True, "large_data": list(range(50))}

    await write_fixture_async(str(tmp_path), "async_compressed", test_data, compress=True)

    # Verify gzipped file was created
    fixture_file = tmp_path / "async_compressed.json.gz"
    assert fixture_file.exists()

    # Verify content
    loaded_data = await open_fixture_async(tmp_path, "async_compressed")
    assert loaded_data == test_data


async def test_write_fixture_async_storage_error(tmp_path: Path) -> None:
    """Test async error handling for invalid storage backend."""
    test_data: Any = {"test": "data"}

    with pytest.raises(ValueError, match="Failed to get storage backend"):
        await write_fixture_async(str(tmp_path), "test", test_data, storage_backend="invalid://backend")


@patch("sqlspec.utils.fixtures.storage_registry")
async def test_write_fixture_async_custom_backend(mock_registry: Mock) -> None:
    """Test write_fixture_async with a custom storage backend."""
    mock_storage = AsyncMock()
    mock_registry.get.return_value = mock_storage

    test_data: Any = {"async_custom": "backend"}
    await write_fixture_async(
        "/tmp", "async_test", test_data, storage_backend="gcs://bucket", custom_param="async_value"
    )

    # Verify storage backend was called correctly
    mock_registry.get.assert_called_once_with("gcs://bucket", custom_param="async_value")
    mock_storage.write_text_async.assert_called_once()


class _InMemoryFixtureStore:
    """In-memory ObjectStoreProtocol double recording sync and async fixture writes."""

    protocol: str = "inmem"
    backend_type: ClassVar[str] = "inmem"

    def __init__(self, base_uri: str = "inmem://fixtures") -> None:
        self.base_uri = base_uri.rstrip("/")
        self.text_files: dict[str, str] = {}
        self.byte_files: dict[str, bytes] = {}
        self.calls: list[tuple[str, str]] = []

    def resolve_uri(self, path: str | Path) -> str:
        return f"{self.base_uri}/{path}"

    def read_bytes_sync(self, path: str | Path, **_kwargs: Any) -> bytes:
        key = str(path)
        if key in self.byte_files:
            return self.byte_files[key]
        if key in self.text_files:
            return self.text_files[key].encode("utf-8")
        raise FileNotFoundError(key)

    def write_bytes_sync(self, path: str | Path, data: bytes, *, overwrite: bool = True, **_kwargs: Any) -> None:
        _ = overwrite
        key = str(path)
        self.byte_files[key] = data
        self.calls.append(("write_bytes_sync", key))

    def write_text_sync(
        self, path: str | Path, data: str, encoding: str = "utf-8", *, overwrite: bool = True, **_kwargs: Any
    ) -> None:
        _ = (encoding, overwrite)
        key = str(path)
        self.text_files[key] = data
        self.calls.append(("write_text_sync", key))

    def exists_sync(self, path: str | Path, **_kwargs: Any) -> bool:
        key = str(path)
        return key in self.byte_files or key in self.text_files

    async def write_bytes_async(self, path: str | Path, data: bytes, *, overwrite: bool = True, **_kwargs: Any) -> None:
        _ = overwrite
        key = str(path)
        self.byte_files[key] = data
        self.calls.append(("write_bytes_async", key))

    async def write_text_async(
        self, path: str | Path, data: str, encoding: str = "utf-8", *, overwrite: bool = True, **_kwargs: Any
    ) -> None:
        _ = (encoding, overwrite)
        key = str(path)
        self.text_files[key] = data
        self.calls.append(("write_text_async", key))


@pytest.mark.parametrize("compress", [False, True], ids=["plain", "gzip"])
def test_write_fixture_sync_instance_alias(compress: bool) -> None:
    """write_fixture_sync writes plain and gzip payloads into a pre-configured instance alias."""
    alias = "fixture_inst_sync"
    store = _InMemoryFixtureStore()
    payload: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    storage_registry.register_alias(alias, backend=cast("ObjectStoreProtocol", store))
    try:
        write_fixture_sync("/unused", "users", payload, storage_backend=alias, compress=compress)
    finally:
        removed = storage_registry.unregister_alias(alias)

    assert removed is True
    assert not storage_registry.is_alias_registered(alias)
    if compress:
        assert store.calls == [("write_bytes_sync", "users.json.gz")]
        assert json.loads(gzip.decompress(store.byte_files["users.json.gz"]).decode("utf-8")) == payload
        assert store.text_files == {}
    else:
        assert store.calls == [("write_text_sync", "users.json")]
        assert json.loads(store.text_files["users.json"]) == payload
        assert store.byte_files == {}


@pytest.mark.parametrize("compress", [False, True], ids=["plain", "gzip"])
async def test_write_fixture_async_instance_alias(compress: bool) -> None:
    """write_fixture_async writes plain and gzip payloads into a pre-configured instance alias."""
    alias = "fixture_inst_async"
    store = _InMemoryFixtureStore()
    payload: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    storage_registry.register_alias(alias, backend=cast("ObjectStoreProtocol", store))
    try:
        await write_fixture_async("/unused", "users", payload, storage_backend=alias, compress=compress)
    finally:
        removed = storage_registry.unregister_alias(alias)

    assert removed is True
    assert not storage_registry.is_alias_registered(alias)
    if compress:
        assert store.calls == [("write_bytes_async", "users.json.gz")]
        assert json.loads(gzip.decompress(store.byte_files["users.json.gz"]).decode("utf-8")) == payload
        assert store.text_files == {}
    else:
        assert store.calls == [("write_text_async", "users.json")]
        assert json.loads(store.text_files["users.json"]) == payload
        assert store.byte_files == {}


def test_write_fixture_sync_instance_alias_rejects_storage_kwargs() -> None:
    """Extra storage_kwargs on an instance-backed alias raise ValueError chained from ImproperConfigurationError."""
    alias = "fixture_inst_sync_kwargs"
    store = _InMemoryFixtureStore()
    payload: list[dict[str, Any]] = [{"id": 1}]

    storage_registry.register_alias(alias, backend=cast("ObjectStoreProtocol", store))
    try:
        with pytest.raises(ValueError, match="Failed to get storage backend") as exc_info:
            write_fixture_sync("/unused", "users", payload, storage_backend=alias, region="us-east-1")
    finally:
        removed = storage_registry.unregister_alias(alias)

    assert removed is True
    assert not storage_registry.is_alias_registered(alias)
    assert isinstance(exc_info.value.__cause__, ImproperConfigurationError)
    assert store.calls == []


async def test_write_fixture_async_instance_alias_rejects_storage_kwargs() -> None:
    """Async extra storage_kwargs on an instance-backed alias chain ImproperConfigurationError inside ValueError."""
    alias = "fixture_inst_async_kwargs"
    store = _InMemoryFixtureStore()
    payload: list[dict[str, Any]] = [{"id": 1}]

    storage_registry.register_alias(alias, backend=cast("ObjectStoreProtocol", store))
    try:
        with pytest.raises(ValueError, match="Failed to get storage backend") as exc_info:
            await write_fixture_async("/unused", "users", payload, storage_backend=alias, region="us-east-1")
    finally:
        removed = storage_registry.unregister_alias(alias)

    assert removed is True
    assert not storage_registry.is_alias_registered(alias)
    assert isinstance(exc_info.value.__cause__, ImproperConfigurationError)
    assert store.calls == []


def test_write_fixture_async_imports_without_anyio(tmp_path: Path) -> None:
    """Importing sqlspec.utils.fixtures and running write_fixture_async works without anyio."""
    script = (
        "import asyncio, sys; "
        "sys.modules['anyio'] = None; "
        "import sqlspec.utils.fixtures as fixtures_module; "
        f"asyncio.run(fixtures_module.write_fixture_async({str(tmp_path)!r}, 'without_anyio', {{'ok': True}}))"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr
    assert (tmp_path / "without_anyio.json").exists()


def test_write_read_roundtrip(tmp_path: Path) -> None:
    """Test complete write and read roundtrip."""
    original_data: Any = {
        "users": [{"id": 1, "name": "Alice", "active": True}, {"id": 2, "name": "Bob", "active": False}],
        "metadata": {"version": "1.0", "created": "2024-01-01", "total_users": 2},
    }

    # Write fixture
    write_fixture_sync(str(tmp_path), "integration_test", original_data)

    # Read fixture back
    loaded_data = open_fixture_sync(tmp_path, "integration_test")

    # Verify data integrity
    assert loaded_data == original_data


async def test_async_write_read_roundtrip(tmp_path: Path) -> None:
    """Test complete async write and read roundtrip."""
    original_data: Any = {
        "async_test": True,
        "data": {"nested": {"deeply": {"value": 42}}},
        "list_data": [{"item": i} for i in range(10)],
    }

    # Write fixture async
    await write_fixture_async(str(tmp_path), "async_integration", original_data)

    # Read fixture back async
    loaded_data = await open_fixture_async(tmp_path, "async_integration")

    # Verify data integrity
    assert loaded_data == original_data


def test_compressed_roundtrip(tmp_path: Path) -> None:
    """Test write and read roundtrip with compression."""
    # Large data that benefits from compression
    original_data: Any = {
        "large_list": [{"id": i, "data": f"item_{i}" * 10} for i in range(100)],
        "repeated_data": ["same_string"] * 50,
    }

    # Write compressed
    write_fixture_sync(str(tmp_path), "compressed_test", original_data, compress=True)

    # Read back
    loaded_data = open_fixture_sync(tmp_path, "compressed_test")

    # Verify data integrity
    assert loaded_data == original_data

    # Verify file is actually compressed
    compressed_file = tmp_path / "compressed_test.json.gz"
    assert compressed_file.exists()
    assert compressed_file.suffix == ".gz"


def _write_table_fixture_files(fixtures_path: Path) -> None:
    fixtures_path.mkdir(parents=True, exist_ok=True)
    (fixtures_path / "users.json").write_text(json.dumps(USER_ROWS), encoding="utf-8")
    with gzip.open(fixtures_path / "posts.jsonl.gz", "wt", encoding="utf-8") as f:
        f.write("\n".join(json.dumps(row) for row in POST_ROWS) + "\n")


def _normalized(rows: "list[dict[str, Any]]") -> "list[dict[str, Any]]":
    return sorted(from_json(to_json(rows)), key=lambda row: row["id"])


def test_load_table_fixtures_orders_and_counts(tmp_path: Path) -> None:
    """Every discovered table loads in the requested order and reports row counts."""
    _write_table_fixture_files(tmp_path)
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        for ddl in TABLE_FIXTURE_DDL:
            driver.execute(ddl)

        counts = load_table_fixtures_sync(driver, tmp_path, table_order=["users", "posts"])

        assert counts == {"users": 2, "posts": 3}
        assert list(counts) == ["users", "posts"]
        assert _normalized(driver.select("SELECT * FROM users")) == USER_ROWS
        assert _normalized(driver.select("SELECT * FROM posts")) == POST_ROWS
    config.close_pool()


async def test_load_table_fixtures_orders_and_counts_async(tmp_path: Path) -> None:
    """The async loader discovers, orders, and counts tables like the sync loader."""
    _write_table_fixture_files(tmp_path)
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    async with config.provide_session() as driver:
        for ddl in TABLE_FIXTURE_DDL:
            await driver.execute(ddl)

        counts = await load_table_fixtures_async(driver, str(tmp_path), table_order=["users", "posts"], batch_size=2)

        assert counts == {"users": 2, "posts": 3}
        assert list(counts) == ["users", "posts"]
        assert _normalized(await driver.select("SELECT * FROM users")) == USER_ROWS
        assert _normalized(await driver.select("SELECT * FROM posts")) == POST_ROWS
    await config.close_pool()


def test_load_table_fixtures_subset_loads_unlisted_tables_alphabetically(tmp_path: Path) -> None:
    """Only requested tables load, listed ones first and the rest alphabetically."""
    _write_table_fixture_files(tmp_path)
    (tmp_path / "audit.jsonl").write_text('{"id": 1}\n\n{"id": 2}\n', encoding="utf-8")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        driver.execute("CREATE TABLE audit (id INTEGER PRIMARY KEY)")

        counts = load_table_fixtures_sync(
            driver, tmp_path, tables=["users", "audit"], table_order=["users", "missing"], batch_size=1
        )

        assert list(counts.items()) == [("users", 2), ("audit", 2)]
        assert driver.select_value("SELECT COUNT(*) FROM audit") == 2
    config.close_pool()
