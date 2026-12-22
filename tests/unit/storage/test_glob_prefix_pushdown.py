"""Static prefix extraction and listing pushdown for obstore globbing."""

from pathlib import Path
from typing import Any

import pytest

from sqlspec.storage._paths import extract_glob_static_prefix
from sqlspec.storage.backends.obstore import ObStoreBackend
from sqlspec.typing import OBSTORE_INSTALLED

pytestmark = pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")

_FIXTURE_KEYS = ("data/a.parquet", "data/sub/b.parquet", "data/x/y/z.parquet", "data_other/c.parquet", "top.parquet")


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("data/*.parquet", "data/"),
        ("data/**/*.parquet", "data/"),
        ("*.parquet", ""),
        ("data/2024/file.parquet", "data/2024/"),
        ("data/[abc]/x.parquet", "data/"),
        ("data/2024_*/x.parquet", "data/"),
        ("/abs/data/*.parquet", "abs/data/"),
        ("", ""),
        ("a//b/*.txt", "a/"),
        ("data/?/x.txt", "data/"),
    ],
)
def test_extract_glob_static_prefix(pattern: str, expected: str) -> None:
    result = extract_glob_static_prefix(pattern)

    assert result == expected
    assert result == "" or result.endswith("/")
    assert "//" not in result


def _populated(uri: str, base_path: str = "") -> ObStoreBackend:
    store = ObStoreBackend(uri, base_path=base_path)
    for key in _FIXTURE_KEYS:
        store.write_bytes_sync(key, b"1")
    return store


@pytest.mark.parametrize(
    ("store_kind", "base_path"),
    [("file", ""), ("file", "tenant"), ("memory", ""), ("memory", "tenant")],
    ids=["file-plain", "file-based", "memory-plain", "memory-based"],
)
@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("data/*.parquet", ["data/a.parquet"]),
        ("data/**/*.parquet", ["data/a.parquet", "data/sub/b.parquet", "data/x/y/z.parquet"]),
        ("top.parquet", ["top.parquet"]),
        ("data/sub/b.parquet", ["data/sub/b.parquet"]),
        ("missing/*.parquet", []),
        ("", []),
        ("*.parquet", ["top.parquet"]),
    ],
)
def test_glob_results_with_prefix_pushdown(
    tmp_path: Path, store_kind: str, base_path: str, pattern: str, expected: list[str]
) -> None:
    uri = f"file://{tmp_path / 'store'}" if store_kind == "file" else "memory://"
    store = _populated(uri, base_path=base_path)

    assert store.glob_sync(pattern) == expected


class _RecordingListStore:
    def __init__(self) -> None:
        self.list_paths: list[str] = []

    def list(self, path: str) -> Any:
        self.list_paths.append(path)
        return iter([
            [{"path": "tenant/data/a.parquet"}, {"path": "tenant/data_other/c.parquet"}, {"path": "other/x.parquet"}]
        ])


def test_glob_passes_static_prefix_to_store_list() -> None:
    store = ObStoreBackend("memory://", base_path="tenant")
    recorder = _RecordingListStore()
    store.store = recorder

    assert store.glob_sync("data/*.parquet") == ["data/a.parquet"]
    assert store.glob_sync("*.parquet") == []
    assert recorder.list_paths == ["tenant/data/", "tenant/"]
