"""Glob matching must agree across storage backends.

`local` and `fsspec` both delegate to an implementation with correct glob
semantics, so they are the reference. The obstore backend filters client-side
and must produce the same answers.
"""

import contextlib
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from sqlspec.exceptions import StorageOperationFailedError
from sqlspec.storage._paths import glob_to_regex, has_glob_magic, match_glob, strip_glob_root
from sqlspec.storage.backends.local import LocalStore
from sqlspec.typing import FSSPEC_INSTALLED, OBSTORE_INSTALLED

LAYOUT = ("data/a.parquet", "data/sub/b.parquet", "data/x/y/z.parquet", "data_other/c.parquet", "top.parquet")

EXPECTED = {
    "data/*.parquet": ["data/a.parquet"],
    "data/**/*.parquet": ["data/a.parquet", "data/sub/b.parquet", "data/x/y/z.parquet"],
    "*.parquet": ["top.parquet"],
    "**/*.parquet": [
        "data/a.parquet",
        "data/sub/b.parquet",
        "data/x/y/z.parquet",
        "data_other/c.parquet",
        "top.parquet",
    ],
    "data/sub/b.parquet": ["data/sub/b.parquet"],
    "data/?.parquet": ["data/a.parquet"],
    "data/[ab].parquet": ["data/a.parquet"],
    "data_*/*.parquet": ["data_other/c.parquet"],
    "missing/*.parquet": [],
}


@pytest.fixture
def populated_root(tmp_path: Path) -> Path:
    for rel in LAYOUT:
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
    return tmp_path


@pytest.mark.parametrize("pattern", sorted(EXPECTED))
def test_local_store_glob_is_the_reference(populated_root: Path, pattern: str) -> None:
    """Pin the reference semantics so a change to them is visible."""
    store = LocalStore(str(populated_root))

    assert store.glob_sync(pattern) == EXPECTED[pattern]


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
@pytest.mark.parametrize("pattern", sorted(EXPECTED))
def test_obstore_glob_matches_the_reference(populated_root: Path, pattern: str) -> None:
    """The obstore backend must agree with the local backend."""
    from sqlspec.storage.backends.obstore import ObStoreBackend

    store = ObStoreBackend(f"file://{populated_root}")

    assert store.glob_sync(pattern) == EXPECTED[pattern]


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("pattern", sorted(EXPECTED))
def test_fsspec_glob_matches_the_reference(populated_root: Path, pattern: str) -> None:
    """The fsspec backend must agree with the local backend."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend(f"file://{populated_root}")

    assert store.glob_sync(pattern) == EXPECTED[pattern]


@pytest.mark.parametrize(
    ("pattern", "candidate", "matches"),
    [
        ("data/*.parquet", "data/a.parquet", True),
        ("data/*.parquet", "data/sub/b.parquet", False),
        ("*.parquet", "top.parquet", True),
        ("*.parquet", "data/a.parquet", False),
        ("data/**/*.parquet", "data/a.parquet", True),
        ("data/**/*.parquet", "data/sub/b.parquet", True),
        ("data/**/*.parquet", "data/x/y/z.parquet", True),
        ("data/**/*.parquet", "other/a.parquet", False),
        ("**/*.parquet", "top.parquet", True),
        ("**/*.parquet", "data/x/y/z.parquet", True),
        ("data/?.parquet", "data/a.parquet", True),
        ("data/?.parquet", "data/ab.parquet", False),
        ("data/[ab].parquet", "data/a.parquet", True),
        ("data/[ab].parquet", "data/c.parquet", False),
        ("data/[!ab].parquet", "data/c.parquet", True),
        ("data/[!ab].parquet", "data/a.parquet", False),
        ("data/sub/b.parquet", "data/sub/b.parquet", True),
        ("data/sub/b.parquet", "x/data/sub/b.parquet", False),
        ("data_*/*.parquet", "data_other/c.parquet", True),
        ("data_*/*.parquet", "data/a.parquet", False),
        ("a/**/b", "a/b", True),
        ("a/**/b", "a/x/b", True),
        ("a/**/b", "a/x/y/b", True),
        ("a/**/b", "a/b/c", False),
    ],
)
def test_glob_to_regex_semantics(pattern: str, candidate: str, matches: bool) -> None:
    """`*` and `?` stay within one segment; `**` spans zero or more segments; matching is anchored."""
    assert bool(glob_to_regex(pattern).match(candidate)) is matches


def test_glob_to_regex_escapes_regex_metacharacters() -> None:
    """A dot in a pattern is a literal dot, not a wildcard."""
    regex = glob_to_regex("data/a.parquet")

    assert regex.match("data/a.parquet")
    assert not regex.match("data/axparquet")


def test_glob_to_regex_empty_pattern_matches_nothing() -> None:
    """An empty pattern is not an error and selects nothing."""
    assert not glob_to_regex("").match("a.parquet")


MALFORMED_PATTERNS = [
    "[",
    "]",
    "[]",
    "[]]",
    "[!]",
    "[^]",
    "[a-",
    "[[]",
    "a[",
    "(",
    ")",
    "a(b)c",
    "a|b",
    "a+b",
    "^a",
    "a$",
    "\\",
    "a\\b",
    "{",
    "}",
    "{a,b}",
    "a{1,2}b",
    "***",
    "a/**",
    "**/",
    "/",
    "//",
    "a//b",
    ".",
    "..",
]


@pytest.mark.filterwarnings("error::FutureWarning")
@pytest.mark.parametrize("pattern", MALFORMED_PATTERNS)
def test_glob_to_regex_never_raises_on_malformed_input(pattern: str) -> None:
    """A caller-supplied pattern must not produce a regex error or warning.

    An empty or unterminated character class is treated as a literal bracket
    rather than emitted as ``[]``, which would swallow the trailing anchor.
    """
    regex = glob_to_regex(pattern)

    assert regex.pattern.endswith("\\Z")
    regex.match("data/a.parquet")


@pytest.mark.parametrize(
    ("pattern", "candidate", "matches"),
    [
        ("data/[a-z].parquet", "data/q.parquet", True),
        ("data/[a-z].parquet", "data/1.parquet", False),
        ("data/[!a-z].parquet", "data/1.parquet", True),
        ("data/[[].parquet", "data/[.parquet", True),
    ],
)
def test_glob_to_regex_character_classes(pattern: str, candidate: str, matches: bool) -> None:
    """Ranges, negation, and a literal bracket inside a class all behave."""
    assert bool(glob_to_regex(pattern).match(candidate)) is matches


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("a/**/b.parquet", ["a/b.parquet", "a/x/b.parquet"]),
        ("**/b.parquet", ["a/b.parquet", "a/x/b.parquet", "b.parquet", "other/a/b.parquet"]),
        ("**", ["a/b.parquet", "a/x/b.parquet", "b.parquet", "other/a/b.parquet"]),
        ("a/**", ["a/b.parquet", "a/x/b.parquet"]),
    ],
)
def test_local_store_glob_does_not_expand_nested_double_star_to_siblings(
    tmp_path: Path, pattern: str, expected: list[str]
) -> None:
    """LocalStore.glob_sync uses Path.glob so a/**/b.parquet excludes other/a/b.parquet."""
    for rel in ("a/b.parquet", "a/x/b.parquet", "other/a/b.parquet", "b.parquet"):
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
    store = LocalStore(str(tmp_path))

    assert store.glob_sync(pattern) == expected


@pytest.mark.parametrize(
    ("raw_path", "expected_magic", "expected_root"),
    [
        ("/tmp/dir/*", True, "/tmp/dir"),
        ("/tmp/dir/sub*/file", True, "/tmp/dir"),
        ("/tmp/dir/file?", True, "/tmp/dir"),
        ("/tmp/dir/a[0-9]/x", True, "/tmp/dir"),
        ("*", True, "."),
        ("sub*/file", True, "."),
        ("a*/b/c", True, "."),
        ("/tmp/dir/file.parquet", False, "/tmp/dir/file.parquet"),
        ("/tmp/dir", False, "/tmp/dir"),
    ],
)
def test_glob_path_helpers(raw_path: str, expected_magic: bool, expected_root: str) -> None:
    """has_glob_magic detects metacharacters and strip_glob_root returns the deepest static ancestor."""
    assert has_glob_magic(raw_path) is expected_magic
    assert strip_glob_root(Path(raw_path)) == Path(expected_root)


def test_glob_to_regex_uses_lru_cache() -> None:
    """glob_to_regex caches compiled regex patterns."""
    glob_to_regex.cache_clear()
    first = glob_to_regex("cache_test/*.parquet")
    second = glob_to_regex("cache_test/*.parquet")
    assert first is second
    assert glob_to_regex.cache_info().hits == 1


@pytest.mark.parametrize(
    ("pattern", "candidate", "matches"),
    [
        ("data/*.parquet", "data/a.parquet", True),
        ("data/*.parquet", "data/sub/b.parquet", False),
        ("*.parquet", "top.parquet", True),
        ("data/**/*.parquet", "data/a.parquet", True),
        ("data/**/*.parquet", "data/x/y/z.parquet", True),
        ("data/?.parquet", "data/a.parquet", True),
        ("data/?.parquet", "data/ab.parquet", False),
        ("data/[a-z].parquet", "data/q.parquet", True),
        ("data/[!a-z].parquet", "data/1.parquet", True),
        ("data/[[].parquet", "data/[.parquet", True),
        ("a/**/b", "a/b", True),
        ("a/**/b", "a//b", False),
        ("a/**", "a", False),
        ("a/**", "a/", True),
        ("a/**", "a/b/c", True),
        ("a/**/**/b", "a/x/b", True),
        ("a/**/**", "a/b/c", True),
        ("a***b", "axxxb", True),
        ("", "a.parquet", False),
        ("**", "", True),
        ("**/", "a/b/", True),
    ],
)
def test_match_glob_matches_glob_to_regex_semantics(pattern: str, candidate: str, matches: bool) -> None:
    """match_glob matches glob_to_regex semantics including collapsed stars and character classes."""
    assert match_glob(pattern, candidate) is matches
    assert bool(glob_to_regex(pattern).match(candidate)) is matches


def test_glob_collapses_repeated_double_stars_without_backtracking() -> None:
    """Repeated double-star segments collapse so matching finishes immediately."""
    import time

    pattern = "**/" * 11 + "x"
    candidate = "a/" * 20 + "y"

    start = time.monotonic()
    assert match_glob(pattern, candidate) is False
    assert glob_to_regex(pattern).match(candidate) is None
    elapsed = time.monotonic() - start

    assert elapsed < 0.5
    assert glob_to_regex(pattern).pattern == "(?s:(?:[^/]+/)*x)\\Z"


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
def test_obstore_glob_accepts_uppercase_file_scheme(populated_root: Path) -> None:
    """ObStoreBackend treats uppercase FILE:// URIs as local stores during globbing."""
    from sqlspec.storage.backends.obstore import ObStoreBackend

    store = ObStoreBackend(f"FILE://{populated_root}")
    assert store.protocol == "file"
    assert store._is_local_store is True
    assert store.glob_sync("data/**/*.parquet") == ["data/a.parquet", "data/sub/b.parquet", "data/x/y/z.parquet"]


def _make_parity_store(backend_kind: str, tmp_path: Path) -> Any:
    if backend_kind == "local":
        return LocalStore(str(tmp_path / "local"))
    if backend_kind == "fsspec_memory":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        return FSSpecBackend("memory", base_path=f"/sqlspec-parity-{uuid4().hex}")
    if backend_kind == "fsspec_file":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        root = tmp_path / "fsspec_file"
        root.mkdir(parents=True, exist_ok=True)
        return FSSpecBackend(f"file://{root}")
    if not OBSTORE_INSTALLED:
        pytest.skip("obstore missing")
    from sqlspec.storage.backends.obstore import ObStoreBackend

    return ObStoreBackend("memory://")


@pytest.mark.parametrize("backend_kind", ["local", "fsspec_memory", "fsspec_file", "obstore_memory"])
def test_cross_backend_storage_parity_contract(backend_kind: str, tmp_path: Path) -> None:
    """All storage backends agree on relative keys, files-only globs, self-move, nested copy/move, and root delete."""
    store = _make_parity_store(backend_kind, tmp_path)
    try:
        store.write_bytes_sync("data/a.parquet", b"alpha")
        store.write_bytes_sync("data/sub/b.parquet", b"beta")
        store.write_bytes_sync("top.parquet", b"top")

        expected_all = ["data/a.parquet", "data/sub/b.parquet", "top.parquet"]
        assert store.list_objects_sync() == expected_all
        assert store.glob_sync("**") == expected_all
        assert store.glob_sync("data/**") == ["data/a.parquet", "data/sub/b.parquet"]
        assert store.glob_sync("data/**/*.parquet") == ["data/a.parquet", "data/sub/b.parquet"]

        store.move_sync("top.parquet", "top.parquet")
        assert store.read_bytes_sync("top.parquet") == b"top"

        store.copy_sync("top.parquet", "archive/deep/copied.parquet")
        assert store.read_bytes_sync("archive/deep/copied.parquet") == b"top"
        assert store.read_bytes_sync("top.parquet") == b"top"

        store.move_sync("data/a.parquet", "moved/nested/a.parquet")
        assert store.exists_sync("data/a.parquet") is False
        assert store.read_bytes_sync("moved/nested/a.parquet") == b"alpha"

        with pytest.raises(StorageOperationFailedError):
            store.delete_sync("", recursive=True)
    finally:
        if backend_kind == "fsspec_memory":
            with contextlib.suppress(FileNotFoundError):
                store.fs.rm(store.base_path, recursive=True)
