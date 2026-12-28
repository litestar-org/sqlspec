"""Unit tests for storage path containment and local root confinement.

A caller-supplied object key must never resolve outside its backend's root.
"""

from pathlib import Path

import pytest

from sqlspec.exceptions import FileExistsInStorageError, StorageOperationFailedError, StoragePathTraversalError
from sqlspec.storage._paths import (
    check_local_delete_target,
    ensure_path_within_root,
    extract_uri_scheme,
    is_file_uri,
    parse_file_uri_path,
    reject_remote_root_delete,
    resolve_storage_path,
)
from sqlspec.storage.backends.local import LocalStore
from sqlspec.typing import FSSPEC_INSTALLED, OBSTORE_INSTALLED, PYARROW_INSTALLED

ESCAPING_PATHS = ["../../etc/passwd", "../outside.txt", "nested/../../outside.txt", "..", "../"]
ENCODED_CONTROL_PATHS = [
    "%2e%2e/data.parquet",
    "%2E%2E/data.parquet",
    "nested/%2foutside.txt",
    "nested/%5coutside.txt",
    "data%00.parquet",
    "data\x00.parquet",
]


@pytest.mark.parametrize("candidate", ESCAPING_PATHS)
def test_local_store_rejects_escaping_relative_path(tmp_path: Path, candidate: str) -> None:
    """A relative key containing ``..`` must not resolve outside the store root."""
    store = LocalStore(str(tmp_path / "root"), base_path="workspaces")

    with pytest.raises(StoragePathTraversalError):
        store.resolve_uri(candidate)


def test_local_store_rejects_absolute_path_outside_root(tmp_path: Path) -> None:
    """An absolute key outside the root must be refused, not silently honoured."""
    store = LocalStore(str(tmp_path / "root"))

    with pytest.raises(StoragePathTraversalError):
        store.resolve_uri("/etc/passwd")


def test_local_store_allows_nested_path(tmp_path: Path) -> None:
    """Legitimate nested keys keep working."""
    store = LocalStore(str(tmp_path / "root"), base_path="workspaces")

    resolved = store.resolve_uri(Path("a/b/data.parquet"))

    assert resolved == str((tmp_path / "root" / "workspaces" / "a" / "b" / "data.parquet").resolve())


def test_local_store_allows_absolute_path_inside_root(tmp_path: Path) -> None:
    """An absolute key already inside the root is accepted."""
    root = tmp_path / "root"
    store = LocalStore(str(root))

    resolved = store.resolve_uri(str(root / "data.parquet"))

    assert resolved == str((root / "data.parquet").resolve())


@pytest.mark.parametrize("candidate", ESCAPING_PATHS)
def test_resolve_storage_path_rejects_escaping_relative_path(candidate: str) -> None:
    """The shared resolver refuses traversal for local destinations."""
    with pytest.raises(StoragePathTraversalError):
        resolve_storage_path(candidate, base_path="workspaces")


def test_resolve_storage_path_allows_nested_path() -> None:
    """The shared resolver still joins ordinary relative keys."""
    assert resolve_storage_path("a/b/data.parquet", base_path="workspaces") == "workspaces/a/b/data.parquet"


@pytest.mark.parametrize("candidate", ENCODED_CONTROL_PATHS)
def test_resolve_storage_path_rejects_encoded_controls_and_nul(candidate: str) -> None:
    """Percent-encoded dots, slashes, backslashes, and NUL bytes are rejected consistently."""
    with pytest.raises(StoragePathTraversalError):
        resolve_storage_path(candidate, base_path="ws")


@pytest.mark.parametrize(
    "uri",
    [
        "file:///tmp/%2e%2e/etc/passwd",
        "file:///tmp/%2E%2E/etc/passwd",
        "file:///tmp/nested%2foutside",
        "file:///tmp/nested%5coutside",
        "file:///tmp/item%00.parquet",
        "file:///tmp/item\x00.parquet",
    ],
)
def test_parse_file_uri_path_rejects_encoded_traversal_and_nul(uri: str) -> None:
    """parse_file_uri_path rejects encoded traversal and NUL sequences before and after decoding."""
    with pytest.raises(StoragePathTraversalError):
        parse_file_uri_path(uri)


def test_parse_file_uri_path_returns_empty_for_bare_file_scheme(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bare file:// URIs resolve to the current working directory rather than filesystem root."""
    monkeypatch.chdir(tmp_path)
    expected_cwd = tmp_path.resolve()

    assert parse_file_uri_path("file://") == ""
    assert LocalStore("file://").base_path == expected_cwd

    if FSSPEC_INSTALLED:
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        assert FSSpecBackend("file://").base_path == str(expected_cwd)

    if OBSTORE_INSTALLED:
        from sqlspec.storage.backends.obstore import ObStoreBackend

        assert ObStoreBackend("file://")._local_store_root == str(expected_cwd)


def test_backslash_traversal_is_rejected() -> None:
    """Windows-style separators must not smuggle a parent reference past the check."""
    with pytest.raises(StoragePathTraversalError):
        resolve_storage_path("..\\..\\outside.txt", base_path="ws")


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
@pytest.mark.parametrize("candidate", [*ESCAPING_PATHS, *ENCODED_CONTROL_PATHS])
def test_obstore_local_backend_rejects_escaping_path(tmp_path: Path, candidate: str) -> None:
    """The obstore backend's local path must stay inside the store root."""
    from sqlspec.storage.backends.obstore import ObStoreBackend

    store = ObStoreBackend(f"file://{tmp_path / 'root'}")

    with pytest.raises(StoragePathTraversalError):
        store.resolve_uri(candidate)


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
def test_obstore_local_backend_allows_nested_path(tmp_path: Path) -> None:
    """Legitimate nested keys keep working on the obstore local backend."""
    from sqlspec.storage.backends.obstore import ObStoreBackend

    root = tmp_path / "root"
    store = ObStoreBackend(f"file://{root}")

    assert store.resolve_uri("a/b/data.parquet") == str((root / "a" / "b" / "data.parquet").resolve())


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("candidate", [*ESCAPING_PATHS, *ENCODED_CONTROL_PATHS])
def test_fsspec_local_backend_rejects_escaping_path(tmp_path: Path, candidate: str) -> None:
    """FSSpecBackend on local file protocol refuses escaping and encoded control paths."""
    from sqlspec.storage.backends.fsspec import FSSpecBackend

    store = FSSpecBackend("file", base_path=str(tmp_path / "root"))

    with pytest.raises(StoragePathTraversalError):
        store.resolve_uri(candidate)


@pytest.mark.parametrize("backend_kind", ["local", "fsspec", "obstore"])
def test_local_backends_confine_symlinks_outside_root(tmp_path: Path, backend_kind: str) -> None:
    """Local backends exclude out-of-root symlinks during listing/globbing and reject direct reads or Arrow streams."""
    if backend_kind == "fsspec" and not FSSPEC_INSTALLED:
        pytest.skip("fsspec missing")
    if backend_kind == "obstore" and not OBSTORE_INSTALLED:
        pytest.skip("obstore missing")

    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()

    inside_file = root / "inside.txt"
    inside_file.write_bytes(b"inside")
    outside_file = outside / "secret.txt"
    outside_file.write_bytes(b"outside")
    escape_link = root / "escape.txt"
    escape_link.symlink_to(outside_file)

    if PYARROW_INSTALLED:
        import pyarrow as pa
        import pyarrow.parquet as pq

        pq.write_table(pa.table({"id": [1]}), root / "inside.parquet")
        pq.write_table(pa.table({"id": [99]}), outside / "outside.parquet")
        (root / "escape.parquet").symlink_to(outside / "outside.parquet")

    if backend_kind == "local":
        store: object = LocalStore(str(root))
    elif backend_kind == "fsspec":
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        store = FSSpecBackend("file", base_path=str(root))
    else:
        from sqlspec.storage.backends.obstore import ObStoreBackend

        store = ObStoreBackend(f"file://{root}")

    typed_store = store
    assert isinstance(typed_store, LocalStore) or hasattr(typed_store, "resolve_uri")

    with pytest.raises(StoragePathTraversalError):
        typed_store.resolve_uri("escape.txt")  # type: ignore[attr-defined]
    with pytest.raises(StoragePathTraversalError):
        typed_store.read_bytes_sync("escape.txt")  # type: ignore[attr-defined]

    listed = typed_store.list_objects_sync()  # type: ignore[attr-defined]
    assert "escape.txt" not in listed
    assert "inside.txt" in listed

    globbed = typed_store.glob_sync("*.txt")  # type: ignore[attr-defined]
    assert globbed == ["inside.txt"]

    if PYARROW_INSTALLED:
        batches = list(typed_store.stream_arrow_sync("*.parquet"))  # type: ignore[attr-defined]
        import pyarrow as pa

        assert pa.Table.from_batches(batches).to_pydict() == {"id": [1]}


def test_local_store_rejects_outside_file_uri_and_resolves_inside_file_uri(tmp_path: Path) -> None:
    """LocalStore rejects escaping file:// URIs and resolves in-root file:// URIs and globs consistently."""
    root = tmp_path / "root"
    root.mkdir()
    target = root / "nested" / "data.txt"
    target.parent.mkdir()
    target.write_bytes(b"ok")

    store = LocalStore(f"file://{root}")
    assert store.resolve_uri(f"file://{target}") == str(target.resolve())
    assert store.read_bytes_sync(f"file://{target}") == b"ok"
    assert store.glob_sync(f"file://{root}/nested/*.txt") == ["nested/data.txt"]

    with pytest.raises(StoragePathTraversalError):
        store.resolve_uri("file:///etc/passwd")
    with pytest.raises(StoragePathTraversalError):
        store.glob_sync("file:///etc/*.txt")


@pytest.mark.parametrize("dangling", [False, True], ids=["existing-outside", "dangling-outside"])
@pytest.mark.parametrize(
    "operation",
    ["read", "write_overwrite_true", "write_overwrite_false"],
    ids=["read", "write-overwrite", "write-excl"],
)
def test_local_store_symlink_escape_blocked_on_fast_path_ops(tmp_path: Path, dangling: bool, operation: str) -> None:
    """Single-segment escaping symlinks raise StoragePathTraversalError across read, overwrite, and exclusive writes."""
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()

    outside_file = outside / "secret.txt"
    if not dangling:
        outside_file.write_bytes(b"outside-secret")

    escape_link = root / "escape.txt"
    escape_link.symlink_to(outside_file)
    store = LocalStore(str(root))

    with pytest.raises(StoragePathTraversalError):
        if operation == "read":
            store.read_bytes_sync("escape.txt")
        elif operation == "write_overwrite_true":
            store.write_bytes_sync("escape.txt", b"tampered", overwrite=True)
        else:
            store.write_bytes_sync("escape.txt", b"tampered", overwrite=False)

    if dangling:
        assert not outside_file.exists()
    else:
        assert outside_file.read_bytes() == b"outside-secret"


def test_local_store_in_root_symlink_eexist_raises_file_exists_not_traversal(tmp_path: Path) -> None:
    """An in-root symlink on overwrite=False raises FileExistsInStorageError rather than StoragePathTraversalError."""
    root = tmp_path / "root"
    root.mkdir()
    inside = root / "inside.txt"
    inside.write_bytes(b"inside")
    (root / "in_link.txt").symlink_to(inside)

    store = LocalStore(str(root))
    with pytest.raises(FileExistsInStorageError):
        store.write_bytes_sync("in_link.txt", b"new", overwrite=False)
    assert inside.read_bytes() == b"inside"


@pytest.mark.parametrize(
    "candidate",
    ["%2e%2e", "%2E%2E", "prefix%2foutside.txt", "prefix%5coutside.txt", "data%00.bin", "data\x00.bin"],
    ids=["pct-dots-lower", "pct-dots-upper", "pct-slash", "pct-backslash", "pct-nul", "raw-nul"],
)
@pytest.mark.parametrize(
    "operation",
    ["read", "write_overwrite_true", "write_overwrite_false"],
    ids=["read", "write-overwrite", "write-excl"],
)
def test_local_store_single_segment_encoded_controls_bypass_fast_path(
    tmp_path: Path, candidate: str, operation: str
) -> None:
    """Single-segment percent-encoded controls and NUL bytes bypass the fast path and raise StoragePathTraversalError."""
    store = LocalStore(str(tmp_path))

    with pytest.raises(StoragePathTraversalError):
        if operation == "read":
            store.read_bytes_sync(candidate)
        elif operation == "write_overwrite_true":
            store.write_bytes_sync(candidate, b"blocked", overwrite=True)
        else:
            store.write_bytes_sync(candidate, b"blocked", overwrite=False)


def test_path_containment_helpers_with_root_resolved_flag(tmp_path: Path) -> None:
    """Internal containment helpers preserve identical enforcement when root_resolved=True."""
    root = (tmp_path / "root").resolve()
    root.mkdir()
    outside = (tmp_path / "outside").resolve()
    outside.mkdir()
    outside_file = outside / "secret.txt"
    outside_file.write_bytes(b"secret")
    (root / "escape.txt").symlink_to(outside_file)
    subdir = root / "subdir"
    subdir.mkdir()

    assert ensure_path_within_root("nested/file.txt", root, root_resolved=True) == "nested/file.txt"
    assert ensure_path_within_root(".", root, root_resolved=True) == ""

    with pytest.raises(StoragePathTraversalError):
        ensure_path_within_root("escape.txt", root, root_resolved=True)
    with pytest.raises(StoragePathTraversalError):
        ensure_path_within_root("../outside/secret.txt", root, root_resolved=True)

    with pytest.raises(StorageOperationFailedError, match="storage root"):
        check_local_delete_target(root, root, recursive=True, root_resolved=True)
    with pytest.raises(StorageOperationFailedError, match="recursive=True"):
        check_local_delete_target(subdir, root, recursive=False, root_resolved=True)
    check_local_delete_target(subdir, root, recursive=True, root_resolved=True)


@pytest.mark.parametrize(
    ("uri", "expected_scheme", "expected_is_file"),
    [
        ("file:///tmp/data", "file", True),
        ("FILE:///tmp/data", "file", True),
        ("FiLe:///tmp/data", "file", True),
        ("MEMORY://bucket", "memory", False),
        ("LOCAL:///tmp/data", "local", False),
        ("HTTPS://example.com/path", "https", False),
        ("/tmp/foo://bar", None, False),
        ("relative/path", None, False),
    ],
)
def test_uri_scheme_normalization_helpers(uri: str, expected_scheme: str | None, expected_is_file: bool) -> None:
    """URI scheme helpers normalize schemes case-insensitively and ignore non-scheme colons."""
    assert extract_uri_scheme(uri) == expected_scheme
    assert is_file_uri(uri) is expected_is_file


@pytest.mark.parametrize(
    "remote_uri",
    [
        "http://example.com/bucket",
        "https://example.com/bucket",
        "HTTPS://example.com/bucket",
        "s3://bucket/prefix",
        "S3://bucket/prefix",
        "gs://bucket/prefix",
        "az://container/prefix",
        "abfs://container@acct/path",
        "ftp://example.com/pub",
        "memory://bucket",
    ],
)
def test_local_store_rejects_remote_uri_schemes_without_creating_dirs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, remote_uri: str
) -> None:
    """LocalStore rejects remote URI schemes case-insensitively without creating directories in CWD."""
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ValueError, match="Unsupported URI scheme for LocalStore"):
        LocalStore(remote_uri)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(not OBSTORE_INSTALLED, reason="obstore missing")
def test_obstore_uppercase_file_and_memory_schemes(tmp_path: Path) -> None:
    """ObStoreBackend recognizes uppercase FILE:// and MEMORY:// schemes."""
    from sqlspec.storage.backends.obstore import ObStoreBackend

    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_bytes(b"secret")
    (root / "escape.txt").symlink_to(outside / "secret.txt")

    file_store = ObStoreBackend(f"FILE://{root}")
    assert file_store.protocol == "file"
    assert file_store._is_local_store is True
    with pytest.raises(StoragePathTraversalError):
        file_store.resolve_uri(f"FILE://{outside / 'secret.txt'}")
    with pytest.raises(StoragePathTraversalError):
        file_store.resolve_uri("escape.txt")

    mem_store = ObStoreBackend("MEMORY://")
    assert mem_store.protocol == "memory"
    assert mem_store._is_local_store is False
    mem_store.write_bytes_sync("k.txt", b"ok")
    assert mem_store.read_bytes_sync("k.txt") == b"ok"


def test_ensure_path_within_root_follow_leaf_symlink_false(tmp_path: Path) -> None:
    """follow_leaf_symlink=False keeps leaf symlinks while rejecting escaping parent symlinks."""
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "target.txt").write_bytes(b"secret")
    (root / "leaf_link.txt").symlink_to(outside / "target.txt")
    (root / "dir_link").symlink_to(outside)

    assert ensure_path_within_root("leaf_link.txt", root, follow_leaf_symlink=False) == "leaf_link.txt"
    assert ensure_path_within_root("dir_link", root, follow_leaf_symlink=False) == "dir_link"
    assert ensure_path_within_root(root, root, follow_leaf_symlink=False) == ""
    with pytest.raises(StoragePathTraversalError):
        ensure_path_within_root("dir_link/target.txt", root, follow_leaf_symlink=False)
    with pytest.raises(StoragePathTraversalError):
        ensure_path_within_root("leaf_link.txt", root, follow_leaf_symlink=True)


@pytest.mark.parametrize("backend_kind", ["local", "fsspec"])
@pytest.mark.parametrize("chained", [False, True], ids=["direct-escape", "chained-escape"])
def test_local_copy_rejects_nested_escaping_symlinks(tmp_path: Path, backend_kind: str, chained: bool) -> None:
    """Directory copies reject nested and chained symlinks pointing outside the store root."""
    if backend_kind == "fsspec" and not FSSPEC_INSTALLED:
        pytest.skip("fsspec missing")

    root = tmp_path / "root"
    outside = tmp_path / "outside"
    (root / "src_dir").mkdir(parents=True)
    outside.mkdir()
    secret = outside / "secret.txt"
    secret.write_bytes(b"top-secret")

    if chained:
        inner = root / "inner"
        inner.mkdir()
        (inner / "esc.txt").symlink_to(secret)
        (root / "src_dir" / "sub_link").symlink_to(inner)
    else:
        (root / "src_dir" / "esc.txt").symlink_to(secret)

    if backend_kind == "local":
        store: object = LocalStore(str(root))
    else:
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        store = FSSpecBackend(f"file://{root}")

    with pytest.raises(StoragePathTraversalError):
        store.copy_sync("src_dir", "dst_dir")  # type: ignore[attr-defined]
    assert not (root / "dst_dir").exists()


@pytest.mark.parametrize("backend_kind", ["local", "fsspec", "obstore"])
def test_local_delete_and_move_operate_on_symlinks_without_dereferencing(tmp_path: Path, backend_kind: str) -> None:
    """delete, delete_many, and move act on the symlink entry itself instead of outside targets."""
    if backend_kind == "fsspec" and not FSSPEC_INSTALLED:
        pytest.skip("fsspec missing")
    if backend_kind == "obstore" and not OBSTORE_INSTALLED:
        pytest.skip("obstore missing")

    root = tmp_path / "root"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    outside_file = outside / "keep.txt"
    outside_file.write_bytes(b"keep")
    outside_dir = outside / "keep_dir"
    outside_dir.mkdir()
    (outside_dir / "nested.txt").write_bytes(b"nested")

    (root / "link_one.txt").symlink_to(outside_file)
    (root / "link_two.txt").symlink_to(outside_file)
    (root / "link_dir").symlink_to(outside_dir)
    (root / "dangling.txt").symlink_to(outside / "missing.txt")

    if backend_kind == "local":
        store: object = LocalStore(str(root))
    elif backend_kind == "fsspec":
        from sqlspec.storage.backends.fsspec import FSSpecBackend

        store = FSSpecBackend(f"file://{root}")
    else:
        from sqlspec.storage.backends.obstore import ObStoreBackend

        store = ObStoreBackend(f"file://{root}")

    store.delete_sync("link_dir")  # type: ignore[attr-defined]
    assert not (root / "link_dir").is_symlink()
    assert (outside_dir / "nested.txt").read_bytes() == b"nested"

    store.delete_many_sync(["link_one.txt", "dangling.txt"])  # type: ignore[attr-defined]
    assert not (root / "link_one.txt").is_symlink()
    assert not (root / "dangling.txt").is_symlink()
    assert outside_file.read_bytes() == b"keep"

    store.move_sync("link_two.txt", "moved_link.txt")  # type: ignore[attr-defined]
    assert not (root / "link_two.txt").is_symlink()
    assert (root / "moved_link.txt").is_symlink()
    assert outside_file.read_bytes() == b"keep"


@pytest.mark.parametrize(
    ("resolved_path", "base_path"),
    [
        ("", ""),
        (".", ""),
        ("./.", ""),
        ("/./.", ""),
        ("file:///", ""),
        ("file:///.", ""),
        ("bucket/prefix", "bucket/prefix"),
        ("bucket/prefix/./.", "bucket/prefix"),
    ],
)
def test_reject_remote_root_delete_normalizes_segments(resolved_path: str, base_path: str) -> None:
    """reject_remote_root_delete refuses normalized root paths with or without base_path."""
    with pytest.raises(StorageOperationFailedError, match="storage root"):
        reject_remote_root_delete(resolved_path, base_path)
