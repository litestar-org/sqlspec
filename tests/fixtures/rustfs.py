"""RustFS-backed S3-compatible test helpers."""

from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from pytest_databases.docker.rustfs import RustfsService

__all__ = ("rustfs_filesystem", "rustfs_object_size")


def rustfs_filesystem(rustfs_service: "RustfsService") -> Any:
    """Create an S3 filesystem connected to the RustFS service."""
    pytest.importorskip("s3fs", reason="s3fs is required for RustFS S3 test setup")
    fsspec = pytest.importorskip("fsspec", reason="fsspec is required for RustFS S3 test setup")
    return fsspec.filesystem("s3", anon=False, **rustfs_service.fsspec_kwargs)


def rustfs_object_size(rustfs_service: "RustfsService", bucket_name: str, object_name: str) -> int:
    """Return the size of an object stored in RustFS."""
    info = rustfs_filesystem(rustfs_service).info(f"{bucket_name}/{object_name}")
    size = info.get("size")
    if isinstance(size, int):
        return size
    return 0
