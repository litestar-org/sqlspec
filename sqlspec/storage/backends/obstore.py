"""Object storage backend using obstore.

Implements the ObjectStoreProtocol using obstore for S3, GCS, Azure,
and local file storage.
"""

import asyncio
import contextlib
import inspect
import os
import shutil
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, cast, final, overload
from urllib.parse import urlparse

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import (
    StorageCapabilityError,
    StorageOperationFailedError,
    StoragePathTraversalError,
    with_cause,
)
from sqlspec.storage._arrow_payload import (
    StorageFormat,
    encode_arrow_payload,
    encode_arrow_to_async_sink,
    encode_arrow_to_sink,
    join_shielded,
    make_arrow_buffer_reader,
    read_parquet_buffer,
    read_parquet_table,
    validate_arrow_write_options,
)
from sqlspec.storage._arrow_stream import iter_parquet_row_groups, open_parquet_file, validate_parquet_stream_options
from sqlspec.storage._paths import (
    check_local_delete_target,
    ensure_path_within_root,
    extract_glob_static_prefix,
    extract_uri_scheme,
    is_file_destination,
    is_file_uri,
    match_glob,
    parse_file_uri_path,
    reject_parent_traversal,
    reject_remote_root_delete,
    resolve_storage_path,
    strip_storage_base_paths,
)
from sqlspec.storage._utils import (
    import_obstore,
    import_obstore_store,
    import_pyarrow,
    import_pyarrow_parquet,
    log_storage_event,
    sanitize_uri_for_log,
)
from sqlspec.storage.backends.base import AsyncArrowBatchIterator, AsyncObStoreStreamIterator

if TYPE_CHECKING:
    from obstore import Bytes
    from obstore.store import ObjectStore

    from sqlspec.protocols import AsyncWritableBytesSink, WritableBytesSink
    from sqlspec.typing import ArrowRecordBatch, ArrowTable

from sqlspec.storage.errors import (
    execute_async_storage_operation,
    execute_sync_storage_operation,
    is_missing_error,
    raise_storage_error,
)
from sqlspec.utils.module_loader import ensure_obstore
from sqlspec.utils.sync_tools import async_, exit_async_context
from sqlspec.utils.uuids import uuid4

_MAX_SIGN_EXPIRES_SECONDS: Final[int] = 604800
_SIGNABLE_PROTOCOLS: Final[frozenset[str]] = frozenset({"s3", "gs", "gcs", "az", "azure"})
_SUPPORTED_WRITE_KWARGS: Final[frozenset[str]] = frozenset({
    "attributes",
    "tags",
    "mode",
    "use_multipart",
    "chunk_size",
    "max_concurrency",
})
_DIRECT_ARROW_FORMATS: Final[frozenset[str]] = frozenset({"parquet", "arrow-ipc", "csv"})
_SUPPORTED_WRITER_KWARGS: Final[frozenset[str]] = frozenset({
    "attributes",
    "tags",
    "mode",
    "buffer_size",
    "chunk_size",
    "max_concurrency",
})
_OBSTORE_ARROW_STORE_KWARGS: Final[frozenset[str]] = frozenset({
    "attributes",
    "tags",
    "mode",
    "use_multipart",
    "buffer_size",
    "chunk_size",
    "max_concurrency",
})
_STAGE_PREFIX: Final[str] = ".sqlspec-stage-"
_ATOMIC_COPY_CREATE_PROTOCOLS: Final[frozenset[str]] = frozenset({
    "memory",
    "file",
    "gs",
    "gcs",
    "az",
    "azure",
    "abfs",
    "abfss",
})
_S3_PROTOCOLS: Final[frozenset[str]] = frozenset({"s3", "s3a"})
_ASYNC_TO_BYTES_OFFLOAD_THRESHOLD: Final[int] = 65_536

__all__ = ("ObStoreBackend",)


@mypyc_attr(allow_interpreted_subclasses=True)
class ObStoreBackend:
    """Object storage backend using obstore.

    Implements ObjectStoreProtocol using obstore's Rust-based implementation
    for storage operations. Supports AWS S3, Google Cloud Storage, Azure Blob Storage,
    local filesystem, and HTTP endpoints.

    All synchronous methods use the *_sync suffix for consistency with async methods.

    Implementation Details & Invariants:
        - LocalStore Paths: For LocalStore, the base_path is already included in the store
          root (combined with the URI path; if base_path is absolute, Path division will
          use it directly). Hence, we use an empty prefix when resolving paths for LocalStore,
          whereas cloud stores use base_path as a prefix.
        - Native Streaming: Uses obstore's native streaming yielding Buffer objects, which
          are converted to bytes.
        - Seekable Streams: PyArrow's ParquetFile reads through obstore's seekable
          ``open_reader`` interface without draining the object into memory.
        - Thread Offloading: Uses async_() with a storage limiter to offload blocking
          PyArrow serialization/parsing to a thread pool, preventing event loop blocking.
    """

    __slots__ = ("_is_local_store", "_local_store_root", "base_path", "protocol", "store", "store_options", "store_uri")

    backend_type: ClassVar[str] = "obstore"

    def __init__(self, uri: str, **kwargs: Any) -> None:
        """Initialize obstore backend.

        Args:
            uri: Storage URI. Supported formats:
            - file:///absolute/path - Local filesystem
            - s3://bucket/prefix - AWS S3
            - gs://bucket/prefix - Google Cloud Storage
            - az://container/prefix - Azure Blob Storage
            - memory:// - In-memory storage (for testing)
            **kwargs: Additional options:
            - base_path (str): For local files (file://), this is combined with
            the URI path to form the storage root. For example:
            uri="file:///data" + base_path="uploads" → /data/uploads
                If base_path is absolute, it overrides the URI path (backward compat).
                For cloud storage, base_path is used as an object key prefix.
            - Other obstore configuration options (timeouts, credentials, etc.)
        """
        ensure_obstore()
        obs_store = import_obstore_store()
        base_path = kwargs.pop("base_path", "")

        self.store_uri = uri
        self.base_path = base_path.rstrip("/") if base_path else ""
        self.store_options = kwargs
        self.store: ObjectStore | Any
        self._is_local_store = False
        self._local_store_root = ""
        scheme = extract_uri_scheme(uri)
        self.protocol = scheme if scheme is not None else "file"
        try:
            if scheme == "memory":
                self.store = obs_store.MemoryStore()
            elif scheme == "file":
                path_str = parse_file_uri_path(uri)
                if path_str:
                    path_obj = Path(path_str)
                    if is_file_destination(path_obj):
                        path_str = str(path_obj.parent)
                    local_store_root_obj = Path(path_str)
                else:
                    local_store_root_obj = Path.cwd().resolve()
                if self.base_path:
                    local_store_root_obj /= self.base_path

                self._is_local_store = True
                self._local_store_root = str(local_store_root_obj.resolve())
                self.store = obs_store.LocalStore(self._local_store_root, mkdir=True)
            else:
                self.store = obs_store.from_url(uri, **kwargs)

            log_storage_event(
                "storage.backend.ready",
                backend_type=self.backend_type,
                protocol=self.protocol,
                operation="init",
                mode="sync",
                path=uri,
            )

        except StoragePathTraversalError:
            raise
        except Exception as exc:
            msg = f"Failed to initialize obstore backend for {sanitize_uri_for_log(uri)}"
            raise with_cause(StorageOperationFailedError(msg), exc) from exc

    @property
    def supports_signing(self) -> bool:
        """Whether this backend supports URL signing.

        Only S3, GCS, and Azure backends support pre-signed URLs.
        Local file storage does not support URL signing.

        Returns:
            True if the protocol supports signing, False otherwise.
        """
        return self.protocol in _SIGNABLE_PROTOCOLS

    @classmethod
    def from_config(cls, config: "dict[str, Any]") -> "ObStoreBackend":
        """Create backend from configuration dictionary."""
        store_uri = config["store_uri"]
        base_path = config.get("base_path", "")
        store_options = config.get("store_options", {})

        kwargs = dict(store_options)
        if base_path:
            kwargs["base_path"] = base_path

        return cls(uri=store_uri, **kwargs)

    def resolve_uri(self, path: "str | Path") -> str:
        """Resolve a backend-relative path to an unsigned address.

        Args:
            path: The same backend-relative path accepted by read and write methods.

        Returns:
            An absolute filesystem path for local stores or a protocol-qualified
            URI for remote stores. The target does not need to exist.
        """
        resolved_path = self._resolve_path(path)
        if getattr(self, "_is_local_store", False):
            return str((Path(self._local_store_root) / resolved_path).resolve())

        parsed = urlparse(self.store_uri)
        joined_path = "/".join(part.strip("/") for part in (parsed.path, resolved_path) if part.strip("/"))
        authority = f"{parsed.scheme}://{parsed.netloc}"
        address = f"{authority}/{joined_path}" if parsed.netloc else f"{authority}{joined_path}"
        if parsed.query:
            address = f"{address}?{parsed.query}"
        if parsed.fragment:
            address = f"{address}#{parsed.fragment}"
        return address

    def read_bytes_sync(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Read bytes using obstore synchronously."""
        _ = kwargs
        resolved_path = self._resolve_path(path)
        if getattr(self, "_is_local_store", False):
            target: Callable[[], bytes] = (Path(self._local_store_root) / resolved_path).read_bytes
        else:
            target = partial(_read_obstore_bytes, self.store, resolved_path)
        result = execute_sync_storage_operation(
            target, backend=self.backend_type, operation="read_bytes", path=resolved_path
        )
        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="read_bytes",
            mode="sync",
            path=resolved_path,
        )
        return result

    def write_bytes_sync(self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any) -> None:
        """Write bytes using obstore synchronously."""
        options = _resolve_obstore_put_options(overwrite, kwargs)
        resolved_path = self._resolve_path(path)
        execute_sync_storage_operation(
            partial(self.store.put, resolved_path, data, **options),
            backend=self.backend_type,
            operation="write_bytes",
            path=resolved_path,
        )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="write_bytes",
            mode="sync",
            path=resolved_path,
        )

    def read_text_sync(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read text using obstore synchronously."""
        return self.read_bytes_sync(path, **kwargs).decode(encoding)

    def write_text_sync(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write text using obstore synchronously."""
        self.write_bytes_sync(path, data.encode(encoding), overwrite=overwrite, **kwargs)

    def list_objects_sync(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> "list[str]":
        """List objects using obstore synchronously as sorted backend-relative POSIX keys."""
        _ = kwargs
        resolved_prefix = self._resolve_list_prefix(prefix)
        paths = self._list_resolved_sync(resolved_prefix, recursive)
        log_storage_event(
            "storage.list",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="list_objects",
            mode="sync",
            path=resolved_prefix,
            count=len(paths),
        )
        return paths

    def exists_sync(self, path: "str | Path", **kwargs: Any) -> bool:
        """Check if object exists using obstore synchronously."""
        _ = kwargs
        resolved_path = self._resolve_path(path)
        try:
            self.store.head(resolved_path)  # pyright: ignore[reportUnknownMemberType]
        except Exception:
            log_storage_event(
                "storage.read",
                backend_type=self.backend_type,
                protocol=self.protocol,
                operation="exists",
                mode="sync",
                path=str(path),
                exists=False,
            )
            return False
        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="exists",
            mode="sync",
            path=resolved_path,
            exists=True,
        )
        return True

    def delete_sync(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Delete an object or prefix using obstore synchronously.

        Args:
            path: Path relative to ``base_path``.
            recursive: Allow deleting directories on local ``file://`` stores or deleting all
                objects matching a prefix on non-local stores.
            missing_ok: Tolerate already-missing objects or empty prefixes.
            **kwargs: Unused backend options.

        Raises:
            FileNotFoundInStorageError: If ``missing_ok`` is False and the object or prefix does not exist.
            StorageOperationFailedError: If ``path`` is the store root, or a local directory when
                ``recursive`` is False.
        """
        _ = kwargs
        if self._is_local_store:
            resolved_path = self._resolve_path(path, follow_leaf_symlink=False)
            directory, symlink_target = self._local_delete_target(resolved_path, recursive=recursive)
            if symlink_target is not None:
                operation: Callable[[], Any] = partial(symlink_target.unlink, missing_ok=missing_ok)
            elif directory is not None:
                operation = partial(_rmtree_local_dir, directory, missing_ok)
            else:
                operation = partial(_delete_obstore_single_sync, self.store, resolved_path, missing_ok)
            execute_sync_storage_operation(operation, backend=self.backend_type, operation="delete", path=resolved_path)
        elif recursive:
            resolved_path = self._resolve_path(path)
            reject_remote_root_delete(resolved_path, self.base_path)
            targets = self._list_delete_targets_sync(str(path), resolved_path)
            if not targets:
                if not missing_ok:
                    raise_storage_error(
                        FileNotFoundError(resolved_path),
                        backend=self.backend_type,
                        operation="delete",
                        path=resolved_path,
                    )
            else:
                self._delete_resolved_batch_sync(targets, missing_ok=missing_ok, operation="delete")
        else:
            resolved_path = self._resolve_path(path)
            execute_sync_storage_operation(
                partial(_delete_obstore_single_sync, self.store, resolved_path, missing_ok),
                backend=self.backend_type,
                operation="delete",
                path=resolved_path,
            )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="delete",
            mode="sync",
            path=resolved_path,
        )

    def delete_many_sync(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Delete multiple objects using obstore batch deletion synchronously.

        Args:
            paths: Backend-relative object paths to delete.
            missing_ok: Tolerate already-missing keys and fall back to per-key deletion when a
                batch delete raises a missing-object error.
            **kwargs: Unused backend options.

        Raises:
            FileNotFoundInStorageError: If ``missing_ok`` is False and a key does not exist.
            StorageOperationFailedError: If deleting a local root or directory, or on backend errors.
        """
        _ = kwargs
        is_local = self._is_local_store
        resolved_paths = [self._resolve_path(path, follow_leaf_symlink=not is_local) for path in paths]
        if not resolved_paths:
            return
        if is_local:
            symlink_targets: list[tuple[str, Path]] = []
            batch_paths: list[str] = []
            for resolved_path in resolved_paths:
                _, symlink_target = self._local_delete_target(resolved_path, recursive=False)
                if symlink_target is not None:
                    symlink_targets.append((resolved_path, symlink_target))
                else:
                    batch_paths.append(resolved_path)
            for link_key, link_target in symlink_targets:
                execute_sync_storage_operation(
                    partial(link_target.unlink, missing_ok=missing_ok),
                    backend=self.backend_type,
                    operation="delete_many",
                    path=link_key,
                )
            if batch_paths:
                self._delete_resolved_batch_sync(batch_paths, missing_ok=missing_ok, operation="delete_many")
        else:
            self._delete_resolved_batch_sync(resolved_paths, missing_ok=missing_ok, operation="delete_many")
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="delete_many",
            mode="sync",
            path=resolved_paths[0],
            count=len(resolved_paths),
        )

    def copy_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Copy object using obstore synchronously."""
        _ = kwargs
        source_path = self._resolve_path(source)
        dest_path = self._resolve_path(destination)
        execute_sync_storage_operation(
            partial(self.store.copy, source_path, dest_path),
            backend=self.backend_type,
            operation="copy",
            path=f"{source_path}->{dest_path}",
        )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="copy",
            mode="sync",
            source_path=source_path,
            destination_path=dest_path,
        )

    def move_sync(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Move object using obstore synchronously."""
        _ = kwargs
        source_path = self._resolve_path(source, follow_leaf_symlink=False)
        dest_path = self._resolve_path(destination, follow_leaf_symlink=False)
        if source_path == dest_path:
            execute_sync_storage_operation(
                partial(self.store.head, source_path),
                backend=self.backend_type,
                operation="move",
                path=f"{source_path}->{dest_path}",
            )
        else:
            execute_sync_storage_operation(
                partial(self.store.rename, source_path, dest_path),
                backend=self.backend_type,
                operation="move",
                path=f"{source_path}->{dest_path}",
            )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="move",
            mode="sync",
            source_path=source_path,
            destination_path=dest_path,
        )

    def glob_sync(self, pattern: str, **kwargs: Any) -> "list[str]":
        """Find objects matching pattern synchronously as sorted backend-relative POSIX keys.

        Lists objects under the pattern's static directory prefix and filters
        them client-side. ``*`` and ``?`` match within one path segment and
        ``**`` spans zero or more segments, matching the local and fsspec backends.
        """
        _ = kwargs
        if not pattern:
            return []
        reject_parent_traversal(pattern)
        if getattr(self, "_is_local_store", False):
            normalized_pattern = parse_file_uri_path(pattern) if is_file_uri(pattern) else pattern
            pattern_path = Path(normalized_pattern)
            if pattern_path.is_absolute() and self._local_store_root:
                try:
                    rel_pattern = pattern_path.relative_to(Path(self._local_store_root)).as_posix()
                except ValueError as exc:
                    raise with_cause(StoragePathTraversalError(pattern, self._local_store_root), exc) from exc
            else:
                rel_pattern = normalized_pattern
            resolved_pattern = rel_pattern
            list_prefix = extract_glob_static_prefix(rel_pattern)
        else:
            rel_pattern = resolve_storage_path(pattern, "", self.protocol, strip_file_scheme=True).lstrip("/")
            clean_base = self.base_path.strip("/")
            resolved_pattern = f"{self.base_path.rstrip('/')}/{rel_pattern}" if clean_base else rel_pattern
            static_prefix = extract_glob_static_prefix(rel_pattern)
            list_prefix = f"{clean_base}/{static_prefix}" if clean_base else static_prefix
        all_objects = self._list_resolved_sync(list_prefix, recursive=True)
        results = [obj for obj in all_objects if match_glob(rel_pattern, obj)]
        log_storage_event(
            "storage.list",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="glob",
            mode="sync",
            path=resolved_pattern,
            count=len(results),
        )
        return results

    def get_metadata_sync(self, path: "str | Path", **kwargs: Any) -> "dict[str, object]":
        """Get object metadata using obstore synchronously."""
        _ = kwargs
        resolved_path = self._resolve_path(path)

        try:
            metadata = self.store.head(resolved_path)
        except Exception:
            return {"path": resolved_path, "exists": False}
        else:
            result = {
                "path": resolved_path,
                "exists": True,
                "size": metadata.get("size"),
                "last_modified": metadata.get("last_modified"),
                "e_tag": metadata.get("e_tag"),
                "version": metadata.get("version"),
            }
            metadata_dict = cast("dict[str, Any]", metadata)
            if custom_metadata := metadata_dict.get("metadata"):
                result["custom_metadata"] = custom_metadata
            return result

    def is_object_sync(self, path: "str | Path") -> bool:
        """Check if path is an object using obstore synchronously."""
        resolved_path = self._resolve_path(path)
        return self.exists_sync(path) and not str(path).endswith("/") and not resolved_path.endswith("/")

    def is_path_sync(self, path: "str | Path") -> bool:
        """Check if path is a prefix/directory using obstore synchronously."""
        raw = str(path)
        resolved_path = self._resolve_path(path)

        if raw.endswith("/") or resolved_path.endswith("/"):
            return True

        try:
            prefix = "" if not raw else f"{raw}/"
            objects = self.list_objects_sync(prefix=prefix, recursive=True)
            return len(objects) > 0
        except Exception:
            return False

    def read_arrow_sync(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Read Arrow table using obstore synchronously."""
        pq = import_pyarrow_parquet()
        resolved_path = self._resolve_path(path)
        if getattr(self, "_is_local_store", False):
            target: Callable[[], ArrowTable] = partial(
                read_parquet_table, str(Path(self._local_store_root) / resolved_path), pq_module=pq, **kwargs
            )
        else:
            target = partial(_read_obstore_arrow_table, self.store, resolved_path, pq, kwargs)
        result = execute_sync_storage_operation(
            target, backend=self.backend_type, operation="read_arrow", path=resolved_path
        )
        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="read_arrow",
            mode="sync",
            path=resolved_path,
        )
        return result

    def supports_direct_arrow_write(self, file_format: "StorageFormat", *, overwrite: bool = True) -> bool:
        """Return whether ObStoreBackend can stream the given Arrow format directly.

        Args:
            file_format: Target Arrow serialization format.
            overwrite: Whether replacing an existing destination object is permitted.

        Returns:
            True when file_format is parquet, arrow-ipc, or csv and either overwrite is True
            or the store supports atomic conditional copy for staged create-only streams.
        """
        return file_format in _DIRECT_ARROW_FORMATS and (bool(overwrite) or self._supports_atomic_copy_create())

    def open_write_stream_sync(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractContextManager[WritableBytesSink]":
        """Open a synchronous multipart byte sink that aborts on unhandled exceptions.

        Args:
            path: Destination object path relative to the store or base path.
            overwrite: Whether an existing destination may be overwritten.
            **kwargs: Optional writer settings (attributes, tags, buffer_size,
                chunk_size, max_concurrency, mode).

        Returns:
            Context manager entering a writable byte sink backed by obstore.open_writer.

        Raises:
            StoragePathTraversalError: If path escapes the store root.
            StorageCapabilityError: If overwrite=False is unsupported on the store or options.
            TypeError: If unsupported keyword arguments are supplied.
            ValueError: If writer options conflict or specify non-positive buffer sizes.
        """
        resolved_path = self._resolve_path(path)
        log_fields = {"protocol": self.protocol, "operation": "write_stream", "mode": "sync"}
        if not overwrite or kwargs.get("mode") == "create":
            writer_options = self._prepare_create_only_stream_options(overwrite, kwargs)
            stage = _obstore_stage_key(resolved_path)
            return _ObstoreStagedCreateStream(
                self.store, stage, resolved_path, writer_options, backend_type=self.backend_type, log_fields=log_fields
            )
        writer_options = _resolve_obstore_writer_options(kwargs)
        return _ObstoreWriteStream(
            self.store, resolved_path, writer_options, backend_type=self.backend_type, log_fields=log_fields
        )

    def open_write_stream_async(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractAsyncContextManager[AsyncWritableBytesSink]":
        """Open an asynchronous multipart byte sink with shielded abort on error or cancellation.

        Args:
            path: Destination object path relative to the store or base path.
            overwrite: Whether an existing destination may be overwritten.
            **kwargs: Optional writer settings (attributes, tags, buffer_size,
                chunk_size, max_concurrency, mode).

        Returns:
            Async context manager entering a byte sink backed by obstore.open_writer_async.

        Raises:
            StoragePathTraversalError: If path escapes the store root.
            StorageCapabilityError: If overwrite=False is unsupported on the store or options.
            TypeError: If unsupported keyword arguments are supplied.
            ValueError: If writer options conflict or specify non-positive buffer sizes.
        """
        resolved_path = self._resolve_path(path)
        log_fields = {"protocol": self.protocol, "operation": "write_stream", "mode": "async"}
        if not overwrite or kwargs.get("mode") == "create":
            writer_options = self._prepare_create_only_stream_options(overwrite, kwargs)
            stage = _obstore_stage_key(resolved_path)
            return _AsyncObstoreStagedCreateStream(
                self.store, stage, resolved_path, writer_options, backend_type=self.backend_type, log_fields=log_fields
            )
        writer_options = _resolve_obstore_writer_options(kwargs)
        return _AsyncObstoreWriteStream(
            self.store, resolved_path, writer_options, backend_type=self.backend_type, log_fields=log_fields
        )

    def write_arrow_sync(
        self, path: "str | Path", table: "ArrowTable", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write an Arrow table via direct streaming or atomic buffered put when overwrite is False.

        Args:
            path: Destination object path relative to the store or base path.
            table: Arrow table to serialize and write.
            overwrite: Whether to overwrite an existing object or enforce atomic create.
            **kwargs: Format hint, compression, PyArrow writer options, and ObStore options.
        """
        import_pyarrow()
        resolved_path = self._resolve_path(path)
        format_hint, compression, merged_write_options, store_kwargs = _split_obstore_arrow_write_kwargs(kwargs)

        explicit_mode = store_kwargs.get("mode")
        if not overwrite and explicit_mode is not None and explicit_mode != "create":
            msg = f"Conflicting write options: overwrite=False requires mode='create', got mode={explicit_mode!r}"
            raise ValueError(msg)
        is_conditional_mode = explicit_mode is not None and explicit_mode not in ("overwrite", "create")
        is_create_only = (not overwrite) or (explicit_mode == "create")
        if not is_create_only and not is_conditional_mode:
            store_kwargs.pop("use_multipart", None)
            writer_options = _resolve_obstore_writer_options(store_kwargs)

            def _do_stream_write() -> None:
                with _ObstoreWriteStream(
                    self.store, resolved_path, writer_options, backend_type=self.backend_type, log_fields=None
                ) as sink:
                    encode_arrow_to_sink(
                        table,
                        sink,
                        format_hint=format_hint,
                        compression=compression,
                        write_options=merged_write_options,
                    )

            execute_sync_storage_operation(
                _do_stream_write, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )
        elif is_create_only and self._can_stream_create_only(store_kwargs):
            stage_store_kwargs = {k: v for k, v in store_kwargs.items() if k not in {"mode", "use_multipart"}}
            writer_options = _resolve_obstore_writer_options(stage_store_kwargs)
            stage = _obstore_stage_key(resolved_path)

            def _do_staged_stream_write() -> None:
                with _ObstoreStagedCreateStream(
                    self.store, stage, resolved_path, writer_options, backend_type=self.backend_type, log_fields=None
                ) as sink:
                    encode_arrow_to_sink(
                        table,
                        sink,
                        format_hint=format_hint,
                        compression=compression,
                        write_options=merged_write_options,
                    )

            execute_sync_storage_operation(
                _do_staged_stream_write, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )
        else:
            buffer_size = store_kwargs.pop("buffer_size", None)
            chunk_size = store_kwargs.get("chunk_size")
            _validate_obstore_buffer_sizes(buffer_size, chunk_size)
            if buffer_size is not None and chunk_size is None:
                store_kwargs["chunk_size"] = buffer_size

            put_options = _resolve_obstore_put_options(overwrite, store_kwargs)

            def _do_buffered_write() -> None:
                payload = encode_arrow_payload(
                    table, format_hint, compression=compression, write_options=merged_write_options
                )
                self.store.put(resolved_path, payload, **put_options)

            execute_sync_storage_operation(
                _do_buffered_write, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )

        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="write_arrow",
            mode="sync",
            path=resolved_path,
        )

    def stream_read_sync(self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any) -> Iterator[bytes]:
        """Stream bytes using obstore's native streaming synchronously.

        Uses obstore's sync streaming iterator which yields chunks without
        loading the entire file into memory, for both local and remote backends.

        Yields:
            Chunks of bytes from the file, with size determined by chunk_size (default: 65536 bytes).
        """
        _ = kwargs
        resolved_path = self._resolve_path(path)
        chunk_size = chunk_size or 65536

        result = execute_sync_storage_operation(
            partial(self.store.get, resolved_path),
            backend=self.backend_type,
            operation="stream_read",
            path=resolved_path,
        )

        for chunk in result.stream(min_chunk_size=chunk_size):
            yield bytes(chunk)

    def stream_arrow_sync(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> "Iterator[ArrowRecordBatch]":
        """Stream Arrow record batches using obstore's native streaming synchronously.

        For each matching file, PyArrow reads through obstore's seekable reader.

        Yields:
            Arrow record batches in file and row-group order.
        """
        obs = import_obstore()

        validate_parquet_stream_options(pattern, file_format, batch_size)
        pq = import_pyarrow_parquet()
        read_buffer_bytes = kwargs.pop("read_buffer_bytes", 16_777_216)
        arrow_schema = kwargs.pop("arrow_schema", None)
        for obj_path in self.glob_sync(pattern):
            resolved_path = self._resolve_path(obj_path)
            reader = execute_sync_storage_operation(
                partial(_open_obstore_reader, obs, self.store, resolved_path, read_buffer_bytes),
                backend=self.backend_type,
                operation="stream_open",
                path=resolved_path,
            )
            with _ObStoreFileProxy(reader) as stream:
                parquet_file = execute_sync_storage_operation(
                    partial(open_parquet_file, stream, pq_module=pq),
                    backend=self.backend_type,
                    operation="stream_arrow",
                    path=resolved_path,
                )
                yield from iter_parquet_row_groups(
                    parquet_file, batch_size=batch_size, arrow_schema=arrow_schema, **kwargs
                )

    @overload
    def sign_sync(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    def sign_sync(self, paths: "list[str]", expires_in: int = 3600, for_upload: bool = False) -> "list[str]": ...
    def sign_sync(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) for the object(s).

        Args:
            paths: Single object path or list of paths to sign.
            expires_in: URL expiration time in seconds (default: 3600, max: 604800 = 7 days).
            for_upload: Whether the URL is for upload (PUT) vs download (GET).

        Returns:
            Single signed URL string if paths is a string, or list of signed URLs
            if paths is a list. Preserves input type for convenience.
        """
        obs = import_obstore()

        method, expires_delta, resolved_paths, is_single = self._prepare_sign_request(paths, expires_in, for_upload)

        try:
            signed_urls: list[str] = obs.sign(self.store, method, resolved_paths, expires_delta)
            return signed_urls[0] if is_single else signed_urls
        except Exception as exc:
            msg = f"Failed to generate signed URL(s) for {resolved_paths}"
            raise with_cause(StorageOperationFailedError(msg), exc) from exc

    async def read_bytes_async(self, path: "str | Path", **kwargs: Any) -> bytes:
        """Read bytes from storage asynchronously."""
        _ = kwargs
        resolved_path = await self._resolve_path_async(path)
        if getattr(self, "_is_local_store", False):
            target: Callable[[], Awaitable[bytes]] = async_((Path(self._local_store_root) / resolved_path).read_bytes)
        else:
            target = partial(_read_obstore_bytes_async, self.store, resolved_path)
        data = await execute_async_storage_operation(
            target, backend=self.backend_type, operation="read_bytes", path=resolved_path
        )
        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="read_bytes",
            mode="async",
            path=resolved_path,
        )
        return data

    async def write_bytes_async(
        self, path: "str | Path", data: bytes, *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write bytes to storage asynchronously."""
        options = _resolve_obstore_put_options(overwrite, kwargs)
        resolved_path = await self._resolve_path_async(path)
        await execute_async_storage_operation(
            partial(self.store.put_async, resolved_path, data, **options),
            backend=self.backend_type,
            operation="write_bytes",
            path=resolved_path,
        )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="write_bytes",
            mode="async",
            path=resolved_path,
        )

    async def stream_read_async(
        self, path: "str | Path", chunk_size: "int | None" = None, **kwargs: Any
    ) -> AsyncIterator[bytes]:
        """Stream bytes from storage asynchronously.

        Uses obstore's native async streaming to yield chunks of bytes
        without buffering the entire file into memory.
        """
        _ = kwargs
        resolved_path = await self._resolve_path_async(path)
        effective_chunk_size = chunk_size or 65536

        result = await execute_async_storage_operation(
            partial(self.store.get_async, resolved_path),
            backend=self.backend_type,
            operation="stream_read",
            path=resolved_path,
        )
        try:
            stream = result.stream(min_chunk_size=effective_chunk_size)
        except TypeError:
            stream = result.stream()
        return AsyncObStoreStreamIterator(stream, effective_chunk_size)

    async def list_objects_async(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> "list[str]":
        """List objects in storage asynchronously as sorted backend-relative POSIX keys."""
        _ = kwargs
        resolved_prefix = (
            await async_(self._resolve_list_prefix)(prefix)
            if getattr(self, "_is_local_store", False)
            else self._resolve_list_prefix(prefix)
        )

        results = await execute_async_storage_operation(
            partial(self._list_resolved_async, resolved_prefix, recursive),
            backend=self.backend_type,
            operation="list_objects",
            path=resolved_prefix,
        )
        log_storage_event(
            "storage.list",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="list_objects",
            mode="async",
            path=resolved_prefix,
            count=len(results),
        )
        return results

    async def read_text_async(self, path: "str | Path", encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read text from storage asynchronously."""
        data = await self.read_bytes_async(path, **kwargs)
        return data.decode(encoding)

    async def write_text_async(
        self, path: "str | Path", data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write text to storage asynchronously."""
        encoded_data = data.encode(encoding)
        await self.write_bytes_async(path, encoded_data, overwrite=overwrite, **kwargs)

    async def exists_async(self, path: "str | Path", **kwargs: Any) -> bool:
        """Check if object exists in storage asynchronously."""
        _ = kwargs
        resolved_path = self._resolve_path(path)

        try:
            await self.store.head_async(resolved_path)
        except Exception:
            log_storage_event(
                "storage.read",
                backend_type=self.backend_type,
                protocol=self.protocol,
                operation="exists",
                mode="async",
                path=str(path),
                exists=False,
            )
            return False
        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="exists",
            mode="async",
            path=resolved_path,
            exists=True,
        )
        return True

    async def delete_async(
        self, path: "str | Path", *, recursive: bool = False, missing_ok: bool = False, **kwargs: Any
    ) -> None:
        """Delete an object or prefix from storage asynchronously."""
        _ = kwargs
        if self._is_local_store:
            resolved_path, directory, symlink_target = await async_(self._prepare_local_delete_async_sync)(
                path, recursive=recursive
            )
            if symlink_target is not None:
                operation: Callable[[], Awaitable[Any]] = async_(partial(symlink_target.unlink, missing_ok=missing_ok))
            elif directory is not None:
                operation = async_(partial(_rmtree_local_dir, directory, missing_ok))
            else:
                operation = partial(_delete_obstore_single_async, self.store, resolved_path, missing_ok)
            await execute_async_storage_operation(
                operation, backend=self.backend_type, operation="delete", path=resolved_path
            )
        elif recursive:
            resolved_path = self._resolve_path(path)
            reject_remote_root_delete(resolved_path, self.base_path)
            targets = await self._list_delete_targets_async(str(path), resolved_path)
            if not targets:
                if not missing_ok:
                    raise_storage_error(
                        FileNotFoundError(resolved_path),
                        backend=self.backend_type,
                        operation="delete",
                        path=resolved_path,
                    )
            else:
                await self._delete_resolved_batch_async(targets, missing_ok=missing_ok, operation="delete")
        else:
            resolved_path = self._resolve_path(path)
            await execute_async_storage_operation(
                partial(_delete_obstore_single_async, self.store, resolved_path, missing_ok),
                backend=self.backend_type,
                operation="delete",
                path=resolved_path,
            )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="delete",
            mode="async",
            path=resolved_path,
        )

    async def delete_many_async(self, paths: "Iterable[str | Path]", *, missing_ok: bool = True, **kwargs: Any) -> None:
        """Delete multiple objects from storage asynchronously."""
        _ = kwargs
        path_list = list(paths)
        if not path_list:
            return
        if self._is_local_store:
            resolved_paths, symlink_targets, batch_paths = await async_(self._prepare_local_delete_many_sync)(path_list)
            for link_key, link_target in symlink_targets:
                await execute_async_storage_operation(
                    async_(partial(link_target.unlink, missing_ok=missing_ok)),
                    backend=self.backend_type,
                    operation="delete_many",
                    path=link_key,
                )
            if batch_paths:
                await self._delete_resolved_batch_async(batch_paths, missing_ok=missing_ok, operation="delete_many")
        else:
            resolved_paths = [self._resolve_path(path) for path in path_list]
            await self._delete_resolved_batch_async(resolved_paths, missing_ok=missing_ok, operation="delete_many")
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="delete_many",
            mode="async",
            path=resolved_paths[0],
            count=len(resolved_paths),
        )

    async def copy_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Copy object in storage asynchronously."""
        _ = kwargs
        source_path = await self._resolve_path_async(source)
        dest_path = await self._resolve_path_async(destination)

        await execute_async_storage_operation(
            partial(self.store.copy_async, source_path, dest_path),
            backend=self.backend_type,
            operation="copy",
            path=f"{source_path}->{dest_path}",
        )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="copy",
            mode="async",
            source_path=source_path,
            destination_path=dest_path,
        )

    async def move_async(self, source: "str | Path", destination: "str | Path", **kwargs: Any) -> None:
        """Move object in storage asynchronously."""
        _ = kwargs
        source_path = await self._resolve_path_async(source, follow_leaf_symlink=False)
        dest_path = await self._resolve_path_async(destination, follow_leaf_symlink=False)
        if source_path == dest_path:
            await execute_async_storage_operation(
                partial(self.store.head_async, source_path),
                backend=self.backend_type,
                operation="move",
                path=f"{source_path}->{dest_path}",
            )
        else:
            await execute_async_storage_operation(
                partial(self.store.rename_async, source_path, dest_path),
                backend=self.backend_type,
                operation="move",
                path=f"{source_path}->{dest_path}",
            )
        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="move",
            mode="async",
            source_path=source_path,
            destination_path=dest_path,
        )

    async def get_metadata_async(self, path: "str | Path", **kwargs: Any) -> "dict[str, object]":
        """Get object metadata from storage asynchronously."""
        _ = kwargs
        resolved_path = self._resolve_path(path)

        result: dict[str, object] = {}
        try:
            metadata = await self.store.head_async(resolved_path)
            result.update({
                "path": resolved_path,
                "exists": True,
                "size": metadata.get("size"),
                "last_modified": metadata.get("last_modified"),
                "e_tag": metadata.get("e_tag"),
                "version": metadata.get("version"),
            })
            metadata_dict = cast("dict[str, Any]", metadata)
            if custom_metadata := metadata_dict.get("metadata"):
                result["custom_metadata"] = custom_metadata

        except Exception:
            return {"path": resolved_path, "exists": False}
        else:
            return result

    async def read_arrow_async(self, path: "str | Path", **kwargs: Any) -> "ArrowTable":
        """Read Arrow table from storage asynchronously.

        Uses async_() with storage limiter to offload blocking PyArrow I/O to thread pool.
        """
        pq = import_pyarrow_parquet()
        resolved_path = self._resolve_path(path)
        if getattr(self, "_is_local_store", False):
            source: Any = str(Path(self._local_store_root) / resolved_path)
        else:
            source = await execute_async_storage_operation(
                partial(_read_obstore_arrow_source_async, self.store, resolved_path),
                backend=self.backend_type,
                operation="read_arrow",
                path=resolved_path,
            )

        result = await execute_async_storage_operation(
            partial(async_(read_parquet_table), source, pq_module=pq, **kwargs),
            backend=self.backend_type,
            operation="read_arrow",
            path=resolved_path,
        )

        log_storage_event(
            "storage.read",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="read_arrow",
            mode="async",
            path=resolved_path,
        )
        return result

    async def write_arrow_async(
        self, path: "str | Path", table: "ArrowTable", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Write an Arrow table asynchronously via direct streaming or atomic buffered put_async.

        Args:
            path: Destination object path relative to the store or base path.
            table: Arrow table to serialize and write.
            overwrite: Whether to overwrite an existing object or enforce atomic create.
            **kwargs: Format hint, compression, PyArrow writer options, and ObStore options.
        """
        import_pyarrow()
        resolved_path = self._resolve_path(path)
        format_hint, compression, merged_write_options, store_kwargs = _split_obstore_arrow_write_kwargs(kwargs)

        explicit_mode = store_kwargs.get("mode")
        if not overwrite and explicit_mode is not None and explicit_mode != "create":
            msg = f"Conflicting write options: overwrite=False requires mode='create', got mode={explicit_mode!r}"
            raise ValueError(msg)
        is_conditional_mode = explicit_mode is not None and explicit_mode not in ("overwrite", "create")
        is_create_only = (not overwrite) or (explicit_mode == "create")
        if not is_create_only and not is_conditional_mode:
            store_kwargs.pop("use_multipart", None)
            writer_options = _resolve_obstore_writer_options(store_kwargs)

            async def _do_stream_write_async() -> None:
                stream_context = _AsyncObstoreWriteStream(
                    self.store, resolved_path, writer_options, backend_type=self.backend_type, log_fields=None
                )
                sink = await stream_context.__aenter__()
                stream_error: BaseException | None = None
                try:
                    chunk_size = writer_options.get("buffer_size", 1048576)
                    await encode_arrow_to_async_sink(
                        table,
                        sink,
                        format_hint=format_hint,
                        compression=compression,
                        write_options=merged_write_options,
                        chunk_size=chunk_size,
                    )
                except BaseException as caught:
                    stream_error = caught
                await exit_async_context(stream_context, stream_error)

            await execute_async_storage_operation(
                _do_stream_write_async, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )
        elif is_create_only and self._can_stream_create_only(store_kwargs):
            stage_store_kwargs = {k: v for k, v in store_kwargs.items() if k not in {"mode", "use_multipart"}}
            writer_options = _resolve_obstore_writer_options(stage_store_kwargs)
            stage = _obstore_stage_key(resolved_path)

            async def _do_staged_stream_write_async() -> None:
                stream_context = _AsyncObstoreStagedCreateStream(
                    self.store, stage, resolved_path, writer_options, backend_type=self.backend_type, log_fields=None
                )
                sink = await stream_context.__aenter__()
                stream_error: BaseException | None = None
                try:
                    chunk_size = writer_options.get("buffer_size", 1048576)
                    await encode_arrow_to_async_sink(
                        table,
                        sink,
                        format_hint=format_hint,
                        compression=compression,
                        write_options=merged_write_options,
                        chunk_size=chunk_size,
                    )
                except BaseException as caught:
                    stream_error = caught
                await exit_async_context(stream_context, stream_error)

            await execute_async_storage_operation(
                _do_staged_stream_write_async, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )
        else:
            buffer_size = store_kwargs.pop("buffer_size", None)
            chunk_size = store_kwargs.get("chunk_size")
            _validate_obstore_buffer_sizes(buffer_size, chunk_size)
            if buffer_size is not None and chunk_size is None:
                store_kwargs["chunk_size"] = buffer_size

            put_options = _resolve_obstore_put_options(overwrite, store_kwargs)

            async def _do_buffered_write_async() -> None:
                payload = await async_(encode_arrow_payload)(
                    table, format_hint, compression=compression, write_options=merged_write_options
                )
                await self.store.put_async(resolved_path, payload, **put_options)

            await execute_async_storage_operation(
                _do_buffered_write_async, backend=self.backend_type, operation="write_arrow", path=resolved_path
            )

        log_storage_event(
            "storage.write",
            backend_type=self.backend_type,
            protocol=self.protocol,
            operation="write_arrow",
            mode="async",
            path=resolved_path,
        )

    def stream_arrow_async(
        self, pattern: str, *, file_format: Literal["parquet"] = "parquet", batch_size: int = 65_536, **kwargs: Any
    ) -> AsyncIterator["ArrowRecordBatch"]:
        """Stream Arrow record batches from storage asynchronously.

        Args:
            pattern: Glob pattern to match files.
            file_format: Storage format. Only Parquet supports bounded batch streaming.
            batch_size: Maximum number of rows in each yielded record batch.
            **kwargs: Additional arguments passed to stream_arrow_sync().

        Returns:
            AsyncIterator yielding Arrow record batches.
        """
        return AsyncArrowBatchIterator(
            self.stream_arrow_sync(pattern, file_format=file_format, batch_size=batch_size, **kwargs)
        )

    @overload
    async def sign_async(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...
    @overload
    async def sign_async(self, paths: "list[str]", expires_in: int = 3600, for_upload: bool = False) -> "list[str]": ...
    async def sign_async(
        self, paths: "str | list[str]", expires_in: int = 3600, for_upload: bool = False
    ) -> "str | list[str]":
        """Generate signed URL(s) asynchronously.

        Args:
            paths: Single object path or list of paths to sign.
            expires_in: URL expiration time in seconds (default: 3600, max: 604800 = 7 days).
            for_upload: Whether the URL is for upload (PUT) vs download (GET).

        Returns:
            Single signed URL string if paths is a string, or list of signed URLs
            if paths is a list. Preserves input type for convenience.
        """
        obs = import_obstore()

        method, expires_delta, resolved_paths, is_single = self._prepare_sign_request(paths, expires_in, for_upload)

        try:
            signed_urls: list[str] = await obs.sign_async(self.store, method, resolved_paths, expires_delta)
            return signed_urls[0] if is_single else signed_urls
        except Exception as exc:
            msg = f"Failed to generate signed URL(s) for {resolved_paths}"
            raise with_cause(StorageOperationFailedError(msg), exc) from exc

    def _supports_atomic_copy_create(self) -> bool:
        """Return whether the underlying store supports atomic conditional copy (overwrite=False)."""
        if self.protocol in _ATOMIC_COPY_CREATE_PROTOCOLS:
            return True
        if self.protocol in _S3_PROTOCOLS:
            store_config = getattr(self.store, "config", None)
            has_store_setting = (
                bool(store_config.get("copy_if_not_exists")) if isinstance(store_config, dict) else False
            )
            return has_store_setting or bool(os.environ.get("AWS_COPY_IF_NOT_EXISTS"))
        return False

    def _can_stream_create_only(self, kwargs: "dict[str, Any]") -> bool:
        """Return whether create-only streaming can preserve the requested options on this store."""
        if not self._supports_atomic_copy_create():
            return False
        return not (
            self.protocol in _S3_PROTOCOLS and (kwargs.get("attributes") is not None or kwargs.get("tags") is not None)
        )

    def _prepare_create_only_stream_options(self, overwrite: bool, kwargs: "dict[str, Any]") -> "dict[str, Any]":
        """Validate create-only stream options and resolve options for the staged inner writer."""
        if kwargs:
            unsupported = sorted(k for k in kwargs if k not in _SUPPORTED_WRITER_KWARGS)
            if unsupported:
                names = ", ".join(unsupported)
                msg = f"Unsupported write stream keyword argument(s) for ObStoreBackend: {names}"
                raise TypeError(msg)
        mode = kwargs.get("mode")
        if not overwrite and mode is not None and mode != "create":
            msg = f"Conflicting write options: overwrite=False requires mode='create', got mode={mode!r}"
            raise ValueError(msg)
        if not self._supports_atomic_copy_create():
            msg = "Direct write streams do not support overwrite=False for this store"
            raise StorageCapabilityError(msg, capability="overwrite_false_stream")
        if self.protocol in _S3_PROTOCOLS and (kwargs.get("attributes") is not None or kwargs.get("tags") is not None):
            msg = "Direct create-only write streams on S3 do not preserve attributes or tags"
            raise StorageCapabilityError(msg, capability="overwrite_false_stream")
        stage_kwargs = {k: v for k, v in kwargs.items() if k != "mode"}
        return _resolve_obstore_writer_options(stage_kwargs)

    def _resolve_path(self, path: "str | Path", *, follow_leaf_symlink: bool = True) -> str:
        if getattr(self, "_is_local_store", False):
            return self._local_store_path(path, follow_leaf_symlink=follow_leaf_symlink)
        return resolve_storage_path(path, self.base_path, self.protocol, strip_file_scheme=True)

    async def _resolve_path_async(self, path: "str | Path", *, follow_leaf_symlink: bool = True) -> str:
        if getattr(self, "_is_local_store", False):
            return await async_(self._local_store_path)(path, follow_leaf_symlink=follow_leaf_symlink)
        return resolve_storage_path(path, self.base_path, self.protocol, strip_file_scheme=True)

    def _resolve_list_prefix(self, prefix: str) -> str:
        """Resolve a caller-supplied listing prefix to a store-relative one.

        A local store's root already contains ``base_path``, so resolving the
        prefix against ``base_path`` again would look for that segment twice and
        match nothing.

        Args:
            prefix: Caller-supplied listing prefix, possibly empty.

        Returns:
            The prefix as the store expects it, or ``""`` to list everything.
        """
        is_local = getattr(self, "_is_local_store", False)
        if not prefix:
            return "" if is_local else (self.base_path or "")
        if is_local:
            return self._local_store_path(prefix)
        return resolve_storage_path(prefix, self.base_path, self.protocol, strip_file_scheme=True)

    def _local_delete_target(self, resolved_path: str, *, recursive: bool) -> "tuple[Path | None, Path | None]":
        """Validate a local ``file://`` delete target and return ``(directory, symlink)``."""
        if not self._is_local_store:
            return None, None
        target = Path(self._local_store_root) / resolved_path
        check_local_delete_target(target, self._local_store_root, recursive=recursive)
        if target.is_symlink():
            return None, target
        return (target if target.is_dir() else None), None

    def _prepare_local_delete_async_sync(
        self, path: "str | Path", *, recursive: bool
    ) -> "tuple[str, Path | None, Path | None]":
        resolved_path = self._local_store_path(path, follow_leaf_symlink=False)
        directory, symlink_target = self._local_delete_target(resolved_path, recursive=recursive)
        return resolved_path, directory, symlink_target

    def _prepare_local_delete_many_sync(
        self, paths: "list[str | Path]"
    ) -> "tuple[list[str], list[tuple[str, Path]], list[str]]":
        resolved_paths = [self._local_store_path(path, follow_leaf_symlink=False) for path in paths]
        symlink_targets: list[tuple[str, Path]] = []
        batch_paths: list[str] = []
        for resolved_path in resolved_paths:
            _, symlink_target = self._local_delete_target(resolved_path, recursive=False)
            if symlink_target is not None:
                symlink_targets.append((resolved_path, symlink_target))
            else:
                batch_paths.append(resolved_path)
        return resolved_paths, symlink_targets, batch_paths

    def _list_delete_targets_sync(self, raw_path: str, resolved_path: str) -> "list[str]":
        clean_resolved = resolved_path.rstrip("/")
        prefix_only = raw_path.endswith("/")
        list_prefix = f"{clean_resolved}/" if prefix_only else clean_resolved
        batches = execute_sync_storage_operation(
            partial(self.store.list, list_prefix), backend=self.backend_type, operation="delete", path=resolved_path
        )
        child_prefix = f"{clean_resolved}/"
        targets: list[str] = []
        for batch in batches:
            for item in batch:
                key = item["path"]
                if key.startswith(child_prefix) or (not prefix_only and key == clean_resolved):
                    targets.append(key)
        return targets

    async def _list_delete_targets_async(self, raw_path: str, resolved_path: str) -> "list[str]":
        clean_resolved = resolved_path.rstrip("/")
        prefix_only = raw_path.endswith("/")
        list_prefix = f"{clean_resolved}/" if prefix_only else clean_resolved

        async def _collect() -> "list[str]":
            child_prefix = f"{clean_resolved}/"
            targets: list[str] = []
            async for batch in self.store.list_async(list_prefix):  # pyright: ignore[reportAttributeAccessIssue]
                for item in batch:
                    key = item["path"]
                    if key.startswith(child_prefix) or (not prefix_only and key == clean_resolved):
                        targets.append(key)
            return targets

        return await execute_async_storage_operation(
            _collect, backend=self.backend_type, operation="delete", path=resolved_path
        )

    def _delete_resolved_batch_sync(self, resolved_paths: "list[str]", *, missing_ok: bool, operation: str) -> None:
        if len(resolved_paths) == 1:
            single_path = resolved_paths[0]
            execute_sync_storage_operation(
                partial(_delete_obstore_single_sync, self.store, single_path, missing_ok),
                backend=self.backend_type,
                operation=operation,
                path=single_path,
            )
            return
        try:
            self.store.delete(resolved_paths)
        except Exception as exc:
            if missing_ok and is_missing_error(exc):
                for key in resolved_paths:
                    execute_sync_storage_operation(
                        partial(_delete_obstore_single_sync, self.store, key, True),
                        backend=self.backend_type,
                        operation=operation,
                        path=key,
                    )
            else:
                raise_storage_error(exc, backend=self.backend_type, operation=operation, path=resolved_paths[0])

    async def _delete_resolved_batch_async(
        self, resolved_paths: "list[str]", *, missing_ok: bool, operation: str
    ) -> None:
        if len(resolved_paths) == 1:
            single_path = resolved_paths[0]
            await execute_async_storage_operation(
                partial(_delete_obstore_single_async, self.store, single_path, missing_ok),
                backend=self.backend_type,
                operation=operation,
                path=single_path,
            )
            return
        try:
            await self.store.delete_async(resolved_paths)
        except Exception as exc:
            if missing_ok and is_missing_error(exc):
                for key in resolved_paths:
                    await execute_async_storage_operation(
                        partial(_delete_obstore_single_async, self.store, key, True),
                        backend=self.backend_type,
                        operation=operation,
                        path=key,
                    )
            else:
                raise_storage_error(exc, backend=self.backend_type, operation=operation, path=resolved_paths[0])

    def _local_store_path(self, path: "str | Path", *, follow_leaf_symlink: bool = True) -> str:
        """Resolve path for LocalStore, which expects relative paths from its root.

        Args:
            path: Caller-supplied storage path.
            follow_leaf_symlink: When ``False``, resolve parent directories without
                dereferencing a trailing symlink entry.

        Returns:
            The path relative to the store root.

        Raises:
            StoragePathTraversalError: If the path resolves outside the store root.
        """
        target: str | Path = path
        target_str = str(path)
        if is_file_uri(target_str):
            target = parse_file_uri_path(target_str)
        root = getattr(self, "_local_store_root", "") or str(Path.cwd().resolve())
        return ensure_path_within_root(target, root, follow_leaf_symlink=follow_leaf_symlink)

    def _list_resolved_sync(self, resolved_prefix: str, recursive: bool) -> "list[str]":
        """List object keys under a prefix that is already store-relative.

        Args:
            resolved_prefix: Prefix as the store expects it; ``""`` lists everything.
            recursive: Whether to descend into nested prefixes.

        Returns:
            Sorted backend-relative POSIX object keys.
        """
        if not recursive:
            result = execute_sync_storage_operation(
                partial(self.store.list_with_delimiter, resolved_prefix),
                backend=self.backend_type,
                operation="list_objects",
                path=resolved_prefix,
            )
            objects = [item["path"] for item in result["objects"]]
        else:
            batches = execute_sync_storage_operation(
                partial(self.store.list, resolved_prefix),
                backend=self.backend_type,
                operation="list_objects",
                path=resolved_prefix,
            )
            objects = [item["path"] for batch in batches for item in batch]
        return self._normalize_listed_keys(objects)

    async def _list_resolved_async(self, resolved_prefix: str, recursive: bool) -> "list[str]":
        if not recursive and hasattr(self.store, "list_with_delimiter_async"):
            result = await self.store.list_with_delimiter_async(resolved_prefix)
            objects = [item["path"] for item in result["objects"]]
        else:
            objects = []
            async for batch in self.store.list_async(resolved_prefix):  # pyright: ignore[reportAttributeAccessIssue]
                objects.extend(item["path"] for item in batch)
            if not recursive:
                clean_prefix = resolved_prefix.strip("/")
                base_depth = clean_prefix.count("/") + 1 if clean_prefix else 0
                objects = [obj for obj in objects if obj.lstrip("/").count("/") <= base_depth]
        if getattr(self, "_is_local_store", False):
            return await async_(self._normalize_listed_keys)(objects)
        return self._normalize_listed_keys(objects)

    def _normalize_listed_keys(self, objects: list[str]) -> list[str]:
        """Confine local keys or strip non-local ``base_path`` and return sorted relative keys."""
        if getattr(self, "_is_local_store", False):
            if self._local_store_root:
                objects = _filter_local_obstore_keys(objects, self._local_store_root)
            return sorted(objects)
        return strip_storage_base_paths(objects, self.base_path)

    def _prepare_sign_request(
        self, paths: "str | list[str]", expires_in: int, for_upload: bool
    ) -> "tuple[str, timedelta, list[str], bool]":
        if self.protocol not in _SIGNABLE_PROTOCOLS:
            msg = (
                f"URL signing is not supported for protocol '{self.protocol}'. "
                f"Only S3, GCS, and Azure backends support pre-signed URLs."
            )
            raise NotImplementedError(msg)

        if expires_in > _MAX_SIGN_EXPIRES_SECONDS:
            msg = f"expires_in cannot exceed {_MAX_SIGN_EXPIRES_SECONDS} seconds (7 days), got {expires_in}"
            raise ValueError(msg)

        method = "PUT" if for_upload else "GET"
        expires_delta = timedelta(seconds=expires_in)
        if isinstance(paths, str):
            path_list = [paths]
            is_single = True
        else:
            path_list = list(paths)
            is_single = False

        resolved_paths = [self._resolve_path(path) for path in path_list]
        return method, expires_delta, resolved_paths, is_single


def _rmtree_local_dir(directory: Path, missing_ok: bool) -> None:
    try:
        shutil.rmtree(directory)
    except FileNotFoundError:
        if not missing_ok:
            raise


def _delete_obstore_single_sync(store: Any, resolved_path: str, missing_ok: bool) -> None:
    try:
        store.delete(resolved_path)
    except Exception as exc:
        if missing_ok and is_missing_error(exc):
            return
        raise


async def _delete_obstore_single_async(store: Any, resolved_path: str, missing_ok: bool) -> None:
    try:
        await store.delete_async(resolved_path)
    except Exception as exc:
        if missing_ok and is_missing_error(exc):
            return
        raise


def _resolve_obstore_put_options(overwrite: bool, kwargs: "dict[str, Any]") -> "dict[str, Any]":
    """Validate and resolve obstore put options for byte writes.

    Args:
        overwrite: Whether an existing object may be replaced.
        kwargs: Caller-supplied ``obstore.put`` options.

    Returns:
        The options to pass to ``put``, with ``mode="create"`` when overwriting is disabled.

    Raises:
        TypeError: If an option is not an ``obstore.put`` option.
        ValueError: If ``overwrite=False`` is combined with a mode other than ``"create"``.
    """
    if kwargs:
        unsupported = [name for name in kwargs if name not in _SUPPORTED_WRITE_KWARGS]
        if unsupported:
            names = ", ".join(sorted(unsupported))
            msg = f"Unsupported write keyword argument(s) for ObStoreBackend: {names}"
            raise TypeError(msg)
    if overwrite:
        return kwargs
    explicit_mode = kwargs.get("mode")
    if explicit_mode is not None and explicit_mode != "create":
        msg = f"Conflicting write options: overwrite=False requires mode='create', got mode={explicit_mode!r}"
        raise ValueError(msg)
    return {**kwargs, "mode": "create"}


def _split_obstore_arrow_write_kwargs(
    kwargs: "dict[str, Any]",
) -> "tuple[StorageFormat, Any, dict[str, Any], dict[str, Any]]":
    """Validate Arrow write kwargs and return format hint, compression, PyArrow writer options, and obstore options."""
    format_hint: StorageFormat = kwargs.pop("format_hint", "parquet")
    if format_hint == "parquet":
        import_pyarrow_parquet()
    if format_hint not in _DIRECT_ARROW_FORMATS:
        msg = f"Arrow storage writes support only Parquet, Arrow IPC, and CSV formats, got {format_hint!r}"
        raise StorageCapabilityError(
            msg, capability="arrow_write", remediation="Write row payloads with the row storage APIs instead."
        )

    write_options_arg = kwargs.pop("write_options", None)
    merged_write_options: dict[str, Any] = dict(write_options_arg) if write_options_arg else {}
    store_kwargs: dict[str, Any] = {}
    has_compression_in_kwargs = "compression" in kwargs
    compression_arg = kwargs.pop("compression", None)

    for key, value in list(kwargs.items()):
        if key in _OBSTORE_ARROW_STORE_KWARGS:
            store_kwargs[key] = value
        else:
            merged_write_options[key] = value

    if has_compression_in_kwargs:
        compression = compression_arg
    elif "compression" in merged_write_options:
        compression = merged_write_options.get("compression")
    elif format_hint == "parquet":
        compression = "snappy"
    else:
        compression = None

    validate_arrow_write_options(format_hint, merged_write_options)
    return format_hint, compression, merged_write_options, store_kwargs


def _validate_obstore_buffer_sizes(buffer_size: Any, chunk_size: Any) -> None:
    """Reject conflicting or non-positive obstore buffer and chunk sizes."""
    if buffer_size is not None and chunk_size is not None and buffer_size != chunk_size:
        msg = f"Conflicting buffer sizes: buffer_size={buffer_size} and chunk_size={chunk_size}"
        raise ValueError(msg)
    if buffer_size is not None and buffer_size <= 0:
        msg = f"buffer_size must be positive, got {buffer_size}"
        raise ValueError(msg)
    if chunk_size is not None and chunk_size <= 0:
        msg = f"chunk_size must be positive, got {chunk_size}"
        raise ValueError(msg)


async def _read_obstore_bytes_async(store: Any, resolved_path: str) -> bytes:
    """Read bytes via obstore asynchronously, offloading large buffer copies off the event loop."""
    result = await store.get_async(resolved_path)
    bytes_obj = await result.bytes_async()
    if len(bytes_obj) > _ASYNC_TO_BYTES_OFFLOAD_THRESHOLD:
        return cast("bytes", await async_(bytes_obj.to_bytes)())
    return cast("bytes", bytes_obj.to_bytes())


def _read_obstore_arrow_table(store: Any, resolved_path: str, pq: Any, options: "dict[str, Any]") -> "ArrowTable":
    """Read an Arrow table via obstore using a zero-copy buffer reader."""
    result = store.get(resolved_path)
    return read_parquet_buffer(result.bytes(), pq_module=pq, **options)


async def _read_obstore_arrow_source_async(store: Any, resolved_path: str) -> Any:
    """Read an obstore object into a zero-copy Arrow buffer reader asynchronously."""
    result = await store.get_async(resolved_path)
    return make_arrow_buffer_reader(await result.bytes_async())


def _open_obstore_reader(obs: Any, store: Any, obj_path: str, read_buffer_bytes: int | None) -> Any:
    if read_buffer_bytes is not None:
        try:
            return obs.open_reader(store, obj_path, buffer_size=int(read_buffer_bytes))
        except TypeError:
            pass
    return obs.open_reader(store, obj_path)


def _read_obstore_bytes(store: Any, resolved_path: str) -> bytes:
    """Read bytes via obstore."""
    result = store.get(resolved_path)
    return cast("bytes", result.bytes().to_bytes())


class _ObStoreFileProxy:
    """Complete obstore's seekable reader interface for PyArrow."""

    __slots__ = ("_closed", "_reader")

    def __init__(self, reader: Any) -> None:
        self._reader = reader
        self._closed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def readable(self) -> bool:
        return not self._closed

    def seekable(self) -> bool:
        return not self._closed and bool(self._reader.seekable())

    def writable(self) -> bool:
        return False

    def read(self, size: int = -1) -> "Bytes":
        """Read from the object without copying obstore's buffer.

        Args:
            size: Maximum number of bytes to read, or a negative value to read to the end.

        Returns:
            An ``obstore.Bytes`` buffer, which PyArrow reads through the buffer protocol.
        """
        if size < 0:
            return cast("Bytes", self._reader.readall())
        return cast("Bytes", self._reader.read(size))

    def readinto(self, buffer: Any) -> int:
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def seek(self, offset: int, whence: int = 0) -> int:
        return cast("int", self._reader.seek(offset, whence))

    def tell(self) -> int:
        return cast("int", self._reader.tell())

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._reader.close()


def _resolve_obstore_writer_options(kwargs: "dict[str, Any]") -> "dict[str, Any]":
    """Validate and normalize keyword arguments for an overwriting obstore.open_writer or open_writer_async call.

    Args:
        kwargs: Raw writer keyword arguments. Callers route create-only writes to a staged stream first.

    Returns:
        Validated options dictionary suitable for open_writer and open_writer_async.

    Raises:
        TypeError: If unsupported keyword arguments are present.
        ValueError: If buffer sizes conflict or are non-positive.
    """
    if kwargs:
        unsupported = sorted(k for k in kwargs if k not in _SUPPORTED_WRITER_KWARGS)
        if unsupported:
            names = ", ".join(unsupported)
            msg = f"Unsupported write stream keyword argument(s) for ObStoreBackend: {names}"
            raise TypeError(msg)

    mode = kwargs.get("mode")
    if mode is not None and mode != "overwrite":
        msg = (
            f"Direct write streams do not support mode={mode!r}; use write_bytes or write_arrow for conditional writes."
        )
        raise StorageCapabilityError(msg, capability="conditional_write_stream")

    buffer_size = kwargs.get("buffer_size")
    chunk_size = kwargs.get("chunk_size")
    _validate_obstore_buffer_sizes(buffer_size, chunk_size)

    opts = dict(kwargs)
    opts.pop("mode", None)
    if chunk_size is not None and buffer_size is None:
        opts["buffer_size"] = chunk_size
    opts.pop("chunk_size", None)
    return opts


class _ObstoreWriteStreamBase:
    """Shared slotted state for sync and async obstore write streams."""

    __slots__ = ("_backend_type", "_entered", "_log_fields", "_resolved_path", "_store", "_writer_options")

    def __init__(
        self,
        store: Any,
        resolved_path: str,
        writer_options: "dict[str, Any]",
        *,
        backend_type: str,
        log_fields: "dict[str, Any] | None",
    ) -> None:
        self._store = store
        self._resolved_path = resolved_path
        self._writer_options = writer_options
        self._backend_type = backend_type
        self._log_fields = log_fields
        self._entered: Any = None


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _ObstoreWriteStream(_ObstoreWriteStreamBase):
    """Commit or abort one obstore multipart writer around a caller's write block."""

    __slots__ = ("_sink",)

    def __init__(
        self,
        store: Any,
        resolved_path: str,
        writer_options: "dict[str, Any]",
        *,
        backend_type: str,
        log_fields: "dict[str, Any] | None",
    ) -> None:
        super().__init__(store, resolved_path, writer_options, backend_type=backend_type, log_fields=log_fields)
        self._sink: _ObstoreSink | None = None

    def __enter__(self) -> "_ObstoreSink":
        obs = import_obstore()
        raw_writer = execute_sync_storage_operation(
            partial(obs.open_writer, self._store, self._resolved_path, **self._writer_options),
            backend=self._backend_type,
            operation="open_write_stream",
            path=self._resolved_path,
        )
        entered_writer = execute_sync_storage_operation(
            raw_writer.__enter__, backend=self._backend_type, operation="open_write_stream", path=self._resolved_path
        )
        self._entered = entered_writer
        sink = _ObstoreSink(entered_writer, backend=self._backend_type, path=self._resolved_path)
        self._sink = sink
        return sink

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        entered_writer = self._entered
        sink = self._sink
        if sink is not None:
            sink._closed = True
        if entered_writer is None:
            return
        if exc_type is None:
            execute_sync_storage_operation(
                partial(entered_writer.__exit__, None, None, None),
                backend=self._backend_type,
                operation="write_stream_close",
                path=self._resolved_path,
            )
            if self._log_fields is not None:
                log_storage_event(
                    "storage.write", backend_type=self._backend_type, path=self._resolved_path, **self._log_fields
                )
        else:
            with contextlib.suppress(Exception):
                entered_writer.__exit__(exc_type, exc, traceback)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AsyncObstoreWriteStream(_ObstoreWriteStreamBase):
    """Commit or abort one obstore async writer with shielded completion."""

    __slots__ = ("_sink",)

    def __init__(
        self,
        store: Any,
        resolved_path: str,
        writer_options: "dict[str, Any]",
        *,
        backend_type: str,
        log_fields: "dict[str, Any] | None",
    ) -> None:
        super().__init__(store, resolved_path, writer_options, backend_type=backend_type, log_fields=log_fields)
        self._sink: _AsyncObstoreSink | None = None

    async def __aenter__(self) -> "_AsyncObstoreSink":
        obs = import_obstore()
        raw_writer = execute_sync_storage_operation(
            partial(obs.open_writer_async, self._store, self._resolved_path, **self._writer_options),
            backend=self._backend_type,
            operation="open_write_stream",
            path=self._resolved_path,
        )
        entered_writer = await execute_async_storage_operation(
            raw_writer.__aenter__, backend=self._backend_type, operation="open_write_stream", path=self._resolved_path
        )
        self._entered = entered_writer
        sink = _AsyncObstoreSink(entered_writer, backend=self._backend_type, path=self._resolved_path)
        self._sink = sink
        return sink

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        entered_writer = self._entered
        sink = self._sink
        if sink is not None:
            sink._closed = True
        if entered_writer is None:
            return
        if exc_type is None:
            exit_fut = entered_writer.__aexit__(None, None, None)
            if inspect.isawaitable(exit_fut):
                await execute_async_storage_operation(
                    partial(join_shielded, asyncio.ensure_future(exit_fut)),
                    backend=self._backend_type,
                    operation="write_stream_close",
                    path=self._resolved_path,
                )
            if self._log_fields is not None:
                log_storage_event(
                    "storage.write", backend_type=self._backend_type, path=self._resolved_path, **self._log_fields
                )
        else:
            try:
                exit_fut = entered_writer.__aexit__(exc_type, exc, traceback)
                if inspect.isawaitable(exit_fut):
                    await join_shielded(asyncio.ensure_future(exit_fut), suppress_result=True)
            except Exception:
                return


def _obstore_stage_key(destination: str) -> str:
    """Construct a hidden stage key in the destination's parent prefix."""
    if "/" in destination:
        parent, _ = destination.rsplit("/", 1)
        return f"{parent}/{_STAGE_PREFIX}{uuid4().hex}" if parent else f"{_STAGE_PREFIX}{uuid4().hex}"
    return f"{_STAGE_PREFIX}{uuid4().hex}"


class _ObstoreStagedCreateStreamBase:
    """Shared slotted state for sync and async staged create-only obstore streams."""

    __slots__ = ("_backend_type", "_destination", "_log_fields", "_stage", "_store")

    def __init__(
        self, store: Any, stage: str, destination: str, *, backend_type: str, log_fields: "dict[str, Any] | None"
    ) -> None:
        self._store = store
        self._stage = stage
        self._destination = destination
        self._backend_type = backend_type
        self._log_fields = log_fields


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _ObstoreStagedCreateStream(_ObstoreStagedCreateStreamBase):
    """Stage a create-only obstore stream to a temporary key and publish via conditional copy."""

    __slots__ = ("_inner",)

    def __init__(
        self,
        store: Any,
        stage: str,
        destination: str,
        writer_options: "dict[str, Any]",
        *,
        backend_type: str,
        log_fields: "dict[str, Any] | None",
    ) -> None:
        super().__init__(store, stage, destination, backend_type=backend_type, log_fields=log_fields)
        self._inner = _ObstoreWriteStream(store, stage, writer_options, backend_type=backend_type, log_fields=None)

    def __enter__(self) -> "_ObstoreSink":
        return self._inner.__enter__()

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if exc_type is not None:
            self._inner.__exit__(exc_type, exc, traceback)
            return
        self._inner.__exit__(None, None, None)
        obs = import_obstore()
        try:
            execute_sync_storage_operation(
                partial(obs.copy, self._store, self._stage, self._destination, overwrite=False),
                backend=self._backend_type,
                operation="write_stream_close",
                path=self._destination,
            )
        finally:
            with contextlib.suppress(Exception):
                obs.delete(self._store, self._stage)
        if self._log_fields is not None:
            log_storage_event(
                "storage.write", backend_type=self._backend_type, path=self._destination, **self._log_fields
            )


async def _delete_obstore_stage_async(store: Any, stage: str) -> None:
    """Delete a temporary staged obstore object while suppressing cleanup errors."""
    obs = import_obstore()
    try:
        del_coro = obs.delete_async(store, stage)
        await join_shielded(asyncio.ensure_future(del_coro), suppress_result=True)
    except Exception:
        return


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AsyncObstoreStagedCreateStream(_ObstoreStagedCreateStreamBase):
    """Asynchronously stage a create-only obstore stream and publish via shielded conditional copy."""

    __slots__ = ("_inner",)

    def __init__(
        self,
        store: Any,
        stage: str,
        destination: str,
        writer_options: "dict[str, Any]",
        *,
        backend_type: str,
        log_fields: "dict[str, Any] | None",
    ) -> None:
        super().__init__(store, stage, destination, backend_type=backend_type, log_fields=log_fields)
        self._inner = _AsyncObstoreWriteStream(store, stage, writer_options, backend_type=backend_type, log_fields=None)

    async def __aenter__(self) -> "_AsyncObstoreSink":
        return await self._inner.__aenter__()

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if exc_type is not None:
            await self._inner.__aexit__(exc_type, exc, traceback)
            return
        obs = import_obstore()
        cancel_exc: asyncio.CancelledError | None = None
        try:
            await self._inner.__aexit__(None, None, None)
        except asyncio.CancelledError as caught_cancel:
            cancel_exc = caught_cancel
        if cancel_exc is not None:
            await _delete_obstore_stage_async(self._store, self._stage)
            raise cancel_exc
        pending_exc: BaseException | None = None
        try:
            copy_coro = obs.copy_async(self._store, self._stage, self._destination, overwrite=False)
            await execute_async_storage_operation(
                partial(join_shielded, asyncio.ensure_future(copy_coro)),
                backend=self._backend_type,
                operation="write_stream_close",
                path=self._destination,
            )
        except BaseException as publish_exc:
            pending_exc = publish_exc
        await _delete_obstore_stage_async(self._store, self._stage)
        if pending_exc is not None:
            raise pending_exc
        if self._log_fields is not None:
            log_storage_event(
                "storage.write", backend_type=self._backend_type, path=self._destination, **self._log_fields
            )


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _ObstoreSink:
    """Adapt an obstore WritableFile to WritableBytesSink and pyarrow.PythonFile."""

    __slots__ = ("_backend", "_closed", "_path", "_writer")

    def __init__(self, writer: Any, *, backend: str = "obstore", path: str | None = None) -> None:
        self._writer = writer
        self._backend = backend
        self._path = path
        self._closed = False

    @property
    def closed(self) -> bool:
        if self._closed:
            return True
        writer_closed = getattr(self._writer, "closed", None)
        if callable(writer_closed):
            return bool(writer_closed())
        if writer_closed is not None:
            return bool(writer_closed)
        return False

    def write(self, data: Any, /) -> int:
        if self._closed:
            return 0
        payload = bytes(data) if isinstance(data, (bytearray, memoryview)) else data
        if not payload:
            return 0
        return int(
            execute_sync_storage_operation(
                partial(self._writer.write, payload),
                backend=self._backend,
                operation="write_stream_write",
                path=self._path,
            )
        )

    def flush(self) -> None:
        if self._closed:
            return
        flush_fn = getattr(self._writer, "flush", None)
        if callable(flush_fn):
            execute_sync_storage_operation(
                flush_fn, backend=self._backend, operation="write_stream_flush", path=self._path
            )

    def close(self) -> None:
        self._closed = True


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AsyncObstoreSink:
    """Adapt an obstore AsyncWritableFile to AsyncWritableBytesSink with storage error translation."""

    __slots__ = ("_backend", "_closed", "_path", "_writer")

    def __init__(self, writer: Any, *, backend: str = "obstore", path: str | None = None) -> None:
        self._writer = writer
        self._backend = backend
        self._path = path
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    async def write(self, data: Any, /) -> int:
        if self._closed:
            return 0
        payload = bytes(data) if isinstance(data, (bytearray, memoryview)) else data
        if not payload:
            return 0
        try:
            result = self._writer.write(payload)
            if inspect.isawaitable(result):
                result = await result
            return int(result)
        except Exception as error:
            raise_storage_error(error, backend=self._backend, operation="write_stream_write", path=self._path)

    async def flush(self) -> None:
        if self._closed:
            return
        flush_fn = getattr(self._writer, "flush", None)
        if callable(flush_fn):
            try:
                result = flush_fn()
                if inspect.isawaitable(result):
                    await result
            except Exception as error:
                raise_storage_error(error, backend=self._backend, operation="write_stream_flush", path=self._path)

    async def close(self) -> None:
        self._closed = True


def _filter_local_obstore_keys(objects: "list[str]", root: str) -> "list[str]":
    """Filter listed local obstore keys so symlinks escaping ``root`` are omitted."""
    try:
        root_obj = Path(root).resolve()
    except OSError:
        return []
    confined: list[str] = []
    for item_path in objects:
        try:
            resolved = (root_obj / item_path).resolve()
        except OSError:
            continue
        if resolved == root_obj or root_obj in resolved.parents:
            confined.append(item_path)
    return confined
