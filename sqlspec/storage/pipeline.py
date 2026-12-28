"""Storage pipeline scaffolding for driver-aware storage bridge."""

import asyncio
from collections import deque
from collections.abc import Sequence
from pathlib import Path
from time import perf_counter
from typing import TYPE_CHECKING, Any, Final, NamedTuple, NotRequired, TypeAlias, cast, final
from urllib.parse import urlparse

from mypy_extensions import mypyc_attr
from typing_extensions import TypedDict

from sqlspec.exceptions import ImproperConfigurationError, StorageCapabilityError
from sqlspec.storage._arrow_payload import (
    StorageFormat,
    decode_arrow_payload,
    encode_arrow_source_to_bytes,
    encode_arrow_to_async_sink,
    encode_arrow_to_sink,
    join_shielded,
)
from sqlspec.storage._arrow_stream import iter_streamed_arrow_batches
from sqlspec.storage._paths import FILE_PROTOCOL, FILE_SCHEME_PREFIX, has_glob_magic, parse_file_uri_path
from sqlspec.storage.backends.base import AsyncArrowBatchIterator
from sqlspec.storage.errors import raise_storage_error
from sqlspec.storage.registry import (
    _CLOUD_OBJECT_STORE_SCHEMES,
    StorageRegistry,
    _is_absolute_local_path,
    storage_registry,
)
from sqlspec.utils.serializers._json import to_json, to_jsonl
from sqlspec.utils.serializers._schema import get_serializer_metrics, serialize_collection
from sqlspec.utils.sync_tools import async_, exit_async_context
from sqlspec.utils.type_guards import (
    supports_async_read_bytes,
    supports_async_write_bytes,
    supports_direct_stream_write,
)
from sqlspec.utils.uuids import uuid4

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

    from sqlspec.protocols import ObjectStoreProtocol
    from sqlspec.typing import ArrowRecordBatch, ArrowTable


__all__ = (
    "CAPABILITY_HINTS",
    "AsyncStoragePipeline",
    "PartitionStrategyConfig",
    "ResolvedStorageTarget",
    "StorageBridgeJob",
    "StorageCapabilities",
    "StorageDestination",
    "StorageDiagnostics",
    "StorageFormat",
    "StorageTelemetry",
    "SyncStoragePipeline",
    "aggregate_storage_telemetry",
    "attach_partition_telemetry",
    "create_storage_bridge_job",
    "create_storage_job",
    "get_recent_storage_events",
    "get_storage_bridge_diagnostics",
    "get_storage_bridge_metrics",
    "ingest_telemetry_from_batches",
    "record_storage_diagnostic_event",
    "reset_storage_bridge_events",
    "reset_storage_bridge_metrics",
    "stringify_storage_target",
)

StorageDestination: TypeAlias = str | Path | Sequence[str | Path]
StorageDiagnostics: TypeAlias = dict[str, float]


class StorageCapabilities(TypedDict):
    """Runtime-evaluated driver storage capabilities."""

    arrow_export_enabled: bool
    """Whether the driver supports exporting query results as Apache Arrow tables or batches."""
    arrow_import_enabled: bool
    """Whether the driver supports ingesting Apache Arrow tables or record batches."""
    parquet_export_enabled: bool
    """Whether direct or staged Parquet export is available."""
    parquet_import_enabled: bool
    """Whether direct or staged Parquet ingestion is available."""
    partition_strategies: "list[str]"
    """Supported partition fan-out strategy names (such as ``fixed``, ``rows_per_chunk``, or ``manifest``)."""
    default_storage_profile: NotRequired[str | None]
    """Named storage registry profile used when callers omit an explicit backend URI."""


class PartitionStrategyConfig(TypedDict, total=False):
    """Configuration for partition fan-out strategies."""

    kind: str
    """Partitioning strategy identifier (``fixed``, ``rows_per_chunk``, or ``manifest``)."""
    partitions: int
    """Target number of output partitions to produce."""
    rows_per_chunk: int
    """Maximum row count written per output file or batch chunk."""
    manifest_path: str
    """Optional destination URI or relative path for writing a partition manifest."""


class StorageTelemetry(TypedDict, total=False):
    """Telemetry payload for storage bridge operations."""

    destination: str
    """Resolved target or source storage URI for the bridge transfer."""
    bytes_processed: int
    """Total uncompressed or encoded payload bytes read or written."""
    rows_processed: int
    """Total number of records transferred across the storage bridge."""
    partitions_created: int
    """Number of partitioned output objects written during export."""
    duration_s: float
    """Elapsed wall-clock transfer time in seconds."""
    read_duration_s: float
    """Elapsed time spent reading source storage or Arrow batches in seconds."""
    encode_duration_s: float
    """Elapsed time spent encoding batches into wire payloads in seconds."""
    write_duration_s: float
    """Elapsed time spent writing payloads to the database or storage sink in seconds."""
    commit_duration_s: float
    """Elapsed time spent committing the transaction or finalizing the sink in seconds."""
    shards_processed: int
    """Number of storage shards loaded during a multi-shard operation."""
    shards_skipped: int
    """Number of already-checkpointed storage shards skipped during resume."""
    wal_bytes: int
    """Estimated or observed Write-Ahead Log bytes generated during ingestion."""
    format: str
    """Serialized wire/file format (such as ``parquet``, ``arrow``, ``csv``, or ``jsonl``)."""
    extra: "dict[str, Any]"
    """Adapter-specific diagnostic counters or native COPY options."""
    backend: str
    """Storage backend implementation name (``local``, ``obstore``, or ``fsspec``)."""
    correlation_id: str
    """Active request correlation identifier attached to the storage job."""
    config: str
    """Adapter configuration class name executing the storage transfer."""
    bind_key: str
    """Registered SQLSpec configuration bind key, when configured."""


def aggregate_storage_telemetry(telemetries: "Sequence[StorageTelemetry]") -> "StorageTelemetry":
    """Aggregate a sequence of StorageTelemetry payloads into a unified summary."""
    if not telemetries:
        return {}
    rows_processed = 0
    bytes_processed = 0
    partitions_created = 0
    shards_processed = 0
    shards_skipped = 0
    duration_s = 0.0
    has_duration = False
    read_duration_s = 0.0
    has_read_duration = False
    encode_duration_s = 0.0
    has_encode_duration = False
    write_duration_s = 0.0
    has_write_duration = False
    commit_duration_s = 0.0
    has_commit_duration = False
    first_dest: str | None = None
    has_dest = False
    first_fmt: str | None = None
    has_fmt = False
    first_backend: str | None = None
    has_backend = False

    for entry in telemetries:
        rows_processed += entry.get("rows_processed", 0)
        bytes_processed += entry.get("bytes_processed", 0)
        partitions_created += entry.get("partitions_created", 0)
        shards_processed += entry.get("shards_processed", 0)
        shards_skipped += entry.get("shards_skipped", 0)
        if "duration_s" in entry:
            duration_s += entry["duration_s"]
            has_duration = True
        if "read_duration_s" in entry:
            read_duration_s += entry["read_duration_s"]
            has_read_duration = True
        if "encode_duration_s" in entry:
            encode_duration_s += entry["encode_duration_s"]
            has_encode_duration = True
        if "write_duration_s" in entry:
            write_duration_s += entry["write_duration_s"]
            has_write_duration = True
        if "commit_duration_s" in entry:
            commit_duration_s += entry["commit_duration_s"]
            has_commit_duration = True
        if not has_dest and "destination" in entry:
            first_dest = entry["destination"]
            has_dest = True
        if not has_fmt and "format" in entry:
            first_fmt = entry["format"]
            has_fmt = True
        if not has_backend and "backend" in entry:
            first_backend = entry["backend"]
            has_backend = True

    summary: StorageTelemetry = {
        "rows_processed": rows_processed,
        "bytes_processed": bytes_processed,
        "partitions_created": partitions_created,
        "shards_processed": shards_processed,
        "shards_skipped": shards_skipped,
    }
    if has_duration:
        summary["duration_s"] = duration_s
    if has_read_duration:
        summary["read_duration_s"] = read_duration_s
    if has_encode_duration:
        summary["encode_duration_s"] = encode_duration_s
    if has_write_duration:
        summary["write_duration_s"] = write_duration_s
    if has_commit_duration:
        summary["commit_duration_s"] = commit_duration_s
    if first_dest is not None:
        summary["destination"] = first_dest
    if first_fmt is not None:
        summary["format"] = first_fmt
    if first_backend is not None:
        summary["backend"] = first_backend
    return summary


class ResolvedStorageTarget(NamedTuple):
    """A storage destination resolved to an address and its backend protocol."""

    uri: str
    protocol: str


class StorageBridgeJob(NamedTuple):
    """Handle representing a storage bridge operation."""

    job_id: str
    status: str
    telemetry: StorageTelemetry


_STORAGE_METRICS_LOCK: Final = _Lock()
_STORAGE_EVENTS_LOCK: Final = _Lock()


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class _StorageBridgeMetrics:
    __slots__ = ("bytes_written",)

    def __init__(self) -> None:
        self.bytes_written = 0

    def record_bytes(self, count: int) -> None:
        with _STORAGE_METRICS_LOCK:
            self.bytes_written += max(count, 0)

    def snapshot(self) -> "dict[str, int]":
        with _STORAGE_METRICS_LOCK:
            return {"storage_bridge.bytes_written": self.bytes_written}

    def reset(self) -> None:
        with _STORAGE_METRICS_LOCK:
            self.bytes_written = 0


_METRICS: Final = _StorageBridgeMetrics()
_RECENT_STORAGE_EVENTS: Final["deque[StorageTelemetry]"] = deque(maxlen=25)
_EMPTY_STORAGE_OPTIONS: Final[dict[str, Any]] = {}
_ARROW_WRITE_FORMATS: Final = frozenset({"parquet", "arrow-ipc", "csv"})
_ROW_WRITE_FORMATS: Final = frozenset({"json", "jsonl"})


def get_storage_bridge_metrics() -> "dict[str, int]":
    """Return aggregated storage bridge metrics."""

    return _METRICS.snapshot()


def reset_storage_bridge_metrics() -> None:
    """Reset aggregated storage bridge metrics."""

    _METRICS.reset()


def record_storage_diagnostic_event(telemetry: StorageTelemetry) -> None:
    """Record telemetry for inclusion in diagnostics snapshots."""

    with _STORAGE_EVENTS_LOCK:
        _RECENT_STORAGE_EVENTS.appendleft(cast("StorageTelemetry", dict(telemetry)))


def get_recent_storage_events() -> "list[StorageTelemetry]":
    """Return recent storage telemetry events (most recent first)."""

    with _STORAGE_EVENTS_LOCK:
        return [cast("StorageTelemetry", dict(entry)) for entry in _RECENT_STORAGE_EVENTS]


def reset_storage_bridge_events() -> None:
    """Clear recorded storage telemetry events."""

    with _STORAGE_EVENTS_LOCK:
        _RECENT_STORAGE_EVENTS.clear()


def create_storage_bridge_job(status: str, telemetry: StorageTelemetry) -> StorageBridgeJob:
    """Create a storage bridge job handle with a unique identifier."""

    job = StorageBridgeJob(job_id=str(uuid4()), status=status, telemetry=telemetry)
    record_storage_diagnostic_event(job.telemetry)
    return job


CAPABILITY_HINTS: Final[dict[str, str]] = {
    "arrow_export_enabled": "native Arrow export",
    "arrow_import_enabled": "native Arrow import",
    "parquet_export_enabled": "native Parquet export",
    "parquet_import_enabled": "native Parquet import",
}


def stringify_storage_target(target: StorageDestination | None) -> str | None:
    """Convert a storage destination path or URI into its string form.

    Args:
        target: Storage destination path, URI, or ``None``.

    Returns:
        Normalized string representation or ``None``.
    """
    if target is None:
        return None
    if isinstance(target, Path):
        return target.as_posix()
    return str(target)


def ingest_telemetry_from_batches(
    rows_processed: int,
    bytes_processed: int,
    *,
    duration_s: float | None = None,
    format_label: str = "arrow",
    read_duration_s: float | None = None,
    encode_duration_s: float | None = None,
    write_duration_s: float | None = None,
    commit_duration_s: float | None = None,
    shards_processed: int | None = None,
    shards_skipped: int | None = None,
    wal_bytes: int | None = None,
) -> StorageTelemetry:
    """Build a ``StorageTelemetry`` payload from accumulated batch metrics.

    Args:
        rows_processed: Total number of rows processed across all batches.
        bytes_processed: Total uncompressed or wire bytes processed across all batches.
        duration_s: Optional total wall-clock duration in seconds.
        format_label: Payload format label (default ``"arrow"``).
        read_duration_s: Optional source read time in seconds.
        encode_duration_s: Optional payload encoding time in seconds.
        write_duration_s: Optional database or storage write time in seconds.
        commit_duration_s: Optional commit or finalization time in seconds.
        shards_processed: Optional count of processed storage shards.
        shards_skipped: Optional count of checkpoint-skipped storage shards.
        wal_bytes: Optional WAL byte delta recorded during ingestion.

    Returns:
        Populated ``StorageTelemetry`` dictionary.
    """
    telemetry: StorageTelemetry = {
        "rows_processed": int(rows_processed),
        "bytes_processed": int(bytes_processed),
        "format": format_label,
    }
    if duration_s is not None:
        telemetry["duration_s"] = float(duration_s)
    if read_duration_s is not None:
        telemetry["read_duration_s"] = float(read_duration_s)
    if encode_duration_s is not None:
        telemetry["encode_duration_s"] = float(encode_duration_s)
    if write_duration_s is not None:
        telemetry["write_duration_s"] = float(write_duration_s)
    if commit_duration_s is not None:
        telemetry["commit_duration_s"] = float(commit_duration_s)
    if shards_processed is not None:
        telemetry["shards_processed"] = int(shards_processed)
    if shards_skipped is not None:
        telemetry["shards_skipped"] = int(shards_skipped)
    if wal_bytes is not None:
        telemetry["wal_bytes"] = int(wal_bytes)
    return telemetry


def attach_partition_telemetry(telemetry: StorageTelemetry, partitioner: "dict[str, object] | None") -> None:
    """Attach partitioner configuration metadata to ``telemetry`` in place.

    Args:
        telemetry: Telemetry dictionary to update.
        partitioner: Partitioner configuration or ``None``.
    """
    if not partitioner:
        return
    extra = dict(telemetry.get("extra", {}))
    extra["partitioner"] = partitioner
    telemetry["extra"] = extra


def create_storage_job(
    produced: StorageTelemetry, provided: StorageTelemetry | None = None, *, status: str = "completed"
) -> StorageBridgeJob:
    """Create a ``StorageBridgeJob`` merging produced and optional inbound telemetry.

    Args:
        produced: Telemetry from the write or ingestion side of the operation.
        provided: Optional telemetry from an upstream storage read.
        status: Job status string.

    Returns:
        ``StorageBridgeJob`` handle with recorded diagnostic event.
    """
    merged = cast("StorageTelemetry", dict(produced))
    if provided:
        source_bytes = provided.get("bytes_processed")
        if source_bytes is not None:
            merged["bytes_processed"] = int(merged.get("bytes_processed", 0)) + int(source_bytes)
        extra = dict(merged.get("extra", {}))
        extra["source"] = provided
        merged["extra"] = extra
    return create_storage_bridge_job(status, merged)


def get_storage_bridge_diagnostics() -> "StorageDiagnostics":
    """Return aggregated storage bridge + serializer cache metrics."""

    diagnostics: dict[str, float] = {key: float(value) for key, value in get_storage_bridge_metrics().items()}
    serializer_metrics = get_serializer_metrics()
    for key, value in serializer_metrics.items():
        diagnostics[f"serializer.{key}"] = float(value)
    return diagnostics


def close_sync_arrow_source(source: Any) -> None:
    """Close a synchronous Arrow batch source while suppressing cleanup errors."""
    close_fn = getattr(source, "close", None)
    if callable(close_fn):
        _invoke_sync_close(close_fn)


async def close_async_arrow_result_resources(
    data: Any, *, batch_iter: Any = None, stream_aclose: Any = None, stream_close: Any = None
) -> None:
    """Close async and sync resources owned by an ArrowResult under cancellation shield."""
    cancel_exc: asyncio.CancelledError | None = None
    if batch_iter is not None and batch_iter is not data:
        try:
            await _close_async_batch_iterator(batch_iter)
        except asyncio.CancelledError as caught_cancel:
            cancel_exc = caught_cancel
    try:
        await _close_async_batch_iterator(data)
    except asyncio.CancelledError as caught_cancel:
        if cancel_exc is None:
            cancel_exc = caught_cancel
    if callable(stream_aclose):
        try:
            await _await_aclose_shielded(cast("Callable[[], Awaitable[Any]]", stream_aclose))
        except asyncio.CancelledError as caught_cancel:
            if cancel_exc is None:
                cancel_exc = caught_cancel
    if callable(stream_close):
        _invoke_sync_close(cast("Callable[[], Any]", stream_close))
    if cancel_exc is not None:
        raise cancel_exc


@mypyc_attr(allow_interpreted_subclasses=True)
class _StoragePipelineBase:
    """Shared registry and backend-resolution state for storage pipelines."""

    __slots__ = ("_cache_lock", "_csv_write_options", "_resolved_backend_cache", "_storage_options", "registry")

    def __init__(
        self, *, registry: StorageRegistry | None = None, storage_options: "dict[str, Any] | None" = None
    ) -> None:
        self.registry = storage_registry if registry is None else registry
        self._cache_lock: Final = _Lock()
        self._resolved_backend_cache: dict[str, tuple[ObjectStoreProtocol, str, str]] = {}
        raw_options = _EMPTY_STORAGE_OPTIONS if storage_options is None else storage_options
        self._csv_write_options = cast("dict[str, Any] | None", raw_options.get("write_options"))
        self._storage_options = self._strip_write_options(raw_options)

    def clear_cache(self) -> None:
        """Clear cached storage backend resolutions for this pipeline instance."""
        with self._cache_lock:
            self._resolved_backend_cache.clear()

    def resolve_destination(
        self, destination: StorageDestination, storage_options: "dict[str, Any] | None" = None
    ) -> ResolvedStorageTarget:
        """Resolve a destination without opening a database session or reading an object.

        Direct remote URIs retain their address. Alias paths resolve relative to
        the registered backend. Local paths resolve to absolute filesystem paths
        through the backend's path checks.

        Args:
            destination: Remote URI, local path, or ``alias://name/path``.
            storage_options: Explicit backend options. Pipeline writer defaults
                are not inherited by this method.

        Returns:
            The resolved address and backend protocol.

        Raises:
            ImproperConfigurationError: If the destination or alias is invalid.
            StoragePathTraversalError: If the backend rejects the local path.
        """
        backend_opts = self._strip_write_options(storage_options) if storage_options is not None else None
        backend, path, _backend_name = self._backend(destination, backend_opts)
        destination_str = str(destination)
        if destination_str.startswith("alias://"):
            uri = backend.resolve_uri(path)
        elif backend.protocol == FILE_PROTOCOL:
            if self._is_file_scheme_uri(destination_str):
                path = parse_file_uri_path(FILE_SCHEME_PREFIX + destination_str[len(FILE_SCHEME_PREFIX) :])
            uri = backend.resolve_uri(Path(path).expanduser().resolve())
        else:
            uri = destination_str
        return ResolvedStorageTarget(uri, backend.protocol)

    def _backend(
        self, destination: StorageDestination, backend_options: "dict[str, Any] | None"
    ) -> "tuple[ObjectStoreProtocol, str, str]":
        """Resolve storage backend and normalized path for a destination."""
        cache_key = self._backend_cache_key(destination, backend_options)
        if cache_key is None:
            return self._resolve_storage_backend(destination, backend_options)
        with self._cache_lock:
            cached = self._resolved_backend_cache.get(cache_key)
        if cached is not None:
            return cached
        resolved = self._resolve_storage_backend(destination, backend_options)
        with self._cache_lock:
            self._resolved_backend_cache[cache_key] = resolved
        return resolved

    def _resolve_backend_options(self, storage_options: "dict[str, Any] | None") -> "dict[str, Any]":
        if storage_options is None:
            return self._storage_options
        return self._strip_write_options(storage_options)

    def _resolve_arrow_write_options(
        self,
        format_choice: StorageFormat,
        explicit_write_options: "dict[str, Any] | None",
        call_storage_options: "dict[str, Any] | None",
    ) -> "dict[str, Any] | None":
        if explicit_write_options is not None:
            return explicit_write_options
        if call_storage_options is not None and "write_options" in call_storage_options:
            return cast("dict[str, Any] | None", call_storage_options["write_options"])
        if format_choice == "csv":
            return self._csv_write_options
        return None

    def _resolve_storage_backend(
        self, destination: StorageDestination, backend_options: "dict[str, Any] | None"
    ) -> "tuple[ObjectStoreProtocol, str, str]":
        destination_str = destination.as_posix() if isinstance(destination, Path) else str(destination)
        options = _EMPTY_STORAGE_OPTIONS if backend_options is None else backend_options
        alias_resolution = self._resolve_alias_destination(self.registry, destination_str, options)
        if alias_resolution is not None:
            return alias_resolution
        backend = self.registry.get(destination_str, **options)
        normalized_path = self._backend_path(destination_str)
        if getattr(backend, "protocol", None) == FILE_PROTOCOL:
            normalized_path = Path(normalized_path).expanduser().resolve().as_posix()
        return backend, normalized_path, backend.backend_type

    def _read_arrow_batches_sync(
        self,
        source: StorageDestination,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        arrow_schema: Any = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "Iterator[ArrowRecordBatch]":
        normalized_format = file_format.lower().strip()
        backend, path, _backend_name = self._backend(source, storage_options)
        if normalized_format == "parquet":
            return backend.stream_arrow_sync(
                path, file_format="parquet", batch_size=batch_size, arrow_schema=arrow_schema
            )
        return iter_streamed_arrow_batches(
            backend.stream_read_sync(path),
            file_format=normalized_format,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
        )

    def _resolve_storage_sources_sync(
        self,
        source: StorageDestination,
        *,
        file_format: str | None = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "list[str]":
        source_str = source.as_posix() if isinstance(source, Path) else str(source)
        backend, path, _backend_name = self._backend(source, storage_options)
        has_glob = has_glob_magic(path)
        if has_glob:
            matched = backend.glob_sync(path)
        elif source_str.endswith("/") or backend.is_path_sync(path):
            matched = backend.list_objects_sync(prefix=path, recursive=True)
            if file_format:
                suffix = f".{file_format.lower().lstrip('.')}"
                matched = [item for item in matched if item.lower().endswith(suffix)]
        else:
            return [source_str]
        sorted_matches = sorted(matched)
        if source_str.startswith("alias://"):
            alias_name = source_str.removeprefix("alias://").partition("/")[0]
            return [f"alias://{alias_name}/{item.lstrip('/')}" for item in sorted_matches]
        return [backend.resolve_uri(item) for item in sorted_matches]

    @classmethod
    def _serialize_and_encode_rows(
        cls, rows: "list[dict[str, Any]]", format_hint: StorageFormat
    ) -> "tuple[bytes, int]":
        prepared = cls._prepare_rows(rows)
        return cls._encode_row_payload(prepared, format_hint), len(prepared)

    @staticmethod
    def _strip_write_options(options: "dict[str, Any] | None") -> "dict[str, Any]":
        if not options:
            return _EMPTY_STORAGE_OPTIONS
        if "write_options" not in options:
            return options
        stripped = {k: v for k, v in options.items() if k != "write_options"}
        return stripped or _EMPTY_STORAGE_OPTIONS

    @staticmethod
    def _prepare_rows(rows: "list[dict[str, Any]]") -> "list[Any]":
        if type(rows) is list:
            for row in rows:
                if type(row) is not dict:
                    return serialize_collection(rows)
            return rows
        return serialize_collection(rows)

    @staticmethod
    def _encode_row_payload(rows: "list[Any]", format_hint: StorageFormat) -> bytes:
        if format_hint == "json":
            return to_json(rows, as_bytes=True)
        return to_jsonl(rows)

    @staticmethod
    def _validate_arrow_write_format(format_choice: StorageFormat) -> None:
        if format_choice not in _ARROW_WRITE_FORMATS:
            msg = "Arrow storage writes support only Parquet, Arrow IPC, and CSV formats"
            raise StorageCapabilityError(
                msg, capability="arrow_write", remediation="Write row payloads with the row storage APIs instead."
            )

    @staticmethod
    def _validate_row_write_format(format_choice: StorageFormat) -> None:
        if format_choice not in _ROW_WRITE_FORMATS:
            msg = "Row storage writes support only JSON and JSONL formats"
            raise StorageCapabilityError(
                msg, capability="row_write", remediation="Write Arrow tables with the Arrow storage APIs instead."
            )

    @staticmethod
    def _encode_arrow_source_to_bytes(
        source: Any,
        format_choice: StorageFormat,
        *,
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
    ) -> "tuple[bytes, int]":
        return encode_arrow_source_to_bytes(source, format_choice, compression=compression, write_options=write_options)

    @staticmethod
    def _write_backend_sync(
        backend: "ObjectStoreProtocol", path: str, payload: bytes, *, backend_name: str, overwrite: bool = True
    ) -> None:
        try:
            if overwrite:
                backend.write_bytes_sync(path, payload)
            else:
                backend.write_bytes_sync(path, payload, overwrite=False)
        except Exception as error:
            raise_storage_error(error, backend=backend_name, operation="write_bytes", path=path)

    @staticmethod
    def _read_backend_sync(backend: "ObjectStoreProtocol", path: str, *, backend_name: str) -> bytes:
        try:
            return backend.read_bytes_sync(path)
        except Exception as error:
            raise_storage_error(error, backend=backend_name, operation="read_bytes", path=path)

    @staticmethod
    def _resolve_alias_destination(
        registry: StorageRegistry, destination: str, backend_options: "dict[str, Any]"
    ) -> "tuple[ObjectStoreProtocol, str, str] | None":
        if not destination.startswith("alias://"):
            return None
        payload = destination.removeprefix("alias://")
        alias_name, _, relative_path = payload.partition("/")
        alias = alias_name.strip()
        if not alias:
            msg = "Alias destinations must include a registry alias before the path component"
            raise ImproperConfigurationError(msg)
        path_segment = relative_path.strip()
        if not path_segment:
            msg = "Alias destinations must include an object path after the alias name"
            raise ImproperConfigurationError(msg)
        backend = registry.get(alias, **backend_options)
        return backend, path_segment.lstrip("/"), backend.backend_type

    @staticmethod
    def _is_file_scheme_uri(destination: str) -> bool:
        return destination[: len(FILE_SCHEME_PREFIX)].lower() == FILE_SCHEME_PREFIX

    @staticmethod
    def _backend_path(destination: str) -> str:
        if _StoragePipelineBase._is_file_scheme_uri(destination):
            return parse_file_uri_path(FILE_SCHEME_PREFIX + destination[len(FILE_SCHEME_PREFIX) :])
        if "://" in destination:
            scheme, remainder = destination.split("://", 1)
            if scheme.lower() in _CLOUD_OBJECT_STORE_SCHEMES:
                parsed = urlparse(destination)
                if parsed.netloc:
                    return parsed.path.lstrip("/")
            return remainder.lstrip("/")
        return destination

    @staticmethod
    def _backend_cache_key(destination: StorageDestination, backend_options: "dict[str, Any] | None") -> "str | None":
        if backend_options:
            return None
        dest_str = destination.as_posix() if isinstance(destination, Path) else str(destination)
        if "://" in dest_str:
            if _StoragePipelineBase._is_file_scheme_uri(dest_str):
                normalized_uri = FILE_SCHEME_PREFIX + dest_str[len(FILE_SCHEME_PREFIX) :]
                return dest_str if _is_absolute_local_path(parse_file_uri_path(normalized_uri)) else None
            return dest_str
        return dest_str if _is_absolute_local_path(dest_str) else None


@mypyc_attr(allow_interpreted_subclasses=True)
class SyncStoragePipeline(_StoragePipelineBase):
    """Pipeline coordinating storage registry operations and telemetry."""

    __slots__ = ()

    def write_rows(
        self,
        rows: "list[dict[str, Any]]",
        destination: StorageDestination,
        *,
        format_hint: StorageFormat | None = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        """Write dictionary rows to storage using cached serializers."""

        format_choice = format_hint or "jsonl"
        self._validate_row_write_format(format_choice)
        payload, row_count = self._serialize_and_encode_rows(rows, format_choice)
        resolved_options = self._resolve_backend_options(storage_options)
        return self._write_bytes(
            payload,
            destination,
            rows=row_count,
            format_label=format_choice,
            storage_options=resolved_options,
            overwrite=overwrite,
        )

    def write_arrow(
        self,
        table: "ArrowTable",
        destination: StorageDestination,
        *,
        format_hint: StorageFormat | None = None,
        storage_options: "dict[str, Any] | None" = None,
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        """Write an Arrow table to storage using zero-copy buffers."""

        return self._write_arrow_source(
            table,
            destination,
            format_choice=format_hint or "parquet",
            storage_options=storage_options,
            compression=compression,
            write_options=write_options,
            overwrite=overwrite,
        )

    def read_arrow(
        self, source: StorageDestination, *, file_format: StorageFormat, storage_options: "dict[str, Any] | None" = None
    ) -> "tuple[ArrowTable, StorageTelemetry]":
        """Read an artifact from storage and decode it into an Arrow table."""

        backend, path, backend_name = self._backend(source, storage_options)
        payload = self._read_backend_sync(backend, path, backend_name=backend_name)
        table = decode_arrow_payload(payload, file_format)
        rows_processed = int(table.num_rows)
        telemetry: StorageTelemetry = {
            "destination": path,
            "bytes_processed": len(payload),
            "rows_processed": rows_processed,
            "format": file_format,
            "backend": backend_name,
        }
        return table, telemetry

    def read_bytes_sync(self, source: StorageDestination, *, storage_options: "dict[str, Any] | None" = None) -> bytes:
        """Read raw bytes from a storage source synchronously.

        Args:
            source: Storage destination URI, alias, or local path.
            storage_options: Optional backend configuration overrides.

        Returns:
            Raw object payload bytes.
        """
        backend, path, backend_name = self._backend(source, storage_options)
        return self._read_backend_sync(backend, path, backend_name=backend_name)

    def stream_read(
        self,
        source: StorageDestination,
        *,
        chunk_size: int | None = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "Iterator[bytes]":
        """Stream bytes from an artifact."""
        backend, path, _backend_name = self._backend(source, storage_options)
        return backend.stream_read_sync(path, chunk_size=chunk_size)

    def read_arrow_batches(
        self,
        source: StorageDestination,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        arrow_schema: Any = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "Iterator[ArrowRecordBatch]":
        """Stream Arrow record batches from storage synchronously."""
        return self._read_arrow_batches_sync(
            source,
            file_format=file_format,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            storage_options=storage_options,
        )

    def write_arrow_batches(
        self,
        destination: StorageDestination,
        batches: Any,
        *,
        file_format: StorageFormat = "parquet",
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        """Write Arrow record batches to storage synchronously."""
        try:
            return self._write_arrow_source(
                batches,
                destination,
                format_choice=file_format,
                storage_options=storage_options,
                compression=compression,
                write_options=write_options,
                overwrite=overwrite,
            )
        finally:
            close_sync_arrow_source(batches)

    def list_sources(
        self,
        source: StorageDestination,
        *,
        file_format: str | None = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "list[str]":
        """Expand a single URI, directory prefix, or glob pattern into sorted source URIs."""
        return self._resolve_storage_sources_sync(source, file_format=file_format, storage_options=storage_options)

    def _write_arrow_source(
        self,
        source: Any,
        destination: StorageDestination,
        *,
        format_choice: StorageFormat,
        storage_options: "dict[str, Any] | None",
        compression: str | None,
        write_options: "dict[str, Any] | None",
        overwrite: bool,
    ) -> StorageTelemetry:
        self._validate_arrow_write_format(format_choice)
        resolved_write_options = self._resolve_arrow_write_options(format_choice, write_options, storage_options)
        backend_options = self._resolve_backend_options(storage_options)
        target = self._backend(destination, backend_options)
        backend, path, backend_name = target
        if supports_direct_stream_write(backend) and backend.supports_direct_arrow_write(
            format_choice, overwrite=overwrite
        ):
            start = perf_counter()
            with backend.open_write_stream_sync(path, overwrite=overwrite) as sink:
                bytes_written, rows_written = encode_arrow_to_sink(
                    source,
                    sink,
                    format_hint=format_choice,
                    compression=compression,
                    write_options=resolved_write_options,
                )
            elapsed = perf_counter() - start
            _METRICS.record_bytes(bytes_written)
            telemetry: StorageTelemetry = {
                "destination": path,
                "bytes_processed": bytes_written,
                "rows_processed": rows_written,
                "duration_s": elapsed,
                "format": format_choice,
                "backend": backend_name,
            }
            return telemetry

        payload, rows_written = self._encode_arrow_source_to_bytes(
            source, format_choice, compression=compression, write_options=resolved_write_options
        )
        return self._write_bytes(
            payload,
            destination,
            rows=rows_written,
            format_label=format_choice,
            storage_options=backend_options,
            overwrite=overwrite,
            resolved_target=target,
        )

    def _write_bytes(
        self,
        payload: bytes,
        destination: StorageDestination,
        *,
        rows: int,
        format_label: str,
        storage_options: "dict[str, Any]",
        overwrite: bool = True,
        resolved_target: "tuple[ObjectStoreProtocol, str, str] | None" = None,
    ) -> StorageTelemetry:
        if resolved_target is not None:
            backend, path, backend_name = resolved_target
        else:
            backend, path, backend_name = self._backend(destination, storage_options)
        start = perf_counter()
        self._write_backend_sync(backend, path, payload, backend_name=backend_name, overwrite=overwrite)
        elapsed = perf_counter() - start
        bytes_written = len(payload)
        _METRICS.record_bytes(bytes_written)
        telemetry: StorageTelemetry = {
            "destination": path,
            "bytes_processed": bytes_written,
            "rows_processed": rows,
            "duration_s": elapsed,
            "format": format_label,
            "backend": backend_name,
        }
        return telemetry


@mypyc_attr(allow_interpreted_subclasses=True)
class AsyncStoragePipeline(_StoragePipelineBase):
    """Async variant of the storage pipeline leveraging async-capable backends when available."""

    __slots__ = ()

    async def write_rows(
        self,
        rows: "list[dict[str, Any]]",
        destination: StorageDestination,
        *,
        format_hint: StorageFormat | None = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        format_choice = format_hint or "jsonl"
        self._validate_row_write_format(format_choice)
        payload, row_count = await async_(self._serialize_and_encode_rows)(rows, format_choice)
        resolved_options = self._resolve_backend_options(storage_options)
        return await self._write_bytes_async(
            payload,
            destination,
            rows=row_count,
            format_label=format_choice,
            storage_options=resolved_options,
            overwrite=overwrite,
        )

    async def write_arrow(
        self,
        table: "ArrowTable",
        destination: StorageDestination,
        *,
        format_hint: StorageFormat | None = None,
        storage_options: "dict[str, Any] | None" = None,
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        return await self._write_arrow_source_async(
            table,
            destination,
            format_choice=format_hint or "parquet",
            storage_options=storage_options,
            compression=compression,
            write_options=write_options,
            overwrite=overwrite,
            collect_async_source=False,
        )

    async def read_arrow_async(
        self, source: StorageDestination, *, file_format: StorageFormat, storage_options: "dict[str, Any] | None" = None
    ) -> "tuple[ArrowTable, StorageTelemetry]":
        backend, path, backend_name = await self._backend_async(source, storage_options)
        if supports_async_read_bytes(backend):
            try:
                payload = await backend.read_bytes_async(path)
            except Exception as error:
                raise_storage_error(error, backend=backend_name, operation="read_bytes", path=path)
        else:
            payload = await async_(self._read_backend_sync)(backend, path, backend_name=backend_name)

        table = await async_(decode_arrow_payload)(payload, file_format)
        rows_processed = int(table.num_rows)
        telemetry: StorageTelemetry = {
            "destination": path,
            "bytes_processed": len(payload),
            "rows_processed": rows_processed,
            "format": file_format,
            "backend": backend_name,
        }
        return table, telemetry

    async def stream_read_async(
        self,
        source: StorageDestination,
        *,
        chunk_size: int | None = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "AsyncIterator[bytes]":
        """Stream bytes from an artifact asynchronously."""
        backend, path, _backend_name = await self._backend_async(source, storage_options)
        return await backend.stream_read_async(path, chunk_size=chunk_size)

    def read_arrow_batches_async(
        self,
        source: StorageDestination,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        arrow_schema: Any = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "AsyncIterator[ArrowRecordBatch]":
        """Stream Arrow record batches from storage asynchronously."""
        return AsyncArrowBatchIterator(
            self._read_arrow_batches_sync(
                source,
                file_format=file_format,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
                storage_options=storage_options,
            )
        )

    async def write_arrow_batches_async(
        self,
        destination: StorageDestination,
        batches: Any,
        *,
        file_format: StorageFormat = "parquet",
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
    ) -> StorageTelemetry:
        """Write Arrow record batches to storage asynchronously."""
        telemetry: StorageTelemetry | None = None
        pending_exc: BaseException | None = None
        try:
            telemetry = await self._write_arrow_source_async(
                batches,
                destination,
                format_choice=file_format,
                storage_options=storage_options,
                compression=compression,
                write_options=write_options,
                overwrite=overwrite,
                collect_async_source=True,
            )
        except BaseException as exc:
            pending_exc = exc
        cleanup_cancel: asyncio.CancelledError | None = None
        try:
            await _close_async_batch_iterator(batches)
        except asyncio.CancelledError as caught_cancel:
            cleanup_cancel = caught_cancel
        if pending_exc is not None:
            raise pending_exc
        if cleanup_cancel is not None:
            raise cleanup_cancel
        if telemetry is None:
            msg = "Unreachable"
            raise RuntimeError(msg)
        return telemetry

    async def list_sources_async(
        self,
        source: StorageDestination,
        *,
        file_format: str | None = None,
        storage_options: "dict[str, Any] | None" = None,
    ) -> "list[str]":
        """Expand a single URI, directory prefix, or glob pattern into sorted source URIs asynchronously."""
        return await async_(self._resolve_storage_sources_sync)(
            source, file_format=file_format, storage_options=storage_options
        )

    async def _write_arrow_source_async(
        self,
        source: Any,
        destination: StorageDestination,
        *,
        format_choice: StorageFormat,
        storage_options: "dict[str, Any] | None",
        compression: str | None,
        write_options: "dict[str, Any] | None",
        overwrite: bool,
        collect_async_source: bool,
    ) -> StorageTelemetry:
        self._validate_arrow_write_format(format_choice)
        resolved_write_options = self._resolve_arrow_write_options(format_choice, write_options, storage_options)
        backend_options = self._resolve_backend_options(storage_options)
        target = await self._backend_async(destination, backend_options)
        backend, path, backend_name = target
        if supports_direct_stream_write(backend) and backend.supports_direct_arrow_write(
            format_choice, overwrite=overwrite
        ):
            start = perf_counter()
            stream_context = backend.open_write_stream_async(path, overwrite=overwrite)
            sink = await stream_context.__aenter__()
            stream_error: BaseException | None = None
            bytes_written = 0
            rows_written = 0
            try:
                bytes_written, rows_written = await encode_arrow_to_async_sink(
                    source,
                    sink,
                    format_hint=format_choice,
                    compression=compression,
                    write_options=resolved_write_options,
                )
            except BaseException as caught:
                stream_error = caught
            await exit_async_context(stream_context, stream_error)
            elapsed = perf_counter() - start
            _METRICS.record_bytes(bytes_written)
            telemetry: StorageTelemetry = {
                "destination": path,
                "bytes_processed": bytes_written,
                "rows_processed": rows_written,
                "duration_s": elapsed,
                "format": format_choice,
                "backend": backend_name,
            }
            return telemetry

        if collect_async_source and hasattr(source, "__aiter__"):
            source = await self._collect_async_batches(source)
        payload, rows_written = await async_(self._encode_arrow_source_to_bytes)(
            source, format_choice, compression=compression, write_options=resolved_write_options
        )
        return await self._write_bytes_async(
            payload,
            destination,
            rows=rows_written,
            format_label=format_choice,
            storage_options=backend_options,
            overwrite=overwrite,
            resolved_target=target,
        )

    async def _write_bytes_async(
        self,
        payload: bytes,
        destination: StorageDestination,
        *,
        rows: int,
        format_label: str,
        storage_options: "dict[str, Any]",
        overwrite: bool = True,
        resolved_target: "tuple[ObjectStoreProtocol, str, str] | None" = None,
    ) -> StorageTelemetry:
        if resolved_target is not None:
            backend, path, backend_name = resolved_target
        else:
            backend, path, backend_name = await self._backend_async(destination, storage_options)
        start = perf_counter()
        if supports_async_write_bytes(backend):
            try:
                if overwrite:
                    await backend.write_bytes_async(path, payload)
                else:
                    await backend.write_bytes_async(path, payload, overwrite=False)
            except Exception as error:
                raise_storage_error(error, backend=backend_name, operation="write_bytes", path=path)
        else:
            await async_(self._write_backend_sync)(
                backend, path, payload, backend_name=backend_name, overwrite=overwrite
            )

        elapsed = perf_counter() - start
        bytes_written = len(payload)
        _METRICS.record_bytes(bytes_written)
        telemetry: StorageTelemetry = {
            "destination": path,
            "bytes_processed": bytes_written,
            "rows_processed": rows,
            "duration_s": elapsed,
            "format": format_label,
            "backend": backend_name,
        }
        return telemetry

    async def _backend_async(
        self, destination: StorageDestination, backend_options: "dict[str, Any] | None"
    ) -> "tuple[ObjectStoreProtocol, str, str]":
        """Resolve storage backend asynchronously, offloading cache misses off the event loop."""
        if type(self)._backend is not _StoragePipelineBase._backend:
            return self._backend(destination, backend_options)
        cache_key = self._backend_cache_key(destination, backend_options)
        if cache_key is None:
            return await async_(self._resolve_storage_backend)(destination, backend_options)
        with self._cache_lock:
            cached = self._resolved_backend_cache.get(cache_key)
        if cached is not None:
            return cached
        resolved = await async_(self._resolve_storage_backend)(destination, backend_options)
        with self._cache_lock:
            self._resolved_backend_cache[cache_key] = resolved
        return resolved

    @staticmethod
    async def _collect_async_batches(source: Any) -> "list[ArrowRecordBatch]":
        iterator = source.__aiter__()
        batches: list[ArrowRecordBatch] = []
        pending_exc: BaseException | None = None
        try:
            while True:
                try:
                    batch = await iterator.__anext__()
                except StopAsyncIteration:
                    break
                batches.append(batch)
        except BaseException as stream_exc:
            pending_exc = stream_exc
        await _close_async_batch_iterator(iterator)
        if pending_exc is not None:
            raise pending_exc
        return batches


def _invoke_sync_close(close_fn: "Callable[[], Any]") -> None:
    try:
        close_fn()
    except Exception:
        return


async def _await_aclose_shielded(aclose_fn: "Callable[[], Awaitable[Any]]") -> None:
    try:
        await join_shielded(asyncio.ensure_future(aclose_fn()), suppress_result=True)
    except Exception:
        return


async def _close_async_batch_iterator(iterator: Any) -> None:
    cancel_exc: asyncio.CancelledError | None = None
    aclose = getattr(iterator, "aclose", None)
    if callable(aclose):
        try:
            await _await_aclose_shielded(cast("Callable[[], Awaitable[Any]]", aclose))
        except asyncio.CancelledError as caught_cancel:
            cancel_exc = caught_cancel
    close_sync_arrow_source(iterator)
    if cancel_exc is not None:
        raise cancel_exc
