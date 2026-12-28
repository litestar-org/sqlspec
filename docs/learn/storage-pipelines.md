# Storage Pipelines

`storage_registry`, `SyncStoragePipeline`, and `AsyncStoragePipeline` unify local paths and cloud object stores behind a portable `alias://...` and `RecordBatch` streaming contract. Local storage requires no extra; install `sqlspec[obstore]`, `sqlspec[fsspec]`, and `pyarrow` only for the backends and Arrow formats you use (see [Arrow Analytics](arrow-analytics.md) for querying and bulk loads).

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/arrow-storage-flow-light.svg#only-light" alt="Arrow analytics and storage pipeline flow between database sessions, Arrow batches, and StorageRegistry" loading="lazy" />
  <img src="../assets/diagrams/arrow-storage-flow-dark.svg#only-dark" alt="Arrow analytics and storage pipeline flow between database sessions, Arrow batches, and StorageRegistry" loading="lazy" />
</figure>

## Unified Object Storage and StorageRegistry

`storage_registry` resolves local paths and cloud URIs (`s3://`, `gs://`, `az://`, `file://`) via `local`, `obstore`, `fsspec`, or custom backends (`LocalStore` is the default for bare paths and `file://`):

```python
from pathlib import Path
import tempfile
import pyarrow as pa
from sqlspec.storage import SyncStoragePipeline, storage_registry

with tempfile.TemporaryDirectory() as tmp_dir:
    storage_registry.register_alias("exports", Path(tmp_dir).as_uri())
    pipeline = SyncStoragePipeline(registry=storage_registry)
    rows = [{"host": "web-1", "cpu_pct": 41.5}]
    pipeline.write_rows(rows, "alias://exports/m.jsonl", format_hint="jsonl")
    table = pa.Table.from_pylist(rows)
    pipeline.write_arrow(table, "alias://exports/m.parquet", format_hint="parquet")
    loaded, info = pipeline.read_arrow("alias://exports/m.parquet")
```

- **Direct result writes**: Call `arrow_result.write_to_storage_sync(...)` or `await arrow_result.write_to_storage_async(...)` with `write_options` and `overwrite=False` (`FileExistsInStorageError` on collision).
- **Safe deletion and batch pruning**: Built-in backends refuse deleting their root directory, require `delete_sync(path, recursive=True)` (or `delete_async`) for directories and prefixes, accept `missing_ok=True` for idempotent deletion, expose `delete_many_sync(paths)` and `delete_many_async(paths)` for batch deletes with per-key 404 fallback, and redact URI credentials, query strings, and fragments in logs and errors.

## Streaming RecordBatch Coercion and Schema Validation

- **Bounded-Memory Streaming**: `read_arrow_batches(...)` yields `pyarrow.RecordBatch` chunks lazily from Parquet, Arrow IPC, or JSONL without materializing a full `pyarrow.Table`.
- **Single-Pass Target Schema Coercion**: Supplying `target_schema` (or target `ColumnMetadata`) to `load_from_arrow` or `load_from_storage` runs `coerce_arrow_batches(...)` (`sqlspec.utils.arrow_helpers`) to cast `DECIMAL`, `TIMESTAMP`, `UUID`, binary, and `FIXED_SIZE_LIST` vector columns batch by batch.

## Streaming Arrow Exports and Conditional Overwrite

`write_arrow`, `write_arrow_batches`, `write_arrow_batches_async`, and `ArrowResult.write_to_storage_*` stream `"parquet"`, `"arrow-ipc"`, and `"csv"` (`"csv"` accepts flat scalar columns only) directly to `DirectStreamWriteProtocol` backends (`LocalStore`, `ObStoreBackend`, `FSSpecBackend`):

```python
from pathlib import Path
import tempfile
import pyarrow as pa
from sqlspec.exceptions import FileExistsInStorageError
from sqlspec.storage import SyncStoragePipeline, storage_registry

with tempfile.TemporaryDirectory() as tmp_dir:
    storage_registry.register_alias("stream_exports", Path(tmp_dir).as_uri())
    pipeline = SyncStoragePipeline(registry=storage_registry)
    batches = pa.table({"host": ["web-1", "web-2"]}).to_batches(max_chunksize=1)
    dest = "alias://stream_exports/batches.parquet"
    pipeline.write_arrow_batches(
        dest, batches, file_format="parquet", compression="zstd", overwrite=False
    )
    try:
        pipeline.write_arrow(pa.table({"host": ["web-3"]}), dest, overwrite=False)
    except FileExistsInStorageError:
        pass
```

- **Bounded streaming & abort safety**: Peak memory stays near four staging chunks plus the largest write; upstream exceptions or `asyncio.CancelledError` poison the writer stream so no partial footer or target object is published.
- **`overwrite=False` atomicity**: `LocalStore` stages a sibling temp file and links via `os.link`; `ObStoreBackend` stages `.sqlspec-stage-*` objects and uses `copy_if_not_exists` (falling back to single-request `mode="create"` `put` on S3); `FSSpecBackend` uses create-only cloud streams or `open(..., "xb")`.

## Streaming Database Exports and Type Settlement

`session.select_to_storage(...)` streams batches across every client-side export adapter (pass `return_format="table"` to materialize in full):

- **Settled in One Batch**: Flat scalars (strings, floats, booleans, dates, timestamps, binary) and float vector lists pin on batch one and stream with bounded memory.
- **Full-Result Read-Ahead**: Any `NULL`, `Decimal`, struct, map, or integer-list value—plus SQLite or Oracle row-stream integers—triggers full read-ahead to settle column types accurately.
- **Avoiding Read-Ahead**: Drivers reporting decimal precision (`PyMySQL`, `aiomysql`, `asyncmy`, `psycopg`), safe declared column types for all-`NULL` columns, or an explicit `arrow_schema=` settle in batch one.
- **Columns Unbounded by Default**: Without `arrow_schema`, structs/JSON, integer arrays, untyped all-`NULL` columns, imprecise decimals (`mysql-connector`, `asyncpg`, `psqlpy`, `pymssql`), and SQLite/Oracle row-stream integers read ahead.
- **Observability and Mid-Stream Type Changes**: Read-ahead logs `storage.export.read_ahead` and populates `job.telemetry["extra"]["read_ahead_columns"]`; a later batch changing type family raises an Arrow type error and aborts without publishing.

<span id="custom-multipart-backends"></span><span id="registering-custom-backends-and-instance-aliases"></span>

## Custom Backends and Instance Aliases

Custom backends implement `ObjectStoreProtocol` (`protocol`, `backend_type`, `resolve_uri`, `read_bytes_sync`, `write_bytes_sync`, `exists_sync`) and opt into streaming Arrow exports with `DirectStreamWriteProtocol` (`supports_direct_arrow_write`, `open_write_stream_sync`, `open_write_stream_async`). Check conformance with `supports_direct_stream_write` and write via `encode_arrow_to_sink` or `encode_arrow_to_async_sink`:

- **Named backends** (`register_backend(name, factory, *, overwrite=False)`): Lowercases and trims names (`"  CUSTOM  "` -> `"custom"`); built-in names (`"local"`, `"obstore"`, `"fsspec"`) raise `ValueError`.
- **Inline classes or factories**: Pass a class or `StorageBackendFactory` to `register_alias(..., backend=...)` or `get(..., backend=...)` (classes cache; plain factory callables passed to `get` run uncached per call).
- **Pre-configured instances**: Bind stateful stores via `register_alias("signed-bucket", backend=store)`:

```python
from typing import Any
from sqlspec.storage import encode_arrow_to_sink, storage_registry
from sqlspec.utils.type_guards import supports_direct_stream_write


def make_store(uri: str, **kwargs: Any) -> Any:
    return MyStore(uri, **kwargs)


storage_registry.register_backend("custom", make_store)
storage_registry.register_alias("wh", "memory://wh", backend="custom")
signed = make_store("memory://signed")
storage_registry.register_alias("signed", backend=signed)
assert supports_direct_stream_write(signed)
assert storage_registry.unregister_alias("signed")
assert storage_registry.unregister_backend("custom")
```

- Passing `base_path` or extra kwargs to `register_alias(..., backend=store)` or `get(alias, backend=...)` on an instance-backed alias raises `ImproperConfigurationError`.
- Passing an instance to `register_backend` or `get(..., backend=store)`, or passing an object missing required `ObjectStoreProtocol` members, raises `TypeError`.
- The `list_objects_sync`, `list_objects_async`, and `glob_sync` methods return sorted POSIX keys relative to the backend root and `base_path`, ready to pass back to read, write, and `resolve_uri` calls.

### Registry Lifecycle and Clearing Methods

| Method | Cached transient instances | Config aliases | Pre-configured instance aliases | Custom backend factories |
| --- | --- | --- | --- | --- |
| `clear_cache(uri_or_alias=None)` | Cleared (matching entry or all) | Preserved | Preserved | Preserved |
| `clear_instances()` | Cleared | Preserved | Preserved | Preserved |
| `clear_aliases()` | Preserved | Cleared | Cleared | Preserved |
| `clear_backends()` | Evicts custom backend overrides | Preserved (retains factory) | Preserved | Cleared |
| `clear()` | Cleared | Cleared | Cleared | Cleared |
| `unregister_alias(alias)` | Clears entries matching `alias` | Removes `alias` if present | Removes `alias` if present | Preserved |
| `unregister_backend(name)` | Evicts entries for `name` | Preserved (retains factory) | Preserved | Removes `name` if present |

See [Storage & Pipelines Reference](../reference/storage.md) for full `StorageRegistry` signatures.

## Schema-Aware Table Fixtures

`sqlspec.utils.fixtures` exports and loads `.json`, `.json.gz`, `.jsonl`, and `.jsonl.gz` fixtures using `driver.data_dictionary` metadata (`UUID`, `Decimal`, timestamps, base64 bytes, `JSON`, sequences):

```python
from pathlib import Path
import tempfile
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.utils.fixtures import (
    export_table_fixtures_sync,
    load_table_fixtures_sync,
)

spec = SQLSpec()
config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))
with tempfile.TemporaryDirectory() as tmp, spec.provide_session(config) as s:
    s.execute("CREATE TABLE roles (id INTEGER PRIMARY KEY, slug TEXT UNIQUE)")
    s.execute("INSERT INTO roles (slug) VALUES ('admin'), ('reader')")
    export_table_fixtures_sync(s, Path(tmp), ["roles"], jsonl=True, compress=False)
    load_table_fixtures_sync(
        s, Path(tmp), tables=["roles"], conflict_keys={"roles": "slug"}
    )
```

## Recap

- Configure named destinations with `storage_registry.register_alias(...)` and stream files with `SyncStoragePipeline` / `AsyncStoragePipeline`.
- Pass `arrow_schema=` to `select_to_storage` to avoid read-ahead on unsettled columns and use `overwrite=False` for atomic create-only writes.
- Implement `DirectStreamWriteProtocol` on custom `ObjectStoreProtocol` stores to stream Arrow exports without buffering.
