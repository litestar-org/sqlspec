# Arrow Analytics

SQLSpec bridges relational and analytical workloads with **Apache Arrow** query results (`select_to_arrow`) and bulk ingestion from Arrow tables, object storage, and Python records (`load_from_arrow`, `load_from_storage`, `load_from_records`). For streaming `RecordBatch` pipelines, `StorageRegistry`, custom backends, and table fixtures, see [Storage Pipelines](storage-pipelines.md).

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/arrow-storage-flow-light.svg#only-light" alt="Arrow analytics and storage pipeline flow between database sessions, Arrow batches, and StorageRegistry" loading="lazy" />
  <img src="../assets/diagrams/arrow-storage-flow-dark.svg#only-dark" alt="Arrow analytics and storage pipeline flow between database sessions, Arrow batches, and StorageRegistry" loading="lazy" />
</figure>

## Required Packages

Arrow operations require `pyarrow`. Adapters including DuckDB, Snowflake, ADBC, and Arrow ODBC include it in their extras; for other adapters, install `pyarrow` alongside the driver extra.

| Feature | Packages |
| --- | --- |
| Polars conversion | `sqlspec[polars]` installs `polars` and `pyarrow` |
| Pandas conversion | `sqlspec[pandas]` installs `pandas` and `pyarrow` |
| Object storage via obstore | `sqlspec[obstore]` |
| Filesystems via fsspec | `sqlspec[fsspec]`, plus the filesystem's protocol package when required |

Local file storage needs no storage-backend extra, though Arrow file formats still require `pyarrow`.

## Querying Directly to Apache Arrow, Polars, and Pandas

Call `session.select_to_arrow(...)` (or `session.fetch_to_arrow(...)`; `await` on async drivers) to return an `ArrowResult` wrapping a `pyarrow.Table` or streaming `RecordBatchReader`:

```python
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))

with spec.provide_session(config) as session:
    session.execute("CREATE TABLE metrics (host TEXT, cpu_pct REAL)")
    session.execute_many(
        "INSERT INTO metrics VALUES (?, ?)",
        [("web-1", 41.5), ("web-2", 68.0)],
    )
    arrow_result = session.select_to_arrow(
        "SELECT host, cpu_pct FROM metrics ORDER BY host"
    )
    arrow_table = arrow_result.data
```

DuckDB, ADBC, Arrow ODBC, BigQuery's Storage Read API, and Oracle's DataFrame APIs produce Arrow buffers natively without intermediate Python row dictionaries. Other DB-API adapters convert rows when `native_only=False` (the default).

Convert an `ArrowResult` in one call:

- `arrow_result.data`: `pyarrow.Table` (`return_format="table"`) or `RecordBatchReader` (`return_format="reader"`).
- `arrow_result.to_polars()`: `polars.DataFrame` (requires `polars` extra).
- `arrow_result.to_pandas()`: `pandas.DataFrame` (requires `pandas` extra).

A `return_format="reader"` payload is single-read: row helpers (`len()`, iteration, `to_dict()`, `to_pandas()`, `to_polars()`) read once and cache rows so `get_data()` returns a fresh reader over them. Once `get_data()` or a storage write hands out the live reader, row helpers raise `ValueError`.

### Empty Results and Explicit Schemas

Row-based drivers keep column names when a query returns no rows, defaulting empty columns to Arrow `null` without adapter type hints. Pass `arrow_schema=` to specify column types (requires PyArrow):

```{ .python title="docs/examples/querying/empty_arrow_schema.py" }
--8<-- "docs/examples/querying/empty_arrow_schema.py:example"
```

Empty `table`, `batch`, and `reader` results keep this schema (`host: string, cpu_pct: double`). Empty `batches` results return an empty list and cannot carry a schema.

## Bulk Loading from Arrow, Storage, and Python Records

Every sync and async driver exposes three bulk-ingestion entry points returning a `StorageBridgeJob` via native fast paths (`PGCOPY`, `BulkCopy`, Arrow C-stream, `DBMS_CLOUD`, or staged upserts):

- `session.load_from_arrow(table, arrow_data, ...)`: Ingests a `pyarrow.Table`, `RecordBatch`, or `RecordBatchReader`.
- `session.load_from_storage(table, source, ...)`: Streams Parquet, Arrow IPC, CSV, or JSONL shards (including globs such as `"s3://bucket/events/*.parquet"`).
- `session.load_from_records(table, records, ...)`: Normalizes dictionaries or tuples into Arrow (`arrow_schema` or target metadata) and delegates to `load_from_arrow`:

```python
import pyarrow as pa
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))

with spec.provide_session(config) as session:
    session.execute("CREATE TABLE metrics (host TEXT PRIMARY KEY, cpu_pct REAL)")
    rows = [{"host": "web-1", "cpu_pct": 41.5}, {"host": "web-2", "cpu_pct": 68.0}]
    job = session.load_from_records("metrics", rows, conflict_keys=["host"])
    batch = pa.table({"host": ["web-1"], "cpu_pct": [52.0]})
    upsert_job = session.load_from_arrow("metrics", batch, conflict_keys=["host"])
```

## Storage Pipelines and Legacy Anchors

Object storage, streaming exports, custom backends, and table fixtures live in [Storage Pipelines](storage-pipelines.md):

<span id="unified-object-storage-and-storageregistry"></span><span id="streaming-recordbatch-coercion-and-schema-validation"></span><span id="streaming-arrow-exports-and-conditional-overwrite"></span><span id="streaming-database-exports-and-type-settlement"></span><span id="custom-multipart-backends"></span><span id="registering-custom-backends-and-instance-aliases"></span><span id="registry-lifecycle-and-clearing-methods"></span><span id="schema-aware-table-fixtures"></span>

- [Unified Object Storage and StorageRegistry](storage-pipelines.md#unified-object-storage-and-storageregistry)
- [Streaming RecordBatch Coercion and Schema Validation](storage-pipelines.md#streaming-recordbatch-coercion-and-schema-validation)
- [Streaming Arrow Exports and Conditional Overwrite](storage-pipelines.md#streaming-arrow-exports-and-conditional-overwrite)
- [Streaming Database Exports and Type Settlement](storage-pipelines.md#streaming-database-exports-and-type-settlement)
- [Custom Backends and Instance Aliases](storage-pipelines.md#custom-multipart-backends)
- [Registry Lifecycle and Clearing Methods](storage-pipelines.md#registry-lifecycle-and-clearing-methods)
- [Schema-Aware Table Fixtures](storage-pipelines.md#schema-aware-table-fixtures)

## Recap

- Query directly into Arrow tables or single-read `RecordBatchReader` streams with `select_to_arrow`, then convert via `to_polars()` or `to_pandas()`.
- Pass `arrow_schema=` to preserve explicit column types on empty row-based Arrow results.
- Bulk-load Arrow tables, object storage globs, or Python records through `load_from_arrow`, `load_from_storage`, and `load_from_records`.
