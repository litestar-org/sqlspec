# ETL and Bulk Ingest

Moving data between operational databases, analytical engines, and cloud object storage requires bounded memory usage and batched or columnar execution. SQLSpec provides three graduated paths depending on dataset volume:

- **Batched DB-API writes**: `execute_many` paired with `select_stream` for row-oriented transfers.
- **Zero-copy Arrow and records**: `select_to_arrow`, `load_from_arrow`, and `load_from_records` (see [Arrow Analytics](../arrow-analytics.md)).
- **Direct Storage Bridge jobs**: `select_to_storage` and `load_from_storage` (see [Storage Pipelines](../storage-pipelines.md)).

<figure class="sqlspec-diagram">
  <img src="../../assets/diagrams/arrow-storage-flow-light.svg#only-light" alt="Arrow and storage bridge flow between database sessions, RecordBatches, and StorageRegistry" loading="lazy" />
  <img src="../../assets/diagrams/arrow-storage-flow-dark.svg#only-dark" alt="Arrow and storage bridge flow between database sessions, RecordBatches, and StorageRegistry" loading="lazy" />
</figure>

## Cross-Database Extract, Transform, and Load

Register source and target configurations on a single `SQLSpec` instance to extract filtered rows from an upstream store and batch-load transformed records into a downstream target:

```python
--8<-- "docs/examples/patterns/etl_pipeline.py:example"
```

## Bounded-Memory Chunked Streaming

When extracting hundreds of thousands of rows over DB-API drivers, pair `session.select_stream(..., chunk_size=1000)` with batched `execute_many` slices so resident memory stays flat regardless of table size:

```python
from itertools import islice

from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
source = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)
target = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)

with spec.provide_session(source) as src, spec.provide_session(target) as dst:
    src.execute(
        """
        CREATE TABLE raw_events (id INTEGER PRIMARY KEY, kind TEXT)
        """
    )
    src.execute_many(
        "INSERT INTO raw_events (kind) VALUES (?)",
        [("click",), ("signup",), ("click",)],
    )
    dst.execute(
        """
        CREATE TABLE event_archive (id INTEGER PRIMARY KEY, kind TEXT)
        """
    )

    with src.select_stream(
        """
        SELECT id, kind
        FROM raw_events
        ORDER BY id
        """,
        chunk_size=500,
    ) as stream:
        iterator = ((row["id"], row["kind"]) for row in stream)
        while batch := list(islice(iterator, 500)):
            dst.execute_many(
                """
                INSERT INTO event_archive (id, kind)
                VALUES (?, ?)
                """,
                batch,
            )
```

## Columnar Transfers with Arrow, Records, and Parquet Storage

For analytical pipelines across DuckDB, PostgreSQL, Oracle 23ai/26ai, BigQuery, ADBC, and S3/GCS Parquet lakes, bypass row-by-row DB-API loops using `select_to_arrow`, `select_to_storage`, `load_from_arrow`, `load_from_storage`, and `load_from_records`:

```python
from pathlib import Path
import tempfile

from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)

with (
    tempfile.TemporaryDirectory() as tmp_dir,
    spec.provide_session(config) as session,
):
    parquet_file = Path(tmp_dir) / "orders.parquet"
    session.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount REAL)")
    session.execute(
        "CREATE TABLE orders_copy (id INTEGER PRIMARY KEY, amount REAL)"
    )
    records = [{"id": 1, "amount": 49.95}, {"id": 2, "amount": 125.00}]
    record_job = session.load_from_records(
        "orders", records, conflict_keys=["id"]
    )

    export_job = session.select_to_storage(
        "SELECT id, amount FROM orders", parquet_file, format_hint="parquet"
    )
    import_job = session.load_from_storage(
        "orders_copy", parquet_file, file_format="parquet"
    )
    assert record_job.telemetry["rows_processed"] == 2
    assert export_job.telemetry["rows_processed"] == 2
    assert import_job.telemetry["rows_processed"] == 2
```

### Inspecting StorageBridgeJob Telemetry

`select_to_storage`, `load_from_storage`, `load_from_arrow`, and `load_from_records` return a `StorageBridgeJob` carrying structured telemetry you can emit to job metrics or audit tables:

| Attribute / Key | Meaning |
| --- | --- |
| `job.status` | Execution status string (such as `"completed"`). |
| `job.telemetry["rows_processed"]` | Total rows exported or ingested by the pipeline. |
| `job.telemetry["bytes_processed"]` | Compressed or uncompressed payload bytes transferred when reported by the backend. |
| `job.telemetry["duration_s"]` | End-to-end transfer duration in seconds. |
| `job.telemetry["destination"]` | Resolved target URI or table name for audit logging. |

## Native Engine Bulk Acceleration

Several adapters accelerate `load_from_arrow`, `load_from_records`, and `load_from_storage` using native wire or server-side bulk paths automatically:

- **PostgreSQL (`psycopg` / `asyncpg` / `psqlpy` / `adbc`)**: Binary `PGCOPY` streaming (`sqlspec.core.pgcopy`, including binary `pgvector` framing for `FIXED_SIZE_LIST<float32/float64>` columns) and Arrow C-stream ingestion.
- **SQL Server (`mssql_python`) and Arrow ODBC (`arrow_odbc`)**: Direct Arrow batch streaming into native `BulkCopy` (`BCP`) or Rust ODBC batch writers (`bulk_insert_arrow`).
- **DuckDB and ADBC**: Zero-copy Arrow C Data Interface (`__arrow_c_stream__`) registration and native Parquet reads/writes.
- **Oracle Autonomous Database (`oracledb`)**: Server-side `DBMS_CLOUD.COPY_DATA` ingestion when `driver_features={"dbms_cloud_credential": "..."}` is set.
- **BigQuery and Cloud Spanner**: BigQuery Storage Read/Write APIs and load jobs; Spanner splits batch mutations under `chunk_mutation_rows`.

## Multi-Shard Fan-Out, Staged Bulk Upserts, and Index Drop/Restore

When ingesting partitioned Parquet prefixes (`s3://bucket/events/*.parquet`), resuming interrupted jobs, or bulk-loading into indexed tables, combine the orchestration parameters on `load_from_storage`, `load_from_arrow`, and `session.without_indexes`:

- **Multi-Shard Fan-Out and Checkpointing**: Pass a glob URI with `max_workers=4` and `checkpoint_table="etl_ingest_checkpoints"` to `load_from_storage(...)`. SQLSpec resolves shards via [Storage Pipelines](../storage-pipelines.md), skips recorded shard URIs, ingests remaining shards across worker sessions, and checkpoints each completed shard.
- **Cross-Dialect Staged Bulk Upsert (`stage_table` + `conflict_keys`)**: Pass `stage_table="events_staging"` and `conflict_keys=["id"]` (plus optional `update_columns` or `exclude_update_columns`) to bulk-load at wire speed (`PGCOPY`, `BCP`, Arrow) and merge via dialect-native SQL (`ON CONFLICT DO UPDATE`, `ON DUPLICATE KEY UPDATE`, `MERGE INTO`, or Spanner `INSERT OR UPDATE`).
- **Index Drop and Recreate (`without_indexes`)**: Wrap large initial loads in `with session.without_indexes("events"):` (or `async with ...`) to capture DDL, drop non-unique secondary indexes during ingestion, and rebuild them once afterward while keeping unique indexes active.

## Recap

- Use `select_stream` + `execute_many` batches for row-oriented ETL so worker memory stays bounded.
- Use `select_to_arrow` / `load_from_arrow` / `load_from_records` for in-process columnar pipelines and `select_to_storage` / `load_from_storage` for Parquet lakehouse staging.
- Use `with session.without_indexes("table"):` when bulk-loading large tables with secondary indexes, and wrap target-table refreshes in an explicit transaction.
