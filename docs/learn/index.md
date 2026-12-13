# Learn SQLSpec

This curriculum walks through SQLSpec from your first in-memory SQLite query to production connection management, Arrow analytics, observability, and multi-database recipes.

Every core guide runs out of the box against Python's built-in `sqlite3` module (or `aiosqlite` for `asyncio`) so you can copy and run examples locally without starting external database containers. When you are ready to connect to PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`, `pg8000`), CockroachDB, Oracle, DuckDB, Snowflake, Databricks, BigQuery, Spanner, Teradata Vantage, MySQL, MariaDB, SQL Server, Sybase ASE, SAP SQL Anywhere, IBM Db2 (`db2`, `pydrda`), ADBC, or Arrow ODBC, pair these guides with the adapter setup pages under [Databases](../databases/index.md).

## Execution Architecture

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/execution-architecture-light.svg#only-light" alt="SQLSpec compilation and execution architecture" loading="lazy" />
  <img src="../assets/diagrams/execution-architecture-dark.svg#only-dark" alt="SQLSpec compilation and execution architecture" loading="lazy" />
</figure>

SQLSpec keeps each layer explicit:

1. **Registry and Config**: `SQLSpec` and typed `*Config` classes own connection pools, statement caches, named `.sql` loaders, and observability hooks.
2. **Driver Session**: Short-lived `session` context managers expose consistent `select*`, `fetch*`, `execute*`, `select_stream`, and `select_to_arrow` methods across all 27 database adapters; see [Querying](querying.md).
3. **Statement and Parameter Compiler**: Parameter styles (`:name`, `?`, `$1`, `@name`), `StatementFilter` predicates, and fluent `sql.*` builders compile once per SQL shape and reuse cached plans across sessions; see [Parameters](parameters.md).

## Query Authoring

Raw SQL strings, `SQL(...)` statements, named `.sql` files, and fluent builders all feed the same driver execution methods (`session.select*`, `session.fetch*`, `session.execute*`) and accept composable `*filters: StatementFilter` arguments. [Querying](querying.md) compares them side by side.

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/parameter-pipeline-light.svg#only-light" alt="SQLSpec parameter compilation and dialect conversion pipeline" loading="lazy" />
  <img src="../assets/diagrams/parameter-pipeline-dark.svg#only-dark" alt="SQLSpec parameter compilation and dialect conversion pipeline" loading="lazy" />
</figure>

## How to Read This Guide

- **Run Locally**: Examples import `SqliteConfig` (sync) or `AiosqliteConfig` (async) and execute via `uv run python -m docs.examples...`.
- **Sync and Async Parity**: Async drivers mirror the sync session surface with `async with` and `await`.
- **Portable Configs**: Moving to `AsyncpgConfig`, `OracleAsyncConfig`, `DuckDBConfig`, or `SpannerSyncConfig` changes only the config object and dialect-specific SQL.

## Getting Started

Start here to install `sqlspec`, run your first parameterized query, and wire database configurations cleanly.

| Guide | Focus |
| --- | --- |
| [Installation](installation.md) | Install the base package, verify your environment, and find setup guides for optional features. |
| [Quickstart](quickstart.md) | Execute synchronous and asynchronous SQLite queries and decode rows into `msgspec.Struct` models. |
| [Configuration](configuration.md) | Register single or multiple databases on `SQLSpec`, choose pooled vs direct configs, customize `StatementConfig`, and attach lifecycle hooks. |

## Core Querying and Transactions

Master day-to-day query execution, parameter safety, typed row hydration, and explicit transaction boundaries.

| Guide | Focus |
| --- | --- |
| [Querying](querying.md) | Choose between `execute`, `select*`, `fetch*` aliases, `select_with_total`, `execute_many`, `StatementStack`, and `select_stream`. |
| [Parameters](parameters.md) | Bind named and positional parameters safely across dialects and avoid mixed-parameter pitfalls when composing filters. |
| [Schema Mapping](schema-mapping.md) | Project result rows into `msgspec.Struct`, `TypedDict`, `pydantic.BaseModel`, `dataclasses`, and `attrs` classes with `schema_type`. |
| [Transactions](transactions.md) | Manage `with session.transaction():` context managers, explicit `begin`/`commit`/`rollback`, nested savepoints, and framework commit modes. |

## SQL Files, Query Builder, and Filtering

Organize larger query suites without giving up SQL readability or composable runtime predicates.

| Guide | Focus |
| --- | --- |
| [SQL Files](sql-files.md) | Load `-- name:` SQL blocks from disk or cloud storage, validate `-- param:` headers, and append dynamic `WHERE` clauses. |
| [Query Builder: SELECT & Joins](query-builder.md) | Construct parameterized `SELECT` queries, `Column` expressions, `WHERE`/`OR WHERE` predicates, joins, CTEs, set operations, locking, and `EXPLAIN` plans. |
| [Expressions, Windows & Vector](query-builder-expressions.md) | Compose aggregates, `ROLLUP`/`CUBE`/`GROUPING SETS`, scalar/math/string helpers, `CASE`, window functions, and cross-dialect vector distance / Oracle Hybrid RRF. |
| [DML, MERGE & DDL Builders](query-builder-dml-ddl.md) | Build `INSERT`, `UPDATE`, `DELETE`, `RETURNING`, model-bound mutations, `ON CONFLICT` / `MERGE` upserts, and DDL builders with schema inference. |
| [Filtering and Pagination](filtering-and-pagination.md) | Apply composable `StatementFilter` objects (`LimitOffsetFilter`, `BeforeAfterFilter`, `SearchFilter`, `OrderByFilter`) and keyset cursors. |

## Operations, Analytics, and Quality

Operate schemas, move columnar data, instrument production queries, and keep test suites fast.

| Guide | Focus |
| --- | --- |
| [Migrations](migrations.md) | Author sequential `.sql` and `.py` migrations, configure `pyproject.toml`, and isolate version-tracking schemas. |
| [CLI](cli.md) | Inspect configs, scaffold migrations, apply or squash revisions, and run ADK memory maintenance from the `sqlspec` CLI. |
| [Arrow Analytics](arrow-analytics.md) | Stream query results to Apache Arrow, Polars, or Pandas via `select_to_arrow` and bulk-load with `load_from_arrow` / `load_from_records`. |
| [Storage Pipelines](storage-pipelines.md) | Run `StorageRegistry` (`local`, `obstore`, `fsspec`, custom backends), streaming Parquet/Arrow IPC/CSV exports, and JSONL fixtures. |
| [Data Dictionary](data-dictionary.md) | Introspect tables, columns, indexes, foreign keys, server versions, and dialect-optimal column types across engines. |
| [Observability](observability.md) | Configure `StatementObserver` callbacks, OpenTelemetry spans, Prometheus metrics, wire-level `sqlcommenter`, and log redaction. |
| [Testing](testing.md) | Combine in-memory SQLite unit tests, `pytest-databases` container fixtures, and JSONL table fixtures. |
| [Performance](performance.md) | Understand per-config statement caching, `msgspec` hydration, `sqlspec[mypyc]` wheels, and Arrow batch sizing. |

## Production Recipes

Combine SQLSpec primitives into reusable application patterns in [Production Recipes](recipes/index.md):

- [Service Layer](recipes/service-layer.md) — encapsulate short-lived reads, atomic write transactions, and multi-pool composition roots with `SQLSpecSyncService` and `SQLSpecAsyncService`.
- [Multi-Tenancy](recipes/multi-tenancy.md) — isolate tenants by `bind_key`, schema search paths, or row-level predicates.
- [Health Checks](recipes/health-checks.md) — build lightweight readiness and liveness probes across pooled sync and async adapters.
- [ETL and Bulk Ingest](recipes/etl-and-bulk-ingest.md) — stream chunks, Arrow batches, and batched writes between operational and analytical stores.
