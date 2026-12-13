# SQLite and Aiosqlite

SQLSpec ships `mypyc`-compiled synchronous (`sqlspec.adapters.sqlite`) and asynchronous (`sqlspec.adapters.aiosqlite`) SQLite adapters with managed connection pools, automatic `PRAGMA` initialization, shared-memory `:memory:` URI support, and custom Python SQL functions, collations, aggregates, and window functions.

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| `SqliteConfig` | `sqlspec` (stdlib `sqlite3`) | Sync | `SqliteConnectionPool` (thread-local connection manager with `pool_recycle_seconds`, `health_check_interval`) | CLI tools, synchronous services, embedded local storage, and sub-millisecond unit tests. |
| `AiosqliteConfig` | `sqlspec[aiosqlite]` | Async (`asyncio`) | `AiosqliteConnectionPool` (bounded async queue pool with `pool_size`, `min_size`, `idle_timeout`) | `asyncio` frameworks (Litestar, FastAPI, Starlette, Google ADK) running SQLite on worker threads. |

## Installation & Quickstart

=== "uv"

    ```bash
    uv add sqlspec
    # or async: uv add "sqlspec[aiosqlite]"
    ```

=== "pip"

    ```bash
    pip install sqlspec
    # or async: pip install "sqlspec[aiosqlite]"
    ```

=== "pdm"

    ```bash
    pdm add sqlspec
    # or async: pdm add "sqlspec[aiosqlite]"
    ```

=== "poetry"

    ```bash
    poetry add sqlspec
    # or async: poetry add "sqlspec[aiosqlite]"
    ```

=== "SQLite (Sync)"

    ```{ .python title="docs/examples/drivers/sqlite_connection.py" }
    --8<-- "docs/examples/drivers/sqlite_connection.py:example"
    ```

=== "Aiosqlite (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    spec = SQLSpec()
    config = spec.add_config(
        AiosqliteConfig(
            connection_config={
                "database": "var/app.db",
                "timeout": 30.0,
                "pool_size": 5,
                "min_size": 1,
            },
            driver_features={
                "pragmas": {
                    "journal_mode": "WAL",
                    "synchronous": "NORMAL",
                    "foreign_keys": "ON",
                    "busy_timeout": 5000,
                }
            },
        )
    )
    ```

## Connection & Pool Configuration

- **SQLite (`SqliteConfig`)**: `SqliteConnectionPool` is a thread-local connection manager that recycles connections via `pool_recycle_seconds` and `health_check_interval` directly on `SqliteConnectionParams`. When `database=":memory:"` is configured, `SqliteConfig` automatically normalizes it to a unique shared-cache URI (`file:memory_<hex>?mode=memory&cache=shared`, `uri=True`) so tables persist across thread-local checkouts. See [SQLite Configuration & Parameters](/reference/adapters/sqlite/#configuration-parameters).
- **Aiosqlite (`AiosqliteConfig`)**: `AiosqliteConnectionPool` is a bounded async queue pool configured via `pool_size` (default `5`), `min_size` (default `0`), `connect_timeout`, `idle_timeout`, `operation_timeout`, and `health_check_interval`. See [Aiosqlite Configuration & Parameters](/reference/adapters/aiosqlite/#configuration-parameters).

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `TEXT` (ISO-8601) | `str` / `datetime.datetime` / `datetime.date` | ISO-8601 date and timestamp strings convert via SQLSpec's type coercion pipeline. |
| `INTEGER` | `int` / `bool` | Booleans store as `0` and `1` in SQLite `INTEGER` affinity columns. |
| `REAL` / `NUMERIC` | `float` / `decimal.Decimal` | Floating-point and exact decimal parameter conversion. |
| `JSON` / `TEXT` | `dict` / `list` | Serialized via `json_serializer` and `json_deserializer`; compatible with SQLite `json_extract` and `JSONB`. |
| `BLOB` | `bytes` / `bytearray` | Raw binary column binding. |
| `TEXT` / `BLOB` (`UUID`) | `uuid.UUID` / `str` | UUID parameters bind cleanly as string or bytes representations. |

- **WAL Mode and PRAGMA Tuning**: Pass `driver_features={"pragmas": {"journal_mode": "WAL", "synchronous": "NORMAL", "foreign_keys": "ON", "busy_timeout": 5000}}` (or an `on_connection_create` callback) so every pooled connection applies production concurrency settings on creation.
- **BEGIN IMMEDIATE Concurrency on Aiosqlite**: Under concurrent `asyncio` writes, starting with `DEFERRED` and upgrading to a write lock mid-transaction causes immediate `SQLITE_BUSY` errors. `AiosqliteConfig` defaults `default_transaction_mode` to `"IMMEDIATE"` so writers wait cleanly up to `busy_timeout`.
- **Custom Functions, Collations, Aggregates, and Window Functions**: Register Python callables across every pooled connection using `custom_functions` (`SqliteFunctionConfig` / `AiosqliteFunctionConfig`), `custom_collations` (`SqliteCollationConfig` / `AiosqliteCollationConfig`), `custom_aggregates` (`SqliteAggregateConfig` / `AiosqliteAggregateConfig`), and `custom_window_functions` (`SqliteWindowFunctionConfig` / `AiosqliteWindowFunctionConfig`).

## Connection Exit

Context managers returned by `provide_connection`, `provide_session`, and `pool.get_connection` automatically commit open uncommitted work on a clean context exit and roll back on any exception (including cancellation), on both `SqliteConfig` and `AiosqliteConfig`. Call `rollback()` explicitly before exiting cleanly if you want to discard open modifications. Direct `pool.acquire()` and `pool.release()` calls do not commit on release; releasing an uncommitted connection directly rolls back any open work.

Set `driver_features["reset_session_on_release"] = True` to also drop temp objects, detach added databases, and restore baseline PRAGMAs on release. See [Session Reset on Release](../learn/configuration.md#session-reset-on-release).

## WAL Read-Only Reader Pools

For a file-backed database, `SqliteConfig(replicas=True)` and `AiosqliteConfig(replicas=True)` derive a read-only URI for the same file. The writer owns WAL setup. Readers use `mode=ro` and `PRAGMA query_only=1`, skip write pragmas such as `journal_mode=WAL` and `synchronous=NORMAL`, and retain connection hooks. Memory-only databases cannot provide this file-reader shortcut.

Async readers use `BEGIN DEFERRED`; writers retain their configured transaction mode and serialized writer leases. This avoids taking a write reservation for a read. Native `SQLITE_READONLY` errors map to `ReadOnlyTransactionError`. Open and initialize the writer first, then use `provide_replica_session()` for reads. See the [local reader example](../learn/recipes/read-replicas.md#try-a-local-wal-reader).

## See Also

- [SQLite API Reference](/reference/adapters/sqlite/)
- [Aiosqlite API Reference](/reference/adapters/aiosqlite/)
- [SQLite Dialect Reference](/reference/data-dictionary/dialects/sqlite/)
