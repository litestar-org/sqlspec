# CockroachDB

SQLSpec provides two dedicated CockroachDB adapters—`sqlspec.adapters.cockroach_asyncpg` (`CockroachAsyncpgConfig`) and `sqlspec.adapters.cockroach_psycopg` (`CockroachPsycopgSyncConfig`, `CockroachPsycopgAsyncConfig`)—layering distributed `40001` transaction retry policies, bounded exponential jitter, and `AS OF SYSTEM TIME` follower reads onto PostgreSQL wire drivers.

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| `CockroachAsyncpgConfig` | `sqlspec[cockroachdb]` or `sqlspec[asyncpg]` | Async (`asyncio`) | `asyncpg.Pool` (`CockroachAsyncpgPool`) | Pure-`asyncio` distributed OLTP services prioritizing binary-protocol performance. |
| `CockroachPsycopgAsyncConfig` | `sqlspec[cockroachdb]` or `sqlspec[psycopg]` | Async (`asyncio`) | `psycopg_pool.AsyncConnectionPool` (or `AsyncNullConnectionPool`) | Async services requiring libpq TLS/GSSAPI certificate options or serverless `enable_pooling=False`. |
| `CockroachPsycopgSyncConfig` | `sqlspec[cockroachdb]` or `sqlspec[psycopg]` | Sync | `psycopg_pool.ConnectionPool` (or `NullConnectionPool`) | Synchronous services, CLI tools, and background workers targeting CockroachDB clusters. |

## Installation & Quickstart

=== "uv"

    ```bash
    uv add "sqlspec[cockroachdb]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[cockroachdb]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[cockroachdb]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[cockroachdb]"
    ```

=== "CockroachAsyncpg (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgConfig

    spec = SQLSpec()
    config = spec.add_config(
        CockroachAsyncpgConfig(
            connection_config={
                "dsn": "postgresql://root@localhost:26257/defaultdb",
                "min_size": 2,
                "max_size": 20,
            },
            driver_features={
                "enable_auto_retry": True,
                "max_retries": 5,
                "enable_follower_reads": False,
            },
        )
    )
    ```

=== "CockroachPsycopg (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgAsyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        CockroachPsycopgAsyncConfig(
            connection_config={
                "conninfo": "postgresql://root@localhost:26257/defaultdb",
                "min_size": 2,
                "max_size": 20,
            },
            driver_features={"enable_auto_retry": True, "max_retries": 5},
        )
    )
    ```

=== "CockroachPsycopg (Sync)"

    ```{ .python title="docs/examples/drivers/cockroach_psycopg_connection.py" }
    --8<-- "docs/examples/drivers/cockroach_psycopg_connection.py:example"
    ```

## Connection & Pool Configuration

Each CockroachDB adapter documents its connection, pool, and `driver_features` TypedDict schemas on its API reference page:

| Adapter | Connection & Pool Parameters | Driver Features | Notes |
| --- | --- | --- | --- |
| `cockroach_asyncpg` | [`CockroachAsyncpgConnectionConfig`, `CockroachAsyncpgPoolConfig`](/reference/adapters/cockroach-asyncpg/#configuration-parameters) | `CockroachAsyncpgDriverFeatures` | Async `asyncpg` binary protocol with automatic `40001` retry and follower reads. |
| `cockroach_psycopg` | [`CockroachPsycopgConnectionConfig`, `CockroachPsycopgPoolConfig`](/reference/adapters/cockroach-psycopg/#configuration-parameters) | `CockroachPsycopgDriverFeatures` | Sync and async `psycopg` v3 with libpq TLS/GSSAPI options and serverless null pooling. |

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `JSONB` / `JSON` | `dict` / `list` | Encoded with `json_serializer` and decoded with `json_deserializer`. `cockroach_asyncpg` registers binary codecs when `enable_json_codecs=True` (default); `cockroach_psycopg` installs the serializer through Psycopg's JSON dumpers. |
| `UUID` | `uuid.UUID` / `str` | Recommended distributed primary key type (`UUID DEFAULT gen_random_uuid()`). |
| `INT8` / `INT64` | `int` | CockroachDB's default 64-bit integer type (`unique_rowid()`). |
| `DECIMAL` / `NUMERIC` | `decimal.Decimal` | Exact arbitrary-precision decimal arithmetic. |
| `TIMESTAMPTZ` / `TIMESTAMP` | `datetime.datetime` | Timezone-aware and naive timestamp mapping. |
| `BYTES` / `BYTEA` | `bytes` / `bytearray` | Binary wire transport. |

- **Automatic 40001 Serialization Retry**: CockroachDB runs transactions at `SERIALIZABLE` isolation by default. Contended transactions raise `SQLSTATE 40001` (`SerializationConflictError`); when `enable_auto_retry=True` (default), SQLSpec retries operations using `CockroachAsyncpgRetryConfig` / `CockroachPsycopgRetryConfig` (`max_retries`, `retry_delay_base_ms`, `retry_delay_max_ms`, `enable_retry_logging`) with jittered exponential backoff.
- **Follower Reads (`AS OF SYSTEM TIME`)**: When `enable_follower_reads=True`, read-only queries execute inside an explicit read-only transaction with `SET TRANSACTION AS OF SYSTEM TIME <default_staleness>` (such as `"-10s"` or `"follower_read_timestamp()"`) and commit cleanly afterward so pooled connections never leak stale-read state.
- **Distributed Primary Keys**: Prefer `UUID DEFAULT gen_random_uuid()` over monotonic `SERIAL` sequences on write-heavy tables to avoid single-range hotspotting across CockroachDB nodes.
- **Transactional Event Queue**: Because CockroachDB does not implement PostgreSQL `LISTEN/NOTIFY`, `EventChannel` uses SQLSpec's transactional table-backed queue store (`CockroachAsyncpgEventQueueStore`, `CockroachPsycopgSyncEventQueueStore`, `CockroachPsycopgAsyncEventQueueStore`) automatically.

## Follower Reads and Read-Only Sessions

`CockroachAsyncpgConfig`, `CockroachPsycopgSyncConfig`, and `CockroachPsycopgAsyncConfig` can serve follower reads from one shared pool. `provide_replica_session()` defaults to `staleness="follower_read_timestamp()"` and applies a native `AS OF SYSTEM TIME` read. A supported bounded-staleness interval can choose an older timestamp explicitly.

Follower reads can be stale; they are not read-after-write primary reads. Their driver rejects writes with `ReadOnlyTransactionError`. A primary routing scope bypasses the follower path. Use separate endpoint pools only when your topology needs them. See [Replica Operations](../learn/recipes/read-replicas-operations.md).

## See Also

- [Cockroach AsyncPG API Reference](/reference/adapters/cockroach-asyncpg/)
- [Cockroach Psycopg API Reference](/reference/adapters/cockroach-psycopg/)
- [CockroachDB Dialect Reference](/reference/data-dictionary/dialects/cockroachdb/)
