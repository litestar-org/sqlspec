# cockroach-psycopg Adapter

```python
from sqlspec.adapters.cockroach_psycopg import (
    CockroachPsycopgAsyncConfig,
    CockroachPsycopgAsyncDriver,
    CockroachPsycopgAsyncExceptionHandler,
    CockroachPsycopgConnectionConfig,
    CockroachPsycopgDriverFeatures,
    CockroachPsycopgPoolConfig,
    CockroachPsycopgRetryConfig,
    CockroachPsycopgSyncConfig,
    CockroachPsycopgSyncDriver,
    CockroachPsycopgSyncExceptionHandler,
    CockroachPsycopgSyncRLSStrategy,
    CockroachPsycopgAsyncRLSStrategy,
)
```

Synchronous and asynchronous CockroachDB adapters built on `psycopg` v3 with `SQLSTATE 40001` retry policies and follower-read support. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md) and [`AsyncDriverAdapterBase`](../driver/async.md). See the [CockroachDB Setup Guide](../../databases/cockroachdb.md) for usage examples and the [CockroachDB Data Dictionary & SQL Catalog](../data-dictionary/dialects/cockroachdb.md).

## Configuration & Parameters

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgSyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgAsyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgConnectionConfig
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgPoolConfig
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgConnectionConfig,sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgPoolConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `conninfo` | `str` | - | CockroachDB libpq connection URI or keyword/value conninfo string. |
| `host` | `str` | - | CockroachDB node or load-balancer hostname. |
| `port` | `int or str` | `26257` | CockroachDB SQL TCP port or comma-separated multi-host ports (defaults to `26257`). |
| `target_session_attrs` | `Literal['any', 'read-write', 'read-only', 'primary', 'standby', 'prefer-standby']` | - | Required server role for multi-host libpq connections. |
| `load_balance_hosts` | `Literal['disable', 'random']` | - | Host connection ordering policy across multi-host targets. |
| `user` | `str` | - | CockroachDB SQL username. |
| `password` | `str` | - | Password or JWT token for `user`. |
| `dbname` | `str` | - | Target CockroachDB database name. |
| `connect_timeout` | `int` | - | Connection establishment timeout in seconds. |
| `options` | `str` | - | Command-line startup session options sent to CockroachDB. |
| `default_transaction_use_follower_reads` | `bool` | - | Enable bounded-staleness follower reads for read-only transactions. |
| `results_buffer_size` | `int` | - | CockroachDB server result streaming buffer size in bytes. |
| `statement_timeout` | `int` | - | Per-statement execution timeout in milliseconds. |
| `idle_in_transaction_session_timeout` | `int` | - | Idle-in-transaction timeout in milliseconds before aborting open transactions. |
| `application_name` | `str` | - | Application identifier visible in CockroachDB session diagnostics. |
| `sslmode` | `str` | - | libpq TLS verification mode (such as `require` or `verify-full`). |
| `sslcert` | `str` | - | Path to the client TLS certificate file. |
| `sslkey` | `str` | - | Path to the client TLS private key file. |
| `sslrootcert` | `str` | - | Path to the root CA certificate bundle. |
| `autocommit` | `bool` | - | Enable Psycopg autocommit mode outside explicit transactions. |
| `prepare_threshold` | `int or None` | - | Executions before Psycopg prepares a statement server-side, or `None` to disable. |
| `row_factory` | `Callable[..., Any]` | - | Custom Psycopg row factory applied to raw connections. |
| `cursor_factory` | `type[Any]` | - | Custom Psycopg cursor class used by raw connections. |
| `context` | `Any` | - | Psycopg `AdaptContext` providing custom type adapters. |
| `cluster` | `str` | - | CockroachDB Serverless / Cloud routing cluster identifier. |
| `extra` | `dict[str, Any]` | - | Additional libpq keyword parameters merged into `connect`. Explicit options take precedence. |
| `min_size` | `int` | - | Minimum number of connections maintained in `ConnectionPool` / `AsyncConnectionPool`. |
| `max_size` | `int` | - | Maximum number of connections allowed in the pool. |
| `name` | `str` | - | Diagnostic pool name used in logs and worker threads. |
| `timeout` | `float` | - | Maximum wait time in seconds when acquiring a connection from the pool. |
| `max_waiting` | `int` | - | Maximum queued callers waiting for an available connection (`0` means unlimited). |
| `max_lifetime` | `float` | - | Maximum lifetime in seconds before a pooled connection is recycled. |
| `max_idle` | `float` | - | Maximum idle time in seconds before shrinking connections above `min_size`. |
| `reconnect_timeout` | `float` | - | Duration in seconds the pool retries failed connection attempts before invoking `reconnect_failed`. |
| `reconnect_failed` | `Callable[..., Any]` | - | Callback invoked when pool reconnection attempts exceed `reconnect_timeout`. |
| `num_workers` | `int` | - | Number of background maintenance worker threads/tasks managed by the pool. |
| `configure` | `Callable[..., Any]` | - | Callback invoked once on each newly created connection before entering the pool. |
| `check` | `Callable[..., Any]` | - | Health-check callback invoked before handing out a pooled connection. |
| `reset` | `Callable[..., Any]` | - | Callback invoked to clean connection state when returned to the pool. |
| `open` | `bool or None` | - | Whether to open the pool immediately during construction. |
| `close_returns` | `bool` | - | Make `conn.close()` return the connection to the pool instead of closing the socket. |
| `kwargs` | `dict[str, Any]` | - | Explicit connection keyword dictionary passed to `psycopg.connect`. |
<!-- GENERATED:END config-table:sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgConnectionConfig,sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgPoolConfig -->

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `SyncTenantStrategy or AsyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"rls"` shorthand, applied to every session and connection lease. |
| `pooler_mode` | `Literal['session', 'transaction', 'statement', 'auto'] or None` | - | Tenant connections require session affinity. |
| `enable_native_storage` | `bool` | - | Opt in to server-side CockroachDB `EXPORT` and `IMPORT INTO` storage operations. |
| `native_storage_csv_options` | `_NativeStorageCSVOptions` | - | Explicit CSV markers mapping supporting `nullas` (export NULL string), `nullif` (import NULL string), and `skip` (header line count to skip on import). |
| `enable_auto_retry` | `bool` | - | Automatically retry CockroachDB `40001` serialization failure transactions with backoff. |
| `max_retries` | `int` | - | Maximum retry attempts on `40001` transaction serialization conflicts. |
| `retry_delay_base_ms` | `float` | - | Initial exponential backoff delay in milliseconds between serialization retries. |
| `retry_delay_max_ms` | `float` | - | Upper bound in milliseconds on exponential backoff delay between retries. |
| `enable_retry_logging` | `bool` | - | Emit structured debug/warning logs when serialization retries occur. |
| `enable_follower_reads` | `bool` | - | Allow `AS OF SYSTEM TIME` follower-read clauses on read queries. |
| `default_staleness` | `str` | - | Default `AS OF SYSTEM TIME` staleness expression (such as `'-5s'` or `follower_read_timestamp()`). |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to statement parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer retained alongside `json_serializer` (defaults to `from_json`). |
| `on_connection_create` | `Callable[..., Any]` | - | Sync or async callback invoked with each raw Psycopg connection after internal setup. |
| `reset_session_on_release` | `bool` | `False` | Run `DISCARD ALL` on each connection before it returns to the pool (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable queue-backed SQLSpec event channel support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` for CockroachDB table-backed polling). |
| `enable_free_threaded_pool_tuning` | `bool` | `True` | Scale unset sync pool `max_size` and `num_workers` for the host CPU count when running without the GIL (defaults to `True`). |
<!-- GENERATED:END config-table:sqlspec.adapters.cockroach_psycopg.config.CockroachPsycopgDriverFeatures -->

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgRetryConfig
    options:
      heading_level: 3
      members: false

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rls"}`; `"default"` and `True` select the mode-specific CockroachDB strategy. Omitted or `None` pooler mode becomes `"session"`; transaction, statement, and auto modes are rejected. `close_returns=True` is rejected because invalidation must physically close a connection.

Both providers run tenant leases. Capture/apply and restore/verify each use one management query, with transaction completion as a separate operation. Unset owned keys restore to an empty string; NULL does not reset them. Existing retry and follower-read behavior remains available. Cleanup failure physically closes the connection. Tenant leases keep the native commit behavior: a clean exit commits and an exception rolls back.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgSyncRLSStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgAsyncRLSStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgSyncDriver
    options:
      heading_level: 3
      members:
        - run_transaction_with_retry

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgAsyncDriver
    options:
      heading_level: 3
      members:
        - run_transaction_with_retry

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgSyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.CockroachPsycopgAsyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.data_dictionary.CockroachPsycopgSyncDataDictionary
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.data_dictionary.CockroachPsycopgAsyncDataDictionary
    options:
      heading_level: 4
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.cockroach_psycopg.litestar.CockroachPsycopgLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_psycopg.litestar.CockroachPsycopgSyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.litestar.CockroachPsycopgAsyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.adk.CockroachPsycopgADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_psycopg.adk.CockroachPsycopgSyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.adk.CockroachPsycopgAsyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.adk.CockroachPsycopgSyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.adk.CockroachPsycopgAsyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.events.CockroachPsycopgSyncEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_psycopg.events.CockroachPsycopgAsyncEventQueueStore
    options:
      heading_level: 4
      members: false
