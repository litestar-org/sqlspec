# cockroach-asyncpg Adapter

```python
from sqlspec.adapters.cockroach_asyncpg import (
    CockroachAsyncpgConfig,
    CockroachAsyncpgConnectionConfig,
    CockroachAsyncpgDriver,
    CockroachAsyncpgDriverFeatures,
    CockroachAsyncpgExceptionHandler,
    CockroachAsyncpgPool,
    CockroachAsyncpgPoolConfig,
    CockroachAsyncpgRetryConfig,
    CockroachAsyncpgRLSStrategy,
)
```

Asynchronous CockroachDB adapter built on `asyncpg` with `SQLSTATE 40001` serialization retry handling and follower-read support. Inherited execution methods are documented on [`AsyncDriverAdapterBase`](../driver/async.md). See the [CockroachDB Setup Guide](../../databases/cockroachdb.md) for cluster topology and retry configuration, and the [CockroachDB Data Dictionary & SQL Catalog](../data-dictionary/dialects/cockroachdb.md).

## Configuration & Parameters

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgConnectionConfig
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgPoolConfig
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgConnectionConfig,sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgPoolConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `dsn` | `str` | - | CockroachDB PostgreSQL-compatible connection URI. |
| `host` | `str or Sequence[str]` | - | CockroachDB node hostname, socket directory, or sequence of failover hosts. |
| `port` | `int or Sequence[int]` | `26257` | CockroachDB SQL TCP port or sequence of ports matching the hosts (defaults to `26257`). |
| `user` | `str` | - | CockroachDB SQL username. |
| `password` | `str` | - | Password or JWT token for `user`. |
| `service` | `str` | - | Service profile name in `pg_service.conf`. |
| `servicefile` | `str` | - | Path to an alternate `pg_service.conf` file. |
| `database` | `str` | - | Target CockroachDB database name. |
| `ssl` | `Any` | - | TLS mode string, boolean flag, or `ssl.SSLContext` instance. |
| `passfile` | `str` | - | Path to a `pgpass` password file. |
| `direct_tls` | `bool` | - | Initiate TLS handshake directly without `SSLRequest` negotiation. |
| `timeout` | `float` | - | Connection establishment timeout in seconds. |
| `connect_timeout` | `float` | - | Pool connection establishment timeout in seconds. |
| `command_timeout` | `float` | - | Default per-command timeout in seconds. |
| `application_name` | `str` | - | Application identifier forwarded via `server_settings`. |
| `cluster` | `str` | - | CockroachDB Serverless / Cloud routing cluster identifier. |
| `default_transaction_use_follower_reads` | `bool` | - | Session setting enabling bounded-staleness follower reads on read-only transactions. |
| `results_buffer_size` | `int` | - | CockroachDB server result streaming buffer size in bytes. |
| `statement_cache_size` | `int` | - | Maximum prepared statements cached per connection (`0` disables caching). |
| `max_cached_statement_lifetime` | `int` | - | Maximum age in seconds before cached prepared statements are evicted. |
| `max_cacheable_statement_size` | `int` | - | Maximum SQL byte length eligible for prepared statement caching. |
| `server_settings` | `dict[str, str]` | - | Startup CockroachDB session variables passed at connection time. |
| `target_session_attrs` | `CockroachAsyncpgTargetSessionAttrs` | - | Required node session attribute when connecting across multiple hosts. |
| `statement_timeout` | `int` | - | Per-statement execution timeout in milliseconds forwarded via `server_settings`. |
| `idle_in_transaction_session_timeout` | `int` | - | Idle-in-transaction timeout in milliseconds before aborting open transactions. |
| `krbsrvname` | `str` | - | Kerberos service principal name for GSSAPI authentication. |
| `gsslib` | `CockroachAsyncpgGSSLib` | - | GSSAPI library implementation (`gssapi` or `sspi`). |
| `init_size` | `int or None` | `min_size` | Initial number of connections opened during pool startup (defaults to `min_size` when `None`). |
| `min_size` | `int` | - | Minimum number of open connections maintained in the pool. |
| `max_size` | `int` | - | Maximum number of concurrent connections allowed in the pool. |
| `max_queries` | `int` | - | Number of queries after which a pooled connection is recycled. |
| `max_inactive_connection_lifetime` | `float` | - | Idle timeout in seconds before closing unused connections above `min_size`. |
| `connect` | `Callable[..., Awaitable[CockroachAsyncpgConnection]]` | - | Custom async connection factory passed to `asyncpg.create_pool`. |
| `setup` | `Callable[[CockroachAsyncpgConnection], Awaitable[None]]` | - | Async hook run before each connection checkout from the pool. |
| `init` | `Callable[[CockroachAsyncpgConnection], Awaitable[None]]` | - | Async hook run once when a new physical connection is opened. |
| `reset` | `Callable[[CockroachAsyncpgConnection], Awaitable[None]]` | - | Async hook run when returning a connection to the pool. |
| `loop` | `AbstractEventLoop` | - | Explicit `asyncio` event loop for pool tasks. |
| `connection_class` | `type[CockroachAsyncpgConnection]` | - | Custom `asyncpg.Connection` subclass used by the pool. |
| `record_class` | `type[Record]` | - | Custom `asyncpg.Record` subclass returned by raw queries. |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `asyncpg.create_pool`. Explicit options take precedence. |
<!-- GENERATED:END config-table:sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgConnectionConfig,sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgPoolConfig -->

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `AsyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"rls"` shorthand, applied to every session and connection lease. |
| `tenant_session_baseline` | `Mapping[str, str]` | - | Declared session settings replayed before each tenant checkout. |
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
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer registered on `json`/`jsonb` codecs (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer registered on `json`/`jsonb` codecs (defaults to `from_json`). |
| `enable_json_codecs` | `bool` | `True` | Register automatic `json` and `jsonb` codecs on new connections (defaults to `True`). |
| `enable_pgvector` | `bool` | - | Register `pgvector` codecs for CockroachDB `VECTOR` columns when `pgvector` is installed. |
| `on_connection_create` | `Callable[[CockroachAsyncpgConnection], Awaitable[None]]` | - | Async callback invoked with each raw `asyncpg` connection after codec initialization. |
| `reset_session_on_release` | `bool` | `False` | Clear cursors, session authorization, and session settings when a connection is released (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable queue-backed SQLSpec event channel support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` for CockroachDB table-backed polling). |
<!-- GENERATED:END config-table:sqlspec.adapters.cockroach_asyncpg.config.CockroachAsyncpgDriverFeatures -->

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgRetryConfig
    options:
      heading_level: 3
      members: false

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rls"}`; `"default"` and `True` select the CockroachDB strategy. Omitted or `None` pooler mode becomes `"session"`; transaction, statement, and auto modes are rejected. Both providers acquire through the tenant lease. Dirty connections are terminated and released to native pool bookkeeping only after physical disposal.

Declare settings that raw `asyncpg` `init` or `setup` pool hooks change in `tenant_session_baseline`; the lease replays them after the native pool reset. Those hooks require an explicit declaration (`{}` when they leave no lasting settings), and a baseline value must agree with `server_settings`.

One management query captures/applies owned GUCs; another restores/verifies them. Unset owned keys restore to an empty string because NULL does not reset a CockroachDB setting. Cleanup uses no blanket RESET ALL. Existing retry and follower-read behavior remains available; database policies must enforce tenant access.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgRLSStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgDriver
    options:
      heading_level: 3
      members:
        - run_transaction_with_retry

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.cockroach_asyncpg.CockroachAsyncpgPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.cockroach_asyncpg.data_dictionary.CockroachAsyncpgDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.cockroach_asyncpg.litestar.CockroachAsyncpgLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_asyncpg.litestar.CockroachAsyncpgStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_asyncpg.adk.CockroachAsyncpgADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.cockroach_asyncpg.adk.CockroachAsyncpgADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_asyncpg.adk.CockroachAsyncpgADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.cockroach_asyncpg.events.CockroachAsyncpgEventQueueStore
    options:
      heading_level: 4
      members: false
