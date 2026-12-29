# aiosqlite Adapter

```python
from sqlspec.adapters.aiosqlite import (
    AiosqliteAggregateConfig,
    AiosqliteCollationConfig,
    AiosqliteConfig,
    AiosqliteConnectionParams,
    AiosqliteConnectionPool,
    AiosqliteDriver,
    AiosqliteDriverFeatures,
    AiosqliteExceptionHandler,
    AiosqliteFunctionConfig,
    AiosqlitePoolParams,
    AiosqliteWindowFunctionConfig,
)
```

Asynchronous SQLite adapter built on `aiosqlite`. Inherited execution methods are documented on [`AsyncDriverAdapterBase`](../driver/async.md). See the [SQLite Setup Guide](../../databases/sqlite.md) for async pool and shared-cache in-memory URI configuration, and the [SQLite Data Dictionary & SQL Catalog](../data-dictionary/dialects/sqlite.md).

## Configuration & Parameters

::: sqlspec.adapters.aiosqlite.AiosqliteConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiosqlite.AiosqlitePoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.aiosqlite.config.AiosqliteConnectionParams,sqlspec.adapters.aiosqlite.config.AiosqlitePoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `database` | `str or PathLike[str]` | - | Filesystem path, `':memory:'`, or `file:...` URI for the SQLite database. |
| `timeout` | `float` | - | Busy lock wait timeout in seconds passed to `aiosqlite.connect`. |
| `detect_types` | `int` | - | Bitmask of `sqlite3.PARSE_DECLTYPES` and `sqlite3.PARSE_COLNAMES` flags. |
| `isolation_level` | `SQLiteIsolationLevel` | - | Implicit transaction begin mode, or `None` for manual transaction management. |
| `check_same_thread` | `bool` | - | Restrict underlying `sqlite3.Connection` access to the `aiosqlite` worker thread. |
| `factory` | `AiosqliteConnectionFactory or None` | - | Custom `sqlite3.Connection` subclass instantiated on the worker thread. |
| `cached_statements` | `int` | - | Number of compiled SQLite VM statements cached per connection. |
| `query_only` | `bool` | - | Enforce read-only queries on every physical connection. |
| `uri` | `bool` | - | Interpret `database` as a SQLite `file:` URI supporting query parameters. |
| `iter_chunk_size` | `int` | - | Row batch size fetched per worker-thread hop when iterating `aiosqlite` cursors. |
| `autocommit` | `SQLiteAutocommitMode` | - | PEP 249 / Python 3.12+ autocommit flag or `sqlite3.LEGACY_TRANSACTION_CONTROL` (`-1`). |
| `pool_size` | `int` | - | Maximum number of worker-backed SQLite connections managed by `AiosqliteConnectionPool`. |
| `min_size` | `int` | - | Minimum number of warm connections pre-opened in the pool. |
| `connect_timeout` | `float` | - | Maximum wait time in seconds when acquiring a connection from the pool. |
| `idle_timeout` | `float` | - | Idle duration in seconds before recycling unused pooled connections. |
| `operation_timeout` | `float` | - | Maximum duration in seconds allowed for pool lifecycle operations. |
| `health_check_interval` | `float` | - | Interval in seconds between background or checkout connection health checks. |
| `enable_optimizations` | `bool` | - | Apply WAL journal mode, `synchronous=NORMAL`, and busy-timeout PRAGMAs on connect. |
| `enable_foreign_keys` | `bool` | `False` | Execute `PRAGMA foreign_keys = ON` on every pooled connection (defaults to `False`). |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded directly to `aiosqlite.connect`. Explicit options take precedence. |
<!-- GENERATED:END config-table:sqlspec.adapters.aiosqlite.config.AiosqliteConnectionParams,sqlspec.adapters.aiosqlite.config.AiosqlitePoolParams -->

::: sqlspec.adapters.aiosqlite.AiosqliteDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.aiosqlite.config.AiosqliteDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `enable_custom_adapters` | `bool` | `False` | Register global `sqlite3` module type adapters/converters (defaults to `False`). |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer used for bound parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer used for JSON column decoding (defaults to `from_json`). |
| `reset_session_on_release` | `bool` | `False` | Drop temp objects, detach databases, and restore baseline PRAGMAs when a connection is released (defaults to `False`). |
| `on_connection_create` | `Callable[[AiosqliteConnection], Awaitable[None]]` | - | Async hook invoked with each `aiosqlite.Connection` after PRAGMA initialization. |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole SQLite backend). |
| `custom_functions` | `Sequence[AiosqliteFunctionConfig]` | - | Scalar SQL functions registered on the `aiosqlite` worker thread. |
| `custom_collations` | `Sequence[AiosqliteCollationConfig]` | - | Custom SQL collations registered on the `aiosqlite` worker thread. |
| `custom_aggregates` | `Sequence[AiosqliteAggregateConfig]` | - | Custom SQL aggregate classes registered on each connection. |
| `custom_window_functions` | `Sequence[AiosqliteWindowFunctionConfig]` | - | Custom SQL window function classes registered on each connection. |
| `default_transaction_mode` | `Literal['DEFERRED', 'IMMEDIATE', 'EXCLUSIVE']` | - | Default `BEGIN` locking mode used by `begin()` (`DEFERRED`, `IMMEDIATE`, or `EXCLUSIVE`). |
| `authorizer_callback` | `Callable[[int, str or None, str or None, str or None, str or None], int]` | - | SQLite compile-time authorizer callback executed on the worker thread. |
| `trace_callback` | `Callable[[str], None]` | - | Statement trace callback executed on the worker thread. |
| `progress_handler` | `Callable[[], int or None]` | - | SQLite VM progress hook invoked every `progress_handler_interval` opcodes. |
| `progress_handler_interval` | `int` | - | Positive VM opcode count between `progress_handler` invocations. |
| `row_factory` | `Literal['row', 'dict', 'tuple'] or Callable[..., Any]` | - | Raw connection row factory selector (`'row'`, `'dict'`, `'tuple'`) or custom callable. |
| `text_factory` | `Callable[[bytes], Any]` | - | Decoder callable assigned to `conn.text_factory` for `TEXT` columns. |
| `pragmas` | `Mapping[str, str or int or bool]` | - | Additional `PRAGMA` key/value overrides applied after built-in optimizations. |
| `extensions` | `Sequence[str]` | - | Shared-library SQLite extension paths loaded on each connection. |
<!-- GENERATED:END config-table:sqlspec.adapters.aiosqlite.config.AiosqliteDriverFeatures -->

::: sqlspec.adapters.aiosqlite.AiosqliteFunctionConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteCollationConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteAggregateConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteWindowFunctionConfig
    options:
      heading_level: 4
      members: false

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.aiosqlite.AiosqliteDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiosqlite.AiosqliteConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiosqlite.data_dictionary.AiosqliteDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.aiosqlite.litestar.AiosqliteLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiosqlite.litestar.AiosqliteStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.adk.AiosqliteADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiosqlite.adk.AiosqliteADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.adk.AiosqliteADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiosqlite.events.AiosqliteEventsConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiosqlite.events.AiosqliteEventQueueStore
    options:
      heading_level: 4
      members: false
