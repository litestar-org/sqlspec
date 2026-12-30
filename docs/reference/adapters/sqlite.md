# sqlite Adapter

```python
from sqlspec.adapters.sqlite import (
    SqliteAggregateConfig,
    SqliteCollationConfig,
    SqliteConfig,
    SqliteConnectionParams,
    SqliteConnectionPool,
    SqliteDriver,
    SqliteDriverFeatures,
    SqliteExceptionHandler,
    SqliteFunctionConfig,
    SqliteWindowFunctionConfig,
)
```

Synchronous SQLite adapter built on Python's standard library `sqlite3` with thread-local connection pooling and WAL pragma helpers. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md). See the [SQLite Setup Guide](../../databases/sqlite.md) for in-memory URI and WAL configuration, and the [SQLite Data Dictionary & SQL Catalog](../data-dictionary/dialects/sqlite.md).

## Configuration & Parameters

::: sqlspec.adapters.sqlite.SqliteConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.sqlite.SqliteConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.sqlite.config.SqliteConnectionParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `database` | `str or PathLike[str]` | - | Filesystem path, `':memory:'`, or `file:...` URI for the SQLite database. |
| `timeout` | `float` | - | Busy lock wait timeout in seconds passed to `sqlite3.connect`. |
| `detect_types` | `int` | - | Bitmask of `sqlite3.PARSE_DECLTYPES` and `sqlite3.PARSE_COLNAMES` flags. |
| `isolation_level` | `Literal['DEFERRED', 'IMMEDIATE', 'EXCLUSIVE'] or None` | - | Implicit transaction begin mode, or `None` for manual/autocommit control. |
| `check_same_thread` | `bool` | - | Restrict raw `sqlite3.Connection` usage to the creating OS thread. |
| `factory` | `SqliteConnectionFactory or None` | - | Custom `sqlite3.Connection` subclass passed to `sqlite3.connect`. |
| `cached_statements` | `int` | - | Number of compiled SQLite VM statements cached per connection by `sqlite3`. |
| `query_only` | `bool` | - | Enforce read-only queries on every physical connection. |
| `uri` | `bool` | - | Interpret `database` as a SQLite `file:` URI supporting query parameters. |
| `autocommit` | `SQLiteAutocommitMode` | - | PEP 249 / Python 3.12+ autocommit control flag or `sqlite3.LEGACY_TRANSACTION_CONTROL` (`-1`). |
| `pool_recycle_seconds` | `int` | - | Maximum connection age in seconds before recycling pooled SQLite connections. |
| `health_check_interval` | `float` | - | Minimum interval in seconds between connection liveness probes in `SqliteConnectionPool`. |
| `enable_optimizations` | `bool` | - | Apply recommended SQLite `PRAGMA` settings (WAL journal mode, synchronous=NORMAL, busy_timeout) on connect. |
| `enable_foreign_keys` | `bool` | `False` | Execute `PRAGMA foreign_keys = ON` when initializing each connection (defaults to `False`). |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `sqlite3.connect`. Explicit options take precedence. |
<!-- GENERATED:END config-table:sqlspec.adapters.sqlite.config.SqliteConnectionParams -->

::: sqlspec.adapters.sqlite.SqliteDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.sqlite.config.SqliteDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `enable_custom_adapters` | `bool` | `False` | Register global `sqlite3` module type adapters/converters (defaults to `False`). |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer used for bound parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer used for JSON column decoding (defaults to `from_json`). |
| `on_connection_create` | `Callable[[SqliteConnection], None]` | - | Synchronous hook called with each raw `sqlite3.Connection` after PRAGMA setup. |
| `reset_session_on_release` | `bool` | `False` | Drop temp objects, detach databases, and restore baseline PRAGMAs when a connection is released (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole SQLite backend). |
| `custom_functions` | `Sequence[SqliteFunctionConfig]` | - | Scalar SQL functions registered via `conn.create_function` on each connection. |
| `custom_collations` | `Sequence[SqliteCollationConfig]` | - | Custom string collations registered via `conn.create_collation` on each connection. |
| `custom_aggregates` | `Sequence[SqliteAggregateConfig]` | - | Custom SQL aggregate classes registered via `conn.create_aggregate`. |
| `custom_window_functions` | `Sequence[SqliteWindowFunctionConfig]` | - | Custom SQL window function classes registered via `conn.create_window_function`. |
| `default_transaction_mode` | `Literal['DEFERRED', 'IMMEDIATE', 'EXCLUSIVE']` | - | Default `BEGIN` locking mode used by `begin()` (`DEFERRED`, `IMMEDIATE`, or `EXCLUSIVE`). |
| `authorizer_callback` | `Callable[[int, str or None, str or None, str or None, str or None], int]` | - | SQLite compile-time access control hook registered via `conn.set_authorizer`. |
| `trace_callback` | `Callable[[str], None]` | - | Statement trace callback registered via `conn.set_trace_callback`. |
| `progress_handler` | `Callable[[], int or None]` | - | SQLite VM progress hook invoked every `progress_handler_interval` opcodes. |
| `progress_handler_interval` | `int` | - | Positive VM opcode count between `progress_handler` invocations. |
| `row_factory` | `Literal['row', 'dict', 'tuple'] or Callable[..., Any]` | - | Raw connection row factory selector (`'row'`, `'dict'`, `'tuple'`) or custom callable. |
| `text_factory` | `Callable[[bytes], Any]` | - | Decoder callable assigned to `conn.text_factory` for `TEXT` columns. |
| `pragmas` | `Mapping[str, str or int or bool]` | - | Additional `PRAGMA` key/value overrides applied after built-in connection optimizations. |
| `extensions` | `Sequence[str]` | - | Shared-library SQLite extension paths loaded via `conn.load_extension`. |
<!-- GENERATED:END config-table:sqlspec.adapters.sqlite.config.SqliteDriverFeatures -->

::: sqlspec.adapters.sqlite.SqliteFunctionConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.SqliteCollationConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.SqliteAggregateConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.SqliteWindowFunctionConfig
    options:
      heading_level: 4
      members: false

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.sqlite.SqliteDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.sqlite.SqliteExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.sqlite.SqliteConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.sqlite.data_dictionary.SqliteDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.sqlite.litestar.SqliteLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.sqlite.litestar.SqliteStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.adk.SqliteADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.sqlite.adk.SqliteADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.adk.SqliteADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.sqlite.events.SqliteEventsConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.sqlite.events.SqliteEventQueueStore
    options:
      heading_level: 4
      members: false
