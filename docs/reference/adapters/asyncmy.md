# asyncmy Adapter

```python
from sqlspec.adapters.asyncmy import (
    AsyncmyConfig,
    AsyncmyConnectionParams,
    AsyncmyDriver,
    AsyncmyDriverFeatures,
    AsyncmyExceptionHandler,
    AsyncmyPoolParams,
    AsyncmySSLParams,
)
```

Asynchronous MySQL and MariaDB adapter built on `asyncmy`. Inherited execution methods are documented on [`AsyncDriverAdapterBase`](../driver/async.md). See the [MySQL & MariaDB Setup Guide](../../databases/mysql.md) for usage examples and the [MySQL](../data-dictionary/dialects/mysql.md) and [MariaDB](../data-dictionary/dialects/mariadb.md) Data Dictionary SQL Catalogs.

## Configuration & Parameters

::: sqlspec.adapters.asyncmy.AsyncmyConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.asyncmy.AsyncmyConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.asyncmy.AsyncmyPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.asyncmy.config.AsyncmyConnectionParams,sqlspec.adapters.asyncmy.config.AsyncmyPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `dsn` | `str` | - | MySQL/MariaDB connection URI (`mysql://user:pass@host:port/db`). |
| `url` | `str` | - | Connection URL alias parsed identically to `dsn`. |
| `connection_string` | `str` | - | Connection string alias parsed identically to `dsn`. |
| `host` | `str` | `'localhost'` | MySQL or MariaDB server hostname (defaults to `'localhost'`). |
| `user` | `str` | - | Database account username. |
| `username` | `str` | - | Alias normalized to `user` when `user` is omitted. |
| `password` | `str` | - | Password for the database user. |
| `database` | `str` | - | Default schema/database selected upon connecting. |
| `db` | `str` | - | Alias for `database` accepted by `asyncmy`. |
| `port` | `int` | `3306` | MySQL/MariaDB TCP port (defaults to `3306`). |
| `unix_socket` | `str` | - | Filesystem path to a local MySQL Unix domain socket. |
| `charset` | `str` | `'utf8mb4'` | Connection character set (defaults to `'utf8mb4'`). |
| `connect_timeout` | `int or float` | - | TCP handshake and authentication timeout in seconds. |
| `read_default_file` | `str` | - | Path to a MySQL `my.cnf` option file. |
| `read_default_group` | `str` | - | Option group name read from `read_default_file`. |
| `autocommit` | `bool or None` | - | Enable MySQL autocommit mode on new connections, or `None` to use the server default. |
| `allow_local_infile` | `bool` | - | Permit client-side `LOAD DATA LOCAL INFILE` transfers. |
| `allow_public_key_retrieval` | `bool` | - | Allow retrieving the server RSA public key during `caching_sha2_password` authentication. |
| `local_infile` | `bool` | - | Alias enabling `LOAD DATA LOCAL INFILE` support. |
| `enable_cleartext_plugin` | `bool` | - | Enable the `mysql_clear_password` client authentication plugin. |
| `ssl` | `AsyncmySSLParams or ssl.SSLContext or dict[str, Any]` | - | TLS configuration mapping or `ssl.SSLContext` instance. |
| `sql_mode` | `str` | - | Session `sql_mode` string applied when the connection opens. |
| `init_command` | `str` | - | SQL statement executed immediately after authentication. |
| `auth_plugin_map` | `dict[str or bytes, type[Any]]` | - | Mapping from MySQL auth plugin names to custom handler classes. |
| `binary_prefix` | `bool` | - | Emit `_binary` introducer prefixes when escaping `bytes` literals. |
| `client_flag` | `int` | - | Bitmask of MySQL `CLIENT_*` protocol capability flags. |
| `conv` | `dict[Any, Any]` | - | Custom MySQL field-type conversion table. |
| `cursor_class` | `type[AsyncmyRawCursor] or type[AsyncmyDictCursor]` | - | Cursor class alias normalized for `asyncmy` connections. |
| `cursor_cls` | `type[AsyncmyRawCursor] or type[AsyncmyDictCursor]` | - | Default `asyncmy` cursor class used by raw connections. |
| `max_allowed_packet` | `int` | `16 MiB` | Maximum client packet size in bytes (defaults to `16 MiB` in `asyncmy`). |
| `password_creator` | `Callable[[], str or bytes or Awaitable[str or bytes]]` | - | Sync or async callable returning a fresh password before each connection attempt. |
| `program_name` | `str` | - | Client program name reported in `performance_schema.session_connect_attrs`. |
| `query_callback` | `Callable[[Any, str, float], Any]` | - | Callback invoked as `callback(cursor, query, elapsed_ms)` after each statement. |
| `read_timeout` | `int or float` | - | Socket read timeout in seconds for query responses. |
| `server_public_key` | `str or bytes` | - | RSA public key PEM used for `caching_sha2_password` / `sha256_password` exchange. |
| `sock` | `socket.socket` | - | Pre-connected socket used instead of opening a TCP or Unix socket. |
| `stmt_cache_size` | `int` | - | Maximum prepared statements cached per `asyncmy` connection. |
| `use_unicode` | `bool` | `True` | Decode string columns into Python `str` values (defaults to `True`). |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `asyncmy.connect` / `create_pool`. Explicit options take precedence. |
| `minsize` | `int` | - | Minimum number of open connections maintained in `asyncmy.Pool`. |
| `maxsize` | `int` | - | Maximum number of concurrent connections allowed in `asyncmy.Pool`. |
| `echo` | `bool` | - | Log executed SQL statements on `asyncmy` connections and pools. |
| `pool_recycle` | `int` | - | Maximum connection age in seconds before `asyncmy` recycles pooled connections. |
<!-- GENERATED:END config-table:sqlspec.adapters.asyncmy.config.AsyncmyConnectionParams,sqlspec.adapters.asyncmy.config.AsyncmyPoolParams -->

::: sqlspec.adapters.asyncmy.AsyncmyDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.asyncmy.config.AsyncmyDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `enable_local_infile_bulk_load` | `bool` | - | Use `LOAD DATA LOCAL INFILE` for `load_from_arrow` when local infile is enabled on the connection. |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[[AsyncmyConnection], Awaitable[None]]` | - | Async callback invoked once per physical `asyncmy` connection acquired from the pool. |
| `reset_session_on_release` | `bool` | `False` | Send `COM_RESET_CONNECTION` and re-initialize each connection when it is released (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole MySQL/MariaDB backend). |
<!-- GENERATED:END config-table:sqlspec.adapters.asyncmy.config.AsyncmyDriverFeatures -->

::: sqlspec.adapters.asyncmy.AsyncmySSLParams
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.asyncmy.AsyncmyDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.asyncmy.AsyncmyExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.asyncmy.data_dictionary.AsyncmyDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.asyncmy.litestar.AsyncmyLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.asyncmy.litestar.AsyncmyStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.asyncmy.adk.AsyncmyADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.asyncmy.adk.AsyncmyADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.asyncmy.adk.AsyncmyADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.asyncmy.events.AsyncmyEventQueueStore
    options:
      heading_level: 4
      members: false
