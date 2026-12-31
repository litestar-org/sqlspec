# aiomysql Adapter

```python
from sqlspec.adapters.aiomysql import (
    AiomysqlConfig,
    AiomysqlConnectionParams,
    AiomysqlDriver,
    AiomysqlDriverFeatures,
    AiomysqlExceptionHandler,
    AiomysqlPoolParams,
)
```

Asynchronous MySQL and MariaDB adapter built on `aiomysql`. Inherited execution methods are documented on [`AsyncDriverAdapterBase`](../driver/async.md). See the [MySQL & MariaDB Setup Guide](../../databases/mysql.md) for usage examples and the [MySQL](../data-dictionary/dialects/mysql.md) and [MariaDB](../data-dictionary/dialects/mariadb.md) Data Dictionary SQL Catalogs.

## Configuration & Parameters

::: sqlspec.adapters.aiomysql.AiomysqlConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiomysql.AiomysqlConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiomysql.AiomysqlPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.aiomysql.config.AiomysqlConnectionParams,sqlspec.adapters.aiomysql.config.AiomysqlPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `dsn` | `str` | - | MySQL/MariaDB connection URI (`mysql://user:pass@host:port/db`). |
| `url` | `str` | - | Connection URL alias parsed identically to `dsn`. |
| `connection_string` | `str` | - | Connection string alias parsed identically to `dsn`. |
| `host` | `str` | `'localhost'` | MySQL or MariaDB server hostname (defaults to `'localhost'`). |
| `user` | `str` | - | Database account username. |
| `username` | `str` | - | Alias normalized to `user` when `user` is omitted. |
| `password` | `str` | - | Password for the database user. |
| `passwd` | `str` | - | Legacy PyMySQL/aiomysql alias for `password`. |
| `db` | `str` | - | Default schema/database selected upon connecting. |
| `database` | `str` | - | Alias normalized to `db` when `db` is omitted. |
| `port` | `int` | `3306` | MySQL/MariaDB TCP port (defaults to `3306`). |
| `unix_socket` | `str` | - | Filesystem path to a local MySQL Unix domain socket. |
| `charset` | `str` | `'utf8mb4'` | Connection character set (defaults to `'utf8mb4'`). |
| `connect_timeout` | `int or float or None` | - | TCP connection establishment timeout in seconds. |
| `read_default_file` | `str` | - | Path to a MySQL `my.cnf` option file. |
| `read_default_group` | `str` | - | Option group name read from `read_default_file`. |
| `autocommit` | `bool or None` | - | Enable MySQL autocommit mode on new connections. |
| `allow_local_infile` | `bool` | - | Alias enabling client-side `LOAD DATA LOCAL INFILE` transfers. |
| `echo` | `bool` | - | Log executed SQL statements through `aiomysql`. |
| `local_infile` | `bool` | - | Permit client-side `LOAD DATA LOCAL INFILE` transfers. |
| `ssl` | `SSLContext` | - | Configured `ssl.SSLContext` used for TLS connections. |
| `sql_mode` | `str` | - | Session `sql_mode` string applied at connection startup. |
| `init_command` | `str` | - | SQL statement executed immediately after authentication. |
| `conv` | `dict[int, Callable[[bytes], Any]] or dict[int, type[Any]] or Mapping[int, Any]` | - | Custom PyMySQL/aiomysql type decoder mapping. |
| `use_unicode` | `bool or None` | `True` | Decode text columns into Python `str` values (defaults to `True`). |
| `client_flag` | `int` | - | Bitmask of MySQL `CLIENT_*` capability flags. |
| `cursorclass` | `type[AiomysqlRawCursor] or type[AiomysqlDictCursor]` | - | Default `aiomysql` cursor class instantiated by `conn.cursor()`. |
| `cursor_class` | `type[AiomysqlRawCursor] or type[AiomysqlDictCursor]` | - | Alias normalized to `cursorclass`. |
| `auth_plugin` | `str` | - | Explicit client authentication plugin name (such as `caching_sha2_password`). |
| `program_name` | `str` | - | Application name reported in MySQL connection attributes. |
| `server_public_key` | `str or bytes` | - | Server RSA public key PEM for SHA-256 password exchange. |
| `loop` | `Any` | - | Explicit `asyncio` event loop passed to `aiomysql`. |
| `extra` | `Mapping[str, Any]` | - | Additional keyword arguments forwarded to `aiomysql.connect`. Explicit options take precedence. |
| `minsize` | `int` | - | Minimum number of open connections maintained in `aiomysql.Pool`. |
| `maxsize` | `int` | - | Maximum number of concurrent connections allowed in `aiomysql.Pool`. |
| `pool_recycle` | `int` | - | Maximum connection age in seconds before recycling pooled connections. |
<!-- GENERATED:END config-table:sqlspec.adapters.aiomysql.config.AiomysqlConnectionParams,sqlspec.adapters.aiomysql.config.AiomysqlPoolParams -->

::: sqlspec.adapters.aiomysql.AiomysqlDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.aiomysql.config.AiomysqlDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[[AiomysqlConnection], Awaitable[None]]` | - | Async callback invoked once per physical `aiomysql` connection acquired from the pool. |
| `reset_session_on_release` | `bool` | `False` | Send `COM_RESET_CONNECTION` and re-initialize each connection when it is released (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole MySQL/MariaDB backend). |
| `enable_local_infile_bulk_load` | `bool` | - | Use `LOAD DATA LOCAL INFILE` for `load_from_arrow` when local infile is enabled. |
<!-- GENERATED:END config-table:sqlspec.adapters.aiomysql.config.AiomysqlDriverFeatures -->

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.aiomysql.AiomysqlDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiomysql.AiomysqlExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.aiomysql.data_dictionary.AiomysqlDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.aiomysql.litestar.AiomysqlLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiomysql.litestar.AiomysqlStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiomysql.adk.AiomysqlADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.aiomysql.adk.AiomysqlADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiomysql.adk.AiomysqlADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.aiomysql.events.AiomysqlEventQueueStore
    options:
      heading_level: 4
      members: false
