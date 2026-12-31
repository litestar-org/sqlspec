# pymysql Adapter

```python
from sqlspec.adapters.pymysql import (
    PyMysqlConfig,
    PyMysqlConnectionParams,
    PyMysqlDriver,
    PyMysqlDriverFeatures,
    PyMysqlExceptionHandler,
    PyMysqlPoolParams,
    PyMysqlSslParams,
)
```

Synchronous MySQL and MariaDB adapter built on `pymysql`. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md). See the [MySQL & MariaDB Setup Guide](../../databases/mysql.md) for usage examples and the [MySQL](../data-dictionary/dialects/mysql.md) and [MariaDB](../data-dictionary/dialects/mariadb.md) Data Dictionary SQL Catalogs.

## Configuration & Parameters

::: sqlspec.adapters.pymysql.PyMysqlConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymysql.PyMysqlConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pymysql.PyMysqlPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pymysql.config.PyMysqlConnectionParams,sqlspec.adapters.pymysql.config.PyMysqlPoolParams -->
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
| `db` | `str` | - | Alias for `database` accepted by `pymysql.connect`. |
| `port` | `int` | `3306` | MySQL/MariaDB TCP port (defaults to `3306`). |
| `unix_socket` | `str` | - | Filesystem path to a local MySQL Unix domain socket. |
| `charset` | `str` | `'utf8mb4'` | Connection character set (defaults to `'utf8mb4'`). |
| `collation` | `str` | - | Session collation paired with `charset`. |
| `sql_mode` | `str` | - | Session `sql_mode` string applied when the connection opens. |
| `read_default_file` | `str` | - | Path to a MySQL `my.cnf` option file. |
| `read_default_group` | `str` | - | Option group name read from `read_default_file`. |
| `conv` | `PyMysqlConverter` | - | Custom PyMySQL type encoder/decoder mapping. |
| `use_unicode` | `bool` | `True` | Decode text columns into Python `str` values (defaults to `True`). |
| `client_flag` | `int` | - | Bitmask of MySQL `CLIENT_*` protocol capability flags. |
| `cursorclass` | `type[PyMysqlRawCursor]` | - | Default PyMySQL cursor class instantiated by `conn.cursor()`. |
| `init_command` | `str` | - | SQL statement executed immediately after authentication. |
| `connect_timeout` | `PyMysqlTimeout` | - | Positive finite TCP handshake and authentication timeout in seconds (at most `31536000`). |
| `read_timeout` | `PyMysqlTimeout` | - | Positive finite socket read timeout in seconds for server responses. |
| `write_timeout` | `PyMysqlTimeout` | - | Positive finite socket write timeout in seconds for outgoing packets. |
| `autocommit` | `bool` | - | Enable MySQL autocommit mode on new connections. |
| `allow_local_infile` | `bool` | - | Alias enabling `LOAD DATA LOCAL INFILE` transfers. |
| `local_infile` | `bool` | - | Permit client-side `LOAD DATA LOCAL INFILE` transfers. |
| `max_allowed_packet` | `int` | - | Maximum client packet size in bytes. |
| `defer_connect` | `bool` | - | Construct the `pymysql.Connection` instance without opening the socket immediately. |
| `auth_plugin_map` | `Mapping[str, type[Any]]` | - | Mapping from MySQL auth plugin names to custom handler classes. |
| `bind_address` | `str` | - | Local source IP address or hostname bound by the client socket. |
| `binary_prefix` | `bool` | - | Emit `_binary` introducer prefixes when escaping `bytes` literals. |
| `program_name` | `str` | - | Application name sent in MySQL connection attributes. |
| `server_public_key` | `str or bytes` | - | Server RSA public key PEM used for SHA-256 password exchange. |
| `ssl` | `PyMysqlSslConfig` | - | TLS `ssl.SSLContext` or `PyMysqlSslParams` mapping. |
| `ssl_ca` | `str` | - | Path to the PEM CA bundle file for TLS verification. |
| `ssl_cert` | `str` | - | Path to the client TLS certificate file. |
| `ssl_disabled` | `bool` | - | Disable TLS negotiation completely when `True`. |
| `ssl_key` | `str` | - | Path to the client TLS private key file. |
| `ssl_key_password` | `str` | - | Passphrase unlocking an encrypted `ssl_key`. |
| `ssl_verify_cert` | `bool` | - | Verify the server TLS certificate against `ssl_ca`. |
| `ssl_verify_identity` | `bool` | - | Verify that the server TLS certificate matches the target hostname. |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `pymysql.connect`. Explicit options take precedence. |
| `pool_recycle_seconds` | `int` | - | Maximum connection age in seconds before recycling pooled PyMySQL connections. |
| `health_check_interval` | `float` | - | Minimum interval in seconds between `conn.ping()` liveness checks. |
<!-- GENERATED:END config-table:sqlspec.adapters.pymysql.config.PyMysqlConnectionParams,sqlspec.adapters.pymysql.config.PyMysqlPoolParams -->

::: sqlspec.adapters.pymysql.PyMysqlDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pymysql.config.PyMysqlDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[[PyMysqlConnection], None]` | - | Synchronous hook invoked with each raw `pymysql.Connection` upon creation. |
| `reset_session_on_release` | `bool` | `False` | Send `COM_RESET_CONNECTION` and re-initialize each connection when it is released (defaults to `False`). |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole MySQL/MariaDB backend). |
| `enable_local_infile_bulk_load` | `bool` | - | Route `load_from_arrow` through `LOAD DATA LOCAL INFILE` when local infile is enabled. |
| `enable_cloud_sql` | `bool` | `False` | Route connections through `cloud-sql-python-connector` (defaults to `False`). |
| `cloud_sql_instance` | `str` | - | Cloud SQL instance connection string in `project:region:instance` format. |
| `cloud_sql_enable_iam_auth` | `bool` | - | Use IAM database authentication with the Cloud SQL Python Connector. |
| `cloud_sql_ip_type` | `str` | `PRIVATE` | Cloud SQL network path (`PUBLIC`, `PRIVATE`, or `PSC`; defaults to `PRIVATE`). |
| `connector_retry_count` | `int` | `3` | Maximum retry attempts on transient Cloud SQL connector errors (defaults to `3`; `0` disables retries). |
| `connector_retry_delay` | `float` | `0.5` | Initial delay in seconds before jittered exponential connector retries (defaults to `0.5`). |
| `connector_retry_max_delay` | `float` | `5.0` | Upper bound in seconds on the delay between connector retry attempts (defaults to `5.0`). |
<!-- GENERATED:END config-table:sqlspec.adapters.pymysql.config.PyMysqlDriverFeatures -->

::: sqlspec.adapters.pymysql.PyMysqlSslParams
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.pymysql.PyMysqlDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymysql.PyMysqlExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymysql.data_dictionary.PyMysqlDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.pymysql.litestar.PyMysqlLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pymysql.litestar.PyMysqlStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymysql.adk.PyMysqlADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pymysql.adk.PyMysqlADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymysql.adk.PyMysqlADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymysql.events.PyMysqlEventQueueStore
    options:
      heading_level: 4
      members: false
