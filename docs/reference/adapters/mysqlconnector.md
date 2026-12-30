# mysqlconnector Adapter

```python
from sqlspec.adapters.mysqlconnector import (
    MysqlConnectorAsyncConfig,
    MysqlConnectorAsyncConnectionParams,
    MysqlConnectorAsyncDriver,
    MysqlConnectorAsyncExceptionHandler,
    MysqlConnectorCursorParams,
    MysqlConnectorDriverFeatures,
    MysqlConnectorFailoverTarget,
    MysqlConnectorPoolParams,
    MysqlConnectorSyncConfig,
    MysqlConnectorSyncConnectionParams,
    MysqlConnectorSyncDriver,
    MysqlConnectorSyncExceptionHandler,
)
```

Synchronous and asynchronous MySQL and MariaDB adapters built on `mysql-connector-python`. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md) and [`AsyncDriverAdapterBase`](../driver/async.md). See the [MySQL & MariaDB Setup Guide](../../databases/mysql.md) for usage examples and the [MySQL](../data-dictionary/dialects/mysql.md) and [MariaDB](../data-dictionary/dialects/mariadb.md) Data Dictionary SQL Catalogs.

## Configuration & Parameters

::: sqlspec.adapters.mysqlconnector.MysqlConnectorSyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mysqlconnector.MysqlConnectorAsyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mysqlconnector.MysqlConnectorSyncConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mysqlconnector.MysqlConnectorAsyncConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorAsyncConnectionParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `str` | `'localhost'` | MySQL server hostname or IP address (defaults to `'localhost'`). |
| `user` | `str` | - | Database account username. |
| `username` | `str` | - | Alias normalized to `user` when `user` is omitted. |
| `password` | `str` | - | Primary password for `user`. |
| `passwd` | `str` | - | Legacy Connector/Python alias for `password`. |
| `password1` | `str` | - | First authentication factor password for multi-factor MySQL accounts. |
| `password2` | `str` | - | Second authentication factor password or token for MFA accounts. |
| `password3` | `str` | - | Third authentication factor password or token for MFA accounts. |
| `database` | `str` | - | Default schema/database selected upon connecting. |
| `db` | `str` | - | Alias normalized to `database` when `database` is omitted. |
| `port` | `int` | `3306` | MySQL server TCP port (defaults to `3306`). |
| `unix_socket` | `str` | - | Filesystem path to a local MySQL Unix domain socket. |
| `conn_attrs` | `dict[str, str]` | - | Custom key/value attributes exposed in `performance_schema.session_connect_attrs`. |
| `init_command` | `str` | - | SQL statement executed immediately after establishing a connection. |
| `auth_plugin` | `str` | - | Default client authentication plugin name (such as `caching_sha2_password`). |
| `webauthn_callback` | `Callable[[], None] or str` | - | Callback invoked during FIDO/WebAuthn challenge-response authentication. |
| `openid_token_file` | `str` | - | Path to a file containing an OpenID Connect identity token. |
| `use_unicode` | `bool` | `True` | Decode character columns into Python `str` values (defaults to `True`). |
| `charset` | `str` | `'utf8mb4'` | Connection character set (defaults to `'utf8mb4'`). |
| `collation` | `str` | - | Connection collation paired with `charset`. |
| `autocommit` | `bool` | - | Enable MySQL autocommit mode outside explicit transactions. |
| `time_zone` | `str` | - | Session `time_zone` offset or named zone set on connect. |
| `sql_mode` | `str` | - | Session `sql_mode` flags applied at connection startup. |
| `get_warnings` | `bool` | - | Automatically fetch MySQL warnings after each statement. |
| `raise_on_warnings` | `bool` | - | Raise a Python exception whenever the server reports a SQL warning. |
| `connection_timeout` | `int or float` | - | Connection establishment timeout in seconds. |
| `connect_timeout` | `int or float` | - | Alias for `connection_timeout` in seconds. |
| `read_timeout` | `int or float` | - | Socket read timeout in seconds for server responses. |
| `write_timeout` | `int or float` | - | Socket write timeout in seconds for outgoing packets. |
| `client_flags` | `MysqlConnectorClientFlags` | - | MySQL `ClientFlag` bitmask or sequence of capability flags. |
| `buffered` | `bool` | - | Default `buffered` cursor setting across statements on the connection. |
| `raw` | `bool` | - | Default `raw` cursor setting returning unconverted wire bytes. |
| `consume_results` | `bool` | - | Automatically drain unread cursor result sets before closing or reusing cursors. |
| `tls_versions` | `MysqlConnectorStringSequence` | - | Permitted TLS protocol versions (such as `['TLSv1.2', 'TLSv1.3']`). |
| `tls_ciphersuites` | `MysqlConnectorStringSequence` | - | Allowed TLS cipher suite names. |
| `ssl_ca` | `str` | - | Path to the PEM CA bundle file used for server certificate verification. |
| `ssl_cert` | `str` | - | Path to the client TLS certificate file. |
| `ssl_key` | `str` | - | Path to the client TLS private key file. |
| `ssl_cipher` | `str` | - | Deprecated TLS cipher specification string. |
| `ssl_disabled` | `bool` | - | Disable TLS encryption completely when `True`. |
| `ssl_verify_cert` | `bool` | - | Validate the server TLS certificate chain against `ssl_ca`. |
| `ssl_verify_identity` | `bool` | - | Verify that the server TLS certificate subject/SAN matches `host`. |
| `force_ipv6` | `bool` | - | Prefer IPv6 addresses when a hostname resolves to both IPv4 and IPv6. |
| `dns_srv` | `bool` | - | Resolve `host` as a DNS SRV record for multi-endpoint discovery. |
| `kerberos_auth_mode` | `Literal['SSPI', 'GSSAPI']` | - | Kerberos client library mode on Windows (`SSPI` or `GSSAPI`). |
| `krb_service_principal` | `str` | - | Kerberos service principal name for `authentication_kerberos_client`. |
| `oci_config_file` | `str` | - | Path to an Oracle Cloud Infrastructure SDK configuration file for IAM auth. |
| `oci_config_profile` | `str` | - | Profile section within `oci_config_file`. |
| `compress` | `bool` | - | Enable zlib packet compression on the MySQL wire protocol. |
| `converter_class` | `type[Any]` | - | Custom `MySQLConverterBase` subclass converting Python and MySQL values. |
| `converter_str_fallback` | `bool` | - | Serialize unsupported Python types via `str(value)` inside the converter. |
| `failover` | `list[MysqlConnectorFailoverTarget] or tuple[MysqlConnectorFailoverTarget, ...]` | - | Ordered sequence of `MysqlConnectorFailoverTarget` server definitions. |
| `option_files` | `MysqlConnectorPathSequence` | - | MySQL `my.cnf` / `my.ini` option file path or paths to load. |
| `option_groups` | `MysqlConnectorStringSequence` | - | Option group names read from `option_files`. |
| `allow_local_infile` | `bool` | - | Permit `LOAD DATA LOCAL INFILE` client file uploads. |
| `local_infile` | `bool` | - | Alias enabling `LOAD DATA LOCAL INFILE` transfers. |
| `allow_local_infile_in_path` | `str` | - | Restrict `LOAD DATA LOCAL INFILE` uploads to files beneath this directory. |
| `use_pure` | `bool` | - | Force the pure-Python Connector/Python implementation instead of the C extension. |
| `dsn` | `str` | - | MySQL connection URI parsed by SQLSpec into Connector/Python keyword arguments. |
| `url` | `str` | - | Connection URL alias parsed identically to `dsn`. |
| `connection_string` | `str` | - | Connection string alias parsed identically to `dsn`. |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `mysql.connector.connect`. Explicit options take precedence. |
| `pool_name` | `str` | - | Identifier assigned to the async connection pool. |
| `pool_size` | `int` | - | Maximum number of connections managed by the async pool. |
| `pool_reset_session` | `bool` | - | Reset session state when releasing a connection back to the async pool. |
<!-- GENERATED:END config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorAsyncConnectionParams -->

::: sqlspec.adapters.mysqlconnector.MysqlConnectorPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorSyncConnectionParams,sqlspec.adapters.mysqlconnector.config.MysqlConnectorPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `str` | `'localhost'` | MySQL server hostname or IP address (defaults to `'localhost'`). |
| `user` | `str` | - | Database account username. |
| `username` | `str` | - | Alias normalized to `user` when `user` is omitted. |
| `password` | `str` | - | Primary password for `user`. |
| `passwd` | `str` | - | Legacy Connector/Python alias for `password`. |
| `password1` | `str` | - | First authentication factor password for multi-factor MySQL accounts. |
| `password2` | `str` | - | Second authentication factor password or token for MFA accounts. |
| `password3` | `str` | - | Third authentication factor password or token for MFA accounts. |
| `database` | `str` | - | Default schema/database selected upon connecting. |
| `db` | `str` | - | Alias normalized to `database` when `database` is omitted. |
| `port` | `int` | `3306` | MySQL server TCP port (defaults to `3306`). |
| `unix_socket` | `str` | - | Filesystem path to a local MySQL Unix domain socket. |
| `conn_attrs` | `dict[str, str]` | - | Custom key/value attributes exposed in `performance_schema.session_connect_attrs`. |
| `init_command` | `str` | - | SQL statement executed immediately after establishing a connection. |
| `auth_plugin` | `str` | - | Default client authentication plugin name (such as `caching_sha2_password`). |
| `webauthn_callback` | `Callable[[], None] or str` | - | Callback invoked during FIDO/WebAuthn challenge-response authentication. |
| `openid_token_file` | `str` | - | Path to a file containing an OpenID Connect identity token. |
| `use_unicode` | `bool` | `True` | Decode character columns into Python `str` values (defaults to `True`). |
| `charset` | `str` | `'utf8mb4'` | Connection character set (defaults to `'utf8mb4'`). |
| `collation` | `str` | - | Connection collation paired with `charset`. |
| `autocommit` | `bool` | - | Enable MySQL autocommit mode outside explicit transactions. |
| `time_zone` | `str` | - | Session `time_zone` offset or named zone set on connect. |
| `sql_mode` | `str` | - | Session `sql_mode` flags applied at connection startup. |
| `get_warnings` | `bool` | - | Automatically fetch MySQL warnings after each statement. |
| `raise_on_warnings` | `bool` | - | Raise a Python exception whenever the server reports a SQL warning. |
| `connection_timeout` | `int or float` | - | Connection establishment timeout in seconds. |
| `connect_timeout` | `int or float` | - | Alias for `connection_timeout` in seconds. |
| `read_timeout` | `int or float` | - | Socket read timeout in seconds for server responses. |
| `write_timeout` | `int or float` | - | Socket write timeout in seconds for outgoing packets. |
| `client_flags` | `MysqlConnectorClientFlags` | - | MySQL `ClientFlag` bitmask or sequence of capability flags. |
| `buffered` | `bool` | - | Default `buffered` cursor setting across statements on the connection. |
| `raw` | `bool` | - | Default `raw` cursor setting returning unconverted wire bytes. |
| `consume_results` | `bool` | - | Automatically drain unread cursor result sets before closing or reusing cursors. |
| `tls_versions` | `MysqlConnectorStringSequence` | - | Permitted TLS protocol versions (such as `['TLSv1.2', 'TLSv1.3']`). |
| `tls_ciphersuites` | `MysqlConnectorStringSequence` | - | Allowed TLS cipher suite names. |
| `ssl_ca` | `str` | - | Path to the PEM CA bundle file used for server certificate verification. |
| `ssl_cert` | `str` | - | Path to the client TLS certificate file. |
| `ssl_key` | `str` | - | Path to the client TLS private key file. |
| `ssl_cipher` | `str` | - | Deprecated TLS cipher specification string. |
| `ssl_disabled` | `bool` | - | Disable TLS encryption completely when `True`. |
| `ssl_verify_cert` | `bool` | - | Validate the server TLS certificate chain against `ssl_ca`. |
| `ssl_verify_identity` | `bool` | - | Verify that the server TLS certificate subject/SAN matches `host`. |
| `force_ipv6` | `bool` | - | Prefer IPv6 addresses when a hostname resolves to both IPv4 and IPv6. |
| `dns_srv` | `bool` | - | Resolve `host` as a DNS SRV record for multi-endpoint discovery. |
| `kerberos_auth_mode` | `Literal['SSPI', 'GSSAPI']` | - | Kerberos client library mode on Windows (`SSPI` or `GSSAPI`). |
| `krb_service_principal` | `str` | - | Kerberos service principal name for `authentication_kerberos_client`. |
| `oci_config_file` | `str` | - | Path to an Oracle Cloud Infrastructure SDK configuration file for IAM auth. |
| `oci_config_profile` | `str` | - | Profile section within `oci_config_file`. |
| `compress` | `bool` | - | Enable zlib packet compression on the MySQL wire protocol. |
| `converter_class` | `type[Any]` | - | Custom `MySQLConverterBase` subclass converting Python and MySQL values. |
| `converter_str_fallback` | `bool` | - | Serialize unsupported Python types via `str(value)` inside the converter. |
| `failover` | `list[MysqlConnectorFailoverTarget] or tuple[MysqlConnectorFailoverTarget, ...]` | - | Ordered sequence of `MysqlConnectorFailoverTarget` server definitions. |
| `option_files` | `MysqlConnectorPathSequence` | - | MySQL `my.cnf` / `my.ini` option file path or paths to load. |
| `option_groups` | `MysqlConnectorStringSequence` | - | Option group names read from `option_files`. |
| `allow_local_infile` | `bool` | - | Permit `LOAD DATA LOCAL INFILE` client file uploads. |
| `local_infile` | `bool` | - | Alias enabling `LOAD DATA LOCAL INFILE` transfers. |
| `allow_local_infile_in_path` | `str` | - | Restrict `LOAD DATA LOCAL INFILE` uploads to files beneath this directory. |
| `use_pure` | `bool` | - | Force the pure-Python Connector/Python implementation instead of the C extension. |
| `dsn` | `str` | - | MySQL connection URI parsed by SQLSpec into Connector/Python keyword arguments. |
| `url` | `str` | - | Connection URL alias parsed identically to `dsn`. |
| `connection_string` | `str` | - | Connection string alias parsed identically to `dsn`. |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `mysql.connector.connect`. Explicit options take precedence. |
| `pool_name` | `str` | - | Identifier assigned to the native `MySQLConnectionPool`. |
| `pool_size` | `int` | - | Number of connections maintained by `MySQLConnectionPool` (max `32` by default). |
| `pool_reset_session` | `bool` | - | Reset session variables when returning a connection to `MySQLConnectionPool`. |
<!-- GENERATED:END config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorSyncConnectionParams,sqlspec.adapters.mysqlconnector.config.MysqlConnectorPoolParams -->

::: sqlspec.adapters.mysqlconnector.MysqlConnectorDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[..., Any]` | - | Sync or async callback invoked when a physical or session-reset connection is acquired. |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole MySQL backend). |
| `cursor_options` | `MysqlConnectorCursorParams` | - | Default `MysqlConnectorCursorParams` forwarded to `connection.cursor()`. |
| `enable_local_infile_bulk_load` | `bool` | - | Route `load_from_arrow` through `LOAD DATA LOCAL INFILE` when local infile is enabled. |
<!-- GENERATED:END config-table:sqlspec.adapters.mysqlconnector.config.MysqlConnectorDriverFeatures -->

::: sqlspec.adapters.mysqlconnector.MysqlConnectorCursorParams
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mysqlconnector.MysqlConnectorFailoverTarget
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.mysqlconnector.MysqlConnectorSyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mysqlconnector.MysqlConnectorAsyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mysqlconnector.MysqlConnectorSyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.MysqlConnectorAsyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.data_dictionary.MysqlConnectorSyncDataDictionary
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.data_dictionary.MysqlConnectorAsyncDataDictionary
    options:
      heading_level: 4
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.mysqlconnector.litestar.MysqlConnectorLitestarConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mysqlconnector.litestar.MysqlConnectorSyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.litestar.MysqlConnectorAsyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.adk.MysqlConnectorADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mysqlconnector.adk.MysqlConnectorSyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.adk.MysqlConnectorAsyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.adk.MysqlConnectorSyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.adk.MysqlConnectorAsyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.events.MysqlConnectorSyncEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mysqlconnector.events.MysqlConnectorAsyncEventQueueStore
    options:
      heading_level: 4
      members: false
