# mssql-python Adapter

```python
from sqlspec.adapters.mssql_python import (
    MssqlPythonBulkCopyResult,
    MssqlPythonConfig,
    MssqlPythonConnectionParams,
    MssqlPythonConnectionPool,
    MssqlPythonDriver,
    MssqlPythonDriverFeatures,
    MssqlPythonExceptionHandler,
    MssqlPythonPoolParams,
    MssqlPythonSessionContextStrategy,
)
```

Microsoft SQL Server and Azure SQL adapter built on Microsoft's official `mssql-python` driver with native Bulk Copy (`BCP`) support. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md). See the [SQL Server Setup Guide](../../databases/mssql.md) for setup and bulk copy examples, and the [SQL Server Data Dictionary & SQL Catalog](../data-dictionary/dialects/mssql.md).

## Configuration & Parameters

::: sqlspec.adapters.mssql_python.MssqlPythonConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mssql_python.MssqlPythonConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mssql_python.MssqlPythonPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.mssql_python.config.MssqlPythonConnectionParams,sqlspec.adapters.mssql_python.config.MssqlPythonPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `connection_string` | `str` | - | Full ODBC/TDS semicolon-delimited connection string passed to `mssql_python.connect`. |
| `host` | `str` | - | Alias for the SQL Server endpoint. |
| `server` | `str` | - | SQL Server hostname, `host,port`, or `host\instance` target. |
| `address` | `str` | - | ODBC `Address` alias for `server`. |
| `addr` | `str` | - | ODBC `Addr` alias for `server`. |
| `port` | `int` | `1433` | SQL Server TCP port (defaults to `1433` when omitted). |
| `database` | `str` | - | Initial SQL Server or Azure SQL database name. |
| `db` | `str` | - | Alias normalized to `Database` in the connection string. |
| `uid` | `str` | - | SQL authentication login ID. |
| `user` | `str` | - | Alias normalized to `UID` in the connection string. |
| `username` | `str` | - | Alias normalized to `UID` in the connection string. |
| `pwd` | `str` | - | SQL authentication password. |
| `password` | `str` | - | Alias normalized to `PWD` in the connection string. |
| `authentication` | `str` | - | ODBC `Authentication` mode (such as `ActiveDirectoryDefault` or `SqlPassword`). |
| `trusted_connection` | `bool or str` | - | Use integrated Windows / Kerberos authentication (`yes`/`no`). |
| `trust_server_certificate` | `bool or str` | - | Bypass TLS server certificate chain validation (`yes`/`no`). |
| `trust` | `bool or str` | - | Short alias for `trust_server_certificate`. |
| `encrypt` | `bool or str` | - | TLS encryption policy (`yes`, `no`, `strict`, `mandatory`, or `optional`). |
| `hostname_in_certificate` | `str` | - | Expected DNS subject name validated in the server TLS certificate. |
| `hostnameincertificate` | `str` | - | ODBC keyword alias for `hostname_in_certificate`. |
| `server_certificate` | `str` | - | Filesystem path to an expected server certificate file for pinning. |
| `servercertificate` | `str` | - | ODBC keyword alias for `server_certificate`. |
| `server_spn` | `str` | - | Kerberos Service Principal Name for the SQL Server target. |
| `serverspn` | `str` | - | ODBC keyword alias for `server_spn`. |
| `multi_subnet_failover` | `bool or str` | - | Enable parallel IP connection attempts for Always On availability groups. |
| `multisubnetfailover` | `bool or str` | - | ODBC keyword alias for `multi_subnet_failover`. |
| `application_intent` | `str` | - | Availability group workload routing intent (`ReadWrite` or `ReadOnly`). |
| `applicationintent` | `str` | - | ODBC keyword alias for `application_intent`. |
| `connect_retry_count` | `int` | - | Number of automatic connection retry attempts on broken idle connections. |
| `connectretrycount` | `int` | - | ODBC keyword alias for `connect_retry_count`. |
| `connect_retry_interval` | `int` | - | Delay in seconds between automatic connection recovery attempts. |
| `connectretryinterval` | `int` | - | ODBC keyword alias for `connect_retry_interval`. |
| `keep_alive` | `int` | - | TCP keepalive idle interval in milliseconds. |
| `keepalive` | `int` | - | ODBC keyword alias for `keep_alive`. |
| `keep_alive_interval` | `int` | - | Interval in milliseconds between TCP keepalive probes. |
| `keepaliveinterval` | `int` | - | ODBC keyword alias for `keep_alive_interval`. |
| `ip_address_preference` | `str` | - | Address family preference during DNS resolution (`IPv4First`, `IPv6First`, or `UsePlatformDefault`). |
| `ipaddresspreference` | `str` | - | ODBC keyword alias for `ip_address_preference`. |
| `packet_size` | `int` | - | TDS network packet size in bytes. |
| `packetsize` | `int` | - | ODBC keyword alias for `packet_size`. |
| `connection_timeout` | `int` | - | Alias for `timeout` (login and connection-attempt timeout in seconds). |
| `login_timeout` | `int` | - | Alias for `timeout` (login and connection-attempt timeout in seconds). |
| `command_timeout` | `int` | - | Default SQL statement execution timeout in seconds assigned to `connection.timeout`. |
| `app` | `str` | - | Application name forwarded as ODBC `APP` (prefixed with `MSSQL-Python` and a pipe by the driver). |
| `application_name` | `str` | - | Alias normalized to ODBC `APP`. |
| `vector_type_support` | `Literal['off', 'v1', 'v2']` | - | SQL Server native vector protocol support level (`off`, `v1`, or `v2`). |
| `vectortypesupport` | `Literal['off', 'v1', 'v2']` | - | ODBC keyword alias for `vector_type_support`. |
| `retry_policy` | `Any` | - | Optional `mssql_python.retry.RetryPolicy` forwarded to `mssql_python.connect`. |
| `autocommit` | `bool` | - | Enable autocommit mode on new `mssql-python` connections. |
| `attrs_before` | `dict[int, int or str or bytes]` | - | Pre-connect SQL_ATTR_* ODBC connection attributes dictionary (such as access tokens). |
| `timeout` | `int` | - | Login and connection-attempt timeout in seconds passed to `mssql_python.connect(timeout=...)`. |
| `native_uuid` | `bool` | - | Return `UNIQUEIDENTIFIER` columns as `uuid.UUID` objects instead of strings. |
| `token_provider` | `TokenProvider` | - | Callable or Entra ID credential provider supplying OAuth access tokens. |
| `extra` | `dict[str, Any]` | - | Additional connection attributes forwarded to `mssql_python.connect`. Explicit options take precedence. |
| `pool_size` | `int` | - | Maximum number of connections retained in the process-wide `mssql-python` driver pool (`mssql_python.pooling(...)`). |
| `pool_idle_timeout` | `int` | - | Idle duration in seconds before pooled SQL Server connections are closed in the process-wide `mssql-python` pool. |
| `pool_enabled` | `bool` | - | Enable process-wide `mssql-python` driver-level connection pooling (`mssql_python.pooling(...)`). |
<!-- GENERATED:END config-table:sqlspec.adapters.mssql_python.config.MssqlPythonConnectionParams,sqlspec.adapters.mssql_python.config.MssqlPythonPoolParams -->

::: sqlspec.adapters.mssql_python.MssqlPythonDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.mssql_python.config.MssqlPythonDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `SyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"session_context"` shorthand, applied to every session and connection lease. |
| `enable_pooling` | `bool` | `True` | Enable process-wide `mssql-python` driver pooling via `mssql_python.pooling(...)` (defaults to `True`). Changes are ignored while pooling is already enabled. |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[[MssqlPythonConnection], None]` | - | Synchronous hook invoked with each raw `mssql-python` connection upon creation. |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole SQL Server backend). |
<!-- GENERATED:END config-table:sqlspec.adapters.mssql_python.config.MssqlPythonDriverFeatures -->

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rls"}` (`"session_context"`, `"default"`, and `True` select the same strategy). Enabling a tenant strategy automatically defaults `pool_enabled` to `False` when omitted from `connection_config` and rejects explicit `pool_enabled=True`. Because `mssql-python` sets driver pooling process-wide, any non-tenant administrative `MssqlPythonConfig` in the same process must still pass `connection_config={"pool_enabled": False, ...}` before opening its first connection; conflicting process-wide pooling modes fail construction.

Checkout captures and applies mutable owned keys, then verifies their values in one SQL batch. Checkin restores and verifies them in one batch. Keys use `@read_only=0`; values are bound. Strategies do not commit, roll back, or toggle autocommit. Both providers run the lease; cleanup failure physically closes the unpooled connection.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.mssql_python.MssqlPythonSessionContextStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.mssql_python.MssqlPythonDriver
    options:
      heading_level: 3
      members:
        - bulk_copy

::: sqlspec.adapters.mssql_python.MssqlPythonBulkCopyResult
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mssql_python.MssqlPythonExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mssql_python.MssqlPythonConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.mssql_python.data_dictionary.MssqlPythonSyncDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.mssql_python.litestar.MssqlPythonStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mssql_python.adk.MssqlPythonADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.mssql_python.adk.MssqlPythonADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mssql_python.adk.MssqlPythonADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.mssql_python.events.MssqlPythonEventQueueStore
    options:
      heading_level: 4
      members: false
