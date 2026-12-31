# pymssql Adapter

```python
from sqlspec.adapters.pymssql import (
    PymssqlConfig,
    PymssqlConnectionParams,
    PymssqlConnectionPool,
    PymssqlDriver,
    PymssqlDriverFeatures,
    PymssqlExceptionHandler,
    PymssqlPoolParams,
    PymssqlSessionContextStrategy,
)
```

Synchronous Microsoft SQL Server adapter built on `pymssql` (FreeTDS). Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md). See the [SQL Server Setup Guide](../../databases/mssql.md) for usage examples and the [SQL Server Data Dictionary & SQL Catalog](../data-dictionary/dialects/mssql.md).

## Configuration & Parameters

::: sqlspec.adapters.pymssql.PymssqlConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymssql.PymssqlConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pymssql.PymssqlPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pymssql.config.PymssqlConnectionParams,sqlspec.adapters.pymssql.config.PymssqlPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `server` | `str` | - | SQL Server hostname, `host:port`, or `host\instance` target. SQLSpec gives `server` precedence over `host` (unlike `pymssql.connect`, where non-empty `host` overrides `server`). |
| `host` | `str` | - | Alias for `server`. SQLSpec gives canonical `server` precedence when both are supplied. |
| `user` | `str` | - | SQL Server or Windows domain login (`DOMAIN\user`). |
| `password` | `str` | - | Password for `user`. |
| `db` | `str` | - | Alias for the target database. |
| `username` | `str` | - | Alias for the authentication user. |
| `database` | `str` | - | Initial SQL Server database selected on connect. |
| `port` | `int or str` | `1433` | SQL Server TCP port (defaults to `1433` when `server` omits a port, instance, or IPv6 literal). |
| `timeout` | `PymssqlTimeout` | - | Per-connection query timeout as a non-negative integer in seconds (`0` means wait indefinitely). |
| `login_timeout` | `PymssqlTimeout` | `60` | Connection and authentication timeout as a non-negative integer in seconds (defaults to `60`). Process-wide in FreeTDS via `dbsetlogintime()`. |
| `charset` | `str` | `'UTF-8'` | Character encoding communicated over FreeTDS (defaults to `'UTF-8'`). |
| `as_dict` | `bool` | - | Return rows from raw `pymssql` cursors as dictionaries instead of tuples. |
| `appname` | `str` | - | Application name visible in `sys.dm_exec_sessions`. |
| `conn_properties` | `str or Iterable[str]` | - | Session initialization SQL statement string or iterable of SQL statements run immediately upon connect. |
| `autocommit` | `bool` | - | Enable autocommit mode on new `pymssql` connections. |
| `tds_version` | `str` | - | Explicit FreeTDS protocol version (such as `'7.4'`). |
| `encryption` | `Literal['default', 'off', 'request', 'require']` | - | FreeTDS TLS transport encryption requirement (`default`, `off`, `request`, or `require`). |
| `use_datetime2` | `bool` | - | Bind Python `datetime` values using `DATETIME2` precision instead of legacy `DATETIME`. |
| `arraysize` | `int` | - | Default row batch count returned by `cursor.fetchmany()`. |
| `read_only` | `bool` | - | Set Always On `ApplicationIntent=ReadOnly` during login. |
| `pool_recycle_seconds` | `int` | - | Maximum connection age in seconds before `PymssqlConnectionPool` recycles connections. |
| `health_check_interval` | `float` | - | Minimum interval in seconds between connection health checks in `PymssqlConnectionPool`. |
| `extra` | `dict[str, Any]` | - | Additional keyword arguments forwarded to `pymssql.connect`. Explicit options take precedence. |
<!-- GENERATED:END config-table:sqlspec.adapters.pymssql.config.PymssqlConnectionParams,sqlspec.adapters.pymssql.config.PymssqlPoolParams -->

::: sqlspec.adapters.pymssql.PymssqlDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pymssql.config.PymssqlDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `SyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"session_context"` shorthand, applied to every session and connection lease. |
| `json_serializer` | `Callable[[Any], str]` | `to_json` | Custom JSON serializer applied to bound JSON parameters (defaults to `to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `from_json` | Custom JSON deserializer applied to JSON result columns (defaults to `from_json`). |
| `on_connection_create` | `Callable[[PymssqlConnection], None]` | - | Synchronous hook invoked with each raw `pymssql.Connection` upon creation. |
| `enable_events` | `bool` | - | Enable durable table-backed SQLSpec event queue support. |
| `events_backend` | `Literal['poll_queue']` | - | Event channel backend (`poll_queue` is the sole SQL Server backend). |
| `enable_pooling` | `bool` | `True` | Enable SQLSpec's thread-local connection pool (defaults to `True`); `pymssql` has no driver-level pool. |
| `enable_uuid_conversion` | `bool` | - | Enable automatic UUID string-to-object conversions. |
<!-- GENERATED:END config-table:sqlspec.adapters.pymssql.config.PymssqlDriverFeatures -->

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rls"}`; `"session_context"`, `"default"`, and `True` select the same strategy. Both providers use one standalone connection per lease rather than the normal thread-local connection. Cleanup or setup failure physically closes that connection. Standalone `create_connection()` is rejected in tenant mode.

Each boundary uses one bound SQL batch: capture/apply/verify at checkout, restore/verify at checkin. Owned keys remain mutable (`@read_only=0`). The strategy neither commits nor rolls back nor changes autocommit. The lease rolls back unfinished work before cleanup and closes its standalone connection after release.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.pymssql.PymssqlSessionContextStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.pymssql.PymssqlDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymssql.PymssqlExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymssql.PymssqlConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pymssql.data_dictionary.PymssqlSyncDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.pymssql.litestar.PymssqlStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymssql.adk.PymssqlADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pymssql.adk.PymssqlADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymssql.adk.PymssqlADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pymssql.events.PymssqlEventQueueStore
    options:
      heading_level: 4
      members: false
