# db2 Adapter

```python
from sqlspec.adapters.db2 import (
    Db2AsyncConfig,
    Db2AsyncDriver,
    Db2AsyncExceptionHandler,
    Db2AsyncGlobalVariableStrategy,
    Db2AsyncPoolParams,
    Db2ConnectionParams,
    Db2DriverFeatures,
    Db2PoolParams,
    Db2SyncConfig,
    Db2SyncDriver,
    Db2SyncExceptionHandler,
    Db2SyncGlobalVariableStrategy,
)
```

Synchronous and asynchronous IBM Db2 LUW adapters built on `ibm_db`. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md) and [`AsyncDriverAdapterBase`](../driver/async.md). See the [IBM Db2 Setup Guide](../../databases/db2.md) for usage examples and the [IBM Db2 Data Dictionary & SQL Catalog](../data-dictionary/dialects/db2.md).

## Configuration & Parameters

::: sqlspec.adapters.db2.Db2SyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.db2.Db2AsyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.db2.Db2ConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.db2.Db2PoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.db2.Db2AsyncPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.db2.config.Db2ConnectionParams,sqlspec.adapters.db2.config.Db2PoolParams,sqlspec.adapters.db2.config.Db2AsyncPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `conn_options` | `dict[int, Any]` | - | Native CLI connection attributes copied for each connection. |
| `read_only` | `bool` | - | Open connections using native CLI read-only access mode. |
| `database` | `str` | - | Database name or cataloged alias mapped to the `DATABASE` CLI keyword. |
| `hostname` | `str` | - | Db2 server hostname mapped to `HOSTNAME` (omit for cataloged local aliases). |
| `port` | `int` | `50000` | Db2 TCP listener port mapped to `PORT` (defaults to `50000` when `hostname` is set). |
| `protocol` | `str` | `'TCPIP'` | Communications protocol mapped to `PROTOCOL` (defaults to `'TCPIP'` when `hostname` is set). |
| `user` | `str` | - | Authentication username mapped to the `UID` CLI keyword. |
| `password` | `str` | - | Authentication password mapped to the `PWD` CLI keyword. |
| `current_schema` | `str` | - | Default SQL schema mapped to the `CURRENTSCHEMA` CLI keyword. |
| `security` | `str` | - | Transport security mode mapped to `SECURITY` (for example `'SSL'`). |
| `ssl_server_certificate` | `str` | - | Server certificate file path mapped to the `SSLSERVERCERTIFICATE` CLI keyword. |
| `authentication` | `str` | - | Db2 authentication mechanism mapped to the `AUTHENTICATION` CLI keyword. |
| `connect_timeout` | `int` | - | Connection establishment timeout in seconds mapped to `CONNECTTIMEOUT`. |
| `autocommit` | `bool` | - | Initial connection autocommit state applied via `ibm_db_dbi` outside the DSN. |
| `dsn` | `str` | - | Base `KEY=VALUE;...` string or `db2://` URL overridden by explicit keyword parameters. |
| `extra` | `dict[str, str or int or bool]` | - | Additional CLI keywords appended verbatim to the compiled DSN string. Keywords with a dedicated parameter are rejected. |
| `pool_recycle_seconds` | `int` | `86400` | Maximum connection age in seconds before replacement (defaults to `86400`). |
| `health_check_interval` | `float` | `30.0` | Idle seconds elapsed before a pooled connection is pinged on reuse (defaults to `30.0`). |
| `max_size` | `int` | `10` | Maximum number of connections checked out or opening concurrently (defaults to `10`). |
| `acquire_timeout` | `float` | `30.0` | Maximum seconds to wait for a free connection before raising `ConnectionTimeoutError` (defaults to `30.0`). |
<!-- GENERATED:END config-table:sqlspec.adapters.db2.config.Db2ConnectionParams,sqlspec.adapters.db2.config.Db2PoolParams,sqlspec.adapters.db2.config.Db2AsyncPoolParams -->

::: sqlspec.adapters.db2.Db2DriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.db2.config.Db2DriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `SyncTenantStrategy or AsyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"rcac"` shorthand, applied to every session and connection lease. |
| `json_serializer` | `Callable[[Any], str]` | `sqlspec.utils.serializers.to_json` | Serializer converting dict/list parameters to JSON text (defaults to `sqlspec.utils.serializers.to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `sqlspec.utils.serializers.from_json` | Deserializer parsing JSON text payloads (defaults to `sqlspec.utils.serializers.from_json`). |
| `on_connection_create` | `Callable[[Any], Any]` | - | Callback invoked with the raw `ibm_db_dbi` sync or async connection after open. |
| `enable_events` | `bool` | - | Enable SQLSpec table-backed event channel support. |
| `events_backend` | `Literal['poll_queue']` | - | Event queue backend name (`'poll_queue'`). |
| `enable_lowercase_column_names` | `bool` | `True` | Normalize unquoted uppercase Db2 column names to lowercase (defaults to `True`). |
<!-- GENERATED:END config-table:sqlspec.adapters.db2.config.Db2DriverFeatures -->

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rcac"}`; `"global_variable"`, `"default"`, and `True` select the same mode-specific strategy. The strategy writes the tenant identity into a session global variable that row and column access control (RCAC) permissions and masks read. The default variable is `APP.CURRENT_TENANT_ID`; pass `tenant_variable=` and `variable_keys=` to an explicit strategy to use other schema-qualified variables. Names are validated as ordinary identifiers and folded to upper case; values are always bound.

A DBA provisions the variable and the policy, and grants the application `READ` and `WRITE` on the variable:

```sql
CREATE VARIABLE APP.CURRENT_TENANT_ID VARCHAR(256) DEFAULT NULL;
CREATE PERMISSION APP.PROJECTS_TENANT ON APP.PROJECTS
    FOR ROWS WHERE TENANT_ID = APP.CURRENT_TENANT_ID
    ENFORCED FOR ALL ACCESS ENABLE;
ALTER TABLE APP.PROJECTS ACTIVATE ROW ACCESS CONTROL;
```

Session global variable values are not affected by `COMMIT` or `ROLLBACK`. Checkout reads the previous values, assigns the payload with one `SET`, and reads the values back; checkin assigns the captured values and verifies them again. A failed verification disposes of the connection: the synchronous adapter uses one standalone connection per lease and closes it, and the asynchronous pool discards the connection instead of returning it. Standalone `create_connection()` is rejected in tenant mode. Tenant leases keep the native commit behavior: sessions roll back unfinished work before release, as they do without a tenant strategy.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.db2.Db2SyncGlobalVariableStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.db2.Db2AsyncGlobalVariableStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.db2.Db2SyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.db2.Db2AsyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.db2.Db2SyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.Db2AsyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.data_dictionary.Db2SyncDataDictionary
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.data_dictionary.Db2AsyncDataDictionary
    options:
      heading_level: 4
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.db2.litestar.Db2SyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.litestar.Db2AsyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.adk.Db2SyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.adk.Db2AsyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.adk.Db2SyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.adk.Db2AsyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.events.Db2SyncEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.db2.events.Db2AsyncEventQueueStore
    options:
      heading_level: 4
      members: false
