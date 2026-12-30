# pydrda Adapter

```python
from sqlspec.adapters.pydrda import (
    PydrdaAsyncConfig,
    PydrdaAsyncDriver,
    PydrdaAsyncExceptionHandler,
    PydrdaAsyncGlobalVariableStrategy,
    PydrdaAsyncPoolParams,
    PydrdaConnectionParams,
    PydrdaDriverFeatures,
    PydrdaPoolParams,
    PydrdaSyncConfig,
    PydrdaSyncDriver,
    PydrdaSyncExceptionHandler,
    PydrdaSyncGlobalVariableStrategy,
)
```

Synchronous and asynchronous IBM Db2 LUW adapters built on pure-Python DRDA transport over `pydrda` (`>= 0.6.4`), providing `linux/aarch64` support without `ibm_db` and native `asyncio` streams via `drda.aio`. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md) and [`AsyncDriverAdapterBase`](../driver/async.md). See the [IBM Db2 Setup Guide](../../databases/db2.md) for usage examples and the [IBM Db2 Data Dictionary & SQL Catalog](../data-dictionary/dialects/db2.md).

## Configuration & Parameters

::: sqlspec.adapters.pydrda.PydrdaSyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pydrda.PydrdaAsyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pydrda.PydrdaConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pydrda.PydrdaPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pydrda.PydrdaAsyncPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pydrda.config.PydrdaConnectionParams,sqlspec.adapters.pydrda.config.PydrdaPoolParams,sqlspec.adapters.pydrda.config.PydrdaAsyncPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `str` | - | Db2 server hostname or IP address. |
| `port` | `int` | `50000` | Db2 DRDA TCP listener port (defaults to `50000`). |
| `database` | `str` | - | Target Db2 database name. |
| `user` | `str` | - | Authentication username. |
| `password` | `str` | - | Authentication password. |
| `use_ssl` | `bool` | `False` | Enable TLS transport encryption (defaults to `False`). Note that `drda` does not call `load_default_certs()`. |
| `ssl_client_cert_path` | `str` | - | Server CA certificate file path passed to `ssl.SSLContext.load_verify_locations()` (not an mTLS client certificate). |
| `timeout` | `float` | - | Socket timeout in seconds. |
| `current_schema` | `str` | - | Default SQL schema applied via `SET CURRENT SCHEMA` after connection open. |
| `autocommit` | `bool` | `True` | Emulated autocommit baseline applied outside explicit transactions (defaults to `True`). |
| `dsn` | `str` | - | Base `db2://` or `pydrda://` URL overridden by explicit keyword parameters. |
| `pool_recycle_seconds` | `int` | `86400` | Maximum connection age in seconds before replacement (defaults to `86400`). |
| `health_check_interval` | `float` | `30.0` | Idle seconds elapsed before a pooled connection is pinged on reuse (defaults to `30.0`). |
| `max_size` | `int` | `10` | Maximum number of connections checked out or opening concurrently (defaults to `10`). |
| `acquire_timeout` | `float` | `30.0` | Maximum seconds to wait for a free connection before raising `ConnectionTimeoutError` (defaults to `30.0`). |
<!-- GENERATED:END config-table:sqlspec.adapters.pydrda.config.PydrdaConnectionParams,sqlspec.adapters.pydrda.config.PydrdaPoolParams,sqlspec.adapters.pydrda.config.PydrdaAsyncPoolParams -->

::: sqlspec.adapters.pydrda.PydrdaDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.pydrda.config.PydrdaDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_strategy` | `SyncTenantStrategy or AsyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"rcac"` shorthand, applied to every session and connection lease. |
| `json_serializer` | `Callable[[Any], str]` | `sqlspec.utils.serializers.to_json` | Serializer converting dict/list parameters to JSON text (defaults to `sqlspec.utils.serializers.to_json`). |
| `json_deserializer` | `Callable[[str], Any]` | `sqlspec.utils.serializers.from_json` | Deserializer parsing JSON text payloads (defaults to `sqlspec.utils.serializers.from_json`). |
| `on_connection_create` | `Callable[[Any], Any]` | - | Callback invoked with the raw `pydrda` sync or async connection after open. |
| `enable_events` | `bool` | - | Enable SQLSpec table-backed event channel support. |
| `events_backend` | `Literal['poll_queue']` | - | Event queue backend name (`'poll_queue'`). |
| `enable_lowercase_column_names` | `bool` | `True` | Normalize unquoted uppercase Db2 column names to lowercase (defaults to `True`). |
<!-- GENERATED:END config-table:sqlspec.adapters.pydrda.config.PydrdaDriverFeatures -->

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

Session global variable values are not affected by `COMMIT` or `ROLLBACK`. Checkout reads the previous values, assigns the payload with one `SET`, and reads the values back; checkin assigns the captured values and verifies them again. A failed verification disposes of the connection instead of returning it for reuse. Standalone `create_connection()` is rejected in tenant mode. Tenant leases keep the native commit behavior: sessions roll back unfinished work before release, as they do without a tenant strategy.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.pydrda.PydrdaSyncGlobalVariableStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.pydrda.PydrdaAsyncGlobalVariableStrategy
    options:
      heading_level: 3
      inherited_members: [__init__]
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.pydrda.PydrdaSyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pydrda.PydrdaAsyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.pydrda.PydrdaSyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.PydrdaAsyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.data_dictionary.PydrdaSyncDataDictionary
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.data_dictionary.PydrdaAsyncDataDictionary
    options:
      heading_level: 4
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.pydrda.litestar.PydrdaSyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.litestar.PydrdaAsyncStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.adk.PydrdaSyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.adk.PydrdaAsyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.adk.PydrdaSyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.adk.PydrdaAsyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.events.PydrdaSyncEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.pydrda.events.PydrdaAsyncEventQueueStore
    options:
      heading_level: 4
      members: false
