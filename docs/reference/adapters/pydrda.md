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
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pydrda.PydrdaPoolParams
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pydrda.PydrdaAsyncPoolParams
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.pydrda.PydrdaDriverFeatures
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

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
