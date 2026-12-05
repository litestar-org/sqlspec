# databricks Adapter

```python
from sqlspec.adapters.databricks import (
    DatabricksCatalogSchemaStrategy,
    DatabricksConfig,
    DatabricksConnectionParams,
    DatabricksConnectionPool,
    DatabricksDriver,
    DatabricksDriverFeatures,
    DatabricksExceptionHandler,
    DatabricksPoolParams,
    DatabricksSyncDataDictionary,
    DatabricksSyncMigrationTracker,
)
```

Synchronous Databricks SQL Warehouse adapter built on `databricks-sql-connector>=4.0.0`, with bounded pooling, Cloud Fetch Arrow streaming, and Unity Catalog Volumes Parquet staging.
Scripts use SQLSpec's Databricks splitter and a managed cursor per statement. Standard Delta tables run with `ignore_transactions=True` by default; Unity Catalog catalog-managed tables on Databricks Runtime `>=18.0` can opt into interactive `BEGIN TRANSACTION` blocks by setting `ignore_transactions=False`.
Inherited query and transaction methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md).
See the [Databricks setup guide](../../databases/databricks.md) and [Databricks catalog reference](../data-dictionary/dialects/databricks.md).

## Configuration and Parameters

::: sqlspec.adapters.databricks.DatabricksConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.databricks.DatabricksConnectionParams
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.databricks.DatabricksPoolParams
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.databricks.DatabricksDriverFeatures
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true

## Driver, Pool, and Data Dictionary

::: sqlspec.adapters.databricks.DatabricksDriver
    options:
      heading_level: 3
      members:
        - execute_async_query
        - fetch_async_query_result
        - cancel_query

::: sqlspec.adapters.databricks.DatabricksExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.databricks.DatabricksConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.databricks.DatabricksSyncDataDictionary
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.databricks.DatabricksSyncMigrationTracker
    options:
      heading_level: 4
      members: false

## Tenant Strategies

Set `driver_features={"tenant_strategy": "catalog_schema"}`; `"default"` and `True` select the same strategy. The strategy isolates each leased session to a tenant's Unity Catalog catalog and schema using `DatabricksCatalogSchemaStrategy`. Pass an explicit `DatabricksCatalogSchemaStrategy(...)` instance to configure `mode` (`"schema"`, `"catalog"`, or `"catalog_schema"`), a fixed `catalog`, payload `catalog_variable` / `schema_variable` keys, or identifier prefixes (`catalog_prefix`, `schema_prefix`). All target catalog and schema names are validated as ordinary identifiers (`[A-Za-z_][A-Za-z0-9_]*`, up to 255 characters) and folded to lowercase.

On checkout, the strategy captures the baseline scope with `SELECT current_catalog(), current_schema()`, issues backtick-quoted `USE CATALOG` and `USE SCHEMA` statements, and queries `SELECT current_catalog(), current_schema()` again to verify the active scope before yielding the session. On checkin, `DatabricksTenantLease` restores and verifies the captured baseline catalog and schema before returning the connection to `DatabricksConnectionPool`; any checkout, transaction cleanup, restore, or verification failure discards the connection. When `ignore_transactions=False`, unfinished transactions are rolled back before checkin. Standalone `create_connection()` is rejected in tenant mode; use `provide_session()` or `provide_connection()`.

Missing tenant identity or invalid target resolution raises `TenantContextError` before or during checkout. Failed restore or cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.databricks.DatabricksCatalogSchemaStrategy
    options:
      heading_level: 3
      members: [__init__, checkout, checkin]

## Extension Stores

::: sqlspec.adapters.databricks.litestar.DatabricksStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.databricks.events.DatabricksEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.databricks.adk.DatabricksADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.databricks.adk.DatabricksADKMemoryStore
    options:
      heading_level: 4
      members: false
