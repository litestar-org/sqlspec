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
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.databricks.DatabricksPoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.databricks.config.DatabricksConnectionParams,sqlspec.adapters.databricks.config.DatabricksPoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `server_hostname` | `str` | - | Databricks workspace host name, such as `adb-12345.12.azuredatabricks.net`. |
| `http_path` | `str` | - | SQL Warehouse HTTP path, such as `/sql/1.0/warehouses/<id>`. |
| `access_token` | `str` | - | Personal access token or bearer token for Databricks authentication. |
| `auth_type` | `Literal['databricks-oauth', 'oauth-m2m', 'pat', 'azure-oauth', 'azure-sp-m2m']` | - | Authentication mode shorthand: `databricks-oauth`, `oauth-m2m`, `pat`, `azure-oauth`, or `azure-sp-m2m`. |
| `client_id` | `str` | - | Service principal OAuth client identifier for `oauth-m2m` authentication. |
| `client_secret` | `str` | - | Service principal OAuth client secret for `oauth-m2m` authentication. |
| `credentials_provider` | `Callable[[], Any]` | - | Zero-argument callback compatible with `databricks-sdk` `Config.authenticate`. |
| `catalog` | `str` | - | Initial Unity Catalog name selected for the session. |
| `schema` | `str` | - | Initial schema name selected for the session. |
| `http_headers` | `Sequence[tuple[str, str]]` | - | Additional HTTP headers sent with SQL Warehouse Thrift requests. |
| `session_configuration` | `Mapping[str, Any]` | - | Spark SQL session configuration parameters applied when opening the session. |
| `query_tags` | `Mapping[str, str or None]` | - | Key-value query tags forwarded to Databricks query history (`None` represents a valueless flag tag). |
| `ignore_transactions` | `bool` | `True` | Ignore DB-API transaction calls on standard Delta tables; defaults to `True`. |
| `_use_arrow_native_complex_types` | `bool` | `True` | Decode Arrow complex types natively in Cloud Fetch results; defaults to `True`. |
| `staging_allowed_local_path` | `str or Path or Sequence[str or Path]` | - | Allowed local filesystem path or paths for Unity Catalog Volumes `PUT INTO` staging. |
| `user_agent_entry` | `str` | - | Custom user-agent product entry reported to Databricks SQL Warehouses. |
| `paramstyle` | `Literal['qmark', 'named']` | `qmark` | Connector parameter binding style (`qmark` or `named`); defaults to `qmark`. |
| `dsn` | `str` | - | Optional `databricks://` connection URL parsed with explicit options taking precedence. |
| `extra` | `Mapping[str, Any]` | - | Additional connector keyword arguments, with explicit modeled options taking precedence. |
| `pool_min_size` | `int` | `0` | Number of physical sessions opened when constructing the pool; defaults to `0`. |
| `pool_max_size` | `int` | `5` | Maximum number of simultaneously owned sessions; defaults to `5`. |
| `pool_timeout` | `float` | `30.0` | Maximum seconds waiting for an available pool slot; defaults to `30.0`. |
| `pool_recycle_seconds` | `int` | `3600` | Maximum connection lifetime in seconds; `0` disables recycling; defaults to `3600`. |
| `health_check_interval` | `float` | `60.0` | Idle seconds between connection health checks; defaults to `60.0`. |
<!-- GENERATED:END config-table:sqlspec.adapters.databricks.config.DatabricksConnectionParams,sqlspec.adapters.databricks.config.DatabricksPoolParams -->

::: sqlspec.adapters.databricks.DatabricksDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.databricks.config.DatabricksDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | - | Serialize structured parameters to JSON text. |
| `json_deserializer` | `Callable[[str], Any]` | - | Decode Databricks semi-structured result values. |
| `on_connection_create` | `Callable[[DatabricksConnection], None]` | - | Callback invoked for each newly opened physical connection. |
| `enable_lowercase_column_names` | `bool` | `True` | Lowercase implicitly uppercase result names while preserving mixed-case aliases; defaults to `True`. |
| `enable_json_deserialization` | `bool` | `True` | Decode VARIANT, STRUCT, ARRAY, MAP, and JSON result values with `json_deserializer`; defaults to `True`. |
| `enable_query_tag_correlation` | `bool` | `False` | Attach statement correlation metadata to Databricks query tags; defaults to `False`. |
| `enable_volume_staging` | `bool` | `False` | Enable Unity Catalog Volumes Parquet staging for large bulk loads; defaults to `False`. |
| `staging_volume_path` | `str or None` | `None` | Unity Catalog Volumes prefix starting with `/Volumes/` used for staged Parquet loads; defaults to `None`. |
| `stage_parquet_threshold_rows` | `int` | `1000` | Minimum row count selecting Volumes Parquet staging; defaults to `1000`. |
| `enable_events` | `bool` | `True` | Enable SQLSpec table-backed event channels; defaults to `True`. |
| `events_backend` | `Literal['poll_queue']` | - | Event backend used for Databricks table queues (`'poll_queue'`). |
| `tenant_strategy` | `SyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or shorthand, applied to every session and connection lease. |
<!-- GENERATED:END config-table:sqlspec.adapters.databricks.config.DatabricksDriverFeatures -->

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
