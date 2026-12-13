# oracledb Adapter

```python
from sqlspec.adapters.oracledb import (
    OracleAsyncConfig,
    OracleAcquireOptions,
    OracleAsyncClientContextStrategy,
    OracleAsyncEndUserSecurityStrategy,
    OracleAsyncSessionlessTransactionContext,
    OracleEndUserSecurityConfig,
    OraclePluginName,
    OraclePoolBoundary,
    OraclePurityInput,
    OracleShardResolver,
    OracleSyncClientContextStrategy,
    OracleSyncEndUserSecurityStrategy,
    OracleSyncSessionlessTransactionContext,
    OracleTransactionPriority,

    OracleAsyncDriver,
    OracleAsyncExceptionHandler,
    OracleConnectionParams,
    OracleDriverFeatures,
    OracleEndpoint,
    OraclePoolParams,
    OracleSessionContextConfig,
    OracleSyncConfig,
    OracleSyncDriver,
    OracleSyncExceptionHandler,
    OracleTopologyConfig,
    OracleSyncIdentifierStrategy,
    OracleAsyncIdentifierStrategy,
    OracleSyncVPDStrategy,
    OracleAsyncVPDStrategy,
)
```

Synchronous and asynchronous Oracle Database adapters built on `python-oracledb` (Thin and Thick modes) with `VECTOR`, `JSON`, `LOB`, and Advanced Queuing support. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md) and [`AsyncDriverAdapterBase`](../driver/async.md). See the [Oracle Database Setup Guide](../../databases/oracledb.md) for wallet, pool, and vector configuration, and the [Oracle Data Dictionary & SQL Catalog](../data-dictionary/dialects/oracle.md).

## Configuration & Parameters

The [connection and pool parameter table](../../databases/oracledb.md#connection-and-pool-parameters) lists every `OracleConnectionParams` and `OraclePoolParams` key, type, and default.

::: sqlspec.adapters.oracledb.OracleSyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.oracledb.OracleConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.oracledb.OraclePoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.oracledb.OracleDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.oracledb.config.OracleDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `retry_on_standby_lag` | `bool` | - | Allow primary fallback on standby checkout lag or switchover. |
| `plugins` | `Sequence[OraclePluginName or str]` | - | Optional cloud configuration or token plugins imported lazily. |
| `params_hooks` | `Sequence[Callable[[Any], None]]` | - | Native parameter hooks registered idempotently before connecting. |
| `enable_auto_state_tagging` | `bool` | `True` | Synthesize and reuse Thick pool session state tags (defaults to True). |
| `enable_numpy_vectors` | `bool` | `True` | Register bidirectional NumPy `ndarray` handlers for Oracle 23ai+ `VECTOR` columns (defaults to `True` when NumPy is installed). |
| `enable_lowercase_column_names` | `bool` | `True` | Normalize unquoted uppercase Oracle column names to lowercase while preserving quoted aliases (defaults to `True`). |
| `enable_uuid_binary` | `bool` | - | Convert Python `UUID` values to and from `RAW(16)` columns. |
| `vector_return_format` | `OracleVectorReturnFormat` | - | Decoded type for dense `VECTOR` columns (`'numpy'`, `'list'`, or `'array'`). |
| `oracle_varchar2_byte_limit` | `int` | `4000` | UTF-8 byte threshold above which `str` parameters bind as `DB_TYPE_CLOB` (defaults to `4000`). |
| `oracle_raw_byte_limit` | `int` | `2000` | Byte threshold above which `bytes` parameters bind as `DB_TYPE_BLOB` (defaults to `2000`). |
| `arraysize` | `int` | - | Per-cursor `arraysize` row fetch buffer override. |
| `prefetchrows` | `int` | - | Per-cursor `prefetchrows` initial round-trip prefetch count override. |
| `fetch_lobs` | `bool` | - | Return LOB columns as locator objects when `True` or inline `str`/`bytes` when `False`. |
| `fetch_decimals` | `bool` | - | Return `NUMBER` columns as `decimal.Decimal` values when `True`. |
| `on_connection_create` | `Callable[..., Any]` | - | Hook `(connection, tag)` invoked after built-in JSON, VECTOR, and UUID handlers are registered. |
| `enable_events` | `bool` | - | Enable SQLSpec event channels (separate from `connection_config['events']` FAN/CQN notifications). |
| `events_backend` | `OracleEventsBackend` | - | Event queue backend (`'poll_queue'` default, `'aq'`, or `'txeventq'`). |
| `enable_direct_path_load` | `bool` | `True` | Route `load_from_arrow` through Thin-mode `Connection.direct_path_load` with `executemany` fallback (defaults to `True`). |
| `tenant_strategy` | `TenantStrategy or OracleTenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"identifier"` shorthand, applied to every session and connection lease. |
| `session_context_hook` | `OracleSessionContextConfig or dict[str, Any]` | - | Declarative `DBMS_SESSION` / `CLIENT_IDENTIFIER` context applied on checkout and cleared on release. |
| `sharding_key_variable` | `str` | - | Tenant variable carrying the primary shard key. |
| `super_sharding_key_variable` | `str` | - | Tenant variable carrying the super-shard key. |
| `shard_resolver` | `OracleShardResolver` | - | Resolve primary and super-shard keys from the captured tenant payload. |
| `use_tenant_id_as_sharding_key` | `bool` | - | Route directly by captured tenant identity in Thick mode. |
| `enable_otel_trace_context` | `bool` | - | Piggyback W3C trace headers on supported Oracle connections. |
| `enable_session_tracing` | `bool` | - | Piggyback active correlation and trace identifiers onto `module`, `action`, `client_identifier`, and `econtext_id` in zero extra RTTs. |
| `dbms_cloud_credential` | `str or None` | - | Default `DBMS_CLOUD` credential name used for server-side `DBMS_CLOUD.COPY_DATA` object-store loads. |
<!-- GENERATED:END config-table:sqlspec.adapters.oracledb.config.OracleDriverFeatures -->

::: sqlspec.adapters.oracledb.OracleTopologyConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleEndpoint
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleSessionContextConfig
    options:
      heading_level: 4
      members: false

## Tenant Strategies

Set `tenant_strategy` to `"default"`, `"identifier"`, or `True` for client-identifier metadata. VPD requires an explicit mode-specific VPD strategy with trusted `set_procedure`, `clear_procedure`, `namespace`, and `attribute` names, plus an administrator-provisioned package and database policy. Confirm edition and licensing with your DBA. Identity alone does not enforce row access.

The strategy composes existing session hooks (automatically binding `driver_features["session_context_hook"]` when no explicit strategy-level hook is passed, and rejecting mismatched explicit hooks), preserves NLS/edition/time-zone behavior, and verifies the server identifier and VPD context. Oracle identifiers must fit in 64 UTF-8 bytes. Cleanup failure physically drops pooled connections. Both providers require an explicit tenant or bypass; standalone `create_connection()` is rejected in tenant mode. Hook calls and server verification can require multiple round trips; supported async Thin paths can batch checkout and verification in a native pipeline. Native client-context and end-user security strategies are documented below.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.oracledb.OracleSyncIdentifierStrategy
    options:
      heading_level: 4
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.oracledb.OracleAsyncIdentifierStrategy
    options:
      heading_level: 4
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.oracledb.OracleSyncVPDStrategy
    options:
      heading_level: 4
      members: [__init__, checkout, checkin]

::: sqlspec.adapters.oracledb.OracleAsyncVPDStrategy
    options:
      heading_level: 4
      members: [__init__, checkout, checkin]

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.oracledb.OracleSyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.oracledb.OracleSyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncExceptionHandler
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.data_dictionary.OracledbSyncDataDictionary
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.oracledb.data_dictionary.OracledbAsyncDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.oracledb.litestar.OracleLitestarConfig
    options:
      heading_level: 4
      members: false
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.oracledb.litestar.OracleSyncStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.litestar.OracleAsyncStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.adk.OracleADKConfig
    options:
      heading_level: 4
      members: false
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.oracledb.adk.OracleSyncADKStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.adk.OracleAsyncADKStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.adk.OracleSyncADKMemoryStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.adk.OracleAsyncADKMemoryStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.events.OracleEventsConfig
    options:
      heading_level: 4
      members: false
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.oracledb.events.OracleSyncEventQueueStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.events.OracleAsyncEventQueueStore
    options:
      heading_level: 4
      members: false
      show_docstring_parameters: false

::: sqlspec.adapters.oracledb.events.OracleSyncAQEventBackend
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.events.OracleAsyncAQEventBackend
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.events.OracleSyncTxEventQEventBackend
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.events.OracleAsyncTxEventQEventBackend
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleAcquireOptions
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncClientContextStrategy
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncEndUserSecurityStrategy
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleAsyncSessionlessTransactionContext
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleEndUserSecurityConfig
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OraclePluginName
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OraclePoolBoundary
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OraclePurityInput
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleShardResolver
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleSyncClientContextStrategy
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleSyncEndUserSecurityStrategy
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleSyncSessionlessTransactionContext
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.oracledb.OracleTransactionPriority
    options:
      heading_level: 4
      members: false
