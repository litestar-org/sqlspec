# snowflake Adapter

```python
from sqlspec.adapters.snowflake import (
    SnowflakeConfig,
    SnowflakeConnectionParams,
    SnowflakeConnectionPool,
    SnowflakeDriver,
    SnowflakeDriverFeatures,
    SnowflakeExceptionHandler,
    SnowflakePoolParams,
    SnowflakeSessionAttributeStrategy,
    SnowflakeSyncDataDictionary,
    SnowflakeSyncMigrationTracker,
)
```

Synchronous Snowflake adapter built on `snowflake-connector-python`, with bounded pooling, native Arrow batches, and Parquet stage loads.
Scripts use SQLSpec's Snowflake splitter and a managed cursor per statement. Transaction checks use server `CURRENT_TRANSACTION()`; aware datetime binds preserve timezone offsets in server binding modes.
Inherited query and transaction methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md).
See the [Snowflake setup guide](../../databases/snowflake.md) and [Snowflake catalog reference](../data-dictionary/dialects/snowflake.md).

## Configuration and Parameters

::: sqlspec.adapters.snowflake.SnowflakeConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.snowflake.SnowflakeConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.snowflake.SnowflakePoolParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.snowflake.config.SnowflakeConnectionParams,sqlspec.adapters.snowflake.config.SnowflakePoolParams -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `account` | `str` | - | Snowflake account identifier, including organization when needed. |
| `user` | `str` | - | Snowflake login user name. |
| `username` | `str` | - | Alias for `user` when the canonical key is absent. |
| `password` | `str` | - | Password for password-based authentication. |
| `host` | `str` | - | Explicit Snowflake endpoint host name. |
| `port` | `int` | - | Endpoint port, normally `443`. |
| `protocol` | `str` | - | Endpoint transport protocol. |
| `warehouse` | `str` | - | Warehouse selected for the connection. |
| `database` | `str` | - | Database selected for the connection. |
| `schema` | `str` | - | Schema selected for the connection. |
| `role` | `str` | - | Role selected for the connection. |
| `auth_type` | `str` | - | Authentication shorthand such as `jwt`, `pat`, `workload_identity`, or `oauth`. |
| `authenticator` | `str` | - | Connector authenticator name or HTTPS Okta endpoint. |
| `token` | `str` | - | Access token for token-based authentication. |
| `token_file_path` | `str or Path` | - | Path containing a workload identity token. |
| `auth_token_provider` | `Callable[[], str]` | - | Callback producing a fresh credential for each physical connection. |
| `private_key` | `Any` | - | PKCS#8 DER bytes, PEM text, key path, or a private key object. |
| `private_key_file` | `str or Path` | - | Path to an optionally encrypted private key file. |
| `private_key_passphrase` | `str or bytes` | - | Passphrase decrypting an in-memory PEM key or private key file. |
| `private_key_password` | `str or bytes` | - | Canonical passphrase for an encrypted private key file (preferred over `private_key_file_pwd`). |
| `private_key_file_pwd` | `str or bytes` | - | Deprecated connector alias for `private_key_password` for an encrypted private key file. |
| `workload_identity_provider` | `str` | - | Cloud identity provider used for workload identity authentication. |
| `workload_identity_entra_resource` | `str` | - | Microsoft Entra resource requested during Azure token exchange. |
| `workload_identity_impersonation_path` | `str or Sequence[str]` | - | Ordered identity impersonation chain. |
| `connection_name` | `str` | - | Named profile loaded from the connector connections file. |
| `connections_file_path` | `str or Path` | - | Custom path to the connector TOML connections file. |
| `paramstyle` | `Literal['qmark', 'numeric', 'pyformat', 'format']` | `qmark` | Connector parameter binding mode; defaults to `qmark`. |
| `autocommit` | `bool` | - | Whether Snowflake commits statements automatically. |
| `timezone` | `str` | - | Initial session time zone (lower precedence than `session_parameters['TIMEZONE']`). |
| `query_tag` | `str` | - | Initial `QUERY_TAG`, unless supplied in `session_parameters`. |
| `session_parameters` | `Mapping[str, Any]` | - | Session settings applied together when connecting. |
| `login_timeout` | `int or float` | - | Maximum login duration in seconds (integer values recommended for connector compatibility). |
| `connect_timeout` | `int` | - | Maximum TCP/TLS connection timeout in seconds. |
| `request_timeout` | `int` | - | Maximum HTTP request timeout in seconds. |
| `query_timeout` | `int` | - | Maximum query execution timeout in seconds. |
| `retry_timeout` | `int` | - | Maximum retry budget duration in seconds. |
| `application` | `str` | - | Application identifier recorded by Snowflake. |
| `client_session_keep_alive` | `bool` | - | Keep the session alive while the connection is idle. |
| `tls_skip_verify` | `bool` | - | Skip TLS certificate verification when connecting. |
| `verify_certificates` | `bool` | - | Verify server TLS certificates against the configured trust store. |
| `verify_hostname` | `bool` | - | Verify that the server hostname matches the TLS certificate. |
| `crl_check_mode` | `str` | - | Certificate revocation list verification mode. |
| `custom_root_store_path` | `str` | - | Filesystem path to a custom root CA certificate bundle. |
| `min_tls_version` | `str` | - | Minimum TLS protocol version accepted for connections. |
| `max_tls_version` | `str` | - | Maximum TLS protocol version accepted for connections. |
| `ssl` | `bool` | - | Enable TLS transport encryption for Snowflake connections. |
| `validate_default_parameters` | `bool` | - | Validate database, schema, and warehouse names when connecting. |
| `extra` | `Mapping[str, Any]` | - | Additional connector options, with explicit modeled options taking precedence. |
| `pool_min_size` | `int` | `0` | Number of physical sessions opened when constructing the pool; defaults to `0`. |
| `pool_max_size` | `int` | `5` | Maximum number of simultaneously owned sessions; defaults to `5`. |
| `pool_timeout` | `float` | `30` | Maximum seconds waiting for an available pool slot; defaults to `30`. |
| `pool_recycle_seconds` | `int` | - | Maximum connection lifetime in seconds; `0` disables recycling. |
| `health_check_interval` | `float` | `60` | Idle seconds between connection health checks; defaults to `60`. |
<!-- GENERATED:END config-table:sqlspec.adapters.snowflake.config.SnowflakeConnectionParams,sqlspec.adapters.snowflake.config.SnowflakePoolParams -->

::: sqlspec.adapters.snowflake.SnowflakeDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.snowflake.config.SnowflakeDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | - | Serialize structured parameters to JSON text. |
| `json_deserializer` | `Callable[[str], Any]` | - | Decode Snowflake semi-structured result values. |
| `on_connection_create` | `Callable[[SnowflakeConnection], None]` | - | Callback invoked for each newly opened physical connection. |
| `enable_lowercase_column_names` | `bool` | - | Lowercase implicitly uppercase result names while preserving mixed-case aliases. |
| `enable_stage_parquet_load` | `bool` | - | Enable temporary-stage Parquet uploads for large Arrow loads. |
| `stage_parquet_threshold_rows` | `int` | `1000` | Minimum row count selecting stage-based loads; defaults to `1000`. |
| `enable_json_deserialization` | `bool` | `True` | Decode VARIANT, OBJECT, and ARRAY result values with `json_deserializer`; defaults to `True`. |
| `enable_query_tag_correlation` | `bool` | - | Attach statement correlation information to Snowflake query tags. |
| `enable_events` | `bool` | - | Enable SQLSpec table-backed event channels. |
| `events_backend` | `Literal['poll_queue']` | - | Event backend used for Snowflake table queues (`'poll_queue'`). |
| `tenant_strategy` | `SyncTenantStrategy or TenantStrategyShorthand or None` | - | Opt-in tenant strategy, or the `"session_attributes"` shorthand, applied to every session and connection lease. |
<!-- GENERATED:END config-table:sqlspec.adapters.snowflake.config.SnowflakeDriverFeatures -->

## Driver, Pool, and Data Dictionary

::: sqlspec.adapters.snowflake.SnowflakeDriver
    options:
      heading_level: 3
      members:
        - execute_async_query
        - fetch_async_query_result

::: sqlspec.adapters.snowflake.SnowflakeExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.snowflake.SnowflakeConnectionPool
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.snowflake.SnowflakeSyncDataDictionary
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.snowflake.SnowflakeSyncMigrationTracker
    options:
      heading_level: 4
      members: false

## Tenant Strategies

Set `driver_features={"tenant_strategy": "rls"}`; `"session_attributes"`, `"default"`, and `True` select the same strategy. The strategy writes the tenant identity into an immutable session attribute that row access policies read with `SYS_CONTEXT('SNOWFLAKE$SESSION_ATTRIBUTES', 'tenant_id')`. Pass `tenant_attribute=` and `variable_keys=` to an explicit strategy to use other attribute names. Names are validated as identifiers and keep their case, because Snowflake attribute names are case-sensitive; values are always bound.

Checkout requires the owned attributes to be unset, binds each one with `CALL SET_SYS_CONTEXT`, and reads them back before the session is used. Snowflake cannot overwrite or clear an immutable attribute, so each lease opens one standalone connection and closes it on release, verifying that it closed; tenant sessions never return to the pool. Sessions roll back unfinished work before release, as they do without a tenant strategy. Standalone `create_connection()` is rejected in tenant mode.

Missing tenant identity raises `TenantContextError` before acquisition. Failed cleanup raises `TenantCleanupError` when no body exception is pending; otherwise the body error keeps its identity and receives a cleanup note. See [Multi-Tenancy](../../learn/recipes/multi-tenancy.md) and [Tenant Operations](../../learn/recipes/multi-tenancy-operations.md).

::: sqlspec.adapters.snowflake.SnowflakeSessionAttributeStrategy
    options:
      heading_level: 3
      members: [__init__, checkout, checkin]

## Extension Stores

::: sqlspec.adapters.snowflake.litestar.SnowflakeStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.snowflake.events.SnowflakeEventQueueStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.snowflake.adk.SnowflakeADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.snowflake.adk.SnowflakeADKMemoryStore
    options:
      heading_level: 4
      members: false
