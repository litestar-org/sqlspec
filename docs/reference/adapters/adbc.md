# adbc Adapter

```python
from sqlspec.adapters.adbc import (
    AdbcConfig,
    AdbcConnectionParams,
    AdbcDriver,
    AdbcDriverFeatures,
    AdbcExceptionHandler,
    AdbcPoolConfig,
)
```

Apache Arrow Database Connectivity (ADBC) adapter supporting zero-copy Arrow ingest and result streaming across PostgreSQL, SQLite, DuckDB, Snowflake, BigQuery, FlightSQL, GizmoSQL, Oracle, and IBM Db2. Inherited execution methods are documented on [`SyncDriverAdapterBase`](../driver/sync.md). See the [ADBC Setup Guide](../../databases/adbc.md) for driver URI patterns and bulk Arrow ingestion.

## Configuration & Parameters

::: sqlspec.adapters.adbc.AdbcConfig
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.adbc.AdbcConnectionParams
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.adbc.AdbcPoolConfig
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.adbc.config.AdbcConnectionParams,sqlspec.adapters.adbc.config.AdbcPoolConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `str` | - | Database server or proxy endpoint hostname (for example Teradata or Snowflake). |
| `port` | `int or str` | - | Database server endpoint port (for example Teradata `1025` or Snowflake `443`). |
| `user` | `str` | - | Alias for the connection username on Teradata and Snowflake. |
| `adbc_dialect` | `str` | - | Explicit database dialect for generic FlightSQL transports. |
| `uri` | `str` | - | Backend connection URI (such as `postgresql://`, `sqlite://`, `duckdb://`, `grpc+tls://`, `oracle://`, `db2://`, or `quack://`). |
| `dsn` | `str` | - | Connection string alias normalized to `uri` when `uri` is unset. |
| `url` | `str` | - | Connection URL alias normalized to `uri` when `uri` is unset. |
| `connection_string` | `str` | - | Connection string alias normalized to `uri` when `uri` is unset. |
| `db` | `str` | - | Database path or identifier alias normalized for file-backed and embedded ADBC drivers. |
| `path` | `str` | - | Filesystem database path for `adbc-driver-sqlite` or `adbc-driver-duckdb`. |
| `driver` | `str` | - | Short driver alias (such as `'postgresql'`, `'sqlite'`, `'duckdb'`, `'flightsql'`, `'gizmosql'`, `'snowflake'`, `'teradata'`, `'bigquery'`, `'oracle'`, `'db2'`, or `'quack'`) or shared library path. |
| `driver_name` | `str` | - | Explicit ADBC Python module connect path or shared library name overriding URI inference. |
| `db_kwargs` | `dict[str, Any]` | - | Driver-specific `adbc_driver_manager.AdbcDatabase` options passed to `dbapi.connect`. |
| `conn_kwargs` | `dict[str, Any]` | - | Driver-specific `adbc_driver_manager.AdbcConnection` options passed to `dbapi.connect`. |
| `entrypoint` | `str` | - | C symbol entrypoint name when loading a shared-object ADBC driver directly. |
| `profile` | `str` | - | Named credential or configuration profile forwarded to cloud ADBC drivers. |
| `auth_type` | `str` | - | Authentication mechanism (for example `'external'` OAuth/SSO on `adbc-driver-gizmosql` or Snowflake auth modes). |
| `adbc_driver_manager_entrypoint` | `str` | - | Explicit `adbc_driver_manager` C initialization entrypoint symbol. |
| `autocommit` | `bool` | - | Enable autocommit mode on newly opened DB-API ADBC connections. |
| `isolation_level` | `str` | - | Transaction isolation level applied to the ADBC connection. |
| `batch_size` | `int` | - | Target Arrow `RecordBatch` row count during streaming reads and ingests. |
| `query_timeout` | `float` | - | Per-statement execution timeout in seconds forwarded to supporting ADBC backends. |
| `connection_timeout` | `float` | - | Connection establishment timeout in seconds. |
| `ssl_mode` | `str` | - | TLS verification mode forwarded to PostgreSQL and compatible ADBC drivers. |
| `ssl_cert` | `str` | - | Client TLS certificate path for mutual TLS connections. |
| `ssl_key` | `str` | - | Client TLS private key path paired with `ssl_cert`. |
| `ssl_ca` | `str` | - | Root CA bundle path used to verify server TLS certificates. |
| `username` | `str` | - | Database authentication username lifted into `db_kwargs` or `connect()` as required by the driver. |
| `password` | `str` | - | Database authentication password lifted into `db_kwargs` or `connect()` as required by the driver. |
| `token` | `str` | - | Bearer, OAuth refresh, or Quack/FlightSQL authentication token. |
| `auth_token_provider` | `Callable[[], str]` | - | Callable returning a fresh password or bearer token on each `create_connection` call. |
| `project_id` | `str` | - | Google Cloud project ID mapped to `adbc.bigquery.sql.project_id` for `adbc-driver-bigquery`. |
| `dataset_id` | `str` | - | Default BigQuery dataset ID mapped to `adbc.bigquery.sql.dataset_id`. |
| `account` | `str` | - | Snowflake account identifier for `adbc-driver-snowflake`. |
| `warehouse` | `str` | - | Snowflake virtual warehouse name activated on connect. |
| `database` | `str` | - | Target catalog or database name for Snowflake, PostgreSQL, or FlightSQL backends. |
| `schema` | `str` | - | Default schema name for Snowflake or multi-schema ADBC backends. |
| `role` | `str` | - | Session role activated on connect for Snowflake or role-aware backends. |
| `authorization_header` | `str` | - | Explicit HTTP/gRPC `Authorization` header value for FlightSQL and GizmoSQL servers. |
| `grpc_options` | `dict[str, Any]` | - | Low-level gRPC channel options forwarded to FlightSQL, GizmoSQL, or Quack transports. |
| `grpc_max_message_size` | `int` | - | Maximum inbound gRPC message size in bytes for Arrow Flight transfers. |
| `fetch_timeout` | `float` | - | Timeout in seconds when fetching Arrow Flight result streams. |
| `gizmosql_backend` | `str` | - | Underlying SQL engine dialect hint when connecting through `adbc-driver-gizmosql` or `adbc-driver-flightsql`. |
| `tls_skip_verify` | `bool` | - | Disable server certificate verification on TLS-enabled FlightSQL or GizmoSQL endpoints. |
| `tls_root_certs` | `str` | - | PEM-encoded root certificate bundle for FlightSQL or GizmoSQL TLS verification. |
| `mtls_cert_chain` | `str` | - | PEM-encoded client certificate chain for FlightSQL or GizmoSQL mTLS. |
| `mtls_private_key` | `str` | - | PEM-encoded client private key paired with `mtls_cert_chain`. |
| `with_cookie_middleware` | `bool` | - | Enable stateful session cookie middleware on FlightSQL/GizmoSQL connections. |
| `headers` | `dict[str, str]` | - | Custom gRPC metadata headers attached to FlightSQL or GizmoSQL requests. |
| `extra` | `dict[str, Any]` | - | Additional driver options merged into `db_kwargs`. Explicit options take precedence. |
| `region` | `str` | - | Snowflake cloud region identifier. |
| `protocol` | `str` | - | Snowflake endpoint transport protocol. |
| `application` | `str` | - | Client application identifier. |
| `keep_session_alive` | `bool` | - | Keep the Snowflake session active during idle intervals. |
| `login_timeout` | `int or float or str` | - | Authentication timeout in seconds or a Go duration string. |
| `request_timeout` | `int or float or str` | - | HTTP request timeout in seconds or a Go duration string. |
| `client_timeout` | `int or float or str` | - | Overall client timeout in seconds or a Go duration string. |
| `ocsp_fail_open_mode` | `bool` | - | Allow connections when the certificate status responder is unreachable. |
| `use_high_precision` | `bool` | - | Return fixed-point Snowflake numbers as lossless Arrow decimal values by default. |
| `okta_url` | `str` | - | Okta authentication endpoint URL. |
| `identity_provider` | `str` | - | Workload identity provider name. |
| `workload_identity_provider` | `str` | - | Alias for identity_provider. |
| `private_key` | `str or bytes or Path or Any` | - | JWT private key as PEM text, DER bytes, a path, or a private key object. |
| `private_key_passphrase` | `str or bytes` | - | Passphrase for an encrypted private key. |
| `jwt_private_key` | `str or Path` | - | Filesystem path to a private key. |
| `jwt_private_key_pkcs8_value` | `str` | - | In-memory PKCS8 private key text. |
| `jwt_private_key_pkcs8_password` | `str` | - | Passphrase for the in-memory private key. |
| `jwt_expire_timeout` | `int or float or str` | - | JWT lifetime in seconds or a Go duration string. |
| `query_tag` | `str` | - | Default Snowflake query tag for session and statement correlation. |
| `session_parameters` | `Mapping[str, Any]` | - | Additional Snowflake session parameters. |
| `max_size` | `int` | - | Maximum simultaneous clone leases, excluding the original seed (default 4). |
| `timeout` | `float` | - | Maximum seconds to wait for a lease (default 30.0). |
<!-- GENERATED:END config-table:sqlspec.adapters.adbc.config.AdbcConnectionParams,sqlspec.adapters.adbc.config.AdbcPoolConfig -->

::: sqlspec.adapters.adbc.AdbcDriverFeatures
    options:
      heading_level: 3
      members: []
      separate_signature: false
      show_signature_annotations: true

<!-- GENERATED:START config-table:sqlspec.adapters.adbc.config.AdbcDriverFeatures -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `json_serializer` | `Callable[[Any], str]` | `sqlspec.utils.serializers.to_json` | Serializer converting dict/list parameters to JSON text (defaults to `sqlspec.utils.serializers.to_json`). |
| `enable_cast_detection` | `bool` | `True` | Detect explicit SQL casts such as `::jsonb` or `::vector` during parameter preparation (defaults to `True`). |
| `enable_strict_type_coercion` | `bool` | `False` | Raise an error on unsupported parameter types instead of best-effort conversion (defaults to `False`). |
| `enable_arrow_extension_types` | `bool` | `True` | Preserve PyArrow extension type metadata when materializing Arrow results (defaults to `True`). |
| `enable_pgvector` | `bool` | `True` | Probe `pg_extension` for `vector` on PostgreSQL ADBC connections (defaults to `True` when `pgvector` is installed). |
| `enable_paradedb` | `bool` | `True` | Probe `pg_extension` for ParadeDB `pg_search` on PostgreSQL ADBC connections (defaults to `True`). |
| `enable_pg_textsearch` | `bool` | `True` | Probe `pg_extension` for `pg_textsearch` BM25 support on PostgreSQL ADBC connections (defaults to `True`). |
| `enable_lowercase_column_names` | `bool` | `True` | Normalize unquoted uppercase column names to lowercase (defaults to `True` on Oracle, Db2, Teradata, and Snowflake ADBC backends). |
| `enable_events` | `bool` | - | Enable SQLSpec table-backed event channel support. |
| `on_connection_create` | `Callable[[AdbcConnection], None]` | - | Callback invoked with the raw ADBC connection immediately after `connect()`. |
| `events_backend` | `Literal['poll_queue']` | - | Event queue backend name (`'poll_queue'`). |
| `query_tag` | `str` | - | Default Snowflake statement tag combined with the current correlation ID. |
| `enable_statement_profiling` | `bool` | `False` | Capture per-statement DuckDB JSON operator profiles on `StatementEvent.profile` when using DuckDB ADBC (defaults to `False`). |
<!-- GENERATED:END config-table:sqlspec.adapters.adbc.config.AdbcDriverFeatures -->

## Driver, Pool & Data Dictionary

::: sqlspec.adapters.adbc.AdbcDriver
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.adbc.AdbcExceptionHandler
    options:
      heading_level: 3
      members: false

::: sqlspec.adapters.adbc.data_dictionary.AdbcDataDictionary
    options:
      heading_level: 3
      members: false

## Extension Stores & Configs

::: sqlspec.adapters.adbc.litestar.AdbcStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.adbc.adk.AdbcADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true

::: sqlspec.adapters.adbc.adk.AdbcADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.adbc.adk.AdbcADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.adapters.adbc.events.AdbcEventQueueStore
    options:
      heading_level: 4
      members: false

## Teradata transport

`AdbcConfig` supports Columnar `dbc` Teradata driver manifests and explicit `teradata` dialect routing for Flight SQL. See [Teradata setup](../../databases/adbc.md#teradata) for installation and transaction restrictions.
