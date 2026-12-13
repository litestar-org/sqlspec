# Apache Arrow ADBC

`sqlspec.adapters.adbc` integrates Apache Arrow Database Connectivity (`adbc-driver-manager` + `pyarrow`), exchanging query results and bulk table loads directly over the C-level Arrow C Data Interface (`__arrow_c_stream__`) without row-by-row Python object marshaling.

## Overview & Capabilities

Choose `AdbcConfig` when your primary workload extracts or ingests Arrow, Polars, Pandas, or Parquet datasets across analytical warehouses, or when you need pure-Go zero-client wire drivers for Oracle or IBM Db2 on Linux ARM64.

| Target Engine | PyPI Package | Supported URI Schemes | Short `driver` Aliases |
| --- | --- | --- | --- |
| PostgreSQL / AlloyDB | `adbc-driver-postgresql` | `postgresql://`, `postgres://` | `"postgres"`, `"postgresql"`, `"pg"` |
| SQLite | `adbc-driver-sqlite` | `sqlite://`, `file:app.db`, `":memory:"` | `"sqlite"`, `"sqlite3"` |
| DuckDB (In-Process) | `duckdb` | `duckdb://`, `duckdb:///path.db` | `"duckdb"` |
| DuckDB Quack (Remote gRPC) | `adbc-driver-quack` | `quack+tls://`, `quack://` | `"quack"` |
| GizmoSQL / Arrow FlightSQL | `adbc-driver-gizmosql` or `adbc-driver-flightsql` | `grpc+tls://`, `grpc://`, `gizmosql://` | `"flightsql"`, `"gizmosql"`, `"grpc"`, `"gizmo"` |
| Snowflake | `adbc-driver-snowflake` | `snowflake://` | `"snowflake"`, `"sf"` |
| Google Cloud BigQuery | `adbc-driver-bigquery` | `bigquery://` | `"bigquery"`, `"bq"` |
| Oracle Database | `adbc-driver-oracle` | `oracle://` (pure Go wire driver) | `"oracle"`, `"oracledb"` |
| IBM Db2 | `adbc-driver-db2` | `db2://` (pure Go DRDA wire driver) | `"db2"`, `"ibmdb2"`, `"ibm_db"` |
| Teradata Vantage | `dbc install teradata` (Columnar `dbc` CLI + Teradata Tools & Utilities `TTU` ODBC/CLI libraries) or `adbc-driver-flightsql` (`statement_config=StatementConfig(dialect="teradata")`) | `teradata://`, `grpc+tls://`, `grpc://` | `"teradata"`, `"flightsql"` |

## Installation & Quickstart

=== "uv"

    ```bash
    uv add "sqlspec[adbc]" adbc-driver-postgresql
    ```

=== "pip"

    ```bash
    pip install "sqlspec[adbc]" adbc-driver-postgresql
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[adbc]" adbc-driver-postgresql
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[adbc]" adbc-driver-postgresql
    ```

=== "URI Scheme Resolution"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.adbc import AdbcConfig

    spec = SQLSpec()
    config = spec.add_config(
        AdbcConfig(
            connection_config={
                "uri": "postgresql://app:secret@localhost:5432/prod"
            }
        )
    )
    ```

    Omitting `statement_config` lets `AdbcConfig` infer both the SQL dialect and native parameter style from the URI (such as `$1` numeric placeholders for PostgreSQL or `?` placeholders for SQLite and DuckDB), so bound parameters execute without manual overrides. For in-memory DuckDB via ADBC, pass `":memory:"` rather than named `":memory:<name>"` identifiers.

=== "Short Driver Alias"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.adbc import AdbcConfig

    spec = SQLSpec()
    config = spec.add_config(
        AdbcConfig(
            connection_config={
                "driver": "duckdb",
                "path": "analytics.duckdb",
            }
        )
    )
    ```

## Connection & Pool Configuration

<span id="connection-and-pool-parameters"></span><span id="driver-features"></span>
See [ADBC Configuration & Parameters](/reference/adapters/adbc/#configuration-parameters) for every supported `AdbcConnectionParams`, `AdbcPoolConfig`, and `AdbcDriverFeatures` key, type, and default.

<span id="postgresql-connection-reuse"></span>
### Clone Connection Pooling

| Driver | Underlying Engine | Arrow Path | Pool / Reuse Model |
| --- | --- | --- | --- |
| `AdbcConfig` (`driver="postgres"`) | `adbc-driver-postgresql` | C Data Interface (`__arrow_c_stream__` + binary `COPY` ingest) | Optional `AdbcConnectionPool` via `pool_config={"max_size": 4, "timeout": 30.0}` (`DISCARD ALL` reset on return; requires `autocommit=False`, `adbc-driver-manager>=1.12.0`, `adbc-driver-postgresql>=1.12.0`; `pool_config=None` opens per-session connections). |
| `AdbcConfig` (`snowflake`, `flightsql`, `oracle`, `db2`, `duckdb`, `sqlite`) | Respective ADBC C/Go/C++ driver | C Data Interface (`__arrow_c_stream__` + `adbc_ingest`) | Optional `AdbcConnectionPool` via `pool_config={"max_size": 4, "timeout": 30.0}` (clone pooling over the shared `AdbcDatabase` with `rollback()` reset on return; requires `autocommit=False`, `adbc-driver-manager>=1.12.0`, and minimum driver version: `adbc-driver-snowflake>=1.11.0`, `adbc-driver-flightsql>=1.12.0`, `adbc-driver-oracle>=1.0.0`, `adbc-driver-db2>=0.3.0`, `duckdb>=1.0.0`, `adbc-driver-sqlite>=1.12.0`; SQLite requires a file-backed database or `cache=shared` URI and pooled SQLite `provide_connection()` handles are base `adbc_driver_manager.dbapi.Connection` clones without `load_extension()`; `pool_config=None` opens per-session connections). |
| `AdbcConfig` (`gizmosql`, `bigquery`, `teradata`, `quack`, custom shared libraries) | Respective ADBC driver | C Data Interface (`__arrow_c_stream__` + `adbc_ingest`) | Per-session connection (or caller-managed `connection_instance`); supports dynamic `auth_token_provider` in `connection_config` (use `driver="flightsql"` for pooled FlightSQL connections to GizmoSQL). |
| [`ArrowOdbcConfig`](arrow-odbc.md) | Rust `arrow-odbc` over unixODBC / Windows ODBC | Pre-allocated Rust ODBC columnar batch buffers | Process-wide ODBC Driver Manager connection pooling (`driver_features={"enable_pooling": True}`). |

### Snowflake Authentication and Stage SQL

Install `sqlspec[adbc]` and `adbc-driver-snowflake` to use Snowflake through the Arrow driver.
By default Snowflake opens a connection for each session; pass `pool_config={}` (or `{"max_size": 4, "timeout": 30.0}`) to enable bounded clone pooling over a shared authenticated seed (`autocommit=False`, `adbc-driver-manager>=1.12.0`, `adbc-driver-snowflake>=1.11.0`) and call `config.close_pool()` on shutdown.
For the native connector, TOML profiles, and staged Parquet uploads, see the [Snowflake guide](snowflake.md).

=== "Access token"

    ```python
    import os

    from sqlspec.adapters.adbc import AdbcConfig


    def load_token() -> str:
        return os.environ["SNOWFLAKE_TOKEN"]


    config = AdbcConfig(
        connection_config={
            "driver": "snowflake",
            "account": os.environ["SNOWFLAKE_ACCOUNT"],
            "warehouse": "COMPUTE_WH",
            "auth_type": "pat",
            "auth_token_provider": load_token,
            "login_timeout": 30,
            "query_tag": "orders-etl",
        },
        pool_config={"max_size": 4, "timeout": 30.0},
    )
    try:
        with config.provide_session() as session:
            rows = session.select("SELECT :status AS status", status="ready")
    finally:
        config.close_pool()
    ```

    Use `auth_type="oauth"` with the same token provider for OAuth.
    The provider runs for each new connection (or when creating the pool seed when `pool_config` is set).
    Token modes refresh the authentication token without replacing a configured password.

=== "Workload identity"

    ```python
    import os

    from sqlspec.adapters.adbc import AdbcConfig

    config = AdbcConfig(
        connection_config={
            "driver": "snowflake",
            "account": os.environ["SNOWFLAKE_ACCOUNT"],
            "username": "SVC_ORDERS",
            "auth_type": "workload_identity",
            "identity_provider": "AWS",
        }
    )
    ```

    Choose the identity provider configured for your Snowflake account.
    `auth_token_provider` can supply a refreshed token when your identity setup requires one.

=== "Key pair"

    ```python
    import os
    from pathlib import Path

    from sqlspec.adapters.adbc import AdbcConfig

    config = AdbcConfig(
        connection_config={
            "driver": "snowflake",
            "account": os.environ["SNOWFLAKE_ACCOUNT"],
            "username": "SVC_ORDERS",
            "private_key": Path(os.environ["SNOWFLAKE_KEY_FILE"]),
            "private_key_passphrase": os.environ["SNOWFLAKE_KEY_PASSPHRASE"],
        }
    )
    ```

    `private_key` accepts PEM text, a path, DER bytes, or a `cryptography` RSA private key.
    Supplying a key selects JWT authentication unless you explicitly choose another mode.

Numeric timeouts use seconds: `login_timeout=30` becomes `"30s"`, and `request_timeout=0.5` becomes `"500ms"`.
You can also pass Go duration strings such as `"2m"`.
A `snowflake://` URI prefix is removed before the driver reads its connection string.
Explicit `db_kwargs` entries take precedence over convenience fields.
`use_high_precision` keeps the upstream default unless you set it; set it to `False` to request lower-precision integer results.

Snowflake uses `?` wire parameters. SQLSpec rewrites named placeholders while preserving stage references, session variables, and pipe result ordinals:

```sql
SELECT t.$1 FROM @orders_stage/events t WHERE t.$2 = :status;
SHOW WAREHOUSES ->> SELECT "name" FROM $1 WHERE "state" = :state;
SELECT * FROM IDENTIFIER($orders_table) WHERE order_id = :order_id;
```

Only `:status`, `:state`, and `:order_id` are bind parameters in these examples.
Literal URLs, `//` comments, and `$$...$$` scripting blocks retain their contents.
Set `query_tag` for a connection tag; SQLSpec also passes the tag through the ADBC statement option `adbc.snowflake.statement.query_tag`.
Active correlation context augments the statement tag.
Snowflake telemetry uses `db.system="snowflake"`.

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| Arrow `int8` .. `int64` | `int` | Zero-copy Arrow integer arrays (`select_to_arrow`) or Python `int` in row queries. |
| Arrow `float32` / `float64` / `decimal128` | `float` / `decimal.Decimal` | Enforced via `enable_strict_type_coercion` during parameter and ingest conversion. |
| Arrow `utf8` / `large_utf8` / `binary` | `str` / `bytes` | Columnar string and binary buffers. |
| `JSON` / `JSONB` | `dict` / `list` | Serialized and deserialized via `json_serializer` and `json_deserializer`. |
| `VECTOR` (`pgvector`) | `list[float]` / `numpy.ndarray` | Supported on PostgreSQL ADBC connections when `enable_pgvector=True` (defaults to `True` when `pgvector` is installed); explicit `::vector` casts are detected by `enable_cast_detection`. |
| `TIMESTAMP` / `DATE` | `datetime.datetime` / `datetime.date` | Arrow timestamp arrays with timezone metadata preserved. |

- **Zero-Copy adbc_ingest**: `session.load_from_arrow(table, arrow_table_or_reader)` passes `pyarrow.Table` and `pyarrow.RecordBatchReader` objects straight to `cursor.adbc_ingest` over `__arrow_c_stream__` without materializing intermediate rows. On DuckDB ADBC connections, Arrow tables are automatically chunked into 2,048-row batches during `adbc_ingest`.
- **Cross-Engine Placeholder Rewriting**: Although `adbc_driver_manager` binds parameters as positional Arrow `RecordBatch` columns, SQLSpec translates `:named` parameters to `$1` (`postgres`), `:1` (`oracle`), or `?` `qmark` (`sqlite`, `duckdb`, `db2`, `snowflake`, `teradata`) automatically. Snowflake stage references and session variables retain their native meaning.
- **DuckDB ADBC COPY TO Parameters**: DuckDB over ADBC only inlines a bound parameter in `COPY (...) TO :output_path` when `:output_path` is the statement's sole parameter. When combining `COPY` with filter parameters, set filter values via `SET VARIABLE cutoff = :val` beforehand and reference `getvariable('cutoff')` inside the query.
- **Enterprise Error and Savepoint Parity**: `AdbcDriver` translates Oracle `ORA-xxxxx`, Db2 `SQLCODE`, six-digit Snowflake error codes, and Teradata `[Error NNNN]` errors into SQLSpec exceptions and emits dialect-native savepoints (`ON ROLLBACK RETAIN CURSORS` on Db2; Snowflake and Teradata savepoints raise `NotImplementedError`).

## Teradata

Teradata ADBC uses Columnar's `dbc` driver manifest (`dbc install teradata`) rather than a PyPI `adbc-driver-teradata` package. Install the Teradata driver and its required Teradata Tools & Utilities (`TTU`) ODBC/CLI native libraries through your approved `dbc` installation, then use a `teradata://` URI with `AdbcConfig`. Keep credentials out of logged URIs.

```python
import os

from sqlspec.adapters.adbc import AdbcConfig

config = AdbcConfig(
    connection_config={
        "driver": "teradata",
        "uri": os.environ["SQLSPEC_TERADATA_ADBC_URI"],
    }
)
with config.provide_session() as session:
    rows = session.select(
        "SELECT order_id FROM orders WHERE customer_id = ?", (42,)
    )
```

For an Arrow Flight SQL endpoint (`adbc-driver-flightsql`), select the Flight SQL driver and explicitly provide `statement_config=StatementConfig(dialect="teradata")`. The SQL dialect controls `?` (`qmark`) parameter handling, catalog SQL fallback, and extension DDL. Flight SQL endpoint credentials and TLS settings belong in the driver's connection options.

Columnar Teradata driver v0.1.1 supports autocommit only. Explicit `begin()` raises `TransactionError` when the driver refuses transaction mode; savepoints are unavailable. Native Arrow ingestion depends on the installed driver and server capabilities. The native [Teradata adapter](teradata.md) is available when DB-API transaction support is required.

Live ADBC tests use `SQLSPEC_TERADATA_ADBC_URI`; Flight SQL tests use `SQLSPEC_TERADATA_FLIGHTSQL_URI`. Both skip when their URI is unset.

## See Also

- [ADBC API Reference](/reference/adapters/adbc/)
- [Arrow ODBC Guide](arrow-odbc.md)
- [Teradata Vantage](teradata.md)
- [PostgreSQL Dialect Reference](/reference/data-dictionary/dialects/postgres/)
- [DuckDB Dialect Reference](/reference/data-dictionary/dialects/duckdb/)
- [BigQuery Dialect Reference](/reference/data-dictionary/dialects/bigquery/)
- [Oracle Dialect Reference](/reference/data-dictionary/dialects/oracle/)
- [IBM Db2 Dialect Reference](/reference/data-dictionary/dialects/db2/)
- [Snowflake Dialect Reference](/reference/data-dictionary/dialects/snowflake/)
- [Teradata Data Dictionary Catalog](../reference/data-dictionary/dialects/teradata.md)
