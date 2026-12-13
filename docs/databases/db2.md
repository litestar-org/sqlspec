# IBM Db2

`sqlspec` supports IBM Db2 LUW 11.5+ through two adapters: `sqlspec.adapters.db2` via `ibm_db` (`>= 3.3.0`, C `clidriver`) and `sqlspec.adapters.pydrda` via `pydrda` (pure-Python DRDA with native `asyncio` over `drda.aio` and sync over `drda`). Both adapters offer synchronous and `asyncio` managed connection pools, custom SQLGlot `db2` dialect transpilation, automatic lowercase column normalization, and Litestar, Events, and Google ADK session/memory store extensions.

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| `Db2AsyncConfig` | `sqlspec[db2]` | Async (`asyncio`) | `Db2AsyncConnectionPool` (`max_size`, `acquire_timeout`, `pool_recycle_seconds`, `health_check_interval`) | Async HTTP services and ADK agents communicating with IBM Db2 over IBM CLI (`clidriver`). |
| `Db2SyncConfig` | `sqlspec[db2]` | Sync | `Db2SyncConnectionPool` (thread-local manager with `pool_recycle_seconds`, `health_check_interval`; inside an event loop each asyncio task holds its own connection) | Synchronous applications, batch jobs, and CLI migrations targeting IBM Db2 LUW via `ibm_db`. |
| `PydrdaAsyncConfig` | `sqlspec[pydrda]` | Native Async (`asyncio` over `drda.aio`) | `PydrdaAsyncConnectionPool` (`max_size`, `acquire_timeout`, `pool_recycle_seconds`, `health_check_interval`) | Pure-Python async services, ADK agents, and Linux `aarch64` deployments communicating with IBM Db2 over DRDA without `clidriver`. |
| `PydrdaSyncConfig` | `sqlspec[pydrda]` | Sync (over `drda`) | `PydrdaSyncConnectionPool` (thread-local manager with `pool_recycle_seconds`, `health_check_interval`; inside an event loop each asyncio task holds its own connection) | Pure-Python synchronous applications, batch jobs, and Linux `aarch64` deployments without IBM `clidriver`. |

> [!NOTE]
> IBM publishes prebuilt `clidriver` wheels for Linux `x86_64`, macOS `arm64`, and Windows. For Linux `aarch64` hosts and pure-Python deployments without IBM `clidriver`, use `sqlspec[pydrda]` (`PydrdaAsyncConfig` / `PydrdaSyncConfig`). You can also connect to Db2 via [`adbc`](adbc.md) (`adbc-driver-db2` pure-Go DRDA wheel) or pair [`arrow_odbc`](arrow-odbc.md) (`dialect="db2"` over 64-bit `libdb2o.so`).

## Installation & Quickstart

=== "uv"

    ```bash
    # IBM CLI driver (ibm_db)
    uv add "sqlspec[db2]"

    # Pure-Python DRDA driver (pydrda, linux/aarch64-compatible)
    uv add "sqlspec[pydrda]"
    ```

=== "pip"

    ```bash
    # IBM CLI driver (ibm_db)
    pip install "sqlspec[db2]"

    # Pure-Python DRDA driver (pydrda, linux/aarch64-compatible)
    pip install "sqlspec[pydrda]"
    ```

=== "pdm"

    ```bash
    # IBM CLI driver (ibm_db)
    pdm add "sqlspec[db2]"

    # Pure-Python DRDA driver (pydrda, linux/aarch64-compatible)
    pdm add "sqlspec[pydrda]"
    ```

=== "poetry"

    ```bash
    # IBM CLI driver (ibm_db)
    poetry add "sqlspec[db2]"

    # Pure-Python DRDA driver (pydrda, linux/aarch64-compatible)
    poetry add "sqlspec[pydrda]"
    ```

=== "Async (Db2AsyncConfig)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.db2 import Db2AsyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        Db2AsyncConfig(
            connection_config={
                "database": "appdb",
                "hostname": "localhost",
                "port": 50000,
                "user": "db2inst1",
                "password": "secret",
                "current_schema": "APP",
                "max_size": 10,
                "acquire_timeout": 30.0,
            }
        )
    )
    ```

=== "Sync (Db2SyncConfig)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.db2 import Db2SyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        Db2SyncConfig(
            connection_config={
                "database": "appdb",
                "hostname": "localhost",
                "port": 50000,
                "user": "db2inst1",
                "password": "secret",
                "current_schema": "APP",
            }
        )
    )
    ```

=== "Async (PydrdaAsyncConfig)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.pydrda import PydrdaAsyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        PydrdaAsyncConfig(
            connection_config={
                "host": "localhost",
                "port": 50000,
                "database": "appdb",
                "user": "db2inst1",
                "password": "secret",
                "current_schema": "APP",
                "max_size": 10,
                "acquire_timeout": 30.0,
            }
        )
    )
    ```

=== "Sync (PydrdaSyncConfig)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.pydrda import PydrdaSyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        PydrdaSyncConfig(
            connection_config={
                "host": "localhost",
                "port": 50000,
                "database": "appdb",
                "user": "db2inst1",
                "password": "secret",
                "current_schema": "APP",
            }
        )
    )
    ```

## Connection & Pool Configuration

Pass connection and pool keys in `connection_config={...}` and feature flags in `driver_features={...}`. Note that `ibm_db` configs (`Db2SyncConfig` / `Db2AsyncConfig`) require `hostname`, whereas `pydrda` configs (`PydrdaSyncConfig` / `PydrdaAsyncConfig`) use `host`.

- **ibm_db (`Db2ConnectionParams`, `Db2PoolParams`, `Db2AsyncPoolParams`, `Db2DriverFeatures`)**: See [Db2 Configuration & Parameters](/reference/adapters/db2/#configuration-parameters).
- **pyDRDA (`PydrdaConnectionParams`, `PydrdaPoolParams`, `PydrdaAsyncPoolParams`, `PydrdaDriverFeatures`)**: See [pyDRDA Configuration & Parameters](/reference/adapters/pydrda/#configuration-parameters).

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `CLOB` / `VARCHAR` (JSON) | `dict` / `list` | Serialized and deserialized via `json_serializer` and `json_deserializer`. |
| `DECIMAL` / `DECFLOAT` | `decimal.Decimal` | Exact arbitrary-precision decimal arithmetic. |
| `TIMESTAMP` / `DATE` | `datetime.datetime` / `datetime.date` | Native Db2 timestamp and date conversion. |
| `BLOB` / `VARBINARY` | `bytes` / `bytearray` | Binary payload storage. |
| `BOOLEAN` / `SMALLINT` | `bool` / `int` | Native Db2 `BOOLEAN` and `0`/`1` integer flags. |
| `VARCHAR(36)` / `CHAR(16) FOR BIT DATA` | `uuid.UUID` / `str` | UUID string and binary parameter coercion. |

- **Data-Change-Table Returning Syntax (`FINAL TABLE`)**: Db2 compiles `INSERT ... RETURNING` projections using `SELECT ... FROM FINAL TABLE (INSERT INTO ...)` syntax via SQLSpec's custom `db2` SQLGlot dialect, and supports standard `MERGE INTO` upserts.
- **Strict Connection Key Validation**: `Db2SyncConfig` and `Db2AsyncConfig` validate `connection_config` keys eagerly, raising `ImproperConfigurationError` if unknown aliases such as `host`, `username`, or `min_size` are passed instead of `hostname`, `user`, and `max_size`. `PydrdaSyncConfig` and `PydrdaAsyncConfig` use `host` (not `hostname`) and reject IBM CLI-only options such as `conn_options` and `read_only`.
- **pyDRDA Emulated Autocommit**: Because `pydrda` runs over manual-commit DRDA units of work, `PydrdaSyncConfig` and `PydrdaAsyncConfig` emulate `autocommit=True` by default outside explicit transactions and restore the configured autocommit baseline when a session exits.
- **Savepoint Cursor Retention**: Db2 closes open cursors on savepoint rollback unless `ON ROLLBACK RETAIN CURSORS` is specified; SQLSpec emits `SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS` and `RELEASE SAVEPOINT <name>` automatically.
- **Event Queue and ADK Stores**: Event queue stores (`Db2SyncEventQueueStore`, `Db2AsyncEventQueueStore`, `PydrdaSyncEventQueueStore`, and `PydrdaAsyncEventQueueStore`) claim rows with `FETCH FIRST n ROWS ONLY` and `WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA` so concurrent queue workers skip rows that are already claimed. ADK memory stores match text with `LOCATE(LOWER(?), LOWER(content_text)) > 0` for case-insensitive search.

## HADR Reader Pools

With `ibm_db` (`Db2SyncConfig` / `Db2AsyncConfig`), pass explicit HADR reader endpoints through `replicas=` with `read_only=True`. The adapter sets `SQL_ATTR_ACCESS_MODE=SQL_MODE_READ_ONLY` before it yields the socket. With `pydrda` (`PydrdaSyncConfig` / `PydrdaAsyncConfig`), pass reader endpoints through `replicas=` without CLI-only `read_only` or `conn_options` flags. Set up the reader database, role, and HADR rules on the server first.

SQLCODE `-817`, `-1773`, and `-1776` keep their mapped read-only or unavailable meaning. `derive_pool()` keeps tenant hooks and explicit Db2 options. See [Read Replicas](../learn/recipes/read-replicas.md) for group choice and primary fallback.

## See Also

- [Db2 API Reference](/reference/adapters/db2/)
- [pydrda API Reference](/reference/adapters/pydrda/)
- [IBM Db2 Dialect Reference](/reference/data-dictionary/dialects/db2/)
- [Apache Arrow ADBC Guide](adbc.md)
- [Arrow ODBC Guide](arrow-odbc.md)
