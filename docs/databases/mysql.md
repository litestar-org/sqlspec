# MySQL and MariaDB

SQLSpec provides four adapters for MySQL 8.0+ and MariaDB 10.5+ sharing unified error translation (`ER_DUP_ENTRY`, `ER_LOCK_DEADLOCK`, `ER_NO_REFERENCED_ROW_2`), catalog introspection, and bulk `LOAD DATA LOCAL INFILE` Arrow ingestion: `asyncmy`, `aiomysql`, `pymysql`, and `mysqlconnector`.

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| `AsyncmyConfig` | `sqlspec[asyncmy]` | Async (`asyncio`) | `asyncmy.Pool` (`minsize`, `maxsize`, `pool_recycle`) | High-throughput compiled `asyncio` services targeting MySQL 8.0+ or MariaDB 10.5+. |
| `AiomysqlConfig` | `sqlspec[aiomysql]` | Async (`asyncio`) | `aiomysql.Pool` (`minsize`, `maxsize`, `pool_recycle`) | Pure-Python `asyncio` services built over PyMySQL for PyPy or pure-Python runtimes. |
| `PyMysqlConfig` | `sqlspec[pymysql]` | Sync | `PyMysqlConnectionPool` (thread-local manager with `pool_recycle_seconds`, `health_check_interval`; inside an event loop each asyncio task holds its own connection) | Synchronous applications and Google Cloud SQL for MySQL (`enable_cloud_sql=True`). |
| `MysqlConnectorSyncConfig` / `MysqlConnectorAsyncConfig` | `sqlspec[mysql-connector]` | Sync & Async | `MySQLConnectionPool` (`pool_name`, `pool_size`, `pool_reset_session`) / native async sessions | Official Oracle MySQL Connector/Python supporting both sync pools and native async connections. |

## Installation & Quickstart

=== "uv"

    ```bash
    uv add "sqlspec[asyncmy]"
    # or: uv add "sqlspec[aiomysql]"
    # or: uv add "sqlspec[pymysql]"
    # or: uv add "sqlspec[mysql-connector]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[asyncmy]"
    # or: pip install "sqlspec[aiomysql]"
    # or: pip install "sqlspec[pymysql]"
    # or: pip install "sqlspec[mysql-connector]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[asyncmy]"
    # or: pdm add "sqlspec[aiomysql]"
    # or: pdm add "sqlspec[pymysql]"
    # or: pdm add "sqlspec[mysql-connector]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[asyncmy]"
    # or: poetry add "sqlspec[aiomysql]"
    # or: poetry add "sqlspec[pymysql]"
    # or: poetry add "sqlspec[mysql-connector]"
    ```

=== "Asyncmy (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.asyncmy import AsyncmyConfig

    spec = SQLSpec()
    config = spec.add_config(
        AsyncmyConfig(
            connection_config={
                "host": "localhost",
                "port": 3306,
                "user": "app",
                "password": "secret",
                "db": "app_db",
                "minsize": 2,
                "maxsize": 20,
            }
        )
    )
    ```

=== "Aiomysql (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.aiomysql import AiomysqlConfig

    spec = SQLSpec()
    config = spec.add_config(
        AiomysqlConfig(
            connection_config={
                "host": "localhost",
                "port": 3306,
                "user": "app",
                "password": "secret",
                "db": "app_db",
                "minsize": 2,
                "maxsize": 20,
            }
        )
    )
    ```

=== "PyMySQL (Sync)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.pymysql import PyMysqlConfig

    spec = SQLSpec()
    config = spec.add_config(
        PyMysqlConfig(
            connection_config={
                "host": "localhost",
                "port": 3306,
                "user": "app",
                "password": "secret",
                "database": "app_db",
                "charset": "utf8mb4",
                "pool_recycle_seconds": 3600,
                "health_check_interval": 30,
            }
        )
    )
    ```

=== "MySQL Connector (Sync & Async)"

    ```{ .python title="docs/examples/drivers/mysqlconnector_connection.py" }
    --8<-- "docs/examples/drivers/mysqlconnector_connection.py:example"
    ```

## Connection & Pool Configuration

Each MySQL/MariaDB adapter exposes connection, pool, and `driver_features` TypedDict schemas on its API reference page:

| Adapter | Connection & Pool Parameters | Driver Features | Pool Notes |
| --- | --- | --- | --- |
| `asyncmy` | [`AsyncmyConnectionParams`, `AsyncmyPoolParams`](/reference/adapters/asyncmy/#configuration-parameters) | `AsyncmyDriverFeatures` | Async `asyncmy.Pool` (`minsize`, `maxsize`, `pool_recycle`). |
| `aiomysql` | [`AiomysqlConnectionParams`, `AiomysqlPoolParams`](/reference/adapters/aiomysql/#configuration-parameters) | `AiomysqlDriverFeatures` | Async `aiomysql.Pool` (`minsize`, `maxsize`, `pool_recycle`). |
| `pymysql` | [`PyMysqlConnectionParams`, `PyMysqlPoolParams`](/reference/adapters/pymysql/#configuration-parameters) | `PyMysqlDriverFeatures` | Thread-local `PyMysqlConnectionPool` (`pool_recycle_seconds`, `health_check_interval`). |
| `mysqlconnector` | [`MysqlConnectorSyncConnectionParams`, `MysqlConnectorPoolParams`](/reference/adapters/mysqlconnector/#configuration-parameters) | `MysqlConnectorDriverFeatures` | Native `MySQLConnectionPool` (`pool_name`, `pool_size`, `pool_reset_session`). |

> [!NOTE]
> `PyMysqlConnectionPool` is a thread-local connection manager that recycles connections via `pool_recycle_seconds` and `health_check_interval`. Do not pass `minsize` or `maxsize` to `PyMysqlConfig`, as unknown keys are forwarded to `pymysql.connect()`.

## Session Reset on Release

Set `driver_features["reset_session_on_release"] = True` on `PyMysqlConfig`, `AiomysqlConfig`, or `AsyncmyConfig` to send `COM_RESET_CONNECTION` when a connection is released, which clears temporary tables, user variables, and session settings. `MysqlConnectorConfig` uses the driver's native `pool_reset_session`, which is already on by default. See [Session Reset on Release](../learn/configuration.md#session-reset-on-release).

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `JSON` | `dict` / `list` | Serialized and deserialized automatically via `json_serializer` and `json_deserializer`. |
| `TINYINT(1)` / `BOOLEAN` | `int` / `bool` | Python `bool` parameters bind as `1` / `0`; result columns return `int`. |
| `CHAR(36)` / `BINARY(16)` | `uuid.UUID` / `str` / `bytes` | Coerces Python `uuid.UUID` parameters to string or binary storage formats. |
| `DECIMAL` / `NUMERIC` | `decimal.Decimal` | Exact arbitrary-precision decimal arithmetic. |
| `DATETIME` / `TIMESTAMP` | `datetime.datetime` | Microsecond-precision timestamp handling (`DATETIME(6)`). |
| `BLOB` / `LONGBLOB` | `bytes` / `bytearray` | Binary payload storage. |

- **Upserts with ON DUPLICATE KEY UPDATE**: Build conflict-tolerant writes with `sql.insert("users").values(...).on_duplicate_key_update(...)`, which compiles to MySQL and MariaDB `ON DUPLICATE KEY UPDATE` syntax.
- **LAST_INSERT_ID() vs MariaDB RETURNING**: MariaDB 10.5+ supports `INSERT ... RETURNING` and `DELETE ... RETURNING` directly via `session.select(...)`. Standard MySQL does not support `RETURNING`, and SQLSpec captures `LAST_INSERT_ID()` into `result.last_inserted_id` and `result.rows_affected` on the returned `SQLResult`.
- **Placeholder Compilation and utf8mb4**: Write `:named` or `?` parameters in SQLSpec; all MySQL adapters compile placeholders to `%s` automatically while preserving literal `%` signs in `LIKE '100%'` expressions. Always use `utf8mb4` so 4-byte UTF-8 characters never truncate.
- **Multi-Statement Hardening on `aiomysql` and `asyncmy`**: Upstream `aiomysql` and `asyncmy` unconditionally enable `CLIENT.MULTI_STATEMENTS` during the MySQL handshake without exposing a disable keyword argument. By default, SQLSpec sends `COM_SET_OPTION` (`MYSQL_OPTION_MULTI_STATEMENTS_OFF`) once per physical connection (and re-applies it after `COM_RESET_CONNECTION`) so single-statement `execute()` calls reject stacked SQL; use `execute_script()` for explicit multi-statement execution or pass `connection_config={"client_flag": CLIENT.MULTI_STATEMENTS}` to opt in.
- **Implicit DDL Commits**: MySQL and MariaDB issue an implicit `COMMIT` before and after `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, and `TRUNCATE TABLE`. Keep schema migrations separate from transactional application tests that rely on rollback isolation.

## Read Replicas and GTID Waits

All four MySQL/MariaDB adapters accept reader endpoints through `replicas=`. Point them at MySQL Router, ProxySQL, an Aurora/RDS reader endpoint, or a server you already replicate. `True` is rejected because it cannot identify that endpoint.

Derived reader configs run `SET SESSION TRANSACTION READ ONLY` after establishing each physical connection without modifying `init_command`. Pass `read_only=False` explicitly to opt out. Alias overrides replace inherited values, and connection hooks remain attached. `mysql-connector` readers get a distinct pool name and default `pool_reset_session=False` (re-applying session setup on checkout if `pool_reset_session=True`), so reset does not erase their read-only state.

`wait_for_gtid_set(gtid_set, timeout=2.0, mariadb=False)` returns whether the requested position is applied. It binds the GTID and timeout to `WAIT_FOR_EXECUTED_GTID_SET`; `mariadb=True` selects `MASTER_GTID_WAIT`. Await it on async drivers. Empty GTIDs, negative or nonfinite timeouts, and boolean timeout values fail before a query. Keep a positive timeout for a bounded MySQL wait: MySQL treats `0` as unlimited, while MariaDB treats `0` as a nonblocking check.

Errnos `1792`, `1836`, and SQLSTATE `25006` map to `ReadOnlyTransactionError`. Errno `1290` does so only if its message names read-only mode; another option error keeps its existing category. See [Replica Operations](../learn/recipes/read-replicas-operations.md).

## See Also

- [AsyncMy API Reference](/reference/adapters/asyncmy/)
- [AioMySQL API Reference](/reference/adapters/aiomysql/)
- [PyMySQL API Reference](/reference/adapters/pymysql/)
- [MySQL Connector API Reference](/reference/adapters/mysqlconnector/)
- [MySQL Dialect Reference](/reference/data-dictionary/dialects/mysql/)
- [MariaDB Dialect Reference](/reference/data-dictionary/dialects/mariadb/)
