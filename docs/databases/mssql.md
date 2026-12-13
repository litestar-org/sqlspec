# Microsoft SQL Server

SQLSpec provides two synchronous Microsoft SQL Server and Azure SQL adapters—`sqlspec.adapters.mssql_python` (`MssqlPythonConfig`) and `sqlspec.adapters.pymssql` (`PymssqlConfig`)—plus zero-copy columnar ODBC streaming via [`arrow_odbc`](arrow-odbc.md).

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| `MssqlPythonConfig` | `sqlspec[mssql-python]` | Sync | `MssqlPythonConnectionPool` (`pool_size`, `pool_idle_timeout`, `pool_enabled`) | Official Microsoft driver with Azure Entra ID (`ActiveDirectoryDefault`) auth and native Arrow `BulkCopy` ingestion. |
| `PymssqlConfig` | `sqlspec[pymssql]` | Sync | `PymssqlConnectionPool` (thread-local manager with `pool_recycle_seconds`, `health_check_interval`; inside an event loop each asyncio task holds its own connection) | Lightweight FreeTDS-based synchronous driver for classic SQL authentication and portable Linux containers. |

## Installation & Quickstart

=== "uv"

    ```bash
    uv add "sqlspec[mssql-python]"
    # or: uv add "sqlspec[pymssql]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[mssql-python]"
    # or: pip install "sqlspec[pymssql]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[mssql-python]"
    # or: pdm add "sqlspec[pymssql]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[mssql-python]"
    # or: poetry add "sqlspec[pymssql]"
    ```

=== "mssql-python (Sync)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.mssql_python import MssqlPythonConfig

    spec = SQLSpec()
    config = spec.add_config(
        MssqlPythonConfig(
            connection_config={
                "server": "localhost",
                "port": 1433,
                "database": "app_db",
                "user": "sa",
                "password": "StrongPassword123",
                "encrypt": "mandatory",
                "trust_server_certificate": True,
                "pool_size": 10,
            }
        )
    )
    ```

=== "pymssql (Sync)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.pymssql import PymssqlConfig

    spec = SQLSpec()
    config = spec.add_config(
        PymssqlConfig(
            connection_config={
                "server": "localhost",
                "port": 1433,
                "user": "sa",
                "password": "StrongPassword123",
                "database": "app_db",
                "encryption": "request",
                "pool_recycle_seconds": 3600,
                "health_check_interval": 30,
            }
        )
    )
    ```

## Connection & Pool Configuration

- **mssql-python**: Pass `MssqlPythonConnectionParams` and `MssqlPythonPoolParams` in `connection_config` and `MssqlPythonDriverFeatures` in `driver_features`. See [mssql-python Configuration & Parameters](/reference/adapters/mssql-python/#configuration-parameters).
- **pymssql**: Pass `PymssqlConnectionParams` in `connection_config` and `PymssqlDriverFeatures` in `driver_features`. See [pymssql Configuration & Parameters](/reference/adapters/pymssql/#configuration-parameters).

> [!NOTE]
> `PymssqlConnectionPool` is a thread-local connection manager that recycles connections via `pool_recycle_seconds` and `health_check_interval` on `PymssqlConnectionParams`. Do not pass `pool_min_size` or `pool_max_size` to `PymssqlConfig`, as unknown keys are forwarded to `pymssql.connect()`.

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `NVARCHAR(MAX)` (JSON) | `dict` / `list` | Serialized and deserialized via `json_serializer` and `json_deserializer`; works with SQL Server `JSON_VALUE` and `OPENJSON`. |
| `UNIQUEIDENTIFIER` | `uuid.UUID` / `str` | Native T-SQL GUID column type (`NEWID()` / `NEWSEQUENTIALID()`). |
| `DATETIME2` / `DATETIMEOFFSET` | `datetime.datetime` | High-precision 100ns timestamp and timezone-aware offset storage. |
| `DECIMAL` / `MONEY` | `decimal.Decimal` | Exact arbitrary-precision decimal and currency values. |
| `VARBINARY(MAX)` | `bytes` / `bytearray` | Binary payload storage. |
| `BIT` | `bool` / `int` | T-SQL boolean flag (`0` / `1`). |

- **`.returning()` Renders `OUTPUT`**: Builders qualify unqualified columns, columns named with the target table, and `*`. Insert and update read from `INSERTED`, so an update returns post-update values. Delete reads from `DELETED`. Write `DELETED.col` on an update to return the previous value, and use a `FROM` alias such as `s.col` to return a source column. Subqueries raise `SQLBuilderError`. Raw `SQL` statements run as written, so include the `INSERTED` or `DELETED` prefix yourself.
- **`OUTPUT` and Triggers**: SQL Server rejects `OUTPUT` without `INTO` when the target table has an enabled trigger (Msg 334), and builders do not render `INTO`. For those tables, run raw `SQL` with `OUTPUT ... INTO @table_variable` followed by a `SELECT`.
- **MERGE Upserts**: Build atomic SQL Server upserts with `sql.merge(dialect="tsql").into(...)` (`WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`).
- **Streaming Arrow BulkCopy on mssql-python**: `session.load_from_arrow(table, source)` streams `pyarrow.Table`, `RecordBatch`, or `RecordBatchReader` batches directly through `mssql_python`'s native TDS `bulkcopy` engine without materializing intermediate Python dicts.
- **T-SQL Pagination Requires ORDER BY**: SQL Server's `OFFSET ... ROWS FETCH NEXT ... ROWS ONLY` syntax requires an explicit `ORDER BY` clause. Always attach `.order_by(...)` or `OrderByFilter` when using `LimitOffsetFilter` on `tsql`.

## Always On Availability Group Read Replicas

`MssqlPythonConfig(replicas=True)` derives a reader with `application_intent="ReadOnly"` and `multi_subnet_failover=True`. `PymssqlConfig(replicas=True)` uses native `read_only=True`. Both need a nonempty `database`. Set up a readable secondary and routing rules on the listener and server first.

Pass explicit reader configs or endpoint overrides when one listener is not enough. Derived readers keep tenant hooks and native pool ownership. SQL Server errors `3906`, `3908`, and `978` map to `ReadOnlyTransactionError`; `976` maps to `ReplicaUnavailableError`. See [Read Replicas](../learn/recipes/read-replicas.md).

## See Also

- [MSSQL Python API Reference](/reference/adapters/mssql-python/)
- [PyMSSQL API Reference](/reference/adapters/pymssql/)
- [SQL Server Dialect Reference](/reference/data-dictionary/dialects/mssql/)
- [Arrow ODBC Guide](arrow-odbc.md)
