# PostgreSQL and AlloyDB Overview

SQLSpec provides four dedicated PostgreSQL adapters—[`asyncpg`](asyncpg.md), [`psycopg`](psycopg.md), [`psqlpy`](psqlpy.md), and [`pg8000`](pg8000.md)—plus columnar [`adbc`](../adbc.md) and [`arrow_odbc`](../arrow-odbc.md) bridges. For distributed CockroachDB clusters, see the standalone [CockroachDB](../cockroachdb.md) guide. All four PostgreSQL adapters share catalog reflection and vector/BM25 search extensions; `asyncpg`, `psycopg`, and `psqlpy` also provide `LISTEN/NOTIFY` event hubs while `pg8000` uses `poll_queue`.

## Overview & Capabilities

| Adapter Config | Driver Extra | Execution | Pool Architecture | Best For |
| --- | --- | --- | --- | --- |
| [`AsyncpgConfig`](asyncpg.md) | `sqlspec[asyncpg]` | Async | `asyncpg.Pool` (binary protocol) | Lowest-latency pure `asyncio` OLTP services using PostgreSQL's binary wire protocol. |
| [`PsycopgAsyncConfig` / `PsycopgSyncConfig`](psycopg.md) | `sqlspec[psycopg]` | Sync & Async | `psycopg_pool` (`ConnectionPool` / `AsyncConnectionPool` / `NullConnectionPool`) | Services mixing sync and `asyncio` pools, libpq parity, serverless `NullConnectionPool`, or streaming `COPY`. |
| [`PsqlpyConfig`](psqlpy.md) | `sqlspec[psqlpy]` | Async | Rust Tokio `ConnectionPool` | High-concurrency `asyncio` workloads that benefit from a Rust connection pool and native `PgVector` bindings. |
| [`Pg8000Config`](pg8000.md) | `sqlspec[pg8000]` | Sync | `Pg8000ConnectionPool` | Pure-Python `libpq`-free runtimes, Google Cloud SQL Python Connector, and AlloyDB Python Connector. |

For Google Cloud Managed Databases, add `sqlspec[cloud-sql]` (`cloud-sql-python-connector`) or `sqlspec[alloydb]` (`google-cloud-alloydb-connector`).

## Installation & Quickstart

Install the driver you chose using its guide: [asyncpg](asyncpg.md#installation-quickstart),
[psycopg](psycopg.md#installation-quickstart), [psqlpy](psqlpy.md#installation-quickstart), or [pg8000](pg8000.md#installation-quickstart).

=== "asyncpg (Async)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    spec = SQLSpec()
    config = spec.add_config(
        AsyncpgConfig(
            connection_config={
                "dsn": "postgresql://app:secret@localhost:5432/prod",
                "min_size": 2,
                "max_size": 20,
            }
        )
    )
    ```

=== "psycopg (Async or Sync)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.psycopg import PsycopgAsyncConfig

    spec = SQLSpec()
    config = spec.add_config(
        PsycopgAsyncConfig(
            connection_config={
                "conninfo": "postgresql://app:secret@localhost:5432/prod",
                "min_size": 2,
                "max_size": 20,
            }
        )
    )
    ```

=== "psqlpy (Async Rust)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.psqlpy import PsqlpyConfig

    spec = SQLSpec()
    config = spec.add_config(
        PsqlpyConfig(
            connection_config={
                "dsn": "postgresql://app:secret@localhost:5432/prod",
                "max_db_pool_size": 20,
            }
        )
    )
    ```

=== "pg8000 (Sync Pure-Python)"

    ```python
    from sqlspec import SQLSpec
    from sqlspec.adapters.pg8000 import Pg8000Config

    spec = SQLSpec()
    config = spec.add_config(
        Pg8000Config(
            connection_config={
                "dsn": "postgresql://app:secret@localhost:5432/prod",
                "max_size": 10,
            }
        )
    )
    ```

## Connection & Pool Configuration

All four PostgreSQL adapters separate connection/pool parameters (`connection_config`) from SQLSpec runtime capabilities (`driver_features`):

| Setting | Location | Type | Description |
| --- | --- | --- | --- |
| `auth_token_provider` | `connection_config` | `Callable[[], str or Awaitable[str]]` | Sync or async callable invoked on connection creation to mint short-lived IAM authentication tokens (Google Cloud SQL IAM, AlloyDB IAM, AWS RDS IAM, Azure AD) without restarting pools. |
| `pooler_mode` | `driver_features` | `"session" or "transaction" or "statement"` | Disables protocol-level prepared statement caching automatically in `"transaction"` and `"statement"` modes (PgBouncer, Supavisor, Odyssey). |
| `direct_dsn` | `driver_features` | `str` | Unpooled PostgreSQL DSN used by `config.derive_direct_config()` so DDL migrations and `ListenerHub` (`LISTEN/NOTIFY`) bypass transaction poolers. |
| `enable_alloydb_columnar` | `driver_features` | `bool` | Enables `google_columnar_engine.enable_columnar_scan = 'on'` on Google Cloud AlloyDB connections or transaction-locally via `SET LOCAL`. |
| `enable_pgvector` | `driver_features` | `bool` | Registers `pgvector` distance operators (`<->`, `<=>`, `<#>`) and vector codecs when available. |
| `enable_paradedb` | `driver_features` | `bool` | Enables ParadeDB `pg_search` BM25 (`@@@`) operators and hybrid search SQL generation. |
| `enable_pg_textsearch` | `driver_features` | `bool` | Enables PostgreSQL `pg_textsearch` full-text search extensions in ADK memory stores. |
| `json_serializer` / `json_deserializer` | `driver_features` | `Callable` | Customizes `json` and `jsonb` wire encoding (defaults to SQLSpec's centralized `msgspec` serializers). |

### Cloud IAM Authentication with auth_token_provider

Pass `auth_token_provider` inside `connection_config` on `AsyncpgConfig`, `PsycopgSyncConfig`, `PsycopgAsyncConfig`, `PsqlpyConfig`, or `Pg8000Config` to inject rotating IAM tokens on every new physical connection:

```python
from sqlspec.adapters.asyncpg import AsyncpgConfig


async def mint_iam_token() -> str:
    return "short-lived-iam-token"


config = AsyncpgConfig(
    connection_config={
        "host": "10.0.0.5",
        "port": 5432,
        "user": "app-sa@project.iam",
        "database": "prod",
        "auth_token_provider": mint_iam_token,
    }
)
```

### Running Behind PgBouncer (pooler_mode and direct_dsn)

Transaction-mode poolers multiplex backend server connections across clients after each transaction commits, breaking session-scoped prepared statements, session-level locks, and `LISTEN/NOTIFY` channels. Configure `pooler_mode="transaction"` alongside `direct_dsn`:

```python
from sqlspec.adapters.asyncpg import AsyncpgConfig

config = AsyncpgConfig(
    connection_config={
        "dsn": "postgresql://app:secret@pgbouncer:6432/prod",
        "min_size": 5,
        "max_size": 25,
    },
    driver_features={
        "pooler_mode": "transaction",
        "direct_dsn": "postgresql://app:secret@postgres-primary:5432/prod",
    },
)
```

With both settings active, HTTP traffic uses PgBouncer safely without prepared-statement collisions while `sqlspec upgrade` and `EventChannel` `LISTEN/NOTIFY` route through `config.derive_direct_config()`.

## Session Reset on Release

Set `driver_features["reset_session_on_release"] = True` on the asyncpg, psycopg, psqlpy, pg8000, and CockroachDB configs to clear temporary tables, session settings, session-level locks, and listeners when a connection returns to the pool. See [Session Reset on Release](../../learn/configuration.md#session-reset-on-release).

## Type Mappings & Dialect Notes

| Database Type | Python Type | Notes / Feature Flag |
| --- | --- | --- |
| `JSON` / `JSONB` | `dict` / `list` | Encoded and decoded automatically via `json_serializer` and `json_deserializer` (`msgspec` by default). |
| `UUID` | `uuid.UUID` / `str` | Native binary/text UUID coercion across all four PostgreSQL drivers. |
| `VECTOR` (`pgvector`) | `list[float]` / `numpy.ndarray` | Enabled automatically when `enable_pgvector=True` and `pgvector` is installed (`PgVector` native in `psqlpy`). |
| `ARRAY` | `list[T]` | Native PostgreSQL multi-dimensional and typed array binding. |
| `TSRANGE` / `TSTZRANGE` / `DATERANGE` | `Range` / `tuple` | Native range codecs on `asyncpg` and `psycopg`. |
| `BYTEA` | `bytes` / `bytearray` | Binary wire transport without hex-encoding overhead. |
| `NUMERIC` / `DECIMAL` | `decimal.Decimal` | Exact arbitrary-precision decimal arithmetic. |

- **Parameter Translation**: Write `:named` parameters in SQL or `.sql` files; SQLSpec compiles them to `$1, $2` for `asyncpg`/`psqlpy` and `%s` / `%(name)s` for `psycopg` and `pg8000` while preserving PostgreSQL `::type` casts.
- **JSONB Key Existence Operator**: Prefer `jsonb_exists(payload, :key)` or named `:key` placeholders when checking key existence so `?` is never ambiguous with positional qmark parameter styles.
- **Exception Hierarchy**: SQLSTATE codes `23505`, `23503`, `23502`, `23514`, `40P01`, `40001`, and `42501` map consistently to `UniqueViolationError`, `ForeignKeyViolationError`, `NotNullViolationError`, `CheckViolationError`, `DeadlockError`, `SerializationConflictError`, and `PermissionDeniedError`. `57014` (query canceled) maps to `QueryTimeoutError` when the server reports a statement timeout and to `OperationCancelledError` otherwise.

## See Also

- [PostgreSQL — asyncpg Guide](asyncpg.md)
- [PostgreSQL — psycopg Guide](psycopg.md)
- [PostgreSQL — psqlpy Guide](psqlpy.md)
- [PostgreSQL — pg8000 Guide](pg8000.md)
- [AsyncPG API Reference](/reference/adapters/asyncpg/)
- [Psycopg API Reference](/reference/adapters/psycopg/)
- [Psqlpy API Reference](/reference/adapters/psqlpy/)
- [pg8000 API Reference](/reference/adapters/pg8000/)
- [PostgreSQL & ParadeDB Dialect Reference](/reference/data-dictionary/dialects/postgres/)
