<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-inline-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/banner-inline-light.svg">
  <img alt="SQLSpec" src="docs/assets/banner-inline-light.svg" width="520">
</picture>

<p><strong>SQL-first database execution for Python across synchronous and asynchronous database adapters.</strong></p>

[![PyPI](https://img.shields.io/pypi/v/sqlspec)](https://pypi.org/project/sqlspec/)
[![Python](https://img.shields.io/pypi/pyversions/sqlspec)](https://pypi.org/project/sqlspec/)
[![License](https://img.shields.io/pypi/l/sqlspec)](https://github.com/litestar-org/sqlspec/blob/main/LICENSE)
[![Docs](https://img.shields.io/badge/docs-sqlspec.dev-1d4ed8)](https://sqlspec.dev/)

[Documentation](https://sqlspec.dev/) · [Quickstart](https://sqlspec.dev/learn/quickstart/) · [Databases](https://sqlspec.dev/databases/) · [Integrations](https://sqlspec.dev/integrations/) · [Playground](https://sqlspec.dev/playground/) · [Discord](https://discord.gg/litestar)

</div>

Write plain SQL, load named queries from `.sql` files, or build dialect-portable statements with SQLGlot across 27 sync and async Python drivers. SQLSpec handles parameter compilation, statement caching, migrations, Apache Arrow streaming, and typed row mapping without an ORM.

## Quickstart

```bash
pip install sqlspec
```

SQLSpec works out of the box with Python's built-in SQLite driver:

```python
from dataclasses import dataclass

from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig


@dataclass
class User:
    id: int
    name: str
    points: int


spec = SQLSpec()
config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))

with spec.provide_session(config) as session:
    session.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, points INTEGER)"
    )
    session.execute(
        "INSERT INTO users (name, points) VALUES (:name, :points)",
        name="Ada",
        points=42,
    )
    user = session.select_one(
        "SELECT id, name, points FROM users WHERE name = :name",
        name="Ada",
        schema_type=User,
    )
```

To target PostgreSQL, DuckDB, Oracle, MySQL, SQL Server, Snowflake, BigQuery, or another backend, install its driver extra and swap `SqliteConfig` for that adapter's config class. Your query calls stay the same.

## Highlights

- Consistent sync and `asyncio` session API (`execute`, `select`, `select_one`, `select_value`, `execute_many`, `select_stream`, and transactions) across every driver.
- Portable parameter binding and cached SQLGlot compilation across `:named`, `$1`, `@param`, and `?` styles.
- Named `.sql` files via `SQLFileLoader` and a fluent query builder (`sql.select`, `sql.insert`, `sql.update`, `sql.delete`, `sql.merge`).
- Direct row mapping into `dataclass`, `TypedDict`, `msgspec.Struct`, `Pydantic`, or `attrs` models.
- Apache Arrow, Polars, and pandas streaming plus object-storage pipelines with `obstore` and `fsspec`.
- Built-in schema migrations, read-replica routing, multi-tenancy helpers, and mypyc-compiled hot paths.

## Supported Databases and Ecosystem

| Area | Supported Targets |
| --- | --- |
| [Relational Databases](https://sqlspec.dev/databases/) | PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`, `pg8000`), CockroachDB, SQLite (`sqlite3`, `aiosqlite`), MySQL and MariaDB (`asyncmy`, `aiomysql`, `pymysql`, `mysql-connector-python`), Oracle (`oracledb`), SQL Server (`mssql-python`, `pymssql`), SAP ASE, SAP SQL Anywhere, IBM Db2 (`ibm_db`, `pydrda`), Cloud Spanner |
| [Analytics and Warehouses](https://sqlspec.dev/databases/) | DuckDB, BigQuery, Snowflake, Databricks, Teradata Vantage |
| [Universal Arrow Drivers](https://sqlspec.dev/databases/adbc/) | Arrow ADBC (`adbc-driver-manager`), Arrow ODBC (`arrow-odbc`) |
| [Web Frameworks and Events](https://sqlspec.dev/integrations/) | Litestar, FastAPI, Starlette, Flask, Sanic, durable database Events |
| [Data and Observability](https://sqlspec.dev/learn/arrow-analytics/) | Apache Arrow, Polars, pandas, Parquet, `obstore`, `fsspec`, OpenTelemetry, Prometheus |

## Learn More

- [Quickstart and Tutorials](https://sqlspec.dev/learn/quickstart/)
- [Database Adapters and Extras](https://sqlspec.dev/databases/)
- [Framework Integrations](https://sqlspec.dev/integrations/)
- [Interactive Browser Playground](https://sqlspec.dev/playground/)
- [API Reference](https://sqlspec.dev/reference/)

Requires Python 3.11+.

## Contributing and License

Contributions are welcome. See the [Contributing Guide](https://sqlspec.dev/contributing/) for local setup and checks. Released under the [MIT License](https://github.com/litestar-org/sqlspec/blob/main/LICENSE).
