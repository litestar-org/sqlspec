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

[Documentation](https://sqlspec.dev/) · [Quickstart](https://sqlspec.dev/learn/quickstart/) · [Databases](https://sqlspec.dev/databases/) · [Integrations](https://sqlspec.dev/integrations/) · [Playground](https://sqlspec.dev/playground/) · [API Reference](https://sqlspec.dev/reference/)

</div>

SQLSpec provides unified synchronous and asynchronous session APIs, SQLGlot-backed parameter compilation, statement caching, schema migrations, Apache Arrow streaming, and typed row mapping without an ORM. Write plain SQL strings, load named statements from `.sql` files, or compose dialect-portable queries programmatically while keeping full control over your SQL and underlying driver.

## Install

```bash
uv add sqlspec
```

Python's built-in SQLite driver needs no extra packages. For other setups, see
[Database Adapters](https://sqlspec.dev/databases/) and
[Integrations](https://sqlspec.dev/integrations/).

## Quickstart

```python
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))

with spec.provide_session(config) as session:
    session.execute(
        """
        CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name TEXT,
            points INTEGER
        )
        """
    )
    session.execute(
        """
        INSERT INTO users (name, points)
        VALUES (:name, :points)
        """,
        name="Ada",
        points=42,
    )
    count = session.select_value("SELECT COUNT(*) FROM users", value_type=int)
    row = session.select_one(
        """
        SELECT id, name, points
        FROM users
        WHERE name = :name
        """,
        name="Ada",
    )
```

For typed model results, see [Schema Mapping](https://sqlspec.dev/learn/schema-mapping/).

## Works With

### Databases

<div align="center">
<table>
  <tr>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/postgres/"><img src="docs/assets/logos/databases/postgresql.svg" alt="PostgreSQL" width="40" height="40"><br><sub>PostgreSQL</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/cockroachdb/"><img src="docs/assets/logos/databases/cockroachdb.svg" alt="CockroachDB" width="40" height="40"><br><sub>CockroachDB</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/sqlite/"><img src="docs/assets/logos/databases/sqlite.svg" alt="SQLite" width="40" height="40"><br><sub>SQLite</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/mysql/"><img src="docs/assets/logos/databases/mysql.svg" alt="MySQL" width="40" height="40"><br><sub>MySQL</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/mysql/"><img src="docs/assets/logos/databases/mariadb.svg" alt="MariaDB" width="40" height="40"><br><sub>MariaDB</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/oracledb/"><img src="docs/assets/logos/databases/oracle.svg" alt="Oracle" width="40" height="40"><br><sub>Oracle</sub></a></td>
  </tr>
  <tr>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/mssql/"><img src="docs/assets/logos/databases/mssql.svg" alt="SQL Server" width="40" height="40"><br><sub>SQL Server</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/sybase/"><img src="docs/assets/logos/databases/sybase.svg" alt="Sybase ASE" width="40" height="40"><br><sub>Sybase ASE</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/sqlanywhere/"><img src="docs/assets/logos/databases/sqlanywhere.svg" alt="SQL Anywhere" width="40" height="40"><br><sub>SQL Anywhere</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/teradata/"><img src="docs/assets/logos/databases/teradata.svg" alt="Teradata Vantage" width="40" height="40"><br><sub>Teradata</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/db2/"><img src="docs/assets/logos/databases/db2.svg" alt="IBM Db2" width="40" height="40"><br><sub>IBM Db2</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/duckdb/"><img src="docs/assets/logos/databases/duckdb.svg" alt="DuckDB" width="40" height="40"><br><sub>DuckDB</sub></a></td>
  </tr>
  <tr>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/snowflake/"><img src="docs/assets/logos/databases/snowflake.svg" alt="Snowflake" width="40" height="40"><br><sub>Snowflake</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/databricks/"><img src="docs/assets/logos/databases/databricks.svg" alt="Databricks" width="40" height="40"><br><sub>Databricks</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/bigquery/"><img src="docs/assets/logos/databases/bigquery.svg" alt="BigQuery" width="40" height="40"><br><sub>BigQuery</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/spanner/"><img src="docs/assets/logos/databases/spanner.svg" alt="Cloud Spanner" width="40" height="40"><br><sub>Cloud Spanner</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/adbc/"><img src="docs/assets/logos/databases/adbc.svg" alt="ADBC" width="40" height="40"><br><sub>ADBC</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/databases/arrow-odbc/"><img src="docs/assets/logos/databases/arrow-odbc.svg" alt="Arrow ODBC" width="40" height="40"><br><sub>Arrow ODBC</sub></a></td>
  </tr>
</table>
</div>

### Frameworks, AI & Observability

<div align="center">
<table>
  <tr>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/litestar/"><img src="docs/assets/logos/frameworks/litestar.svg" alt="Litestar" width="40" height="40"><br><sub>Litestar</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/fastapi/"><img src="docs/assets/logos/frameworks/fastapi.svg" alt="FastAPI" width="40" height="40"><br><sub>FastAPI</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/starlette/"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/assets/logos/frameworks/starlette-light.svg"><source media="(prefers-color-scheme: light)" srcset="docs/assets/logos/frameworks/starlette-dark.svg"><img src="docs/assets/logos/frameworks/starlette-dark.svg" alt="Starlette" width="40" height="40"></picture><br><sub>Starlette</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/flask/"><img src="docs/assets/logos/frameworks/flask.svg" alt="Flask" width="40" height="40"><br><sub>Flask</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/sanic/"><img src="docs/assets/logos/frameworks/sanic.svg" alt="Sanic" width="40" height="40"><br><sub>Sanic</sub></a></td>
  </tr>
  <tr>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/dishka/"><img src="docs/assets/logos/frameworks/dishka.svg" alt="Dishka" width="40" height="40"><br><sub>Dishka</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/adk/"><img src="docs/assets/logos/frameworks/google-adk.svg" alt="Google ADK" width="40" height="40"><br><sub>Google ADK</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/integrations/events/"><img src="docs/assets/logos/frameworks/events.svg" alt="Events" width="40" height="40"><br><sub>Events</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/learn/observability/"><img src="docs/assets/logos/observability/opentelemetry.svg" alt="OpenTelemetry" width="40" height="40"><br><sub>OpenTelemetry</sub></a></td>
    <td align="center" width="144"><a href="https://sqlspec.dev/learn/observability/"><img src="docs/assets/logos/observability/prometheus.svg" alt="Prometheus" width="40" height="40"><br><sub>Prometheus</sub></a></td>
  </tr>
</table>
</div>

### Analytics & Storage

<div align="center">
<table>
  <tr>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/apache-arrow.svg" alt="Apache Arrow" width="40" height="40"><br><sub>Apache Arrow</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/polars.svg" alt="Polars" width="40" height="40"><br><sub>Polars</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/pandas.svg" alt="pandas" width="40" height="40"><br><sub>pandas</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/parquet.svg" alt="Parquet" width="40" height="40"><br><sub>Parquet</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/obstore.svg" alt="Obstore" width="40" height="40"><br><sub>Obstore</sub></a></td>
    <td align="center" width="120"><a href="https://sqlspec.dev/learn/arrow-and-storage/"><img src="docs/assets/logos/storage/fsspec.svg" alt="fsspec" width="40" height="40"><br><sub>fsspec</sub></a></td>
  </tr>
</table>
</div>

<sub>Ecosystem icons are self-hosted open-source SVGs; see [logo attribution](docs/assets/logos/ATTRIBUTION.txt).</sub>

## Architecture

<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/diagrams/execution-architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/diagrams/execution-architecture-light.svg">
  <img alt="SQLSpec execution architecture" src="docs/assets/diagrams/execution-architecture-light.svg" width="840">
</picture>
</div>

## Capabilities

| Area | Overview |
| --- | --- |
| **Unified Execution** | Consistent `execute`, `select`, `select_one`, `select_one_or_none`, `select_value`, `execute_many`, `select_stream`, and transaction APIs across sync and `asyncio` drivers. |
| **Database Adapters** | PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`, `pg8000`), CockroachDB (`cockroach_asyncpg`, `cockroach_psycopg`), SQLite (`sqlite3`, `aiosqlite`), MySQL & MariaDB (`asyncmy`, `aiomysql`, `pymysql`, `mysql-connector-python`), Oracle (`oracledb`), SQL Server (`mssql-python`, `pymssql`), Sybase ASE (`pymssql`), SAP SQL Anywhere (`sqlanydb`), Teradata Vantage (`teradatasql`), IBM Db2 (`ibm_db`, `pydrda`), DuckDB (`duckdb`), Snowflake (`snowflake-connector-python`), Databricks (`databricks-sql-connector`), BigQuery (`google-cloud-bigquery`), Cloud Spanner (`google-cloud-spanner`), ADBC (`adbc-driver-manager`), and Arrow ODBC (`arrow-odbc`). |
| **SQL Files & Builder** | Load named queries from `.sql` files via `SQLFileLoader` or build statements with `sql.select`, `sql.insert`, `sql.update`, `sql.delete`, and `sql.merge` with cached AST compilation. |
| **Typed Rows & Arrow** | Project rows into `msgspec.Struct`, `Pydantic`, `dataclass`, `TypedDict`, or `attrs` models, or stream `pyarrow`, `polars`, and `pandas` datasets across local, `fsspec`, and `obstore` backends. |
| **Integrations & Ops** | First-party plugins and stores for Litestar, Google ADK, FastAPI, Starlette, Flask, Sanic, Dishka, and Events, plus OpenTelemetry spans, Prometheus metrics, and CLI migrations. |

## Documentation

- **[Learn & Quickstart](https://sqlspec.dev/learn/quickstart/)** — progressive tutorials, query patterns, migrations, and production recipes.
- **[Database Adapters](https://sqlspec.dev/databases/)** — capability matrix, driver installation extras, pool configuration, and dialect notes.
- **[Framework & AI Integrations](https://sqlspec.dev/integrations/)** — Litestar, Google ADK, Events, FastAPI, Starlette, Flask, Sanic, and Dishka guides.
- **[Interactive Playground](https://sqlspec.dev/playground/)** — zero-install browser SQLite environment powered by Pyodide WebAssembly.
- **[API Reference](https://sqlspec.dev/reference/)** — class, configuration, driver, builder, and CLI reference documentation.

## Reference Applications

- **[postgres-vertexai-demo](https://github.com/cofin/postgres-vertexai-demo)** — PostgreSQL `pgvector` semantic search and real-time chat with Litestar and Google ADK.
- **[oracledb-vertexai-demo](https://github.com/cofin/oracledb-vertexai-demo)** — Oracle vector search with HNSW indexes, Litestar, and Google ADK.

## Contributing & License

Contributions are welcome; see the [Contributing Guide](https://sqlspec.dev/contributing/) for local setup and adapter guidelines. Released under the [MIT License](LICENSE).
