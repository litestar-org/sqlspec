---
title: SQLSpec
hide:
  - navigation
  - toc
---

<h1 id="sqlspec" class="sqlspec-sr-only">SQLSpec</h1>

<div class="sqlspec-hero">
  <div class="sqlspec-hero-lockup">
    <img class="sqlspec-hero-logo" src="assets/logo.svg" alt="SQLSpec Logo" width="72" height="72" />
    <div class="sqlspec-hero-divider" aria-hidden="true"></div>
    <span class="sqlspec-brand-text">SQLSpec</span>
  </div>
  <p class="sqlspec-hero-lead">
    SQL-first database execution for Python across synchronous and asynchronous database adapters. Write raw SQL, load named statements from <code>.sql</code> files, or compose dialect-portable queries with SQLGlot while SQLSpec handles parameter compilation, statement caching, migrations, Apache Arrow streaming, and typed row mapping.
  </p>
  <div class="sqlspec-hero-actions">
    <a class="sqlspec-cta sqlspec-cta--primary" href="learn/quickstart/">Get Started</a>
    <a class="sqlspec-cta" href="playground/">Interactive Playground</a>
    <a class="sqlspec-cta" href="databases/">Database Adapters</a>
  </div>
</div>

## Install

Install `sqlspec` to start querying with Python's built-in SQLite driver:

=== "uv"

    ```bash
    uv add sqlspec
    ```

=== "pip"

    ```bash
    pip install sqlspec
    ```

=== "pdm"

    ```bash
    pdm add sqlspec
    ```

=== "poetry"

    ```bash
    poetry add sqlspec
    ```

For other databases or framework plugins, follow the setup instructions in
[Databases](databases/index.md) or [Integrations](integrations/index.md).

## First Query

Register an adapter configuration on `SQLSpec`, open a managed session, execute parameterized SQL, and read dictionary or typed model rows:

```python
--8<-- "docs/examples/quickstart/first_query.py:example"
```

Run live SQLite queries directly in your browser in the [Interactive Playground](playground.md).

## Works With

=== "Databases"

    <div class="sqlspec-logo-grid">
      <a class="sqlspec-logo-card" href="databases/postgres/">
        <img src="assets/logos/databases/postgresql.svg" alt="PostgreSQL" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">PostgreSQL</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/cockroachdb/">
        <img src="assets/logos/databases/cockroachdb.svg" alt="CockroachDB" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">CockroachDB</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sqlite/">
        <img src="assets/logos/databases/sqlite.svg" alt="SQLite" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">SQLite</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mysql/">
        <img src="assets/logos/databases/mysql.svg" alt="MySQL" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">MySQL</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mysql/">
        <img src="assets/logos/databases/mariadb.svg" alt="MariaDB" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">MariaDB</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/oracledb/">
        <img src="assets/logos/databases/oracle.svg" alt="Oracle" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Oracle</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mssql/">
        <img src="assets/logos/databases/mssql.svg" alt="SQL Server" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">SQL Server</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sybase/">
        <img src="assets/logos/databases/sybase.svg" alt="Sybase ASE" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Sybase ASE</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sqlanywhere/">
        <img src="assets/logos/databases/sqlanywhere.svg" alt="SQL Anywhere" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">SQL Anywhere</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/teradata/">
        <img src="assets/logos/databases/teradata.svg" alt="Teradata Vantage" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Teradata</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/db2/">
        <img src="assets/logos/databases/db2.svg" alt="IBM Db2" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">IBM Db2</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/duckdb/">
        <img src="assets/logos/databases/duckdb.svg" alt="DuckDB" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">DuckDB</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/snowflake/">
        <img src="assets/logos/databases/snowflake.svg" alt="Snowflake" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Snowflake</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/databricks/">
        <img src="assets/logos/databases/databricks.svg" alt="Databricks" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Databricks</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/bigquery/">
        <img src="assets/logos/databases/bigquery.svg" alt="BigQuery" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">BigQuery</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/spanner/">
        <img src="assets/logos/databases/spanner.svg" alt="Cloud Spanner" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Cloud Spanner</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/adbc/">
        <img src="assets/logos/databases/adbc.svg" alt="ADBC" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">ADBC</span>
      </a>
      <a class="sqlspec-logo-card" href="databases/arrow-odbc/">
        <img src="assets/logos/databases/arrow-odbc.svg" alt="Arrow ODBC" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Arrow ODBC</span>
      </a>
    </div>

=== "Frameworks & AI"

    <div class="sqlspec-logo-grid">
      <a class="sqlspec-logo-card" href="integrations/litestar/">
        <img src="assets/logos/frameworks/litestar.svg" alt="Litestar" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Litestar</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/fastapi/">
        <img src="assets/logos/frameworks/fastapi.svg" alt="FastAPI" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">FastAPI</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/starlette/">
        <img src="assets/logos/frameworks/starlette-dark.svg#only-light" alt="Starlette" width="36" height="36" loading="lazy" />
        <img src="assets/logos/frameworks/starlette-light.svg#only-dark" alt="Starlette" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Starlette</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/flask/">
        <img src="assets/logos/frameworks/flask.svg" alt="Flask" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Flask</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/sanic/">
        <img src="assets/logos/frameworks/sanic.svg" alt="Sanic" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Sanic</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/dishka/">
        <img src="assets/logos/frameworks/dishka.svg" alt="Dishka" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Dishka</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/adk/">
        <img src="assets/logos/frameworks/google-adk.svg" alt="Google ADK" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Google ADK</span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/events/">
        <img src="assets/logos/frameworks/events.svg" alt="Events" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Events</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/observability/">
        <img src="assets/logos/observability/opentelemetry.svg" alt="OpenTelemetry" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">OpenTelemetry</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/observability/">
        <img src="assets/logos/observability/prometheus.svg" alt="Prometheus" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Prometheus</span>
      </a>
    </div>

=== "Analytics & Storage"

    <div class="sqlspec-logo-grid">
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/apache-arrow.svg" alt="Apache Arrow" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Apache Arrow</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/polars.svg" alt="Polars" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Polars</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/pandas.svg" alt="pandas" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">pandas</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/parquet.svg" alt="Parquet" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Parquet</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/obstore.svg" alt="Obstore" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">Obstore</span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-and-storage/">
        <img src="assets/logos/storage/fsspec.svg" alt="fsspec" width="36" height="36" loading="lazy" />
        <span class="sqlspec-logo-card__label">fsspec</span>
      </a>
    </div>

## Explore SQLSpec

| Section | What You Will Find |
| --- | --- |
| **[Learn](learn/index.md)** | Progressive SQLite-first tutorials covering configuration, [Parameter Compilation](learn/parameters.md), typed schema mapping, transactions, `.sql` files, query builders, migrations, Arrow pipelines, observability, and production recipes. |
| **[Database Explorer](databases/index.md)** | Interactive capability explorer across all 27 adapters plus setup, connection pool, type coercion, and dialect guides for PostgreSQL, CockroachDB, SQLite, MySQL, MariaDB, Oracle, SQL Server, Sybase ASE, SAP SQL Anywhere, Teradata Vantage, IBM Db2, DuckDB, Snowflake, Databricks, BigQuery, Cloud Spanner, ADBC, and Arrow ODBC. |
| **[Integrations](integrations/index.md)** | First-party plugins, dependency injection, session stores, event queues, and agent memory for Litestar, Google ADK, Events, FastAPI, Starlette, Flask, Sanic, and Dishka. |
| **[Playground](playground.md)** | Zero-install WebAssembly (Pyodide) SQLite environment running `SQLSpec` directly in your browser tab. |
| **[Reference](reference/index.md)** | API reference for `SQLSpec`, configurations, drivers, statements, builders, migrations, storage, data dictionaries, extensions, and CLI commands. |
| **[Project](contributing/index.md)** | Contribution guidelines, local test setup, adapter authoring guide, and release history. |

## Architecture Overview

<figure class="sqlspec-diagram">
  <img src="assets/diagrams/execution-architecture-light.svg#only-light" alt="SQLSpec execution architecture" loading="lazy" />
  <img src="assets/diagrams/execution-architecture-dark.svg#only-dark" alt="SQLSpec execution architecture" loading="lazy" />
</figure>
