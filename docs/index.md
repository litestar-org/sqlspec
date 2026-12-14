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

    <div class="sqlspec-logo-grid sqlspec-logo-grid--cols-6">
      <a class="sqlspec-logo-card" href="databases/postgres/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/postgresql.svg" alt="PostgreSQL" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">PostgreSQL</span><span class="sqlspec-logo-card__meta">4 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/cockroachdb/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/cockroachdb.svg" alt="CockroachDB" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">CockroachDB</span><span class="sqlspec-logo-card__meta">2 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sqlite/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/sqlite.svg" alt="SQLite" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQLite</span><span class="sqlspec-logo-card__meta">Sync &amp; Async</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mysql/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/mysql.svg" alt="MySQL" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">MySQL</span><span class="sqlspec-logo-card__meta">4 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mysql/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/mariadb.svg" alt="MariaDB" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">MariaDB</span><span class="sqlspec-logo-card__meta">4 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/oracledb/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/oracle.svg" alt="Oracle" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Oracle</span><span class="sqlspec-logo-card__meta">Sync &amp; Async</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/mssql/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/mssql.svg" alt="SQL Server" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQL Server</span><span class="sqlspec-logo-card__meta">2 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sybase/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/sybase.svg" alt="Sybase ASE" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SAP ASE</span><span class="sqlspec-logo-card__meta">FreeTDS</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/sqlanywhere/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/sqlanywhere.svg" alt="SQL Anywhere" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQL Anywhere</span><span class="sqlspec-logo-card__meta">sqlanydb</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/teradata/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/teradata.svg" alt="Teradata Vantage" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Teradata</span><span class="sqlspec-logo-card__meta">Vantage</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/db2/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/db2.svg" alt="IBM Db2" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">IBM Db2</span><span class="sqlspec-logo-card__meta">2 drivers</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/duckdb/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/duckdb.svg" alt="DuckDB" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">DuckDB</span><span class="sqlspec-logo-card__meta">In-process</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/snowflake/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/snowflake.svg" alt="Snowflake" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Snowflake</span><span class="sqlspec-logo-card__meta">Cloud DW</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/databricks/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/databricks.svg" alt="Databricks" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Databricks</span><span class="sqlspec-logo-card__meta">SQL Warehouse</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/bigquery/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/bigquery.svg" alt="BigQuery" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">BigQuery</span><span class="sqlspec-logo-card__meta">Storage API</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/spanner/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/spanner.svg" alt="Cloud Spanner" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Spanner</span><span class="sqlspec-logo-card__meta">Sync &amp; Async</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/adbc/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/adbc.svg" alt="ADBC" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Arrow ADBC</span><span class="sqlspec-logo-card__meta">C Data Stream</span></span>
      </a>
      <a class="sqlspec-logo-card" href="databases/arrow-odbc/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/databases/arrow-odbc.svg" alt="Arrow ODBC" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Arrow ODBC</span><span class="sqlspec-logo-card__meta">Rust ODBC</span></span>
      </a>
    </div>

=== "Frameworks & AI"

    <div class="sqlspec-logo-grid sqlspec-logo-grid--cols-5">
      <a class="sqlspec-logo-card" href="integrations/litestar/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/litestar.svg" alt="Litestar" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Litestar</span><span class="sqlspec-logo-card__meta">ASGI &amp; Stores</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/fastapi/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/fastapi.svg" alt="FastAPI" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">FastAPI</span><span class="sqlspec-logo-card__meta">ASGI &amp; Filters</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/starlette/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/starlette-dark.svg#only-light" alt="Starlette" loading="lazy" /><img src="assets/logos/frameworks/starlette-light.svg#only-dark" alt="Starlette" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Starlette</span><span class="sqlspec-logo-card__meta">ASGI Plugin</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/flask/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/flask.svg" alt="Flask" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Flask</span><span class="sqlspec-logo-card__meta">WSGI Extension</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/sanic/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/sanic.svg" alt="Sanic" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Sanic</span><span class="sqlspec-logo-card__meta">ASGI Plugin</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/dishka/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/dishka.svg" alt="Dishka" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Dishka</span><span class="sqlspec-logo-card__meta">IoC Container</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/adk/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/google-adk.svg" alt="Google ADK" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Google ADK</span><span class="sqlspec-logo-card__meta">Agent Stores</span></span>
      </a>
      <a class="sqlspec-logo-card" href="integrations/events/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/frameworks/events.svg" alt="Events" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Events</span><span class="sqlspec-logo-card__meta">Pub/Sub &amp; Queue</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/observability/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/observability/opentelemetry.svg" alt="OpenTelemetry" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">OpenTelemetry</span><span class="sqlspec-logo-card__meta">Tracing Spans</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/observability/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/observability/prometheus.svg" alt="Prometheus" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Prometheus</span><span class="sqlspec-logo-card__meta">Query Metrics</span></span>
      </a>
    </div>

=== "Analytics & Storage"

    <div class="sqlspec-logo-grid sqlspec-logo-grid--cols-6">
      <a class="sqlspec-logo-card" href="learn/arrow-analytics/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/apache-arrow.svg" alt="Apache Arrow" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Apache Arrow</span><span class="sqlspec-logo-card__meta">Zero-copy</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-analytics/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/polars.svg" alt="Polars" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Polars</span><span class="sqlspec-logo-card__meta">DataFrames</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-analytics/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/pandas.svg" alt="pandas" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">pandas</span><span class="sqlspec-logo-card__meta">DataFrames</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/arrow-analytics/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/parquet.svg" alt="Parquet" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Parquet</span><span class="sqlspec-logo-card__meta">Columnar I/O</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/storage-pipelines/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/obstore.svg" alt="Obstore" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Obstore</span><span class="sqlspec-logo-card__meta">S3 / GCS / Azure</span></span>
      </a>
      <a class="sqlspec-logo-card" href="learn/storage-pipelines/">
        <span class="sqlspec-logo-card__icon"><img src="assets/logos/storage/fsspec.svg" alt="fsspec" loading="lazy" /></span>
        <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">fsspec</span><span class="sqlspec-logo-card__meta">Virtual FS</span></span>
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
