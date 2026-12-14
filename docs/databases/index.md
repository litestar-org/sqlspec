# Databases

SQLSpec supports `27` synchronous and asynchronous **database adapters** across `17` database and bridge guides spanning embedded engines, relational OLTP servers, enterprise mainframes, distributed SQL clusters, and cloud analytical warehouses. Every adapter exposes the same `provide_session()` lifecycle, parameter compiler, migration runner, data dictionary, Litestar store, Events queue store, and Google ADK persistence stores.

<p class="sqlspec-logo-group-label">Relational &amp; Embedded</p>

<div class="sqlspec-logo-grid" aria-label="Relational and embedded databases">
  <a class="sqlspec-logo-card" href="postgres/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/postgresql.svg" alt="PostgreSQL" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">PostgreSQL</span><span class="sqlspec-logo-card__meta">4 drivers · Sync &amp; Async</span></span>
  </a>
  <a class="sqlspec-logo-card" href="cockroachdb/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/cockroachdb.svg" alt="CockroachDB" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">CockroachDB</span><span class="sqlspec-logo-card__meta">asyncpg · psycopg</span></span>
  </a>
  <a class="sqlspec-logo-card" href="sqlite/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/sqlite.svg" alt="SQLite" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQLite</span><span class="sqlspec-logo-card__meta">sqlite3 · aiosqlite</span></span>
  </a>
  <a class="sqlspec-logo-card" href="mysql/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/mysql.svg" alt="MySQL" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">MySQL</span><span class="sqlspec-logo-card__meta">4 drivers · Sync &amp; Async</span></span>
  </a>
  <a class="sqlspec-logo-card" href="mysql/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/mariadb.svg" alt="MariaDB" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">MariaDB</span><span class="sqlspec-logo-card__meta">4 MySQL wire drivers</span></span>
  </a>
  <a class="sqlspec-logo-card" href="duckdb/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/duckdb.svg" alt="DuckDB" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">DuckDB</span><span class="sqlspec-logo-card__meta">In-process OLAP · Arrow</span></span>
  </a>
</div>

<p class="sqlspec-logo-group-label">Enterprise RDBMS</p>

<div class="sqlspec-logo-grid" aria-label="Enterprise relational databases">
  <a class="sqlspec-logo-card" href="oracledb/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/oracle.svg" alt="Oracle Database" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Oracle</span><span class="sqlspec-logo-card__meta">oracledb · Sync &amp; Async</span></span>
  </a>
  <a class="sqlspec-logo-card" href="mssql/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/mssql.svg" alt="Microsoft SQL Server" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQL Server</span><span class="sqlspec-logo-card__meta">mssql-python · pymssql</span></span>
  </a>
  <a class="sqlspec-logo-card" href="sybase/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/sybase.svg" alt="SAP ASE (Sybase)" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SAP ASE</span><span class="sqlspec-logo-card__meta">FreeTDS · TDS 5.0</span></span>
  </a>
  <a class="sqlspec-logo-card" href="sqlanywhere/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/sqlanywhere.svg" alt="SAP SQL Anywhere" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">SQL Anywhere</span><span class="sqlspec-logo-card__meta">sqlanydb · Sync</span></span>
  </a>
  <a class="sqlspec-logo-card" href="db2/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/db2.svg" alt="IBM Db2" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">IBM Db2</span><span class="sqlspec-logo-card__meta">ibm_db · pydrda</span></span>
  </a>
  <a class="sqlspec-logo-card" href="teradata/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/teradata.svg" alt="Teradata Vantage" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Teradata</span><span class="sqlspec-logo-card__meta">teradatasql · Vantage</span></span>
  </a>
</div>

<p class="sqlspec-logo-group-label">Cloud Warehouses &amp; Arrow Bridges</p>

<div class="sqlspec-logo-grid" aria-label="Cloud warehouses and Arrow bridges">
  <a class="sqlspec-logo-card" href="snowflake/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/snowflake.svg" alt="Snowflake" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Snowflake</span><span class="sqlspec-logo-card__meta">Native Arrow · Stage</span></span>
  </a>
  <a class="sqlspec-logo-card" href="databricks/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/databricks.svg" alt="Databricks" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Databricks</span><span class="sqlspec-logo-card__meta">Cloud Fetch · UC</span></span>
  </a>
  <a class="sqlspec-logo-card" href="bigquery/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/bigquery.svg" alt="Google BigQuery" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">BigQuery</span><span class="sqlspec-logo-card__meta">Storage API · Arrow</span></span>
  </a>
  <a class="sqlspec-logo-card" href="spanner/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/spanner.svg" alt="Google Cloud Spanner" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Spanner</span><span class="sqlspec-logo-card__meta">Sync &amp; Async pools</span></span>
  </a>
  <a class="sqlspec-logo-card" href="adbc/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/adbc.svg" alt="Apache Arrow ADBC" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Arrow ADBC</span><span class="sqlspec-logo-card__meta">Zero-copy C Stream</span></span>
  </a>
  <a class="sqlspec-logo-card" href="arrow-odbc/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/databases/arrow-odbc.svg" alt="Arrow ODBC" loading="lazy"></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Arrow ODBC</span><span class="sqlspec-logo-card__meta">Rust ODBC batches</span></span>
  </a>
</div>

## Interactive Adapter Explorer

--8<-- "tools/docs/includes/adapter_explorer.html"

## Adapter Capability Matrix

| Adapter | Install Extra | Mode | Native Param Style | Pooling | Native Arrow | Events Backend | ADK Stores | Tenant |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [`asyncpg`](postgres/asyncpg.md) | `sqlspec[asyncpg]` | Async | `$1` | `asyncpg.Pool` | Import only (COPY) | `LISTEN/NOTIFY` + Queue | Sessions + Memory (`pgvector`, `ParadeDB`, `pg_textsearch`, RRF) | Yes |
| [`psycopg`](postgres/psycopg.md) | `sqlspec[psycopg]` | Sync + Async | `%s` / `%(name)s` | `ConnectionPool` / `AsyncConnectionPool` / `NullPool` | Arrow + Parquet (COPY) | `LISTEN/NOTIFY` + Queue | Sessions + Memory (`pgvector`, `ParadeDB`, `pg_textsearch`, RRF) | Yes |
| [`psqlpy`](postgres/psqlpy.md) | `sqlspec[psqlpy]` | Async | `$1` | Rust Tokio `ConnectionPool` | Import only (COPY) | `LISTEN/NOTIFY` + Queue | Sessions + Memory (`PgVector`, `ParadeDB`, `pg_textsearch`, RRF) | Yes |
| [`pg8000`](postgres/pg8000.md) | `sqlspec[pg8000]` | Sync | `%s` | `Pg8000ConnectionPool` | Export only (Row) | Table Queue | Sessions + Memory (`pgvector`, `ParadeDB`, `pg_textsearch`, RRF) | Yes |
| [`cockroach_asyncpg`](cockroachdb.md) | `sqlspec[cockroachdb]` | Async | `$1` | `asyncpg.Pool` | Arrow + Parquet (Export/Import) | Table Queue | Sessions + Memory (`pgvector`, FTS) | Yes |
| [`cockroach_psycopg`](cockroachdb.md) | `sqlspec[cockroachdb]` | Sync + Async | `%s` / `%(name)s` | `ConnectionPool` / `AsyncConnectionPool` | Arrow + Parquet (Export/Import) | Table Queue | Sessions + Memory (`pgvector`, FTS) | Yes |
| [`sqlite`](sqlite.md) | `sqlspec` (stdlib) | Sync | `?` / `:name` | `SqliteConnectionPool` | Arrow + Parquet (Batched) | Table Queue | Sessions + Memory (`FTS5`, `LIKE`) | — |
| [`aiosqlite`](sqlite.md) | `sqlspec[aiosqlite]` | Async | `?` / `:name` | `AiosqliteConnectionPool` | Arrow + Parquet (Batched) | Table Queue | Sessions + Memory (`FTS5`, `LIKE`) | — |
| [`duckdb`](duckdb.md) | `sqlspec[duckdb]` | Sync | `?` / `$1` | `DuckDBConnectionPool` | Native Zero-Copy Arrow + Parquet | Table Queue | Sessions + Memory (`FTS`, `ARRAY` Cosine) | — |
| [`asyncmy`](mysql.md) | `sqlspec[asyncmy]` | Async | `%s` | `asyncmy.Pool` | — | Table Queue | Sessions + Memory (`FULLTEXT`, `LIKE`) | — |
| [`aiomysql`](mysql.md) | `sqlspec[aiomysql]` | Async | `%s` | `aiomysql.Pool` | Arrow + Parquet (`LOAD DATA`) | Table Queue | Sessions + Memory (`FULLTEXT`, `LIKE`) | — |
| [`pymysql`](mysql.md) | `sqlspec[pymysql]` | Sync | `%s` | `PyMysqlConnectionPool` | Arrow + Parquet (`LOAD DATA`) | Table Queue | Sessions + Memory (`FULLTEXT`, `LIKE`) | — |
| [`mysqlconnector`](mysql.md) | `sqlspec[mysql-connector]` | Sync + Async | `%s` | `MySQLConnectionPool` / Async Pool | Arrow + Parquet (`LOAD DATA`) | Table Queue | Sessions + Memory (`FULLTEXT`, `LIKE`) | — |
| [`oracledb`](oracledb.md) | `sqlspec[oracledb]` | Sync + Async | `:name` / `:1` | `ConnectionPool` / `AsyncConnectionPool` + DRCP | Zero-Copy Arrow + Parquet | Oracle AQ (`DBMS_AQ`) + Queue | Sessions + Memory (Oracle 26ai `VECTOR` HNSW, Oracle Text, RRF) | Yes |
| [`mssql_python`](mssql.md) | `sqlspec[mssql-python]` | Sync | `?` | `MssqlPythonConnectionPool` | Arrow Export + Import (`BulkCopy`) | Table Queue | Sessions + Memory (`LIKE`) | Yes |
| [`pymssql`](mssql.md) | `sqlspec[pymssql]` | Sync | `%s` | `PymssqlConnectionPool` | Arrow + Parquet (Row) | Table Queue | Sessions + Memory (`LIKE`) | Yes |
| [`sybase`](sybase.md) | `sqlspec[sybase]` | Sync | `%s` | `SybaseConnectionPool` | Arrow + Parquet (Stream) | Table Queue | Sessions + Memory (`LIKE`) | — |
| [`sqlanywhere`](sqlanywhere.md) | `sqlspec[sqlanywhere]` | Sync | `?` | `SqlanywhereConnectionPool` | Arrow + Parquet (Stream) | Table Queue | Sessions + Memory (`LIKE`) | — |
| [`db2`](db2.md) | `sqlspec[db2]` | Sync + Async | `?` | `Db2SyncConnectionPool` / `Db2AsyncConnectionPool` | Export only (Row) | Table Queue (`SKIP LOCKED DATA`) | Sessions + Memory (`LOCATE`) | Yes |
| [`pydrda`](db2.md) | `sqlspec[pydrda]` | Sync + Async | `?` | `PydrdaSyncConnectionPool` / `PydrdaAsyncConnectionPool` | Export only (Row) | Table Queue | Sessions + Memory (`LOCATE`) | Yes |
| [`teradata`](teradata.md) | `sqlspec[teradata]` | Sync | `?` | `TeradataConnectionPool` | Arrow + Parquet (Stream) | Table Queue | Sessions + Memory | — |
| [`snowflake`](snowflake.md) | `sqlspec[snowflake]` | Sync | `?` | `SnowflakeConnectionPool` | Native Arrow + Stage Parquet | Table Queue | Sessions + Memory (`ILIKE`) | Yes |
| [`databricks`](databricks.md) | `sqlspec[databricks]` | Sync | `?` / `:name` | `DatabricksConnectionPool` | Cloud Fetch Arrow + UC Parquet | Table Queue | Sessions + Memory (`CONTAINS`) | Yes |
| [`bigquery`](bigquery.md) | `sqlspec[bigquery]` | Sync | `@name` | Stateless HTTP/gRPC Client | Arrow Export + Parquet (Storage API) | Table Queue | Sessions (`BigQueryADKStore`) | — |
| [`spanner`](spanner.md) | `sqlspec[spanner]` | Sync + Async | `@name` | `FixedSizePool` / `AsyncFixedSizePool` | — | Table Queue | Sessions + Memory (`ARRAY<FLOAT32>`, FTS `SCORE`, RRF) + Artifacts | — |
| [`adbc`](adbc.md) | `sqlspec[adbc]` | Sync | `?` / `$1` / `:1` | Optional PostgreSQL clone pool | Native C-Stream Arrow + Parquet | Table Queue | Sessions + Memory (PostgreSQL `pgvector` RRF, SQLite `FTS5`, DuckDB, Oracle, Db2, Teradata) | — |
| [`arrow_odbc`](arrow-odbc.md) | `sqlspec[arrow-odbc]` | Sync | `?` | ODBC Driver Pool (`enable_pooling`) | Arrow Export + Import (Rust ODBC) | Table Queue | Sessions + Memory (`LIKE`) | — |

## Database Setup Guides

- **[PostgreSQL and AlloyDB](postgres/index.md)**: Compare [`asyncpg`](postgres/asyncpg.md), [`psycopg`](postgres/psycopg.md), [`psqlpy`](postgres/psqlpy.md), and [`pg8000`](postgres/pg8000.md), configure PgBouncer `pooler_mode` with `direct_dsn` bypasses, and enable Google Cloud AlloyDB columnar scans.
- **[CockroachDB](cockroachdb.md)**: Distributed `cockroach_asyncpg` and `cockroach_psycopg` pools with automatic `40001` serialization retry and `AS OF SYSTEM TIME` follower reads.
- **[SQLite and Aiosqlite](sqlite.md)**: Zero-dependency local persistence, WAL pragma tuning, shared-memory `:memory:` URIs, and custom SQL functions.
- **[MySQL and MariaDB](mysql.md)**: Side-by-side setup for `asyncmy`, `pymysql`, `aiomysql`, and `mysql-connector-python`, TLS verification, and `LOAD DATA LOCAL INFILE` bulk loading.
- **[Oracle Database](oracledb.md)**: Thin and Thick modes, mTLS/PKCS#12 wallets (`wallet_zip`), RAC/Data Guard `OracleTopologyConfig`, Oracle 26ai `VECTOR` + Hybrid RRF search, zero-copy Arrow streaming, and `DBMS_CLOUD.COPY_DATA`.
- **[Microsoft SQL Server](mssql.md)**: Microsoft's official `mssql-python` driver with streaming Arrow `BulkCopy` alongside FreeTDS `pymssql`.
- **[SAP Adaptive Server Enterprise](sybase.md)**: Sybase ASE 16.0+ via FreeTDS TDS 5.0 (`pymssql`), transactional DDL behavior, and catalog introspection.
- **[SAP SQL Anywhere](sqlanywhere.md)**: Embedded and client-server SQL Anywhere 12+ via `sqlanydb`, recursive dependency analysis, and automatic rollback on context exit.
- **[Teradata Vantage](teradata.md)**: Synchronous `teradatasql` connections, TERA and ANSI transactions, Arrow streaming, and Unicode catalog introspection.
- **[IBM Db2](db2.md)**: Dual-adapter support via `db2` (`ibm_db`, `Db2SyncConfig` / `Db2AsyncConfig`) and `pydrda` (pure-Python DRDA, `PydrdaSyncConfig` / `PydrdaAsyncConfig`), savepoint cursor retention, and lowercase column normalization.
- **[DuckDB](duckdb.md)**: In-process OLAP queries over Parquet/S3, hybrid native/Arrow materialization, and JSON statement profiling.
- **[Snowflake](snowflake.md)**: Python connector authentication, bounded pooling, Arrow batches, stage loads, and VARIANT extension stores.
- **[Databricks](databricks.md)**: SQL Warehouse authentication (PAT, OAuth, `databricks-sdk`), bounded pooling, Cloud Fetch Arrow export, Unity Catalog Volumes Parquet staging, catalog/schema tenant isolation, and Delta extension stores.
- **[Google Cloud BigQuery](bigquery.md)**: Interactive `query_and_wait` execution, Storage Read/Write APIs, reservation governance, and multi-statement script jobs.
- **[Google Cloud Spanner](spanner.md)**: Symmetric sync and native `asyncio` drivers, `FixedSizePool` / `AsyncFixedSizePool` session pools, `provide_replica_session()`, `execute_partitioned_dml()`, mutation batch APIs, and vector/artifact ADK stores.
- **[Apache Arrow ADBC](adbc.md)**: Zero-copy Arrow C Data Interface ingestion and extraction across PyPI-installable ADBC wire drivers.
- **[Arrow ODBC](arrow-odbc.md)**: Rust-backed zero-copy ODBC batch streaming into Apache Arrow tables for SQL Server, PostgreSQL, and Db2.
