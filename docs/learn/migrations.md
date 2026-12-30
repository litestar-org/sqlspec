# Migrations

SQLSpec includes a built-in schema migration runner supporting sequential `.sql` and `.py` revisions across every sync and async adapter—without requiring SQLAlchemy or Alembic when your project is pure SQL.

Typical revision lifecycle:

1. **Author**: Write paired `-- name: migrate-<version>-up` and `-down` blocks in `.sql` files or `up()` / `down()` functions in `.py` files.
2. **Upgrade / Downgrade**: Apply or roll back revisions while tracking applied versions in `ddl_migrations`.
3. **Verify**: Audit applied checksums, orphaned tracker rows, and pending files with `sqlspec verify --strict`.
4. **Squash / Dump Schema**: Collapse historical revisions with `sqlspec squash` or snapshot live DDL with `sqlspec dump-schema`.

## Configure Migration Settings and pyproject.toml

Enable migrations on any adapter configuration by supplying `migration_config`:

```{ .python title="docs/examples/migration_quickstart_config.py" }
--8<-- "docs/examples/migration_quickstart_config.py:example"
```

Point `[tool.sqlspec]` in `pyproject.toml` at your module attribute or factory callable so the `sqlspec` CLI discovers configurations automatically:

```toml
[tool.sqlspec]
config = "app.db:database_config"
```

Common `MigrationConfig` keys:

- `script_location`: Directory containing migration files (`"migrations"` by default).
- `version_table_name`: Tracking table name (`"ddl_migrations"` by default).
- `default_schema`: Default target schema for unqualified DDL objects.
- `version_table_schema`: Dedicated admin schema holding the version-tracking table.
- `include_extensions`: Optional list of extension schemas to bundle (such as `["litestar", "adk", "events"]`).
- `schema_dump_path`: Default output path written by `dump_schema()` when `output_path` is omitted (`auto_dump_schema=True` falls back to `<script_location>/schema.sql` when `schema_dump_path` is unset).
- `auto_dump_schema`: Set to `True` (or a file path) to refresh `schema.sql` automatically after every `upgrade` that applies revisions.

`default_schema`, `version_table_schema`, and `-- schema:` directives require an adapter with migration schema support: PostgreSQL drivers, CockroachDB, DuckDB, Oracle, IBM Db2, SQL Server, Snowflake, Databricks, and PostgreSQL-backed ADBC. Other adapters raise `MigrationError`. To keep the tracking table in a specific schema on those adapters, set `version_table_name` to `"<schema>.ddl_migrations"`.

SQLSpec restores the session schema after each migration, whether it succeeds or fails. A failed transactional migration rolls back first, and the original error is reported.

## Authoring SQL and Python Revisions

Revisions execute in lexical prefix order (`0001_...`, `0002_...` or timestamp prefixes normalized via `sqlspec fix`). You can mix `.sql` and `.py` files in the same `migrations/` directory:

=== "SQL Revision (`0001_create_users.sql`)"

    ```sql
    -- name: migrate-0001-up
    CREATE TABLE users (
        id INTEGER PRIMARY KEY,
        email TEXT NOT NULL UNIQUE,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    -- name: migrate-0001-down
    DROP TABLE IF EXISTS users;
    ```

=== "Python Revision (`0001_create_users.py`)"

    ```python
    def up() -> list[str]:
        return [
            """
            CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE
            )
            """
        ]


    def down() -> list[str]:
        return ["DROP TABLE IF EXISTS users"]
    ```

## Multi-Schema Migration Tracking

Enterprise deployments frequently store application tables in `app_schema` while isolating migration tracking metadata in `admin_schema`. Configure `default_schema` and `version_table_schema` together—or invoke `SyncMigrationCommands` / `AsyncMigrationCommands` programmatically:

```{ .python title="docs/examples/patterns/migrations_with_schema.py" }
--8<-- "docs/examples/patterns/migrations_with_schema.py:example"
```

When PostgreSQL adapters (`AsyncpgConfig`, `Pg8000Config`, `PsycopgSyncConfig`, `PsycopgAsyncConfig`, `PsqlpyConfig`) run behind transaction-mode PgBouncer (`pooler_mode="transaction"`) and define `direct_dsn`, `MigrationCommands` automatically routes DDL execution through `config.derive_direct_config()` so session-level locks and DDL statements bypass the transaction pooler.

On PostgreSQL (not CockroachDB), SQLSpec isolates tracking writes from `search_path` changes and enforces role ownership:

- **Pinned tracking schema**: When `version_table_schema` is unset, SQLSpec pins the tracking table to `current_schema()` and qualifies every tracking statement so temporary tables or `search_path` changes cannot hijack writes.
- **Role ownership check**: The tracking table must belong to the migrating role, a role it is a member of, or a superuser. A superuser migrating a table owned by an ordinary role is refused until reassigned via `ALTER TABLE ... OWNER TO` (re-checked after acquiring the migration lock).
- **Stable lock key**: The advisory lock key derives from the configured table name and stays constant when the schema is pinned; the schema pin re-resolves on every locked command.

## Lifecycle, Squash, and Schema Commands

| Action | CLI Command | Behavior |
| --- | --- | --- |
| Apply pending revisions | `uv run sqlspec upgrade` | Runs unapplied migrations in lexical order and records each version in `version_table_name`. |
| Target a specific revision | `uv run sqlspec upgrade 0003` | Applies pending revisions up to and including `0003`. |
| Roll back revisions | `uv run sqlspec downgrade -1` | Executes the `down` section of the most recently applied revision (`downgrade base` reverts all). |
| Verify checksums & drift | `uv run sqlspec verify --strict` | Audits applied checksums, orphaned tracker rows, pending files, and partial squashes. Writes only to upgrade legacy checksum rows (see below). |
| Export live schema DDL | `uv run sqlspec dump-schema -o migrations/schema.sql` | Writes topologically ordered schema DDL to `--output` or directly to stdout. |
| Bootstrap from live schema | `uv run sqlspec create-migration -m "baseline" --from-schema` | Populates a new `.sql` or `.py` revision with `CREATE` DDL in `up` and reverse `DROP` DDL in `down`. |
| Bootstrap from data | `uv run sqlspec create-migration -m "events" --from-data events.jsonl` | Infers a typed `CREATE TABLE` revision from a JSON/JSONL/Parquet/Arrow file or staging table. |
| Baseline an existing DB | `uv run sqlspec stamp head` | Records the target revision in `version_table_name` without executing DDL statements. |
| Consolidate history | `uv run sqlspec squash 1:10 -m "baseline" --strategy ddl --yes` | Collapses a revision range (or all revisions when omitted) into one file with `-- Squashed from:` metadata. |

### Checksum Verification

`upgrade` and `downgrade` (including `--dry-run`) compare applied migration files against their recorded checksums before running DDL. Modified files raise `MigrationError` naming the drifted versions unless `migration_config["verify_checksums"] = False` is set after manual review (`verify --strict` always fails on drift).

- **Version-free digest normalization**: Single-line `-- name: migrate-<version>-up|down` headers normalize to `-- name:up` or `-- name:down`, and single-line `Version:` metadata is ignored so `sqlspec fix` renames preserve digests. Moving a header or changing Python code (such as `version: str = "x"`) changes the digest.
- **Legacy checksum auto-upgrade**: Older rows recorded without header lines still pass verification. `upgrade`, `downgrade`, and `fix` re-record verified rows to the current digest (`--dry-run` prints `Would re-record legacy checksums for [...]`), while `verify` stays read-only and never locks or modifies the tracking table. Multi-token headers such as `-- Version: 1.0 beta` do not match legacy rows.

## Squashing Strategies and Reconciliation

`sqlspec squash` (and `commands.squash(...)`) consolidates sequential or timestamp revisions into one baseline file while recording superseded versions in `-- Squashed from:` (SQL) or `__replaces__` / `Squashed from:` (Python) file headers:

```{ .python title="docs/examples/patterns/migration_squash_and_schema.py" }
--8<-- "docs/examples/patterns/migration_squash_and_schema.py:example"
```

Choose the squash strategy that matches your migration history:

- `concat` (**default**): Preserves every `up` statement verbatim in chronological order and reverses `down` statements. Safe for histories containing seed `INSERT`/`UPDATE` DML, views, triggers, functions, or procedural blocks.
- `ddl`: Parses chronological DDL with SQLGlot and folds `CREATE` / `ALTER` / `DROP` / `RENAME` operations into net `CREATE TABLE`, `CREATE SEQUENCE`, and `CREATE INDEX` statements. Fails closed with `SquashValidationError` whenever a statement (such as data DML, views/triggers, dynamic PL/SQL, or destructive column rewrites) cannot be folded faithfully.
- `schema`: Emits topological DDL reflected directly from the live database catalog via `driver.data_dictionary.get_schema_ddl(...)`.

Schema extraction (`schema` squash, `create-migration --from-schema`, and `dump-schema`) emits tables, columns, indexes, and constraints:

- **Row-level security guard**: Extraction refuses to run if an included table uses PostgreSQL RLS policies, Oracle VPD policies, or SQL Server security policies because rebuilding from the dump would silently drop policy enforcement.
- **Omitted database objects**: On PostgreSQL, SQLSpec logs one `migration.schema_extraction.omitted` warning listing grants, materialized views, functions, triggers, and domains that are not emitted; preserve those with `--strategy ddl` or manual migrations. The tracking table and its `_lock` table are excluded from both checks.

When `upgrade()` runs against downstream environments after a squash has been committed:

1. **All replaced versions applied**: SQLSpec replaces the superseded tracker rows with the squashed revision (`replaces` metadata recorded) without re-executing DDL. Under `--dry-run`, reconciliation is reported without mutating `version_table_name`.
2. **No replaced versions applied**: Fresh databases execute the squashed migration once.
3. **Partial overlap**: If only a subset of replaced versions was applied, `upgrade()` and `verify --strict` raise an error rather than guessing which statements remain unapplied.

## Unversioned Extension Schema Reconciliation

Built-in extensions (`litestar` and `events`) use automatic schema reconciliation only (`migration_mode="reconcile"` is the default and passing `migration_mode="versioned"` raises `MigrationError`). External packages default to reconciliation and fall back to `"versioned"` when an unconfigured directory provides only numbered `0001_*` revisions and no `reconcile.py`:

```{ .python title="docs/examples/quickstart_migrations.py" }
--8<-- "docs/examples/quickstart_migrations.py:reconcile"
```

### Configuring Built-In and External Extensions

`"reconcile"` (`from sqlspec.config import ExtensionMigrationMode`) is the default mode for extensions:

- **Built-in extensions**: `litestar` (when `session_table` is enabled) and `events` reconcile automatically and no longer support `migration_mode="versioned"`. Remove `migration_mode="versioned"` from `extension_config["litestar"]` or `extension_config["events"]` when upgrading to `0.80.0`.
- **External extensions**: Call `config.add_extension_migrations(name, migrations_path, settings=None, *, migration_mode="reconcile")` (which mutates `config` in place and returns `None`), or pass `settings={"migration_mode": "versioned"}` when targeting numbered files.

### Authoring an Extension Reconciler Callback

Place a `reconcile.py` module inside `<migrations_path>` exporting a sync or async `reconcile(context: MigrationContext) -> None` callback and an optional `downgrade(context: MigrationContext) -> None` (or `down`) callback (`from sqlspec.migrations.context import MigrationContext`):

- Run DDL through `context.driver` inside the runner's transaction and schema lifecycle.
- Pass `manage_schema=True, commit=False, strict=True` to `ensure_schema_sync` or `ensure_schema_async` (`manage_schema` defaults to `False`, `commit=False` delegates commit/rollback to the runner, and `strict=True` rejects lossy or ambiguous schema changes).

### Scheduling, Base-Only Downgrade, and Ledger Retention

- **Upgrade execution order**: Reconcilers run in `include_extensions` order before pending numbered revisions on every `upgrade(revision)`—even when no numbered migrations are pending—while skipping co-located numbered files and writing zero `ext_<name>_*` rows.
- **Drop-at-base downgrade**: Partial rollbacks (`0002 -> 0001`) preserve reconciled extension tables. Rolling back to `base` (`downgrade("base")` or `downgrade("-1")` clearing `ddl_migrations`) calls each reconciler's `downgrade(context)` in reverse `include_extensions` order and cleans up any retained `ext_<name>_*` rows (`--dry-run` previews without DDL).
- **Dry-run preview**: `sqlspec upgrade --dry-run` evaluates read-only `preview(context)` hooks (provided by built-in `events` and `litestar` reconcilers) to print planned `CREATE`, `ALTER`, and `DROP INDEX` statements without mutating the database. Custom reconcilers without `preview(context)` are not imported during dry runs.
- **Retained ledger & versioned ordering**: Pre-existing `ext_<name>_*` rows in `ddl_migrations` (including `ext_events_0001` and `ext_litestar_0001`) pass `sqlspec verify --strict` without orphan warnings. External extensions configured with `migration_mode="versioned"` sort before core migrations in `include_extensions` order and skip out-of-order and auto-sync checksum warnings.
- **Serialized upgrades**: Mutating commands (`upgrade`, `downgrade`, `stamp`, and the ledger phases of `squash` and `fix`) acquire a backend-specific lock so concurrent migrators wait or fail with `MigrationError` after timeout:

  | Backend | Lock |
  | --- | --- |
  | PostgreSQL family | Session advisory lock |
  | MySQL and MariaDB | `GET_LOCK` |
  | SQL Server | `sp_getapplock` |
  | SQLite (native adapters) | `BEGIN IMMEDIATE` transaction lock |
  | CockroachDB, Oracle, DuckDB, Spanner, Db2, Sybase, SQL Anywhere, Teradata, and SQLite or DuckDB through ADBC or Arrow ODBC | Lease row in `<version_table_name>_lock` |
  | BigQuery, Databricks, and Snowflake | None. SQLSpec logs `migration.lock.unsupported` once and continues; run one migrator at a time. |

  The lease lasts `migration_config["lock_lease_seconds"]` (default 900) and is renewed before each migration, so set it longer than your longest single migration. An abandoned lease blocks other migrators until it expires. Lease times use the client clock, so migrator hosts should have roughly synchronized clocks.

### Strict Schema Safety and Built-In Adapter Coverage

When `strict=True`, `ensure_schema_sync` and `ensure_schema_async` raise `MigrationError` before running DDL if a target schema requires:

- Missing `constraint_columns` (`PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, or `CHECK`) or `unsafe_add_columns` (generated, identity, or collated columns).
- Defaultless `NOT NULL` additions, missing tables when `create_schema=False`, nullability narrowing on existing columns, or cross-family type drift.
- Existing-row backfills and versioned data conversions, which belong in explicit numbered revisions.

Built-in reconcilers (`litestar`, `events`, and `adk`) run across:

- **25 unconditional adapters**: `sqlite`, `aiosqlite`, `asyncpg`, `psycopg`, `psqlpy`, `pg8000`, `cockroach_asyncpg`, `cockroach_psycopg`, `aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`, `duckdb`, `mssql_python`, `pymssql`, `oracledb`, `spanner`, `snowflake`, `bigquery`, `databricks`, `db2`, `pydrda`, `sqlanywhere`, `sybase`, and `teradata`.
- **Arrow ODBC (`arrow_odbc`)**: Supported when `statement_config.dialect` is `"mssql"`, `"tsql"`, or `"db2"`.
- **Apache Arrow ADBC (`adbc`)**: Supported on every backend with a resolved dialect (`postgresql`, `sqlite`, `duckdb`, `bigquery`, `snowflake`, `mssql`, `oracle`, `db2`, `teradata`, and `mysql`).

Remaining built-in refusals and their remedies:

- **ADBC over FlightSQL without a dialect**: Configure an explicit `statement_config` dialect or `gizmosql_backend` (`"duckdb"` or `"sqlite"`), or register a custom `reconcile.py` via `add_extension_migrations`.
- **Arrow ODBC outside SQL Server or Db2, or unresolvable/external adapters**: Register a custom `reconcile.py` via `add_extension_migrations(..., migration_mode="reconcile")` (custom callbacks control their own dialect checks) or manage the schema with an application migration (`migration_mode="versioned"` remains supported for external extensions).
- **Constrained or unsafe column additions, or BigQuery `NOT NULL`/defaulted columns on existing tables**: Author an explicit numbered `.sql` or `.py` revision for non-additive or backfilled schema transitions.

## Schema Snapshots, Verification, and Data Bootstrap

- **Content-Only Up and Down Checksums**: Migration checksums hash normalized SQL statements (or parsed Python code) independently for `up` (`checksum`) and `down` (`down_checksum`). Comments, blank lines, and formatting edits do not trigger drift, whereas directives, planner hints, and MySQL versioned comments (`/*! ... */`) remain hashed; legacy SHA-256 or MD5 tracker rows upgrade automatically on write paths.
- **Per-Run Verification Override and `fix --accept-checksums`**: Skip checks for one invocation via `verify_checksums=False`, `--no-verify-checksums`, or `SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS=false` without mutating `ddl_migrations`. To persist reviewed intentional edits, run `sqlspec fix --accept-checksums --versions 0001,0007` (`sqlspec fix -y` alone reports drift without accepting it).
- **Read-Only `verify` and Offline Git Checks**: `sqlspec verify` checks applied rows against disk files without creating `version_table_name` on empty databases, reporting `file_path`, `section`, `expected`, `actual`, `expected_down`, and `actual_down`. Pass `--json` for CI scripts, `--strict --fail-on-pending` for pre-deploy gates, or `--against-ref <git-ref>` to audit migration immutability offline:

```bash
uv run sqlspec verify --against-ref origin/main
uv run sqlspec verify --strict --json
```

- **Extraction limits**: `dump-schema` and `--from-schema` refuse tables protected by PostgreSQL RLS, Oracle VPD, or SQL Server security policies, and warn about PostgreSQL grants, materialized views, functions, triggers, and domains they do not emit (see Squashing Strategies above).
- **Deterministic `dump-schema`**: Exports live schema DDL excluding `version_table_name` by default (`--include-migrations-table` includes it; `--target-dialect` transpiles across SQLGlot dialects). Omitting `--output` writes pure SQL to stdout so `sqlspec dump-schema > schema.sql` produces a clean SQL script.

### How Data Bootstrap Classifies Sources

`create-migration --from-data <source>` classifies `<source>` deterministically from its spelling rather than checking local filesystem state first:

- Values containing a path separator (`seeds/users.json`) or ending in a data suffix (`.json`, `.json.gz`, `.jsonl`, `.jsonl.gz`, `.ndjson`, `.ndjson.gz`, `.parquet`, `.arrow`, `.ipc`, `.feather`) are treated as **files**. Missing files, directories, or unsupported suffixes (such as `.csv`) fail immediately without writing a migration file.
- All other values are treated as **table names** (`raw_staging_users` or `staging.raw_users`) and profiled via `driver.data_dictionary.infer_table_ddl_from_data(...)`. Pass `--schema public --from-data json` when profiling a table whose name matches a file suffix.

## Recap

- Declare `migration_config` on your adapter config and `config = "module:attr"` under `[tool.sqlspec]` in `pyproject.toml`.
- Keep `--strategy concat` when squashing histories that mix DDL and data migrations, and use `--strategy ddl` or `--strategy schema` to produce compact `CREATE`-only baselines.
- Pair `sqlspec verify --strict --fail-on-pending` and `auto_dump_schema: True` to catch drift early and keep `schema.sql` reviewable in pull requests.
