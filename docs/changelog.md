# Changelog


All notable SQLSpec changes are summarized here. Entries are grouped by release
and focus on user-visible behavior, public API changes, compatibility notes, and
important operational fixes.

## Recent Updates

### Unreleased

**Breaking changes:**

* `CorrelationMiddleware`, `ConnectionCleanupMiddleware`, `SQLCommenterMiddleware`, and `SQLSpecTenantRequestMiddleware` in `sqlspec.extensions.litestar` now subclass Litestar's `ASGIMiddleware` directly instead of taking `app` as their first `__init__` argument. Pass instances directly in `Litestar(middleware=[...])` without `DefineMiddleware`.
* Raised the `sqlspec[litestar]` minimum version requirement from `litestar>=2.23.0` to `litestar>=2.25.0`.
* Accessing `sqlspec.extensions.litestar.database_group` without Click installed now raises `LitestarMissingDependencyError` (an `ImportError` subclass) instructing users to install `sqlspec[cli]` instead of Litestar's `MissingDependencyException`.

**Changed:**

* Centralized Litestar 2.25 and Litestar 3 feature detection and compatibility helpers in `sqlspec.extensions.litestar._compat`, removed runtime `sys.modules` probes and top-level `Provide` imports, and routed Litestar CLI session output through `sqlspec.utils._console.LazyConsole` instead of private `litestar.cli._utils.console`.
* Moved SQLSpec's per-request Litestar scope state from top-level `scope["_sqlspec"]` into `scope["state"]["_sqlspec"]` and removed `ScopeState` usage.
* Added `MiddlewareConstraints` metadata on Litestar 3 (ordering `ConnectionCleanupMiddleware` before `CompressionMiddleware` and `SQLSpecTenantRequestMiddleware`), an `on_app_init` ordering check for `ConnectionCleanupMiddleware` and `SQLSpecTenantRequestMiddleware`, and a startup warning when `SessionMiddleware` backed by `BaseSQLSpecStore` sits before `ConnectionCleanupMiddleware`.
* Multiple `SQLSpecPlugin` instances now validate against colliding active dependency keys, suppress ambiguous cross-plugin Litestar 3 typed dependency aliases while preserving user overrides, replace `ConnectionCleanupMiddleware` with a new merged instance rather than mutating middleware kwargs in place, and deduplicate `SQLCommenterMiddleware`.
* Added a bounded LRU limit (`max_size=256`), `clear()`, and an optional `cache` argument on `create_filter_dependencies()` for `DependencyCache`, and moved `SQLSpecTenantRequestMiddleware`'s route tenant plan cache onto each middleware instance.
* Deferred `sessions delete-expired` CLI command registration from import time to `SQLSpecPlugin.on_cli_init()` and wrote unsupported-store diagnostics to stderr.
* Generalized the external DI container section in `docs/integrations/litestar.md` around the four `disable_di` and `manage_lifespan` combinations.

**Fixed:**

* Preserved user-supplied dependencies and `signature_namespace` entries during `SQLSpecPlugin.on_app_init()` and deduplicated `signature_types`.
* Preferred `"app"` whenever present in `app_config.dependency_scopes` (falling back to the outermost scope when absent) for Litestar 3 pool providers, registered `TypeDependency` forwarding aliases on the handler scope so handler-scoped `db_pool` overrides do not raise `CaptiveDependencyError`, and removed `__slots__` from `SQLSpecPlugin` to stay compatible with Litestar 3's unslotted `CLIPlugin`.
* Fixed `SQLCommenterMiddleware` on Litestar 3 when `route_handler.owner` is absent, resolved mounted ASGI scopes via `scope["litestar_app"]`, kept sync replica and routing checkouts thread- and task-affine via `with_ensure_async_`, and logged previously suppressed teardown, rollback, pool-close (when `app.logger` is `None`), cursor-close, and CLI import errors.
* Stopped `SQLSpecPlugin` startup validation from calling `StoreRegistry.default_factory` or caching unregistered session stores in `app.stores`.

### v0.79.0 - Optional CLI, automated extension schemas, adapter alignment, and core fixes

**Breaking changes:**

* Removed `rich-click` from base dependencies. The `sqlspec[cli]` extra now installs only `click`. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* Running `sqlspec` without Click installed prints an install hint for `sqlspec[cli]` and exits with code 1. When `rich` or `rich-click` is already installed, SQLSpec uses it for styled output. Otherwise it prints plain text. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* `migration_mode="versioned"` is no longer accepted for the built-in `events` and `litestar` extensions (third-party extensions can still use it). Those extensions now create and update their own tables automatically. Existing recorded extension migrations still pass `verify --strict`, and `downgrade base` still drops extension tables. ([#1079](https://github.com/litestar-org/sqlspec/pull/1079))
* Removed deprecated APIs: Spanner `provide_read_session()`; Flask, Sanic, and Starlette `get_or_create_session()`; Litestar `pool_provider_maker`, `connection_provider_maker`, `session_provider_maker`, `provide_request_session`, and `provide_request_connection` (including `_sync` and `_async` forms); `create_cache_key()`; `try_hydrate_tuple_row*_to_msgspec()`; deprecated `sqlspec.utils.type_guards` helpers; `SQLCommenterAttributes`; `TeradataLitestarConfig`; `row_deletion_policy` on Spanner Litestar stores; and MySQL and MariaDB `*_by_name` DDL queries. ([#1079](https://github.com/litestar-org/sqlspec/pull/1079))

**Deprecated:**

* Deprecated rarely used helpers for planned removal in `0.81.0`, including `ensure_arrow_table`, `PortalManager.get_instance`, `CreateMaterializedView.refresh_mode`, `BaseInputConverter`, `SQLResult.add_statement_result`, `append_wire_sqlcomment`, `merge_db2_table_lists`, `merge_teradata_table_lists`, `BigQueryMetadataScope.dataset_prefix`, `DataDictionaryMixin.get_cached_version`, `adbc_driver_manager_entrypoint`, `resolve_poll_interval`, and `extract_duality_etag`. ([#1079](https://github.com/litestar-org/sqlspec/pull/1079))

**Changed:**

* Loaded `click`, `rich-click`, `rich`, `sqlspec.config`, and migration modules on demand across `sqlspec.cli`, `sqlspec.migrations`, and `sqlspec.extensions.litestar`. Importing `SQLSpecPlugin` no longer loads CLI packages, and `sqlspec --help` no longer loads `sqlglot`. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* Added `-y` and `--yes` as aliases for `--no-prompt` on migration commands. Added `--no-package` to `sqlspec init`, hid the deprecated `adk` group from help, and ordered commands by workflow. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* `upgrade --dry-run` now prints the statements extensions would run without changing the database. Retired indexes are dropped only when the database reports they exist, and manual table-change errors name the column and statement to run. ([#1079](https://github.com/litestar-org/sqlspec/pull/1079))
* Shared common logic across drivers, extensions, and adapters (including `select_to_storage()`, session cleanup, catalog helpers, PostgreSQL event helpers, Db2 and pydrda Litestar base stores, and web extension teardown helpers) with no public API changes. ([#1078](https://github.com/litestar-org/sqlspec/pull/1078))
* Moved MySQL bulk-load encoding off the event loop, cached output converters, reduced per-row work across adapters, and loaded Prometheus and OpenTelemetry dependencies on first use. ([#1077](https://github.com/litestar-org/sqlspec/pull/1077))
* Explicit connection options now take precedence over the same key in `extra` across adapters, and `extra` accepts any `Mapping`. ([#1075](https://github.com/litestar-org/sqlspec/pull/1075))
* `parse_odbc_connection_string()` raises `ImproperConfigurationError` for malformed segments that were previously ignored. ([#1075](https://github.com/litestar-org/sqlspec/pull/1075))
* Removed connection options that installed drivers do not accept, including 15 `psqlpy` options, `asyncmy` `write_timeout`, `pymssql` and `sybase` `conv`, and `snowflake` `ocsp_fail_open`, `insecure_mode`, `network_timeout`, and `socket_timeout`. ([#1076](https://github.com/litestar-org/sqlspec/pull/1076))
* Replaced Teradata `sJson` with `sConnectParams` and Databricks `_user_agent_entry` with `user_agent_entry`. ([#1076](https://github.com/litestar-org/sqlspec/pull/1076))
* Unknown URL schemes and unsupported DSN options now raise `ImproperConfigurationError`. ([#1076](https://github.com/litestar-org/sqlspec/pull/1076))
* `mssql_python` applies `command_timeout` to the acquired connection separately from the login `timeout`. ([#1076](https://github.com/litestar-org/sqlspec/pull/1076))
* Updated the removal target for deprecated `0.77.0` APIs from `0.78.0` to `0.80.0`. This covers the Google ADK extension (`sqlspec.extensions.adk`, `sqlspec[adk]`, adapter ADK stores, `extension_config["adk"]`, and `sqlspec adk` CLI commands), `create_cache_key()`, deprecated `sqlspec.utils.type_guards` helpers, and the `try_hydrate_tuple_row*_to_msgspec()` wrappers. ([#1058](https://github.com/litestar-org/sqlspec/pull/1058))
* Added warm-path caches for filtered SQL, count and pagination rewrites, named-parameter execution, and CTE builder compilation. Built-in filters now generate deterministic bind names and run in `WHERE`, `ORDER BY`, and pagination order. ([#1055](https://github.com/litestar-org/sqlspec/pull/1055), [#1056](https://github.com/litestar-org/sqlspec/pull/1056))
* Switched table metadata introspection to a single dependency-ordered catalog query across SQL Server, Db2, Teradata, SQL Anywhere, and Sybase. ([#1056](https://github.com/litestar-org/sqlspec/pull/1056))
* Expanded unit test coverage across core compilation, builders, migrations, data dictionaries, storage, schema codecs, web extensions, and database adapters, added `Final` annotations across compiled module globals, and updated `tools/scripts/bench_subsystems.py` to freeze GC across rounds and wrap SQLite INSERT baselines in matching per-batch transactions. ([#1058](https://github.com/litestar-org/sqlspec/pull/1058))
* Upgraded locked dependencies in `uv.lock` (`adbc-driver-db2` 0.3.3, `authlib` 1.10.0, `cloud-sql-python-connector` 1.24.4, `fastapi` 0.168.4, `griffelib` 2.5.0, `httpcore2` 2.18.2, `httpx2` 2.18.2, `mkdocstrings-python` 2.0.12, `polyfactory` 3.5.1, `prek` 0.6.2, `psycopg` and `psycopg-binary` 3.3.11, `pyarrow-stubs` 26.0.1.20261223, `pygments` 2.21.1, `types-protobuf` 7.37.0.20261223, `types-psutil` 7.2.2.20261223, and `types-pytz` 2026.6.0.20261223). Excluded `pyarrow==27.0.0` across Arrow extras (`pyarrow>=14.0.1,!=27.0.0`) due to an upstream JSONL reader capacity regression on records larger than ~1 MiB ([apache/arrow#56351](https://github.com/apache/arrow/issues/56351)).

**Fixed:**

* `oracledb`: defaulted `homogeneous=False` when `externalauth=True` is configured without token auth (`access_token`, `token_auth`, `token_location`, `extra_auth_params`) across sync and async pools, enforced Thick-mode token-auth pool pairing, stripped `conn_class`/`pool` in `_create_pool()`, fixed `extra`/alias/`topology` precedence and `wallet_zip` cleanup, checked active Thick mode in `OracleAsyncConfig`, and required explicit TCPS for Deep Data Security.
* `adbc`: restored explicit top-level > `extra` precedence across sub-drivers (keeping `db_kwargs` highest), treated `None` as unset on Snowflake boolean options, parsed `bigquery://` URIs, fixed `auth_token_provider` handling on BigQuery/Oracle/FlightSQL/GizmoSQL, added PostgreSQL `user`/`db` aliases and integer `connection_timeout` checks, and validated Teradata `port` strings and Db2 `CONNECTTIMEOUT`.
* `bigquery`: rejected userinfo in `bigquery://` replica URLs, preserved primary `dataset_id` when replica URL omits path, redacted `project` in errors, copied `table_definitions` in `copy_job_config`, and copied `labels`.
* `spanner`: added `derive_pool()` alias overrides, wired `emulator_host` into `Client` when `SPANNER_EMULATOR_HOST` is unset, rejected `max_sessions` with `size` or `BurstyPool`, and validated Omni coupled options.
* `databricks`: mapped `client_id`/`client_secret` to `azure_client_id`/`azure_client_secret` for `azure-sp-m2m` and stripped them for other auth types.
* `snowflake`: rejected conflicting password/key and token/file auth combinations, matched `SNOWFLAKE://` replica URLs case-insensitively, cleared `private_key_password` during `derive_pool()`, and preserved `application=None`.
* `teradata`: fixed `username` vs `extra["user"]` precedence, preserved `extra` on `derive_pool(sConnectParams=...)`, parsed `sConnectParams` JSON `autocommit`, rejected blank `sConnectParams`, and validated `https_port`.
* `asyncpg`, `cockroach_asyncpg`, `psycopg`, `cockroach_psycopg`, `psqlpy`, and `pg8000`: fixed `derive_pool()` `extra`/alias/`dsn=None` handling, multi-host port reconciliation and parsing, `asyncpg` cloud connector `auth_token_provider` resolution, `cockroach_asyncpg` `--cluster=` deduplication and `server_settings` precedence, `psycopg`/`cockroach_psycopg` `kwargs=None`/`kwargs` precedence and async `open=None` handling, `cockroach_psycopg` `connection_class` stripping and `kwargs` option folding, `psqlpy` `configure` preservation, `prefer-standby` rejection, and `auth_token_provider` + `dsn` rejection, and `pg8000` `extra["dsn"]`, `unix_sock` clearing, `?connect_timeout=0` mapping, and `startup_params` merging.
* `aiomysql`, `asyncmy`, `mysqlconnector`, `pymysql`, `sqlite`, `aiosqlite`, and `duckdb`: fixed PyMySQL flat TLS verification defaults, `ssl=SSLContext` + flat TLS rejection, `ssl=True` rejection, `connect_timeout=None` stripping, and Cloud SQL `defer_connect`/option-file stripping; enforced `mysqlconnector` integer timeouts, `dns_srv=True` without `port`, `option_groups` requiring `option_files`, sync `failover` rejection, DSN `client_flags`/`tls_versions`/`tls_ciphersuites` parsing, `option_files`/`option_groups` derivation, and async `ssl_ca`/`ssl_cert`/`ssl_key` pairing; stripped `port=None` and rejected orphan `read_default_group` in `aiomysql`; preserved `autocommit=None` in `asyncmy`; cleared inherited `uri=True` on plain paths in `sqlite` and `aiosqlite`; validated DuckDB `:memory:` read-only and `read_only`/`access_mode` conflicts, preserved nested `config` over `extension_flags`, and resolved database aliases before replica validation.
* `mssql_python`, `pymssql`, `sybase`, `sqlanywhere`, `arrow_odbc`, `db2`, and `pydrda`: preserved `extra` for canonical alias-aware merging so top-level aliases beat `extra` without duplicate keywords; rejected non-integer or negative `pymssql`/`sybase` timeouts; tracked active process-wide `PoolingManager._config` accurately in `mssql_python` and stripped mixed-case `Driver`; canonicalized SQL Anywhere `links`/`commlinks`, `cs`/`charset`, and `enc`/`encryption` and rejected `host` with `links`/`commlinks`; fixed `arrow_odbc` `derive_pool()` routing for `connection_string` and unset `ArrowOdbcDriverFeatures`, Db2 dialect validation at init, and `entra_id` rejection on Db2; defaulted Db2 replica `read_only=None` to `True`; and validated `pydrda` `use_ssl` with `ssl_client_cert_path` and duplicate DSN query keys.
* `pg8000` and `snowflake`: kept explicit top-level DSN overrides ahead of `extra` endpoint identity keys in `pg8000` `merge_derive_overrides()`, and kept top-level `private_key_passphrase` ahead of `extra["private_key_password"]` and `extra["private_key_file_pwd"]` in `snowflake` direct and derived configs. ([#1085](https://github.com/litestar-org/sqlspec/pull/1085))
* `oracledb`, `databricks`, `aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`, `mssql_python`, `arrow_odbc`, and `adbc`: kept `extra` intact into `oracledb` `build_connection_config()` and skipped `extra` endpoint keys when top-level DSN/topology/endpoint options are set; stripped shadowed keys from same-call `extra` in `databricks` `derive_pool()` and removed `access_token` under `databricks-oauth` and `azure-oauth`; stripped stale `extra` endpoint keys on explicit DSN/`connection_string` overrides in `derive_pool()` across MySQL, `mssql_python`, `arrow_odbc`, and `adbc`; and cleared inherited canonical keys when `aiomysql`, `asyncmy`, `pymysql`, or `mysqlconnector` `derive_pool()` overrides aliases via `extra`. ([#1086](https://github.com/litestar-org/sqlspec/pull/1086))
* `oracledb`: ignored `extra["topology"]` when `connection_config["extra"]` also sets a non-`None` endpoint key (`dsn`, `url`, `connection_string`, `host`, `port`, `service_name`, `sid`, or `protocol`), preventing `topology` retry settings and derived TNS descriptions from leaking onto the other endpoint while keeping `extra["protocol"]` with `extra["dsn"]`. ([#1087](https://github.com/litestar-org/sqlspec/pull/1087))
* Fixed alias registration for `make-migration` and `database` on plain Click without modifying `click.Group` globally. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* Routed CLI configuration errors to stderr and escaped exception text before rendering. ([#1082](https://github.com/litestar-org/sqlspec/pull/1082))
* Fixed `StatementConfig.replace()` mutating the original validator, bounded internal caches with `clear_all_caches()` clearing them, made Oracle `MERGE` check every row when inferring column types, made free-threaded cache access and `provide_pool()` locking thread-safe, tracked `aiosqlite` transaction state off the event loop, marked BigQuery transactions active only after start, stopped failed `ack()` calls from triggering `nack()`, committed Litestar session renewals on owned connections (with Oracle reading before commit), and made Snowflake `select_to_arrow(..., native_only=True)` raise when native Arrow results are unavailable. ([#1077](https://github.com/litestar-org/sqlspec/pull/1077))
* Standardized connection and DSN error messages across adapters. ([#1075](https://github.com/litestar-org/sqlspec/pull/1075))
* `derive_pool()` `extra` overrides replace inherited connection options. ([#1075](https://github.com/litestar-org/sqlspec/pull/1075))
* Aligned connection and pool options with the installed driver across adapters. ([#1076](https://github.com/litestar-org/sqlspec/pull/1076))
* Fixed transformer error propagation, cache isolation, and parameter conversion and rebinding across `SQL`, `StatementConfig`, `SQLProcessor`, and `ParameterProcessor`. Fixed `QueryBuilder` identifier quoting, dialect-aware `WHERE` parsing, CTE cache keys, `Values` batches, `MERGE` type widening, DDL clauses, and Sybase, Teradata, and Db2 dialect generation. ([#1055](https://github.com/litestar-org/sqlspec/pull/1055), [#1056](https://github.com/litestar-org/sqlspec/pull/1056))
* Fixed `CursorFilter`, `LimitOffsetFilter`, `select_with_total()`, `execute_many()`, `split_sql_script()`, and `sqlcommenter` edge cases, including non-transactional SQLite directives, Oracle slash terminators, and trailing line comments. ([#1055](https://github.com/litestar-org/sqlspec/pull/1055))
* Closed checkout and cancellation races in `AsyncBoundedConnectionPool` and `SyncTaskConnectionPool`, fixed transaction and read-routing bugs in `SQLSpecAsyncService` and `SQLSpecSyncService`, updated `SpanManager.end_span()` to clean up on `BaseException` cancellations, and fixed dialect literal redaction. ([#1055](https://github.com/litestar-org/sqlspec/pull/1055))
* Made `stamp`, `squash`, and `fix` atomic in `SyncMigrationCommands` and `AsyncMigrationCommands`. Fixed lock and lease checks in `BaseMigrationTracker`, kept `current` and dry-run modes read-only, updated `DDLStateFolder` validation, made `read_git_ref_migration_files()` raise when a ref read fails, fixed `SQLFileLoader` caching, and routed `sqlspec` CLI errors to stderr. ([#1056](https://github.com/litestar-org/sqlspec/pull/1056))
* Fixed catalog SQL and data dictionary queries across Oracle, MySQL, MariaDB, CockroachDB, Spanner, BigQuery, MSSQL, DuckDB, PostgreSQL, Db2, Teradata, SQL Anywhere, and Sybase. Rewrote MSSQL correlated subqueries as `OUTER APPLY` joins, and fixed dialect selection and sequence resync quoting in `sqlspec.utils.fixtures`. ([#1056](https://github.com/litestar-org/sqlspec/pull/1056))
* Fixed symlink containment checks, recursive root-delete guards, Arrow reader closing, and shard column checks across `LocalStore`, `FSSpecBackend`, `ObStoreBackend`, and `load_from_storage()`. Replaced backtracking glob matching with a polynomial matcher in `sqlspec.storage._paths`. ([#1057](https://github.com/litestar-org/sqlspec/pull/1057))
* Aligned hydration, union unwrapping, and dumping behavior across `MsgspecCodec`, `AttrsCodec`, `DataclassCodec`, `MsgspecSerializer`, and `schema_dump()`. ([#1057](https://github.com/litestar-org/sqlspec/pull/1057))
* Fixed claim verification and lease rollback in `AsyncTableEventQueue` and `SyncTableEventQueue`, shutdown error handling in `AsyncEventChannel`, and session, store, and tenant teardown across Litestar, Starlette, FastAPI, Flask, and Sanic. ([#1057](https://github.com/litestar-org/sqlspec/pull/1057))
* Fixed transaction state, exception mapping, pooling, cache-hit execution, bulk loading, and dialect parity across `asyncpg`, `psycopg`, `psqlpy`, `pg8000`, `cockroach_asyncpg`, `cockroach_psycopg`, `aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`, `sqlite`, `aiosqlite`, `duckdb`, `oracledb`, `db2`, `pydrda`, `mssql_python`, `pymssql`, `sybase`, `sqlanywhere`, `adbc`, `arrow_odbc`, `bigquery`, `spanner`, `snowflake`, `teradata`, and `databricks`. ([#1057](https://github.com/litestar-org/sqlspec/pull/1057))

### v0.78.0 - Dual Litestar 2/3 support, declared JSON coercion, and free-threading fixes

**Added:**

* Added dual compatibility for Litestar 2.23+ and Litestar 3.0 in `sqlspec.extensions.litestar` using feature detection instead of version string parsing. On Litestar 3.0, `SQLSpecPlugin` registers `Provider` instances with `sync_to_thread=False`, app-scoped synchronous pool lookups when `"app"` scope is enabled, `ASGIConnection` wrappers instead of `Scope` injection, and automatic typed dependency providers for unique concrete pool, connection, and driver types delegating to each named provider (skipping `object`, `Any`, `NoneType`, union annotations, shared types across configurations, and existing keys). Added a bounded fallback cache in `route_tenant_plan()` for slotted handlers without `__weakref__`, switched `SQLSpecPlugin` to inherit from `InitPlugin`, and updated `litestar[cli]` and `httpx>=0.29` in the `test` dependency group. ([#926](https://github.com/litestar-org/sqlspec/issues/926))
* Added `declared_json_coercer` on `ParameterStyleConfig` plus `register_param_wrapper()` and `is_registered_json_wrapper()` in `sqlspec.core.parameters._declared`. Declared `-- param: <name> json` and `jsonb` values now accept `tuple`, unwrap `TypedParameter`, recognize adapter-native JSON and LOB wrappers (`psycopg.types.json.Json`, `psycopg.types.json.Jsonb`, `psqlpy.extra_types.JSONB`, `OracleJson`, `OracleClob`, `OracleBlob`), keep raw `str` values untouched for pre-encoded JSON text, and coerce `dict`, `list`, `tuple`, `int`, `float`, and `bool` values across `psycopg`, `cockroach_psycopg`, `pg8000`, `psqlpy`, `adbc`, `oracledb`, `bigquery`, and `spanner`. Also forwarded inline `JSON`/`JSONB` `parameter_casts` handling across `psycopg`, `cockroach_psycopg`, `pg8000`, and `adbc`, and wrapped JSON-tagged `TypedParameter` values via `spanner_json()` in `coerce_params_for_spanner()`. ([#1045](https://github.com/litestar-org/sqlspec/issues/1045))
* Added `enable_free_threaded_pool_tuning` (default `True`) to `PsycopgDriverFeatures` and `CockroachPsycopgDriverFeatures` to scale unset sync pool `max_size` and `num_workers` from `os.cpu_count()` when running without the GIL, serialized initial `AdaptersMap` JSON codec registration on free-threaded runtimes, published `_pgvector_available` after all sibling extension flags in `PsycopgSyncConfig` and `PsycopgAsyncConfig`, added a once-per-process free-threaded runtime diagnostic log, and extended the Python `3.14t` workflow job with a `psycopg` import probe and adapter unit test checks when installed. ([#1035](https://github.com/litestar-org/sqlspec/issues/1035))
* Added `delete_many_sync()`, `delete_many_async()`, and `missing_ok` on `delete_sync()` and `delete_async()` across `LocalStore`, `FSSpecBackend`, `ObStoreBackend`, `ObjectStoreBase`, and `ObjectStoreProtocol` (plus `AsyncDeleteProtocol`), and extended `ObStoreBackend.delete_sync(..., recursive=True)` and `delete_async(..., recursive=True)` to non-local stores with exact-key and prefix-boundary filtering. ([#1050](https://github.com/litestar-org/sqlspec/issues/1050), [#1054](https://github.com/litestar-org/sqlspec/pull/1054))

**Changed:**

* Replaced all remaining non-ADK production `assert` statements under `sqlspec/` with explicit runtime checks and narrowed locals so compiled and interpreted behavior stay aligned. Note that the deprecated Google ADK extension remains included in this release to keep `v0.78.0` non-breaking.
* Moved `pgvector`, `paradedb`, and `pg_textsearch` generator hooks from mutating `PostgresGenerator.TRANSFORMS[exp.Operator]` globally to cached per-instance `_dispatch` overlays. Added `type(x) is dict` guards ahead of `isinstance(..., Mapping)` checks, short-circuited Db2 lock AST scans, reused `_fork_state.pid` in `SyncLoopShardedResource`, `AsyncLoopShardedResource`, and `_AsyncExecutorManager`, skipped redundant `exists()` and `.resolve()` calls in `LocalStore`, removed unused private helpers, and expanded `tools/scripts/pgo_training.py`.

**Fixed:**

* Fixed `SyncMigrationCommands.verify()` and `AsyncMigrationCommands.verify()` to stay read-only when legacy checksums or older tracking tables are present, leaving legacy checksum re-recording to `upgrade()`, `downgrade()`, and `fix()`. ([#1047](https://github.com/litestar-org/sqlspec/issues/1047))
* Fixed `MigrationCommandsCore._plan_version_reconciliation()` to pass `self._context_dialect()` into `_classify_squash_state()` so same-version squash reconciliation matches `_evaluate_verification()` on dialect-specific SQL. ([#1048](https://github.com/litestar-org/sqlspec/issues/1048))
* Forwarded `declared_parameters` in sync and async `execute_many()` calls and validated every `Mapping` row during `execute_many` instead of gating on `dict` for the first row only. ([#1045](https://github.com/litestar-org/sqlspec/issues/1045))
* Closed remaining thread-safety races across `SQLProcessor` caches and `_DIALECT_INSTANCE_CACHE`, parameter coercion and rebind caches, `_StatementPipeline._metrics`, cache configuration and free-threaded `LRUCache`/`QueryCache` reads, `sqlcommenter._QUOTE_CACHE`, `QueryBuilder._DEFAULT_STATEMENT_CONFIG_CACHE`, serializer singletons, `register_postgres_extension_operators()`, `spanner/_parsers.py` tables, `_LITESTAR_NUMPY_ARRAY_TYPE`, and Litestar/FastAPI `DependencyCache`. ([#1035](https://github.com/litestar-org/sqlspec/issues/1035))
* Fixed `LocalStore.glob_sync()` mid-pattern `**` matching, local backend URI rooting for extensionless glob paths (via `has_glob_magic()` and `strip_glob_root()`), `FSSpecBackend` `_OBJECT_STORE_PROTOCOLS` (`s3a`, `abfs`, `abfss`) and directory filtering on `list_objects_sync(recursive=False)`, and `ObStoreBackend.is_path_sync()` prefix boundary checks.
* Fixed `OracleAsyncAQHub._pool_destroying_hook()` to delegate to `shutdown()`, updated `OracleSyncAQHub.shutdown()` and `OracleAsyncAQHub.shutdown()` to set `_shutting_down` before waiting on the connection lock (handling concurrent shutdown callers safely), and updated `PsqlpyListenerHub` to release its lock before awaiting the readiness probe and log readiness probe timeouts at warning level.
* Fixed `sqlspec.storage.errors` (`is_missing_error()` and `raise_storage_error()`) to normalize `gcsfs` batch delete HTTP 404 `OSError` payloads and `HttpError(code=404)` to `FileNotFoundInStorageError`, and added per-key fallback when `FSSpecBackend` or `ObStoreBackend` batch and idempotent recursive deletes hit missing-object errors during concurrent prefix pruning. ([#1050](https://github.com/litestar-org/sqlspec/issues/1050), [#1054](https://github.com/litestar-org/sqlspec/pull/1054))
* Fixed `sqlspec.adapters.adbc.core.create_mapped_exception()` to map DuckDB `IO Error` and `Out of Memory` diagnostics to `OperationalError` before falling back to `AdbcStatusCode.INVALID_ARGUMENT` (`DataError`), while preserving `AdbcStatusCode.IO` (`DatabaseConnectionError`) and timeout or cancellation classification. ([#1051](https://github.com/litestar-org/sqlspec/issues/1051), [#1054](https://github.com/litestar-org/sqlspec/pull/1054))
* Fixed `AsyncpgListenerHub._ensure_connection_locked()` to catch `asyncpg.InterfaceError` from `Connection.is_closed()` on released pool proxies, clear `_connection` and `_connection_cm` before releasing the context manager, and skip reconnecting when the hub is shutting down. ([#1052](https://github.com/litestar-org/sqlspec/issues/1052), [#1054](https://github.com/litestar-org/sqlspec/pull/1054))

### v0.77.1 - Backend-relative storage listing and glob keys

**Changed:**

* `FSSpecBackend` and `ObStoreBackend` now return sorted POSIX keys relative to the backend root and `base_path` from `list_objects_sync()`, `list_objects_async()`, and `glob_sync()`, matching `LocalStore` and local `ObStoreBackend`. Returned keys omit `base_path`, bucket prefixes, local roots, exact-root markers, out-of-base entries, and leading slashes (on `FSSpecBackend` with an empty `base_path`, leading slashes are stripped only when the filesystem declares `root_marker == "/"`). Remove any caller-side workaround that strips those prefixes before passing listed or globbed keys back into reads or `resolve_uri()`. ([#1043](https://github.com/litestar-org/sqlspec/issues/1043), [#1044](https://github.com/litestar-org/sqlspec/pull/1044))

**Fixed:**

* Resolved each relative key returned by `glob_sync()` in `FSSpecBackend.stream_arrow_sync()` and `ObStoreBackend.stream_arrow_sync()` before opening the object, and documented the backend-relative key contract on `ObjectStoreProtocol` and `ObjectStoreBase`. Fixed `ObStoreBackend.glob_sync()` when `base_path` starts with `/` or contains glob characters and when non-local patterns start with `/`, fixed the depth filter in the `ObStoreBackend.list_objects_async()` non-recursive fallback for stores without `list_with_delimiter_async`, returned `[]` early from `FSSpecBackend.glob_sync("")`, and formatted `LocalStore` listing and glob keys with POSIX separators on Windows. ([#1043](https://github.com/litestar-org/sqlspec/issues/1043), [#1044](https://github.com/litestar-org/sqlspec/pull/1044))

### v0.77.0 - Runtime performance, native asyncio concurrency, ADK deprecation, mypy 2.5.0, and CI canary funnel

**Breaking changes:**

* Relocated and consolidated internal and utility modules without compatibility re-exports. Update imports when upgrading from v0.76.2: ([#1037](https://github.com/litestar-org/sqlspec/pull/1037))

    | Removed or relocated | Use instead |
    | --- | --- |
    | `sqlspec.core.CorrelationExtractor`, `sqlspec.core.correlation` | `sqlspec.utils.correlation.CorrelationExtractor` |
    | `sqlspec.utils.type_converters` | `sqlspec.core.type_converter` |
    | `sqlspec.core.parameters._types.hash_callable` | `sqlspec.core.type_converter.hash_callable` |
    | `sqlspec.utils.arrow_helpers.encode_arrow_batch_pg_binary`, `iter_pgcopy_binary_chunks`, `iter_pgcopy_binary_chunks_async` | `sqlspec.driver` (or `sqlspec.driver._wire_arrow`) |
    | `sqlspec.utils.arrow_helpers.PG_BINARY_COPY_HEADER`, `PG_BINARY_COPY_TRAILER` | `sqlspec.driver._wire_arrow` |
    | `sqlspec.utils.arrow_helpers.oracle_df_to_arrow_table`, `coerce_oracle_df_to_arrow_table`, `coerce_oracle_df_to_arrow_batches`, `oracle_df_batches_to_arrow_reader` | `sqlspec.adapters.oracledb` (or `sqlspec.adapters.oracledb.core`) |

**Deprecated:**

* Deprecated the Google ADK extension (`sqlspec.extensions.adk`, `sqlspec[adk]`, `ADKConfig`, `extension_config["adk"]`, adapter `*ADKStore`/`*ADKMemoryStore`/`*ADKArtifactStore` classes, `sqlspec.extensions.adk.maintenance` pruning helpers, and `sqlspec adk` CLI commands) in SQLSpec `0.77.0` for removal in `0.78.0`. Entry points now emit `DeprecationWarning`, `sqlspec adk` and `sqlspec adk memory` help text is prefixed with `[Deprecated]`, and running `sqlspec adk` prints a deprecation notice. Use `google-adk`'s built-in `DatabaseSessionService`, `SqliteSessionService`, `SqliteMemoryService`, `GcsArtifactService`, `FileArtifactService`, and `FsspecArtifactService` instead. ([#1039](https://github.com/litestar-org/sqlspec/pull/1039))

**Added:**

* Consolidated event-loop discovery, thread-pool bridging, portal management, and cancellation-safe cleanup into `sqlspec.utils.concurrency` (`create_event_loop`, `create_runner`, `run_async`, `shield_cleanup`, `checkpoint`, `current_task_id`, `PortalProvider`, `PortalManager`, `CapacityLimiter`, `SyncLoopShardedResource`, `AsyncLoopShardedResource`). Added `SQLSPEC_LOOP` backend selection (`auto`, `asyncio`, `uvloop`, `winloop`, `rloop`, `zuvloop`, or `module:factory`) with automatic GIL quarantine on free-threaded Python. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Extracted compiled `sqlspec.driver._pool` shared synchronous connection pool primitives across synchronous adapters. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Added permanent AST architectural import boundary checks (`tests/unit/test_import_boundaries.py`), parameterized adapter unit contract suites (`tests/unit/adapters/_contracts/`), multi-threaded and free-threaded stress tests (`tests/unit/core/test_free_threading.py`), and a non-blocking Python `3.14t` (`PYTHON_GIL=0`, `--only-binary :all:`) job in `.github/workflows/ci-full.yml`. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Recorded `metadata.environment` (`python_version`, `platform`, `cpu_count`, `packages`, `sqlglot_version`, `driver_versions`, and `service_id`) in `tools/scripts/bench_subsystems.py` JSON output, matching `tools/scripts/bench.py`. ([#1042](https://github.com/litestar-org/sqlspec/pull/1042))

**Changed:**

* Removed runtime and test `anyio` usage in favor of standard-library `asyncio` and `sqlspec.utils.concurrency`. Test execution now uses scoped `asyncio.Runner(loop_factory=create_event_loop)` instances with `-p no:anyio` and a global Ruff `TID251` ban on `anyio` imports. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Optimized core execution, parameter dispatch, serialization, and compiled hot paths. Eliminated `QueryCache` alternating-query eviction stalls and unified `StatementCacheHolder` with `_execute_many_cache`. Added O(1) coercion dispatch, precomputed parameter slots, native `librt` primitives, faster PostgreSQL binary COPY framing, free-threading locks, and deferred import cascades. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Consolidated declarative Litestar session and Events store templates, removed dead internal helpers and `*_impl`/`*Impl` identifiers, and adopted `Final`, `@final`, and `acyclic=True` with isolated PyArrow boundaries across compiled modules. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Modularized shared integration contracts into `tests/integration/adapters/_shared/behaviors/` and `tests/integration/fixtures/cases/`, onboarding all adapter families onto `test_shared.py` with `CONTRACT_OWNED_REMOVED_TEST_PATHS`. Added `SHARD_EMBEDDED` and `SHARD_LOCAL_ENTERPRISE`, adopted `pytest-databases>=0.22.0` with embedded PostgreSQL and xdist template isolation, and retired legacy `mypy 2.5.0` compiled workarounds. Expanded `canary-mypyc` to run compiled unit and containerless embedded suites, enforced coverage floors with `sigterm = true`, and re-enabled strict `mypy` checks on `_contracts/` and `_shared/`. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Documented `tools/hatch_build.py` behavior, cross-platform `librt` lockfile limitations, and removal criteria in `docs/releases.md` and `docs/learn/performance.md`, and noted that the committed `subsystems.json` snapshot predates recorded host metadata. ([#1042](https://github.com/litestar-org/sqlspec/pull/1042))
* Moved compiled PostgreSQL binary row-frame encoding from `sqlspec/utils/_pgcopy_binary.py` to `sqlspec/driver/_wire.py` (`BinaryRowWriter`, `FixedWireColumn`, `VarlenWireColumn`, `FallbackWireColumn`, `encode_binary_rows`). It now uses `librt.strings.write_i16_be` and `write_i32_be`, centralized `to_json()` encoding, and `prefix_byte` and signed 32-bit length checks. ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))
* Switched compiled weakref-only classes (`SQLSpec`, `MssqlPythonConnectionPool`, `_ConnectionIdentity`, `_ProfilePathGuard`, `StatementCacheHolder`) from `native_class=False` to `weakrefs=True` and moved `sqlspec.core.cache` from `WeakKeyDictionary` to `WeakSet`. Dropped the `Coroutine` base from `_DeferredCall`, marked `_DeferredCall`, `_MethodProxy`, `_DuckDBFetchManyBatch`, and `_DuckDBFetchManyReader` as `@final`, and enabled `librt.base64` with a `base64` fallback in `sqlspec.utils.routing`. ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))
* Moved `sqlspec/utils/tenant/_postgres.py` and `_mssql.py` into `sqlspec/core/tenant/`, and renamed `sqlspec/core/_operators.py` to `sqlspec/core/_sqlglot_transforms.py`. Replaced `@contextmanager` on `CorrelationContext.context()` and `correlation_context()` with the native `@final` `CorrelationScope` class in `sqlspec.utils.correlation`. Replaced `TypeDispatcher` lookup in `_DecimalNormalizer.__call__` with direct `isinstance` checks, and moved Oracle DataFrame-to-Arrow helpers into `sqlspec/adapters/oracledb/core.py` while keeping all four exports on `sqlspec.adapters.oracledb`. ([#1037](https://github.com/litestar-org/sqlspec/pull/1037))
* Kept PostgreSQL COPY binary Arrow framing interpreted in `sqlspec/driver/_wire_arrow.py` with lazy exports on `sqlspec.driver` (`encode_arrow_batch_pg_binary`, `iter_pgcopy_binary_chunks`, `iter_pgcopy_binary_chunks_async`). Removed the private pass-through wrappers from `CommonDriverAttributesMixin`, replaced `_AsyncBytesIterator` with an async generator in `iter_pgcopy_binary_chunks_async`, and hoisted `prefix_byte` out of inner row loops in `sqlspec/driver/_wire.py`. ([#1037](https://github.com/litestar-org/sqlspec/pull/1037))
* Removed inaccurate DuckDB vector and hybrid RRF entries from `docs/integrations/adk.md` and added deprecation and migration notices across the ADK integration and reference docs. ([#1039](https://github.com/litestar-org/sqlspec/pull/1039))
* Restructured GitHub Actions workflows (`.github/workflows/ci.yml`, `test-build.yml`, `publish.yml`) with a Python 3.14 `test-canary` and Linux `canary-mypyc` funnel, path-scoped integration shards, and staged MyPyC wheel builds (Linux, then Windows, then macOS) with folded wheel smoke checks. Added the manual `ci-full.yml` workflow, removed Docker image save/load caching, and unified `.venv` cache keys. ([#1030](https://github.com/litestar-org/sqlspec/issues/1030), [#1034](https://github.com/litestar-org/sqlspec/pull/1034))
* Registered `repo_meta`, `alloydb`, `cockroach`, `gizmosql`, `mariadb`, `oracle_18c`, and `oracle_adb` pytest markers and added `--only-backends`, `--run-mariadb-tests`, `--run-alloydb-tests`, `--run-oracle-18c-tests`, and `--run-oracle-adb-tests` CLI flags. BigQuery and Spanner now require explicit flags or env vars instead of `CI=true`. Aligned `Makefile` `SHARD_*` targets and `coverage` with `ci.yml`, and upgraded `pytest-databases` from `0.21.0` to `0.22.0` with PostgreSQL 19 default images and relaxed container durability settings. ([#1030](https://github.com/litestar-org/sqlspec/issues/1030), [#1034](https://github.com/litestar-org/sqlspec/pull/1034))
* Raised the `mypy` floor to `>=2.5.0` in `pyproject.toml`, excluded `mypy` from `exclude-newer`, and upgraded locked dependencies (`mypy` 2.5.0, `asyncmy` 0.3.0, `cibuildwheel` 4.4.0, `cryptography` 51.0.1, `databricks-sql-connector` 4.11.0, `fastapi` 0.166.0, `filelock` 4.4.1, `google-api-core` 2.46.0, `google-auth` 2.63.4, `google-cloud-core` 2.9.0, `google-cloud-storage` 3.18.0, `google-genai` 3.9.0, `msal` 1.40.0, `prek` 0.6.1, `psycopg` 3.3.10, `psycopg-pool` 3.3.4, `snowflake-connector-python` 5.3.0, `uvicorn` 0.56.0, `uvloop` 0.24.0, `zensical` 0.1.6, and companion packages). ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))

**Fixed:**

* Fixed partial startup pool cleanup in Starlette `SQLSpecPlugin.lifespan` by moving pool creation inside the `try` block and closing only already-opened configs on failure. ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))
* Exported `db_replica_connection_provider_maker`, `db_replica_pool_provider_maker`, `db_replica_session_provider_maker`, and `db_routing_session_provider_maker` in `sqlspec.extensions.litestar.handlers.__all__`. ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))
* Resolved `mypy` 2.5.0 diagnostics across `sqlspec/dialects/spanner/_parsers.py`, `sqlspec/extensions/litestar/cli.py`, `sqlspec/extensions/litestar/handlers.py`, `sqlspec/extensions/starlette/extension.py`, and `sqlspec/adapters/asyncmy/driver.py`, extracting `_remove_asyncmy_temp_dir` for Python 3.12-3.15 `shutil.rmtree` stubs. ([#1036](https://github.com/litestar-org/sqlspec/pull/1036))
* Assigned all container attributes on `StatementCacheHolder` and `SQLSpec` before seeding passthrough types, registering in `_live_instances`, or attaching the `atexit` hook so neither instance escapes half-initialized. ([#1037](https://github.com/litestar-org/sqlspec/pull/1037))
* Fixed compiled-runtime bugs on `mypy 2.5.0` wheels, including `TypeCoercionCapabilities` and `CacheConfig` `Final` mutability and `LRUCache.get_raw` tuple identity checks. Added `__reduce__` pickling and deepcopy support for `OperationProfile`, `CompiledSQL`, `CacheKey`, `ExplainOptions`, `DecodedCursor`, `StackOperation`, `StatementStack`, and `BuiltQuery`. Fixed DDL validation, `Portal` timeouts, ADK pruning, Litestar `require_tenant` sentinels, `driver._wire` `bytearray` encoders, Pydantic column sequences, CockroachDB rollback `__context__`, and `mypyc_smoke.py` `OSError` guards. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Fixed `ParameterProcessor` and `ParameterValidator` pickling and deepcopy via `__reduce__` and preserved `SQLCommenter` wire SQL on cache hits. Unlocked Oracle raw-select without double execution, unlocked ADBC and Psqlpy `execute_many` cache-hit executors, rebound `ProcessedState` sentinels, and aligned flat batch hydration with defaulted renamed JSON fields. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Fixed sync pool nested-discard and exception-safety cleanup, `FILE://` storage pipeline cache checks, `asyncpg` metadata copy-on-write mutation, and optional native driver `OSError` guards during test collection. ([#1041](https://github.com/litestar-org/sqlspec/pull/1041))
* Reordered includes in temporary MyPyC copies of `librt_random_api.c`, `librt_random_api.h`, and `librt_threading_api.h` in `tools/hatch_build.py` so `Python.h` precedes standard C headers. This change fixes `_POSIX_C_SOURCE` redefinition failures on Linux Python 3.15 wheel builds and on newer glibc hosts building Python 3.11 through 3.14. ([#1042](https://github.com/litestar-org/sqlspec/pull/1042))
* Closed compiled and pure-Python hot-path regressions across binary `COPY` framing, concurrency, serialization, caching, schema hydration, type guards, and raw-select dispatch. `BinaryRowWriter` and `encode_binary_rows` run the unboxed `librt` loop and `vec` offset materialization only when `sqlspec.driver._wire` is compiled, falling back to chunked column-wise `bytes` interleaving otherwise. `CapacityLimiter` caches the last `(pid, weakref(loop), semaphore)` entry with `os.register_at_fork` PID tracking to avoid locking and `WeakKeyDictionary` lookups on same-loop hits. `MsgspecSerializer` uses per-thread encoders only when the GIL is disabled, `to_json` calls the cached serializer directly, and `DEFAULT_TYPE_ENCODERS` point lookups no longer import unloaded optional packages. `QueryCache.get` promotes a non-last key after two consecutive below-capacity hits under the lock, and `LRUCache.get_raw` performs a single locked lookup at capacity. `MsgspecCodec.hydrate_rows` reuses a single keyword dict for `kw_only=True` structs and uses batch `msgspec.convert` on interpreted batches of 16 or more rows without a custom `dec_hook`. `to_value_type` checks converter identity before `isinstance`, `is_msgspec_struct` rejects common built-ins without reading `__origin__`, and `SyncDriverAdapterBase` and `AsyncDriverAdapterBase` inline raw-select attribute checks with a positional `cached` argument in `run_cached_execution`. ([#1042](https://github.com/litestar-org/sqlspec/pull/1042))
* Added cold-path locking to `StatementPipelineRegistry` and `_allocate_pipeline_epoch` for free-threaded Python. Passed `--no-cache` on local `--find-links` wheel installs in CI workflows and installed `editables` in the Python `3.14t` editable setup. ([#1042](https://github.com/litestar-org/sqlspec/pull/1042))

### v0.76.2 - Cache holder weak references, adapter config reuse, and channels subscribe readiness

**Fixed:**

* Fixed ephemeral `StatementCacheHolder` retention and per-session `StatementPipelineRegistry` misses. Switched `_statement_cache_holders` in `sqlspec.core.cache` to weak token references on native holders, bounded `StatementConfig._dialect_variants`, and cleared rebind, type-coercion, and NULL-pruning caches in `clear_all_caches()`. Implemented value-based `__eq__`, `__hash__`, and `__reduce__` across parameter callable wrappers (`_TupleAdapter`, `_NullPruningTransform`, `_LiteralInliningTransform`, `_JsonListConverter`, `_JsonTupleConverter`, `_DecimalNormalizer`, `_SnowflakeTupleConverter`). Aligned `ParameterStyleConfig` and `StatementPipelineRegistry` callable hashing and equality, and preserved `StatementConfig` identity and `derive_pool()` holder sync in `AdbcDriver`, `AdbcConfig`, `ArrowOdbcDriver`, and `ArrowOdbcConfig`. ([#1028](https://github.com/litestar-org/sqlspec/issues/1028))
* Fixed `SQLSpecChannelsBackend.subscribe()` returning before listener subscriptions were ready. Awaited listener registration on the stream worker task across `AsyncEventChannel.subscribe()`, `AsyncpgListenerHub`, `PsycopgAsyncListenerHub`, `PsqlpyListenerHub`, and `OracleAsyncAQHub` before resolving `subscribe()`, rolled back partial registrations on task cancellation, and propagated startup errors. ([#1027](https://github.com/litestar-org/sqlspec/issues/1027))

### v0.76.1 - Compiled hot-path optimizations, unified tuple hydration, msgspec alignment, and adapter fixes

**Added:**

* Added `enable_lowercase_column_names` (`bool`, default `False`) on `SybaseDriverFeatures` / `SybaseConfig` to normalize all-uppercase ASCII column names on Sybase ASE. ([#1009](https://github.com/litestar-org/sqlspec/issues/1009), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))
* Added `max_idle_task_connections` (`int`, default `8`, `0` disables) on `DuckDBPoolParams` / `DuckDBConnectionPool` to bound idle asyncio task connections retained for reuse. ([#1008](https://github.com/litestar-org/sqlspec/issues/1008), [#1014](https://github.com/litestar-org/sqlspec/pull/1014), [#1018](https://github.com/litestar-org/sqlspec/pull/1018))
* Added unified direct tuple-row hydration (`try_hydrate_tuple_rows()`, `try_hydrate_tuple_row()`) across `msgspec.Struct`, Pydantic v2 `BaseModel`, `dataclass`, and `attrs` schemas in `SQLResult` (`all()`, `get_data()`, `get_first()`, `one()`, `one_or_none()`) and warm sync/async `select*`/`fetch*` paths without intermediate dictionary allocation, and delegated flat `msgspec.Struct` dumps with `exclude_unset=False, wire_format=False` to `msgspec.structs.asdict()`. ([#1000](https://github.com/litestar-org/sqlspec/issues/1000), [#1013](https://github.com/litestar-org/sqlspec/issues/1013), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))

**Changed:**

* Eliminated redundant UTF-8 transcoding in SQLite and aiosqlite JSON converters (`bytes` fast path and default `to_json`/`from_json`), routed `convert_json()` and cursor JSON codecs through centralized `msgspec` shims in `sqlspec._typing`, and cached `to_json` resolution in `sqlspec.utils.arrow_helpers`. ([#998](https://github.com/litestar-org/sqlspec/issues/998))
* Adopted `msgspec` `encode_lines`/`decode_lines` (gated on `msgspec >= 0.23.0`) for `to_jsonl()`/`from_jsonl()`, fixture loaders, and migration table exports, and routed default BigQuery and Spanner JSON parameter normalization through `msgspec.to_builtins()`. ([#999](https://github.com/litestar-org/sqlspec/issues/999))
* Tightened recursive scalar-container checks in `sqlspec.utils.schema`, hoisted `numpy.ndarray` lookups behind `sys.modules`, added primitive-only fast paths skipping `dec_hook`/`from_attributes`, and snapshotted `_LazyTypeEncoders` as a plain `dict` with exact-type probing before MRO traversal in `_EncHook`. ([#1001](https://github.com/litestar-org/sqlspec/issues/1001))
* Reduced non-database CPU overhead across compiled `core`, `builder`, `driver`, `storage`, `service`, `observability`, and `utils` modules using `librt` primitives (`Lock`, `time.time`, `BytesWriter`, `StringWriter`, `base64`) with stdlib fallbacks, enabled warm raw-select cache hits on `SyncDriverAdapterBase` and `AsyncDriverAdapterBase`, optimized `QueryBuilder.to_statement()` and `execute_many()`, and split `sqlspec.utils.schema` into compiled submodules (`_attrs`, `_coercers`, `_dataclass`, `_hydration`, `_msgspec`, `_numpy`, `_pydantic`). ([#1012](https://github.com/litestar-org/sqlspec/issues/1012), [#1013](https://github.com/litestar-org/sqlspec/issues/1013), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))
* Updated MyPyC packaging and startup configuration: switched `mypy-args` to `--follow-imports=silent`, enabled `strip_asserts = true`, added an opt-in custom build hook (`tools/hatch_build.py`, shipped in sdists via `force-include`) emitting `Requires-Dist: librt>=0.17.0` only for compiled wheels, added `msgspec` and `librt` to PGO training profiles, and removed eager `_COMPILED` warmup loops and SQLGlot log suppression from bare `import sqlspec`. ([#1010](https://github.com/litestar-org/sqlspec/issues/1010), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))
* Removed deprecated Pydantic v1 fallback paths from `sqlspec.utils.serializers` and kept `OrjsonSerializer` opt-in only (default JSON serialization selects `MsgspecSerializer`, then `StandardLibSerializer`). ([#1013](https://github.com/litestar-org/sqlspec/issues/1013), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))
* Bumped `astral-sh/setup-uv` from `10.4.1` to `10.4.2` across GitHub Actions workflows. ([#1005](https://github.com/litestar-org/sqlspec/pull/1005))

**Fixed:**

* Aligned `MsgspecSerializer` `Decimal` encoding with `OrjsonSerializer` and `StandardLibSerializer` via `msgspec.json.Encoder(decimal_format=...)` (with `<0.22` fallback), propagated `msgspec.DecodeError` directly without double-parsing invalid JSON, and decoded `str` inputs natively without UTF-8 re-encoding. ([#997](https://github.com/litestar-org/sqlspec/issues/997))
* Guarded module-level serializer, schema, and type-guard caches (`_STRUCTURAL_ENCODER_CACHE`, `_DATACLASS_FIELDS_CACHE`, `_MSGSPEC_FIELD_PAIRS_CACHE`, `_MSGSPEC_FLAT_STRUCT_CACHE`, `_MSGSPEC_FIELD_CACHE`, `_SCHEMA_CONVERTER_CACHE`, `_MSGSPEC_RENAME_CONFIG_CACHE`, `_MSGSPEC_RENAME_PATTERN_CACHE`) with copy-on-write locking for free-threaded Python runtimes. ([#1002](https://github.com/litestar-org/sqlspec/issues/1002))
* Fixed `@staticmethod`/`@overload` ordering and removed `Any`-widening overloads on `CommonDriverAttributesMixin.to_schema()` and `SyncRoutingSession.to_schema()` (plus `@classmethod`/`@overload` ordering in `sqlspec.utils.tenant._context`), adopted `msgspec.inspect.is_struct()`/`is_struct_type()` in `is_msgspec_struct()`, and completed `StructStub` and `FieldInfoStub` typing stubs. ([#1003](https://github.com/litestar-org/sqlspec/issues/1003))
* Preserved application-owned DuckDB connections during interpreter shutdown by closing only SQLSpec's sync pools without mutating DuckDB's connection class, removed `shrink_memory_on_release` (rejected by DuckDB 2.0.1), and released intermediate Arrow tables earlier during DuckDB UUID column restoration. ([#1008](https://github.com/litestar-org/sqlspec/issues/1008), [#1014](https://github.com/litestar-org/sqlspec/pull/1014), [#1018](https://github.com/litestar-org/sqlspec/pull/1018))
* Chunked DuckDB ADBC `adbc_ingest` Arrow tables into 2,048-row batches to avoid ingest failures on larger tables. ([#1007](https://github.com/litestar-org/sqlspec/issues/1007), [#1014](https://github.com/litestar-org/sqlspec/pull/1014))
* Fixed compiled MyPyC runtime and edge-case bugs: moved runtime `librt` imports to module top level without `TYPE_CHECKING` `else:` branches, replaced `object.__new__(SQL)` in `SQL._copy_base()` with the zero-parameter `SQL(...)` path, fixed 63-bit ASCII mask shifts in `sqlspec.core.splitter`, fixed compiled boundary validation for boolean/fractional replica weights and `SQL.order_by(nulls=...)`, preserved numeric placeholders on warm cache rebinding, fixed concurrent `QueryCache` entry replacement promotion, propagated coroutine `TimeoutError` through `PortalProvider`, honored custom `Decimal` encoders in JSON normalization, fixed `bool`/`None` dict-key serializer fallback to `StandardLibSerializer`, and renamed `_callback` to avoid the Windows SDK `__callback` macro collision in `DriverFeatureHookWrapper`. ([#1011](https://github.com/litestar-org/sqlspec/issues/1011), [#1014](https://github.com/litestar-org/sqlspec/pull/1014), [#1016](https://github.com/litestar-org/sqlspec/issues/1016), [#1017](https://github.com/litestar-org/sqlspec/issues/1017), [#1018](https://github.com/litestar-org/sqlspec/pull/1018))
* Replaced quoted string `TypeAlias` definitions with runtime union types across `sqlspec.typing` (`StatementParameters`), `sqlspec.core.parameters._types` (`ParameterMapping`, `ParameterSequence`, `ParameterPayload`, `ConvertedParameters`, `PositionalParameterOutput`, `NamedParameterOutput`), `sqlspec.observability._diagnostics` (`DiagnosticsPayload`), `sqlspec.config` (`ReplicaItemInput`, `ReplicaGroupInput`, `ReplicasInput`), and `sqlspec.builder._factory` (`ColumnLike`, `OrderBySpec`), and aligned parameter/telemetry unions (`Sequence[Any]`, `Any`, `StorageTelemetry.extra`) with `msgspec` and Litestar signature/OpenAPI introspection across source and compiled builds. ([#1020](https://github.com/litestar-org/sqlspec/issues/1020))
* Patched MyPyC's temporary `misc_ops.c` runtime during compiled wheel builds in `tools/hatch_build.py` to use CPython 3.12+'s single-argument `throw(value)` call in `CPy_YieldFromErrorHandle`, preserving async database exceptions such as `OperationalError` under strict `DeprecationWarning` error filters without a global warning filter. ([#1021](https://github.com/litestar-org/sqlspec/issues/1021))

### v0.76.0 - Migration checksums, multi-key fixtures, and Oracle 19c checkout fix

**Added:**

* Added content-only migration checksums (`sqlspec.migrations.checksum`) backed by `tokenize_sql_script()` for SQL and AST/token stripping for Python migrations. Upgrade (`checksum`) and downgrade (`down_checksum`) SHA-256 digests are stored independently in `ddl_migrations` while remaining compatible with historical full-file SHA-256 and MD5 checksums. Comments and whitespace edits no longer trigger false drift, while executable directives, planner hints, and MySQL versioned comments (`/*! ... */`) remain part of the digest. ([#992](https://github.com/litestar-org/sqlspec/issues/992), [#996](https://github.com/litestar-org/sqlspec/pull/996))
* Added per-run checksum verification overrides via `verify_checksums: bool | None = None` on `upgrade()` and `downgrade()`, `--no-verify-checksums` on the CLI, and `SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS`. Added direction-aware upgrade/downgrade enforcement and checksum acceptance in `sqlspec fix` (`--accept-checksums`, `--versions`) while keeping bare `fix -y` from accepting drifted files. ([#991](https://github.com/litestar-org/sqlspec/issues/991), [#996](https://github.com/litestar-org/sqlspec/pull/996))
* Expanded `verify()` mismatch reports and console output with `file_path`, `section`, `expected`, `actual`, `expected_down`, and `actual_down`. Added `sqlspec verify --json` and offline git comparison via `sqlspec verify --against-ref <git-ref>` backed by `read_git_ref_migration_files()`. ([#993](https://github.com/litestar-org/sqlspec/issues/993), [#996](https://github.com/litestar-org/sqlspec/pull/996))
* Extended `conflict_keys` on `load_table_fixtures_sync()` and `load_table_fixtures_async()` to accept multiple alternative key sets (`(("id",), ("scope_id", "rule_key"))`) alongside single and composite keys. Upserts use dialect-native `MERGE` (PostgreSQL 15+, DuckDB 1.4+, Oracle `ROWID` join, SQL Server, IBM Db2, BigQuery, Snowflake), chained `ON CONFLICT` (SQLite 3.35+), and `ON DUPLICATE KEY UPDATE` (MySQL/MariaDB), while preserving primary-key, identity, and `exclude_update_columns` values. ([#994](https://github.com/litestar-org/sqlspec/issues/994), [#996](https://github.com/litestar-org/sqlspec/pull/996))

**Fixed:**

* Fixed Oracle 19c Thick-mode pool checkout failures (`DPI-1066: unsupported client version`) when `transaction_priority` is unset. `get_oracle_transaction_priority()` now catches unsupported `oracledb.Error` codes (`DPI-1050`, `DPI-1066`), caches unsupported pools and connections with weakref cleanup, and maps `DPI-1050`/`DPI-1066` in `create_mapped_exception()`. ([#987](https://github.com/litestar-org/sqlspec/issues/987), [#996](https://github.com/litestar-org/sqlspec/pull/996))
* Relaxed tight wall-clock timing thresholds in unit tests (`test_parameter_regex_performance.py`, `test_version.py`, `test_observability_core.py`, `test_aiosqlite/test_driver.py`) and replaced wall-clock `asyncio.sleep` checks with direct spy assertions so loaded CI runners do not flake. ([#990](https://github.com/litestar-org/sqlspec/issues/990), [#996](https://github.com/litestar-org/sqlspec/pull/996))

**Changed:**

* Bounded release packaging job timeouts and artifact retention in `.github/workflows/publish.yml`. ([#989](https://github.com/litestar-org/sqlspec/issues/989), [#995](https://github.com/litestar-org/sqlspec/pull/995))
* Required maintainer review approval on the `pypi` GitHub Actions environment targeted by `.github/workflows/publish.yml` before PyPI publication. ([#988](https://github.com/litestar-org/sqlspec/issues/988))

### v0.75.2 - Litestar store expiration cleanup and ASGIMiddleware migration

**Fixed:**

* Aligned `delete_expired()` in `MssqlPythonStore`, `PymssqlStore`, `SybaseStore`, and `ArrowOdbcStore` to use inclusive `<=` expiration boundaries (`expires_at <= SYSUTCDATETIME()`, `expires_at <= GETUTCDATE()`, and `expires_at <= ?`), matching the remaining Litestar session stores so entries expiring at the current timestamp are removed consistently alongside immediate expiration for `expires_in=0` and `timedelta(0)`. ([#985](https://github.com/litestar-org/sqlspec/issues/985), [#986](https://github.com/litestar-org/sqlspec/pull/986))

**Changed:**

* Migrated `HeaderAuthMiddleware` in `docs/examples/extensions/litestar/tenant_resolution.py` (embedded in `docs/learn/recipes/multi-tenancy-litestar.md`) from `AbstractAuthenticationMiddleware` and `DefineMiddleware` to `ASGIMiddleware` for compatibility across Litestar 2.23+ and Litestar 3. ([#985](https://github.com/litestar-org/sqlspec/issues/985), [#986](https://github.com/litestar-org/sqlspec/pull/986))

### v0.75.1 - Hot-path performance optimizations and client-side literal percent fixes

**Changed:**

* Optimized parameter scanning, validation, conversion, and `mypyc` compiled coverage across `sqlspec.core.parameters`. ([#968](https://github.com/litestar-org/sqlspec/pull/968))
* Optimized statement splitting (`StatementSplitter`, `contains_statement_terminator`, dual-mode scanning for compiled and interpreted runs), AST and parameter hashing, statement compilation caching (`SQLProcessor`, `LRUCache`), `SQLCommenter` generation/appending, and unrolled 1–5 column tuple-to-dict materialization in `SQLResult`. ([#969](https://github.com/litestar-org/sqlspec/pull/969))
* Avoided redundant SQLGlot AST copies in `QueryBuilder.to_statement()` via copy-on-access ownership on `SQL`, cached default builder configs and DDL type mappings, and precompiled builder regexes. ([#970](https://github.com/litestar-org/sqlspec/pull/970))
* Optimized `SQLFileLoader` parsing and cached query lookup, `to_schema()` flat `msgspec.Struct` decoding, split typed dict/list key transformation in `transform_dict_keys()`, dual-mode text and SQL comment scanners (`snake_case()`, `slugify()`, `split_qualified_identifier()`), `serialize_collection()`, and `StorageRegistry` / storage path resolution (`glob_to_regex()`, `resolve_storage_path()`). ([#971](https://github.com/litestar-org/sqlspec/pull/971))
* Optimized cached driver execution (`run_cached_execution()`), unrolled tuple-to-dict streaming in `rows_to_dicts()`, adapter hot paths across all 27 adapters (including `pg8000.core.collect_rows()` and `oracledb.core.create_mapped_exception()`), compiled extension state (`PrometheusStatementObserver`, Litestar/FastAPI filter providers, Flask/Sanic/Starlette config state), and PGO training coverage. ([#972](https://github.com/litestar-org/sqlspec/pull/972))

**Fixed:**

* Fixed literal `%` handling in `sqlspec.adapters.pymssql` and `sqlspec.adapters.sybase`. Parameterless calls now omit the `params` argument on `cursor.execute(sql)` so `pymssql` skips client-side substitution. Replaced `escape_literal_percent()` with `prepare_execution_statement()` and `prepare_execute_many_statement()`, rewriting `%s` placeholders to named `%(name)s` dicts only when literal `%s` or `%d` tokens appear alongside positional parameters. ([#973](https://github.com/litestar-org/sqlspec/issues/973))
* Fixed positional literal `%s` handling in `sqlspec.adapters.mysqlconnector` via `prepare_execution_statement()` and `prepare_execute_many_statement()`. Queries with literal `%s` tokens outside placeholders now route through named `%(name)s` dicts across sync and async drivers, stream sources, and cache hits, leaving bare `%`, `%d`, and `%(name)s` literals untouched.
* Fixed all-NULL Arrow column typing in `sqlspec.adapters.pymssql` and `sqlspec.adapters.sybase`. Both adapters now emit `column_types` metadata via `resolve_column_types()`, keeping unambiguous `STRING`/`DATETIME`/`DECIMAL` types and marking ambiguous `BINARY`/`NUMBER` columns as `"null"` instead of coercing them to `string`. `PymssqlDriver.select_to_arrow()` queries `sys.dm_exec_describe_first_result_set` only when a result has an all-NULL ambiguous column, falling back to Arrow `null` when unavailable so permissive table concatenation succeeds. ([#974](https://github.com/litestar-org/sqlspec/issues/974))
* Added `escape_literal_percent()` to `sqlspec.adapters.snowflake.core` and applied it in `SnowflakeDriver` when client-side `pyformat` or `format` `paramstyle` is configured, preventing `TypeError`/`ValueError` from unescaped literal `%` tokens during Python `%` interpolation.

### v0.75.0 - Databricks, pg8000, and pyDRDA adapters, Arrow reader consistency, and adapter correctness fixes

**Added:**

* Added the Databricks SQL Warehouse adapter (`sqlspec.adapters.databricks`, extra `sqlspec[databricks]`) backed by `databricks-sql-connector>=4.0.0` and `pyarrow>=14.0.1`, including lazy SDK loading, PAT and OAuth U2M/M2M authentication, read replicas, Unity Catalog data-dictionary introspection, Unity Catalog Volumes Parquet staging, Delta migration tracking, catalog/schema tenant isolation, and Events, Litestar session, and Google ADK session/memory stores. ([#953](https://github.com/litestar-org/sqlspec/pull/953))
* Added the pure-Python `libpq`-free synchronous PostgreSQL adapter (`sqlspec.adapters.pg8000`, extra `sqlspec[pg8000]`) backed by `pg8000>=1.31.5`, including Google Cloud SQL and AlloyDB Python Connector integration, task-keyed connection pooling, `COPY` streaming, Arrow export, PostgreSQL RLS tenant isolation (`Pg8000RLSStrategy`), and Events, Litestar session, and Google ADK session/memory stores. ([#954](https://github.com/litestar-org/sqlspec/pull/954))
* Added the pure-Python synchronous and native `asyncio` IBM Db2 adapter (`sqlspec.adapters.pydrda`, extra `sqlspec[pydrda]`) backed by `pydrda>=0.6.4` without requiring `ibm_db` or the proprietary IBM Data Server Driver CLI, including DRDA sync/async pooling with transport liveness checks, RCAC global-variable tenant isolation, Db2 data-dictionary integration, migrations, and Events, Litestar session, and Google ADK session/memory stores. ([#950](https://github.com/litestar-org/sqlspec/pull/950))
* Added optional `AdbcConnectionPool` clone pooling on `AdbcConfig` (`pool_config={...}`, `autocommit=False`, `adbc-driver-manager>=1.12.0`) for Snowflake (`adbc-driver-snowflake>=1.11.0`), FlightSQL (`adbc-driver-flightsql>=1.12.0`), Oracle (`adbc-driver-oracle>=1.0.0`), Db2 (`adbc-driver-db2>=0.3.0`), DuckDB (`duckdb>=1.0.0`, with automatic profiling disable on release), and file-backed or shared-cache SQLite (`adbc-driver-sqlite>=1.12.0`), reusing cloned sessions over a shared `AdbcDatabase` with rollback-only release resets. ([#948](https://github.com/litestar-org/sqlspec/issues/948))

**Fixed:**

* Return a new `pyarrow.RecordBatchReader` over the materialized rows from `ArrowResult.get_data()` once a row helper (`len()`, `iter()`, `column_names`, `num_rows`, `num_columns`, `to_dict()`, `to_pandas()`, `to_polars()`) has read a reader, C stream, or batch-iterator payload, so `load_from_arrow()`, `coerce_arrow_table()`, and `coerce_arrow_batches()` receive every row instead of the drained stream. Raise `ValueError` from the row helpers after `get_data()`, `coerce_arrow_table()`, `coerce_arrow_batches()`, or `write_to_storage_*()` has handed the live stream out, instead of reporting zero rows. Table, `RecordBatch`, and batch-list payloads are unchanged.
* Raise `SQLParsingError` from `SQL.order_by()` for items that are not strings, tuples, or SQLGlot expressions, and keep an inline `ASC` as an explicit direction when `enable_parsing=False` so a conflicting trailing modifier is rejected in both parsing modes.
* Raise `SQLBuilderError` from `OrderByClauseMixin.order_by()` and `WindowFunctionBuilder.order_by()` when a list is passed as a single ordering item, instead of sorting by an array literal.
* Parse dialect functions that are called without parentheses (`SYSDATE`, `SYSTIMESTAMP`, `CURRENT_SCHEMA`, `CURRENT_CATALOG`, `CURRENT_DATE_UTC`, `CURRENT_DATETIME`, `CURRENT_PATH`, `CURRENT_USER_ID`, `SYSTEM_USER`, `CURDATE`, `UTC_DATE`, `UTC_TIME`, `UTC_TIMESTAMP`) as functions in `parse_column_expression()` and `parse_order_expression()`, so `sql.select("sysdate", dialect="oracle")` and `order_by("sysdate desc")` no longer render a table-qualified column.
* Import `NullsPlacement` at runtime in `sqlspec.core.statement`, `sqlspec.builder._select`, and `sqlspec.builder._parsing_utils` so `typing.get_type_hints()` resolves `SQL.order_by()`, `OrderByClauseMixin.order_by()`, and `WindowFunctionBuilder.order_by()`.
* Fix dialect data-dictionary catalog queries across Db2 (`TABNAME` join keys on `SYSCAT.KEYCOLUSE`, `SYSCAT.INDEXCOLUSE` for single-column unique detection, `RTRIM` system-schema checks), PostgreSQL and CockroachDB (`pg_depend.classid` filters and deduplicated extension-ownership CTEs, `prokind = 'a'` guard on `pg_get_functiondef()`, partitioned tables in `indexes/by_table`, derived joins instead of scalar subqueries), SQL Server (`is_included_column = 0` on primary/unique column flags, `is_ms_shipped = 0` on table/column/constraint/index listings), Sybase ASE (declarative unique constraints via `status2 & 2`, `indid BETWEEN 1 AND 250`, excluding `status2 & 8` virtual indexes), Oracle (`table_owner` index filtering, `table_name` join keys on `all_cons_columns`, excluding recycle-bin `BIN$%` and `SYS_PLSQL_%` entries), and MySQL/MariaDB (`SYSTEM VERSIONED` tables in MariaDB, functional index `expression` fallback in MySQL, `rc.table_name = tc.table_name` on `referential_constraints`, excluding built-in system schemas when `:schema_name` is omitted).
* Fix `load_from_records()` and `load_from_storage()` with `stage_table` or `conflict_keys` on ADBC SQLite and ADBC DuckDB so rows reach the target table and the `<table>_stage_<suffix>` table is dropped cleanly, omit temporary ingest on schema-qualified or non-staged `load_from_arrow()` calls, and unwrap quoted unqualified ADBC ingest table names.
* Return midnight UTC from `convert_iso_datetime()` and `parse_datetime_rfc3339()` for a date-only string with a `Z` designator such as `2024-01-15Z`, which returned a naive datetime with the zone dropped.
* Keep Rich styling on migration console messages that take no format arguments, such as "No migrations to downgrade" and "Already at latest version", which printed as plain text.
* Accept a SQLGlot dialect class or instance as the `dialect` keyword of `SQL(...)` in compiled builds, which raised `TypeError` while interpreted installs accepted it.
* Report the real error when reading an Arrow IPC file payload fails, such as a failed schema cast, instead of a misleading stream-format error from the fallback reader.
* Use the configured `migration_config["project_root"]` when async `squash` loads Python migrations, as sync `squash` and the other async commands already do.
* Add `WHERE TRUE` to the delete that clears the target table in staged and multi-file `overwrite=True` loads on Spanner and BigQuery, which reject a `DELETE` without `WHERE`.
* Treat the `object_type` argument of the Spanner data dictionary `get_ddl()` as literal text, so values with regular expression characters no longer raise `re.error` or match the wrong statement.
* Bind query builder parameters named `statement`, `statement_config`, `is_many`, `declared_parameters`, `is_script`, or `dialect` in `to_statement()`. They were consumed as `SQL(...)` keywords, which dropped the value, raised `TypeError` or `ValueError`, or marked an `UPDATE` as a script.
* Correct the wording of the `upgrade` and `init` CLI confirmation prompts.
* Keep MySQL functional indexes in place during bulk loads that drop and rebuild indexes. Their expression key parts were rebuilt as quoted column names; MySQL index metadata now reports them in `expressions`.
* Keep Oracle 12.1 support in data dictionary constraint and index queries by removing the 12.2-only `ON OVERFLOW TRUNCATE` clause from `LISTAGG`.
* Restore SQL Server 2016 support in data dictionary constraint, index, and generated index DDL queries by aggregating key and included column names with `FOR XML PATH` instead of `STRING_AGG`.
* Report only key columns, separate `INCLUDE` columns, expression key parts, and the index definition from the PostgreSQL `indexes` `by_table` query used by ADBC, so `without_indexes()` rebuilds `INCLUDE`, partial, and expression indexes exactly.
* Treat `extension_config={"adk": None}` as empty ADK settings in store constructors, session table creation, the SQLite and AioSQLite ADK stores, and the `adk memory` CLI commands, which raised `AttributeError` or `TypeError`.
* Log the Oracle sync ADK store's table-creation message at DEBUG, as the async store does, instead of INFO.
* Load glob patterns, prefixes, directories, and path lists with `load_from_storage()` on Spanner, Sybase ASE, SQL Anywhere, Teradata, pymssql, and Oracle (without a `DBMS_CLOUD` credential) when no extra keyword arguments are passed. These calls now load every matching file instead of failing in the single-file reader.
* Match `%`, `_`, and `\` literally in the non-FTS ADK memory search on aiomysql, pymysql, and mysql-connector, as asyncmy does. A query such as `100%` no longer matches rows that only contain `100`.
* Load into a database-qualified table such as `main.events` with `load_from_arrow()` on ADBC SQLite, plain or staged. The qualifier is now sent as the ADBC catalog name, which the SQLite driver accepts, instead of the schema name it rejects.
* Raise `ImproperConfigurationError` when ADK memory `enable_bm25` is set on ADBC PostgreSQL with `enable_pg_textsearch` and the `pg_textsearch` extension is not found, instead of failing later with a database error.
* Emit the `event.listen` `backend_ready` DEBUG record when the Oracle async AQ event backend is created, as the sync backend and the other async backends do.
* Apply the Spanner event queue `table_options` and `index_options` settings as `OPTIONS (...)` clauses on the queue table and index on GoogleSQL databases. Both keys were accepted but ignored.
* Load local and other non-GCS glob patterns, prefixes, and directories with BigQuery `load_from_storage()`; each matching file is loaded instead of the call failing with `FileNotFoundError` or `IsADirectoryError`. GCS URIs still use a native load job.
* Emit the `migration.track` log record when a migration is recorded on Sybase ASE, SQL Anywhere, pymssql, and mssql-python, and when a migration is recorded, removed, or renumbered on Oracle, as the other adapters do.
* Apply the execute options passed to Spanner sync `select_stream()` even when other options are pending in the calling context, and keep them out of other threads that share the driver.
* Raise the mapped SQLSpec error for invalid Teradata stream parameters when `select_stream()` is started inside an `except` block, as it is everywhere else, instead of the raw `TypeError`.
* Return silently from SQLite `commit()` and `rollback()` on a closed connection on Python 3.12 and later, as on Python 3.11, instead of raising `DataError`.
* Retire the aiosqlite pool connection when task cancellation interrupts its session reset at the end of `get_connection()`, instead of leaving it checked out so later acquires time out.
* Match `%` and `_` literally in the simple ADK memory search on SQLite, aiosqlite, DuckDB, Snowflake, Oracle, Spanner, and ADBC. A query such as `100%` or `a_b` no longer matches rows that do not contain that text.
* Match `%`, `_`, and `\` literally in the simple ADK memory search on asyncpg, CockroachDB asyncpg, psqlpy, psycopg, CockroachDB psycopg, and pg8000.
* Use `server` and ignore the `host` alias when both are set in an arrow-odbc connection config, as documented, instead of emitting two `Server` keywords or replacing the server and dropping its port.
* Create the ADK memory `content_text` column as `LONGTEXT` on aiomysql, pymysql, and mysql-connector, as asyncmy does, so memory text over 64 KiB is stored. Existing tables are not altered; run `ALTER TABLE <memory_table> MODIFY content_text LONGTEXT NOT NULL` to widen one.

**Changed:**

* Build bare column identifiers (`"name"`, `"users.name"`) in `parse_order_expression()` without invoking the SQLGlot parser. Window `order_by="column"` arguments return to their pre-v0.74.3 construction cost, `order_by("column")` on a `Select` is faster, and reserved-word column names such as `key` sort the same way with and without a direction.
* Read `ArrowResult` sources in `coerce_arrow_table()` and `coerce_arrow_batches()` through `get_data()` only.
* Require `sqlglot>=30.38.0` (and `sqlglot[c]>=30.38.0` for the `mypyc` extra).
* Upgrade locked dependencies (`sqlglot` 30.38.0, `msgspec` 0.23.0, `duckdb` 2.0.1, `oracledb` 26.2.0, `mssql-python` 1.19.0, `google-adk` 2.16.0, `google-genai` 3.6.1, `polars` 2.2.0, `filelock` 4.3.2, `zizmor` 1.33.1, and companion packages).
* Document that ordering strings on `.order_by(...)` and window `order_by=` arguments are SQL expressions, with `sql.c(...)` or a quoted identifier for column names that are not plain identifiers, and document the single-read behavior of `return_format="reader"` results in `docs/learn/arrow-and-storage.md`.

### v0.74.3 - Query builder ordering ergonomics, Arrow return-format coercion, and Oracle Merge fixes

**Added:**

* Extend `OrderByClauseMixin.order_by()`, `SQL.order_by()`, `WindowFunctionBuilder.order_by()`, and window factory `order_by=` helpers (`count_over()`, `sum_over()`, `avg_over()`, `min_over()`, `max_over()`, `row_number()`, `rank()`, `dense_rank()`, `lag()`, `lead()`) to accept trailing direction and `NULLS` modifiers (`order_by("u.name", "asc")`, `order_by("u.name", "desc")`, `order_by("u.name", "desc nulls last")`, `order_by("u.name", "desc", "u.id", "asc")`), `(column, direction)` and `(column, direction, nulls)` tuples, and an explicit `nulls=` keyword argument (`"first"` or `"last"`). Reject standalone leading direction modifiers and conflicting direction or `NULLS` modifiers with `SQLBuilderError` (`SQLParsingError` on `SQL.order_by()`), and pass the builder dialect into `parse_order_expression()` so dialect-quoted identifiers named `asc` or `desc` remain sortable. ([#944](https://github.com/litestar-org/sqlspec/issues/944))

**Changed:**

* Clarify `SQLBuilderError` messages in `parse_column_expression()` and `parse_order_expression()` when string expressions contain top-level comparisons or `AND`/`OR` predicates, naming the supported `sql.raw(...)` and `CASE WHEN` forms (or `where()` in predicate column positions) while preserving plain errors for subquery and statement nodes. Document boolean projections and `.order_by(...)` forms in `docs/learn/query-builder.md`. ([#943](https://github.com/litestar-org/sqlspec/issues/943))

**Fixed:**

* Coerce `pyarrow.RecordBatch`, `list[pyarrow.RecordBatch]` (including empty lists), lazy `RecordBatch` iterables, `pyarrow.RecordBatchReader`, and `__arrow_c_stream__` payloads across `ArrowResult` helpers (`len()`, `iter()`, `column_names`, `num_rows`, `num_columns`, `to_dict()`, `to_pandas()`, `to_polars()`), `coerce_arrow_table()`, and `coerce_arrow_batches()`. Cache the materialized `pyarrow.Table` on `ArrowResult` when consuming reader or batch payloads (closing any attached `stream_close` handler) so repeated reads, coercion calls, and `write_to_storage_*()` reuse the materialized rows. ([#945](https://github.com/litestar-org/sqlspec/issues/945))
* Infer Oracle `Merge` `JSON_TABLE` `VARCHAR2(4000)` vs. `CLOB` columns by UTF-8 encoded byte length in `_create_oracle_json_source()` and `_infer_oracle_type()`, emit `ERROR ON ERROR` on `JSON_TABLE` so overflow or conversion errors fail explicitly instead of silently projecting `NULL`, and encode top-level Python `bool` column values as `1`/`0` for `NUMBER(1)` projections while leaving nested JSON fields unchanged. ([#946](https://github.com/litestar-org/sqlspec/issues/946))

### v0.74.2 - Preserved declared T-SQL local variables and dependency updates

**Fixed:**

* Preserve `@var` local variables declared via T-SQL `DECLARE` statements (including multi-variable declarations, `TABLE` variables, `CASE` initializers, and non-semicolon statement boundaries) during parameter extraction and compilation across T-SQL-family dialects (`tsql`, `mssql`, `sqlserver`, `sybase`, `ase`, `sqlanywhere`) without rewriting them as bind placeholders, while keeping external bind parameters in RHS initializers and queries intact. Split T-SQL dialects into a dedicated `ParameterValidator` scanner cache partition so SQLite and T-SQL lexical rules stay isolated. ([#939](https://github.com/litestar-org/sqlspec/issues/939), [#940](https://github.com/litestar-org/sqlspec/pull/940))

**Changed:**

* Upgrade locked dependencies (`sqlglot` 30.35.0, `mssql-python` 1.18.0, `arrow-odbc` 10.7.1, `fastapi` 0.165.0, `ruff` 0.17.6, and companion packages) and Prek hook revisions.

### v0.74.1 - Async dialect data-dictionary bases and pre-v0.67.0 MD5 migration checksum compatibility

**Added:**

* Export shared asynchronous data-dictionary base classes `BigQueryAsyncDataDictionary`, `DuckDBAsyncDataDictionary`, and `MssqlAsyncDataDictionary` from `sqlspec.data_dictionary.dialects.bigquery`, `sqlspec.data_dictionary.dialects.duckdb`, and `sqlspec.data_dictionary.dialects.mssql` (both in `dictionary.py` and lazily via PEP 562 `__getattr__` in each package `__init__.py`), mirroring their synchronous counterparts against `AsyncDriverAdapterBase` so external async drivers can subclass them directly. ([#936](https://github.com/litestar-org/sqlspec/issues/936))

**Fixed:**

* Recognize pre-`v0.67.0` MD5 migration checksums (which retained `-- Version:` / `Version:` header lines) and pre-`#128` raw-content MD5 checksums in `BaseMigrationRunner.match_migration_checksum()` and `BaseMigrationRunner.verify_migration_checksum()` without widening SHA-256 verification, allowing `upgrade`, `downgrade`, and `verify` to accept unmodified migrations recorded on older SQLSpec releases and automatically upgrade those tracking rows to the SHA-256 marker digest. Reconcile timestamp-to-sequential renames (`auto_sync` and `fix`) against pre-`v0.67.0` and raw MD5 rows by checking with the prior version restored in header lines and upgrading the stored checksum to SHA-256. ([#937](https://github.com/litestar-org/sqlspec/issues/937))

### v0.74.0 - Custom storage backends, public extension helpers, shared dialect data dictionaries, and Oracle row IDs

**Added:**

* Add custom `ObjectStoreProtocol` backend support to `StorageRegistry` via `register_backend()`, `unregister_backend()`, `is_backend_registered()`, `list_backends()`, and `clear_backends()`, validating and normalizing backend names, blocking overrides of built-in names (`local`, `obstore`, `fsspec`), and evicting cached instances when overwritten or cleared. Extend `StorageRegistry.register_alias()` and `StorageRegistry.get()` to accept registered backend names, backend classes or factory callables (`StorageBackendFactory`), and pre-configured `ObjectStoreProtocol` instances, and export `StorageBackendFactory` from `sqlspec.storage`. `StorageRegistry.get(uri, backend=...)` caches instances resolved through a backend name or class; a factory callable passed to `get()` runs on every call. ([#932](https://github.com/litestar-org/sqlspec/issues/932))
* Export `resolve_backend_name()` lazily from `sqlspec.extensions.events` and export `resolve_adk_config()`, `resolve_adk_store_class()`, `resolve_adk_memory_store_class()`, `resolve_adk_artifact_store_class()`, `adk_sessions_migration_enabled()`, and `adk_memory_migration_enabled()` lazily from `sqlspec.extensions.adk` so extension migration reconcilers and external callers do not depend on private module helpers. ([#933](https://github.com/litestar-org/sqlspec/issues/933))
* Provide shared `dictionary.py` dialect data-dictionary base classes across the remaining 14 dialects under `sqlspec.data_dictionary.dialects` (`BigQuerySyncDataDictionary`, `CockroachDBSyncDataDictionary`, `CockroachDBAsyncDataDictionary`, `Db2SyncDataDictionary`, `Db2AsyncDataDictionary`, `DuckDBSyncDataDictionary`, `MariaDBSyncDataDictionary`, `MariaDBAsyncDataDictionary`, `MssqlSyncDataDictionary`, `OracleSyncDataDictionary`, `OracleAsyncDataDictionary`, `PostgresSyncDataDictionary`, `PostgresAsyncDataDictionary`, `SnowflakeSyncDataDictionary`, `SpannerSyncDataDictionary`, `SpannerAsyncDataDictionary`, `SqlanywhereSyncDataDictionary`, `SqliteSyncDataDictionary`, `SqliteAsyncDataDictionary`, `SybaseSyncDataDictionary`, and `TeradataSyncDataDictionary`). `make_mysql_ddl_result()` accepts a keyword-only `default_dialect` and `resolve_mysql_json_type()` accepts a keyword-only `config`, which the MariaDB base classes use to report `mariadb` metadata. `OracleVersionCache`, `resolve_oracle_connection_major()`, and `resolve_oracle_connection_compatible_major()` now live in `sqlspec.data_dictionary.dialects.oracle.config`, and `format_snowflake_identifier()` in `sqlspec.data_dictionary.dialects.snowflake.config`; the adapter modules keep exporting them. ([#934](https://github.com/litestar-org/sqlspec/issues/934))

**Changed:**

* Load data-dictionary base classes lazily via PEP 562 `__getattr__` and `__dir__` across all 15 `sqlspec.data_dictionary.dialects.*` package facades (including `mysql`) so importing dialect configuration helpers no longer imports `dictionary.py` or `sqlspec.driver`. ([#934](https://github.com/litestar-org/sqlspec/issues/934))
* Replace duplicated per-adapter `data_dictionary.py` implementations with thin subclasses of their shared dialect base classes. `CockroachAsyncpgDataDictionary` no longer subclasses `AsyncpgDataDictionary`. `PsycopgSyncDataDictionary.get_indexes()` and `PsycopgAsyncDataDictionary.get_indexes()` now resolve a table through the connection `search_path` when `schema` is omitted, matching `AsyncpgDataDictionary`, and `PsqlpyDataDictionary.get_version()` returns `None` when the version query returns no value. ([#934](https://github.com/litestar-org/sqlspec/issues/934))
* Remove legacy underscore-prefixed private helper aliases in `sqlspec.extensions.events._channel` and `sqlspec.extensions.adk._config_utils`, plus unused module-level alias shims in `sqlspec.storage._utils`, `sqlspec.adapters.bigquery.core`, `sqlspec.adapters.aiosqlite.core`, and `sqlspec.adapters.aiosqlite.driver`. ([#933](https://github.com/litestar-org/sqlspec/issues/933))

**Fixed:**

* Report `last_inserted_id` (the `ROWID` string from `cursor.lastrowid`) for `INSERT` statements affecting at least one row in `OracleSyncDriver` and `OracleAsyncDriver` on every execution path: `dispatch_execute()`, the compiled `execute_cache_hit()` and `execute_cache_hit_async()` executors, and cache hits that run without the compiled executor. `dispatch_execute()` resolves the value through `resolve_last_inserted_id()`, so a subclass override applies on first execution and on cache hits. ([#931](https://github.com/litestar-org/sqlspec/issues/931))
* Run Oracle cache hits through `dispatch_execute()` when the compiled cache-hit executor is not installed (a driver subclass that overrides a cache-hit hook, or after `set_cached_statement_executor(None)`), keeping large-parameter coercion, fetch options, and LOB handling in effect. `_oracle_version_cache` and `_otel_tracing_enabled` stay available after the executor is cleared. ([#931](https://github.com/litestar-org/sqlspec/issues/931))
* Return `None` for an empty-string `cursor.lastrowid` in `CommonDriverAttributesMixin.resolve_last_inserted_id()`, and reject `bool` values in `oracledb.core.resolve_rowcount()`, `sqlite.core.normalize_lastrowid()`, and `aiosqlite.core.normalize_lastrowid()`. Document why `PymssqlDriver.resolve_last_inserted_id()` and `SybaseDriver.resolve_last_inserted_id()` return `None` without accessing `cursor.lastrowid` (`pymssql` runs `SELECT SCOPE_IDENTITY()` over the network on every access). ([#931](https://github.com/litestar-org/sqlspec/issues/931))

### v0.73.0 - Cached statement executors for external adapters, cached insert row IDs, and AsyncPG cloud connector retries

**Added:**

* Add `set_cached_statement_executor()` on `SyncDriverAdapterBase` and `AsyncDriverAdapterBase`, with the `SyncCachedStatementExecutor` and `AsyncCachedStatementExecutor` protocols exported from `sqlspec.driver`, so external adapters can run cached statements through one compiled function without assigning private attributes. Add the `resolve_last_inserted_id(cursor)` method on `CommonDriverAttributesMixin` for adapters with their own row-identifier rules. ([#927](https://github.com/litestar-org/sqlspec/issues/927))
* Add `connector_retry_count` (`3`), `connector_retry_delay` (`0.5`), and `connector_retry_max_delay` (`5.0`) to `AsyncpgDriverFeatures` and `PyMysqlDriverFeatures`. Both adapters validate the values when the config is built and expose `is_transient_connector_error()` and `calculate_connector_backoff_seconds()` in their `core` modules. ([#929](https://github.com/litestar-org/sqlspec/issues/929))

**Changed:**

* Bump `amannn/action-semantic-pull-request` from `6.1.1` to `6.1.2` in the PR title lint workflow. ([#918](https://github.com/litestar-org/sqlspec/pull/918))

**Fixed:**

* Preserve `last_inserted_id` on `DMLResult` for cached `INSERT` executions affecting at least one row across both the direct cursor and `dispatch_execute` fallback paths in `SyncDriverAdapterBase._execute_cache_hit_with_cursor()` and `AsyncDriverAdapterBase._execute_cache_hit_with_cursor()`, as well as compiled `execute_cache_hit()` executors across `pymysql`, `aiomysql`, `asyncmy`, and `mysqlconnector`. Reject `bool` values in MySQL `resolve_rowcount()` and `normalize_lastrowid()`, and override `resolve_last_inserted_id()` to return `None` in `PymssqlDriver` and `SybaseDriver`. ([#928](https://github.com/litestar-org/sqlspec/issues/928))
* Accept positional and keyword connection arguments passed by `asyncpg.create_pool()` in the Cloud SQL and AlloyDB asyncpg connector wrappers, stripping connector-managed keys and `None` values while forwarding runtime options (`loop`, `connection_class`, `record_class`, `statement_cache_size`, `command_timeout`, `timeout`, `server_settings`), and retry transient control-plane and transport failures with bounded jittered exponential backoff. ([#929](https://github.com/litestar-org/sqlspec/issues/929))
* Retry transient Cloud SQL connector failures in `PyMysqlConfig` with the same jittered exponential backoff, and raise MySQL, authentication, and configuration errors on the first attempt. ([#929](https://github.com/litestar-org/sqlspec/issues/929))

### v0.72.2 - Driver nested msgspec normalization

* `CommonDriverAttributesMixin.to_schema()` and `RoutingSession.to_schema()` now
  accept `normalize_nested` and default to `True`, so driver-level SQL row
  mapping normalizes nested `msgspec.Struct` field names automatically while
  allowing `normalize_nested=False` opt-out.

### v0.72.1 - Nested msgspec schema mapping

* `to_schema(..., normalize_nested=True)` accepts Python field names in nested
  msgspec Structs from trusted SQL projections. By default, nested values still
  use the Struct's encoded field names.
* Query builder cache keys distinguish filters attached to different levels of
  a nested query.
* Query builder predicate pushdown works with SQLGlot 30.33.

### v0.72.0 - Read replicas, database tenant isolation, Snowflake and Teradata adapters, extension schema reconciliation, and query builder validation

**Added:**

* Reader pools (`ReplicaGroup`, `ReplicaSpec`) now work across all 24 adapters, with native follower reads, local WAL readers, and separate read compute. Services and configs expose `provide_replica_session` for replica routing and `provide_routing_session` (`SyncRoutingSession`, `AsyncRoutingSession`) to keep writes and transactions on primary. `RoutingContext`, `SQLSpecRoutingMiddleware`, `sign_primary_pin`, and `verify_primary_pin` track request read intent and signed primary pins across all five web plugins via `enable_routing_middleware`, `default_routing_mode`, `routing_header`, `primary_pin_cookie`, and `primary_pin_secret`, and ADK stores can offload pure reads. See [Read Replicas](learn/recipes/read-replicas.md). ([#916](https://github.com/litestar-org/sqlspec/pull/916))

* Oracle pools can now read cloud or file configs and route each checkout by shard key. New APIs set tenant and trace state on the next wire request and reuse Thick-mode state tags. Apps can suspend a transaction, release the socket, and resume it on another checkout. Native stacks stop on the first error when requested and read LOB data before release. Failed cleanup drops the socket. See the [Oracle guide](databases/oracledb.md#oracle-26ai-session-workflows) for server and SDK limits. ([#916](https://github.com/litestar-org/sqlspec/pull/916))

* Added database session tenant isolation (`TenantContext`, `SyncTenantStrategy`, `AsyncTenantStrategy`, `SQLSpecTenantMiddleware`, `TenantContextError`, `TenantCleanupError`) for PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`), CockroachDB, Oracle (client identifier and VPD), SQL Server (`mssql_python`, `pymssql`), Db2 (RCAC session global variables), and Snowflake (immutable session attributes for row access policies). Sessions opened with `provide_session(tenant=...)` bind and verify the tenant on their connection and reset it before pool reuse; `bypass_tenant=True` runs trusted cross-tenant queries. Litestar, FastAPI, Starlette, Flask, and Sanic share one request contract: the request tenant resolves lazily on first database use with the same precedence in every framework, and requests without a tenant receive 401 or 403. Framework plugins accept a config, a list of configs, or a `SQLSpec` registry. See [Multi-Tenancy](learn/recipes/multi-tenancy.md). ([#912](https://github.com/litestar-org/sqlspec/pull/912))
* Starlette, FastAPI, Flask, and Sanic now check out a request's database connection on first access instead of at request start, so routes that never touch the database open no connection. With async configurations, `get_session(request)` returns a session that opens the connection on its first awaited call, so existing `await session.select(...)` code keeps working; Litestar's `provide_db_session(...)` behaves the same way. Flask's `get_session()` on an async configuration now returns a blocking session that runs each call through the plugin's portal. The synchronous `get_connection(request)` returns the request connection once it is open; on async configurations before first use, call `await plugin.get_connection_async(request)` instead.
* Added the native `SnowflakeConfig` and `SnowflakeDriver` adapter (`sqlspec[snowflake]`) with workload identity, access-token and key-pair authentication, bounded pooling, Arrow batch streaming, Parquet stage loads, catalog reflection, and Litestar, Events, and Google ADK stores. See the [Snowflake guide](databases/snowflake.md). ([#909](https://github.com/litestar-org/sqlspec/issues/909))
* Fixed Snowflake ADBC connection options and authentication, preserved stage and session variables during parameter compilation, and added Snowflake catalog reflection. ([#908](https://github.com/litestar-org/sqlspec/issues/908))
* Added the synchronous Teradata Vantage adapter (`sqlspec[teradata]`), a `vantage` SQLGlot dialect with Teradata pagination and type rendering (SQLGlot's built-in `teradata` dialect is left unchanged), Unicode catalog introspection, Arrow and extension store support, plus Columnar `dbc` and Flight SQL Teradata routing through ADBC. ([#914](https://github.com/litestar-org/sqlspec/pull/914))
* Added `sql.func(name, *args, dialect=None)` to `SQLFactory` for building scalar and table-valued SQL function expressions (`from_(sql.func("generate_series", 1, 3), alias="g")`, `sql.func("nullif", sql.c.a, 0)`), converting Python primitives to SQL literals while unwrapping builder column and expression objects.
* Added `sql.col(name, table=None)` and `sql.c` (`ColumnNamespace` supporting `sql.c("name", table="u")`, `sql.c.name`, `sql.c["first-name"]`, and `sql.c["u.name"]`) alongside `sql.column()`, plus `sql.var(name)` for unquoted SQL keyword/variable tokens such as `sql.var("DEFAULT")` and `sql.var("CURRENT_TIMESTAMP")`.
* Added `FileExistsInStorageError(StorageOperationFailedError)` (`sqlspec.exceptions`) and normalized `FileExistsError`, `OSError(errno.EEXIST)`, `AlreadyExistsError`, and `ObjectAlreadyExists` across storage backends in `raise_storage_error`.
* Added keyword-only `*, overwrite: bool = True, **kwargs: Any` to `write_bytes_sync`, `write_text_sync`, `write_bytes_async`, and `write_text_async` across `ObjectStoreProtocol`, `ObjectStoreBase`, `AsyncWriteBytesProtocol`, `LocalStore`, `ObStoreBackend`, and `FSSpecBackend`, mapping `overwrite=False` to atomic create-only semantics (`mode="create"` on `ObStoreBackend`, `open("xb")` on `LocalStore` and `FSSpecBackend`) and raising `FileExistsInStorageError` when the target already exists. ([#888](https://github.com/litestar-org/sqlspec/issues/888))
* MySQL and MariaDB ADK stores accept `database.table` names across `aiomysql`, `asyncmy`, `PyMySQL`, and `mysql-connector` sync and async stores when the target database already exists, deriving index names from the bare table name while preserving unquoted bare-table DDL and DML.
* Added `DirectStreamWriteProtocol`, `WritableBytesSink`, and `AsyncWritableBytesSink` (`sqlspec.protocols`), `supports_direct_stream_write` (`sqlspec.utils.type_guards`), and `encode_arrow_to_sink` / `encode_arrow_to_async_sink` (`sqlspec.storage`), enabling `SyncStoragePipeline` and `AsyncStoragePipeline` (`write_arrow`, `write_arrow_batches`, `write_arrow_batches_async`) to stream `parquet`, `arrow-ipc`, and `csv` directly to `ObStoreBackend`, `LocalStore`, and `FSSpecBackend` without full-table or full-file buffering. ([#898](https://github.com/litestar-org/sqlspec/issues/898))
* Added `overwrite: bool = True` to `SyncStoragePipeline.write_rows` and `AsyncStoragePipeline.write_rows`, and `overwrite: bool = True` plus `write_options: dict[str, Any] | None = None` to `write_arrow`, `write_arrow_batches`, `write_arrow_batches_async`, and `ArrowResult.write_to_storage_sync` / `write_to_storage_async`. ([#898](https://github.com/litestar-org/sqlspec/issues/898))
* Added streaming batch exports to `select_to_storage` across every adapter with a client-side export path, including new `select_to_storage` support on Db2 and `mssql-python`, while recording any columns requiring full-result type settlement in `telemetry["extra"]["read_ahead_columns"]`. ([#898](https://github.com/litestar-org/sqlspec/issues/898))
* Added unversioned extension schema reconciliation (`ExtensionMigrationMode = Literal["versioned", "reconcile"]`, `sqlspec.config`, default `"reconcile"` for extensions with automatic fallback to `"versioned"` when an external extension directory has only numbered `0001_*` migrations), `DatabaseConfigProtocol.add_extension_migrations(name, migrations_path, settings=None, *, migration_mode=...)` (returning `None`), `resolve_extension_migration_mode`, and `migration_mode` on `ADKConfig`, `LitestarConfig`, and `EventsConfig`. Reconcilers execute `<migrations_path>/reconcile.py::reconcile(context: MigrationContext)` (`sqlspec.migrations.context.MigrationContext`) in `include_extensions` order before pending numbered revisions on every `upgrade(revision)` without recording synthetic `ext_<name>_*` rows, preserve reconciled tables across partial downgrades, and execute `reconcile.py::downgrade(context)` (or `down(context)`) in reverse `include_extensions` order when `downgrade` explicitly targets `base` (`downgrade("base")`) while retaining prior `ext_<name>_*` rows across `verify(strict=True)` and previewing reconcilers in `upgrade(dry_run=True)` and `downgrade("base", dry_run=True)`. Versioned extension migrations (`ext_*`) now sort before core migrations in `include_extensions` order and are excluded from out-of-order and auto-sync checksum mismatch warnings; see [Unversioned Extension Schema Reconciliation](learn/migrations.md#unversioned-extension-schema-reconciliation).
* Added `commit: bool = True` and `strict: bool = False` to `ensure_schema_sync` and `ensure_schema_async` (`manage_schema=True, commit=False, strict=True` inside reconcilers to refuse missing `constraint_columns`, `unsafe_add_columns`, defaultless `NOT NULL` columns, missing tables under `create_schema=False`, and existing-column nullability narrowing or cross-family type drift with `MigrationError`), together with built-in `reconcile(context)` callbacks for `litestar` sessions, durable `events` queues (`poll_queue`, `notify_queue`, and Oracle `aq`/`txeventq`), and `adk` session, memory, and Cloud Spanner `adk_artifact` stores across all built-in adapters (`sqlite`, `aiosqlite`, `asyncpg`, `psycopg`, `psqlpy`, `cockroach_asyncpg`, `cockroach_psycopg`, `aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`, `duckdb`, `mssql_python`, `pymssql`, `oracledb`, `spanner`, `snowflake`, `bigquery`, `db2`, `sqlanywhere`, `sybase`, `teradata`, `arrow_odbc` on SQL Server and Db2, and `adbc` on backends with a resolved dialect or explicit FlightSQL `statement_config` dialect / `gizmosql_backend`).
* Added native Oracle AQ and TxEventQ queue provisioning during `events` schema reconciliation on Oracle 21c+ (`oracledb`), introducing `aq_channels` on `OracleEventsConfig` to enumerate `{channel}` queue templates provisioned and started via `DBMS_AQADM` on head upgrades without restricting runtime `publish` or dequeue channels.
* Litestar session stores on SQL Server, Oracle, and Arrow ODBC accept validated schema-qualified table names.
* Added `AmbiguousIdentifierError` (`sqlspec.exceptions`), raised when a catalog lookup matches several names that differ only by case and none matches exactly. Snowflake catalog reads and migration schema reconciliation match names exactly first, then case-insensitively only when one candidate remains.
* Added FTS5 search for ADK memory on ADBC SQLite when `memory_use_fts` is enabled, and one-time FTS companion index creation/rebuild when `memory_use_fts` is enabled on an existing `sqlite`, `aiosqlite`, ADBC SQLite, or `duckdb` ADK memory table.
* New `reset_session_on_release` driver feature resets session state (temporary tables, attached databases, settings, and similar) when a pooled connection is returned, for the SQLite, aiosqlite, DuckDB, PostgreSQL, CockroachDB, and MySQL adapters. See [Session Reset on Release](learn/configuration.md#session-reset-on-release).
* Mutating migration commands hold a lease lock (`<version_table>_lock`) on CockroachDB, Oracle, DuckDB, Spanner, Db2, Sybase ASE, SQL Anywhere, Teradata, and ADBC/Arrow ODBC SQLite and DuckDB. `migration_config["lock_lease_seconds"]` (default 900) sets the lease, which must exceed the longest single migration. BigQuery and Snowflake log a warning; run one migrator at a time there.

**Breaking changes:**

* Renamed and removed names. Update these when upgrading from v0.71.1:

    | Removed or renamed | Use instead |
    | --- | --- |
    | `SQLSpecManualMiddleware` (`sqlspec.extensions.starlette`, `sqlspec.extensions.fastapi`) | `SQLSpecTransactionMiddleware` (set `commit_mode` in the extension config) |
    | `SQLSpecAutocommitMiddleware` (same packages) | `SQLSpecTransactionMiddleware` (set `commit_mode` in the extension config) |
    | `FilterConfig` `cursor_keys` (Litestar and FastAPI providers) | `pagination_cursor_keys` |
    | `FilterConfig` `cursor_secret` (Litestar and FastAPI providers) | `pagination_cursor_secret` |

    ```diff
    -app.add_middleware(SQLSpecAutocommitMiddleware, config_state=state)
    +app.add_middleware(SQLSpecTransactionMiddleware, config_states=[state])

     FilterConfig(
         pagination_type="cursor",
    -    cursor_keys="id",
    -    cursor_secret=secret,
    +    pagination_cursor_keys="id",
    +    pagination_cursor_secret=secret,
     )
    ```

* Litestar injected connections, Litestar on-demand request sessions, and the Sanic plugin now forward handler exceptions (including mapped exceptions and cancellations) to the connection context and force rollback under `autocommit` when an exception handler returns a `2xx` response. A failed or cancelled request now rolls back on psycopg, cockroach_psycopg, sqlite, aiosqlite, duckdb, and spanner, where it committed; discards the outermost thread connection on pymssql, sybase, sqlanywhere, and db2; and rolls back explicitly on psqlpy, oracledb sync, and mssql_python.
* Litestar `commit_mode`, `extra_commit_statuses`, and `extra_rollback_statuses` now apply to injected connections, which stay open until the response starts, while `ConnectionCleanupMiddleware` and Sanic `http.lifecycle.complete` release residual connections on pre-response cancellations, disconnects, and streaming on-demand sessions.
* Litestar `get_annotation`, `provide_db_session`, and `provide_db_connection` (with the `_sync` and `_async` forms of the last two) raise `KeyError` when given a config class shared by several registered configurations, as `get_config` does, where they used the first one registered. Pass the configuration instance or its `session_key`, `connection_key`, or `pool_key` instead.
* aiosqlite provide_connection, provide_session, and pool.get_connection now commit open work on a clean exit, matching sqlite, where they rolled it back. Exiting with an exception, including cancellation, still rolls back. Call rollback() before a clean exit to discard work.
* `where_any()`, `where_not_any()`, their `or_where_*` forms, and `sql.not_any_()` no longer parse strings as subqueries, and raise `SQLBuilderError` for a string. Any other iterable, including a generator, binds its elements. Before: `.where_any("a", "SELECT x FROM y")`. After: `.where_any("a", sql.select("x").from_("y"))`.
* `sql.exists_()`, `sql.any_()`, `sql.all_()`, `sql.in_()`, `where_exists()`, and `where_not_exists()` accept only query builders, `SQL` objects, and SQLGlot nodes, plus `BuiltQuery` for the `sql.*_()` fragments, and raise `SQLBuilderError` for strings and other objects, where they parsed the value's text as SQL. Before: `.where_exists("SELECT 1 FROM y")`. After: `.where_exists(sql.select("1").from_("y"))`.
* `Merge` update and insert clauses always bind string values as parameters. Qualified columns, arithmetic over them, and `CURRENT_TIMESTAMP`, `CURRENT_DATE`, and `CURRENT_TIME` no longer render from strings, so existing calls keep building but store the literal text. Before: `.when_matched_then_update(name="src.name", updated_at="CURRENT_TIMESTAMP")`. After: `.when_matched_then_update(name=sql.col("name", "src"), updated_at=sql.var("CURRENT_TIMESTAMP"))`.
* Function calls and subqueries in table strings now raise `SQLBuilderError`; pass expression objects instead, such as `from_(sql.func("fn", 1), alias="f")` or `from_(sql.raw("fn(:n)", n=1), alias="f")`. A parenthesis inside a name quoted in the builder's dialect stays part of that name.
* Query builders now validate table and alias strings. `from_`, `join`, `using`, `into`, `table`, and CTE names read the text with the builder's dialect and accept a dotted table name with an optional single-identifier alias (`t u` or `t AS u`), including quoted identifiers, and raise `SQLBuilderError` for any other text. Pass join conditions through `on`. DDL and statement target names accept a name only. T-SQL builders also accept a table variable such as `@tv`. Unquoted text holding whitespace other than ASCII space, tab, and line breaks, or format or control characters, raises. Table text must be trusted, because engines may resolve names to files or external sources; DuckDB users can set `enable_external_access` to `False` to block file access.
* Framework default `commit_mode` changed from `"manual"` to `"autocommit"` across Litestar, FastAPI, Starlette, Flask, and Sanic (`"autocommit_include_redirect"` commits `2xx`–`3xx` responses for Inertia, HTMX, and HTML form redirects, and `"manual"` now explicitly rolls back uncommitted work on request release on every adapter). ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* BigQuery configurations use `commit_mode="manual"` in the Litestar, FastAPI, Starlette, Flask, and Sanic plugins, and an explicit `"autocommit"` or `"autocommit_include_redirect"` raises `ImproperConfigurationError` when the plugin is created. Remove the setting or set `commit_mode="manual"`, and call `commit()` in the handler to keep work done inside an explicit BigQuery transaction.
* Updated Google ADK support to `google-adk >= 2.14.1` and moved ADK scoped state merging into store transactions (`create_session` and `append_event_and_update_state` replace `app_state` / `user_state` snapshot keyword arguments with `app_state_delta` and `user_state_delta`, merge atomically via row locks, `BEGIN IMMEDIATE`, Spanner read-write transactions, or compare-and-swap retries where row locks are unavailable, and return merged state in `StoredSession["state"]`); `get_events(limit=N)` across all 24 ADK stores now returns the `N` most recent events ordered chronologically ascending. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* FastAPI and Litestar cursor pagination requires a cursor secret (`pagination_cursor_secret`, `SQLSPEC_PAGINATION_CURSOR_SECRET`, or `SECRET_KEY`) and raises `ImproperConfigurationError` without one. Cursor tokens are bound to the request tenant of every tenant-enabled configuration, so tokens issued earlier restart from the first page.
* FastAPI and Litestar search providers escape `%`, `_`, and `/` in search input by default; set `search_escape_wildcards=False` in the filter config to keep wildcard matching.
* Explicit builder parameter names passed to `add_parameter(name=...)` or `load_parameters` must be ASCII identifiers or positional numbers.
* `upgrade` and `downgrade` refuse to run when an applied migration file no longer matches its recorded checksum. Restore the file, or review the change and set `migration_config={"verify_checksums": False}`.
* On PostgreSQL, the migration tracking table is resolved in the configured `version_table_schema` or the session's `current_schema()`, never through `search_path`, and must be owned by the migrating role, a role it belongs to, or a superuser. The table is refused when it has rewrite rules, or when row-level security applies to the migrating role (forced, or enabled on a table the role does not own).
* `delete_entries_by_session` on ADK memory stores now requires `app_name` and `user_id` and deletes only that owner's entries.
* SQLite and aiosqlite treat a `file:` database path as a URI only when `uri=True` is set; without it the value is a plain filename.
* `LocalStore`, `file`-protocol `FSSpecBackend`, and local `ObStoreBackend` delete directories only with `recursive=True` and refuse to delete their root.
* DuckDB pooled connections now roll back uncommitted work when returned instead of committing it. Call `commit()` before the session ends to keep changes.
* Schema extraction (`--from-schema`, `dump-schema`) and `squash --strategy schema` refuse tables protected by Oracle VPD or SQL Server security policies, and warn about PostgreSQL grants, functions, triggers, and domains they do not emit.

**Deprecated:**

* These names still work and emit a `DeprecationWarning`. They are removed in v0.74.0:

    | Deprecated | Use instead | Removed in |
    | --- | --- | --- |
    | Litestar `provide_request_session`, `provide_request_session_sync`, `provide_request_session_async` | `provide_db_session`, `provide_db_session_sync`, `provide_db_session_async` | 0.74.0 |
    | Litestar `provide_request_connection`, `provide_request_connection_sync`, `provide_request_connection_async` | `provide_db_connection`, `provide_db_connection_sync`, `provide_db_connection_async` | 0.74.0 |
    | Litestar `session_provider_maker`, `connection_provider_maker`, `pool_provider_maker` | `db_session_provider_maker`, `db_connection_provider_maker`, `db_pool_provider_maker` | 0.74.0 |
    | `get_or_create_session` (Starlette, Flask, Sanic) | `get_or_create_db_session` | 0.74.0 |
    | Spanner `provide_read_session` (`SpannerSyncConfig`, `SpannerAsyncConfig`) | `provide_replica_session` | 0.74.0 |

**Changed:**

* Added root `SECURITY.md` support policy, updated [Litestar Integration](integrations/litestar.md) and [Litestar Multi-Tenancy](learn/recipes/multi-tenancy-frameworks.md#litestar) for middleware lifecycle ordering, lazy write transactions, and closed session behavior. Raised minimum floors for `pyarrow >= 14.0.1`, `opentelemetry-api >= 1.45.2` (constraining `opentelemetry-sdk >= 1.45.2`), and `google-adk >= 2.14.1`, capped `pymysql <= 1.2.0` for `aiomysql` compatibility, added `cibuildwheel` and `hatchling` to `[dependency-groups].build`, removed unused `hatch-cython` hooks and setuptools metadata, added `tools/scripts/setup-env.sh` and `make setup-env` for package index setup while keeping `[tool.uv]` active, narrowed `.github/CODEOWNERS` for `/.github/`, `/pyproject.toml`, `/uv.lock`, and `/tools/scripts/` to `@litestar-org/maintainers`, added `tools/scripts/export_hashed_requirements.py` (`cli`, `runtime`, `build`, `pgo`, `pgo-validate`, `test`, and `smoke` profiles) to generate hash-pinned requirement subsets with `pip install --require-hashes`, `--no-build-isolation` on `uv build`, and `CIBW_BUILD_FRONTEND: "pip; args: --no-build-isolation"` across `.github/workflows/publish.yml`, `.github/workflows/test-build.yml`, and `.github/workflows/pgo-validate.yml`, added `--frozen` to release `uv sync` steps, and restricted `publish-release` in `.github/workflows/publish.yml` to `github.event_name == 'release'`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Added `pagination_cursor_ttl` and `pagination_cursor_encrypted` configuration options, next to `pagination_cursor_secret` (renamed from `cursor_secret`), on `FilterConfig` (`litestar`, `fastapi`), `LitestarConfig`, `StarletteConfig`, `FastAPIConfig`, and `SQLSpecPlugin` (falling back to `SQLSPEC_PAGINATION_CURSOR_SECRET` and `SECRET_KEY` environment variables), deriving per-endpoint keys via `HMAC-SHA256` and supporting expiring or encrypted (`e1.`) `CursorFilter` tokens alongside per-process deterministic observability sampling salt isolation (`SamplingConfig` in `sqlspec.observability`). ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Isolated unnamed DuckDB in-memory configurations (`""`, `":memory:"`) to per-config `:memory:sqlspec_<uuid>` pools with private `sqlspec_duckdb_*` temporary spill directories cleaned up on pool close, normalized DuckDB ADBC `:memory:` URIs, and extended MySQL/MariaDB ADK schema reconciliation (`aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`) to upgrade legacy non-binary identity columns to `utf8mb4_bin` via `ALTER TABLE ... MODIFY COLUMN` without dropping data. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* `sqlspec db stamp` now prompts for confirmation before modifying migration tracking records unless `--no-prompt` is passed, matching `upgrade` and `downgrade`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Documented in [Read Replicas](learn/recipes/read-replicas.md) that `SELECT` statements calling write-performing user-defined functions (UDFs) must execute inside `RoutingContext.primary()`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Updated `BaseMigrationRunner.calculate_checksum` to emit 64-character SHA-256 hex digests while retaining 32-character legacy MD5 compatibility in `BaseMigrationRunner.verify_migration_checksum`; `downgrade("-1")` preserves reconciled extension tables while explicit `downgrade("base")` drops them. Stock `SyncMigrationTracker` and `AsyncMigrationTracker` now allocate `execution_sequence` in a single `INSERT ... SELECT` statement on supported dialects and acquire dialect migration locks (`pg_try_advisory_lock` polling with `timeout_seconds` and `pg_advisory_unlock` skipping CockroachDB, MySQL `GET_LOCK`, SQL Server `sp_getapplock`, and SQLite `BEGIN IMMEDIATE`) across mutating commands. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Updated `redact_sql_literals` (`sqlspec.observability`) for single-pass comment-aware and union ANSI/backslash single-quote, dollar-quote, Oracle alternative-quote, and numeric literal masking across trace spans, `StackExecutionError` messages, and logs; added `get_w3c_trace_context` and `OTelConsoleFormatter` control-character escaping in `sqlspec.observability`; and normalized header extraction and `latin-1` lowercase header matching across `CorrelationExtractor` and Litestar `CorrelationMiddleware`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Switched `asyncpg`, `cockroach_asyncpg`, `psqlpy`, `duckdb`, `teradata`, `adbc`, and `arrow_odbc` under `"autocommit"` and `"autocommit_include_redirect"` to open write transactions lazily on first mutation, and raised `ImproperConfigurationError` if a session is used after its connection has been released. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Lateral joins still accept one possibly qualified function call as a string, without subqueries, statements, or comments. A named function runs with the arguments it is given, and some engines provide functions that read files or run SQL text, so this text must be trusted.
* ADK stores can declare extra `extension_config["adk"]` keys through an `extension_config_options` `ClassVar`, matching the `events` extension. Validation accepts `ADKConfig` keys, the built-in adapter's `*ADKConfig` keys, and the options declared by both `adk_store_class` and `adk_memory_store_class`.
* **Behavior change for third-party adapters:** external ADK stores must now declare extra options through `extension_config_options`. Configurations with explicit ADK stores and an `adapter_name` outside `sqlspec.adapters`, supported since v0.70.1 ([#877](https://github.com/litestar-org/sqlspec/pull/877)), skipped option validation and accepted any key. Undeclared keys and typos now raise `ImproperConfigurationError`, including memory settings outside `ADKConfig` such as `vector_dimensions`.
* `StorageRegistry` resolves `file://` URIs and bare local paths to `LocalStore` (`backend="local"`) by default rather than `ObStoreBackend`, unless `backend="obstore"` or `backend="fsspec"` is explicitly requested. `LocalStore`, `ObStoreBackend`, and `FSSpecBackend` now reject unknown or conflicting `write_bytes_*` / `write_text_*` keyword arguments with `TypeError` or `ValueError` instead of silently discarding them. ([#888](https://github.com/litestar-org/sqlspec/issues/888))
* `SQL(..., dialect=...)` statements compile faster: frozen statement configurations keep one derived configuration per dialect instead of rebuilding it on every statement.
* `execute_script` binds parameters per statement for `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `WITH`, `VALUES`, `CALL`/`EXEC`, and Oracle PL/SQL blocks. Other statements (DDL, `SET`, `PRAGMA`, `DO`, `NOTIFY`, `COPY`, `VACUUM`) still receive escaped literals.
* `SQLFile.checksum` is a SHA-256 digest.

**Fixed:**

* **Core & Query Builders**: Normalized generated parameter names and dialect-aware placeholder scanning (`sqlspec.core`), skipped statement caching for oversized scripts and scripts containing embedded values, preserved bare negative numeric literals during parameter normalization, and aligned mapping column ordering, `Merge` dict sources, scalar `parse_column_expression` parsing, and vector distance validation in `sqlspec.builder`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* **Storage & Ingestion**: Confined local file URIs to resolved root paths after unquoting across `LocalStore`, `ObStoreBackend`, and `FSSpecBackend`, dialect-quoted staged merge and checkpoint DDL in `sqlspec.storage`, rejected empty conflict keys and empty parquet/ORC shards, and bounded gzip decompression fixture reads. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* **Object storage keys**: `FSSpecBackend` copies, moves, and deletes keys containing `*`, `?`, or `[` literally instead of expanding them as glob patterns, and deletes on filesystems that implement only `rm()`. `s3a://`, `abfs://`, and `abfss://` URIs resolve object keys without the bucket or container prefix on the default backend.
* **Adapters & Connection Pools**: Standardized ODBC and URI connection escaping and validation across database adapters, routed `AdbcConfig.provide_connection()` through the pool when configured, enforced `create_connection()` exception mapping (`db2`, `adbc`, `arrow_odbc`), aligned MySQL (`aiomysql`, `asyncmy`, `mysqlconnector`, `pymysql`) exception mapping parity and post-connect replica read-only initialization, enforced rollback-on-checkin and unhealthy connection eviction in sync and async pools, preserved caller-supplied connections and Oracle DRCP session resets on exit, handled MySQL `REPEATABLE READ` EOF snapshot rollback (`aiomysql`, `asyncmy`), and aligned PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`) JSON string scalar decoding. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* **Web Frameworks, Events & Google ADK**: Aligned lazy request driver preparation, streaming session release via `ConnectionCleanupMiddleware`, and sub-second session store TTL expiration across `litestar`, `fastapi`, `starlette`, `flask`, and `sanic`, honored `extension_config["starlette"]` fallback/conflict checks in FastAPI, validated duplicate `session_key`/`connection_key`/`pool_key` configs in Litestar, enforced label allow-list validation in `PrometheusStatementObserver`, added channel-scoped event claims, lease-checked `ack`/`nack` updates, and `EventsConfig` (`max_attempts`, `retry_backoff_seconds`) exponential backoff in `sqlspec.extensions.events`, enforced `(app_name, user_id)` scoping across all 24 ADK session stores and 23 ADK memory stores, and resolved DuckDB 2.0.0 ADK foreign-key index/cascade delete constraints. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* **Migrations & CLI**: Propagated `MigrationError` for non-zero exit codes across migration CLI commands (including `sqlspec db fix` target collisions) and `adk memory verify`, escaped `.py` template docstrings and `.sql` metadata headers, fixed MySQL `--from-schema` / `dump-schema` `table_name` parameter binding (`MySQLSyncDataDictionary` / `MySQLAsyncDataDictionary`), switched Python migration inspection (`verify`, `--dry-run`, `stamp`, reconciliation) to AST parsing without module execution, rejected duplicate migration versions and non-empty `init` overwrites, skipped `-- name:` markers inside SQL literals/block comments in `SQLFileLoader`, restricted reconciler extension teardown strictly to explicit `downgrade("base")`, matched unquoted tracking table schemas case-insensitively while preserving quoted case, and enabled strict checksum verification across versioned extension migrations and `replaces` squashes. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* **Filters, Parameters & Cursor Pagination**: Rendered `AnyCollectionFilter` / `NotAnyCollectionFilter` as `col = ANY(ARRAY[...])`, aligned `SearchFilter` wildcard escaping (`ESCAPE '/'`), preserved positional parameters in `SQL.explain()`, detected adjacent named and dollar placeholders (`VALUES (:a,:b)`, `($1,$2)`), mapped cursor value decoding conversion errors to `InvalidCursorError`, and fixed the bound-parameter ADBC URI example in `docs/databases/adbc.md`. ([#916](https://github.com/litestar-org/sqlspec/pull/916))
* Closing an aiosqlite pool now stops and joins the worker threads of connections whose open or retirement was interrupted by cancellation, so no worker posts to the event loop after it closes (`RuntimeError: Event loop is closed`), and an `acquire()` cancelled while opening a connection no longer hangs.
* Db2 extension downgrades for ADK, Litestar session, and events tables check the catalog before dropping, so retrying a partially applied downgrade succeeds instead of failing on the already-dropped table. Stores provide these drops through `downgrade_drops()`.
* Fixed `ObStoreBackend.stream_arrow_sync` and `stream_arrow_async` failing on every call in compiled wheels with `TypeError: bytes object expected; got obstore.Bytes`. PyArrow now reads obstore's buffers directly without a copy.
* `ObStoreBackend.read_arrow_sync` and `read_arrow_async` no longer copy the object into a Python `bytes` while holding the GIL: remote objects are parsed zero-copy from the `obstore.Bytes` buffer through `pyarrow.BufferReader`, and `file://` stores read Parquet straight from disk. `file://` stores also read bytes with `Path.read_bytes`, which releases the GIL during the read.
* `ObStoreBackend` streaming writes now abort incomplete multipart or staged `file://` uploads on writer exceptions and `asyncio.CancelledError` without emitting trailing Parquet footers or deleting pre-existing destination objects. ([#898](https://github.com/litestar-org/sqlspec/issues/898))
* Fixed `t AS u` rendering `AS AS u`, and rendered table aliases as quoted identifiers on every dialect.
* Fixed the `MERGE` target renderer removing quotes from names that require them, and subquery aliases leaking into bound parameter names.
* Fixed `join` and `Update.from_` dropping the alias on function expressions, and `from_` and `join` mishandling `sql.raw` fragments with parameters.
* Scoped temporal `exp.Version` rendering overrides to builder-constructed `as_of` / `create_temporal_table()` clauses, keeping SQLGlot's native version syntax intact for non-builder expressions and dialects. ([#896](https://github.com/litestar-org/sqlspec/pull/896))
* Query builder methods keep the whole expression when given `sql.raw()` or a SQLGlot node. `do_update()`, `on_duplicate_key_update()`, `Merge` `WHEN` clauses, `join(on=...)`, `where_in()`, `where_not_in()`, `where_exists()`, and `where_not_exists()` now render values such as `a + 1`, `NULLIF(a, 0)`, `a > 1 AND b < 2`, and `UNION` queries in full, where they rendered only the right operand.
* `Column`, `Case`, aggregates such as `sql.count()`, other expression wrappers, and subquery builders render as SQL in `Update.set()`, `Insert.values()`, `sql.values()`, conflict updates, `Merge` clauses, `where_eq()` and the other comparison helpers, `where_in()`, and `where_between()`, where they bound as parameter objects that drivers could not accept. Comparison helpers also render `Column` and SQLGlot nodes, so `where_eq("a", sql.c.b)` compares two columns.
* `select()` and `select_only()` render subquery builders and SQLGlot query nodes as parenthesized scalar subqueries and merge their parameters, where they rendered `SELECT SELECT ...` and dropped the parameters.
* Objects that only expose attributes named `expression`, `sql`, or `parameters`, such as a decoded request model with those fields, now bind as parameters at every builder value site. Only SQLGlot nodes, SQLSpec expression wrappers, `SQL` objects, and query builders render as SQL, so application data cannot become SQL through its field names. `where_any()`, `where_not_any()`, `where_exists()`, `where_not_exists()`, `where()`, and `join(on=...)` raise `SQLBuilderError` for such objects.
* `SQL` objects without parameters render at builder value sites, where they raised `AttributeError`, and `SQL` objects with positional parameters raise `SQLBuilderError`, because they cannot merge into named builder parameters. `select()` wraps `SQL` objects holding a query as scalar subqueries.
* `where_any()` lists and `Merge.using()` dict sources render expression values as SQL. PostgreSQL and Oracle dict sources pass rows as JSON and raise `SQLBuilderError` for them.
* `.returning()` on `Insert`, `Update`, and `Delete` builders parses each string as one SQL projection on every dialect, so `"*"`, `"a AS x"`, `"t.a"`, and `"a + 1 AS x"` no longer render as one quoted identifier. A string that is not exactly one projection raises `SQLBuilderError`, as does an argument that is not a string, SQLGlot node, expression wrapper, `SQL` object, or query builder. Behavior change: `"first name"` now renders `first AS name` and `"first-name"` renders `first - name`, with no error; pass `sql.col("first name")` or `sql.c["first-name"]` to name a column with those characters. A bare number such as `"1"` now renders the number rather than a column named `1`; a word with a letter, such as `"2fa"` or `"1e5"`, stays one column.
* T-SQL builder output now runs on SQL Server: `.returning()` qualifies columns and `*` with `INSERTED` on insert and update and `DELETED` on delete, and `DELETE` renders its target before `OUTPUT`. Subqueries in `.returning()` raise `SQLBuilderError` on T-SQL. Raw `SQL` statements are unchanged.
* `sql.update("t AS u")`, `sql.delete("t AS u")`, `sql.insert("t AS u")`, and `sql.merge("t AS u")`, along with `.table()`, `.from_()`, and `.into()` on those builders, keep the alias on every dialect, where they rendered one quoted identifier such as `[t as u]`. `"t u"` also reads as an alias, so quote a table name that contains a space. T-SQL renders aliased targets as `UPDATE u ... FROM t AS u` and `DELETE u FROM t AS u`, and raises `SQLBuilderError` for an aliased `INSERT` target. Table names that start with a SQL keyword, such as `update_log AS u`, no longer read as SQL statements.
* `SqlanywhereConfig.supports_migration_schemas` is now `False`, because the SQL Anywhere driver cannot switch schemas. `-- schema:` directives, `default_schema`, and `version_table_schema` raise `MigrationError` on SQL Anywhere. To keep an existing tracking table, replace `default_schema` or `version_table_schema` with `version_table_name="<schema>.ddl_migrations"`, and qualify objects in the migration SQL.
* Adapters without migration schema support now raise `MigrationError` for `default_schema` and `version_table_schema` when migration commands are created, and for `default_schema` in `SyncMigrationRunner` and `AsyncMigrationRunner`, instead of ignoring them. This affects SQLite, aiosqlite, aiomysql, asyncmy, mysql-connector, PyMySQL, BigQuery, Spanner, Arrow ODBC, Sybase ASE, and non-PostgreSQL ADBC. A schema-qualified `version_table_name` remains accepted.
* DuckDB and Oracle restore the session schema after a migration, so the schema no longer carries into the next session on a pooled connection or into later migrations. `current()` no longer creates an empty tracking table in the previous migration's schema on DuckDB.
* A failed migration now rolls back before the session schema is reset, on every adapter. The original error reaches the caller instead of an aborted-transaction error from the reset, and SQL Server no longer commits partial work from a failed transactional migration.
* A quoted Db2 `version_table_name` such as `"App"."Tracker"` now creates the tracking table with that exact name, so later runs find it instead of repeating `CREATE TABLE`.
* Built-in configuration subclasses with explicit ADK stores accept the options those stores declare instead of raising `ImproperConfigurationError`.
* SQL Server (`mssql_python`, `pymssql`, and `arrow_odbc`) ADK `create_tables()` now scopes index existence checks by `(schema, table, index)` identity instead of bare index names, so required ADK indexes are no longer skipped when another table in the schema owns an index with the same name.
* Oracle ADK initial migrations (`0001_create_adk_tables`) now invoke `prepare_schema_sync` / `prepare_schema_async` on `context.driver` across both session and memory stores, detecting the Oracle database version on the active migration driver instead of opening a second session.
* Clarified the `v0.70.0` ADK schema note that stated existing ADK tables must be reset: fresh initialization uses the current schema, while automated upgrades for pre-`v0.70.0` ADK schemas and rows are unavailable, so inspect existing tables against the current schema before reusing them.
* `OracledbSyncDataDictionary.get_indexes(table=None)` and `OracledbAsyncDataDictionary.get_indexes(table=None)` now bind `table_name=None` when querying schema-wide indexes, fixing an Oracle bind-variable mismatch during `table=None` index introspection.
* `CreateTable` and `AlterTable` (`build_column_expression`) now emit `DEFAULT <expr>` before `NOT NULL` when `dialect="oracle"`, matching Oracle's required column constraint order, and emit `NOT NULL` before `PRIMARY KEY` for inline primary-key columns when `dialect="db2"`.
* `SyncMigrationTracker` and `AsyncMigrationTracker` now accept uppercase column keys (such as `VERSION_NUM` on Db2 Arrow ODBC and ADBC drivers) when reading current and applied migration versions.
* `PythonFileLoader.validate_migration_file()`, `PythonFileLoader.has_downgrade()`, `SyncMigrationRunner.load_migration()`, and `AsyncMigrationRunner.load_migration()` now extract Python migration metadata, callable bindings, and checksums via `ast.parse` during `--dry-run` and `verify()` without importing or executing migration modules.
* `BaseMigrationCommands.init_directory()` (`sqlspec db init`) now writes a valid Python docstring to `__init__.py` and raises `MigrationError` instead of overwriting existing `__init__.py` or `README.md` files, and `BaseMigrationRunner._build_sorted_listing()` raises `MigrationError` when multiple files map to the same migration version.
* `SQLFileLoader._parse_statements()` now skips `-- name:` and `-- fragment:` markers inside SQL string literals, quoted identifiers, dollar-quoted blocks, and block comments via `_scan_sql_comments()`.
* `MySQLSyncDataDictionary` and `MySQLAsyncDataDictionary` (`get_indexes(table=None)` and `get_constraints(table=None)`) now bind `table_name=None` on schema-wide catalog queries, resolving parameter binding errors on MySQL and PyMySQL `--from-schema` and `dump-schema` runs.
* `MssqlPythonConfig` and `MssqlPythonConnectionPool` now explicitly disable native pyodbc pooling when pooling is disabled or pools close. ([#915](https://github.com/litestar-org/sqlspec/pull/915))
* Result streams now close when their session ends. Iterating a stream after its session block exits raises `ImproperConfigurationError` instead of reading from a connection that another session may be using.
* PostgreSQL and CockroachDB stream transactions are finalized only on the connection that opened them.
* The PyMySQL, pymssql, Sybase, SQL Anywhere, and Db2 sync pools give each asyncio task its own connection, and Snowflake and Teradata nested connection contexts no longer share a lease across tasks.
* Litestar SQLSpec session stores use the request's open database session, so a store on the request's config no longer waits for a second connection, and session changes commit or roll back with the request.
* `select_with_total` and service `paginate` on DuckDB bind the count query's parameters to the right placeholders when the select list has parameters.
* psycopg keeps literal `%%` unchanged in SQL written with `?` or `:name` placeholders. Placeholders inside SQLite/SQL Server bracket identifiers and nested PostgreSQL/DuckDB comments are no longer counted, and unterminated literals no longer slow down parameter scanning or statement splitting.
* `alter_column_type(using=)`, column `check=`, CHECK constraint conditions, and partial-index `where()` accept a single expression and raise `SQLBuilderError` otherwise.
* Inlined script literals render Enum values, valid GoogleSQL strings on Spanner, and backslash strings that are correct under MySQL `NO_BACKSLASH_ESCAPES`.
* Forged cursor values raise `InvalidCursorError`; deeply nested statements raise `SQLParsingError`; statement splitting past the nesting limit raises `SQLParsingError`; ADBC conversion failures raise `DataError`; builder `where_in(col, [])` matches no rows instead of rendering `IN ()`; statement cache keys use 128-bit digests over the full SQL text.
* Migration messages, authors, and squash descriptions containing Unicode line separators, vertical tabs, form feeds, or other control characters no longer create extra header lines.
* Migration checksums detect every edit outside the exact single-line `-- name: migrate-<version>-up/down` and `Version:` headers, including moving an up/down header. Checksums recorded by earlier releases still verify for unchanged files and are re-recorded in the new form the next time `verify`, `upgrade`, or `downgrade` runs.
* ADK memory entries with the same id no longer collide across apps and users.
* SQLite and aiosqlite ADK sessions can append events right after `create_session`.
* Table-backed event queues apply `ack` and `nack` only to events the same channel instance leased, and count only those.
* Litestar store table names and channel prefixes with a trailing newline are rejected.
* `without_indexes` and `drop_indexes=True` keep unique indexes in place.
* SQLite and aiosqlite detect in-memory databases from the parsed URI.
* Storage logs and errors no longer include URI credentials or query strings.
* msgspec field aliases apply to top-level result columns only.
* Environment parsing errors no longer include the raw value.
* Literal redaction masks double-quoted strings for MySQL, MariaDB, and BigQuery.
* The Oracle wallet key converted from `ewallet.p12` is encrypted with `wallet_password` when one is set.
* ADK stores on SQL Server, Sybase ASE, SQL Anywhere, and Teradata match session and owner keys case- and accent-sensitively.
* ADBC SQLite and DuckDB staged loads (`stage_table=True` or `conflict_keys`) write rows to the target table.
* Optional extras declare minimum supported versions.
* Compiled wheels no longer lose or replace an error when async cleanup runs while it is being handled. A failed SQLite extension load during aiosqlite connection setup now raises instead of being ignored, and failed async row streams, pool checkouts, transaction commits, and migrations raise the original error.
* Cancelling a task that is waiting on an async session, cursor, or storage write in a compiled wheel now cancels it. An aiosqlite event channel `unsubscribe` no longer hangs.
* Concurrent migrators on CockroachDB wait for the migration lock when the claim hits a serialization conflict, instead of failing with `SerializationConflictError`.

### v0.71.1 - Documentation overhaul, generated configuration tables, and query builder fixes

**Added:**

* Added `tools.docs.generate_config_tables` (`render_typeddict_table`, `render_filter_catalog_table`, `sync_markdown_markers`, and `check_adapter_reference_parity`) to synchronize deterministic `TypedDict` configuration tables, `StatementFilter` catalog tables, and adapter reference symbol parity across `docs/`.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))
* Added `supports_vectors` capability metadata across the CockroachDB, DuckDB, MariaDB, Oracle, SQL Server, BigQuery, and Spanner data dictionary dialect configurations.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))
* Overhauled the documentation suite (`docs/learn/`, `docs/databases/`, `docs/integrations/`, `docs/reference/`, `docs/contributing/`, and `docs/examples/`) with runnable `pymdownx.snippets`, generated configuration tables across all 22 adapters and framework extensions, and expanded Query Builder, SQL File Loader, and CLI reference guides.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))

**Changed:**

* `sql.not_any_()` now takes `(column, values)` and returns the full `NOT (column = ANY(...))` condition, matching `Column.not_any_()`, `.where_not_any()`, and `NotAnyCollectionFilter`. `values` accepts a value list (bound as parameters) or a subquery whose parameters merge into the outer query. The previous one-argument form only produced invalid `NOT ANY(...)` SQL.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))

**Fixed:**

* `.where_eq(col, None)` / `.where_neq(col, None)` (including `or_` variants, `("col", None)` tuples, and `SQL.where_eq` / `SQL.where_neq`) render `col IS NULL` / `NOT col IS NULL` instead of binding a NULL parameter.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))
* `sql.exists_()`, `sql.any_()`, and `sql.all_()` fragments built from parameterized subqueries merge their parameters into the outer query when used in `.where()`, `.having()`, or `Column` comparisons. Passing `sql.in_()` directly to `.where()` raises `SQLBuilderError` pointing to `.where_in()`.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))
* Fixed `Select` query builder lock preservation (`for_update` / `for_share` when `dialect=None`), `ExpressionWrapper` alias delegation in `SQLFactory.select()` and `Select`, `CaseBuilder` parameter propagation in `Select` / `WhereClauseMixin` / `HavingClauseMixin`, `Update.table(...)` clause ordering when called after `.set(...)` / `.where(...)`, `Insert.columns()` clearing when switching to `.from_select(...)`, `Delete` / `Update` CTE `.with_(...)` rendering, `Merge` source alias inference and `USING (<subquery>)` parenthesization, `CreateIndex` expression and `where` clause building, `&`/`|`/`~` column expression grouping, `from_(..., alias=..., as_of=...)` string aliases, lateral `JOIN LATERAL` rendering, verbatim optimizer hints, `sql.bulk_insert()` positional placeholders, `to_sql(show_parameters=True)` parameter substitution, T-SQL vector distance guards, and `SQLFileLoader` hyphenated query name validation, reload cache invalidation, and relative `load_sql()` single-file paths.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))
* Exported `PyMysqlSslParams` from `sqlspec.adapters.pymysql` and aligned `LifecycleConfig` callback type annotations with hook invocation signatures.
  ([#887](https://github.com/litestar-org/sqlspec/pull/887))

### v0.71.0 - SAP fixes, Arrow schemas, and SQL file guides

**Changed:**

* Restored the guide to fragments and slots in `SQLFileLoader` and `SQLSpec.get_sql()`. It includes a runnable example, safe bound values, and notes on namespaces, caching, and errors.
  ([#885](https://github.com/litestar-org/sqlspec/pull/885))
* Updated locked drivers and tools, including SQLGlot 30.29.0, python-oracledb 26.1.0, pymssql 2.4.6, Ruff 0.17.3, and Mypy 2.4.1. The supported minimum versions have not changed.

**Fixed:**

* Fixed how `SybaseConfig` and `SybaseConnectionPool` pass native options and FreeTDS aliases to pymssql. An alias needs an explicit nonzero `port`, even when `freetds.conf` defines one. This also applies to `is_server_alias=True`. Default session setup includes `SET CHAINED OFF`. See [Sybase connection setup](databases/sybase.md#connection-setup-and-protocol-negotiation).
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Kept the outer Sybase pool lease open when an inner lease fails. A failed outer lease still closes the connection.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Fixed column flags, computed values, constraint types, composite foreign keys, and table load order in `SybaseSyncDataDictionary`. Long defaults, checks, and view definitions now keep all chunks of their catalog text.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Fixed native ASE checks for migration and extension tables. Bounded `SybaseADKStore` and `SybaseADKMemoryStore` queries use `TOP` when the offset is zero or absent.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Fixed SAP staging tables, checkpoints, and index SQL. ASE staged upserts update matching rows, then insert new rows. SQL Anywhere uses `MERGE` with the supplied `conflict_keys`. Both honor `on_conflict="nothing"` and `exclude_update_columns`.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Fixed SAP types inferred by `CreateTable.from_arrow_schema()` and `CreateTable.from_records()`. ASE timestamps keep `BIGDATETIME`; SQL Anywhere keeps timestamps with time zones. String primary keys use `VARCHAR(255)`. Decimal precision above the dialect limit raises `SQLBuilderError`. ASE `BIGDATETIME` has no time-zone field, so normalize zone-aware values before loading them. See [SAP ASE type mappings](databases/sybase.md#type-mappings-dialect-notes).
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Empty row-based Arrow `table`, `batch`, and `reader` results now keep column names, including in storage exports. An explicit `arrow_schema` sets the types; fields without type hints use Arrow `null`. Empty Oracle native readers also keep supplied schemas. Sync native readers keep their schema metadata. See [empty Arrow results](learn/arrow-analytics.md#empty-results-and-explicit-schemas).
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Kept Arrow C stream exports working through `ArrowResult.write_to_storage_sync()` and `ArrowResult.write_to_storage_async()`, including empty Polars frames.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))
* Fixed the SAP system names in statement events and OpenTelemetry spans to `sybase` and `sqlanywhere`.
  ([#886](https://github.com/litestar-org/sqlspec/pull/886))

### v0.70.1 - Extension adapter name and store class resolution via ClassVars and MRO

**Added:**

* Added `sqlspec.utils.adapters` (`resolve_adapter_name` and `resolve_extension_store_class`) to centralize adapter name and store class resolution without `.split(".")[2]` module path derivations. Subclasses defined outside `sqlspec.adapters` resolve through their base classes in `sqlspec.adapters` via MRO, or by declaring explicit `adapter_name` and extension store ClassVars (`events_store_class`, `adk_store_class`, `adk_memory_store_class`, `litestar_store_class`).
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))
* Declared `adapter_name`, `events_store_class`, `adk_store_class`, `adk_memory_store_class`, and `litestar_store_class` `ClassVar` attributes on `DatabaseConfigProtocol`, `SyncDatabaseConfig`, `AsyncDatabaseConfig`, and extension base stores (`BaseEventQueueStore`, `BaseSQLSpecStore`, `_ADKStoreCommon`, `_ADKMemoryStoreCommon`).
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))
* Documented third-party adapter package and configuration subclass extension integration contracts in [docs/contributing/creating-adapters.md](contributing/creating-adapters.md#extension-integration-third-party-adapter-contract).
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))

**Fixed:**

* Fixed `BaseEventQueueStore` and `BaseSQLSpecStore` extension option validation for configuration and store classes defined outside `sqlspec.adapters`, preventing `IndexError` when resolving the adapter label.
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))
* Fixed extension migration loaders (`events` `0001_create_event_queue`, `litestar` `0001_create_session_table`, and `adk` `0001_create_adk_tables` / `0002_create_mssql_python_memory`) to resolve store classes for custom configurations and built-in subclasses.
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))
* Hardened `resolve_adapter_name` against recursive mock attribute expansion when inspecting unconfigured `unittest.mock.MagicMock` objects.
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))
* Fixed TypedDict literal key access in `tools/docs/generate_data_dictionary_docs.py` (`_format_capability_cell`).
  ([#877](https://github.com/litestar-org/sqlspec/pull/877))

### v0.70.0 - Sybase ASE and SAP SQL Anywhere adapters, streaming Arrow ingestion, canonical DDL synthesis, sharded fixtures, and documentation overhaul

**Added:**

* Added a pool for the native PostgreSQL ADBC driver. Set `AdbcConfig(pool_config={})` to reuse connections. Each lease has a wait timeout; each return clears session state. Pooling is off by default. See the [ADBC guide](databases/adbc.md#postgresql-connection-reuse) for supported settings.

* Added Sybase Adaptive Server Enterprise (`sqlspec.adapters.sybase` with `SybaseSyncConfig` and `SybaseSyncDriver`) and SAP SQL Anywhere (`sqlspec.adapters.sqlanywhere` with `SqlAnywhereSyncConfig` and `SqlAnywhereSyncDriver`) database adapters, custom SQLGlot dialects (`Sybase` and `SQLAnywhere` in `sqlspec.dialects.sybase`), data dictionaries (`SybaseSyncDataDictionary` and `SqlAnywhereSyncDataDictionary` with `SYBASE_CONFIG` and `SQLANYWHERE_CONFIG`), type converters (`SybaseOutputConverter` and `SqlAnywhereOutputConverter`), and extension stores for Litestar sessions (`SybaseStore`, `SqlAnywhereStore`), Event queues (`SybaseEventQueueStore`, `SqlAnywhereEventQueueStore`), and Google ADK sessions and memory (`SybaseADKStore`, `SybaseADKMemoryStore`, `SqlAnywhereADKStore`, `SqlAnywhereADKMemoryStore`).
  ([#870](https://github.com/litestar-org/sqlspec/pull/870))
* Added `arrow_odbc` dialect auto-detection and `information_schema` / system catalog introspection for Sybase ASE (`Adaptive Server Enterprise` / `ASE`) and SAP SQL Anywhere (`SQL Anywhere` / `Sybase IQ`), routing detected connections to the `sybase` and `sqlanywhere` data dictionaries.
  ([#870](https://github.com/litestar-org/sqlspec/pull/870))
* Added streaming Apache Arrow batch ingestion (`iter_arrow_batches`), PostgreSQL binary `COPY` framing (`encode_arrow_batch_pg_binary`, `iter_pgcopy_binary_chunks`, `iter_pgcopy_binary_chunks_async`), staged `MERGE` / `ON CONFLICT` upserts (`execute_staged_load_sync`, `execute_staged_load_async`) across `asyncpg`, `psycopg`, `psqlpy`, `oracledb`, `duckdb`, `sqlite`, `aiosqlite`, `bigquery`, `spanner`, `mssql_python`, `pymssql`, `db2`, and MySQL adapters, and bulk-load secondary index drop/recreate lifecycle helpers (`disable_secondary_indexes`, `rebuild_secondary_indexes`) on `SyncDriverAdapterBase` and `AsyncDriverAdapterBase`.
  ([#868](https://github.com/litestar-org/sqlspec/pull/868))
* Added canonical DDL squashing (`MigrationSquasher.fold_canonical_ddl`, `sqlspec squash --canonical`), live database schema dumping (`MigrationCommands.dump_schema`, `sqlspec dump-schema` with `--dialect`, `--schema`, `--include-domains`, `--exclude-domains`, `--exclude-tables`, and `--create-migration`), and data-driven DDL synthesis (`CreateTable.from_metadata`, `CreateTable.from_arrow_schema`, `CreateTable.from_records`, `CreateIndex.from_metadata`, `compile_table_ddl_results`, `get_schema_ddl`, and `profile_table`).
  ([#862](https://github.com/litestar-org/sqlspec/pull/862))
* Added sharded fixture loading (`find_fixture_files`, `load_fixture`, `iter_fixture_records`, `write_fixture_shards`), vector embedding column serialization across PostgreSQL (`pgvector`), Oracle (`VECTOR`), DuckDB, BigQuery, Spanner, and SQLite, and cross-adapter primary key sequence resynchronization (`sync_table_sequences`, `sync_table_sequences_async`) after explicit-ID fixture loads.
  ([#863](https://github.com/litestar-org/sqlspec/pull/863))
* Added generated Data Dictionary dialect and SQL query reference documentation (`docs/reference/data-dictionary/dialects/` via `tools.docs.generate_data_dictionary_docs`) covering all 13 dialect packs (`bigquery`, `cockroach`, `db2`, `duckdb`, `mssql`, `mysql` / `mariadb`, `oracle`, `postgres`, `spanner`, `sqlanywhere`, `sqlite`, and `sybase`), 214 SQL query files, and 336 named catalog queries.
  ([#874](https://github.com/litestar-org/sqlspec/pull/874))
* Added `on_connection_create` session setup callbacks on `SpannerSyncConfig` and `SpannerAsyncConfig`.
  ([#875](https://github.com/litestar-org/sqlspec/pull/875))

**Changed:**


* Renamed public Litestar stores: `SQLiteStore` to `SqliteStore`, `ADBCStore` to `AdbcStore`, and `DuckdbStore` to `DuckDBStore`. Update imports and store construction accordingly. DuckDB ADK exports likewise use `DuckDBADKStore`, `DuckDBADKMemoryStore`, `DuckDBADKConfig`, and `DuckDBADKFTSOptions` instead of their `Duckdb` spellings.

* Removed `SybaseSyncEventQueueStore` and `SqlanywhereSyncEventQueueStore`; use `SybaseEventQueueStore` and `SqlanywhereEventQueueStore` respectively.

* Standardized database failures as SQLSpec exceptions across statement execution, cached queries, bulk loads, and transaction boundaries. Code catching native driver errors should catch the corresponding `sqlspec.exceptions` classes instead. Constraint violations retain specific classes such as `UniqueViolationError` and `ForeignKeyViolationError`; syntax errors raise `SQLParsingError`. MySQL errors 1061 and 1091 now raise `OperationalError` instead of being suppressed. Original driver exceptions remain available as causes when the driver supplies an exception object.

* Changed default SQLite `:memory:` pools to share one database across connections within that pool. Shared cache does not enable dirty reads by default; applications that deliberately need dirty reads must explicitly configure `read_uncommitted`.

* Successful Psycopg `on_connection_create` hooks now commit their setup transaction before a connection enters the pool. Session settings such as `search_path` and timezone persist, and failed setup is rolled back. Hooks must not rely on their writes remaining uncommitted.

* ADK table-name validation now rejects schema or dataset qualifiers where the selected adapter cannot generate valid qualified DDL. Supported schema-qualified stores retain that capability.

* ADK schema changes target newly initialized stores. Existing ADK tables must be reset and recreated for this release; resetting removes their stored sessions and memories. Upgrade migrations for these schema changes are deferred.

* Removed legacy `pgbouncer` and `pgbouncer_mode` flags from PostgreSQL driver features across `asyncpg`, `psycopg`, and `psqlpy` in favor of canonical `pooler_mode="transaction"`.

* Removed the `pgbouncer` key from `AsyncpgConnectionConfig`; set `driver_features={"pooler_mode": "transaction"}` instead.

* Removed the empty `SybaseADKConfig`, `SqlanywhereADKConfig`, `Db2LitestarConfig`, and `Db2EventsConfig` TypedDicts; use the base `ADKConfig`, `LitestarConfig`, and `EventsConfig`.

* Renamed `use_pool` to `enable_pooling` (default `True`) across `mssql_python` and `pymssql` driver features.

* Renamed `arrow_odbc` `enable_driver_pooling` to `enable_pooling` and BigQuery `use_query_and_wait` to `enable_query_and_wait`.

* Removed the ADBC `strict_type_coercion` and `arrow_extension_types` driver feature aliases; use `enable_strict_type_coercion` and `enable_arrow_extension_types`.

* Declared driver feature keys that adapters already read: `events_backend` on `ArrowOdbcDriverFeatures` and `default_query_job_config` on `BigQueryDriverFeatures`.

* Replaced `null_pool` in `psycopg` connection configuration and driver features with canonical `enable_pooling=False`.

* Defaulted `enable_correlation_middleware` to `True` across all web framework extensions (`Litestar`, `FastAPI`, `Starlette`, `Sanic`, `Flask`).

* Standardized adapter driver imports: importing `sqlspec.adapters.<name>` eagerly imports that adapter's driver, raising the native `ModuleNotFoundError` when the driver is not installed, while non-driver optional dependencies load on first use.

* Documented Oracle AQ dequeue commit behavior as at-most-once delivery.

* Added SAP SQL Anywhere integration driver test suite with hermetic in-container client runtime extraction.

* Replaced correlated per-column scalar subqueries in data dictionary `columns.sql` and `indexes.sql` catalog queries across `postgres`, `cockroach`, `mysql`, `oracle`, `db2`, and `duckdb` with pre-aggregated CTEs and joins, and reduced `ColumnMetadata` to its 18 core catalog fields.
  ([#866](https://github.com/litestar-org/sqlspec/pull/866))

* Redesigned the documentation site architecture around Zensical and `mkdocstrings-python` with Diataxis-aligned navigation (`Getting Started`, `Learn`, `Adapters`, `Extensions`, `Examples`, `Reference`), interactive WebAssembly SQL playground, runnable `docs/examples/` snippets, conceptual Mermaid diagrams, and tabbed package manager and `SQLFileLoader` examples.
  ([#864](https://github.com/litestar-org/sqlspec/pull/864),
  [#867](https://github.com/litestar-org/sqlspec/pull/867),
  [#869](https://github.com/litestar-org/sqlspec/pull/869))

* Migrated integration test infrastructure to clientless `pytest-databases` fixtures.
  ([#859](https://github.com/litestar-org/sqlspec/pull/859))

* Upgraded CI GitHub Actions `astral-sh/setup-uv` from `10.3.1` to `10.3.3` and pinned `actions/checkout` (`6.0.2`), `actions/setup-python` (`7.1.0`), `actions/cache` (`6.0.0`), and `actions/upload-pages-artifact` / `actions/deploy-pages` in `.github/workflows/ci.yml` and `.github/workflows/docs.yml`.
  ([#872](https://github.com/litestar-org/sqlspec/pull/872))

**Fixed:**


* ADBC now closes its own connections if a hook, profile setup, driver setup, or session setup fails. It keeps the first error and leaves supplied connections open.

* Explicit ADBC transactions now honor native `autocommit=True` on supported drivers. If rollback cleanup fails, autocommit stays off so mode restoration cannot commit pending writes.

* Preserved supported Arrow conversion and mutation paths for Asyncmy and Spanner while reporting their native capabilities accurately; corrected ADBC lowercase readers, DuckDB stream ownership and table filtering, and SQL Server Arrow cursor lifetimes.

* Corrected Oracle session-renewal bindings, pipeline error conversion, ADK batch-error handling, standalone connection setup, and deferred Arrow failures. Text-only Oracle memory stores remain available on servers without native vector support.

* Preserved PostgreSQL cache-hit query semantics, affected-row counts, mapped exceptions, JSON scalar values, and ADK embeddings. Psycopg connection hooks leave pooled connections idle, COPY finalization errors are translated, and Asyncpg continue-on-error stacks recover through savepoints inside caller transactions.

* Preserved SQL Server 2016 constraint and index metadata queries with compatible catalog aggregation.

* Corrected SQL Anywhere implicit-transaction cleanup, Db2 ADK index-name matching and event deduplication, MySQL batch percent escaping, optional Connector/Python async-pool imports, privilege filters, and mutable DDL capture settings.

* Removed runtime `duckdb` imports from `sqlspec.adapters.adbc` (`AdbcDataDictionary` and `sqlspec/adapters/adbc/core.py`) and enforced strict adapter import isolation across all 20 database adapters in `tests/unit/test_import_time.py`.
  ([#865](https://github.com/litestar-org/sqlspec/pull/865))

* Eliminated extra row copies and `UserWarning` in `DuckDBDriver.select_to_arrow` on DuckDB 2.0+ by routing parameterless `SELECT` queries through `connection.sql(query).to_arrow_table()` and `to_arrow_reader(batch_size=...)` when no open DB-API transaction is active on the connection.

* Fixed `compile_table_ddl_results` and `CreateIndex` cross-dialect DDL synthesis to emit `COMMENT ON` only on dialects that support it (`postgres`, `oracle`, `db2`, `duckdb`, `snowflake`), inline `COMMENT` clauses on `mysql` and `mariadb`, render `STORING (...)` on `spanner` and `spangres`, fold unquoted source identifiers to target case before quoting target-only reserved keywords, and preserve SQLite `NUMERIC` type affinity.

* Fixed `MigrationSquasher.fold_canonical_ddl` to fall back cleanly to raw statement concatenation when a migration contains interleaved DML or procedural blocks (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, `DO`, `CALL`), preserve table-level constraints across `ALTER TABLE ... RENAME COLUMN` and `DROP COLUMN`, and update `sqlspec_migrations` tracker history atomically inside a single transaction when applying squashed migrations.

* Fixed `write_fixture_shards` to unlink stale shard and legacy single-file artifacts (`<table>.json`, `<table>.json.gz`, and higher-numbered shards) before writing new shards so subsequent `load_fixture` calls do not read orphaned records.

### v0.69.0 - Oracle PKCS#12 wallet conversion, TNS alias resolution, proximity RRF, and server-side DBMS_CLOUD ingestion

**Added:**

* Added PKCS#12 (`ewallet.p12`) wallet conversion and direct directory wallet support
  in `wallet_location` across `OracleSyncConfig` and `OracleAsyncConfig`,
  extracting certificates and keys to PEM format with deterministic SHA-256 directory
  hashing, process-isolated temporary extraction directories, and `0o700`/`0o600`
  permission hardening guarding against symlink attacks.
  ([#854](https://github.com/litestar-org/sqlspec/issues/854),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Added thread-safe wallet directory reference counting (`retain_extracted_wallet_dir`
  and `release_extracted_wallet_dir`) shared across parent configurations and cloned
  sub-pools created via `DatabaseConfig.derive_pool(...)`.
  ([#854](https://github.com/litestar-org/sqlspec/issues/854),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Added process-isolated Oracle Net configuration parsing (`parse_oracle_net_config_dir`
  and `resolve_tns_alias_from_dir`) to resolve connection descriptors from `tnsnames.ora`
  and security parameters (`SSL_SERVER_DN_MATCH`) from `sqlnet.ora` without mutating the
  global `os.environ["TNS_ADMIN"]` environment variable.
  ([#854](https://github.com/litestar-org/sqlspec/issues/854),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Added Oracle Text proximity query operator support (`NEAR((...))`) in
  `sanitize_oracle_text_query` and exposed `fts_operator` (`"AND"`, `"OR"`,
  `"ACCUM"`, `"NEAR"`) on `OracleAsyncADKMemoryStore.search_entries` and
  `OracleSyncADKMemoryStore.search_entries`.
  ([#855](https://github.com/litestar-org/sqlspec/issues/855),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Added exact top-K fallback toggle (`approximate: bool = True`) to
  `build_oracle_hnsw_subquery`, `build_oracle_hybrid_rrf_sql`, and
  `build_oracle_hybrid_rrf_query`, emitting exact `FETCH FIRST :limit ROWS ONLY`
  when disabled and approximate `FETCH APPROX FIRST :limit ROWS ONLY WITH TARGET ACCURACY :target_accuracy`
  when enabled, wired into ADK memory store search options.
  ([#855](https://github.com/litestar-org/sqlspec/issues/855),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Implemented server-side `DBMS_CLOUD.COPY_DATA` ingestion in
  `OracleSyncDriver.load_from_storage` and `OracleAsyncDriver.load_from_storage`,
  supporting S3 (`s3://`), Google Cloud Storage (`gs://`, `gcs://`),
  Azure Blob Storage (`wasbs://`, `wasb://`, `abfss://`, `abfs://`), and Cloud
  URI endpoints with preserved double-quoted table identifiers and transparent fallback
  to streaming Apache Arrow IPC buffer insertion.
  ([#856](https://github.com/litestar-org/sqlspec/issues/856),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))

**Changed:**

* Upgraded CI GitHub Actions across `astral-sh/setup-uv` (`10.3.0` -> `10.3.1`),
  `actions/setup-python` (`7.0.0` -> `7.1.0`), and `pypa/gh-action-pypi-publish`
  (`1.14.2` -> `1.14.3`).
  ([#857](https://github.com/litestar-org/sqlspec/pull/857))
* Upgraded pre-commit `ruff-pre-commit` from `v0.17.0` to `v0.17.1` and
  refreshed project lockfile dependencies in `uv.lock` (including `fastapi`
  `0.162.0`, `google-adk` `2.13.0`, `starlette` `1.10.0`, `pandas`
  `3.1.0`, `opentelemetry-api` / `opentelemetry-sdk` `1.44.0`, and
  `botocore` `1.43.117`).

**Fixed:**

* Conformed `OracleAsyncADKMemoryStore.search_entries` and
  `OracleSyncADKMemoryStore.search_entries` signatures to the abstract base contract
  (`BaseAsyncADKMemoryStore` and `BaseSyncADKMemoryStore`), configuring
  `fts_operator` and `approximate` at the store instance and extension configuration
  level.
  ([#858](https://github.com/litestar-org/sqlspec/pull/858))
* Hardened `DBMS_CLOUD.COPY_DATA` execution against SQL injection by validating cloud
  URI scheme prefixes (`s3://`, `gs://`, `gcs://`, `wasbs://`, `wasb://`,
  `abfss://`, `abfs://`, `https://`), escaping single quotes in credential names,
  and preserving case-sensitive double-quoted table identifiers.
  ([#856](https://github.com/litestar-org/sqlspec/issues/856),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))
* Hardened PKCS#12 wallet extraction against symlink attacks and path traversal by enforcing
  canonical path resolution, strict file and directory access permissions
  (`0o700`/`0o600`), and atomic file replacement.
  ([#854](https://github.com/litestar-org/sqlspec/issues/854),
  [#858](https://github.com/litestar-org/sqlspec/pull/858))

### v0.68.0 - Oracle enterprise and 26ai capabilities, PostgreSQL pooler modes, Google ADK v2 parity, wire-level SQLCommenter, and DuckDB profiling

**Added:**

* Added Oracle enterprise connection topology and in-memory wallet support,
  including `OracleEndpoint`, `OracleTopologyConfig`, `build_tns_description(...)`
  (with `(ADDRESS_LIST=...)` and `(CONNECT_DATA=...)` support), and
  `extract_oracle_wallet_zip(...)` supporting in-memory and base64-encoded zip
  wallets with zip-slip path validation and automatic temporary directory cleanup
  on pool shutdown.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added `OracleSessionContextConfig` with batched anonymous PL/SQL session
  checkout and release callbacks (`DBMS_SESSION.SET_IDENTIFIER`,
  `DBMS_SESSION.SET_CONTEXT`, `DBMS_APPLICATION_INFO.SET_MODULE`,
  `NLS_*` session parameters, `EDITION`, `CURRENT_SCHEMA`, and
  `DBMS_SESSION.MODIFY_PACKAGE_STATE(DBMS_SESSION.REINITIALIZE)`) wired into
  `session_callback`.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added `Select.vector_top_k(...)`, `build_oracle_vector_top_k(...)`, and
  `build_oracle_hybrid_rrf_sql(...)` supporting Oracle `FETCH APPROX FIRST ...
  ROWS ONLY` HNSW index syntax (`TARGET ACCURACY`) and single-round-trip
  Reciprocal Rank Fusion (`1 / (:k + rank)`) across `VECTOR_DISTANCE` and
  `CONTAINS` CTEs.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added hybrid vector and full-text search (`mode="hybrid"` and `rrf_k=60`) to
  `OracleSyncADKMemoryStore` and `OracleAsyncADKMemoryStore` with automatic
  fallback when query embeddings or full-text search are omitted.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added Oracle 26ai catalog probes (`get_vector_memory_pool`, `has_cloud_ai`,
  `get_apex_release`, `get_json_duality_views`), JSON Relational Duality View
  ETag helpers (`extract_duality_view_etag`, `inject_duality_view_etag`,
  `build_duality_etag_update_sql`), and `DBMS_XPLAN.DISPLAY_CURSOR` execution
  plan diagnostics via `explain_statement`.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added `DatabaseConfig.derive_pool(**overrides)` on `SyncDatabaseConfig` and
  `AsyncDatabaseConfig` to clone pooled adapter configurations with shallow-merged
  `connection_config` and `driver_features` overrides for isolated sub-pools.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Added first-class `pooler_mode` (`"session"`, `"transaction"`,
  `"statement"`) and `direct_dsn` / `derive_direct_config()` across
  `AsyncpgConfig`, `PsqlpyConfig`, `PsycopgSyncConfig`, and
  `PsycopgAsyncConfig`, automatically disabling protocol-level prepared
  statements in transaction and statement pooling modes.
  ([#850](https://github.com/litestar-org/sqlspec/pull/850))
* Added `enable_alloydb_columnar` in `driver_features` across PostgreSQL
  adapters to inject `google_columnar_engine.enabled = 'on'` session-wide or
  transaction-locally (`SET LOCAL`) inside `begin()`.
  ([#850](https://github.com/litestar-org/sqlspec/pull/850))
* Routed PostgreSQL `ListenerHub` (`LISTEN`/`NOTIFY`) and `MigrationCommands`
  over `derive_direct_config()` to bypass transaction and statement poolers when
  `direct_dsn` is provided.
  ([#850](https://github.com/litestar-org/sqlspec/pull/850))
* Updated Google ADK extension for `google-adk>=2.10.0` parity:
  `SQLSpecSessionService` adds `session_id.strip()` normalization,
  `AlreadyExistsError` on duplicate session creation, re-delivered event
  deduplication, marker-less `_session_matches_storage_revision` concurrency
  checks, reference-counted per-session `asyncio.Lock`, and async context
  manager lifecycle (`close()`, `__aenter__`, `__aexit__`).
  ([#852](https://github.com/litestar-org/sqlspec/pull/852))
* `SQLSpecMemoryService` adds `custom_metadata` support on
  `add_session_to_memory` round-tripping through `metadata_json`.
  ([#852](https://github.com/litestar-org/sqlspec/pull/852))
* `SQLSpecArtifactService` adds `user:`-prefixed auto-scoping, flat-storage
  validation via `artifact_util`, recursive `artifact://` reference
  resolution, and `_REWIND_TOMBSTONE` suppression on `load_artifact`.
  ([#852](https://github.com/litestar-org/sqlspec/pull/852))
* Added `decode_postgres_vector(...)` supporting text (`"[0.1,0.2]"`), UTF-8
  bytes, `pgvector` binary payloads (`>hh{dim}f`), and sequence embeddings
  across `PsqlpyADKMemoryStore`, `PsycopgSyncADKMemoryStore`, and
  `PsycopgAsyncADKMemoryStore`, with `pg_textsearch` probing on `psqlpy`.
  ([#852](https://github.com/litestar-org/sqlspec/pull/852))
* Extended `AdbcADKMemoryStore` with PostgreSQL `VECTOR(N)` DDL, `hnsw`,
  `ivfflat`, and `scann` index creation, `?::text::vector` parameter
  binding, cosine (`<=>`) distance ranking, and hybrid RRF search.
  ([#852](https://github.com/litestar-org/sqlspec/pull/852))
* Added wire-level `sqlcommenter` injection (`append_wire_sqlcomment`) in
  `SyncDriverAdapterBase._prepare_driver_statement` and
  `AsyncDriverAdapterBase._prepare_driver_statement`, decoupling comment
  appending from statement AST transformers so `_stmt_cache_enabled=True` is
  preserved while bridging `CorrelationContext.get()` and
  `SQLCommenterContext.get()`.
  ([#851](https://github.com/litestar-org/sqlspec/pull/851))
* Added zero-RTT Oracle session trace piggybacking (`enable_session_tracing` in
  `driver_features`) staging `connection.module`, `connection.action`,
  `connection.client_identifier`, and `connection.econtext_id` (`ECID`)
  onto TTC `OALL8` packet round-trips with dirty-state tracking.
  ([#851](https://github.com/litestar-org/sqlspec/pull/851))
* Added opt-in DuckDB statement profiling (`enable_statement_profiling`) and
  per-statement `StatementEvent` emission (`profile`, `script_ordinal`,
  `script_statement_count`) during `dispatch_execute_script` across
  `DuckDBConfig`/`DuckDBDriver` and DuckDB-backed
  `AdbcConfig`/`AdbcDriver`.
  ([#851](https://github.com/litestar-org/sqlspec/pull/851))

**Changed:**

* Oracle `select_to_arrow(..., return_format="batches")` now streams native Arrow
  `RecordBatch` chunks directly via `pa.RecordBatch.from_pyarrow(odf)` without
  converting full tables into memory.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* `OracleAsyncDriver._pipeline_native_supported()` now inspects cached
  `connection.version` in zero RTTs instead of issuing runtime version probes.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Pre-computed `_dml_count_query(clean_sql)` before appending dynamic wire
  comments in `PsqlpyDriver` so LRU cache hits remain stable across varying
  trace contexts.
  ([#851](https://github.com/litestar-org/sqlspec/pull/851))
* Upgraded CI `astral-sh/setup-uv` action from `10.2.0` to `10.3.0`.
  ([#840](https://github.com/litestar-org/sqlspec/pull/840))
* Upgraded pre-commit `ruff-pre-commit` from `v0.16.10` to `v0.17.0` and
  refreshed project lockfile dependencies.

**Fixed:**

* Fixed `build_duckdb_explain(...)` to emit parenthesized
  `EXPLAIN (ANALYZE, FORMAT JSON) <sql>` options syntax.
  ([#851](https://github.com/litestar-org/sqlspec/pull/851))
* Removed unsupported `fetch_lobs` argument from `python-oracledb` batch
  dataframe requests.
  ([#849](https://github.com/litestar-org/sqlspec/pull/849))
* Fixed `_make_alloydb_connection_class` in `psycopg` to honor
  `prepare_threshold=None` in transaction and statement pooling modes.
  ([#850](https://github.com/litestar-org/sqlspec/pull/850))

### v0.67.0 - Enterprise ADBC drivers, Spanner graph and hybrid search, hot-path execution, and Python 3.11+

**Added:**

* `sqlspec.adapters.adbc` adds pure-Go GizmoData ADBC driver support for
  Oracle (`adbc-driver-oracle`), IBM Db2 (`adbc-driver-db2`), native
  GizmoSQL (`adbc-driver-gizmosql` with automatic preference over
  `adbc-driver-flightsql`, `gizmosql://` URIs, and
  `gizmosql_auth_type="external"` browser OAuth/SSO), and DuckDB Quack
  (`adbc-driver-quack` with `quack://` / `quack+tls://` URIs and
  `adbc.quack.token` bearer authentication), including dialect resolution,
  parameter binding (`:1` positional colon for Oracle, `?` qmark for Db2),
  savepoints, SQLSTATE/vendor exception mapping, and default
  `enable_lowercase_column_names=True` normalization for Oracle and Db2.
  ([#839](https://github.com/litestar-org/sqlspec/pull/839))
* `AdbcStore` (Litestar sessions), `AdbcEventQueueStore` (event channels),
  `AdbcADKStore`, and `AdbcADKMemoryStore` (Google ADK sessions and memory)
  add Oracle (`oracle`) and IBM Db2 (`db2`) backend support with idempotent
  DDL guards (PL/SQL `SQLCODE` blocks for Oracle and `SYSCAT` catalog probes
  for Db2) and dialect-specific timestamps, types, and search predicates.
  ([#839](https://github.com/litestar-org/sqlspec/pull/839))
* Spanner and Spangres SQLGlot dialects support `CREATE [OR REPLACE] PROPERTY
  GRAPH [IF NOT EXISTS]` and `DROP PROPERTY GRAPH [IF EXISTS]` DDL (with
  `NODE TABLES`, `EDGE TABLES`, `SOURCE KEY`, `DESTINATION KEY`,
  `LABEL`, and `PROPERTIES` clauses), `GRAPH_TABLE` queries with `MATCH`
  path patterns and `COLUMNS` projections via `graph_table()`, `CREATE
  VECTOR INDEX [IF NOT EXISTS] ... STORING (...)`, `DROP VECTOR INDEX [IF
  EXISTS]`, `DROP SEARCH INDEX [IF EXISTS]`, `HIDDEN` generated column
  constraints (`TOKENLIST AS (TOKENIZE_FULLTEXT(...)) HIDDEN`), and
  `approx_cosine_distance(..., options=...)`, `snippet()`, and
  `score_ngrams()` expression helpers.
  ([#834](https://github.com/litestar-org/sqlspec/pull/834))
* `SpannerSyncADKMemoryStore` and `SpannerAsyncADKMemoryStore` add vector
  embedding columns (`ARRAY<FLOAT32>`) with `CREATE VECTOR INDEX` DDL,
  optional `CREATE PROPERTY GRAPH` DDL overlays, batched `UNNEST`
  deduplication on `insert_memory_entries()`, and 4-mode `search_entries()`
  supporting Hybrid Reciprocal Rank Fusion (RRF) combining
  `APPROX_COSINE_DISTANCE` and `SEARCH`/`SCORE`, vector similarity search,
  full-text `SCORE` ranking, and case-insensitive substring fallback.
  ([#834](https://github.com/litestar-org/sqlspec/pull/834))
* Added `SpannerSyncADKArtifactStore` and `SpannerAsyncADKArtifactStore`
  implementations of `BaseSyncADKArtifactStore` and
  `BaseAsyncADKArtifactStore` with composite primary keys
  `(app_name, user_id, session_id, filename, version)`, user-scoped
  `session_id` normalization, and optional `ROW DELETION POLICY` TTL
  cleanup.
  ([#834](https://github.com/litestar-org/sqlspec/pull/834))
* `SpannerSyncEventQueueStore` and `SpannerAsyncEventQueueStore` add
  snapshot-read candidate polling (`provide_session(transaction=False)`),
  automatic `Aborted` retry wrapping via `run_in_transaction()`, native
  `ROW DELETION POLICY` / `TTL INTERVAL` retention (`cleanup_on_ack=False`),
  optional `shard_id` hash-shard prefixing (`shard_count > 1` on
  `EventsConfig`), covering queue indexes (`STORING` on GoogleSQL,
  `INCLUDE` on `spangres`), full `spangres` DDL generation, and
  `database.update_ddl()` execution for `create_table()` and
  `drop_table()`.
  ([#834](https://github.com/litestar-org/sqlspec/pull/834))
* Added Python 3.15 support across package metadata, CI test matrices, and
  `cibuildwheel` MyPyC wheel builds.
  ([#835](https://github.com/litestar-org/sqlspec/pull/835))

**Changed:**

* Upgraded the minimum supported Python version to 3.11+ (`requires-python = ">=3.11, <4.0"`), removed the `tomli` fallback in favor of stdlib
  `tomllib`, and modernized `enum.StrEnum`, `datetime.UTC`, builtin
  `TimeoutError`, and stdlib `typing` usage across the codebase.
  ([#835](https://github.com/litestar-org/sqlspec/pull/835))
* Standardized driver session lifecycles, statement compilation caching, SQLGlot
  builder immutability, migration version tracking, `driver_features`
  type-system coverage, PEP 562 lazy package exports, and MyPyC compilation
  across all 20 database adapters (`core`, `type_converter`, `pool`, and
  `_typing` modules).
  ([#837](https://github.com/litestar-org/sqlspec/pull/837))
* Unified DuckDB row materialization across `execute()`, `select()`, and
  `fetch*` methods to consistently return DuckDB-native `fetchall()` Python
  types on both first and cached executions, while `select_to_arrow()`
  continues to expose raw Arrow tables.
  ([#838](https://github.com/litestar-org/sqlspec/pull/838))
* Reduced per-statement and per-session execution overhead with per-config shared
  statement caches (`StatementCacheHolder`), zero-copy cached SQLGlot AST
  sharing with copy-on-mutation via `ensure_owned_expression()`, fast-path
  execution for parameterless and scalar-positional calls, fast-path execution
  when statement observers are active, lazy `SQLResult.statement`
  materialization on cached `SELECT` hits, single-pass `execute_many()`
  parameter preparation, and idle-queue/clean-transaction fast paths in
  `AiosqliteConnectionPool`.
  ([#838](https://github.com/litestar-org/sqlspec/pull/838))

**Fixed:**

* Hardened parameter conversion, Arrow batch streaming (`adbc_ingest` stream
  forwarding and `mssql_python` batch streaming), transaction and savepoint
  rollback recovery, `SlotPooledStatement` cloning on `SQLResult.statement`,
  `sqlglot >= 30.22.0` single-table `MappingSchema` column qualification,
  dialect transform isolation (`Spanner`, `Spangres`, `DB2`, `PGVector`,
  and `ParadeDB`), self-referential table dependency ordering and composite
  foreign key introspection, Windows `file:///D:/...` storage URI
  normalization, and exception mapping across core, storage, migrations,
  extensions, and database adapters.
  ([#837](https://github.com/litestar-org/sqlspec/pull/837))
* Prevented unparsed or `COMMAND`/`UNKNOWN` fallback compilations from
  populating the driver statement cache, and cached parsed target-table metadata
  on DuckDB Arrow bulk `execute_many()` inserts.
  ([#838](https://github.com/litestar-org/sqlspec/pull/838))

### v0.66.0 - Native AsyncIO Spanner adapter, extension stores, and sync/async parity

**Added:**

* Spanner adds a native asyncio adapter built on the async Spanner client:
  `SpannerAsyncConfig` and `SpannerAsyncDriver` support pooled sessions,
  read and write sessions, `run_in_transaction()` with `Aborted` retries,
  streaming selects, Arrow import and export, and `SpannerAsyncDataDictionary`.
  The sync adapter keeps its existing behavior.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner ships async extension stores: `SpannerAsyncADKStore` and
  `SpannerAsyncADKMemoryStore` for ADK, `SpannerAsyncStore` for Litestar
  sessions, and `SpannerAsyncEventQueueStore` for event channels.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner binds `datetime.timedelta` values and lists as `INTERVAL`,
  keeping day and microsecond precision and allowing null list elements.
  Declare `FLOAT32`, `ARRAY<FLOAT32>`, or `VECTOR` parameters with
  `TypedParameter(value, semantic_name="FLOAT32")`.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner sync and async session pools default `ping_interval=1800` on
  `PingingPool` and `TransactionPingingPool` to maintain idle session
  liveness, and pool classes automatically map between sync and async
  equivalents.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner runs SQL and Python migrations on both adapters. DDL statements go
  through the database `update_ddl` schema API, scripts apply consecutive DDL
  as one schema change, and a begun write transaction is committed before a
  schema change.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))

**Changed:**

* Spanner sync classes now use the `SpannerSync*` prefix used by other
  adapters, and the old names are removed: `SpannerExceptionHandler` is now
  `SpannerSyncExceptionHandler`, `SpannerDataDictionary` is now
  `SpannerSyncDataDictionary`, `SpannerConnectionContext` is now
  `SpannerSyncConnectionContext`, `SpannerSessionContext` is now
  `SpannerSyncSessionContext`, and `SpannerConnection` is now
  `SpannerSyncConnection`.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))

**Fixed:**

* Spanner write sessions, sync and async, commit on a clean exit and roll
  back on an exception. After an explicit `commit()` or `rollback()` the
  next statement runs in a new transaction instead of failing on the finished
  one. A rollback also discards mutations buffered before the transaction
  began, such as rows from `load_from_arrow()`.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner column DDL renders unsized text and binary columns as
  `STRING(MAX)` and `BYTES(MAX)`, and column defaults in the parentheses
  Spanner requires.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner DML with `THEN RETURN` (including `WITH ACTION`) returns its
  rows on both adapters instead of discarding them and reporting only a row
  count.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Spanner JSON row conversion unwraps `JsonObject` cells directly when using
  the default deserializer (`msgspec.json.decode`), eliminating redundant
  string serialization round-trips.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Script splitting keeps semicolons inside backtick-quoted identifiers, which
  split MySQL, BigQuery, and Spanner scripts in the wrong place.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* Compiled wheels build again with mypy 2.4, which failed on loops over
  `reversed()`.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))
* `sqlspec` imports on SQLGlot 30.13 through 30.17 again. The `??` JSONB
  operator rendering is registered only on SQLGlot releases that define it.
  ([#831](https://github.com/litestar-org/sqlspec/pull/831))

### v0.65.0 - IBM Db2 adapter, dialect isolation, and native adapter hardening

**Added:**

* BigQuery supports native query resource controls,
  explicit STRUCT parameters, typed empty arrays, and configurable Storage Write
  stream modes while retaining the atomic PENDING default.
  ([#812](https://github.com/litestar-org/sqlspec/pull/812))
* The mssql-python adapter can load Arrow streams with native BulkCopy options. Columns
  map by name by default, and overwrite still uses DELETE.
  ([#819](https://github.com/litestar-org/sqlspec/pull/819))
* Pymssql connection types include native encryption settings.
  ([#819](https://github.com/litestar-org/sqlspec/pull/819))
* SQLite and aiosqlite can register custom window functions on Python 3.11
  and later when the SQLite runtime supports them. Choose a transaction lock
  mode or set the batch size for Arrow imports. Defaults stay the same.
  ([#820](https://github.com/litestar-org/sqlspec/pull/820))
* Spanner forwards native query, request, and directed-read options through
  existing execution and session APIs. `last_statement=True` marks the final
  DML statement; it does not commit the transaction. Opt-in Batch Write accepts
  read sessions for Arrow imports without overwrite. Overwrite uses a
  transaction for both the delete and replacement mutations.
  ([#814](https://github.com/litestar-org/sqlspec/pull/814))
* Cloud Spanner and Spangres SQLGlot dialects isolate custom `SpannerParser`,
  `SpangresParser`, `SpannerGenerator`, and `SpangresGenerator` subclasses
  and expand AST and transpilation support for `INTERLEAVE IN PARENT` with
  `ON DELETE`, `TTL`, `ROW DELETION POLICY`, `SEARCH` / `SCORE` /
  `SNIPPETS` / `TOKENLIST`, `VECTOR_INDEX` with `OPTIONS`,
  `GRAPH_TABLE`, `FLOAT32`, `SAFE_CAST` / `TRY_CAST`,
  `SPANNER.ML_PREDICT_ROW`, Spanner sequences, and `spangres` DDL/DML
  transpilation and catalog query packs.
  ([#813](https://github.com/litestar-org/sqlspec/pull/813))
* Arrow ODBC runs `execute_many()` one row at a time. It reports an unknown
  row count since the native driver does not return the number of changed rows.
  ([#818](https://github.com/litestar-org/sqlspec/pull/818))
* ADBC FlightSQL adds options for TLS/mTLS, RPC timeouts, message size, cookies
  and headers. Values set in native `db_kwargs` take precedence.
  ([#818](https://github.com/litestar-org/sqlspec/pull/818))
* PostgreSQL adapters expose native asyncpg custom codecs and per-query timeouts,
  psycopg null pools and JSON codecs, supported CockroachDB startup settings,
  and psqlpy dense-vector conversion. PgBouncer compatibility mode avoids
  explicit prepared stack statements without weakening transaction cleanup.
  Null pools preserve concurrency limits, and timeout forwarding retains
  explicit zero values.
  ([#822](https://github.com/litestar-org/sqlspec/pull/822))
* Added an IBM Db2 adapter for Db2 LUW 11.5 and later with sync
  (`Db2SyncConfig`) and async (`Db2AsyncConfig`) configurations built on
  `ibm_db`. It includes connection pooling, catalog reflection, migrations,
  and Litestar session, events queue, and Google ADK stores. See
  [db2](/reference/adapters/db2/).
  ([#811](https://github.com/litestar-org/sqlspec/pull/811))
* Added a `db2` SQL dialect. It renders Db2 paging, special registers,
  labeled durations, isolation and lock clauses, and Db2 data types, and
  translates builder row locks to Db2 lock clauses.
  ([#811](https://github.com/litestar-org/sqlspec/pull/811))
* The arrow-odbc adapter supports IBM Db2 through the IBM CLI/ODBC driver,
  including Db2 connection keywords, transactions, lowercase result columns,
  and its Litestar session, events queue, and Google ADK stores.
  ([#811](https://github.com/litestar-org/sqlspec/pull/811))

**Changed:**

* Extracted shared MySQL driver primitives into `sqlspec/adapters/mysql_common.py`
  across `aiomysql`, `asyncmy`, `pymysql`, and `mysqlconnector`, and
  reorganized dialect data-dictionary definitions into dialect-scoped
  `sqlspec/data_dictionary/dialects/<dialect>/` packages with shared MySQL
  data-dictionary base classes.
  ([#821](https://github.com/litestar-org/sqlspec/pull/821))
* Simplified OracleDB and Db2 typing and helper boundaries: encapsulated
  `OraclePipelineDriver` protocol typing, exported `Db2ConnectionParams` and
  `Db2DriverFeatures`, removed redundant `if not TYPE_CHECKING:` typing
  blocks in `oracledb` and `db2`, internalized adapter core helpers, and
  made Oracle JSON, UUID, and vector type-handler registration idempotent.
  ([#817](https://github.com/litestar-org/sqlspec/pull/817),
  [#823](https://github.com/litestar-org/sqlspec/pull/823))

**Fixed:**

* MySQL Connector can create async pools again. Db2 exposes the installed
  driver's connection and cursor types to apps.
  ([#814](https://github.com/litestar-org/sqlspec/pull/814))
* DuckDB returns UUID objects for UUID columns on the first query, on cache
  hits, and in row streams. Disabling UUID input conversion does not change
  result types. Text columns still return strings.
  ([#814](https://github.com/litestar-org/sqlspec/pull/814))
* Schema checks can read table DDL inside SQL blocks with dialect-specific
  quotes. They also handle Oracle blocks whose trailing text is not supported
  by the parser.
  ([#814](https://github.com/litestar-org/sqlspec/pull/814))
* Spanner binds Decimal values as NUMERIC and boolean arrays as BOOL.
  Typed null dictionaries use JSON, and JSON null results stay `None`.
  ([#814](https://github.com/litestar-org/sqlspec/pull/814))
* ADBC ADK stores reuse cached PostgreSQL placeholder conversion and preserve
  question marks in quoted identifiers, literals, and comments.
  ([#818](https://github.com/litestar-org/sqlspec/pull/818))
* Arrow ODBC pagination reuses compiled placeholder positions instead of
  parsing SQL again. ADBC keeps bound values in its ADK store queries.
  DuckDB Arrow loads keep sparse dictionary fields and quote table names.
  ([#818](https://github.com/litestar-org/sqlspec/pull/818))
* T-SQL event store `CREATE INDEX` `OBJECT_ID` guards across `arrow_odbc`,
  `pymssql`, and `mssql_python` use the configured table and generated index
  names directly so `arrow_odbc` index checks no longer capture column list
  text inside the table name.
  ([#816](https://github.com/litestar-org/sqlspec/issues/816),
  [#819](https://github.com/litestar-org/sqlspec/pull/819),
  [#828](https://github.com/litestar-org/sqlspec/pull/828),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Arrow read failures in the mssql-python adapter use SQLSpec error types.
  ([#819](https://github.com/litestar-org/sqlspec/pull/819))
* SQLite pools replace lost in-memory connections. Arrow imports roll back
  writes on failure or cancellation when the adapter owns the transaction.
  ([#820](https://github.com/litestar-org/sqlspec/pull/820))
* Builder results keep CTE trees independent, and column pruning no longer
  exposes its cached expression to mutation. SQL generation avoids redundant
  copies of temporary trees while preserving caller and cache ownership.
  ([#829](https://github.com/litestar-org/sqlspec/pull/829))
* SQL Server migration drivers retain the previous default schema if restoring
  it fails, so cleanup can be retried. The migration guide clarifies that this
  setting belongs to the database user rather than one connection.
  ([#829](https://github.com/litestar-org/sqlspec/pull/829))
* Asyncpg stack telemetry reports sequential prepared execution rather than
  native pipelining. Each statement still returns its own result.
  ([#822](https://github.com/litestar-org/sqlspec/pull/822),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Fixture files keep JSON strings such as `"true"` and `"[1]"` as strings
  during export and load round-trips across DuckDB, SQLite, ADBC, and MySQL
  (`#824`), normalize bare string `conflict_keys` values and ignore tables
  absent from subset loads (`#825`), and support sparse row keys,
  `ignore_unknown_columns`, and `exclude_update_columns` for upserts
  (`#826`). Column filtering respects case. See [testing](learn/testing.md).
  ([#827](https://github.com/litestar-org/sqlspec/pull/827),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Quoted and schema-qualified `version_table` identifiers are preserved across
  migration trackers and DDL builders (`CreateTable`, `DropTable`,
  `AlterTable`). Trackers keep unquoted catalog lookup names in
  `version_table_name` and `version_table_schema` while retaining exact
  identifier quotes in DDL and tracking queries, including names with spaces and
  mixed-case Oracle identifiers.
  ([#815](https://github.com/litestar-org/sqlspec/issues/815),
  [#828](https://github.com/litestar-org/sqlspec/pull/828),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* MySQL pools release connections when setup fails. They discard connections
  that fail to roll back. MySQL Connector keeps native async pooling on
  Connector 9.4 and later, plus direct connections on older versions.
  Asyncmy retains native `LOAD DATA LOCAL INFILE` support.
  ([#821](https://github.com/litestar-org/sqlspec/pull/821),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Oracle keeps Thick-mode options for sync pools. Async pools reject Thick
  mode before they open. Pool shutdown preserves native checks for
  borrowed connections. Custom handlers still convert LOBs, and JSON handlers
  preserve the user's callbacks.
  ([#817](https://github.com/litestar-org/sqlspec/pull/817),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Db2 pools clean up after failed or cancelled setup. Batch results keep an
  unknown row count when the driver cannot report one.
  String searches keep their start position and requested occurrence.
  ([#811](https://github.com/litestar-org/sqlspec/pull/811),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Spanner schema queries no longer require a table name. SQL output keeps JOIN
  hints and plain comments. Sequence statements keep qualified names and
  `IF NOT EXISTS` guards. Cached row converters refresh when the configured
  JSON deserializer changes.
  ([#813](https://github.com/litestar-org/sqlspec/pull/813),
  [#829](https://github.com/litestar-org/sqlspec/pull/829))
* Psycopg reads COPY files in chunks, not all at once. ADK stores use
  RETURNING to cut round trips. Psqlpy closes a connection if setup fails.
  ([#822](https://github.com/litestar-org/sqlspec/pull/822))
* Builder upserts emit `MERGE` for the `db2` dialect.
  ([#811](https://github.com/litestar-org/sqlspec/pull/811))
* The arrow-odbc adapter detects the SQL dialect from the ODBC driver name
  only, so database, host, or user names no longer select the wrong dialect.
  ([#811](https://github.com/litestar-org/sqlspec/pull/811))

### v0.64.0 - Startup performance, connection normalization, and adapter lifecycle hardening

**Added:**

* Added a [cursor pagination guide](learn/filtering-and-pagination.md) with a tested example.
  It shows how to move through pages in both directions and sign page tokens.
  Examples cover service `paginate()` and direct driver `select()`
  with `CursorFilter.build_page()`, plus Litestar and FastAPI filter setup.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* FastAPI filter dependencies support cursor pagination, including signed
  tokens, dynamic sorting, page-size bounds, and HTTP 422 cursor errors.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Litestar filter dependencies support cursor pagination with signed tokens,
  bounded page sizes, dynamic sorting, and client validation errors.
  ([#800](https://github.com/litestar-org/sqlspec/pull/800),
  [#801](https://github.com/litestar-org/sqlspec/pull/801))
* Pass a cursor or offset filter to service `paginate()` to choose the page
  type. Both sync and async calls return typed rows and can use your session.
  Use `paginate_limit_offset()` or `paginate_cursor()` to select a mode
  explicitly and retain a precise return type with dynamic filter lists.
  Litestar routes can return either page type with typed items and an OpenAPI
  union response. `Pagination[T]` aliases both page types for concise return
  annotations.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Use cursor filters with sync and async driver `select()` calls.
  `CursorFilter.build_page()` builds a page from the rows.
  Tests cover quoted BigQuery table names and the SQL Server dialect alias.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Added type-preserving pagination cursor tokens with optional HMAC signing and
  a generic `CursorPagination` response container. Malformed cursor inputs raise
  `InvalidCursorError` consistently in Python and compiled installations.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Added `CursorKey` and `CursorFilter` for bidirectional keyset pagination,
  including explicit NULL placement, composite sort keys, and page cursor creation.
  Use a field name to sort from low to high. Use pairs to set each field's
  sort order, or `CursorKey` for more control.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Defer public exports, query builders, and migration helpers in pure-Python installations
  on first access to accelerate cold import performance.
  ([#798](https://github.com/litestar-org/sqlspec/pull/798))
* Added `parse_odbc_connection_string` in `sqlspec.utils.config_tools`
  to tokenize ODBC connection strings with brace escaping per the MS-ODBCSTR specification.
  ([#789](https://github.com/litestar-org/sqlspec/pull/789))
* Added `parse_mysql_dsn` in `sqlspec.utils.config_tools`
  to parse URL and semicolon-delimited key-value MySQL DSN strings into keyword arguments.
  ([#791](https://github.com/litestar-org/sqlspec/pull/791), [#796](https://github.com/litestar-org/sqlspec/pull/796))
* Added DSN connection URL support across all MySQL adapters: `aiomysql`, `asyncmy`, `mysqlconnector`, and `pymysql`.
  ([#791](https://github.com/litestar-org/sqlspec/pull/791), [#796](https://github.com/litestar-org/sqlspec/pull/796))
* The arrow-odbc adapter accepts individual ODBC connection fields alongside a
  connection string, and the asyncmy adapter accepts `stmt_cache_size`.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786), [#790](https://github.com/litestar-org/sqlspec/pull/790))
* Bulk ingestion uses each driver's native Arrow path where one exists.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))

**Changed:**

* Examples, tests, and documentation tooling use explicit forward references;
  lint now enforces the future-annotations import ban throughout the repository.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Generated filter dependencies reject `pageSize` values above
  `pagination_max_size` (default `1000`); set `pagination_max_size` in
  `FilterConfig` to change the limit.
  ([#800](https://github.com/litestar-org/sqlspec/pull/800))
* SQLSpec-built ordering (`OrderByFilter`, `SQL.order_by`, builder
  `order_by`, `Column.asc()`/`desc()`, and window ordering) leaves NULL
  placement to the database unless requested. It no longer adds implicit
  `NULLS FIRST`/`NULLS LAST` clauses or a `CASE` sort key.
  On PostgreSQL, Oracle, Snowflake, and Redshift, affected ascending items
  move NULL rows from first to last; descending items move them from last
  to first. On DuckDB, ClickHouse, and Trino, affected ascending items move
  NULL rows to last. On MySQL, SQL Server, SQLite, BigQuery, and Spanner,
  `Column.asc()` and expression-based window ordering move NULL rows to first.
  Request placement with `OrderByFilter(nulls=...)`, `Column.asc(nulls=...)` /
  `Column.desc(nulls=...)`, or a string such as `"id DESC NULLS LAST"`.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Pure-Python installations defer unused query builders and migration commands.
  Compiled wheels retain eager exports to preserve concurrent access after
  package initialization.
  Public import paths, typing, and mypyc compilation support stay the same.
  ([#798](https://github.com/litestar-org/sqlspec/pull/798))
* Configs build migration commands and custom trackers on first use. Built-in
  checks still run when you create a config. Call
  `config.get_migration_commands()` at startup to check custom tracker setup
  and find extension migrations early; see [migration startup checks](learn/migrations.md).
  ([#798](https://github.com/litestar-org/sqlspec/pull/798))
* Query optimizer rules load only when queries require optimization, and optional
  asyncpg serializer registration is deferred until first use.
  ([#798](https://github.com/litestar-org/sqlspec/pull/798))
* Normalized connection parameter aliases across all database adapters:

  - **PostgreSQL & CockroachDB** (`asyncpg`, `cockroach_asyncpg`, `cockroach_psycopg`, `psqlpy`, `psycopg`):
    Normalized `conninfo`, `dsn`, `url`, and `connection_string`; `database`, `db`, and `dbname`;
    `user` and `username`. Redundant driver-incompatible keys are popped before passing to driver constructors.
    ([#792](https://github.com/litestar-org/sqlspec/pull/792))
  - **SQLite, DuckDB & AioSQLite**: Normalized `path`, `db`, and `file` aliases to `database`,
    and prevented aliases from leaking into driver `connect()` kwargs.
    ([#793](https://github.com/litestar-org/sqlspec/pull/793))
  - **OracleDB & PyMSSQL**: Normalized `url` and `connection_string` to `dsn`, and `username` to `user` for OracleDB;
    mapped `host` to `server`, `db` to `database`, and `username` to `user` for PyMSSQL.
    ([#794](https://github.com/litestar-org/sqlspec/pull/794))
  - **ADBC**: Normalized `url`, `dsn`, and `connection_string` aliases to `uri`.
    Normalized embedded database path aliases (`database`, `db`, `path`, `file`) and driver/dialect routing.
    ([#795](https://github.com/litestar-org/sqlspec/pull/795))
  - **Google Cloud Platform (BigQuery & Spanner)**: Normalized `project_id` to `project`, and `dataset`/`database`/`db`
    to `dataset_id` for BigQuery; normalized `project_id` to `project`, `instance` to `instance_id`,
    and `database`/`db` to `database_id` for Spanner. Reordered configuration builder definitions before config classes.
    ([#797](https://github.com/litestar-org/sqlspec/pull/797))
  - **MySQL Adapters** (`aiomysql`, `asyncmy`, `mysqlconnector`, `pymysql`):
    Normalized `username` to `user` and `db` to `database`.
    ([#791](https://github.com/litestar-org/sqlspec/pull/791), [#796](https://github.com/litestar-org/sqlspec/pull/796))
* MSSQL and Arrow ODBC discrete connection configuration fields can override connection string options
  while preserving remaining connection string attributes.
  ([#789](https://github.com/litestar-org/sqlspec/pull/789), [#790](https://github.com/litestar-org/sqlspec/pull/790))
* Use the types in each adapter's Litestar and Events package to tune its tables.
  Shared settings stay in `sqlspec.config`. The `extension_config` layout stays
  the same. ADK vector, BM25, and ScaNN keys move to the asyncpg and psycopg ADK types.
  BigQuery uses a boolean for `partitioning`; Oracle uses a mapping.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* Extension stores and event channels reject keys they cannot use. Remove the unused
  `run_migrations` key from extension settings. Run migrations with the commands
  and `migration_config`. The Events `listener_queue_capacity` key is for
  asyncpg and psycopg.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* `create_connection()` returns a connection the caller owns on the adapters that
  previously handed back a pooled one. It consumes no pool slot and must be closed
  by the caller.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* The MySQL adapters connect with `utf8mb4` unless a charset is configured, matching
  the character set their bulk-load path already declares.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* CockroachDB reports that it does not support transactional DDL. A schema migration
  runs without a wrapping transaction unless it carries its own `transactional`
  directive.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* DuckDB `extension_flags` are applied as database startup settings, so an
  unrecognized flag is reported when the database opens instead of being ignored.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* Streaming row sources take an `error` flag when they close, and mapping rows to
  dictionaries reports a missing column description rather than returning no rows.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* `sqlspec.exceptions.TransactionRetryError` and
  `sqlspec.utils.type_guards.has_value_attribute` are removed, along with
  `build_insert_statement`, `coerce_records_for_execute_many`, and
  `encode_records_for_binary_copy` from the psqlpy adapter. Serialization failures
  are reported as `SerializationConflictError`.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))

**Fixed:**

* Parameter-only statement copies preserve the shared parameter-validator cache
  and its configured size when rebinding values.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Adapters, services, and builders import shared driver, ordering, and parameter
  helpers through their owning packages instead of private implementation modules.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Cursor provider dependency caches distinguish byte secrets from their text
  representation, preserving each endpoint's configured signing key.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Framework dependency caches preserve configured list order so the first
  sort field and cursor key sequence retain their declared meaning.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Explicit NULL placement remains explicit for PostgreSQL-compatible adapters,
  including CockroachDB, whose default NULL ordering differs from PostgreSQL.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Arrow ODBC renders SQL Server `TOP` page-size controls as validated integers
  while retaining bound data parameters, including queries with CTEs. Native
  `select_to_arrow` applies the same SQL Server pagination controls.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* `SQL.order_by("id", desc=True)` now sorts descending, and
  `Select.order_by("id", desc=True)` no longer emits a doubled direction.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* `limit`, `offset`, and `paginate` on set operations render valid
  SQL Server pagination while retaining the requested result ordering.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Statement filters and `SQL.where`/`SQL.order_by` apply to the whole
  result of `UNION`, `INTERSECT`, and `EXCEPT` queries, preserving CTEs
  and result ordering. Pagination filters produce valid set-operation SQL.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))


* Preserve parameter alignment when repeated BigQuery queries inline NULL values,
  including copied statements and transitions between NULL and non-NULL values.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Psycopg percent escaping preserves existing `%%` pairs and modulo expressions
  when parameters are bound, including repeated preparation, and retains returned
  rows when legacy modulo syntax cannot be classified by the SQL parser.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Missing positional bindings no longer consume values reserved for named placeholders,
  including names that collide with generated parameter aliases and script literals.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Repeated and reordered numeric placeholders bind by their written indexes when
  converted to another placeholder style; native numeric mappings retain written
  index order on the first call and cache hits.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Sequences for named placeholders and mappings for positional placeholders bind
  consistently on the first execution and cache hits, including repeated names.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Ambiguous mixes of numeric and ordinal placeholders reject sequence payloads
  instead of silently binding values to the wrong slots.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* PostgreSQL `??` escapes become `?` operators, including after filters modify
  the statement; output transformers receive the driver's execution placeholder style.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Spanner `execute_many` converts tuple rows and mixed placeholder mappings before
  calling the driver, preserving bindings on cache hits.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Filters supplied to the `SQL` constructor are applied once before call-site
  filters, including when statements are reused.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Statements combining positional and named values now bind each value to its
  own placeholder, including filters and `where_*` helpers.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* PostgreSQL JSONB existence operators followed by literals or bound parameters
  are recognized without consuming a parameter slot.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* DuckDB `execute_many` preserves INSERT expressions, conflict clauses, and column
  order and defaults by restricting bulk loading to plain VALUES inserts.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))
* Psycopg preserves literal percent characters alongside bound parameters,
  including cached statements, batch execution, streams, and pipelines.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Parameters supplied to `execute_script` use dialect-correct escaped literals.
  A placeholder without a value now raises instead of rendering as `NULL`.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* The MySQL adapters (`aiomysql`, `asyncmy`, `mysqlconnector`, `pymysql`)
  now pass statement parameters to the driver for binding.
  Cross-adapter safety checks cover quotes, backslashes, and placeholder-like
  text supplied as bound values.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))


* Statement modifiers on empty or unparsable SQL raise `SQLParsingError`
  instead of leaking a sqlglot `ParseError`, including during concurrent resets.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Tests, including Litestar connection-provider tests, close aiosqlite pools before
  their event loops shut down, and unhandled worker-thread exceptions now fail the test suite.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* The SQLite and aiosqlite pools retry enabling WAL mode when several connections
  first open a new database at the same time; previously this could fail with
  `database is locked`.
  ([#801](https://github.com/litestar-org/sqlspec/pull/801))

* Close async example connection pools before their event loops shut down.
  ([#799](https://github.com/litestar-org/sqlspec/pull/799))

* Correct Litestar filter query parameter titles and pagination schema documentation.
  ([#800](https://github.com/litestar-org/sqlspec/pull/800))

* Driver exception handling uses native error classes through adapter facades.
  SQL Server and Arrow ODBC no longer fall back to catching every exception when
  a driver error export is missing.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* Oracle AQ visibility accepts `DEQ_IMMEDIATE` and `DEQ_ON_COMMIT` names.
  The previously advertised `AQMSG_*` names do not exist in python-oracledb.
  Omitting visibility continues to use the driver's default.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* DuckDB reports failed commits to the caller. It also closes the file-backed
  connection when a commit fails.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* PostgreSQL and CockroachDB close new connections if a setup hook fails or the
  task is cancelled. This prevents a leak before the caller can take ownership.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* A DuckDB session that exits with an exception no longer discards an in-memory
  database, and opening a standalone connection no longer resets the storage setup
  already prepared for the thread.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* CockroachDB retries a transaction only for a genuine serialization conflict, and an
  error that escapes a failed rollback keeps the cause that identifies it.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* Oracle returns the same value types whether or not a statement was already cached.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* Spanner declares a parameter type for UUID values.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))
* ODBC connection values that are already quoted are passed through unchanged, and an
  error code is read only from the driver's own diagnostic field.
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))

**Requirements:**

* The `duckdb` extra installs `pyarrow`. Minimum versions are raised for
  `oracledb` (3.4), `psqlpy` (0.12.1), and `mssql-python` (1.13).
  ([#786](https://github.com/litestar-org/sqlspec/pull/786))

### v0.63.1 - Slotted service subclass compatibility

**Fixed:**

* Keep `SQLSpecAsyncService` and `SQLSpecSyncService`
  as ordinary slotted Python classes in compiled wheels. Application subclasses preserve generic typing
  and `__slots__` without downstream slotscheck exclusions. Query execution and transaction management
  remain mypyc-compiled in a private runtime module.
  ([#785](https://github.com/litestar-org/sqlspec/pull/785))

**Changed:**

* Expand compiled-wheel smoke checks to cover multi-level, slotted subclasses of
  `SQLSpecAsyncService` and `SQLSpecSyncService`,
  including inherited queries, transaction contexts, overridden session acquisition, and queries inside
  a caller's exception handler.
  ([#785](https://github.com/litestar-org/sqlspec/pull/785))
* Update slotscheck and the Codecov action pin.
  ([#785](https://github.com/litestar-org/sqlspec/pull/785))

### v0.63.0 - Transactions, table fixtures, SQL fragments, storage, and kwargs parameter binding

**Added:**

* Native AlloyDB and PostgreSQL BM25 full-text search support via the `pg_textsearch` extension.
  Includes the `PGTextSearch` dialect registered under `sqlglot.dialects`, custom AST operator
  support for the BM25 relevance ranking operator (`<@>`), automatic extension detection, and
  `enable_pg_textsearch` configuration across all PostgreSQL adapters (AsyncPG, Psycopg, ADBC, and PsqlPy).
* Public `is_postgres_extension_active` helper in `sqlspec.core.config_runtime`
  and adapter modules, with `active_extensions` capability tracking on runtime driver features.
* Exposed `pg_textsearch_available` property across `AsyncpgConfig`, `PsycopgSyncConfig`,
  `PsycopgAsyncConfig`, `AdbcConfig`, and `PsqlpyConfig`.
  ([#782](https://github.com/litestar-org/sqlspec/pull/782))

* Public table-queue primitives extracted to `sqlspec.extensions.events.primitives`
  and exported from `sqlspec.extensions.events`: `lock_clause`,
  `row_limit_clause`,
  `select_limit_prefix`, and
  `claim_verified`.
  `SyncTableEventQueue` and
  `AsyncTableEventQueue` delegate to them for dialect-aware
  row-limiting, row-locking, and claim lease verification.
  ([#776](https://github.com/litestar-org/sqlspec/pull/776))

* Added `supports_reliable_rowcount` capability
  flag to configurations, indicating whether `rows_affected` can be trusted without re-querying
  (defaults to `True`; set to `False` for ADBC and arrow-odbc).
  ([#773](https://github.com/litestar-org/sqlspec/pull/773))

* SQL Server extension stores and documentation alignment:
  added `MssqlPythonADKMemoryStore` to complete
  ADK store parity across SQL Server adapters, added an end-to-end SQL Server recipes guide
  ([sql server](databases/mssql.md)), and registered `mssql_python` and `pymssql` across
  shared integration test suites for Google ADK, durable event queues, and Litestar session stores.
  ADK migration `0002` provisions missing mssql-python memory tables and lookup indexes
  for existing installations; downgrading that additive repair preserves memory data.
  mssql-python ADK JSON storage defaults to driver-supported `NVARCHAR(MAX)`;
  the explicit `native_json=True` override remains available.
  ([#781](https://github.com/litestar-org/sqlspec/pull/781))

* Expose `TypeCoercionCapabilities` on all adapter configuration classes
  as a `type_coercion_capabilities` ClassVar, declaring each adapter's datetime binding mode
  (`native`, `iso_text`, or `naive_utc`), timestamp precision (`microsecond`, `millisecond`, or `second`),
  JSON column decoding behavior, and UUID binding mode (`native` or `text`).
  ([#780](https://github.com/litestar-org/sqlspec/issues/780))

* Sync and async drivers provide `transaction`, a context manager that begins a
  transaction, commits when the block succeeds, and rolls back and re-raises when
  it fails; a failed commit is followed by a rollback attempt. A block entered while
  the connection already has an open transaction joins it and ends it on exit. A
  block entered inside another `transaction()` or service `begin_transaction()`
  block on the same driver uses a savepoint instead of committing. Services allow nested
  `begin_transaction()` blocks the same way: an inner block runs in a savepoint
  on the same session, so a failure such as a unique violation undoes only the
  inner work and the outer block can still commit. Adapters without savepoint
  support (DuckDB, BigQuery, Spanner, and ADBC to DuckDB/BigQuery/Snowflake) raise
  `ImproperConfigurationError` when a block is nested. Services also expose public
  `service.config`, the configuration they were built from (or `None` when built from a session),
  enabling construction of collaborating services without accessing private attributes.
  See [driver](/reference/driver/) and [service layer](learn/recipes/service-layer.md).
  ([#765](https://github.com/litestar-org/sqlspec/issues/765))

* Table data fixtures in `sqlspec.utils.fixtures` load and export table datasets with
  `load_table_fixtures_sync` / `load_table_fixtures_async` and
  `export_table_fixtures_sync` / `export_table_fixtures_async`. Each table uses
  a single `<table>.json` or `<table>.jsonl` file (with optional gzip compression). Loading
  supports table subsets, explicit dependency ordering, batched inserts, upserts on
  `conflict_keys` (`ON CONFLICT ... DO UPDATE` on PostgreSQL-family, SQLite, and DuckDB;
  `ON DUPLICATE KEY UPDATE` on MySQL), automatic type coercion against live data dictionary
  metadata, and PostgreSQL identity/serial sequence resynchronization (`resync_sequences=True`).
  Generated columns are excluded from export and omitted on load. Table and column identifiers
  are quoted for exact-case and reserved-word compatibility.
  See [testing](learn/testing.md).
  ([#766](https://github.com/litestar-org/sqlspec/issues/766))

* SQL file loader supports reusable SQL sections via `-- fragment: name` directives spliced
  with `/* include: name */`, and dynamic fill points via `/* slot: name */` comments.
  Slots accept default fallbacks via `-- slot: name = default` and can be populated at retrieval time
  via `loader.get_sql(name, **slots)` or `spec.get_sql(name, **slots)` using strings,
  sqlglot expressions, or `SQL` instances with parameter merging.
  See [SQL fragments and slots](learn/sql-files.md#fragments-and-slots).
  ([#763](https://github.com/litestar-org/sqlspec/issues/763))

* DuckDB transfers object-store data natively without materializing Python Arrow tables.
  `load_from_storage` issues `INSERT INTO ... SELECT * FROM read_parquet(...)` for remote Parquet,
  and `select_to_storage` issues `COPY (...) TO ...` for Parquet and CSV. Requests incompatible
  with native engine execution fall back transparently to Arrow streaming.
  ([#752](https://github.com/litestar-org/sqlspec/pull/752))

* CockroachDB adapters (asyncpg and psycopg) introduce opt-in native storage transfers via
  `enable_native_storage=True` in driver features. `select_to_storage` executes server-side
  `EXPORT INTO`, returning generated destination filenames in telemetry, and `load_from_storage`
  executes server-side `IMPORT INTO` for remote Parquet and CSV files with configurable
  `native_storage_csv_options` (`nullas`, `nullif`, `skip`).
  ([#753](https://github.com/litestar-org/sqlspec/pull/753))

* BigQuery adapter supports direct query exports to cloud object storage.
  ([#746](https://github.com/litestar-org/sqlspec/pull/746))

* Data dictionary column metadata provides expanded introspection attributes:
  `is_primary` on DuckDB, MySQL, and CockroachDB; `identity_generation` and
  `sequence_name` on PostgreSQL and CockroachDB; `column_type`, `column_key`, and
  `extra` on MySQL; and `is_generated` on DuckDB. On PostgreSQL and CockroachDB,
  `get_columns(table=...)` without an explicit schema resolves tables through the session
  `search_path` instead of defaulting to `public`.

* `SQLSpecChannelsBackend` provides preflight payload budget validation and Prometheus metrics
  for PostgreSQL `NOTIFY` envelopes. `measure(data)` returns the UTF-8 encoded envelope size,
  `fits(data)` verifies compliance against `notify_budget` (derived from `MAX_NOTIFY_BYTES`),
  and `metrics_snapshot()` aggregates channel database metrics with queue depth and dropped message
  counts. `AsyncEventChannel` and `SyncEventChannel` also expose `backend_name` and
  `metrics_snapshot()`.
  ([#756](https://github.com/litestar-org/sqlspec/issues/756))

* Litestar plugin registers a default exception handler for `IntegrityError`
  and subclasses (e.g. unique constraint violations), returning an HTTP 409 Conflict response with generic
  detail `"Conflict"` to prevent internal schema text from leaking. In autocommit mode, this error status
  automatically triggers a request transaction rollback.
  ([#760](https://github.com/litestar-org/sqlspec/issues/760))

* Litestar extension introduces the `manage_lifespan` configuration option, governing whether the plugin
  initializes and disposes driver connection pools during application startup and shutdown. Defaults to the
  inverse of `disable_di`, allowing external dependency injection containers to reuse SQLSpec pool lifecycles.
  ([#760](https://github.com/litestar-org/sqlspec/issues/760))

* Top-level `sqlspec` package exports identifier generators `uuid4`, `uuid6`, `uuid7`, and
  `nanoid`. `sqlspec.extensions.litestar` exports `CorrelationMiddleware` and
  `TRACE_CONTEXT_FALLBACK_HEADERS`. Reference documentation now includes supported public APIs in
  `sqlspec.utils.text`, `sqlspec.utils.serializers`, `sqlspec.utils.correlation`, and
  `sqlspec.utils.schema`.
  ([#758](https://github.com/litestar-org/sqlspec/issues/758))

* Service layer allows constructing instances directly from database configurations via
  `service = Service(config=config)`, opening short-lived sessions per query.
  ([#745](https://github.com/litestar-org/sqlspec/pull/745))

* Storage pipelines provide `resolve_destination`, returning a `ResolvedStorageTarget(uri, protocol)`
  without requiring an active database session.

* SQL Server migration runners (`mssql_python` and `pymssql`) support default schemas
  via `default_schema` in migration configuration, using session-level user schema switching
  with validation against `sys.schemas` and automatic schema reset. All migration adapters
  supporting schema scoping now support per-migration `-- schema: <name>` directives to
  override the configured default schema for individual migration scripts.
  ([#770](https://github.com/litestar-org/sqlspec/pull/770))

* Data dictionary dialect configurations map `integer`, `bigint`, `float`, and `varchar`
  logical types across all supported dialects. `get_optimal_type`
  supports an optional `length` parameter for bounded types (such as `varchar`), falling back to
  unbounded text types when length is omitted.
  ([#777](https://github.com/litestar-org/sqlspec/pull/777))

* Database configurations support `remove_extension_migrations`,
  allowing runtime unregistration of extension migrations. The method removes the extension entry from
  `extension_config` and `migration_config["include_extensions"]`, rebuilding cached migration
  commands when found.
  ([#774](https://github.com/litestar-org/sqlspec/pull/774))

**Changed:**

* Query builder validates dialect capabilities in `build()` and `to_statement()` instead of silently dropping unsupported clauses.
  `.for_update()` and `.for_share()` raise `SQLBuilderError` on dialects without these locking clauses
  (T-SQL, SQLite, DuckDB, BigQuery), and `skip_locked=True` validates against `supports_skip_locked`.
  `.on_conflict()` automatically transpiles to `ON DUPLICATE KEY UPDATE` for MySQL and MariaDB (with `do_nothing()`
  rewriting to self-assignment), while raising `SQLBuilderError` suggesting `sql.merge()` on dialects lacking native
  upsert support (Oracle, T-SQL, BigQuery). Spanner supports native upserts and plain `FOR UPDATE`;
  PostgreSQL-mode upserts validate assignment restrictions. Oracle rejects shared locks, while MariaDB renders
  `LOCK IN SHARE MODE`. Query builder `build()` also normalizes dialect aliases
  (`mssql` to `tsql`, `mariadb` to `mysql`, and `cockroachdb` to `postgres`).
  ([#778](https://github.com/litestar-org/sqlspec/pull/778))

* Decoupled the `ParadeDB` dialect so it inherits directly from `Postgres` rather than `PGVector`,
  allowing clean independent combinations of vector search and BM25 extensions.

* Standardized PostgreSQL extension detection across all adapters on a single first-connection probe
  via `build_postgres_extension_probe_names`, removing ad-hoc ADK
  probe branches.
  ([#782](https://github.com/litestar-org/sqlspec/pull/782))

* Docs, examples, and built-in extensions now pass named query values as keyword arguments
  (`execute(sql, a=1, b=2)` or `execute(sql, **params)`). Drivers still accept a dict, list,
  or tuple as a positional argument. Existing calls need no changes.
  `execute_many` still accepts a collection of rows.
  ([#769](https://github.com/litestar-org/sqlspec/pull/769))

* The Litestar extension now requires `litestar>=2.23.0`.

* Litestar plugin registers correlation and SQLCommenter middleware at the outermost position of the
  middleware stack, ensuring requests rejected by upstream authentication or guard handlers retain
  correlation headers in logs and error responses.

* Litestar plugin automatically deduplicates `CorrelationMiddleware` when already configured in the
  application middleware stack, logging diagnostics if configured header settings differ.

* Unified `sqlspec.extensions.litestar.LitestarConfig` with `sqlspec.config.LitestarConfig` for
  consistent typing and schema export.

* Parameter pipeline internal execution and placeholder conversion are consolidated to use single-traversal
  rendering, shared type-coercion dispatcher registries across adapters, and direct compiler result
  consumption without intermediate tuple relays.
  ([#771](https://github.com/litestar-org/sqlspec/pull/771))

* `sql.values(...)` creates a `Values` builder that binds values for bulk row lists.
  Use `sql.column("values")` to refer to a column named `values`.
  ([#779](https://github.com/litestar-org/sqlspec/pull/779))

* Removed unused private helpers and shared repeated code across builders, drivers, and migrations.
  Loader, service, and ADK artifact modules now group public methods before private helpers.
  Supported public APIs and query behavior stay the same.
  ([#784](https://github.com/litestar-org/sqlspec/pull/784))

**Fixed:**

* Cached statements no longer retry SQL when a query or result conversion fails. This prevents
  duplicate writes. Cached dict and record rows keep their values. With pymssql, statement stacks
  leave the caller's open transaction in place.
  ([#742](https://github.com/litestar-org/sqlspec/pull/742))

* Preserve JSON objects and arrays as individual query parameters after placeholder conversion,
  instead of reinterpreting them as batches during parameter validation.

* SQLite and aiosqlite adapters map primary key constraint violations (extended error code 1555
  and `SQLITE_CONSTRAINT_PRIMARYKEY`) to `UniqueViolationError`.
  ([#775](https://github.com/litestar-org/sqlspec/pull/775))

* DuckDB adapter maps `TransactionException` update conflicts ("Conflict on update") to
  `SerializationConflictError`, and all other transaction failures to `OperationalError`.
  ([#775](https://github.com/litestar-org/sqlspec/pull/775))

* Fixed SQL Server Litestar session store parameter placeholder and binary conversion in
  `MssqlPythonStore` and `PymssqlStore` (`CONVERT(VARBINARY(MAX), ?)`), removed unsupported
  `FOR UPDATE` hints from `PymssqlConfig.get_event_runtime_hints()` for event queue polling,
  and corrected the documentation feature table and metadata to designate `mssql-python` as
  a sync-only driver with Arrow support. SQL Server ADK memory inserts now
  deduplicate concurrent event IDs with a single key-range-locked statement.
  ([#781](https://github.com/litestar-org/sqlspec/pull/781))

* `Update.from_()` accepts query builders and subqueries with parameter merging instead of raising a runtime type error, and dialect checks raise a descriptive `SQLBuilderError` on dialects without native `FROM` clause support.
  ([#779](https://github.com/litestar-org/sqlspec/pull/779))

* CTEs registered via `with_cte()` or `with_()` render on `Update` and `Delete` statements and merge bound parameters without inlining or dropping explicit common table expressions.
  ([#779](https://github.com/litestar-org/sqlspec/pull/779))

* Query builder keeps `ON CONFLICT ... DO UPDATE` and `ON DUPLICATE KEY UPDATE` assignments in written
  order. Assignments such as `do_update(name=exp.column("name", table="excluded"))` no longer render
  reversed. Conflict targets and update columns are quoted, allowing reserved words (e.g. `order`, `group`)
  to be used as column names.

* Executing a `SQL` object that already carries bound named parameters with additional keyword arguments
  merges both sets, with execute-time arguments overriding matching names. Previously, pre-bound parameters
  were dropped.
  ([#762](https://github.com/litestar-org/sqlspec/issues/762))

* DuckDB secrets declared in `driver_features["secrets"]` issue `CREATE [PERSISTENT] SECRET IF NOT EXISTS`
  by default. Existing secrets matching type, provider, and unredacted settings are reused, avoiding connection
  setup race conditions on shared in-memory databases. Setting `replace=True` issues `CREATE OR REPLACE`
  for credential rotation.
  ([#754](https://github.com/litestar-org/sqlspec/issues/754))

* `PymssqlDriver.begin()` no longer issues duplicate `BEGIN TRANSACTION` on connections with autocommit
  disabled, ensuring transaction work commits durably. On autocommit connections, `commit()` and `rollback()`
  correctly finalize T-SQL transactions.

* The psqlpy driver correctly tracks transaction state initiated with `begin()`, avoiding false positives
  from coroutine-returning transaction inspections.

* Adapters without savepoint support (DuckDB, BigQuery, Spanner, Snowflake) raise `ImproperConfigurationError`
  when attempting nested transaction blocks instead of sending unsupported DDL. Oracle skips unsupported
  `RELEASE SAVEPOINT` statements.

* Litestar routes raising `NotFoundError` preserve headers added by route middleware and avoid duplicate
  `after_exception` hook invocations.
  ([#760](https://github.com/litestar-org/sqlspec/issues/760))

* Migration tracker records empty `up()` statement executions in the schema tracking table, preventing
  no-op migrations from remaining in pending state indefinitely.
  ([#748](https://github.com/litestar-org/sqlspec/issues/748))

* Migration squashing accepts all documented version range identifier formats.
  ([#743](https://github.com/litestar-org/sqlspec/pull/743))

* Compiled wheel installations for `PymssqlConfig` and `MssqlPythonConfig` permit interpreted tracker
  subclasses under mypyc without raising inheritance TypeErrors.
  ([#747](https://github.com/litestar-org/sqlspec/issues/747))

* Query builder `Select.group_by()` accepts `sql.rollup()`, `sql.cube()`, and `sql.grouping_sets()`
  factory expressions directly. Grouping set inputs must be tuples or lists of columns; bare strings raise
  `SQLBuilderError`.

* MySQL bulk loading accepts `local_infile=True` or `allow_local_infile=True` without requiring an
  isolated bulk-load feature flag.

* Storage obstore backend corrects glob matching, prefix listing, and ensures resolved paths remain strictly
  contained within the backend root directory.
  ([#736](https://github.com/litestar-org/sqlspec/pull/736), [#737](https://github.com/litestar-org/sqlspec/pull/737))

* Resolved Sphinx autodoc forward reference errors during documentation builds for `ExecutionResult`
  NamedTuple type hints.

* Storage benchmark scripts type-check cleanly under Python 3.10.
  ([#772](https://github.com/litestar-org/sqlspec/pull/772))

* DDL statement builders (`CreateTable` and
  `AlterTable`) parse column definitions using the effective or target
  dialect, allowing dialect-specific data types (such as SQL Server `DATETIME2(6)`) to parse correctly.
  Re-building a statement for a different dialect re-parses column types for the target dialect.
  ([#777](https://github.com/litestar-org/sqlspec/pull/777))

**Removed:**

* Retracted experimental storage staging methods (`stage_artifact`, `flush_staging_artifacts`,
  `get_storage_job`, `allocate_staging_artifacts`, `cleanup_staging_artifacts`) and related
  staging capability options in favor of direct storage pipeline execution.
  ([#740](https://github.com/litestar-org/sqlspec/pull/740))

* Removed undocumented `sqlspec.exceptions.wrap_exceptions` helper, superseded by typed per-adapter exception
  handlers.

* Dynamic column access on the `sql` factory (`sql.some_column`) has been removed.
  Use `sql.column("some_column")` or `Column("some_column")`.
  ([#771](https://github.com/litestar-org/sqlspec/pull/771))

### v0.62.2 - Litestar config lookup diagnostics

**Fixed:**

* `SQLSpecPlugin.get_config()`
  raises `KeyError` listing the available bind keys and dependency keys when an
  identifier matches no configuration. On a plugin not yet registered with a
  Litestar application, unknown names, unmatched config types, and configs from
  another registry previously raised `ImproperConfigurationError` about
  registration instead. Generated Litestar dependency keys remain
  registration-bound.

### v0.62.1 - PostgreSQL ADK memory and migration fixes

**Fixed:**

* ADK now saves all memory vectors on PostgreSQL, including null values. Vector
  and hybrid searches pass query values with a portable `float8[]` cast.
  Asyncpg and psycopg no longer need optional pgvector codecs for these tasks.
* BM25 search now checks for `pg_textsearch`. It no longer treats ParadeDB's
  `pg_search` as the same feature. The ADK migration enables
  `pg_textsearch` before it creates a BM25 index. Table checks and searches
  never try to install the extension.
* Migration commands now set the SQL dialect before they build the context.
  Calls made from Python no longer capture an empty statement config.

**Upgrade notes:**

* BM25 needs a server that ships `pg_textsearch`. The role that runs the
  migration must be able to run `CREATE EXTENSION`. AlloyDB offers BM25 on
  PostgreSQL 17 and 18. Use an `alloydbsuperuser` role or ask an administrator
  to install the extension first.

### v0.62.0 - ADK session paging and retention, migrations, and event payloads

**Added:**

* Native PostgreSQL notification payloads can be measured before publishing.
  `MAX_NOTIFY_BYTES`,
  `measure_notify_payload`, and
  `fits_notify_payload` are exported from
  `sqlspec.extensions.events`, so producers can chunk a batch instead of
  discovering an oversized envelope as an exception. Measurement covers the
  complete encoded envelope in UTF-8 bytes and shares one serialization
  function with the encoder.
* Google ADK artifact versions can be pruned by age.
  `prune_artifacts` and
  `prune_artifacts_sync` delete SQL metadata
  first, then remove the referenced content objects on a best-effort basis
  through the configured storage registry, reporting the number of version rows
  removed. Artifact stores gained an overridable
  `delete_artifacts_older_than()` hook that is non-abstract, so existing
  third-party subclasses continue to instantiate.
* Google ADK session listings can be ordered and paged.
  `SQLSpecSessionService.list_sessions()`
  and every adapter session store accept `order_by` (`"create_time"` or
  `"update_time"`), `descending`, `limit`, and `offset`. The bounds are
  applied in SQL, so a page no longer reads the whole table into memory before
  slicing it. `limit=0` returns an empty result without reaching the database,
  and a positive `offset` requires a finite limit. The
  `SessionOrderBy` literal and the
  `normalize_session_list_options` validator are
  exported so third-party stores can share the same allowlist and bounds
  checking.
* `SQLSpecPlugin.get_config()`
  resolves a configuration by instance, by concrete type, or by `bind_key`
  immediately after plugin construction, which makes CLI commands, migration
  scripts, and standalone workers able to share the application's plugin
  instance.

**Changed:**

* Session listings order by the requested timestamp column and then by `id`
  in the same direction. The tie-break keeps paging deterministic when several
  sessions share a timestamp, where equal timestamps previously came back in
  whatever order the database chose. Unbounded listings still default to
  `update_time` descending.
* `prune_sessions`,
  `prune_events`,
  `prune_memory`, and
  `prune_user_state` reject a non-positive
  retention age. `idle_days=0` or `older_than_days=0` previously resolved to
  a cutoff of "now" and deleted every row; all five prune helpers now raise
  `ValueError`, matching `prune_artifacts`.
* `enable_sessions` and `enable_memory` are now the only per-feature gates
  for ADK migrations, and they gate both the upgrade and downgrade directions
  consistently.
* The native notification payload ceiling is 7,999 encoded bytes rather than
  8,000. PostgreSQL requires a payload shorter than 8,000 bytes, so an envelope
  of exactly 8,000 bytes was previously accepted locally and then rejected by
  the server. Oversize errors now report the measured size, the maximum, and
  the helper to use.
* Publication timestamps in native notification envelopes are serialized at
  fixed microsecond width, so envelope size no longer varies with the clock
  reading. Previously emitted variable-width timestamps still decode.

**Removed:**

* `include_sessions_migration` and `include_memory_migration` are removed
  from the ADK configuration without an alias or deprecation shim. The first was
  never read and the second duplicated `enable_memory`; use `enable_sessions`
  and `enable_memory` instead. Passing the removed keys raises at
  configuration construction.
* The unused destructive `0002_reset_adk_tables` migration is deleted.
  `0001_create_adk_tables` remains the single canonical ADK schema migration.

**Fixed:**

* Fresh PostgreSQL databases can run the packaged ADK schema migration with
  memory enabled. The migration now emits `CREATE EXTENSION IF NOT EXISTS
  vector` immediately before the first statement that declares a `VECTOR`
  column, scoped to PostgreSQL-family dialects. Previously the memory DDL
  declared vector columns and indexes without installing the extension, failing
  with `type "vector" does not exist` on any server where pgvector was not
  already present. Startup paths such as `create_tables()` and
  `ensure_tables()` never install extensions.
* `SQLSpecPlugin.get_config()` no longer requires application registration to
  resolve a configuration, and it honors each configuration's `bind_key`.
  Resolving by type raises `KeyError` listing candidate bind keys when several
  configurations share a concrete type, rather than returning the first match.
  Generated Litestar dependency keys remain registration-bound.
* Compiled async drivers no longer re-raise an exception already being handled
  by the caller when a database operation inside that handler succeeds.

**Upgrade notes:**

* The pgvector migration change requires the database server to have the
  pgvector files available and the migration role to be permitted to run
  `CREATE EXTENSION`. On managed services where that privilege is withheld, a
  DBA or the provider must pre-provision the extension. The failure now surfaces
  at `CREATE EXTENSION` rather than later as a missing type.

### v0.61.0 - Scoped memory recall and ADK modernization

**Added:**

* Google ADK memory stores now support scoped memory recall. The `adk_memory`
  table stores a `scope` column (`'user'` or `'app'`) with composite
  indexes for efficient partitioned lookups across all 14 database dialect
  adapters.
* Memory recall retrieves both user-scoped memory (`scope = 'user'`) and
  app-scoped memory (`scope = 'app'`) by default, and supports filtering via
  `scope_filter` (`"all"`, `"user"`, or `"app"`).
* Memory ingestion methods (`add_memories`, `add_events_to_memory`, and
  `add_session_to_memory`) accept a `scope` argument (defaulting to
  `'user'`).
* New `sqlspec.extensions.adk.maintenance` module provides
  `prune_events`,
  `prune_sessions`, and
  `prune_user_state` for programmatic
  retention maintenance with structured deletion reporting.
* The `adk_event` table now persists `app_name` and `user_id` directly
  across all database adapters, backed by `(app_name, timestamp)` composite
  indexes.
* psycopg now supports AlloyDB / PostgreSQL 17+ BM25 full-text indexing, vector
  embeddings, and hybrid similarity ranking parity with asyncpg.
* `MemoryService.search_memory()`
  accepts an optional `embedding` vector parameter to fuse vector similarity
  scoring with text search.
* Added ADK configuration options for vector search: `vector_index_type`,
  `vector_dimensions`, `enable_bm25`, `scann_num_leaves`, and
  `scann_quantizer`.

**Changed:**

* ADK domain record types are modernized to clean domain models:
  `StoredMemory`, `StoredSession`, `StoredEvent`, and `StoredArtifact`.
  Legacy type aliases (`MemoryRecord`, `SessionRecord`, etc.) have been
  removed.
* ADK database table names are standardized to singular form across all 14
  dialect adapters: `adk_session`, `adk_event`, `adk_memory`,
  `adk_app_state`, `adk_user_state`, `adk_artifact`, and
  `adk_internal_metadata`.
* ADK table migration `0001_create_adk_tables.py` consolidates singular table
  names and the `scope` column into the base migration.
* Table maintenance (`maintain_tables`) strictly performs row retention
  pruning across all stores; dialect-specific storage commands (`VACUUM`,
  `ANALYZE`, `CHECKPOINT`, etc.) and the unused `reindex` flag have been
  removed.
* Oracle ADK storage features (compression, in-memory, partitioning) emit DDL
  clauses directly without dynamic `v$option` server probes at runtime.

**Fixed:**

* ADK retention pruning (`delete_entries_older_than`) now consistently honors
  `app_name` filtering across all stores and database adapters.
* Arrow conversion now preserves declared SQL / cursor column types for columns
  containing only `NULL` values when using psycopg or MySQL drivers
  (aiomysql, asyncmy, mysqlconnector, pymysql), preventing type collapse to
  `null` or `string`.

### v0.60.0 - Queue limits

**Added:**

* The new `listener_queue_capacity` setting caps each PostgreSQL listener
  queue. It works with asyncpg, psqlpy, and sync or async psycopg listeners.
  The default has no limit. Bad values raise
  `ImproperConfigurationError`.
* `SQLSpecChannelsBackend` accepts
  `output_queue_capacity`. It caps decoded messages from any async event
  transport, including PostgreSQL, Oracle, and polling channels. The default
  has no limit. Bad values raise `ValueError`.
* `output_queue_depth` shows the current Litestar backlog.
  `dropped_message_count` shows the total number of overflow drops.
* PostgreSQL listener metrics now track `events.listener.queue.depth` and the
  total `events.listener.queue.dropped` count for the hub.

**Changed:**

* A full capped queue drops its oldest item before it adds the new one. Each
  PostgreSQL consumer has its own queue. Shutdown clears queued items and sets
  depth to zero. Drop counts stay in place after a restart.
* An overflow in PostgreSQL `notify` drops transient data. With
  `notify_queue`, it drops only a wake-up marker. The durable row stays in the
  table and can be found by the next scan.
* Oracle AQ and TxEventQ still read from their native queues. They do not add a
  listener queue. Table-backed `poll_queue` stores check
  `listener_queue_capacity`, but the setting does not change how they poll.
* Bad Litestar channel payloads are logged and acknowledged. They do not increase
  `dropped_message_count`.

### v0.59.0 - Data dictionary and loader access

**Added:**

* `SQLSpec.loader` gives read-only access to
  the registry's SQL file loader. SQLSpec creates the loader on first access
  when one was not supplied.
* Object storage backends expose `resolve_uri(path)` to format one
  backend-relative path as an absolute local path or protocol-qualified remote
  URI without storage I/O. Custom backends that implement
  `ObjectStoreProtocol` must define it too.

**Changed:**

* Explicit database cancellation now raises
  `OperationCancelledError`. Timeouts and deadlines
  still raise `QueryTimeoutError`. Both exceptions
  inherit from `OperationalError`. Applications that
  caught `QueryTimeoutError` for both outcomes must catch both exceptions, or
  catch `OperationalError`.
* Data dictionary SQL files now live beside each dialect package. SQLSpec loads
  these files through package resources.
* Data dictionary query helpers now use separate `domain` and `operation`
  names. `mode` is optional. Update direct calls that pass one flat query
  name.
* Spanner now sends UUID values as 36-character text, not base64 bytes. To keep
  UUID objects unchanged, set
  `driver_features={"enable_uuid_conversion": False}`. Text is the new
  default.

**Fixed:**

* SQL files supplied with Windows drive paths now resolve from their requested
  directory instead of the process working directory.
* Async statement errors from mypyc-compiled drivers are translated into
  `SQLSpecError` instead of terminating the process.
* ADBC adapters for PostgreSQL now keep `None` in arrays. Each value binds as
  SQL `NULL`. This keeps null values in place.

### v0.58.3 - Data and store fixes

**Fixed:**

* Nested msgspec structs now use their own encoded field names. This works for
  optional fields, annotations, lists, tuples, and maps. Mixed rename rules no
  longer reuse the outer struct's rule. Keys in plain maps stay unchanged.
* `ensure_async_()` now has a
  `collections.abc.Coroutine` return type. This matches the value it has
  always returned at run time and removes the need for a cast.
* SQLSpec Litestar session stores now inherit
  `litestar.stores.base.Store`. They keep its async context manager and
  work with `StoreRegistry`.
* Each extension now loads its SQL migration query names on its own. A file
  such as `0001_create_table.sql` can use `migrate-0001-up` and
  `migrate-0001-down` with no clash across extensions. SQLSpec still stores
  the prefixed tracker version.

### v0.58.2 - SQL file parameter diagnostics

**Fixed:**

* Malformed `-- param:` directives now produce actionable warnings that name
  the SQL file, line number, and malformed directive. Structured log records
  expose the numeric `line_number` and textual `directive` separately.
  Non-strict loading continues to warn and skip malformed directives, while
  strict loading continues to raise
  `SQLFileParseError`.

### v0.58.1 - Migration template configuration

**Fixed:**

* `migration_config` accepts the three keys that customize generated
  migration files: `templates`, `default_format`, and `title`. The
  key validation added in v0.58.0 did not recognize them, so any configuration
  using a customized migration template raised
  `ImproperConfigurationError` at construction.
  `default_format` was additionally reported with a suggestion to use
  `default_schema`, an unrelated setting.
* Template overrides are validated when the configuration is built rather than
  when a migration is generated. A misspelling inside `templates.sql` or
  `templates.py` reports its full path and the closest valid key, and an
  override that is not a mapping is named along with the type supplied.
* `MigrationConfig` documents the real default for
  `version_table_name`, which is `ddl_migrations`.

**Added:**

* `MigrationTemplates`,
  `SQLTemplateOverride`, and
  `PythonTemplateOverride` describe the template
  override shape, so type checkers now cover it.
* The migrations guide documents template customization, including the
  placeholders available to each fragment.

### v0.58.0 - Configuration and storage correctness

**Changed:**

* `migration_config` now rejects keys SQLSpec does not read, raising
  `ImproperConfigurationError` with the closest
  valid key. A misspelling such as `version_table` instead of
  `version_table_name` was previously accepted and silently ignored, leaving
  the setting at its default. Remove or correct unrecognized keys to upgrade.
* Storage writes reject formats that cannot carry the payload being written,
  raising `StorageCapabilityError` before any
  encoding or storage I/O. Row writes accept only `json` and `jsonl`; Arrow
  table writes accept only `parquet`, `arrow-ipc`, and `csv`. A mismatched
  format previously wrote one payload type under another format label. Read APIs
  still accept all five formats.
* `stream_arrow_sync()` and `stream_arrow_async()` accept only
  `file_format="parquet"` and raise
  `StorageCapabilityError` for other formats. Use the
  regular Arrow read APIs for CSV, Arrow IPC, JSON, and JSONL payloads.
* JSONL payloads decode through PyArrow's native JSON reader. Its type inference
  applies to the result, so date-like strings now decode as Arrow timestamps
  rather than strings.

**Fixed:**

* Arrow batch streaming reads one Parquet row group at a time across the local,
  fsspec, and obstore backends, and accepts a `batch_size` bounding each record
  batch. The obstore backend streams through its seekable reader instead of
  buffering the whole object in memory, resolves cloud `base_path` only once,
  and closes readers deterministically when a stream is closed early.
* Decoding a JSONL payload containing a row larger than 1 MiB no longer fails
  with `ArrowInvalid: straddling object straddles two block boundaries`.
* ADBC PostgreSQL connections recover after a failed statement. The aborted
  transaction is now cleared through the connection rather than by sending a
  `ROLLBACK` statement on a cursor, which the driver rejects on a connection
  that is already in an error state. Every later statement on that connection
  previously failed with `INVALID_STATE: [libpq] cannot start transaction`.
  Uncommitted work in the aborted transaction is discarded, as PostgreSQL
  requires; commit before a statement whose failure you intend to recover from.
* Pointing `--config` at a module rather than a configuration object now
  reports the `module:attribute` references that module exports, instead of
  failing later with `AttributeError: module has no attribute 'bind_key'`.
* Configuration references that misuse `:` report the accepted syntax rather
  than an import failure.
* Errors raised while importing a configuration module keep their original type
  and message instead of being rewrapped as an import failure.
* The "No SQLSpec config found" help text shows the `[tool.sqlspec]` section
  name, which console markup previously consumed, and no longer mangles config
  paths that contain colons.
* `author` is declared on `MigrationConfig`. The
  migration generator already read it, but type checkers rejected it.
* psycopg record loads preserve JSON and JSONB object shapes through Arrow COPY.
  JSON mappings previously reached psycopg COPY as Python dictionaries, which it
  cannot adapt in text COPY mode.

**Performance:**

* `AsyncpgDriver.load_from_records()` writes records directly with one binary
  COPY call instead of round-tripping them through Arrow. The removed conversion
  dominated small and medium batches; large batches also overtake
  `executemany()` throughput.

### v0.57.0

**Added:**

* Packages distributed separately from SQLSpec can now ship Python migrations.
  Set `migrations_path` in an `extension_config` entry to point at a
  directory or a `'<dotted.module>:<subdir>'` specification. The extension is
  discovered and auto-included without appearing in `include_extensions`.
* Added `add_extension_migrations(name, migrations_path, settings=None)` on
  database configurations, for packages that register migrations at runtime
  rather than declaratively.

**Fixed:**

* Extension names containing underscores no longer lose their version. A
  migration such as `ext_my_extension_0001_init.sql` previously resolved to the
  version `ext_my_extension`, dropping `0001` and recording a malformed
  version in the migration tracking table.
* A configured extension that cannot be resolved now reports which module was
  tried and that no migrations were registered, instead of the ambiguous
  `Extension <name> not found`.
* Extensions that ship no migrations directory no longer log a warning. Six of
  the bundled extensions have no migrations by design, so the warning was noise.
* `sqlspec.utils.module_loader.module_to_os_path` resolves namespace
  packages to their search location instead of returning a path named `None`.
* Compiled wheels now return correct results from `isinstance` and
  `issubclass` across SQLSpec class hierarchies. A previous check could
  poison a shared abstract-base cache and cause later query-builder execution
  to fail.
* Compiled migration runners no longer raise `TypeError` while resolving
  the default schema when no configuration is attached.

**Changed:**

* `sqlspec.utils.module_loader.module_to_os_path` raises
  `ModuleNotFoundError` rather than `TypeError` when a module
  cannot be found, so callers can catch the real condition.
* SQLSpec base classes no longer use `ABCMeta` at runtime because mypyc shares
  its abstract-base caches across compiled class hierarchies. Static type
  checkers still enforce abstract methods. Runtime code should not rely on
  `inspect.isabstract()` or abstract-class instantiation errors for these
  bases. `StatementResult` remains structurally iterable.

**Known limitations:**

* Extension-owned SQL migration files are discovered but cannot yet resolve
  their prefixed named queries. Separately distributed packages should ship
  Python migration files for this release.

### v0.56.2

**Added:**

* Added `uuid_from_string()`, `uuid_from_bytes()`, and `uuid_from_int()`
  in `sqlspec.utils.uuids`. They always return `uuid.UUID`. Text
  parsing uses Rust when `uuid-utils` is installed.

**Fixed:**

* PostgreSQL-family ADBC row APIs now decode scalar `UUID` and `UUID[]` data
  to Python UUIDs. This works for buffered and streamed rows. Native Arrow
  results keep the extension schema, and
  `enable_arrow_extension_types=False` restores raw storage bytes on row
  APIs.
* Oracle 12c through 20c can bind direct Python JSON values to `BLOB IS JSON`
  columns. SQLSpec writes UTF-8 JSON to a BLOB locator for sync, async, batch,
  and streaming calls. Oracle 21c and newer still use native `JSON` binding.
  Explicit `OracleClob` values remain CLOBs.

**Changed:**

* BigQuery `load_from_records()` now reuses fully checked lists of plain
  dictionaries when no fields must move. It still copies rows for explicit
  columns, mapping subclasses, and different key orders.
* Spanner and Oracle now reuse bind data when no value needs a conversion. They
  copy only after the first changed value. Bound values and checks are
  unchanged.
* UUID parsing now uses `sqlspec.utils.uuids` across adapters and type
  converters.

**Docs:**

* The Oracle guide now covers JSON storage, LOB, UUID, and VECTOR behavior. It
  also covers driver options and an Oracle `MERGE` upsert recipe.
* The ADBC guide now explains UUID row and Arrow results. It also documents the
  `enable_arrow_extension_types` switch.

### v0.56.1

**Added:**

* PostgreSQL-family ADBC drivers accept a list or tuple of UUIDs as a single
  array parameter, so queries such as
  `WHERE id = ANY(CAST(? AS UUID[]))` now work. The cast is added
  automatically when the query does not already supply one.

**Fixed:**

* PostgreSQL-family ADBC drivers no longer fail when a UUID is a statement's
  only parameter. Repeated executions of such a statement previously reused a
  cached plan that skipped UUID binding and reached PostgreSQL as `bytea`.
* `EXPLAIN` statements now return their query plan. Explained statements were
  classified as non-row-returning, so drivers ran the `EXPLAIN` and then
  discarded the plan, leaving `select()` and `execute()` with no rows. This
  affected every adapter except DuckDB, ADBC, and BigQuery. `SHOW` and
  `DESCRIBE` are now classified the same way. Oracle `.explain()` calls now
  tag the plan-table entry, return `DBMS_XPLAN` rows, and remove the entry
  before returning. Raw caller-owned `EXPLAIN PLAN` statements remain
  unchanged. ([#655](https://github.com/litestar-org/sqlspec/issues/655))
* Explaining a statement no longer discards its configuration. An explained
  PostgreSQL statement previously compiled with `?` placeholders instead of
  `$n`, and a named parameter used more than once was sent once per use
  instead of being deduplicated. `SQL.copy(statement_config=...)` also raised
  `TypeError` and now accepts an override.
* `TABLE table_name` statements now return their rows on PostgreSQL, DuckDB,
  and MySQL. SQLGlot does not currently model this shorthand for
  `SELECT * FROM table_name`, so SQLSpec previously classified it as a
  non-row-returning command and discarded the result.

**Changed:**

* PostgreSQL-family ADBC drivers convert UUID parameters faster. UUID objects
  are now formatted directly instead of being re-parsed on every execution,
  which roughly halves the conversion cost of large `execute_many` batches.
  Bound values are unchanged.
* Binding a UUID array containing `None` now raises an explicit error. The
  PostgreSQL ADBC driver encodes null array elements as empty strings, which
  PostgreSQL rejects for `UUID[]`; the previous behavior was an opaque
  `invalid input syntax for type uuid` failure from the server.

### v0.56.0

**Breaking changes:**

* Extension storage keys that a selected ADK, Litestar, or Events backend
  cannot honor now raise an explicit configuration error instead of being
  silently ignored.

**Added:**

* New `SchemaTarget` and `SchemaEnsureResult` types plus sync and async
  schema checks can create missing tables and add columns. Use
  `ensure_schema_sync()` or `ensure_schema_async()` for each driver mode.
  Stores use `manage_schema` and `create_schema` for these checks.
  Run migrations as a separate step.
* Oracle ADK, durable event, and Litestar session tables now share opt-in
  compression, partitioning, In-Memory, and table-option configuration.
* BigQuery session and queue partition options and CockroachDB session hash
  sharding and row-level TTL are now available.
* Applicable Litestar, Events, and ADK stores now expose PostgreSQL table and
  autovacuum tuning, MySQL and MariaDB table/index options, Spanner sharding and
  table/index options, and opt-in SQLite extension PRAGMA profiles.

**Changed:**

* Raised the minimum supported `sqlglot` and `sqlglot[c]` version to
  30.13.0.
* ADK, Litestar session, and durable event stores now derive additive schema
  currency from their canonical DDL. ADK no longer seeds or bumps a
  `schema_version` row for additive changes.
* Oracle server-version, JSON storage, and extension-table capability detection
  now share the config/pool-scoped data dictionary cache. Requested storage
  optimizations degrade to structured warnings when an option is unavailable.

**Fixed:**

* PostgreSQL-family ADBC connections now bind top-level UUID parameters as
  PostgreSQL `uuid` values across ordinary, batch, streaming, and Arrow
  execution routes. ([#650](https://github.com/litestar-org/sqlspec/issues/650))
* Psycopg sync and async transactions now restore the connection's original
  autocommit mode after SQLSpec-owned commit or rollback operations ([#648](https://github.com/litestar-org/sqlspec/issues/648)).
* Spanner data-dictionary queries now cast nullable metadata filters to their
  concrete `STRING` or `TIMESTAMP` types, avoiding conflicting parameter
  inference when optional filters are omitted.
* Builder caching now reuses value-independent expression templates and binds
  each call's current parameters and statement configuration. This also
  isolates CTE bodies and returned ASTs instead of sharing mutable cached
  objects. ([#644](https://github.com/litestar-org/sqlspec/issues/644))
* Optimized-expression cache keys now include complete schema table, column,
  and type information, preventing different same-sized schemas from sharing
  an incompatible optimized AST.
* `mssql_python` transactions now use the driver's DBAPI transaction state,
  persist committed work, roll back pending work, and restore the connection's
  original autocommit mode. ([#642](https://github.com/litestar-org/sqlspec/issues/642))
* `psqlpy` now reports exact affected-row counts for non-returning single-row
  and multi-row `INSERT`, `UPDATE`, and `DELETE` statements while
  preserving the existing `RETURNING` result path.
  ([#645](https://github.com/litestar-org/sqlspec/issues/645))
* `mssql_python` now materializes cached result rows as real tuples, matching
  its declared result format. ([#630](https://github.com/litestar-org/sqlspec/issues/630))
* `mssql_python` and `pymssql` now classify SQL Server constraint messages
  even when the native driver omits or embeds the numeric error code, and
  `pymssql` translates named pyformat input to its reliable positional
  execution style.

### v0.55.0

**Breaking changes:**

* SQLite and aiosqlite connections now follow the stdlib `sqlite3` default by
  leaving `PRAGMA foreign_keys` disabled unless
  `connection_config={"enable_foreign_keys": True}` is passed. Both adapters
  now share a 5000 ms busy timeout and aligned optimization PRAGMAs when the
  default `enable_optimizations=True` setting is active.
* Began replacing the old narrow data-dictionary interface with a consistent
  metadata contract based on `MetadataCapabilityProfile`,
  `MetadataCapability`, `MetadataResult`, `ObjectIdentity`, and
  `DDLResult`. This is a pre-1.0 breaking change: structural domain lookups
  return result envelopes, object DDL lookups return `DDLResult` directly, and
  callers should inspect capability or DDL status instead of treating empty
  lists as unsupported metadata.
* Standardized event transport configuration on `notify`, `notify_queue`,
  `poll_queue`, `aq`, and `txeventq`. Retired transport names now raise
  an explicit configuration error with the canonical replacement.

**Added:**

* Added sync and async event-channel `publish_many()` APIs. Batch-capable
  implementations preserve input order and publish a grouped call in one
  transaction; custom backends retain an ordered single-event fallback.
* Added `event_poll_interval` for durable event reconciliation, independently
  of native listener wakeups. `poll_interval` remains a compatibility input.

**Changed:**

* PostgreSQL listeners now hold one dedicated long-lived connection while
  publishers use short pooled sessions. Native PostgreSQL batch publication
  reuses one publisher transaction per grouped call.
* `notify_queue` batch publication now bulk-inserts durable rows and sends one
  compact wakeup marker per channel rather than one notification per event.

**Fixed:**

* Event channels now honor adapter `events_backend` driver features when no
  extension-level backend is configured.
* Early mysql-connector row-stream cleanup now consumes unread results without
  reconnecting underneath an active transaction.
* Public row streams continue to clean up duck-typed sources whose `close()`
  method uses the original no-argument contract.
* Durable notification queues now drain all rows represented by a batch marker,
  suppress duplicate markers, and recover missed markers through periodic
  durable reconciliation.
* Durable batch publication now preserves input delivery order, rolls back row
  inserts when marker publication fails, and drains all recovered rows after a
  lost marker without another native wait per event.
* Event listener shutdown now cancels async waits concurrently and bounds sync
  thread joins. Empty table queues do not poll faster than
  `event_poll_interval`.

**Docs:**

* Expanded the data dictionary guide with capability vocabulary, support
  matrix, DDL/dependency guidance, and safe system-metadata opt-in behavior.
* Documented event transport delivery semantics, adapter support, connection
  ownership, batch behavior, and polling recovery.

### v0.54.0 - SQL processing correctness and cleanup

**Changed:**

* Standardized adapter `create_mapped_exception()` helper signatures to accept
  `(error, *, logger=None)` across backends while preserving existing
  exception mapping behavior.
* Standardized adapter `apply_driver_features()` helpers to return an updated
  statement config plus normalized driver-feature dictionary across backends.
* MySQL-family adapter config, driver, and pool modules now resolve runtime
  vendor symbols through adapter-local typing modules.
* Oracle LOB fetches now default to direct string/byte materialization where
  python-oracledb supports it. Pass `fetch_lobs=True` when application code
  needs native Oracle LOB locators. Unconstrained LOB contents are no longer
  parsed with content heuristics; native `JSON`, `IS JSON` CLOB/BLOB, and
  OSON-capable values still decode through Oracle JSON metadata.
* Driver statement-object caches are now bounded by the configured statement
  cache size, and cached named-parameter rebinding reuses driver-owned
  processing state.
* MySQL local-infile support now requires explicit opt-in consent before
  enabling client-side file reads.
* Removed unused private builder, driver, compiler, cache, parameter,
  SQL-file loader, storage, ADK, migration, and adapter internals while
  preserving public imports and compatibility surfaces.

**Fixed:**

* Dynamic SQLCommenter context and trace attributes are appended after stable
  SQL compilation, so repeated compiles reuse cached uncommented SQL while still
  using the current request context.
* Statement configs are frozen before pipeline fingerprinting so repeated
  compiles avoid avoidable cache-key hashing.
* Repeated statement-cache stores now skip redundant processed-state cloning
  when the raw SQL is already cached.
* Parameter extraction, type-dispatch misses, scalar coercion, and execute-many
  fingerprints now avoid unnecessary hashing and allocation on hot paths.
* No-op AST transformers no longer force full SQL finalization when they return
  the original expression and parameter objects.
* Simple dict and keyword-parameter executions can use the direct statement
  cache path when the cached query profile can safely rebind them.
* Oracle lock-target rendering for builder-generated `FOR UPDATE OF` clauses
  is handled by SQLGlot generation rather than post-render SQL rewriting.
* `adbc` and `arrow-odbc` configs now honor `on_connection_create` driver
  hooks after creating raw connections.
* CockroachDB psycopg session contexts now resolve callable statement configs
  at session entry, matching the rest of the PostgreSQL family.
* Bridge cursor cleanup now suppresses close failures consistently so cleanup
  errors do not mask an in-flight database exception.
* The `mssql-python` connection pool implementation now lives in its adapter
  pool module while preserving the existing public import.
* `mssql_python` stack execution no longer raises the base
  `_connection_in_transaction()` error before applying batched statements.
* `arrow-odbc` SQL Server transactions now rely on the connection
  commit/rollback API instead of sending a raw `BEGIN TRANSACTION` statement,
  so committed DML remains visible to later sessions.
* Spanner adapter modules no longer expose module-level proxy lookup hooks.
* Async migration squash now builds its internal migration runner with a real
  migration context, matching the synchronous command path.
* ObStore Arrow streaming no longer resolves cloud `base_path` twice for
  async streams.
* `sql.decode()` now renders a trailing default argument as the `ELSE`
  clause documented for DECODE-style expressions.
* Async drivers can use the statement-cache direct execution path when the
  cursor supports awaitable `execute()`, activating adapter row and rowcount
  hooks that were previously bypassed.
* aiomysql ADK table DDL now honors generated event columns, covering indexes,
  and adapter-local MySQL table options.
* MySQL-family ADK stores now recognize missing-table errors reported through
  an `errno` attribute as well as positional error arguments.
* Count-query generation no longer infers a missing outer `FROM` from tables
  nested inside scalar subqueries.
* Data dictionary default driver features now come from the dialect-specific
  mixin instead of being hidden by the generic compatibility mixin.
* Explicit `optimize_expression=True` now overrides a builder created with
  optimization disabled.
* `where_in()` now binds plain string values as scalar parameters, matching
  `where_not_in()` and the OR helper variants.
* Documentation builds now filter the known `pymssql` stub-only
  `QueryParams` guarded-import warning through the custom Sphinx tooling
  instead of changing adapter runtime code.

### v0.52.0 - SQL Server adapters, ADK profiles, and cloud connectors

**Added:**

* Added the sync `pymssql` SQL Server adapter with config, driver, connection
  pool, data dictionary, migrations, event-store, Litestar session-store, and
  ADK store support.
* Added SQL Server support for `arrow_odbc` adapter contracts, ADK
  session/event storage, event queue storage, and Litestar session storage.
* Added ADK store and tuning profiles across SQLite, DuckDB, PostgreSQL,
  CockroachDB, MySQL, BigQuery, Spanner, `mssql-python`, and `arrow_odbc`.
  These profiles expose adapter-local table, index, full-text search, retention,
  and backend-specific DDL options.
* Added Google Cloud connector support for sync adapters: Cloud SQL for
  `pymysql` and AlloyDB for sync `psycopg`.
* Added native Oracle event backends for Advanced Queuing and Transactional
  Event Queues.
* Added row-locking capability introspection across data dictionary dialects.
* Added docs coverage for the new SQL Server adapters, cloud connector setup,
  ADK backend matrix entries, and package extras parity.

**Changed:**

* Standardized Oracle native event backend names to `aq` and `txeventq`;
  `poll_queue` remains the default backend.
* Moved ADK optimization and storage tuning options into adapter-local config
  types instead of the shared global config surface.
* Tightened adapter typing and core pipeline internals for the compiler,
  splitter, parameter handling, filters, result handling, cache/runtime helpers,
  and mypyc-ready adapter boundaries.
* Updated package extras to include current adapter and framework integrations,
  including `arrow-odbc`, `mssql-python`, `pymssql`, `sanic`, and
  `starlette`.

**Fixed:**

* Removed the obsolete `aioodbc` extra and added docs/package parity checks so
  the installation guide matches available extras.
* Corrected `pymysql` stack transaction-state detection so nested stack
  execution reflects the real driver transaction state.
* Localized ADK optimization config to adapter implementations so backend
  tuning no longer depends on unused shared config keys.

### v0.51.0 - ADK 2.0 clean-break store contract

**Breaking changes:**

* The ADK session and event store contract is rebuilt for Google ADK 2.0
  (verified through `google-adk` 2.3.0). Sessions are now keyed by
  `(app_name, user_id, session_id)` across every adapter, and the session
  service APIs (`create_session`, `get_session`, `list_sessions`,
  `delete_session`) are keyword-only.
* `get_session()`, `delete_session()`, and `update_session_state()` on
  the store now require `app_name` and `user_id` in addition to
  `session_id`. `update_session_state(app_name, user_id, session_id,
  state)` replaces the former two-argument form.
* The event payload column was renamed from `event_json` to `event_data`
  on every ADK adapter store.
* Session state is split into scoped tables. Alongside `adk_session` and
  `adk_event`, stores now manage `adk_app_state`, `adk_user_state`, and
  `adk_internal_metadata`.
* Migration `0002_reset_adk_tables` is destructive: it unconditionally drops
  legacy ADK tables (sessions, events, app/user state, metadata, memory) and
  recreates them in the 2.0 shape. Back up ADK data before upgrading.
* `sqlspec.utils.sync_tools.async_()` now uses SQLSpec's managed
  `ThreadPoolExecutor` by default instead of delegating to the event loop's
  default executor through `asyncio.to_thread()`. Configure the worker limit
  with `SQLSPEC_ASYNC_THREAD_LIMIT` or
  `enable_default_async_thread_pool()`.

**Added:**

* Typed environment parsing helpers in `sqlspec.utils.env`.
* `ThreadPoolExecutor` support for `sqlspec.utils.sync_tools.async_()`, plus
  bounded async bridge controls through
  `SQLSPEC_ASYNC_THREAD_LIMIT`, `enable_default_async_thread_pool()`,
  `set_default_async_executor()`, `get_default_async_executor()`, and
  `shutdown_default_async_executor()`.
* Scoped-state accessors on every ADK store: `get_app_state`,
  `get_user_state`, `upsert_app_state`, `upsert_user_state`,
  `get_metadata`, and `set_metadata`.
* `append_event_and_update_state()` accepts optional `app_state` and
  `user_state` deltas and applies them atomically with the session and event
  write, returning the updated `StoredSession`.

**Fixed:**

* Preserved `contextvars` when `async_()` routes sync work through explicit
  or shared thread executors.
* Removed a dead `storage_uri` key from the artifact-store config
  normalization; the artifact storage URI is supplied to `ADKArtifactService`
  through its constructor and was never read from the store config.
* `DMLResult.all()` and `one_or_none()` no longer raise `AttributeError`
  when called with `schema_type`; the fast DML result path now initializes its
  schema-row caches.
* `SQLProcessor.clear_cache()` now resets the single-entry micro-cache, so the
  next compile of a previously compiled statement is recorded as a miss and
  repopulates the cache instead of returning a stale result.
* The SQL statement splitter caches results on the script text rather than
  `hash(sql)`, preventing a hash collision between two distinct scripts from
  returning the wrong split.
* `hash_parameters` no longer raises `TypeError` for named parameters with
  unhashable values (for example `set` or `bytearray`); such values now fall
  back to a stable `repr`-based key, matching the positional path.

### v0.50.1 - DuckDB extension lifecycle and SQLGlot builder modernization

**Changed:**

* Modernized the SQLGlot builder code paths.

**Fixed:**

* Separated DuckDB extension installation from loading with a best-effort
  lifecycle, so a failing optional extension no longer aborts connection setup.

### v0.50.0 - Adapter config modernization, row streaming, and fetch tuning

**Added:**

* Native row streaming via `select_stream()` across all adapters, built on a
  new Arrow-streaming foundation with Arrow-native streaming paths.
* Driver-level cache and fetch tuning controls.
* SQLite runtime connection setup.
* Oracle sparse `VECTOR` passthrough.
* SQL-file parameter metadata annotations (`-- param:`).

**Changed:**

* Modernized adapter configuration across the full adapter suite: sqlite,
  aiosqlite, asyncpg, psycopg, psqlpy, oracledb, duckdb, asyncmy, aiomysql,
  mysqlconnector, pymysql, adbc, arrow-odbc, bigquery, spanner, mssql, and the
  cockroach (asyncpg/psycopg) configs.

**Fixed:**

* Honored optimizer flags in the query builder.
* Preserved the ADBC driver-manager configuration.

### v0.49.1 - Transaction context-manager propagation

**Fixed:**

* `begin_transaction` context managers no longer suppress exceptions raised
  inside the block.

### v0.49.0 - Driver-contract matrix consolidation

**Changed:**

* Consolidated the adapter suite into a shared driver-contract test matrix as
  part of a mypyc and code-quality overhaul.

**Fixed:**

* Normalized dialect identifier bindings.
* Generated Oracle-safe parameter names.

### v0.48.2 - Filter-provider deepcopy fix

**Fixed:**

* Dropped the filter-provider modules from mypyc compilation to restore
  `copy.deepcopy` support for providers.

### v0.48.1 - deepcopy and pickle for compiled value objects

**Fixed:**

* Supported `copy.deepcopy` and `pickle` on mypyc-compiled value objects.

### v0.48.0 - Arrow ODBC and mssql-python adapters, migration schemas

**Added:**

* New `arrow_odbc` and `mssql_python` adapters.
* Support for specifying a schema for migrations.

**Fixed:**

* Repaired filter providers and adapter regressions.

### v0.47.0 - Persistent listeners, schema builders, and performance polish

**Breaking changes:**

* `schema_dump()`, `serialize_collection()`, and
  `get_collection_serializer()` now default `wire_format=False`. Msgspec
  structs with `rename=` now emit Python attribute names by default, matching
  Pydantic, dataclasses, and attrs. Pass `wire_format=True` to keep
  wire-aligned names.
* Third-party ADK stores implementing `append_event_and_update_state()` must
  return the updated `StoredSession`.
* Data dictionary metadata/version helpers now live under
  `sqlspec.data_dictionary`. `ColumnMetadata`, `ForeignKeyMetadata`,
  `IndexMetadata`, `TableMetadata`, `VersionInfo`, and
  `VersionCacheResult` are no longer exported from `sqlspec.typing` or
  `sqlspec.core`.
* Removed modernization compatibility shims and deprecated helpers. Use
  `SQL.raw_sql` instead of `SQL.sql`,
  `CorrelationContext.context()` instead of
  `sqlspec.utils.correlation.correlation_context()`,
  `MSSQL_CONFIG.default_schema` instead of
  `resolve_mssql_default_schema()`, `Insert.values_from()` and
  `Insert.values_from_many()` instead of `Insert.values_from_dict()` and
  `Insert.values_from_dicts()`, `clear_all_caches()` or
  `reset_stats_only()` instead of `reset_cache_stats()` or
  `SQLSpec.reset_cache_stats()`, and `len(cache)` instead of
  `LRUCache.size()`. Oracle session callbacks are now always installed, so
  `requires_session_callback()` was removed.
* Removed filter compatibility APIs. `PaginationFilter` and
  `create_filters()` are gone, `LimitOffsetFilter` now subclasses
  `StatementFilter`, and `OrderByFilter` rejects invalid `sort_order`
  values instead of silently coercing them to `asc`.
* Tightened parameter and serializer helpers. `ParameterStyleConfig.hash()`
  was removed in favor of `hash(config)`.
  `build_null_pruning_transform()` and
  `replace_null_parameters_with_literals()` no longer accept `validator=`
  and require an explicit `parameter_profile` for non-empty parameter sets.
  `build_time_iso_converter()` was replaced by the shared
  `time_iso_convert` helper.
* Operation/result semantics changed. `OperationType` no longer includes
  `UNKNOWN`; parse fallback now uses `COMMAND`. `SQLResult` operation
  helpers now use canonical operation values directly, and
  `create_sql_result()` exposes explicit keyword arguments instead of
  accepting arbitrary `**kwargs`.
* `SQLFileLoader.get_sql()` now compiles named statements on lookup and
  returns the cached `SQL` object for repeated normalized names until
  `clear_cache()` is called.
* Result and adapter internals dropped importable compatibility helpers:
  `sqlspec.core.result._io` and its `rows_to_pandas()` /
  `rows_to_polars()` helpers, `ArrowOdbcTypeConverter`, `BQ_TYPE_MAP`,
  `DuckDBOutputConverter.convert_duckdb_value()`,
  `DuckDBOutputConverter.prepare_duckdb_parameter()`, and
  `psqlpy.normalize_scalar_parameter()`.
* Oracle cleanup removed `OracleVectorType` and the legacy
  `OracleOutputConverter.detect_json_storage_type()`,
  `OracleOutputConverter.format_datetime_for_oracle()`,
  `OracleOutputConverter.handle_large_lob()`, and
  `OracleOutputConverter.convert_oracle_value()` helper methods.
* Migration internals moved. `BaseMigrationRunner` is no longer exported from
  `sqlspec.migrations.base`; import it from
  `sqlspec.migrations.runner` if subclassing migration runners.
* PyMySQL no longer unwraps `connection_config["extra"]` into raw driver
  keyword arguments; pass driver kwargs directly in `connection_config`.
* Several public implementation classes are now marked `@final` for
  typing/mypyc correctness. Downstream subclasses of these classes will fail
  static type checking. Affected classes include driver/converter internals
  such as `AdbcDriver`, `AdbcExceptionHandler`,
  `BigQueryOutputConverter`, `DuckDBOutputConverter`,
  `SpannerOutputConverter`, builder wrapper/factory types,
  `JoinBuilder`, `SQLFactory`, `OperationProfile`, `CompiledSQL`,
  `SQLProcessor`, dialect config classes, `CachedQuery`, `QueryCache`,
  event message/queue types, and `MigrationVersion`.
* Performance cleanup tightened additional compatibility-sensitive contracts:
  storage `backend_type` is a class attribute, parameter builders expose
  `generate_unique_parameter_name()`, statement observers are protocol based,
  and legacy aliases such as `BackendNotRegisteredError` were removed.

**Added:**

* Added `Insert.values_from()`, `Insert.values_from_many()`, and
  `Update.set_from()` for schema-aware SQL builders. These helpers accept
  dicts, dataclasses, msgspec structs, Pydantic models, and attrs classes while
  preserving Python attribute names for SQL columns.
* Added `on_pool_destroying` lifecycle hooks so components can release
  checked-out resources before pools close.
* Added runtime lifecycle hook registration through
  `ObservabilityRuntime.register_lifecycle_hook()`.
* Added async lifecycle hook execution for pool, connection, session, query,
  and error events. Async SQLSpec paths now await hooks registered for
  `on_pool_create`, `on_pool_destroying`, `on_pool_destroy`,
  `on_connection_create`, `on_connection_destroy`, `on_session_start`,
  `on_session_end`, `on_query_start`, `on_query_complete`, and
  `on_error`.

**Fixed:**

* Reworked native event listener backends for `asyncpg`, `psycopg`,
  `psqlpy`, and Oracle AQ to use persistent per-channel listeners, avoiding
  connection races, callback churn, dropped secondary subscriptions, and
  ignored Oracle `poll_interval` settings.
* Honored builder optimization flags by wiring explicit sqlglot optimizer
  rules, so `optimize_joins`, `optimize_predicates`, and
  `simplify_expressions` now disable only their matching steps instead of
  always running the full default pipeline.
* Passing a sqlglot `Dialect` class to EXPLAIN builders or
  `StatementConfig.dialect` now resolves to the correct dialect name.
* Avoided parser round-trips for simple builder identifiers and MERGE JSON
  source construction while preserving rendered SQL.
* Deferred temporal version-generator registration until temporal builder APIs
  are used. Code that hand-builds `exp.Version` nodes should call
  `sqlspec.builder.register_version_generators()` before rendering them.
* Routed async pool teardown through the base config lifecycle path so
  `on_pool_destroy` and `on_pool_destroying` fire consistently across async
  adapters.
* Registered binary `json` and `jsonb` codecs for AsyncPG and CockroachDB
  AsyncPG connections, allowing Arrow bulk loads into PostgreSQL JSON columns.
* Restored Litestar request decoding for handlers annotated with
  `np.ndarray`.
* Bounded missing named-SQL error messages and added structured lookup context
  through `SQLStatementNotFoundError`.
* Normalized framework `orderBy` aliases so camel-case API values can map to
  SQL-facing snake-case fields while preserving the configured field allowlist.
* Hardened BigQuery emulator handling for simple inserts and unsupported bulk
  load paths.
* Preserved Oracle implicit identifier casing for expression-backed query
  builder statements, fixing `FOR UPDATE`, vector-distance, and migration
  tracker queries against unquoted Oracle objects.
* Preserved repeated same-named bind parameters in expression-backed pagination
  count and window-count queries.

**Performance:**

* Expanded mypyc coverage to sqlglot dialect helpers, data-dictionary dialects,
  selected extension helpers, ADK record types, and measured hot-path helpers.
* Added `librt` to the `performance` extra for compiled string assembly in
  SQL splitting and psqlpy copy encoding.

### v0.46.3 - Plugin initialization and loader diagnostics

**Fixed:**

* `SQLSpecPlugin.on_app_init()` now mutates `app_config.plugins` in place,
  preserving Litestar plugin discovery for plugins registered later in the
  startup sequence.
* Missing named SQL statements now report bounded diagnostics instead of
  dumping every loaded statement name.

### v0.46.2 - Framework filter wire-name normalization

**Fixed:**

* Framework filter providers now normalize configured sort fields against
  wire-facing names, fixing camel-case frontend values such as
  `orderBy=uploadedCollections` when the SQL field is snake_case.

### v0.46.1 - Litestar filter provider binding

**Fixed:**

* Litestar generated filter providers now use unique dependency parameter names
  for sibling `IN`, `NOT IN`, null, not-null, and range filters, preventing
  values from one filter from binding to another.

### v0.46.0 - Service typing and serializer registry

**Fixed:**

* Restored async and sync service overload narrowing for `paginate()` and
  `get_one()` when `schema_type` is provided.
* Extracted `DEFAULT_TYPE_ENCODERS` and applied them through the Litestar
  plugin while preserving user encoder precedence.
* Added Litestar decoders for NumPy arrays and `uuid_utils.UUID` values.

### v0.45.0 - Services, filters, Oracle types, and Sanic

**Added:**

* Added first-party `SQLSpecAsyncService` and `SQLSpecSyncService` helpers
  with pagination, lookup, existence, and transaction convenience methods.
* Added Sanic framework integration.
* Added Oracle native JSON, VECTOR ergonomics, UUID/LOB handling, and smarter
  type coercion for Oracle workloads.

**Fixed:**

* Qualified statement filters correctly for joined queries and count queries.
* Tightened `SearchFilter` and `NotInSearchFilter` validation so unsupported
  field names fail instead of silently dropping predicates.
* Fixed raw `ORDER BY` handling and widened computed-column support for
  search and sort filters.
* Exposed LIKE-pattern escaping helpers for callers that bypass the standard
  filter pipeline.

### v0.44.0 - Aiomysql, schema wire names, and pagination introspection

**Added:**

* Added the `aiomysql` adapter with driver, config, Arrow, migrations, ADK,
  event queue, Litestar store, data-dictionary, and integration coverage.

**Changed:**

* Removed the mock adapter and updated the testing docs around real adapter
  fixtures.
* Converted `OffsetPagination` to a stdlib dataclass while keeping the public
  import path intact.

**Fixed:**

* `schema_dump()` now honors msgspec `rename=` metadata for wire-format
  output.
* `OffsetPagination` preserves runtime annotations for mypyc wheels and
  Litestar OpenAPI generation.

### v0.43.0 - SQLCommenter, ADK stale sessions, and docs build fixes

**Added:**

* Added Google SQLCommenter support.
* Added ADK stale-session detection.

**Fixed:**

* Added ParadeDB and pgvector dialect configuration to the SQL splitter.
* Fixed mypyc compilation issues, exception handling, filter providers, and
  vector-distance SQL generation.
* Removed the Sphinx Toolbox dependency to keep documentation building on
  Sphinx 9.x.

### v0.42.0 - ADK store alignment

**Changed:**

* Overhauled the ADK backend to align with the ADK 1.0 store contract.

**Fixed:**

* Addressed serializer follow-ups found by mypyc builds.

### v0.41.1 - Path and documentation fixes

**Fixed:**

* Resolved root paths to the parent directory for file-based paths.
* Fixed documentation references for vector distance and Flask examples.

### v0.41.0 - Documentation, PostgreSQL dialects, and storage polish

**Added:**

* Added PostgreSQL extension dialect support.
* Added CSV format support for Arrow table export and import.

**Changed:**

* Overhauled the documentation structure and content.
* Moved sqlglot dialect modules into the top-level `sqlspec.dialects`
  package.
* Improved mypyc configuration and CI validation paths.

**Fixed:**

* Supported set operations in pagination and count queries.
* Isolated AioSQLite in-memory databases with unique URIs per config instance.
* Added Oracle BLOB support and byte-length thresholds for LOB coercion.
* Used the portal fallback when `await_()` is called from an async task.
* Deduplicated named parameters and fixed `SearchFilter` placeholder reuse.

### v0.40.0 - SQLGlot refresh

**Changed:**

* Updated the sqlglot dependency pin to the latest supported version.

### v0.39.0 - Migration squash and hot-path performance

**Breaking changes:**

* Renamed storage sync methods to the `*_sync` pattern.
* Reworked the parsing pipeline around parse-once AST preservation and
  structural parameter fingerprinting.

**Added:**

* Added the migration squash engine.
* Added benchmark scripts and hot-path performance optimizations for parsing,
  parameter processing, serialization, and Arrow conversion.

**Fixed:**

* Fixed in-memory Arrow streaming with an async sentinel pattern.
* Improved AioSQLite pool shutdown and thread handling.
* Restored documentation search and hardened hot-path optimizations.

### v0.38.4 - Pool and storage race fixes

**Fixed:**

* Fixed a race condition during connection pool initialization.
* Buffered storage streams consistently.

### v0.38.3 - Connection lifecycle hooks and migration tracking

**Added:**

* Added `on_connection_create` lifecycle hooks.
* Improved migration logging and tracking.

**Fixed:**

* Fixed DuckDB variable persistence across connections.

### v0.38.2 - Storage paths and logging options

**Added:**

* Added migration `use_logger` support and SQL logging
  `include_driver_name` controls.

**Fixed:**

* Fixed storage backend path handling.
* Avoided blocking behavior in async storage streaming.

### v0.38.1 - Python 3.14 and compiled-wheel readiness

**Added:**

* Added Python 3.14 CI coverage and mypyc wheel builds.

**Fixed:**

* Fixed driver parameter normalization.
* Fixed Litestar plugin session-provider behavior.
* Fixed MySQL build issues.

### v0.38.0 - Structured logging and exception mapping

**Added:**

* Added `value_type` support to `select_value` methods.
* Added structured SQL logging context and `COMMAND` operation logging.

**Changed:**

* Added more granular database exception mapping.

### v0.37.1 - Column pruning and pagination filters

**Added:**

* Added column-pruning optimization.

**Fixed:**

* Fixed pagination parameter filtering.

### v0.37.0 - Builder and count-query improvements

**Added:**

* Enhanced query-builder support for count queries.

### v0.36.3 - Select helper corrections

**Fixed:**

* Corrected `select_with_count` and `select_only` behavior.

### v0.36.2 - Exception handler edge cases

**Fixed:**

* Handled additional exception-handler edge cases.

### v0.36.1 - DuckDB connection close behavior

**Fixed:**

* Closed DuckDB file-based connections on context-manager exit.

### v0.36.0 - Documentation restructure and adapter exceptions

**Changed:**

* Restructured the documentation.

**Fixed:**

* Improved exception handling across adapters.

### v0.35.0 - SQL class unification, ADK enhancements, and EXPLAIN

**Added:**

* Added dialect-aware `EXPLAIN` plan support.
* Added ADK enhancements and EXPLAIN-plan integration.
* Added type narrowing for parameter-conversion helpers.

**Changed:**

* Unified SQL class query modifications and expanded observability support.
* Simplified the event backend.
* Reorganized unit and integration tests.

### v0.34.0 - Database event channels and utility IDs

**Added:**

* Added the database event channels extension with queue-backed publish/listen
  APIs and native backend support.
* Added UUID and ID generation utilities.

**Fixed:**

* Moved event configuration to the `extension_config` pattern.
* Fixed mypyc signature generation for portal helpers.

### v0.33.0 - Config naming, multi-config resolution, and filter additions

**Breaking changes:**

* Standardized adapter config names from `pool_config` to
  `connection_config` and from `pool_instance` to `connection_instance`
  across all adapters.

**Added:**

* Added environment-variable and `pyproject.toml` multi-config resolution for
  the CLI.
* Added `NullFilter` and `NotNullFilter`.
* Added URL signing methods to storage object protocols and backends.
* Simplified `add_config()` return typing.

**Fixed:**

* Fixed AioSQLite 0.22 compatibility after `Connection` stopped inheriting
  from `Thread`.
* Fixed builder edge cases, `SearchFilter` empty/`None` handling, and
  `Update.set()` edge cases.

### v0.32.0 - Spanner, vector search, and result conversion

**Added:**

* Added the Google Spanner driver.
* Added vector search support in the query builder.
* Added result conversion helpers for Arrow, Pandas, and Polars.
* Added driver `fetch*` compatibility aliases.

**Fixed:**

* Improved BigQuery `execute_many` bulk inserts.
* Improved Spanner write handling.
* Improved async handling for migration commands.

### v0.31.0 - Data dictionary and execution correctness

**Added:**

* Added topological sorting and foreign-key retrieval enhancements.

**Fixed:**

* Correctly mapped `execute_many` parameters for all drivers.
* Fixed `returns_row` false negatives.
* Corrected query-builder edge cases and typing.
* Avoided DuckDB locks in testing documentation examples.

### v0.30.2 - Compiled migration path fix

**Fixed:**

* Temporarily removed the migration path that was unsafe for compiled builds.

### v0.30.1 - Mypyc and count-query fixes

**Fixed:**

* Fixed mypyc compatibility around dynamic imports and lifecycle dispatcher
  guard attributes.
* Validated `FROM` clauses during count-query generation.

### v0.30.0 - Query stack, telemetry, and migration templates

**Added:**

* Added pipelined stack execution.
* Added telemetry integrations.
* Added DuckDB community-extension flags.
* Added improved migration template customization.

**Fixed:**

* Fixed Litestar sync context-manager handling.
* Corrected Oracle JSON support-version lookup.

### v0.29.0 - Storage pipelines, connectors, and migration convenience

**Added:**

* Added sync and async storage capabilities and pipelines.
* Added Google Cloud SQL and AlloyDB connector support.
* Added Oracle RAW(16) UUID conversion and handlers.
* Added migration convenience methods to config classes.
* Added `disable_di` controls for framework integrations.

**Fixed:**

* Fixed migration crashes with null values and malformed regex patterns.
* Added Decimal JSON encoding support.
* Improved `COPY` detection, MERGE behavior, parameter profiles, and config
  consistency.

### v0.28.1 - Empty SQL files and project commands

**Added:**

* Added SQLSpec project agent commands.

**Fixed:**

* Improved handling of empty SQL files.

### v0.28.0 - Arrow support and additional framework extensions

**Added:**

* Added FastAPI, Starlette, and Flask extensions.
* Added the Arrow type-system foundation and `select_to_arrow()` support.
* Added native Arrow support for ADBC, DuckDB, BigQuery, PostgreSQL adapters,
  SQLite, MySQL, and Oracle.
* Added NumPy array serialization through the SQLSpec plugin.

**Fixed:**

* Updated ADK store signatures and session-key consistency.
* Made ADK store SQL table creation asynchronous.

### v0.27.0 - ADK sessions, migrations, and Python 3.10 baseline

**Breaking changes:**

* Dropped Python 3.9 support and moved to Python 3.10+ type-hint syntax.
* Refactored the Litestar extension to remove wrapper classes and unify
  handlers.

**Added:**

* Added SQLSpec documentation, Litestar session backend support, and the Google
  ADK session backend.
* Added optional NumPy serialization and Oracle NumPy integration.
* Added `schema_type` support to `SQLResult` helper methods.
* Added hybrid timestamp/sequential migration versioning, transactional
  migrations, shell completion docs/tests, and migration author defaults from
  git config.

**Fixed:**

* Improved granular database exception handling and schema conversion caching.
* Fixed duplicate SQL file loading, migration dry-run handling, CLI path
  handling, and pgvector registration logging.
* Added automatic Oracle CLOB hydration for msgspec integration.

### v0.26.0 - Data dictionary and async migrations

**Added:**

* Added data-dictionary support for database metadata.
* Added async migrations and callable config support.
* Added query-builder `FOR UPDATE` locking.
* Added `bind_key` support to all adapter configs.

**Changed:**

* Enhanced serialization, type conversion, sync tooling, and migration
  infrastructure.

### v0.25.0 - Public API and NumPy decoder polish

**Added:**

* Added NumPy decoder support.

**Fixed:**

* Correctly handled duplicate use of the same bind parameter.
* Removed private-variable usage from public APIs.

### v0.24.1 - RETURNING clause detection

**Fixed:**

* Correctly detected SQL `RETURNING` clauses.

### v0.24.0 - Builder consolidation

**Added:**

* Added builder support for merged parameter names and `OR` composition.

**Changed:**

* Refactored builder code to reduce duplication.

## Previous Versions

For releases before `v0.24.0`, see the repository tag history and GitHub
release records.
