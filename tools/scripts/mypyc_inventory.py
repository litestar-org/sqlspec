"""Inventory the current mypyc compiled vs interpreted module surface."""

import argparse
import json
import sys
import tomllib
from collections.abc import Sequence
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

__all__ = (
    "HOT_SURFACE_CLASSIFICATIONS",
    "PRESERVED_EXCLUSIONS",
    "build_inventory",
    "classify_module",
    "classify_surface",
    "format_markdown",
    "list_sqlspec_modules",
    "load_mypyc_patterns",
    "main",
    "validate_inventory",
)


CANDIDATE_CLASSIFICATIONS = {"candidate", "compile_now", "helper_split_first", "prove_separately"}
SURFACE_ORDER = ("compiled", "candidate", "hard_block", "keep_interpreted", "interpreted")

HOT_SURFACE_CLASSIFICATIONS: dict[str, dict[str, str]] = {
    "sqlspec/driver/_routing.py": {
        "classification": "compile_now",
        "reason": "SyncRoutingSession and AsyncRoutingSession compile natively with slotted async context helpers and allow_interpreted_subclasses=True.",
    },
    "sqlspec/core/routing.py": {
        "classification": "compile_now",
        "reason": "Weighted selectors and passive health breaker compile with core.",
    },
    "sqlspec/utils/routing.py": {
        "classification": "compile_now",
        "reason": "Pure stdlib routing directives, ASGI middleware, and HMAC cookie verification compile without framework imports.",
    },
    "sqlspec/driver/_deferred.py": {
        "classification": "compile_now",
        "reason": "Deferred request sessions compile with the driver package; attribute forwarding uses explicit getattr.",
    },
    "sqlspec/driver/_pool.py": {
        "classification": "compile_now",
        "reason": "Shared compiled sync bounded, task-scoped, and async bounded connection pool bases using librt.threading.Lock and librt.time.time.",
    },
    "sqlspec/adapters/oracledb/_plugins.py": {
        "classification": "keep_interpreted",
        "reason": "Cold-path Oracle cloud plugin loaders and SDK hook registry mutate dynamic module registries under RLock.",
    },
    "sqlspec/data_dictionary/dialects/teradata/config.py": {
        "classification": "compile_now",
        "reason": "Teradata catalog configuration compiles with dialect helpers.",
    },
    "sqlspec/data_dictionary/dialects/teradata/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/dialects/teradata/_generators.py": {
        "classification": "compile_now",
        "reason": "Explicit argument Teradata generator dispatch handlers.",
    },
    "sqlspec/adapters/teradata/core.py": {
        "classification": "compile_now",
        "reason": "Teradata connection normalization and error mapping helpers.",
    },
    "sqlspec/adapters/teradata/pool.py": {
        "classification": "compile_now",
        "reason": "Teradata bounded thread-local connection pool runtime.",
    },
    "sqlspec/adapters/teradata/type_converter.py": {
        "classification": "compile_now",
        "reason": "Teradata output and parameter coercion helpers.",
    },
    "sqlspec/adapters/teradata/driver.py": {
        "classification": "compile_now",
        "reason": "Public DB-API driver compiles cleanly with allow_interpreted_subclasses=True and direct submodule imports.",
    },
    "sqlspec/adapters/sybase/driver.py": {
        "classification": "compile_now",
        "reason": "Sybase driver compiles cleanly with allow_interpreted_subclasses=True and direct submodule imports.",
    },
    "sqlspec/adapters/sqlanywhere/driver.py": {
        "classification": "compile_now",
        "reason": "SQL Anywhere driver compiles cleanly with allow_interpreted_subclasses=True and direct submodule imports.",
    },
    "sqlspec/driver/_session.py": {
        "classification": "compile_now",
        "reason": "Shared sync/async driver session lifecycle context managers compile natively with allow_interpreted_subclasses=True.",
    },
    "sqlspec/service/_base.py": {
        "classification": "keep_interpreted",
        "reason": "Public generic service bases preserve Python slots and subclassing; runtime helpers compile separately.",
    },
    "sqlspec/service/_core.py": {
        "classification": "compile_now",
        "reason": "Query execution and transaction ownership runtime behind the Python service bases.",
    },
    "sqlspec/config.py": {
        "classification": "helper_split_first",
        "reason": "Owns runtime hooks, migration setup, and observability/bootstrap orchestration.",
    },
    "sqlspec/base.py": {
        "classification": "compile_now",
        "reason": "SQLSpec registry/session manager is admitted through construction smoke and compiled-wheel coverage.",
    },
    "sqlspec/storage/pipeline.py": {
        "classification": "compile_now",
        "reason": "Storage orchestration compiles after PyArrow payload encode/decode moved to _arrow_payload.py.",
    },
    "sqlspec/storage/_staging_sql.py": {
        "classification": "compile_now",
        "reason": "Pure staged/checkpoint SQL builders and worker thread-budget math compile without Arrow dependencies.",
    },
    "sqlspec/storage/_ingest.py": {
        "classification": "compile_now",
        "reason": "Staged bulk-load and multi-shard storage ingestion orchestration compiles with _arrow_payload worker boundary split out.",
    },
    "sqlspec/storage/_paths.py": {
        "classification": "compile_now",
        "reason": "Pure path resolution split away from optional PyArrow import helpers.",
    },
    "sqlspec/storage/_arrow_payload.py": {
        "classification": "hard_block",
        "reason": "Direct PyArrow encode/decode boundary remains interpreted.",
    },
    "sqlspec/storage/_arrow_stream.py": {
        "classification": "hard_block",
        "reason": "Direct PyArrow batch streaming and Parquet/CSV/JSONL/IPC boundary stays interpreted.",
    },
    "sqlspec/storage/registry.py": {
        "classification": "compile_now",
        "reason": "Pure routing/cache logic with backend selection only.",
    },
    "sqlspec/storage/errors.py": {
        "classification": "compile_now",
        "reason": "Storage error normalization is typed runtime logic with no Arrow dependence.",
    },
    "sqlspec/storage/_utils.py": {
        "classification": "compile_now",
        "reason": "Optional PyArrow import shims compile cleanly and avoid runtime path logic.",
    },
    "sqlspec/data_dictionary/_loader.py": {
        "classification": "compile_now",
        "reason": "Uses importlib.resources instead of direct __file__ path discovery.",
    },
    "sqlspec/data_dictionary/_index_ddl.py": {
        "classification": "compile_now",
        "reason": "Dialect-aware secondary index DDL builders and slotted without-indexes context managers compile cleanly.",
    },
    "sqlspec/data_dictionary/dialects/_enterprise.py": {
        "classification": "hard_block",
        "reason": "Cross-module enterprise data-dictionary base stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/postgres/config.py": {
        "classification": "compile_now",
        "reason": "Shared Postgres JSON type helper for ADBC-as-Postgres, asyncpg, psqlpy, and psycopg dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/postgres/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/sqlite/config.py": {
        "classification": "compile_now",
        "reason": "Shared SQLite JSON and feature-list helpers for sqlite, aiosqlite, and ADBC-as-SQLite dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/sqlite/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/mysql/config.py": {
        "classification": "compile_now",
        "reason": "Shared MySQL JSON type helper for mysqlconnector, pymysql, aiomysql, asyncmy, and ADBC-as-MySQL dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/mysql/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/mariadb/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/cockroachdb/config.py": {
        "classification": "compile_now",
        "reason": "Shared CockroachDB JSON type helper for cockroach_asyncpg, cockroach_psycopg, and ADBC-as-Cockroach dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/cockroachdb/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/db2/config.py": {
        "classification": "compile_now",
        "reason": "Db2 data-dictionary dialect configuration and feature helpers compile with the dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/db2/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/duckdb/config.py": {
        "classification": "compile_now",
        "reason": "DuckDB data-dictionary dialect configuration is in the compiled dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/duckdb/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/mssql/config.py": {
        "classification": "compile_now",
        "reason": "Shared SQL Server version, feature, and JSON helpers compile with the dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/mssql/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/oracle/config.py": {
        "classification": "compile_now",
        "reason": "Shared Oracle version, JSON, feature, and table-list helpers for oracledb sync and async dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/oracle/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/spanner/config.py": {
        "classification": "compile_now",
        "reason": "Spanner data-dictionary dialect configuration is in the compiled dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/spanner/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/sqlanywhere/config.py": {
        "classification": "compile_now",
        "reason": "SQL Anywhere data-dictionary dialect configuration and feature helpers compile with the dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/sqlanywhere/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/databricks/config.py": {
        "classification": "compile_now",
        "reason": "Shared Databricks Unity Catalog configuration, identifier quoting, and SHOW/DESCRIBE parsers.",
    },
    "sqlspec/data_dictionary/dialects/databricks/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/snowflake/config.py": {
        "classification": "compile_now",
        "reason": "Shared native and ADBC Snowflake catalog configuration and SHOW KEYS parsers.",
    },
    "sqlspec/data_dictionary/dialects/snowflake/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/sybase/config.py": {
        "classification": "compile_now",
        "reason": "Sybase ASE data-dictionary dialect configuration and feature helpers compile with the dialect surface.",
    },
    "sqlspec/data_dictionary/dialects/sybase/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/data_dictionary/dialects/bigquery/config.py": {
        "classification": "compile_now",
        "reason": "Shared BigQuery INFORMATION_SCHEMA formatting helpers for native BigQuery and ADBC-as-BigQuery dictionaries.",
    },
    "sqlspec/data_dictionary/dialects/bigquery/dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data-dictionary inheritance stays interpreted to avoid mypyc segfaults.",
    },
    "sqlspec/dialects/postgres/_generators.py": {
        "classification": "compile_now",
        "reason": "Postgres extension generator hooks compile with sqlglot[c] and patch the compiled base generator directly.",
    },
    "sqlspec/dialects/postgres/_operators.py": {
        "classification": "compile_now",
        "reason": "Postgres extension operator registry is pure token/expression dispatch used by compiled custom dialects.",
    },
    "sqlspec/dialects/postgres/_paradedb.py": {
        "classification": "hard_block",
        "reason": "SQLGlot subclass/registration module fails native class import under mypyc; compiled helpers stay in _generators/_operators.",
    },
    "sqlspec/dialects/postgres/_pg_textsearch.py": {
        "classification": "hard_block",
        "reason": "SQLGlot subclass/registration module fails native class import under mypyc; compiled helpers stay in _generators/_operators.",
    },
    "sqlspec/dialects/postgres/_pgvector.py": {
        "classification": "hard_block",
        "reason": "SQLGlot tokenizer/dialect subclass module fails native class import under mypyc; compiled helpers stay in _generators/_operators.",
    },
    "sqlspec/dialects/spanner/_expressions.py": {
        "classification": "keep_interpreted",
        "reason": "Spanner SQLGlot AST expression builders remain interpreted alongside the dialect subclasses.",
    },
    "sqlspec/dialects/spanner/_generators.py": {
        "classification": "compile_now",
        "reason": "Spanner SQL rendering helpers compile with the custom Spanner dialect surface.",
    },
    "sqlspec/dialects/spanner/_parsers.py": {
        "classification": "compile_now",
        "reason": "Spanner PROPERTY_PARSERS entries compile as explicit-argument callables.",
    },
    "sqlspec/dialects/spanner/_spangres.py": {
        "classification": "hard_block",
        "reason": "SQLGlot subclass/registration module fails native class import under mypyc; compiled helpers stay in _generators.",
    },
    "sqlspec/dialects/spanner/_spanner.py": {
        "classification": "hard_block",
        "reason": "SQLGlot tokenizer/dialect subclass module fails native class import under mypyc; compiled render helpers stay in _generators.",
    },
    "sqlspec/dialects/db2/_generators.py": {
        "classification": "compile_now",
        "reason": "Db2 render handlers compiled as explicit-argument callables; the DB2 dialect layers them onto a per-instance generator dispatch.",
    },
    "sqlspec/dialects/db2/_parsers.py": {"classification": "compile_now", "reason": "Db2 AST normalisation helpers."},
    "sqlspec/dialects/db2/_transforms.py": {"classification": "compile_now", "reason": "Db2 render helper functions."},
    "sqlspec/dialects/sybase/_generators.py": {
        "classification": "compile_now",
        "reason": "Sybase and SQL Anywhere render handlers compile as explicit-argument callables with per-instance generator dispatch.",
    },
    "sqlspec/dialects/sybase/_parsers.py": {
        "classification": "compile_now",
        "reason": "Sybase and SQL Anywhere AST normalisation helpers.",
    },
    "sqlspec/dialects/sybase/_transforms.py": {
        "classification": "compile_now",
        "reason": "Sybase and SQL Anywhere render helper functions.",
    },
    "sqlspec/extensions/events/_buffer.py": {
        "classification": "compile_now",
        "reason": "Typed event message buffer helper has no optional runtime imports.",
    },
    "sqlspec/extensions/events/_models.py": {
        "classification": "compile_now",
        "reason": "EventMessage has concrete datetime annotations and slot dataclass layout compatible with mypyc.",
    },
    "sqlspec/extensions/events/_hints.py": {
        "classification": "compile_now",
        "reason": "Event runtime hint resolution is pure adapter-name/default selection logic.",
    },
    "sqlspec/extensions/events/_names.py": {
        "classification": "compile_now",
        "reason": "Event channel and table validators are pure regex checks shared by compiled queue code.",
    },
    "sqlspec/extensions/events/_payload.py": {
        "classification": "compile_now",
        "reason": "Event JSON payload encode/decode helpers are typed and independent of optional native backends.",
    },
    "sqlspec/extensions/events/_queue.py": {
        "classification": "compile_now",
        "reason": "Table-backed queue class flags use ClassVar and concrete queue classes are final.",
    },
    "sqlspec/extensions/events/_channel.py": {
        "classification": "compile_now",
        "reason": "Event channel iteration now uses explicit iterator classes and passes compiled-wheel channel smoke.",
    },
    "sqlspec/extensions/events/_postgres.py": {
        "classification": "keep_interpreted",
        "reason": "Shared PostgreSQL event backend and listener helpers remain interpreted because adapter backends subclass them.",
    },
    "sqlspec/extensions/events/_store.py": {
        "classification": "keep_interpreted",
        "reason": "Base event queue store remains interpreted because adapter-specific event stores subclass it.",
    },
    "sqlspec/extensions/adk/_table_utils.py": {
        "classification": "compile_now",
        "reason": "Pure ADK table schema validation helper has no optional ADK runtime import.",
    },
    "sqlspec/extensions/adk/_types.py": {
        "classification": "compile_now",
        "reason": "ADK session/event record TypedDict definitions have no optional ADK runtime import.",
    },
    "sqlspec/extensions/adk/memory/_types.py": {
        "classification": "compile_now",
        "reason": "ADK memory record TypedDict definition has no optional ADK runtime import.",
    },
    "sqlspec/extensions/adk/artifact/_types.py": {
        "classification": "compile_now",
        "reason": "ADK artifact record TypedDict definition has no optional ADK runtime import.",
    },
    "sqlspec/extensions/adk/converters.py": {
        "classification": "keep_interpreted",
        "reason": "Imports Google ADK models at module import time and keeps Pydantic model reconstruction interpreted.",
    },
    "sqlspec/extensions/_web_common.py": {
        "classification": "compile_now",
        "reason": "Framework-free extension state, status-code, lazy-begin, and tenant helpers shared across all web frameworks.",
    },
    "sqlspec/extensions/_filter_providers.py": {
        "classification": "compile_now",
        "reason": "Shared compiled filter provider factory helpers for FastAPI and Litestar.",
    },
    "sqlspec/extensions/starlette/_state.py": {
        "classification": "compile_now",
        "reason": "Unquoted Starlette extension state dataclass compiles without framework imports.",
    },
    "sqlspec/extensions/starlette/_utils.py": {
        "classification": "compile_now",
        "reason": "Per-request Starlette session and tenant helpers compile without top-level framework imports.",
    },
    "sqlspec/extensions/flask/_state.py": {
        "classification": "compile_now",
        "reason": "Unquoted Flask extension state dataclass compiles without framework imports.",
    },
    "sqlspec/extensions/flask/_utils.py": {
        "classification": "compile_now",
        "reason": "Per-request Flask session and tenant helpers compile without top-level framework imports.",
    },
    "sqlspec/extensions/flask/_portal.py": {
        "classification": "compile_now",
        "reason": "Slotted blocking portal session view compiles without top-level Flask imports.",
    },
    "sqlspec/extensions/litestar/_utils.py": {
        "classification": "compile_now",
        "reason": "Per-request Litestar ASGI scope state and session lease helpers compile without runtime framework imports.",
    },
    "sqlspec/extensions/sanic/_state.py": {
        "classification": "compile_now",
        "reason": "Unquoted Sanic extension state dataclass compiles without framework imports.",
    },
    "sqlspec/extensions/sanic/_utils.py": {
        "classification": "compile_now",
        "reason": "Per-request Sanic session and tenant helpers compile without top-level framework imports.",
    },
    "sqlspec/extensions/fastapi/providers.py": {
        "classification": "compile_now",
        "reason": (
            "FastAPI filter provider construction and dynamic signature assembly are admitted through compiled-wheel smoke."
        ),
    },
    "sqlspec/extensions/litestar/providers.py": {
        "classification": "compile_now",
        "reason": (
            "Litestar filter provider construction and dynamic signature assembly are admitted through compiled-wheel smoke."
        ),
    },
    "sqlspec/extensions/prometheus/__init__.py": {
        "classification": "keep_interpreted",
        "reason": "Prometheus package init stays a thin re-export surface while the observer implementation compiles.",
    },
    "sqlspec/extensions/prometheus/_observer.py": {
        "classification": "compile_now",
        "reason": (
            "Prometheus observer implementation stays behind ensure_prometheus() and is admitted through compiled-wheel smoke."
        ),
    },
    "sqlspec/migrations/checksum.py": {
        "classification": "compile_now",
        "reason": "Content-only migration checksum tokenizer and section canonicalizer compile with the migration runtime.",
    },
    "sqlspec/migrations/commands.py": {
        "classification": "keep_interpreted",
        "reason": "CLI command surface keeps dynamic imports and rich-click behavior interpreted.",
    },
    "sqlspec/migrations/runner.py": {
        "classification": "compile_now",
        "reason": "Migration runtime is compiled while command dispatch remains excluded.",
    },
    "sqlspec/observability/_formatting.py": {
        "classification": "compile_now",
        "reason": "Logging Formatter subclass compiles with the same boundary as compiled utility formatters.",
    },
    "sqlspec/core/_pagination.py": {
        "classification": "keep_interpreted",
        "reason": "Litestar OpenAPI requires class annotations that mypyc strips from dataclass pagination models.",
    },
    "sqlspec/adapters/sqlite/pool.py": {
        "classification": "compile_now",
        "reason": "Pool runtime compiles without adapter driver exception-handler subclasses.",
    },
    "sqlspec/adapters/sqlanywhere/core.py": {
        "classification": "compile_now",
        "reason": "SQL Anywhere parameter normalization, row collection, and exception mapping helpers compile with the adapter core surface.",
    },
    "sqlspec/adapters/snowflake/core.py": {
        "classification": "compile_now",
        "reason": "Snowflake connection normalization and parameter helpers compile with the adapter core surface.",
    },
    "sqlspec/adapters/snowflake/pool.py": {
        "classification": "compile_now",
        "reason": "Snowflake bounded synchronous connection pool runtime.",
    },
    "sqlspec/adapters/snowflake/type_converter.py": {
        "classification": "compile_now",
        "reason": "Snowflake parameter and result conversion helpers.",
    },
    "sqlspec/adapters/snowflake/driver.py": {
        "classification": "compile_now",
        "reason": "Snowflake driver compiles cleanly with allow_interpreted_subclasses=True and deferred pyarrow helpers.",
    },
    "sqlspec/adapters/snowflake/config.py": {
        "classification": "helper_split_first",
        "reason": "Snowflake configuration retains interpreted lifecycle and factory methods.",
    },
    "sqlspec/adapters/databricks/core.py": {
        "classification": "compile_now",
        "reason": "Databricks connection normalization, parameter, and exception mapping helpers compile with the adapter core surface.",
    },
    "sqlspec/adapters/databricks/pool.py": {
        "classification": "compile_now",
        "reason": "Databricks bounded synchronous connection pool runtime.",
    },
    "sqlspec/adapters/databricks/type_converter.py": {
        "classification": "compile_now",
        "reason": "Databricks parameter and result conversion helpers.",
    },
    "sqlspec/adapters/databricks/driver.py": {
        "classification": "compile_now",
        "reason": "Databricks driver compiles cleanly with allow_interpreted_subclasses=True and deferred pyarrow helpers.",
    },
    "sqlspec/adapters/databricks/config.py": {
        "classification": "helper_split_first",
        "reason": "Databricks configuration retains interpreted lifecycle and factory methods.",
    },
    "sqlspec/adapters/databricks/data_dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data dictionary inheritance stays interpreted.",
    },
    "sqlspec/adapters/databricks/migrations.py": {
        "classification": "compile_now",
        "reason": "Databricks single-inheritance migration tracker compiles with allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/snowflake/data_dictionary.py": {
        "classification": "hard_block",
        "reason": "Cross-module data dictionary inheritance stays interpreted.",
    },
    "sqlspec/adapters/snowflake/migrations.py": {
        "classification": "compile_now",
        "reason": "Snowflake single-inheritance migration tracker compiles with allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/teradata/migrations.py": {
        "classification": "compile_now",
        "reason": "Teradata single-inheritance migration tracker compiles with allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/db2/migrations.py": {
        "classification": "compile_now",
        "reason": "Db2 migration trackers compile with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/mssql_python/migrations.py": {
        "classification": "compile_now",
        "reason": "mssql-python migration tracker compiles with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/oracledb/migrations.py": {
        "classification": "compile_now",
        "reason": "Oracle migration trackers compile with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/pydrda/migrations.py": {
        "classification": "compile_now",
        "reason": "PyDRDA migration trackers compile with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/pymssql/migrations.py": {
        "classification": "compile_now",
        "reason": "pymssql migration tracker compiles with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/sqlanywhere/migrations.py": {
        "classification": "compile_now",
        "reason": "SQL Anywhere migration tracker compiles with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/sybase/migrations.py": {
        "classification": "compile_now",
        "reason": "Sybase ASE migration tracker compiles with @trait mixin and allow_interpreted_subclasses=True.",
    },
    "sqlspec/adapters/pg8000/adk/_sql.py": {
        "classification": "compile_now",
        "reason": "pg8000 ADK DDL and query builders compile after splitting Pg8000ADKConfig TypedDict into _typing.py.",
    },
    "sqlspec/adapters/pydrda/adk/_sql.py": {
        "classification": "compile_now",
        "reason": "PyDRDA ADK DDL and query builders compile cleanly without interpreted base classes.",
    },
    "sqlspec/extensions/adk/_config_utils.py": {
        "classification": "compile_now",
        "reason": "ADK extension configuration normalization helpers compile cleanly.",
    },
    "sqlspec/extensions/adk/maintenance.py": {
        "classification": "compile_now",
        "reason": "ADK retention and maintenance helpers compile cleanly.",
    },
    "sqlspec/extensions/adk/migrations/reconcile.py": {
        "classification": "compile_now",
        "reason": "ADK extension migration reconciliation compiles using slice reversal to avoid mypyc reversed(list[Any]) bug.",
    },
    "sqlspec/extensions/events/migrations/reconcile.py": {
        "classification": "compile_now",
        "reason": "Events extension migration reconciliation compiles cleanly.",
    },
    "sqlspec/extensions/litestar/migrations/reconcile.py": {
        "classification": "compile_now",
        "reason": "Litestar extension migration reconciliation compiles cleanly.",
    },
    "sqlspec/extensions/litestar/tenant.py": {
        "classification": "compile_now",
        "reason": "Litestar per-request tenant helpers compile cleanly.",
    },
    "sqlspec/adapters/sqlanywhere/pool.py": {
        "classification": "compile_now",
        "reason": "SQL Anywhere thread-local pool runtime compiles without adapter driver subclasses.",
    },
    "sqlspec/adapters/sybase/core.py": {
        "classification": "compile_now",
        "reason": "Sybase ASE parameter normalization, percent escaping, row collection, and exception mapping helpers compile with the adapter core surface.",
    },
    "sqlspec/adapters/sybase/pool.py": {
        "classification": "compile_now",
        "reason": "Sybase ASE thread-local pool runtime with TDSVER='5.0' negotiation compiles without adapter driver subclasses.",
    },
    "sqlspec/adapters/aiosqlite/pool.py": {
        "classification": "compile_now",
        "reason": "Async pool runtime compiles without adapter driver exception-handler subclasses.",
    },
    "sqlspec/adapters/sqlite/driver.py": {
        "classification": "compile_now",
        "reason": "SQLite driver compiles cleanly with allow_interpreted_subclasses=True and interpreted subclass overrides.",
    },
    "sqlspec/adapters/aiosqlite/driver.py": {
        "classification": "compile_now",
        "reason": "AIOSQLite driver compiles cleanly with direct submodule imports and awaited exception cleanup outside handlers.",
    },
    "sqlspec/adapters/asyncpg/driver.py": {
        "classification": "compile_now",
        "reason": "AsyncPG driver compiles cleanly with direct submodule imports, slotted savepoints, and awaited cleanup outside handlers.",
    },
    "sqlspec/adapters/pydrda/core.py": {
        "classification": "compile_now",
        "reason": "PyDRDA connection normalization, row collection, and exception mapping helpers compile with the adapter core surface.",
    },
    "sqlspec/adapters/pydrda/pool.py": {
        "classification": "compile_now",
        "reason": "PyDRDA bounded synchronous connection pool runtime compiles without adapter driver subclasses.",
    },
    "sqlspec/adapters/pydrda/type_converter.py": {
        "classification": "compile_now",
        "reason": "PyDRDA parameter and output coercion helpers compile on the hot path.",
    },
    "sqlspec/adapters/pydrda/driver.py": {
        "classification": "compile_now",
        "reason": "PyDRDA sync and async drivers compile cleanly with allow_interpreted_subclasses=True and direct submodule imports.",
    },
    "sqlspec/adapters/pg8000/core.py": {
        "classification": "compile_now",
        "reason": "pg8000 connection normalization, parameter preparation, and error mapping helpers.",
    },
    "sqlspec/adapters/pg8000/pool.py": {
        "classification": "compile_now",
        "reason": "pg8000 bounded synchronous connection pool runtime.",
    },
    "sqlspec/adapters/pg8000/type_converter.py": {
        "classification": "compile_now",
        "reason": "pg8000 parameter and result coercion helpers.",
    },
    "sqlspec/adapters/pg8000/driver.py": {
        "classification": "compile_now",
        "reason": "pg8000 DB-API driver compiles cleanly with allow_interpreted_subclasses=True and direct submodule imports.",
    },
    **{
        f"sqlspec/adapters/{adapter}/tenant.py": {
            "classification": "compile_now",
            "reason": "Tenant strategies and lease subclasses with native SDK and interpreted-subclass coverage.",
        }
        for adapter in (
            "asyncpg",
            "cockroach_asyncpg",
            "db2",
            "cockroach_psycopg",
            "databricks",
            "mssql_python",
            "oracledb",
            "pg8000",
            "psqlpy",
            "psycopg",
            "pydrda",
            "pymssql",
            "snowflake",
        )
    },
    **{
        f"sqlspec/adapters/{adapter}/events/_hub.py": {
            "classification": "compile_now",
            "reason": "Native listener routing and queueing with SDK and shutdown-order coverage.",
        }
        for adapter in ("asyncpg", "oracledb", "psqlpy", "psycopg")
    },
    "sqlspec/adapters/oracledb/events/backend.py": {
        "classification": "keep_interpreted",
        "reason": "Compiled AQ and TxEventQ backends reject interpreted subclasses or their structural listener overrides.",
    },
    **{
        f"sqlspec/adapters/{adapter}/events/backend.py": {
            "classification": "keep_interpreted",
            "reason": "Native backend fields enforce concrete listener hub types and reject structural listeners.",
        }
        for adapter in ("asyncpg", "psqlpy", "psycopg")
    },
    "sqlspec/utils/adapters.py": {
        "classification": "compile_now",
        "reason": "Adapter name and extension store resolution helpers are pure class/MRO/module lookups called by compiled event channel and hint paths.",
    },
    "sqlspec/utils/module_loader.py": {
        "classification": "compile_now",
        "reason": "Optional dependency probing helper compiles cleanly and is called by many import paths.",
    },
    "sqlspec/utils/serializers/_json.py": {
        "classification": "compile_now",
        "reason": "Runtime JSON serializer selection and encode/decode dispatch are hot compiled utility paths.",
    },
    "sqlspec/utils/serializers/_schema.py": {
        "classification": "compile_now",
        "reason": "Schema dump and struct-aware conversion are already compiled and actively optimized.",
    },
    "sqlspec/utils/concurrency/_loops.py": {
        "classification": "compile_now",
        "reason": "Universal lazy event loop backend discovery, GIL quarantine, and asyncio.Runner helpers compile without eager third-party loop imports.",
    },
    "sqlspec/utils/concurrency/_portal.py": {
        "classification": "compile_now",
        "reason": "Thread-safe background event-loop portal provider and singleton manager compile natively.",
    },
    "sqlspec/utils/concurrency/_pool.py": {
        "classification": "compile_now",
        "reason": "Hot async/sync bridge, managed executor pool, loop-sharded resources, and CapacityLimiter compile natively.",
    },
    "sqlspec/utils/concurrency/_tasks.py": {
        "classification": "compile_now",
        "reason": "Native asyncio cleanup shielding and cancellation checkpoint helpers compile natively.",
    },
    "sqlspec/utils/portal.py": {
        "classification": "compile_now",
        "reason": "Compiled compatibility shim re-exporting sqlspec.utils.concurrency._portal.",
    },
    "sqlspec/utils/sync_tools.py": {
        "classification": "compile_now",
        "reason": "Compiled compatibility shim re-exporting sqlspec.utils.concurrency._pool.",
    },
    "sqlspec/utils/env.py": {
        "classification": "compile_now",
        "reason": "Typed environment parsing utility is pure runtime logic and feeds compiled async bridge configuration.",
    },
    "sqlspec/driver/_wire.py": {
        "classification": "compile_now",
        "reason": "Big-endian binary row frame encoder using optional librt.strings and centralized JSON serialization on the bulk-copy hot path.",
    },
    "sqlspec/utils/schema/_attrs.py": {
        "classification": "compile_now",
        "reason": "Attrs schema coercion and conversion helpers compiled on the schema transformation path.",
    },
    "sqlspec/utils/schema/_coercers.py": {
        "classification": "compile_now",
        "reason": "Scalar coercers and dict key transformation helpers are compiled on the hot schema conversion path.",
    },
    "sqlspec/utils/schema/_dataclass.py": {
        "classification": "compile_now",
        "reason": "Dataclass schema coercion and conversion helpers compiled on the schema transformation path.",
    },
    "sqlspec/utils/schema/_hydration.py": {
        "classification": "compile_now",
        "reason": "Unified multi-library tuple hydrator compiled on the row-to-model hot path.",
    },
    "sqlspec/utils/schema/_msgspec.py": {
        "classification": "compile_now",
        "reason": "Msgspec Struct schema coercion and conversion helpers compiled on the schema transformation path.",
    },
    "sqlspec/utils/schema/_numpy.py": {
        "classification": "compile_now",
        "reason": "NumPy array conversion helpers compiled with deferred optional numpy import.",
    },
    "sqlspec/utils/schema/_pydantic.py": {
        "classification": "compile_now",
        "reason": "Pydantic model schema coercion and conversion helpers compiled on the schema transformation path.",
    },
    "sqlspec/extensions/litestar/_tenant_resolution.py": {
        "classification": "compile_now",
        "reason": "Per-request tenant resolution is pure scope and mapping traversal with no Litestar runtime imports.",
    },
    "sqlspec/utils/tenant/_context.py": {
        "classification": "compile_now",
        "reason": "Tenant payload validation, context scopes, and ASGI binding run on every tenant acquisition.",
    },
    "sqlspec/core/tenant/_mssql.py": {
        "classification": "compile_now",
        "reason": "Typed SQL Server batch generation and result validation are shared by both tenant strategies.",
    },
    "sqlspec/core/tenant/_postgres.py": {
        "classification": "compile_now",
        "reason": "Shared PostgreSQL-family batch construction and validation with interpreted subclass support.",
    },
    "sqlspec/storage/backends/base.py": {
        "classification": "compile_now",
        "reason": "Storage backend base classes and async iterator adapters are in the compiled include set.",
    },
    "sqlspec/storage/backends/fsspec.py": {
        "classification": "compile_now",
        "reason": "Backend imports no vendor module at import time and is admitted through installed-wheel import smoke.",
    },
    "sqlspec/storage/backends/local.py": {
        "classification": "compile_now",
        "reason": "Local backend has no vendor import at import time and is admitted through storage tests and installed-wheel smoke.",
    },
    "sqlspec/storage/backends/obstore.py": {
        "classification": "compile_now",
        "reason": "Backend defers obstore imports until construction and is admitted through installed-wheel import smoke.",
    },
    "sqlspec/driver/_wire_arrow.py": {
        "classification": "hard_block",
        "reason": "Direct PyArrow and NumPy framing boundary for PostgreSQL COPY BINARY.",
    },
    "sqlspec/utils/arrow_helpers.py": {
        "classification": "hard_block",
        "reason": "Direct PyArrow boundary with historical mypyc segfault risk.",
    },
}

PRESERVED_EXCLUSIONS: frozenset[str] = frozenset({
    "sqlspec/dialects/postgres/_paradedb.py",
    "sqlspec/dialects/postgres/_pg_textsearch.py",
    "sqlspec/dialects/postgres/_pgvector.py",
    "sqlspec/dialects/spanner/_expressions.py",
    "sqlspec/dialects/spanner/_spangres.py",
    "sqlspec/dialects/spanner/_spanner.py",
    "sqlspec/driver/_wire_arrow.py",
    "sqlspec/utils/arrow_helpers.py",
    "sqlspec/storage/_arrow_payload.py",
    "sqlspec/storage/_arrow_stream.py",
    "sqlspec/adapters/**/data_dictionary.py",
    "sqlspec/data_dictionary/dialects/_enterprise.py",
    "sqlspec/data_dictionary/dialects/**/dictionary.py",
    "sqlspec/migrations/commands.py",
    "sqlspec/extensions/events/_postgres.py",
    "sqlspec/extensions/events/_store.py",
    "sqlspec/extensions/adk/converters.py",
    "sqlspec/config.py",
    "sqlspec/core/_pagination.py",
})


def load_mypyc_patterns(root: Path) -> tuple[list[str], list[str]]:
    """Load mypyc include/exclude glob patterns from pyproject.toml."""

    config = tomllib.loads((root / "pyproject.toml").read_text())
    mypyc_config = config["tool"]["hatch"]["build"]["targets"]["wheel"]["hooks"]["mypyc"]
    return list(mypyc_config["include"]), list(mypyc_config["exclude"])


def list_sqlspec_modules(root: Path) -> list[str]:
    """Return all Python module paths under sqlspec/."""

    return sorted(str(path.relative_to(root)).replace("\\", "/") for path in (root / "sqlspec").rglob("*.py"))


def classify_module(module_path: str, include_patterns: list[str], exclude_patterns: list[str]) -> str:
    """Return whether a module is currently compiled or interpreted."""

    included = any(_matches_hatch_glob(module_path, pattern) for pattern in include_patterns)
    excluded = any(_matches_hatch_glob(module_path, pattern) for pattern in exclude_patterns)
    return "compiled" if included and not excluded else "interpreted"


def classify_surface(status: str, classification: str | None = None) -> str:
    """Return the planning surface for an inventory entry."""
    if status == "compiled":
        return "compiled"
    if classification == "hard_block":
        return "hard_block"
    if classification == "keep_interpreted":
        return "keep_interpreted"
    if classification in CANDIDATE_CLASSIFICATIONS:
        return "candidate"
    return "interpreted"


def build_inventory(root: Path | None = None) -> dict[str, Any]:
    """Build the current module inventory and hot-surface classification."""

    project_root = root or Path(__file__).resolve().parents[2]
    include_patterns, exclude_patterns = load_mypyc_patterns(project_root)
    modules = list_sqlspec_modules(project_root)
    module_set = set(modules)

    compiled: list[str] = []
    interpreted: list[str] = []
    surfaces: dict[str, list[str]] = {surface: [] for surface in SURFACE_ORDER}
    for module in modules:
        status = classify_module(module, include_patterns, exclude_patterns)
        hot_details = HOT_SURFACE_CLASSIFICATIONS.get(module)
        surface = classify_surface(status, hot_details["classification"] if hot_details else None)
        surfaces[surface].append(module)
        if status == "compiled":
            compiled.append(module)
        else:
            interpreted.append(module)

    hot_surfaces: dict[str, dict[str, str]] = {}
    for module_path, details in HOT_SURFACE_CLASSIFICATIONS.items():
        if module_path not in module_set:
            continue
        status = classify_module(module_path, include_patterns, exclude_patterns)
        hot_surfaces[module_path] = {
            "surface": classify_surface(status, details["classification"]),
            "status": status,
            "classification": details["classification"],
            "reason": details["reason"],
        }

    adapter_configs = sorted(
        module for module in modules if module.startswith("sqlspec/adapters/") and module.endswith("/config.py")
    )
    adapter_cores = sorted(
        module for module in modules if module.startswith("sqlspec/adapters/") and module.endswith("/core.py")
    )
    adapter_drivers = sorted(
        module for module in modules if module.startswith("sqlspec/adapters/") and module.endswith("/driver.py")
    )
    adapter_pools = sorted(
        module for module in modules if module.startswith("sqlspec/adapters/") and module.endswith("/pool.py")
    )

    return {
        "summary": {
            "compiled_count": len(compiled),
            "interpreted_count": len(interpreted),
            "total_modules": len(modules),
        },
        "surface_counts": {surface: len(surfaces[surface]) for surface in sorted(surfaces)},
        "surfaces": {surface: surfaces[surface] for surface in sorted(surfaces)},
        "compiled_modules": compiled,
        "interpreted_modules": interpreted,
        "adapter_config_shells": {
            "count": len(adapter_configs),
            "modules": adapter_configs,
            "status": "interpreted",
            "classification": "helper_split_first",
        },
        "adapter_core_helpers": {
            "count": len(adapter_cores),
            "modules": adapter_cores,
            "status": "compiled",
            "classification": "compile_now",
        },
        "adapter_driver_shells": {
            "count": len(adapter_drivers),
            "modules": adapter_drivers,
            "status": "compiled",
            "classification": "compile_now",
            "reason": "All 27 adapter driver shells compile directly with single inheritance, allow_interpreted_subclasses=True, and direct submodule imports.",
        },
        "adapter_pool_runtimes": {
            "count": len(adapter_pools),
            "modules": adapter_pools,
            "status": "compiled",
            "classification": "compile_now",
        },
        "preserved_exclusions": sorted(pattern for pattern in exclude_patterns if pattern in PRESERVED_EXCLUSIONS),
        "hot_surfaces": hot_surfaces,
    }


def validate_inventory(root: Path | None = None) -> list[str]:
    """Validate that hot-surface classifications and preserved exclusions match pyproject.toml."""
    project_root = root or Path(__file__).resolve().parents[2]
    include_patterns, exclude_patterns = load_mypyc_patterns(project_root)
    module_set = set(list_sqlspec_modules(project_root))
    exclude_set = set(exclude_patterns)
    errors: list[str] = []

    for module_path, details in sorted(HOT_SURFACE_CLASSIFICATIONS.items()):
        if module_path not in module_set:
            errors.append(f"hot surface module does not exist: {module_path}")
            continue
        status = classify_module(module_path, include_patterns, exclude_patterns)
        classification = details["classification"]
        if classification == "compile_now" and status != "compiled":
            errors.append(f"hot surface marked compile_now is not compiled: {module_path}")
        elif classification != "compile_now" and status == "compiled":
            errors.append(f"hot surface marked {classification} is compiled: {module_path}")

    errors.extend(
        f"preserved exclusion missing from pyproject.toml: {pattern}"
        for pattern in sorted(PRESERVED_EXCLUSIONS - exclude_set)
    )
    return errors


def format_markdown(inventory: dict[str, Any]) -> str:
    """Format inventory output as markdown."""
    summary = inventory["summary"]
    surface_counts = inventory["surface_counts"]
    lines = [
        "# mypyc Inventory",
        "",
        f"Compiled modules: {summary['compiled_count']}",
        f"Interpreted modules: {summary['interpreted_count']}",
        f"Total Python modules: {summary['total_modules']}",
        "",
        "## Surface Counts",
        "",
        "| Surface | Count |",
        "|---|---:|",
    ]
    lines.extend(f"| {surface} | {surface_counts[surface]} |" for surface in sorted(surface_counts))

    lines.extend([
        "",
        "## Hot Surfaces",
        "",
        "| Module | Surface | Status | Classification | Reason |",
        "|---|---|---|---|---|",
    ])
    for module_path, details in sorted(inventory["hot_surfaces"].items()):
        lines.append(
            f"| `{module_path}` | {details['surface']} | {details['status']} | "
            f"{details['classification']} | {details['reason']} |"
        )

    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the mypyc inventory CLI."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--format",
        choices=("json", "markdown"),
        default="json",
        help="Output format. JSON is stable for downstream tooling.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Project root containing pyproject.toml and sqlspec/.",
    )
    parser.add_argument(
        "--check", action="store_true", help="Verify that hot surfaces and preserved exclusions match pyproject.toml."
    )
    args = parser.parse_args(argv)

    if args.check:
        errors = validate_inventory(args.root)
        if errors:
            for error in errors:
                sys.stderr.write(f"{error}\n")
            return 1

    inventory = build_inventory(args.root)
    if args.format == "markdown":
        sys.stdout.write(format_markdown(inventory))
        sys.stdout.write("\n")
    else:
        json.dump(inventory, sys.stdout, indent=2, sort_keys=True)
        sys.stdout.write("\n")
    return 0


def _matches_hatch_glob(module_path: str, pattern: str) -> bool:
    """Return whether a module matches hatch-style recursive glob semantics."""
    if fnmatch(module_path, pattern):
        return True
    return "**/" in pattern and fnmatch(module_path, pattern.replace("**/", ""))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
