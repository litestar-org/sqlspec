# Litestar Integration

`sqlspec.extensions.litestar` provides `SQLSpecPlugin`, wiring SQLSpec connection pools into Litestar's application lifespan, registering request-scoped session and connection dependencies, mounting `litestar db` / `litestar database` and `litestar sessions delete-expired` CLI commands, providing declarative query filter dependencies, and supplying server-side Litestar `Store` and `ChannelsBackend` implementations across supported database adapters.

## Installation

SQLSpec supports `litestar>=2.25.0` and Litestar 3. Install the `litestar` extra to use the plugin, and add the `cli` extra (`click` only) if you use the `litestar db` or `litestar sessions delete-expired` CLI commands:

=== "uv"

    ```bash
    uv add "sqlspec[litestar]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[litestar]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[litestar]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[litestar]"
    ```

## Plugin Setup and Session Injection

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/request-tenant-lifecycle-light.svg#only-light" alt="Litestar request, tenant lease checkout, commit mode, and pool release lifecycle" loading="lazy" />
  <img src="../assets/diagrams/request-tenant-lifecycle-dark.svg#only-dark" alt="Litestar request, tenant lease checkout, commit mode, and pool release lifecycle" loading="lazy" />
</figure>

Pass a single database configuration, a sequence of configurations, or a `SQLSpec` registry to `SQLSpecPlugin` and register it in `Litestar(plugins=[...])`:

```python
--8<-- "docs/examples/extensions/litestar/plugin_setup.py:example"
```

By default, a single configuration registers `db_session`, `db_connection`, and `db_pool` in Litestar's dependency graph, and `plugin.get_config()` returns that configuration. Override `session_key`, `connection_key`, or `pool_key` inside `extension_config["litestar"]` to customize parameter names.

<span id="configuration-options"></span>
Configure `extension_config["litestar"]` (`LitestarConfig`) per database configuration; see the [LitestarConfig options](/reference/extensions/litestar/#sqlspec.config.LitestarConfig) for all keys and defaults.

**Middleware and plugin ordering**: Litestar runs `InitPlugin.on_app_init` hooks in list order, and `SQLSpecPlugin` installs its middleware directly as `ASGIMiddleware` instances:

- `CorrelationMiddleware`, `SQLCommenterMiddleware`, and `ConnectionCleanupMiddleware` are prepended before existing application middleware.
- `SQLSpecTenantRequestMiddleware` is appended after application middleware when a database configuration enables `tenant_strategy`.
- When pairing `ServerSideSessionConfig` backed by a `BaseSQLSpecStore` with `SQLSpecPlugin`, pass `middleware=[session_config.middleware]` to `Litestar(...)` or list `SQLSpecPlugin` after any plugin that registers `SessionMiddleware`. This places `ConnectionCleanupMiddleware` outside `SessionMiddleware` so session writes share the request transaction. A startup check logs a warning if the order is reversed.
- If you pass your own `CorrelationMiddleware(headers=...)` instance in `Litestar(middleware=[...])`, `SQLSpecPlugin` keeps it and skips installing a duplicate.
- Registering multiple `SQLSpecPlugin` instances merges their cleanup targets into a fresh `ConnectionCleanupMiddleware` instance and deduplicates `SQLCommenterMiddleware`.

`CorrelationMiddleware` and `ConnectionCleanupMiddleware` subclass `ASGIMiddleware` directly and no longer accept an `app` argument in `__init__`. Pass instances directly in `Litestar(middleware=[...])` instead of wrapping them in `DefineMiddleware`.

## Multi-Database Dependency Keys

When an application connects to multiple databases (for example, a transactional primary database and a read-heavy analytics database), pass the list of configurations to `SQLSpecPlugin([...])` with a distinct `bind_key` and `session_key` on each configuration:

```python
--8<-- "docs/examples/extensions/litestar/dependency_keys.py:example"
```

## On-Demand Session and Connection Acquisition

In custom guards, middleware, streaming iterators, or event hooks where standard route dependency injection is not active, `SQLSpecPlugin` exposes direct scope-backed session and connection accessors. `ConnectionCleanupMiddleware` stays outer to application middleware so inner `before_send` hooks evaluate `commit_mode` on `http.response.start` and release non-streaming HTTP responses on the terminal `http.response.body` (`more_body=False`) (or immediately on `http.response.start` if finalization raises), while streaming responses (`more_body=True`, `Stream` responses, or connections acquired after `http.response.start`) defer cleanup to `ConnectionCleanupMiddleware` when the ASGI request completes or cancels. Once released, the request session detaches its underlying connection and raises `ImproperConfigurationError` if accessed after teardown:

- `plugin.provide_db_session(key, state, scope)` and `plugin.provide_db_connection(key, state, scope)` (when the connection already exists in ASGI scope). For an async configuration whose connection is not open yet, `provide_db_session` returns a session that acquires it on the first awaited call, with the same tenant resolution and commit handling as `provide_db_session_async`; `provide_db_connection` raises `ImproperConfigurationError` naming the async accessor.
- `plugin.provide_db_session_sync(key, state, scope)` and `plugin.provide_db_connection_sync(key, state, scope)` (acquires a sync connection on demand if not yet present in `scope`; async configurations behave as `provide_db_session` and `provide_db_connection`).
- `await plugin.provide_db_session_async(key, state, scope)` and `await plugin.provide_db_connection_async(key, state, scope)` (acquires an async connection on demand if not yet present in `scope`).

## Tenant-Aware Requests

With `driver_features={"tenant_strategy": "rls"}` on a supported adapter, injected `db_session` and `db_connection` dependencies and `guards=[require_tenant()]` resolve the request tenant from verified authentication state, using the selector and user attribute names set once in `extension_config["litestar"]`. Mark public routes with `opt={"tenant_bypass": True}`. See [Litestar Multi-Tenancy](../learn/recipes/multi-tenancy-frameworks.md#litestar) for JWT, server-side session, separate auth database, and `litestar-security` examples, and the [Tenant Request Contract](../learn/recipes/multi-tenancy-frameworks.md#one-request-contract) for the rules every framework shares.

### Reader and routing dependencies

A config with replicas exposes `db_replica_session`, `db_replica_connection`, and `replica_pool`. Rename them with `replica_session_key`, `replica_connection_key`, and `replica_pool_key`. Set `routing_session_key` to opt into a routing session. A reader opens on first use. It does not open a primary session first.

For direct access, use `get_db_replica_session(request)` or `provide_db_replica_session` and its `_sync`/`_async` forms. The `provide_db_routing_session*` helpers return routing sessions. Read connection helpers use the same names with `connection` in place of `session`. Pass a config or bind key to choose the database.

Tenant middleware binds the captured `TenantContextPayload` around each physical checkout, including readers. `ConnectionCleanupMiddleware` scopes primary pins and reads stateless hints. Check tenant access in the normal request path. See [Read Replicas](../learn/recipes/read-replicas.md) for fallback and freshness choices.

## Automatic HTTP 404 and 409 Exception Mapping

During `SQLSpecPlugin.on_app_init`, the plugin registers two default exception handlers unless your application already defines custom handlers for those exception types:

- `not_found_error_handler`: Maps `sqlspec.exceptions.NotFoundError` (such as `select_one` returning zero rows) to an HTTP `404 NotFoundException` response.
- `integrity_error_handler`: Maps `sqlspec.exceptions.IntegrityError` (including `UniqueViolationError`, `ForeignKeyViolationError`, and `CheckViolationError`) to an HTTP `409 Conflict` response.

## Transaction Commit Modes

Configure `commit_mode` inside `extension_config["litestar"]` to control how request-scoped sessions finalize when a route handler returns:

| Commit Mode | Commits On | Rolls Back On | Best For |
| --- | --- | --- | --- |
| `"autocommit"` (default) | Clean HTTP `200`–`299` responses | HTTP `>= 300` responses (`3xx`, `4xx`, `5xx`), any raised exception (including mapped `2xx` responses), or cancellation | JSON REST APIs where every `2xx` handler mutates state |
| `"autocommit_include_redirect"` | Clean HTTP `200`–`399` responses | HTTP `>= 400` responses, any raised exception (including mapped `2xx`/`3xx` responses), or cancellation | HTML, HTMX, and Inertia.js form handlers that commit and return `302` / `303` redirects |
| `"manual"` | Explicit `session.commit()` calls only | Uncommitted handler work on clean return, unhandled or mapped exceptions, and request cancellations | Explicit service-layer transaction boundaries |

--8<-- "tools/docs/includes/commit_mode_stepper.html"

```python
--8<-- "docs/examples/frameworks/litestar/commit_modes.py:example"
```

Add `extra_commit_statuses` or `extra_rollback_statuses` in `LitestarConfig` when `"autocommit"` or `"autocommit_include_redirect"` requires custom commit or rollback status overrides.

On `adbc`, `arrow_odbc`, `asyncpg`, `cockroach_asyncpg`, `db2`, `duckdb`, `psqlpy`, `snowflake`, `sybase`, and `teradata`, requests running under `"manual"`, `"autocommit"`, or `"autocommit_include_redirect"` open their transaction lazily on the first write statement rather than issuing an eager `BEGIN` at request start, eliminating extra transaction round trips on read-only handlers.

## Request Failure Handling

Litestar manages request connections across two distinct paths, and both forward exceptions and cancellations to the adapter's connection context exit (`__aexit__`):

- **Injected dependencies (`db_session` / `db_connection`)**: The dependency generator owns the connection context while the route handler executes. If the handler raises `BaseException`, the generator exits the connection context immediately with `(exc_type, exc_val, exc_tb)` before Litestar renders an exception response. When an HTTP handler returns normally before `http.response.start`, the generator hands the open context to ASGI scope so inner `before_send` applies `commit_mode` against the response status and exits the context immediately for non-streaming responses, deferring streaming responses (`Stream`) until the stream completes or cancels in the outer `ConnectionCleanupMiddleware`. If `asyncio.CancelledError` or an error in `after_request`, response serialization, or an exception handler aborts the request before `http.response.start`, `ConnectionCleanupMiddleware` rolls back uncommitted work and exits the context. After finalization, the closed session raises `ImproperConfigurationError` on further queries instead of reading a returned pool connection.
- **On-demand accessors (`provide_db_session_*` / `provide_db_connection_*`)**: Connections live directly in ASGI scope. Whenever a handler or hook raises an exception, Litestar's `after_exception` hook runs `record_request_exception` to store the exception in scope before sending the error response. Both `before_send` (under `autocommit` and `manual` modes) and `ConnectionCleanupMiddleware` check this recorded exception before inspecting HTTP status codes, rolling back uncommitted writes and passing `(exc_type, exc_val, exc_tb)` to `__aexit__`.

Both unhandled exceptions and exceptions mapped to HTTP responses by Litestar `exception_handlers` (such as `HTTPException`, `NotFoundError`, `IntegrityError`, or custom handlers returning `4xx` or `2xx` fallback responses) record the exception via `after_exception` and roll back uncommitted work. By contrast, Starlette, FastAPI, and Flask treat exceptions already converted into responses by inner framework exception handlers as normal responses at the middleware boundary unless status-based rollback applies.

In `"manual"` mode, uncommitted handler writes roll back consistently before releasing the connection back to the pool (only adapters without session-level multi-statement transactions—such as `bigquery` outside explicit session transactions and non-transactional `spanner` snapshots—are outside DB-API session rollback).

In short, the request connection's lifetime depends on the response type:

- **Normal responses**: The request connection is committed or rolled back when the response starts and released after the final body frame.
- **Streaming responses**: The connection stays held until the stream finishes or the client disconnects, so the request session works inside a `Stream` body.
- **Background work**: A background task runs after the connection is released. Open a new session with `config.provide_session()` inside the task.

A session or stream cannot be used after its connection is released; trying to raises `ImproperConfigurationError`.

## Declarative Query Filter Providers

Use `create_filter_dependencies` with `FilterConfig` to generate OpenAPI-documented Litestar dependencies that parse query parameters directly into `StatementFilter` lists (`LimitOffsetFilter`, `OrderByFilter`, `SearchFilter`, `BeforeAfterFilter`, `CursorFilter`, and `InCollectionFilter`):

```python
from datetime import datetime
from typing import Any
from uuid import UUID

from litestar import Litestar, get
from litestar.di import NamedDependency
from litestar.params import SkipValidation

from sqlspec.adapters.asyncpg import AsyncpgDriver
from sqlspec.core import FilterTypes
from sqlspec.extensions.litestar.providers import (
    FilterConfig,
    create_filter_dependencies,
)

user_filters = create_filter_dependencies(
    FilterConfig(
        id_filter=UUID,
        id_field="id",
        sort_field="created_at",
        sort_order="desc",
        pagination_type="limit_offset",
        pagination_size=25,
        pagination_max_size=100,
        search="name,email",
        search_ignore_case=True,
        created_at=True,
        updated_at=True,
    )
)


@get("/users", dependencies=user_filters)
async def list_users(
    db_session: AsyncpgDriver,
    filters: SkipValidation[NamedDependency[list[FilterTypes]]],
) -> list[dict[str, Any]]:
    return await db_session.select(
        "SELECT id, name, email, created_at FROM users", *filters
    )
```

For bidirectional keyset pagination (`CursorPagination`), set `pagination_type="cursor"` and `pagination_cursor_keys="id"` (or pass `CursorKey` specs) on `FilterConfig`; see [Filtering and Pagination](../learn/filtering-and-pagination.md). Configure application-wide cursor signing (`pagination_cursor_secret`), expiration (`pagination_cursor_ttl`), and payload encryption (`pagination_cursor_encrypted`) once via `LitestarConfig` or `SQLSpecPlugin(..., pagination_cursor_secret=..., pagination_cursor_ttl=..., pagination_cursor_encrypted=...)` (falling back to `SQLSPEC_PAGINATION_CURSOR_SECRET` / `SECRET_KEY` environment variables when omitted); `create_filter_dependencies(...)` inherits those settings from application state automatically and derives per-endpoint signing keys without duplicating configuration per controller. A cursor secret is required: cursor requests raise `ImproperConfigurationError` when none resolves. Tokens are bound to the request tenant of every tenant-enabled configuration, so a token from one tenant is rejected for another. Search filters escape `%`, `_`, and `/` by default; set `search_escape_wildcards=False` in `FilterConfig` to opt out.

## Server-Side Session Stores

Supported database adapters export a Litestar `Store` implementation under `sqlspec.adapters.<adapter>.litestar` (for example, `AiosqliteStore`, `AsyncpgStore`, `OracleAsyncStore`, or `SpannerAsyncStore`; see the [Database Capability Matrix](../databases/index.md) for per-adapter store support):

```python
--8<-- "docs/examples/frameworks/litestar/session_stores.py:example"
```

Call `await store.create_table()` during application startup (or configure `session_table=True` in `extension_config["litestar"]`, which auto-includes the `litestar_session` table in migrations) and pass the store to Litestar's `ServerSideSessionConfig` or `stores={"sessions": store}` registry.

While a request holds an open database session for the store's configuration, session writes made by the request itself (including the writes Litestar's session middleware makes when the response starts) run on that session and do not take a second connection, so a one-connection pool cannot deadlock on its own session writes. This holds however the request session is resolved: through `db_session` injection, inside a group of sibling dependencies, or from a sync handler running in a worker thread. No extra configuration is needed.

How the write commits depends on the commit mode:

- **`autocommit` and `autocommit_include_redirect`:** the write joins the request's transaction. It commits with a successful response and rolls back with an error response or an unhandled exception, including on adapters whose connections autocommit by default (such as asyncpg, psqlpy, and DuckDB).
- **`manual`:** if the handler left uncommitted work open, the write joins it and rolls back with it when the request ends. If no transaction is open (for example, because the handler already committed), the store begins its own transaction on the request session and commits the write immediately.

If a request fails after it has released its database session, later session writes from that request are rolled back.

A store call made outside a request, such as from startup code or a CLI command, opens its own short session and commits itself. So do calls from tasks the request spawns (for example, with `asyncio.create_task`), calls made after a successful request has released its session, and stores bound to a different configuration. These writes are independent of the request's outcome. The BigQuery and Spanner stores always open their own session.

SQL Server, Oracle, and Arrow ODBC session stores accept schema-qualified `session_table` names (such as `"auth.litestar_session"`, `"[auth].[litestar_session]"`, or `"APP.litestar_session"`). The schema must already exist.

`session_table` (`True` or a custom table name) is still required to include Litestar session migrations (`migration_mode="reconcile"` is the default). Reconciliation converges the session table on every `litestar db upgrade` or `sqlspec upgrade` without recording new `ext_litestar_*` rows, preserves the table during partial downgrades, and drops it when `downgrade` reaches `base` while honoring `manage_schema` and `create_schema` (see [Migrations](../learn/migrations.md)):

```python
extension_config = {
    "litestar": {
        "session_table": True,
        "migration_mode": "reconcile",
    }
}
```

| Adapter Family | Built-In Adapters | Reconcile Scope and Boundaries |
| --- | --- | --- |
| Embedded, OLTP, and Enterprise | `sqlite`, `aiosqlite`, `asyncpg`, `psycopg`, `psqlpy`, `pg8000`, `cockroach_asyncpg`, `cockroach_psycopg`, `aiomysql`, `asyncmy`, `pymysql`, `mysqlconnector`, `duckdb`, `mssql_python`, `pymssql`, `oracledb`, `db2`, `pydrda`, `sqlanywhere`, `sybase`, `teradata` | Creates missing session tables, adds safe missing nullable or defaulted columns, and converges the companion `expires_at` index (`dbo`-defaulted or schema-qualified on SQL Server and validated schema-qualified on Oracle). |
| Arrow ODBC | `arrow_odbc` (`mssql`, `tsql`, `db2`) | Converges compound primary session and `<table_name>_chunks` tables and their companion expiry and chunk indexes across SQL Server and Db2 targets. |
| Cloud Spanner, BigQuery, and Warehouses | `spanner`, `bigquery`, `databricks`, `snowflake` | Converges `litestar_session` tables and companion expiry indexes (`spanner` TTL/index DDL; `bigquery` nullable-only additive column repair on existing tables, refusing `NOT NULL` or defaulted column additions with `MigrationError`; `databricks` and `snowflake` warehouse session tables without secondary indexes). |
| Multi-backend ADBC | `adbc` | Converges session tables and companion expiry indexes across all ADBC backends with a resolved dialect. ADBC over FlightSQL needs an explicit `statement_config` dialect or `gizmosql_backend`. |

### Litestar Channels Backend

`SQLSpecChannelsBackend` implements Litestar's `ChannelsBackend` on top of `plugin.sqlspec.event_channel(config)`, allowing `ChannelsPlugin` to broadcast WebSocket and SSE messages through PostgreSQL `LISTEN`/`NOTIFY`, hybrid `notify_queue`, Oracle AQ, or portable `poll_queue` tables without a separate Redis broker:

```python
from litestar import Litestar
from litestar.channels import ChannelsPlugin
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.extensions.litestar import SQLSpecChannelsBackend, SQLSpecPlugin

config = AsyncpgConfig(
    connection_config={"dsn": "postgresql://localhost/app"},
    extension_config={"events": {"backend": "notify_queue"}},
)
plugin = SQLSpecPlugin(config)
channels_backend = SQLSpecChannelsBackend(
    plugin.sqlspec.event_channel(config),
    channel_prefix="litestar",
    poll_interval=0.2,
)
app = Litestar(
    plugins=[
        plugin,
        ChannelsPlugin(backend=channels_backend, channels=["notifications"]),
    ]
)
```

`SQLSpecChannelsBackend` leaves `output_queue_capacity` set to `None` (unbounded) by default because `ChannelsPlugin` bounds per-subscriber backlogs separately. Pass a positive integer to cap the internal event queue. Because SQLSpec's event queue targets durable delivery rather than replay, `get_history()` always returns an empty list.

**Litestar CLI Commands**: Install `sqlspec[cli]` (or `click`) to enable the CLI integration. During `SQLSpecPlugin.on_cli_init`, SQLSpec mounts migration commands under `litestar db` (aliased as `litestar database`) and attaches `delete-expired` to Litestar's `sessions` CLI group when that group and its dependencies are available:

```bash
litestar db show-current-revision
litestar db upgrade
litestar sessions delete-expired --verbose
```

## Using an External DI Container

When an application manages dependencies with an external IoC container across HTTP routes, background workers, and CLI entrypoints, combine `disable_di` and `manage_lifespan` in `extension_config["litestar"]` so the plugin and container do not duplicate connection pools or request sessions:

| `disable_di` | `manage_lifespan` | Pool lifespan | Litestar DI and `before_send` | Intended setup |
| --- | --- | --- | --- | --- |
| `False` | `True` (default) | `SQLSpecPlugin` | `SQLSpecPlugin` | Standard Litestar application |
| `True` | `False` (default) | External | External | External container owns pools and sessions; keep CLI, serialization, and exception handlers |
| `True` | `True` | `SQLSpecPlugin` | External | `SQLSpecPlugin` owns one pool in `app.state`; external container opens sessions from it |
| `False` | `False` | External | `SQLSpecPlugin` | Application populates `app.state[pool_key]`; Litestar DI injects sessions |

Create the database config once and share that instance between `SQLSpecPlugin` and the external container so request sessions draw from the single pool managed by Litestar's lifespan:

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import msgspec
from litestar import Controller, Litestar, Request, get

from sqlspec.adapters.asyncpg import AsyncpgConfig, AsyncpgDriver
from sqlspec.extensions.litestar import SQLSpecPlugin


class Account(msgspec.Struct):
    id: int
    name: str


class Container:
    """Example external container opening request sessions from a shared config."""

    def __init__(self, config: AsyncpgConfig) -> None:
        self._config = config

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncpgDriver]:
        async with self._config.provide_session() as driver:
            yield driver


class AccountController(Controller):
    path = "/accounts"

    @get("/{account_id:int}")
    async def get_account(self, account_id: int, request: Request) -> Account:
        container: Container = request.app.state.container
        async with container.session() as driver:
            return await driver.select_one(
                "SELECT id, name FROM accounts WHERE id = :id",
                id=account_id,
                schema_type=Account,
            )


def create_app() -> Litestar:
    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/app"},
        extension_config={
            "litestar": {"disable_di": True, "manage_lifespan": True}
        },
    )
    app = Litestar(
        route_handlers=[AccountController],
        plugins=[SQLSpecPlugin(config)],
    )
    app.state.container = Container(config)
    return app
```

## Recap

- `SQLSpecPlugin` manages pool lifecycles, injects `db_session` / `db_connection` / `db_pool`, maps `NotFoundError` (`404`) and `IntegrityError` (`409`), and registers `litestar db` and `litestar sessions delete-expired` CLI commands automatically.
- Set `commit_mode`, `session_key`, `enable_correlation_middleware`, and `enable_sqlcommenter_middleware` in `extension_config["litestar"]` (`LitestarConfig`).
- When pairing Litestar with an external DI container, set `disable_di=True` and `manage_lifespan=True` (or `manage_lifespan=False` if the container owns the pool) in `extension_config["litestar"]`.
- See the [Litestar Extension Reference](/reference/extensions/litestar/) for `SQLSpecPlugin`, `SQLSpecChannelsBackend`, `LitestarConfig`, and `FilterConfig` signatures.
