# FastAPI Integration

`sqlspec.extensions.fastapi` provides `SQLSpecPlugin` for FastAPI (`>= 0.162.0`), wiring database connection pools into FastAPI's lifespan context manager and exposing `Depends(...)` callables for request-scoped driver sessions, connections, and declarative query filters.

## Installation

=== "uv"

    ```bash
    uv add "sqlspec[fastapi]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[fastapi]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[fastapi]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[fastapi]"
    ```

## Basic Setup and Session Injection

Pass a single database configuration, a sequence of configurations, or a `SQLSpec` registry to `SQLSpecPlugin(..., app)` and inject the session into route handlers using `Depends(db_ext.provide_session())`:

```{ .python title="docs/examples/frameworks/fastapi/basic_setup.py" }
--8<-- "docs/examples/frameworks/fastapi/basic_setup.py:example"
```

`SQLSpecPlugin` automatically opens configured connection pools when FastAPI starts and closes them when the application shuts down. A request connection is checked out the first time a dependency such as `Depends(db_plugin.provide_session())` resolves it, so routes that never touch the database open none, and autocommit modes commit or roll back by response status only when the request used a connection.

## Multi-Database Configuration

Pass multiple synchronous or asynchronous configurations with distinct `session_key`, `connection_key`, and `pool_key` names under `extension_config["fastapi"]`, then pass the key (or `bind_key`) to `db_plugin.provide_session("<key>")`:

```{ .python title="docs/examples/frameworks/fastapi/multi_database.py" }
--8<-- "docs/examples/frameworks/fastapi/multi_database.py:example"
```

## Transaction Commit Modes and Options

Configure `extension_config["fastapi"]` (`FastAPIConfig`, which inherits from `StarletteConfig`) per database bind; when `"fastapi"` is omitted, `extension_config["starlette"]` is inherited automatically (passing both with differing values raises `ImproperConfigurationError`):

| Commit Mode | Commits On | Rolls Back On | Best For |
| --- | --- | --- | --- |
| `"autocommit"` (default) | Clean HTTP `200`–`299` responses | HTTP `>= 300` responses (`3xx`, `4xx`, `5xx`), raised exceptions, or cancellation | JSON REST APIs where every `2xx` handler mutates state |
| `"autocommit_include_redirect"` | Clean HTTP `200`–`399` responses | HTTP `>= 400` responses, raised exceptions, or cancellation | HTML, HTMX, and Inertia.js form handlers that commit and return `302` / `303` redirects |
| `"manual"` | Explicit `session.commit()` calls only | Uncommitted handler work on clean return, raised exceptions, or cancellation | Explicit service-layer transaction boundaries |

See the [FastAPIConfig options](/reference/extensions/fastapi/#configuration-options) for all configuration keys and defaults.

Set `enable_correlation_middleware=False` to stop this plugin from reading request IDs or adding them to response headers.

## Tenant-Aware Requests

With `driver_features={"tenant_strategy": "rls"}` on a supported adapter, an authorization dependency verifies membership and calls `set_request_tenant(request, org_id)`, and `Depends(db_ext.provide_session())` checks out the tenant connection only when a route resolves it. See [FastAPI Multi-Tenancy](../learn/recipes/multi-tenancy-frameworks.md#fastapi) for single-database, separate auth database, and upfront extractor examples, and the [Tenant Request Contract](../learn/recipes/multi-tenancy-frameworks.md#one-request-contract) for the rules every framework shares.

## Declarative Filter Dependencies

Use `db_ext.provide_filters(FilterConfig(...))` (or `from sqlspec.extensions.fastapi import FilterConfig, provide_filters`) to generate typed FastAPI `Depends` callables that parse query parameters directly into `StatementFilter` lists (`LimitOffsetFilter`, `CursorFilter` returning `HTTP 422` on malformed cursor tokens, `OrderByFilter`, `SearchFilter`, `BeforeAfterFilter`, and `InCollectionFilter`). Application-wide `pagination_cursor_secret`, `pagination_cursor_ttl`, and `pagination_cursor_encrypted` configured via `FastAPIConfig`, `SQLSpecPlugin(...)`, or `SQLSPEC_PAGINATION_CURSOR_SECRET` / `SECRET_KEY` environment variables are inherited by both `db_ext.provide_filters(...)` and standalone `provide_filters(...)` with per-endpoint signing keys. A cursor secret is required: cursor requests raise `ImproperConfigurationError` when none resolves. Tokens are bound to the request tenant of every tenant-enabled configuration, so a token from one tenant is rejected for another. Search filters escape `%`, `_`, and `/` by default; set `search_escape_wildcards=False` in `FilterConfig` to opt out:

```python
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI
from sqlspec.adapters.asyncpg import AsyncpgDriver
from sqlspec.core import FilterTypes
from sqlspec.extensions.fastapi import FilterConfig, SQLSpecPlugin, provide_filters

user_filters = provide_filters(
    FilterConfig(
        id_filter=UUID,
        sort_field={"created_at", "name"},
        pagination_type="cursor",
        pagination_cursor_keys="id",
        pagination_size=25,
        search="name,email",
        search_ignore_case=True,
    )
)


def register_user_routes(app: FastAPI, db_ext: SQLSpecPlugin) -> None:
    @app.get("/users")
    async def list_users(
        db: Annotated[AsyncpgDriver, Depends(db_ext.provide_session())],
        filters: Annotated[list[FilterTypes], Depends(user_filters)],
    ) -> list[dict[str, Any]]:
        return await db.select(
            "SELECT id, name, email, created_at FROM users", *filters
        )
```

## Read Replica and Routing Dependencies

Use `Depends(db_ext.provide_replica_session())` for a reader dependency. The typed factories are `provide_async_replica_session` and `provide_sync_replica_session`. Raw connections use `provide_replica_connection`, `provide_async_replica_connection`, or `provide_sync_replica_connection`. `key=` selects a registered bind or config. `provide_routing_session()` supplies the lazy routing facade when a handler needs reads and writes.

Add `app.add_middleware(SQLSpecRoutingMiddleware)` for request routing scopes and header/cookie hints. The middleware is exported from `sqlspec.utils.routing`. Read sessions keep the same tenant checks and lazy physical checkout as ordinary sessions. See [Read Replicas](../learn/recipes/read-replicas.md) for topology setup.

## Connection Lifetime

- **Normal responses**: The request connection is committed or rolled back and released after the response is finalized.
- **Streaming responses**: The connection stays held until the body finishes or the client disconnects, so the request session works inside a `StreamingResponse` body.
- **Background work**: A `BackgroundTask` keeps the request connection until it completes, so the task can use the request session.

A session or stream cannot be used after its connection is released; trying to raises `ImproperConfigurationError`.

## Recap

- Instantiate `db_ext = SQLSpecPlugin(config, app)` (passing a single config, a list of configs, or a `SQLSpec` registry) to bind pool lifecycles and request sessions to FastAPI.
- Use `Depends(db_ext.provide_session())` for single-database routes, `Depends(db_ext.provide_session("key"))` for multi-database setups, `set_request_tenant(request, tenant_id)` in auth dependencies for deferred tenant leases, and `Depends(db_ext.provide_filters(FilterConfig(...)))` for declarative query filters.
- See the [FastAPI Extension Reference](/reference/extensions/fastapi/) for `SQLSpecPlugin`, `FastAPIConfig`, `set_request_tenant`, and `provide_filters` signatures.
