# Starlette Integration

`sqlspec.extensions.starlette` provides `SQLSpecPlugin` for Starlette (`>= 1.10.0`), managing database connection pools in Starlette's lifespan and attaching request-scoped driver sessions to `request.state`.

## Installation

=== "uv"

    ```bash
    uv add "sqlspec[starlette]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[starlette]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[starlette]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[starlette]"
    ```

## Basic Setup

Pass a single database config, a sequence of configs, or a `SQLSpec` registry to `SQLSpecPlugin(config, app)` (or call `db_plugin.init_app(app)`), and retrieve the session in route handlers via `await db_plugin.get_session_async(request)`:

```{ .python title="docs/examples/frameworks/starlette/basic_setup.py" }
--8<-- "docs/examples/frameworks/starlette/basic_setup.py:example"
```

Request connections are checked out on first access, so routes that never touch the database open none. With an async configuration, `db_plugin.get_session(request)` returns a session that opens the connection on its first awaited call, so `await session.select(...)`, `async for row in session.select_stream(...)`, and `async with session.transaction():` work unchanged; `await db_plugin.get_session_async(request)` opens it immediately. Reading `session.connection` before the first awaited call raises `ImproperConfigurationError`, and `get_connection(request)` returns an async connection only once it is open, so use `await db_plugin.get_connection_async(request)` before that. Autocommit modes commit or roll back by response status only when the request used a connection.

## Multi-Database Setup

Bind multiple async or sync configurations by specifying unique `session_key`, `connection_key`, and `pool_key` values inside `extension_config["starlette"]` (`StarletteConfig`):

```{ .python title="docs/examples/frameworks/starlette/multi_database.py" }
--8<-- "docs/examples/frameworks/starlette/multi_database.py:example"
```

## Tenant-Aware Requests

With `driver_features={"tenant_strategy": "rls"}` on a supported adapter, Starlette defers checkout until a route verifies membership, calls `set_request_tenant(request, org_id)`, and awaits `db_plugin.get_session_async(request)`; a per-bind `tenant_extractor` can resolve the tenant from the verified ASGI scope instead. See [Starlette Multi-Tenancy](../learn/recipes/multi-tenancy-frameworks.md#starlette) for complete examples and the [Tenant Request Contract](../learn/recipes/multi-tenancy-frameworks.md#one-request-contract) for the rules every framework shares.

## Configuration Options

Configure `commit_mode` inside `extension_config["starlette"]` (`"autocommit"` by default, `"autocommit_include_redirect"` for HTML/HTMX/Inertia.js `302`/`303` redirects, or `"manual"` for explicit `commit()` with automatic rollback of uncommitted work). See the [StarletteConfig options](/reference/extensions/starlette/#configuration-options) for all configuration keys and defaults.

Set `enable_correlation_middleware=False` to stop this plugin from reading request IDs or adding them to response headers.

## Read Replica and Routing Sessions

`db_ext.get_db_replica_session(request, key=...)` returns a reader session. For an async config it is a `DeferredAsyncSession`: the first awaited database call opens the physical connection. Use `await db_ext.get_db_replica_session_async(request, key=...)` when the handler needs an acquired session immediately. The raw helpers are `get_replica_connection` and `get_replica_connection_async`.

`get_db_routing_session` and `get_db_routing_session_async` create an opt-in facade that selects a reader or pins primary as work requires. Pure ASGI middleware scopes the request and closes owned checkouts. Add `SQLSpecRoutingMiddleware` from `sqlspec.utils.routing` to read routing hints and scope primary pins. Tenant identity remains a separate access check. See [Read Replicas](../learn/recipes/read-replicas.md).

## Connection Lifetime

- **Normal responses**: The request connection is committed or rolled back and released after the response is finalized.
- **Streaming responses**: The connection stays held until the body finishes or the client disconnects, so the request session works inside the streaming body.
- **Background work**: A `BackgroundTask` keeps the request connection until it completes, so the task can use the request session.

A session or stream cannot be used after its connection is released; trying to raises `ImproperConfigurationError`.

## Recap

- Pass a config, config list, or `SQLSpec` registry to `SQLSpecPlugin(config, app)` (or `db_plugin.init_app(app)`) and retrieve sessions with `db_plugin.get_session(request)` or `await db_plugin.get_session_async(request)`; connections are checked out on first access.
- Use `set_request_tenant(request, tenant_id)` for deferred tenant leases, or configure `commit_mode`, `tenant_extractor`, multi-database keys, and `sqlcommenter` middleware in `extension_config["starlette"]`.
- See the [Starlette Extension Reference](/reference/extensions/starlette/) for `SQLSpecPlugin`, `set_request_tenant`, and `StarletteConfig` details.
