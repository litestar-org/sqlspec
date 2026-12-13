# Flask Integration

`sqlspec.extensions.flask` provides `SQLSpecPlugin` for Flask applications, managing synchronous (and portal-bridged asynchronous) connection pools across Flask's application factory lifecycle (`init_app`), caching request-scoped sessions on `flask.g`, and finalizing transactions in `teardown_appcontext`. A request connection is checked out the first time `plugin.get_session()` or `plugin.get_connection()` asks for it, so views that never touch the database open none.

## Installation

=== "uv"

    ```bash
    uv add "sqlspec[flask]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[flask]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[flask]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[flask]"
    ```

## Application Factory Setup

Pass a single database configuration, a sequence of configurations, or a `SQLSpec` registry to `SQLSpecPlugin(...)`, initialize it inside your `create_app` factory with `plugin.init_app(app)` (or `SQLSpecPlugin(config, app)`), and retrieve the active request session via `plugin.get_session()`:

```{ .python title="docs/examples/frameworks/flask/basic_setup.py" }
--8<-- "docs/examples/frameworks/flask/basic_setup.py:example"
```

Calling `plugin.get_session()` multiple times within the same HTTP request returns the same `flask.g`-cached driver session. With an async configuration, `plugin.get_session()` returns a blocking session whose calls (`session.select(...)`, `for row in session.select_stream(...)`, `with session.transaction():`) run on the plugin's portal event loop, so views use it without `await`.

## Multi-Database Binds

Configure distinct `session_key` and optional `connection_key` values under `extension_config["flask"]` (`FlaskConfig`; when `connection_key` is omitted, SQLSpec derives an internal `flask.g` key automatically from `session_key`) and pass the key to `plugin.get_session("<key>")`:

```{ .python title="docs/examples/frameworks/flask/multi_database.py" }
--8<-- "docs/examples/frameworks/flask/multi_database.py:example"
```

## Tenant-Aware Requests

With `driver_features={"tenant_strategy": "rls"}` on a supported adapter, Flask defers checkout until a view or `before_request` hook verifies membership, calls `set_request_tenant(org_id)`, and calls `plugin.get_session()`; a synchronous per-bind `tenant_extractor` can resolve the tenant from `g.user` instead. See [Flask Multi-Tenancy](../learn/recipes/multi-tenancy-frameworks.md#flask) for complete examples and the [Tenant Request Contract](../learn/recipes/multi-tenancy-frameworks.md#one-request-contract) for the rules every framework shares.

## Configuration Options

Configure `commit_mode` inside `extension_config["flask"]` (`"autocommit"` by default, `"autocommit_include_redirect"` for HTML/HTMX/Inertia.js `302`/`303` redirects, or `"manual"` for explicit `commit()` with automatic rollback of uncommitted work). See the [FlaskConfig options](/reference/extensions/flask/#configuration-options) for all configuration keys and defaults.

Set `enable_correlation_middleware=False` to stop this plugin from reading request IDs or adding them to response headers.

## Read Replica Sessions and Portal Context

`db_ext.get_db_replica_session(key=...)` uses the selected reader on first database use. `get_replica_connection(key=...)` exposes its physical connection after checkout. `get_db_routing_session(key=...)` supplies the opt-in routing facade. A bind key or config instance selects the database.

For an async adapter, Flask runs these calls through `PortalProvider`. Tenant and routing payloads copy into that work. Writes merge their primary pin back to the request; a portal timeout pins conservatively before it raises if completion is uncertain. Each request still owns cleanup. Use explicit worker scopes outside HTTP requests. See [Replica Operations](../learn/recipes/read-replicas-operations.md) for lag and failure behavior.

## Connection Lifetime

- **Normal responses**: The request connection is committed or rolled back and released when the request context tears down after the response.
- **Streaming responses**: A streamed response keeps the connection until its generator finishes, so the generator can use the request session.
- **Background work**: Threads or tasks that outlive the request run after the connection is released. Open a new session with `config.provide_session()` in the worker.

A session or stream cannot be used after its connection is released; trying to raises `ImproperConfigurationError`.

## Recap

- Initialize `SQLSpecPlugin` with `plugin.init_app(app)` and access request-scoped sessions via `plugin.get_session()`.
- Configure `commit_mode` and multi-database `session_key` names in `extension_config["flask"]`.
- See the [Flask Extension Reference](/reference/extensions/flask/) for `SQLSpecPlugin` and `FlaskConfig` signatures.
