# Tenant Request Contract and Framework Guides

Bind every request connection to a tenant the authenticated caller is authorized to access. Start with the non-superuser role and row-level security (RLS) policy in [Multi-Tenancy](multi-tenancy.md). Request parameters, session keys, and headers let an authenticated user select among verified memberships; they never grant access on their own.

<figure class="sqlspec-diagram">
  <img src="../../assets/diagrams/request-tenant-lifecycle-light.svg#only-light" alt="SQLSpec request tenant resolution and lease lifecycle" loading="lazy" />
  <img src="../../assets/diagrams/request-tenant-lifecycle-dark.svg#only-dark" alt="SQLSpec request tenant resolution and lease lifecycle" loading="lazy" />
</figure>

## One Request Contract

Litestar, FastAPI, Starlette, Flask, and Sanic share the same request contract once a registered configuration enables `driver_features["tenant_strategy"]`. Without one, the plugin installs no tenant handling and adds no per-request overhead.

- **Lazy resolution**: At request start the plugin binds a lazy resolver; it does not run your extractor or auth lookup yet. The tenant resolves on first use of a lease, `provide_session()`, `SQLSpec*Service(config=...)`, or `TenantContext.get()` / `TenantContext.require()`, once per database configuration. Use `await TenantContext.get_async()` when your extractor is asynchronous.
- **Precedence** (highest first):
    1. `provide_session(tenant=...)` or `provide_session(bypass_tenant=True)`.
    2. A `TenantContext.scope(...)` or `TenantContext.bypass()` entered inside the handler.
    3. Route resolution: `@tenant_bypass` (or Litestar `opt={"tenant_bypass": True}`), the request receipt from `set_request_tenant(...)`, the configured `tenant_extractor`, and, on Litestar, verified auth resolution.
    4. An ambient `TenantContext` scope bound outside the request, such as `SQLSpecTenantMiddleware` in front of the app.
- **No tenant**: Returning `None` from an extractor only skips that source. If nothing resolves on a non-bypassed route, the request fails closed with HTTP `401` (unauthenticated) or `403` (no authorized tenant) instead of `500`. Scripts and workers outside a request still raise `TenantContextError`.
- **Streaming and background work**: Pending resolutions finish before the final response message, so streaming bodies and background tasks keep their request tenant without reading request state after response completion.
- **Configuration**: `tenant_extractor` requires `tenant_strategy` on the same configuration.
- **Sync accessors on async configs**: `plugin.get_session(request)` (or Litestar's `plugin.provide_db_session(key, state, scope)`) returns a session that acquires under the request tenant on its first awaited call. Flask's `plugin.get_session()` blocks on the plugin's portal instead.
- **Outer middleware order**: Register outer tenant hooks or ASGI middleware before the SQLSpec plugin so they count as ambient; sources running after the plugin's hook behave like handler scopes.

Mark public routes with `tenant_bypass`, exported by every framework extension:

```python
from sqlspec.extensions.starlette import tenant_bypass


@tenant_bypass
async def health(request):
    ...
```

## Installation

Install the extra for your [framework integration](../../integrations/index.md) and your chosen [database adapter](../../databases/index.md). The examples below use PostgreSQL with `asyncpg` or `psycopg`. Tenant strategies are supported on all `13` tenant-capable adapters: `asyncpg`, `cockroach_asyncpg`, `cockroach_psycopg`, `databricks`, `db2`, `mssql_python`, `oracledb`, `pg8000`, `psqlpy`, `psycopg`, `pydrda`, `pymssql`, and `snowflake`.

## Account Tables and User Lookup SQL

Authentication runs before a request selects a tenant, while a configuration with `tenant_strategy="rls"` refuses unlabeled checkouts. Keep account and membership tables in the same PostgreSQL database (without a tenant RLS filter on lookup tables, or with a dedicated login policy) or in a separate authentication database.

For a single PostgreSQL database using the `tenant_app` role from [Multi-Tenancy](multi-tenancy.md), create shared lookup tables alongside `public.projects`:

```sql
CREATE TABLE public.users (
    id text PRIMARY KEY,
    email text UNIQUE NOT NULL,
    password_hash text NOT NULL,
    default_org text
);

CREATE TABLE public.user_org_memberships (
    user_id text NOT NULL REFERENCES public.users (id) ON DELETE CASCADE,
    org_id text NOT NULL,
    role text NOT NULL DEFAULT 'member',
    PRIMARY KEY (user_id, org_id)
);

GRANT SELECT ON public.users, public.user_org_memberships TO tenant_app;
```

- **Single database**: Query caller identity and memberships (`LEFT JOIN ... GROUP BY` with `array_remove(array_agg(m.org_id), NULL)`) through `config.provide_session(bypass_tenant=True)`. Bypass skips tenant checkout setup while keeping database privileges and RLS policies on tenant tables active.
- **Separate auth database**: Query the auth configuration directly; it has no `tenant_strategy` and needs no bypass.

## Upfront Tenant Extractors

When authentication middleware runs before SQLSpec and already verified the caller, attach `tenant_extractor` under `extension_config["<framework>"]` instead of calling `set_request_tenant(...)` in every route. The extractor returns a `TenantContextPayload`, string, UUID, or `None`, and runs on first use at most once per configuration per request.

| Framework | Extractor argument | Async extractors |
| --- | --- | --- |
| Litestar | ASGI scope | Supported |
| FastAPI | ASGI scope | Supported |
| Starlette | ASGI scope | Supported |
| Flask | Flask request, or no argument | Rejected |
| Sanic | Sanic request | Supported |

- **Trust only verified state**: Read the authenticated user stored by middleware (`scope["user"]`, `g.user`, `request.ctx.user`) and return a selector only when it matches a verified membership. Never trust raw headers or path parameters directly.
- **Return `None` when absent**: Resolution falls back to the ambient scope and fails with `401` or `403` if nothing resolves.
- **Independent per configuration**: Each configuration evaluates its own extractor, so auth and tenant configs coexist cleanly in one plugin.
- **Receipts first**: An explicit `set_request_tenant(...)` receipt for a configuration overrides its extractor.

## Bare ASGI Applications

Outside a framework plugin, wrap any ASGI app in `SQLSpecTenantMiddleware(app, extractor=...)` to bind `TenantContext` for each HTTP and WebSocket call. It restores the caller's context on exit, errors, and cancellation, and supplies the ambient scope when placed in front of a framework plugin.

```python
from typing import Any

from sqlspec.utils.tenant import SQLSpecTenantMiddleware


async def inner_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    ...


def verified_tenant(scope: dict[str, Any]) -> str | None:
    user = scope.get("user")
    if user is None:
        return None
    selected = getattr(user, "default_org", None)
    return selected if selected in getattr(user, "org_ids", ()) else None


app = SQLSpecTenantMiddleware(inner_app, extractor=verified_tenant)
```

`sqlspec.extensions.litestar`, `sqlspec.extensions.starlette`, and `sqlspec.extensions.fastapi` also re-export `SQLSpecTenantMiddleware`.

## Request Lifetime and Streaming Semantics

Each lease snapshots its `TenantContextPayload`, isolating auth and tenant binds across commit, rollback, and checkin. Framework lease lifetimes differ as follows:

| Framework | Lease lifetime during streaming & background work | Notes |
| --- | --- | --- |
| Starlette & FastAPI | Held open through `StreamingResponse` and `BackgroundTask` | Sessions opened with `config.provide_session()` inherit the request tenant |
| Litestar & Flask | Released when the stream starts or ends; request tenant stays active | Litestar opens `config.provide_session()` in `Stream`/`BackgroundTask`; Flask wraps generators in `stream_with_context` |
| Sanic | Held after `request.respond()` until the handler returns | `http.lifecycle.complete` rolls back open work (`psycopg` and `cockroach_psycopg` commit clean exits) |

For detached workers that outlive the HTTP response, never pass a request session; pass the verified `tenant_id` and open `config.provide_session(tenant=tenant_id)` in the worker (see [Tenant Operations](multi-tenancy-operations.md)).

## Framework Guides

<span id="how-litestar-resolves-the-tenant"></span>
<span id="single-database-jwt-flow"></span>
<span id="separate-auth-and-tenant-databases"></span>
<span id="litestar-security-integration"></span>
<span id="how-fastapi-resolves-the-tenant"></span>
<span id="single-database-example"></span>
<span id="how-starlette-resolves-the-tenant"></span>
<span id="how-flask-resolves-the-tenant"></span>
<span id="how-sanic-resolves-the-tenant"></span>
<span id="upfront-extractor"></span>
<span id="public-and-bypass-routes"></span>
<span id="streaming-and-background-tasks"></span>
<span id="sync-and-async-accessors"></span>

=== "Litestar"

    **How Litestar resolves the tenant**

    Litestar tries five sources in order per tenant configuration:

    1. Route bypass (`opt={"tenant_bypass": True}` or `@tenant_bypass`).
    2. Receipt from `set_request_tenant(connection, tenant_id)` (pass `key=` to target one bind).
    3. Configured `tenant_extractor` in `extension_config["litestar"]`.
    4. Verified path, session, or header selector checked against the user's memberships, falling back to `tenant_user_attr` or a sole membership.
    5. Ambient `TenantContext` bound by outer middleware.

    Out-of-scope selectors fail closed with `403`. Configure selector keys once on `SQLSpecPlugin`; `require_tenant()` and injected `db_session`/`db_connection` inherit them from `app.state.sqlspec`:

    ```{ .python title="docs/examples/extensions/litestar/tenant_resolution.py" }
    --8<-- "docs/examples/extensions/litestar/tenant_resolution.py:example"
    ```

    The runnable example uses in-memory SQLite to demonstrate `require_tenant()` validation; tenant RLS checkout activates once you configure a tenant-enabled adapter such as `AsyncpgConfig(driver_features={"tenant_strategy": "rls"})`.

    - **Single-database JWT flow**: Pass `AsyncpgConfig` to `SQLSpecPlugin(config)` and query `public.users` and `public.user_org_memberships` inside `retrieve_user_handler` via `config.provide_session(bypass_tenant=True)`. `require_tenant()` can guard a single route or an entire `Controller`; injecting `db_session` or `db_connection` also enforces `401`/`403` on HTTP (`4001`/`4003` on WebSockets).
    - **Separate auth and tenant databases**: Pass `SQLSpecPlugin([auth_config, tenant_config])` and `stores={"sessions": AsyncpgStore(config=auth_config)}`. `SessionAuth` and membership queries read `auth_config` without bypass while `tenant_config` enforces RLS.
    - **Litestar Security integration**: Register `SecurityPlugin` alongside `SQLSpecPlugin` with no `on_app_init` hooks. SQLSpec merges `AuthorizationSnapshot.tenant_ids` and non-empty `tenant_roles`, clamps allowed tenants by intersection against `CredentialRestrictions(tenant_ids=...)`, and discovers `tenant_parameter` from `requires_tenant` / `requires_tenant_role` guards (including nested `requires_all_of` / `requires_any_of`).
    - **Upfront extractor**: Set sync or async `tenant_extractor` in `extension_config["litestar"]` (receives the ASGI scope) to override automatic path/session/header selectors.
    - **Public and bypass routes**: Decorate public DB-reading handlers with `@tenant_bypass` or set `opt={"tenant_bypass": True}` so `Controller`-level `require_tenant()` skips tenant session setup while keeping RLS active.
    - **Streaming and background tasks**: Litestar releases the request connection when `Stream` starts while keeping the resolved tenant active, so open a fresh `config.provide_session()` inside `Stream` bodies and `BackgroundTask` callables.
    - **Sync and async accessors**: DI provides `db_session` and `db_connection` lazily for sync and async configs. Outside DI, call `await plugin.provide_db_session_async(key, state, scope)` or `plugin.provide_db_session_sync(key, state, scope)` (`provide_db_session` on async configs acquires on the first awaited call).

=== "FastAPI"

    **How FastAPI resolves the tenant**

    FastAPI verifies membership inside an authorization dependency (`Depends(authorize_org)`), records the tenant with `set_request_tenant(request, org_id)` (pass `key=` when multiple configs are registered), and defers checkout until `Depends(db_ext.provide_session())` resolves. Endpoints like `/health`, `/login`, and `/docs` that do not request a session never check out a connection.

    ```{ .python title="docs/examples/frameworks/fastapi/tenant_setup.py" }
    --8<-- "docs/examples/frameworks/fastapi/tenant_setup.py:example"
    ```

    The runnable example uses in-memory SQLite to show multi-bind authorization and `set_request_tenant(..., key="tenant_db")`; tenant isolation activates with a tenant-enabled adapter such as `AsyncpgConfig(driver_features={"tenant_strategy": "rls"})`.

    - **Single-database flow**: Inside `authorize_org`, query `public.user_org_memberships` via `config.provide_session(bypass_tenant=True)`, raise `HTTPException(401)` / `HTTPException(403)` on failure, call `set_request_tenant(request, org_id)`, and inject `Depends(db_ext.provide_session())`.
    - **Upfront extractor**: Set sync or async `tenant_extractor` in `extension_config["fastapi"]` (receives the ASGI scope; `set_request_tenant(...)` receipts still take precedence).
    - **Public and bypass routes**: Decorate public DB-reading routes with `@tenant_bypass` from `sqlspec.extensions.fastapi` to skip tenant session setup while keeping RLS active.
    - **Streaming and background tasks**: FastAPI holds the request lease open through `StreamingResponse` bodies and response `BackgroundTask` execution; sessions opened inside them with `config.provide_session()` inherit the request tenant.
    - **Sync and async accessors**: `Depends(db_ext.provide_session())` works for both sync and async configs. Outside DI, `db_ext.get_session(request)` acquires on the first awaited call (reading `session.connection` beforehand raises `ImproperConfigurationError`); use `await db_ext.get_session_async(request)` or `await db_ext.get_connection_async(request)` for immediate acquisition.

=== "Starlette"

    **How Starlette resolves the tenant**

    Starlette defers connection acquisition until a route requests a session. The route or auth middleware verifies membership and calls `set_request_tenant(request, org_id)` (with `key=` for multiple binds), then awaits `db_plugin.get_session_async(request)`:

    ```python
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from sqlspec.adapters.asyncpg import AsyncpgConfig
    from sqlspec.extensions.starlette import SQLSpecPlugin, set_request_tenant

    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://tenant_app@localhost/app"},
        driver_features={"tenant_strategy": "rls"},
        extension_config={"starlette": {"commit_mode": "autocommit"}},
    )


    async def list_projects(request: Request) -> JSONResponse:
        user = request.scope.get("user")
        if user is None:
            return JSONResponse({"detail": "Unauthorized"}, status_code=401)
        org_id = request.path_params["org_id"]
        async with config.provide_session(bypass_tenant=True) as lookup:
            allowed = await lookup.select_one_or_none(
                "SELECT 1 FROM public.user_org_memberships "
                "WHERE user_id = :uid AND org_id = :org",
                uid=user.id,
                org=org_id,
            )
        if allowed is None:
            return JSONResponse({"detail": "Forbidden"}, status_code=403)
        set_request_tenant(request, org_id)
        session = await db_plugin.get_session_async(request)
        rows = await session.select("SELECT id, name FROM public.projects")
        return JSONResponse(rows)


    app = Starlette(routes=[Route("/orgs/{org_id}/projects", list_projects)])
    db_plugin = SQLSpecPlugin(config, app)
    ```

    - **Upfront extractor**: Set sync or async `tenant_extractor` in `extension_config["starlette"]` (receives the ASGI scope).
    - **Public and bypass routes**: Decorate public DB-reading handlers with `@tenant_bypass` from `sqlspec.extensions.starlette`.
    - **Streaming and background tasks**: Starlette holds the request lease open through `StreamingResponse` bodies and `BackgroundTask` completion.
    - **Sync and async accessors**: `db_plugin.get_session(request)` acquires on the first awaited call (reading `session.connection` early raises `ImproperConfigurationError`); use `await db_plugin.get_session_async(request)` or `await db_plugin.get_connection_async(request)` to open immediately (`get_connection(request)` returns an async connection only once open).

=== "Flask"

    **How Flask resolves the tenant**

    Flask defers checkout until `plugin.get_session()` or `plugin.get_connection()`. A view or `@app.before_request` hook verifies membership and calls `set_request_tenant(org_id)` (no request argument; stored on `flask.g`, with optional `key=`), and `teardown_appcontext` closes the lease before restoring any outer scope:

    ```python
    from typing import Any

    from flask import Flask, abort, g, jsonify

    from sqlspec.adapters.psycopg import PsycopgSyncConfig
    from sqlspec.extensions.flask import SQLSpecPlugin, set_request_tenant

    config = PsycopgSyncConfig(
        connection_config={"conninfo": "postgresql://tenant_app@localhost/app"},
        driver_features={"tenant_strategy": "rls"},
        extension_config={"flask": {"commit_mode": "autocommit"}},
    )
    plugin = SQLSpecPlugin(config)
    app = Flask(__name__)
    plugin.init_app(app)


    @app.get("/orgs/<org_id>/projects")
    def list_projects(org_id: str) -> Any:
        user = getattr(g, "user", None)
        if user is None:
            abort(401)
        with config.provide_session(bypass_tenant=True) as lookup:
            allowed = lookup.select_one_or_none(
                "SELECT 1 FROM public.user_org_memberships "
                "WHERE user_id = :uid AND org_id = :org",
                uid=user.id,
                org=org_id,
            )
        if allowed is None:
            abort(403)
        set_request_tenant(org_id)
        session = plugin.get_session()
        return jsonify(session.select("SELECT id, name FROM public.projects"))
    ```

    - **Upfront extractor**: Set `extension_config["flask"]["tenant_extractor"]` (receives the Flask request or zero arguments). Extractors **must be synchronous**; async extractors are rejected.
    - **Public and bypass routes**: Decorate public DB-reading views with `@tenant_bypass` from `sqlspec.extensions.flask`.
    - **Streaming and background tasks**: Wrap streaming generators in `stream_with_context` so SQLSpec rebinds the request tenant; background threads must pass `tenant_id` and open `config.provide_session(tenant=tenant_id)`.
    - **Sync and async accessors**: `plugin.get_session()` and `plugin.get_connection()` serve sync adapters directly and async adapters through SQLSpec's blocking portal, forwarding the captured tenant payload.

=== "Sanic"

    **How Sanic resolves the tenant**

    Sanic defers connection acquisition until `await db_plugin.get_session_async(request)` or `get_session(request)`. Request middleware or the route verifies `request.ctx.user` and calls `set_request_tenant(request, org_id)` (with `key=` for multiple binds):

    ```python
    from typing import Any

    from sanic import Sanic, json
    from sanic.exceptions import Forbidden, Unauthorized

    from sqlspec.adapters.asyncpg import AsyncpgConfig
    from sqlspec.extensions.sanic import SQLSpecPlugin, set_request_tenant

    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://tenant_app@localhost/app"},
        driver_features={"tenant_strategy": "rls"},
        extension_config={"sanic": {"commit_mode": "autocommit"}},
    )
    db_plugin = SQLSpecPlugin(config)
    app = Sanic("projects")
    db_plugin.init_app(app)


    @app.get("/orgs/<org_id:str>/projects")
    async def list_projects(request: Any, org_id: str) -> Any:
        user = getattr(request.ctx, "user", None)
        if user is None:
            raise Unauthorized("Authentication required")
        async with config.provide_session(bypass_tenant=True) as lookup:
            allowed = await lookup.select_one_or_none(
                "SELECT 1 FROM public.user_org_memberships "
                "WHERE user_id = :uid AND org_id = :org",
                uid=user.id,
                org=org_id,
            )
        if allowed is None:
            raise Forbidden("Forbidden organization")
        set_request_tenant(request, org_id)
        session = await db_plugin.get_session_async(request)
        return json(await session.select("SELECT id, name FROM public.projects"))
    ```

    - **Upfront extractor**: Set sync or async `tenant_extractor` in `extension_config["sanic"]` (receives the Sanic request).
    - **Public and bypass routes**: Decorate public DB-reading handlers with `@tenant_bypass` from `sqlspec.extensions.sanic`.
    - **Streaming and background tasks**: Response cleanup and `http.lifecycle.complete` exit open tenant leases. Most adapters roll back open transactions on cleanup (even in `"manual"` mode), whereas `psycopg` and `cockroach_psycopg` commit a clean exit, so commit explicitly or set `commit_mode="autocommit"`. Streaming handlers keep the request lease open after `request.respond()` until the handler returns.
    - **Sync and async accessors**: `db_plugin.get_session(request)` acquires on the first awaited call (reading `session.connection` early raises `ImproperConfigurationError`); use `await db_plugin.get_session_async(request)` or `await db_plugin.get_connection_async(request)` to open immediately.
