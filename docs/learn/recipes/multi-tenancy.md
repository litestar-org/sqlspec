# Multi-Tenancy

Keep each customer's rows in one `projects` table with PostgreSQL row-level security (RLS). SQLSpec sets the tenant when a session opens. It restores the prior settings before the pool reuses that connection. The policy decides which rows the app can read or write.

## Choose an Isolation Model

<figure class="sqlspec-diagram">
  <img src="../../assets/diagrams/request-tenant-lifecycle-light.svg#only-light" alt="SQLSpec request tenant resolution and lease lifecycle" loading="lazy" />
  <img src="../../assets/diagrams/request-tenant-lifecycle-dark.svg#only-dark" alt="SQLSpec request tenant resolution and lease lifecycle" loading="lazy" />
</figure>

| Model | Boundary | SQLSpec configuration |
| --- | --- | --- |
| Shared tables with RLS | A database policy checks each row | `tenant_strategy="rls"` on a shared session pool |
| Schema per tenant | Separate namespaces in one database | A trusted schema resolver or dedicated schema configs |
| Database per tenant | Separate databases and pools | One configuration per `bind_key` |

This guide focuses on shared tables across SQLSpec's 3-page multi-tenancy layout:

- **[Multi-Tenancy](multi-tenancy.md)** (this page): database policies, session leases, and pool settings across all `13` tenant-capable adapters (`asyncpg`, `psycopg`, `psqlpy`, `pg8000`, `cockroach_asyncpg`, `cockroach_psycopg`, `oracledb`, `mssql_python`, `pymssql`, `db2`, `pydrda`, `snowflake`, `databricks`).
- **[Framework Guides](multi-tenancy-frameworks.md)**: the shared request contract and tabbed setup guides for Litestar, FastAPI, Starlette, Flask, and Sanic.
- **[Tenant Operations](multi-tenancy-operations.md)**: worker scopes, explicit bypass, failure cleanup, and per-adapter deployment limits.

## Create the Policy and Application Role

This example requires PostgreSQL and the `asyncpg` extra. Follow the
[asyncpg setup guide](../../databases/postgres/asyncpg.md#installation-quickstart) before continuing.

Use an admin connection to create the role, table, and policy. Set the role's login password through your secret store.

```sql
CREATE ROLE tenant_app LOGIN NOSUPERUSER NOBYPASSRLS;
CREATE TABLE public.projects (
    id integer PRIMARY KEY,
    tenant_id text NOT NULL,
    name text NOT NULL
);
INSERT INTO public.projects VALUES
    (1, 'acme', 'Billing'),
    (2, 'globex', 'Search');
ALTER TABLE public.projects ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.projects FORCE ROW LEVEL SECURITY;
CREATE POLICY project_tenant ON public.projects
    USING (tenant_id = current_setting('app.current_tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.current_tenant_id', true));
GRANT USAGE ON SCHEMA public TO tenant_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.projects TO tenant_app;
```

Connect as `tenant_app`. This role must not own the table or have superuser or `BYPASSRLS` rights. `USING` filters reads; `WITH CHECK` rejects writes for the wrong tenant. A session setting alone does not hide rows.

## Open a Tenant Session

Set `DATABASE_URL` to the app role's DSN, then run:

```python
import asyncio
import os

from sqlspec.adapters.asyncpg import AsyncpgConfig


async def main() -> None:
    config = AsyncpgConfig(
        connection_config={"dsn": os.environ["DATABASE_URL"]},
        driver_features={"tenant_strategy": "rls"},
    )
    try:
        async with config.provide_session(tenant="acme") as session:
            rows = await session.select(
                "SELECT id, name FROM public.projects ORDER BY id"
            )
            assert rows == [{"id": 1, "name": "Billing"}]
    finally:
        await config.close_pool()


asyncio.run(main())
```

- **Authorize first**: Choose a tenant only after verifying the user's access; never trust a raw header. An insert for `globex` inside an `acme` session fails the RLS write check.
- **Fail closed before checkout**: Without an explicit tenant or an active tenant scope, SQLSpec raises `TenantContextError` before taking a pool slot.
- **Bind via `provide_session`**: Sync configs use `with config.provide_session(tenant="acme") as session`. The `tenant` argument accepts a string, UUID, or `TenantContextPayload` with session variables; it requires a configured `tenant_strategy`, snapshots the tenant for the lease, and restores the caller's context on exit, failure, or cancellation.
- **Share scope or bypass**: Wrap multiple sessions in `TenantContext.scope("acme")` (supports `with` and `async with`) so `provide_session()` or `tenant=None` inherits the ambient scope (subsequent scope changes do not alter an already-open lease). Pass `provide_session(bypass_tenant=True)` for a pre-tenant login lookup or health probe.
- **Commit explicitly**: Enabling a tenant strategy does not change commit semantics; call `session.commit()` to persist writes portably.

## Preserve Pool Settings

Tenant mode sets `pooler_mode` to `"session"` when you omit it or pass `None`. It rejects `"transaction"`, `"statement"`, and `"auto"`. The lease needs the same server connection for its whole lifetime.

At checkout, one PostgreSQL query saves the old settings and sets the tenant. At checkin, one query restores those settings and checks the result. The strategy changes only keys it owns.

Prefer startup `server_settings` inside `connection_config` for connection-wide PostgreSQL defaults; PostgreSQL applies them at connection startup and retains them across `asyncpg` pool resets with zero per-checkout SQL:

```python
config = AsyncpgConfig(
    connection_config={
        "dsn": os.environ["DATABASE_URL"],
        "server_settings": {
            "TimeZone": "UTC",
            "statement_timeout": "5000",
            "search_path": "public",
        },
    },
    driver_features={"tenant_strategy": "rls"},
)
```

- **Pure codec hooks (`on_connection_create`)**: Default `driver_features["tenant_session_baseline"]` to `{}` automatically because they introduce no lasting server GUCs.
- **Dynamic `init` / `setup` hooks**: Reserve `driver_features["tenant_session_baseline"]` for settings introduced dynamically inside `init` or `setup` pool hooks that `asyncpg`'s `RESET ALL` clears on release (`{}` when they set no lasting GUCs).
- **Consistent baseline values**: Any key in `tenant_session_baseline` must match the value configured for that same key in `server_settings`. See the [asyncpg reference](../../reference/adapters/asyncpg.md) for details.

## Transaction-Mode Pooler Alternative

For a transaction-mode pooler, omit `tenant_strategy`. Set the tenant inside each transaction:

```python
async with config.provide_session() as session:
    await session.begin()
    try:
        await session.execute(
            "SELECT set_config('app.current_tenant_id', :tenant_id, true)",
            tenant_id="acme",
        )
        rows = await session.select("SELECT id, name FROM public.projects")
        await session.commit()
    except BaseException:
        await session.rollback()
        raise
```

The final `true` limits the setting to that transaction. A commit or rollback clears it. Set it again in the next transaction. Keep the same app role and RLS policy.

## Schema and Database Alternatives

- **Schema per tenant**: For PostgreSQL schemas, pass `AsyncpgRLSStrategy(schema_resolver=...)`. This trusted function maps the tenant payload to a schema matching `[a-z_][a-z0-9_]*`. SQLSpec quotes the identifier and restores the prior `search_path`; never pass raw request input as a schema name. For Oracle or Db2, use a dedicated pool with a fixed schema.
- **Database per tenant**: Give each tenant its own config and `bind_key` on `SQLSpec`. Verify authorization before selecting the config; each config owns an isolated pool, login, and maintenance schedule.
- **Migrations and operations**: Run [migrations](../migrations.md) on a separate admin config and pool without `tenant_strategy`. See [Tenant Operations](multi-tenancy-operations.md) for bypass scopes, cleanup errors, and all `13` adapter deployment rules.
