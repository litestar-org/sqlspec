# Tenant Operations

Run tenant work inside an explicit scope. Use a separate admin config and pool for migrations, stores, and queues. The app role still needs a database policy that checks tenant access; context and session settings alone do not hide rows.

Start with the [PostgreSQL setup recipe](multi-tenancy.md) and use the [Tenant Request Contract](multi-tenancy-frameworks.md) to bind request identity.

## Worker and Thread Scopes

A worker must check access to the chosen tenant before opening a session:

```python
from sqlspec import TenantContext, TenantContextPayload
from sqlspec.adapters.asyncpg import AsyncpgConfig


async def count_projects(config: AsyncpgConfig, tenant_id: str) -> int:
    payload = TenantContextPayload(tenant_id, variables={"region": "west"})
    async with config.provide_session(tenant=payload) as session:
        return await session.select_value(
            "SELECT count(*) FROM public.projects", value_type=int
        )


async def run_batch(config: AsyncpgConfig, tenant_id: str) -> int:
    with TenantContext.scope(tenant_id, variables={"region": "west"}):
        async with config.provide_session() as session:
            return await session.select_value(
                "SELECT count(*) FROM public.projects", value_type=int
            )
```

If you pass variables, configure a strategy with a matching `variable_keys` map. Unknown variables fail checkout. Each lease holds its original payload even if the ambient scope changes.

Tasks copy the context when they are created. A child task may outlive a request, so request teardown does not revoke the child's copied identity. Give detached jobs their own scope and session. Never share one active driver across concurrent tasks.

Plain threads do not copy context. `asyncio.to_thread()` copies it for the submitted call:

```python
import asyncio

from sqlspec import TenantContext


async def read_identity_in_thread() -> str | None:
    with TenantContext.scope("acme"):
        return await asyncio.to_thread(TenantContext.get_tenant_id)
```

For a direct executor submission, wrap the call with `contextvars.copy_context().run`. Create a fresh copy for each concurrent call. All scope managers restore the caller's token on success or failure.

## Explicit Bypass

Use bypass for a pre-tenant user lookup or a health probe that cannot yet select a tenant:

```python
from sqlspec import TenantContext
from sqlspec.adapters.asyncpg import AsyncpgConfig


async def probe(config: AsyncpgConfig) -> int:
    async with config.provide_session(bypass_tenant=True) as session:
        return await session.select_value("SELECT 1", value_type=int)


with TenantContext.bypass() as payload:
    assert payload.is_bypass
```

- **Scoped bypass**: `provide_session(bypass_tenant=True)` isolates bypass to one session without changing outer tasks. `TenantContext.bypass()` (supporting `with` and `async with`) wraps multiple sessions, and `TenantContextPayload.bypass()` returns the same explicit state for extractors.
- **No RLS privilege escalation**: Bypass skips SQLSpec's tenant checkout and checkin while still finishing transactions and releasing or discarding the connection. It does **not** disable RLS, grant admin rights, or clear database policies; login lookups must query tables the app role is allowed to read.

## Administrative Pools

Use a config without `tenant_strategy`, its own pool, and a role with the rights needed for each admin task. This applies to migrations, Litestar session stores, ADK stores, and event queues. Do not reuse the app's tenant pool for these tasks.

Migration commands reject a tenant config even inside a bypass scope. PostgreSQL migration cleanup can reset `search_path`; Oracle schema switching also affects a shared session. A separate pool avoids changing a tenant lease's state. See [Migrations](../migrations.md) for setup.

## Failure and Cancellation

- **Missing context**: Without an active scope or explicit bypass, acquisition raises `TenantContextError` before taking a connection.
- **Boundary cleanup order**: If checkout fails, the lease discards the connection. At exit, it finishes the transaction, restores and checks tenant state, and returns the connection. A failed transaction finish skips tenant reset SQL and disposes of the connection immediately.
- **Error chaining and disposal**: Failed reset or release also disposes of the connection. With no body error, cleanup raises `TenantCleanupError` chained from the cause; with a body error, the body error keeps its identity and receives a cleanup note. If physical close fails, `psycopg` closes the owning pool before its native context can return a dirty connection — recreate that pool after diagnosing.
- **Shielded async cancellation**: Async cleanup runs inside a shielded task with a five-second default deadline. At the deadline (or on caller cancellation), the lease waits for owned cleanup to stop before discarding the connection. Custom reset hooks must honor cancellation so no previous release task acts on a connection acquired by another lease.

## Database Deployment Limits

| Adapter | Session strategy | Deployment constraint |
| --- | --- | --- |
| `asyncpg`, `psycopg`, `pg8000` | PostgreSQL session GUCs | Session-affine pooler (`pooler_mode="session"`); rejects transaction, statement, and auto modes |
| `psqlpy` | PostgreSQL session GUCs | Dirty sessions require confirmed backend termination or pool disposal |
| `cockroach_asyncpg`, `cockroach_psycopg` | Session GUCs | Restores an unset owned key as an empty string |
| `oracledb` | Client identifier, `CLIENTCONTEXT`, Deep Data Security, or trusted VPD | Identifier is metadata only; requires a DBA policy and trusted package for VPD |
| `mssql_python` | Mutable `SESSION_CONTEXT` keys | Every config in the process uses `pool_enabled=False` |
| `pymssql` | Mutable `SESSION_CONTEXT` keys | One standalone connection per tenant lease |
| `db2`, `pydrda` | RCAC global variables (`APP.CURRENT_TENANT_ID`) | Sync `db2` uses one standalone connection per lease; async `db2`/`pydrda` discard failed verifications |
| `snowflake` | Immutable `SNOWFLAKE$SESSION_ATTRIBUTES` | Opens one standalone connection per lease and closes it on release |
| `databricks` | Unity Catalog `USE CATALOG` / `USE SCHEMA` (`catalog_schema`) | Captures, verifies, and restores baseline catalog/schema; discards on verification failure |

- **Batching vs. round trips**: PostgreSQL and SQL Server batch capture/apply and restore/verify into one query or batch per boundary (transaction finish and native pool reset remain separate steps). Oracle composes Python hooks and verifies server state, which can take multiple round trips.
- **Oracle strategies**: `"default"`, `"identifier"`, and `True` select client-identifier mode (attaching `driver_features["session_context_hook"]` automatically when omitted). Client identifiers alone do not enforce row access; VPD uses `OracleSyncVPDStrategy` or `OracleAsyncVPDStrategy` with an admin-provisioned trusted package. Confirm policy design, edition, and licensing with your DBA (see the [Oracle reference](../../reference/adapters/oracledb.md)).
- **SQL Server pooling**: `mssql_python` `"rls"` and `"session_context"` default `pool_enabled=False` when omitted and reject explicit `pool_enabled=True`. Because `mssql-python` sets pooling process-wide before the first connection, set `connection_config={"pool_enabled": False, ...}` on any non-tenant admin `MssqlPythonConfig` in the same process. Owned keys stay mutable (`@read_only=0`) so checkin can restore them (see [mssql-python](../../reference/adapters/mssql-python.md) and [pymssql](../../reference/adapters/pymssql.md)).

## Oracle Client Context and Security

Use `OracleSyncClientContextStrategy` or `OracleAsyncClientContextStrategy` to bind a tenant to `CLIENTCONTEXT`. The SDK sends this state with the next request, with no extra setup query. List each allowed tenant key in `variable_keys`. Unknown keys fail checkout.

```python
from sqlspec.adapters.oracledb import (
    OracleAsyncClientContextStrategy,
    OracleAsyncConfig,
)
from sqlspec.utils.tenant import TenantContextPayload

config = OracleAsyncConfig(
    connection_config={
        "dsn": "localhost:1521/FREEPDB1",
        "user": "app",
        "password": "secret",
    },
    driver_features={
        "tenant_strategy": OracleAsyncClientContextStrategy(
            variable_keys=("region",)
        )
    },
)
payload = TenantContextPayload("acme", variables={"region": "west"})
```

Pass `payload` to `config.provide_session(tenant=payload)`. The [runnable example](https://github.com/litestar-org/sqlspec/blob/main/docs/examples/databases/oracledb/zero_rtt_tenancy.py) reads both values back from `SYS_CONTEXT`. A database policy must check this state to enforce tenant access.

??? example "Complete client-context example"

    ```python
    --8<-- "docs/examples/databases/oracledb/zero_rtt_tenancy.py:example"
    ```

- **Deep Data Security (Oracle 26ai Thin TCPS)**: Use `OracleSyncEndUserSecurityStrategy` or `OracleAsyncEndUserSecurityStrategy` to bind a database access token (value or refresh callable reading `end_user_token`), user identity (or tenant ID with optional `end_user_key`), data roles, and declared fields. Each socket owns its security state and clears it at checkin; thread-local plugin state never holds request secrets.
- **Shard routing**: Checkout reads the captured payload via `use_tenant_id_as_sharding_key=True`, `sharding_key_variable`, or `shard_resolver` (returning primary and super-shard key sequences). Direct client routing requires Thick mode; Thin mode uses a routing endpoint. Stateful session hooks reject `pool_boundary="statement"` so state persists across queries.
- **Verification and socket eviction**: Identifier and VPD strategies verify server state, and supported async Thin paths batch setup and `SYS_CONTEXT` checks into one native pipeline. If clearing, resetting, or releasing fails, `pool.drop()` evicts the socket so the next tenant never receives it.

## Verify a Deployment

1. **Test with a non-owner role**: Verify reads and writes for two tenants on a size-one pool with a real database policy enabled.
2. **Inject faults**: Trigger body exceptions, task cancellation, and reset failures, then confirm the next tenant sees only its own rows and failed cleanup replaces the physical connection.
3. **Isolate integration lanes**: Local container tests use `pytest-databases` for PostgreSQL, CockroachDB, Oracle, and SQL Server — keep fixture namespaces distinct across parallel lanes.
4. **Validate production separately**: A skipped service check supplies no acceptance evidence; verify production roles, database policies, SDK mode, and Oracle licensing independently.
