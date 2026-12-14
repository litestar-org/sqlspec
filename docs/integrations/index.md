# Framework and Ecosystem Integrations

SQLSpec ships first-party framework plugins and ecosystem extensions under `sqlspec.extensions.*` plus native Dishka dependency-injection patterns. Every integration manages connection pools at application startup/shutdown and provides request- or task-scoped driver sessions with configurable transaction commit behavior.

<p class="sqlspec-logo-group-label">Web Frameworks &amp; Dependency Injection</p>

<div class="sqlspec-logo-grid" aria-label="Web frameworks and dependency injection">
  <a class="sqlspec-logo-card" href="litestar/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/litestar.svg" alt="Litestar" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Litestar</span><span class="sqlspec-logo-card__meta">ASGI · Stores · CLI</span></span>
  </a>
  <a class="sqlspec-logo-card" href="fastapi/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/fastapi.svg" alt="FastAPI" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">FastAPI</span><span class="sqlspec-logo-card__meta">Depends · Filters</span></span>
  </a>
  <a class="sqlspec-logo-card" href="starlette/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/starlette-dark.svg#only-light" alt="Starlette" loading="lazy" /><img src="../assets/logos/frameworks/starlette-light.svg#only-dark" alt="Starlette" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Starlette</span><span class="sqlspec-logo-card__meta">ASGI Middleware</span></span>
  </a>
  <a class="sqlspec-logo-card" href="flask/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/flask.svg" alt="Flask" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Flask</span><span class="sqlspec-logo-card__meta">WSGI · g-scoped</span></span>
  </a>
  <a class="sqlspec-logo-card" href="sanic/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/sanic.svg" alt="Sanic" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Sanic</span><span class="sqlspec-logo-card__meta">ASGI · request.ctx</span></span>
  </a>
  <a class="sqlspec-logo-card" href="dishka/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/dishka.svg" alt="Dishka" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Dishka</span><span class="sqlspec-logo-card__meta">IoC Container</span></span>
  </a>
</div>

<p class="sqlspec-logo-group-label">AI Agents, Events &amp; Observability</p>

<div class="sqlspec-logo-grid sqlspec-logo-grid--cols-2" aria-label="AI agents, events, and observability">
  <a class="sqlspec-logo-card" href="adk/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/google-adk.svg" alt="Google ADK" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Google ADK</span><span class="sqlspec-logo-card__meta">Sessions · Memory · Artifacts</span></span>
  </a>
  <a class="sqlspec-logo-card" href="events/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/frameworks/events.svg" alt="Events and Queues" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Events &amp; Queues</span><span class="sqlspec-logo-card__meta">Pub/Sub · Competing Consumers</span></span>
  </a>
  <a class="sqlspec-logo-card" href="../learn/observability/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/observability/opentelemetry.svg" alt="OpenTelemetry" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">OpenTelemetry</span><span class="sqlspec-logo-card__meta">Distributed Tracing Spans</span></span>
  </a>
  <a class="sqlspec-logo-card" href="../learn/observability/">
    <span class="sqlspec-logo-card__icon"><img src="../assets/logos/observability/prometheus.svg" alt="Prometheus" loading="lazy" /></span>
    <span class="sqlspec-logo-card__body"><span class="sqlspec-logo-card__label">Prometheus</span><span class="sqlspec-logo-card__meta">Counters &amp; Duration Histograms</span></span>
  </a>
</div>

## Integration Matrix

| Integration | Module / Package | Install Extra | Request DI / Entrypoint | Commit Modes | Server-Side Stores / Backends | Filter Providers | CLI Integration |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **[Litestar](litestar.md)** | `sqlspec.extensions.litestar` | `sqlspec[litestar]` | `Provide` (`db_session`, `db_connection`, `db_pool`), `provide_db_session*` | `autocommit` (default), `autocommit_include_redirect`, `manual` | `Store`, `SQLSpecChannelsBackend` | `FilterConfig` (`create_filter_dependencies`) | `litestar db ...`, `litestar sessions delete-expired` |
| **[Google ADK](adk.md)** | `sqlspec.extensions.adk` | `sqlspec[adk]` | Runner / Agent services | Atomic store operations | `SQLSpecSessionService`, `SQLSpecMemoryService`, `SQLSpecArtifactService` | Vector, FTS, and Hybrid RRF memory search | `sqlspec adk memory ...` |
| **[Events & Queues](events.md)** | `sqlspec.extensions.events` | Built-in (`sqlspec`) | `SyncEventChannel` / `AsyncEventChannel` | Transactional publish / ack | `notify`, `notify_queue`, `poll_queue`, Oracle `aq` / `txeventq` | Channel + metadata envelope filtering | Schema provisioning via `MigrationCommands` |
| **[FastAPI](fastapi.md)** | `sqlspec.extensions.fastapi` | `sqlspec[fastapi]` | `Depends(db_ext.provide_session())` | `autocommit` (default), `autocommit_include_redirect`, `manual` | — | `FilterConfig` (`db_ext.provide_filters(...)` / `provide_filters(...)`) | `sqlspec` CLI |
| **[Starlette](starlette.md)** | `sqlspec.extensions.starlette` | `sqlspec[starlette]` | `db_plugin.get_session(request)` | `autocommit` (default), `autocommit_include_redirect`, `manual` | — | — | `sqlspec` CLI |
| **[Flask](flask.md)** | `sqlspec.extensions.flask` | `sqlspec[flask]` | `plugin.get_session()` (`g`-scoped) | `autocommit` (default), `autocommit_include_redirect`, `manual` | — | — | `sqlspec` CLI |
| **[Sanic](sanic.md)** | `sqlspec.extensions.sanic` | `sqlspec[sanic]` | `db_plugin.get_session(request)` (`request.ctx`) | `autocommit` (default), `autocommit_include_redirect`, `manual` | — | — | `sqlspec` CLI |
| **[Dishka](dishka.md)** | `dishka` | `dishka` | `FromDishka[DriverT]` (`Scope.REQUEST`) | Explicit session or service scope | Combines with any adapter store | Combines with `SQLSpecAsyncService` / `SQLSpecSyncService` | Shared `Scope.APP` container across web, CLI, and workers |
| **[OpenTelemetry](../learn/observability.md)** | `sqlspec.extensions.otel` | `sqlspec[opentelemetry]` | `enable_tracing(...)` (`ObservabilityConfig`) | — | `SpanManager` (`db.system`, `db.operation`) | — | — |
| **[Prometheus](../learn/observability.md)** | `sqlspec.extensions.prometheus` | `sqlspec[prometheus]` (`prometheus-client`) | `enable_metrics(...)` (`StatementObserver`) | — | `PrometheusStatementObserver` (`Counter`, `Histogram`) | — | — |

## Shared Extension Configuration Pattern

Framework and extension settings live on each adapter configuration inside `extension_config`, keeping pool settings, statement compilation, and framework integration in one typed declaration:

```python
from sqlspec.adapters.asyncpg import AsyncpgConfig

config = AsyncpgConfig(
    connection_config={
        "dsn": "postgresql://localhost/app",
        "min_size": 2,
        "max_size": 20,
    },
    extension_config={
        "litestar": {"session_key": "db_session", "commit_mode": "autocommit"},
        "events": {"backend": "notify_queue", "event_poll_interval": 1.0},
        "adk": {
            "session_table": "adk_session",
            "events_table": "adk_event",
            "memory_table": "adk_memory",
            "memory_use_fts": True,
        },
    },
)
```

## Choosing an Integration

- **ASGI & WSGI Web Frameworks**: Use [Litestar](litestar.md), [FastAPI](fastapi.md), [Starlette](starlette.md), [Flask](flask.md), or [Sanic](sanic.md) when you want automatic pool lifecycle hooks (`lifespan` / `on_startup` / `teardown_appcontext`), per-request session cleanup, correlation ID middleware, and HTTP status-aware transaction commit modes.
- **Multi-Entrypoint IoC Containers**: Use [Dishka](dishka.md) when HTTP handlers, background workers, and CLI commands share a single `Provider` graph with `Scope.APP` pools and `Scope.REQUEST` driver sessions.
- **AI Agents & Long-Term Memory**: Use [Google ADK](adk.md) to persist agent conversation sessions, events, versioned artifacts, and full-text or vector/hybrid RRF memories across SQLite, PostgreSQL (`pgvector` / `pg_textsearch`), Oracle 26ai, Cloud Spanner, DuckDB, MySQL, SQL Server, and IBM Db2.
- **Transactional Pub/Sub & Competing Consumers**: Use [Events & Queues](events.md) for PostgreSQL `LISTEN`/`NOTIFY`, durable `notify_queue` wakeups, Oracle Advanced Queuing (`aq` / `txeventq`), or portable table-backed queues (`poll_queue`).
- **Observability & Metrics**: Use OpenTelemetry (`sqlspec.extensions.otel.enable_tracing`) and Prometheus (`sqlspec.extensions.prometheus.enable_metrics`) for distributed tracing spans and query duration histograms; see [Observability & Telemetry](../learn/observability.md) and the [Extensions Reference](../reference/extensions/index.md).
