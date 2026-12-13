# FastAPI Extension

```python
from sqlspec.extensions.fastapi import (
    DependencyDefaults,
    FieldNameType,
    FilterConfig,
    SQLSpecPlugin,
    SQLSpecTransactionMiddleware,
    provide_filters,
    set_request_tenant,
    tenant_bypass,
)
```

FastAPI lifespan plugin, request-scoped `Depends()` session/connection providers, deferred tenant receipt helpers, and declarative query-parameter filter dependency builders (`SQLSpecSyncService` and `SQLSpecAsyncService` are documented in [Service Layer](../service.md)). See the [FastAPI Integration Guide](../../integrations/fastapi.md) for usage examples.

## Plugin & Middlewares

::: sqlspec.extensions.fastapi.extension.SQLSpecPlugin
    options:
      heading_level: 3
      inherited_members:
        - get_config
        - get_session_async
        - get_connection_async
      members:
        - get_config
        - provide_session
        - provide_async_session
        - provide_sync_session
        - provide_connection
        - provide_async_connection
        - provide_sync_connection
        - get_session_async
        - get_connection_async
        - provide_filters

### Shared Starlette Components

FastAPI reuses the Starlette request middleware and tenant helpers. They are documented once on the [Starlette Extension](starlette.md) page:

- [`SQLSpecTransactionMiddleware`](starlette.md#sqlspec.extensions.starlette.middleware.SQLSpecTransactionMiddleware) owns the per-request connection and transaction.
- [`set_request_tenant`](starlette.md#sqlspec.extensions.starlette._utils.set_request_tenant) records an authorized tenant receipt for the request.
- [`tenant_bypass`](../tenant.md#sqlspec.utils.tenant.tenant_bypass) marks a route as a trusted cross-tenant route.

## Filter Dependency Providers

::: sqlspec.extensions.fastapi.providers.provide_filters
    options:
      heading_level: 3

::: sqlspec.extensions.fastapi.providers.FilterConfig
    options:
      heading_level: 3

::: sqlspec.extensions.fastapi.providers.DependencyDefaults
    options:
      heading_level: 3

::: sqlspec.extensions.fastapi.providers.FieldNameType
    options:
      heading_level: 4

## Configuration Options

Configure `extension_config["fastapi"]` using [`FastAPIConfig`](../config.md#sqlspec.config.FastAPIConfig):

<!-- GENERATED:START config-table:sqlspec.config.FastAPIConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_extractor` | `Callable[[Any], Any]` | - | Trusted scope extractor returning a tenant payload, string, UUID, None (no tenant from this source), or an awaitable. Requires tenant_strategy on the same configuration; called on first tenant use, never at request start. |
| `connection_key` | `str` | `'db_connection'` | Key for storing the connection in request.state once it is checked out on first access. Default: 'db_connection' |
| `pool_key` | `str` | `'db_pool'` | Key for storing connection pool in app.state. Default: 'db_pool' |
| `session_key` | `str` | `'db_session'` | Key for storing session in request.state. Default: 'db_session' |
| `commit_mode` | `Literal['manual', 'autocommit', 'autocommit_include_redirect']` | `'autocommit'` | Transaction commit mode. Default: 'autocommit'. manual: No automatic commit; uncommitted work rolls back on release; autocommit: Commit on 2xx, rollback otherwise; autocommit_include_redirect: Commit on 2xx-3xx, rollback otherwise |
| `extra_commit_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger commit. Default: set() |
| `extra_rollback_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger rollback. Default: set() |
| `disable_di` | `bool` | `False` | Disable built-in dependency injection. Default: False. When True, the Starlette/FastAPI extension will not add middleware for managing database connections and sessions. Users are responsible for managing the database lifecycle manually via their own DI solution. |
| `enable_sqlcommenter_middleware` | `bool` | `True` | Control automatic SQLCommenter middleware registration. Default: True. When the driver's :class:`~sqlspec.core.statement.StatementConfig` has `enable_sqlcommenter=True`, the middleware is registered automatically. Set to `False` to explicitly disable middleware registration. |
| `sqlcommenter_framework` | `str` | `'starlette'` | Framework name for SQLCommenter attributes. Default: 'starlette'. Set to 'fastapi' when using FastAPI. |
| `enable_correlation_middleware` | `bool` | `True` | Enable request correlation ID middleware. Default: True |
| `correlation_header` | `str` | `X-Request-ID` | HTTP header to read the request correlation ID from when middleware is enabled. Default: `X-Request-ID` |
| `correlation_headers` | `tuple[str, ...] or list[str]` | - | Additional HTTP headers to read as correlation ID fallbacks. |
| `auto_trace_headers` | `bool` | `True` | Read standard trace context headers as correlation ID fallbacks. Default: True. |
| `replica_session_key` | `str` | - | Request key for a replica session. |
| `replica_connection_key` | `str` | - | Request key for a replica connection. |
| `routing_session_key` | `str` | - | Request key for a routing session. |
| `default_routing_mode` | `Literal['primary', 'auto']` | `'auto'` | Default request routing mode. Default: `'auto'`. |
| `enable_routing_middleware` | `bool` | `True` | Install request-scoped routing middleware. Default: True. |
| `routing_header` | `str or None` | `None` | Trusted application routing header name when explicitly enabled behind a gateway. Default: None. |
| `primary_pin_cookie` | `str or None` | `None` | Optional application primary pin cookie name. Default: None. |
| `primary_pin_secret` | `str or bytes or None` | `None` | Optional HMAC secret verifying signed primary pin cookies. Default: None. |
| `replica_pool_key` | `str` | - | Request key for the selected replica pool. |
| `pagination_cursor_secret` | `str or bytes` | - | Application-wide secret enabling HMAC-SHA256 signed pagination cursors. |
| `pagination_cursor_ttl` | `int or float or dt.timedelta` | - | Default cursor expiration window in seconds or timedelta. |
| `pagination_cursor_encrypted` | `bool` | - | Encrypt cursor payloads at rest when a cursor secret is configured. |
<!-- GENERATED:END config-table:sqlspec.config.FastAPIConfig -->
