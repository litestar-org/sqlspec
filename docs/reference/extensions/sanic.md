# Sanic Extension

```python
from sqlspec.extensions.sanic import (
    SanicConfigState,
    SQLSpecPlugin,
    get_connection_from_request,
    get_or_create_db_session,
    set_request_tenant,
    tenant_bypass,
)
```

Sanic server listener and request/response middleware extension for pool lifecycle management, deferred tenant leases, and `request.ctx` session injection (`SQLSpecSyncService` and `SQLSpecAsyncService` are documented in [Service Layer](../service.md)). See the [Sanic Integration Guide](../../integrations/sanic.md) for usage examples.

## Plugin & Configuration State

::: sqlspec.extensions.sanic.extension.SQLSpecPlugin
    options:
      heading_level: 3

::: sqlspec.extensions.sanic._state.SanicConfigState
    options:
      heading_level: 3

## Request Context Helpers

::: sqlspec.extensions.sanic._utils.get_or_create_db_session
    options:
      heading_level: 3

::: sqlspec.extensions.sanic._utils.get_connection_from_request
    options:
      heading_level: 3

::: sqlspec.extensions.sanic._utils.set_request_tenant
    options:
      heading_level: 3

::: sqlspec.utils.tenant.tenant_bypass
    options:
      heading_level: 3

## Configuration Options

Configure `extension_config["sanic"]` using [`SanicConfig`](../config.md#sqlspec.config.SanicConfig):

<!-- GENERATED:START config-table:sqlspec.config.SanicConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_extractor` | `Callable[[Any], TenantExtractorValue or Awaitable[TenantExtractorValue]]` | - | Return the authorized tenant payload, string, UUID, or None (no tenant from this source), optionally as an awaitable. Requires tenant_strategy on the same configuration; called on first tenant use, never at request start. |
| `connection_key` | `str` | `'db_connection'` | Key for storing the connection in request.ctx once it is checked out on first access. Default: 'db_connection' |
| `pool_key` | `str` | `'db_pool'` | Key for storing connection pool in app.ctx. Default: 'db_pool' |
| `session_key` | `str` | `'db_session'` | Key for storing session in request.ctx. Default: 'db_session' |
| `commit_mode` | `Literal['manual', 'autocommit', 'autocommit_include_redirect']` | `'autocommit'` | Transaction commit mode. Default: 'autocommit'. manual: No automatic commit; uncommitted work rolls back on release; autocommit: Commit on 2xx, rollback otherwise; autocommit_include_redirect: Commit on 2xx-3xx, rollback otherwise |
| `extra_commit_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger commit. Default: set() |
| `extra_rollback_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger rollback. Default: set() |
| `disable_di` | `bool` | `False` | Disable built-in dependency injection. Default: False. When True, the Sanic extension will not register request middleware for managing database connections and sessions. Users are responsible for managing the database lifecycle manually via their own DI solution. |
| `enable_correlation_middleware` | `bool` | `True` | Enable request correlation ID middleware. Default: True. |
| `correlation_header` | `str` | `X-Request-ID` | HTTP header to read the request correlation ID from when middleware is enabled. Default: `X-Request-ID`. |
| `correlation_headers` | `tuple[str, ...] or list[str]` | - | Additional HTTP headers to read as correlation ID fallbacks. |
| `auto_trace_headers` | `bool` | `True` | Read standard trace context headers as correlation ID fallbacks. Default: True. |
| `enable_sqlcommenter_middleware` | `bool` | `True` | Control automatic SQLCommenter middleware registration. Default: True. When the driver's :class:`~sqlspec.core.statement.StatementConfig` has `enable_sqlcommenter=True`, the middleware is registered automatically. Set to `False` to explicitly disable middleware registration. |
| `sqlcommenter_framework` | `str` | `'sanic'` | Framework name for SQLCommenter attributes. Default: 'sanic'. |
| `replica_session_key` | `str` | - | Request key for a replica session. |
| `replica_connection_key` | `str` | - | Request key for a replica connection. |
| `routing_session_key` | `str` | - | Request key for a routing session. |
| `default_routing_mode` | `Literal['primary', 'auto']` | `'auto'` | Default request routing mode. Default: `'auto'`. |
| `enable_routing_middleware` | `bool` | `True` | Install request-scoped routing middleware. Default: True. |
| `routing_header` | `str or None` | `None` | Trusted application routing header name when explicitly enabled behind a gateway. Default: None. |
| `primary_pin_cookie` | `str or None` | `None` | Optional application primary pin cookie name. Default: None. |
| `primary_pin_secret` | `str or bytes or None` | `None` | Optional HMAC secret verifying signed primary pin cookies. Default: None. |
| `replica_pool_key` | `str` | - | Request key for the selected replica pool. |
<!-- GENERATED:END config-table:sqlspec.config.SanicConfig -->
