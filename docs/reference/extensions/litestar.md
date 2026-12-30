# Litestar Extension

```python
from sqlspec.extensions.litestar import (
    BaseSQLSpecStore,
    CommitMode,
    CorrelationMiddleware,
    LitestarConfig,
    SQLSpecChannelsBackend,
    SQLSpecPlugin,
    TenantResolutionSettings,
    get_sqlspec_scope_state,
    is_scope_authenticated,
    require_tenant,
    resolve_litestar_tenant,
    set_request_tenant,
    tenant_bypass,
    set_sqlspec_scope_state,
)
from sqlspec.extensions.litestar.plugin import (
    integrity_error_handler,
    not_found_error_handler,
)
```

Litestar plugin, ASGI transaction and correlation middlewares, automatic HTTP `404`/`409` exception handlers, server-side session store base class, and Litestar Channels backend (`SQLSpecSyncService` and `SQLSpecAsyncService` are documented in [Service Layer](../service.md); `TenantResolutionSettings`, `require_tenant`, `set_request_tenant`, `resolve_litestar_tenant`, `is_scope_authenticated`, and `tenant_bypass` are documented in [Tenant APIs](../tenant.md)). Adapter-specific `LitestarConfig` TypedDicts and `BaseSQLSpecStore` subclasses are documented on each [Database Adapter](../adapters/index.md) page. See the [Litestar Integration Guide](../../integrations/litestar.md) for usage examples.

## Plugin & Configuration

::: sqlspec.extensions.litestar.plugin.SQLSpecPlugin
    options:
      heading_level: 3
      members:
        - sqlspec
        - config
        - on_app_init
        - on_cli_init
        - get_config
        - resolve_tenant_settings
        - get_annotations
        - provide_db_session
        - provide_db_session_sync
        - provide_db_session_async

::: sqlspec.extensions.litestar.plugin.CommitMode
    options:
      heading_level: 3

::: sqlspec.config.LitestarConfig
    options:
      heading_level: 3
      separate_signature: false
      show_signature_annotations: true
      members: []

<!-- GENERATED:START config-table:sqlspec.config.LitestarConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `tenant_extractor` | `Callable[[MutableMapping[str, Any]], Any]` | - | Trusted scope callable returning a tenant identity, payload, None (no tenant from this source), or an awaitable. Requires tenant_strategy on the same configuration; called on first tenant use, never at request start. |
| `tenant_user_attr` | `str` | `'tenant_id'` | Verified direct tenant attribute or mapping key. Default: 'tenant_id'. |
| `tenant_memberships_attr` | `str` | `'tenant_ids'` | Verified membership attribute or mapping key. Default: 'tenant_ids'. |
| `tenant_variables_attr` | `str` | `'tenant_variables'` | Extra session variables attribute or mapping key. Default: 'tenant_variables'. |
| `tenant_jwt_claim` | `str` | `'tenant_id'` | Direct tenant key in verified auth claims or extras. Default: 'tenant_id'. |
| `tenant_path_parameter` | `str or None` | `'tenant_id'` | Route parameter checked against verified memberships. Default: 'tenant_id'. |
| `tenant_session_key` | `str or None` | `'tenant_id'` | Session selector checked against verified memberships. Default: 'tenant_id'. |
| `tenant_header` | `str or None` | `None` | Optional header selector checked against verified memberships. Default: None. |
| `migrations_path` | `str or Path` | - | Directory containing this extension's migrations, or a `'<dotted.module>:<subdir>'` specification. Overrides the default `sqlspec.extensions.<name>` lookup. Setting this auto-includes the extension in `migration_config["include_extensions"]`. |
| `session_table` | `bool or str` | - | Enable session table for server-side session storage. `True`: Use default table name ('litestar_session'); `"custom_name"`: Use custom table name. When set, litestar extension migrations are auto-included to create the session table. If you're only using litestar for DI/connection management (not session storage), leave this unset to skip the migrations. |
| `connection_key` | `str` | `'db_connection'` | Key for storing connection in ASGI scope. Default: 'db_connection' |
| `pool_key` | `str` | `'db_pool'` | Key for storing connection pool in application state. Default: 'db_pool' |
| `session_key` | `str` | `'db_session'` | Key for storing session in ASGI scope. Default: 'db_session' |
| `commit_mode` | `Literal['manual', 'autocommit', 'autocommit_include_redirect']` | `'autocommit'` | Transaction commit mode. Default: 'autocommit' |
| `enable_correlation_middleware` | `bool` | `True` | Enable request correlation ID middleware. Default: True |
| `correlation_header` | `str` | `X-Request-ID` | HTTP header to read the request correlation ID from when middleware is enabled. Default: `X-Request-ID` |
| `correlation_headers` | `tuple[str, ...] or list[str]` | - | Additional HTTP headers to read as correlation ID fallbacks. |
| `auto_trace_headers` | `bool` | `True` | Read standard trace context headers as correlation ID fallbacks. Default: True. |
| `extra_commit_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger commit. Default: set() |
| `extra_rollback_statuses` | `set[int]` | `set()` | Additional HTTP status codes that trigger rollback. Default: set() |
| `disable_di` | `bool` | `False` | Disable built-in dependency injection. Default: False. When True, the Litestar plugin will not register dependency providers for database connections, pools, and sessions, or the per-request handler that commits and closes request connections. Pool startup and shutdown follow `manage_lifespan`, which defaults to False when `disable_di` is True. |
| `manage_lifespan` | `bool` | - | Register the plugin's pool lifespan handler. Default: the inverse of `disable_di`. When True, the Litestar plugin creates the configuration's pool on application startup, stores it in application state under `pool_key`, and closes it on shutdown, whether or not `disable_di` is set. Set to True alongside `disable_di=True` to keep pool lifecycle management while another DI solution provides connections and sessions. When False, the application creates and closes the pool itself; with dependency injection enabled, the plugin's providers still read the pool from application state under `pool_key`. |
| `enable_sqlcommenter_middleware` | `bool` | `True` | Control automatic SQLCommenter middleware registration. Default: True. When the driver's :class:`~sqlspec.core.statement.StatementConfig` has `enable_sqlcommenter=True`, the middleware is registered automatically. Set to `False` to explicitly disable middleware registration even when SQLCommenter is enabled on the driver config. |
| `manage_schema` | `bool` | `True` | Apply additive session-table reconciliation. Default: True. |
| `create_schema` | `bool` | `True` | Create a missing session table during managed reconciliation. Default: True. |
| `migration_mode` | `ExtensionMigrationMode` | `'reconcile'` | Deprecated in 0.80.0 for the built-in `litestar` extension; only `'reconcile'` is supported. Default: `'reconcile'`. |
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
<!-- GENERATED:END config-table:sqlspec.config.LitestarConfig -->

## Middleware, Stores & Channels

::: sqlspec.extensions.litestar.plugin.CorrelationMiddleware
    options:
      heading_level: 3

::: sqlspec.extensions.litestar.store.BaseSQLSpecStore
    options:
      heading_level: 3
      members:
        - create_table
        - get
        - set
        - delete
        - delete_all
        - exists
        - expires_in
        - delete_expired

::: sqlspec.extensions.litestar.channels.SQLSpecChannelsBackend
    options:
      heading_level: 3
      members:
        - on_startup
        - on_shutdown
        - publish
        - subscribe
        - unsubscribe
        - stream_events

## Exception Handlers & Scope State Helpers

::: sqlspec.extensions.litestar.plugin.not_found_error_handler
    options:
      heading_level: 4

::: sqlspec.extensions.litestar.plugin.integrity_error_handler
    options:
      heading_level: 4

::: sqlspec.extensions.litestar._utils.get_sqlspec_scope_state
    options:
      heading_level: 4

::: sqlspec.extensions.litestar._utils.set_sqlspec_scope_state
    options:
      heading_level: 4
