# Google ADK Extension

!!! warning "Deprecated in SQLSpec 0.77.0"
    `sqlspec.extensions.adk`, the `sqlspec[adk]` extra, adapter ADK stores, `ADKConfig` (`extension_config["adk"]`), and `sqlspec adk` CLI commands are deprecated in SQLSpec `0.77.0` and will be removed in `0.78.0`. Use `google-adk`'s built-in `DatabaseSessionService`, `SqliteSessionService`, `SqliteMemoryService`, `GcsArtifactService`, `FileArtifactService`, and `FsspecArtifactService` instead.

```python
from sqlspec.extensions.adk import (
    ADKConfig,
    BaseAsyncADKArtifactStore,
    BaseAsyncADKMemoryStore,
    BaseAsyncADKStore,
    BaseSyncADKArtifactStore,
    BaseSyncADKMemoryStore,
    BaseSyncADKStore,
    PruneReport,
    SessionOrderBy,
    SQLSpecArtifactService,
    SQLSpecMemoryService,
    SQLSpecSessionService,
    SQLSpecSyncMemoryService,
    StoredArtifact,
    StoredEvent,
    StoredMemory,
    StoredSession,
    adk_memory_migration_enabled,
    adk_sessions_migration_enabled,
    prune_artifacts,
    prune_artifacts_sync,
    prune_events,
    prune_events_sync,
    prune_memory,
    prune_memory_sync,
    prune_sessions,
    prune_sessions_sync,
    prune_user_state,
    prune_user_state_sync,
    resolve_adk_artifact_store_class,
    resolve_adk_config,
    resolve_adk_memory_store_class,
    resolve_adk_store_class,
)
```

Session, event, long-term memory, and artifact metadata services and base stores for the Google Agent Development Kit (ADK). Adapter-specific ADK store and memory store subclasses are documented on each [Database Adapter](../adapters/index.md) page. See the [Google ADK Integration Guide](../../integrations/adk.md) for setup examples.

## ADK Services

::: sqlspec.extensions.adk.service.SQLSpecSessionService
    options:
      heading_level: 3
      separate_signature: false
      show_docstring_parameters: false
      members:
        - create_session
        - get_session
        - list_sessions
        - delete_session
        - append_event
        - get_user_state
        - close

::: sqlspec.extensions.adk.memory.SQLSpecMemoryService
    options:
      heading_level: 3
      members: false

::: sqlspec.extensions.adk.memory.SQLSpecSyncMemoryService
    options:
      heading_level: 3
      members: false

::: sqlspec.extensions.adk.artifact.SQLSpecArtifactService
    options:
      heading_level: 3
      members: false

## Base ADK Stores

Store subclasses can declare extra `extension_config["adk"]` keys through the `extension_config_options` `ClassVar`. Options from `adk_store_class` and `adk_memory_store_class` are combined and accepted alongside `ADKConfig` keys and the built-in adapter's `*ADKConfig` keys. See [Declaring ADK Store Options](../../contributing/creating-adapters.md#declaring-adk-store-options).

::: sqlspec.extensions.adk.store.BaseAsyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.store.BaseSyncADKStore
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.memory.BaseAsyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.memory.BaseSyncADKMemoryStore
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.artifact.BaseAsyncADKArtifactStore
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.artifact.BaseSyncADKArtifactStore
    options:
      heading_level: 4
      members: false

## Configuration & Record Schemas

::: sqlspec.config.ADKConfig
    options:
      heading_level: 4
      separate_signature: false
      show_signature_annotations: true
      members: []

<!-- GENERATED:START config-table:sqlspec.config.ADKConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `migrations_path` | `str or Path` | - | Directory containing this extension's migrations, or a `'<dotted.module>:<subdir>'` specification. Overrides the default `sqlspec.extensions.<name>` lookup. Setting this auto-includes the extension in `migration_config["include_extensions"]`. |
| `manage_schema` | `bool` | `True` | Apply additive target-schema reconciliation. Default: True. |
| `create_schema` | `bool` | `True` | Create missing ADK tables during managed reconciliation. Default: True. |
| `enable_sessions` | `bool` | `True` | Enable the session store at runtime and in packaged migrations. Default: True. When False the session service is unavailable, session store operations are disabled, and packaged ADK migrations emit no session, event, state, or metadata DDL. |
| `enable_memory` | `bool` | `True` | Enable the memory store at runtime and in packaged migrations. Default: True. When False the memory service is unavailable, memory store operations are disabled, and packaged ADK migrations emit no memory table DDL or PostgreSQL vector extension statement. |
| `session_table` | `str` | `'adk_session'` | Name of the sessions table. Default: 'adk_session' |
| `events_table` | `str` | `'adk_event'` | Name of the events table. Default: 'adk_event' |
| `app_state_table` | `str` | `'adk_app_state'` | Name of the app-scoped state table. Default: 'adk_app_state' |
| `user_state_table` | `str` | `'adk_user_state'` | Name of the user-scoped state table. Default: 'adk_user_state' |
| `metadata_table` | `str` | `'adk_internal_metadata'` | Name of the internal metadata table. Default: 'adk_internal_metadata' |
| `memory_table` | `str` | `'adk_memory'` | Name of the memory entries table. Default: 'adk_memory' |
| `artifact_table` | `str` | `'adk_artifact'` | Name of the artifact metadata table. Default: 'adk_artifact' |
| `artifact_storage_uri` | `str` | - | Base URI for artifact content storage. Points to a `sqlspec/storage/` backend where artifact binary content is stored. Can be a direct URI (`s3://bucket/path`, `file:///path`) or a registered alias in the storage registry. |
| `memory_use_fts` | `bool` | `False` | Enable full-text search when supported. Default: False. When True, adapters will use their native FTS capabilities where available: PostgreSQL: to_tsvector/to_tsquery with GIN index; SQLite: FTS5 virtual table; DuckDB: FTS extension with match_bm25; Oracle: CONTAINS() with CTXSYS.CONTEXT index; Spanner: TOKENIZE_FULLTEXT with search index; MySQL: MATCH...AGAINST with FULLTEXT index. When False, adapters use simple LIKE/ILIKE queries (works without indexes). |
| `memory_max_results` | `int` | `20` | Maximum number of results for memory search queries. Default: 20. Limits the number of memory entries returned by search_memory(). Can be overridden per-query via the limit parameter. |
| `owner_id_column` | `str` | - | Optional owner ID column definition to link sessions/memories to a user, tenant, team, or other entity. Format: "column_name TYPE [NOT NULL] REFERENCES table(column) [options...]". The entire definition is passed through to DDL verbatim. We only parse the column name (first word) for use in INSERT/SELECT statements. This column is added to both session and memory tables for consistent multi-tenant isolation. Supports: Foreign key constraints: REFERENCES table(column); Nullable or NOT NULL; CASCADE options: ON DELETE CASCADE, ON UPDATE CASCADE; Dialect-specific options (DEFERRABLE, ENABLE VALIDATE, etc.); Plain columns without FK (just extra column storage) |
| `migration_mode` | `ExtensionMigrationMode` | `'reconcile'` | Extension migration strategy (`'versioned'` or `'reconcile'`). Default: `'reconcile'`. |
| `enable_replica_reads` | `bool` | - | Enable optional read configuration for ADK lookups. |
| `default_replica_group` | `str or None` | - | Named replica group used for ADK reads. |
<!-- GENERATED:END config-table:sqlspec.config.ADKConfig -->

::: sqlspec.extensions.adk._types.StoredSession
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk._types.StoredEvent
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.memory.StoredMemory
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.artifact.StoredArtifact
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk._types.SessionOrderBy
    options:
      heading_level: 4

## Maintenance & Pruning Helpers

::: sqlspec.extensions.adk.maintenance.PruneReport
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.adk.maintenance.prune_sessions
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_sessions_sync
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_events
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_events_sync
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_memory
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_memory_sync
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_artifacts
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_artifacts_sync
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_user_state
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk.maintenance.prune_user_state_sync
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

## Migration & Configuration Helpers

Public helpers for resolving validated ADK extension settings, adapter store classes, and schema migration flags without importing `google.adk` or `pydantic`.

::: sqlspec.extensions.adk._config_utils.resolve_adk_config
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk._config_utils.resolve_adk_store_class
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk._config_utils.resolve_adk_memory_store_class
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk._config_utils.resolve_adk_artifact_store_class
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk._config_utils.adk_sessions_migration_enabled
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.extensions.adk._config_utils.adk_memory_migration_enabled
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false
