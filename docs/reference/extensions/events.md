# Events & Channels Extension

```python
from sqlspec.extensions.events import (
    AsyncEventBackendProtocol,
    AsyncEventChannel,
    AsyncEventListener,
    AsyncTableEventQueue,
    BaseEventQueueStore,
    EventMessage,
    EventRuntimeHints,
    SyncEventBackendProtocol,
    SyncEventChannel,
    SyncEventListener,
    SyncTableEventQueue,
    build_queue_backend,
    decode_notify_payload,
    encode_notify_payload,
    fits_notify_payload,
    get_runtime_hints,
    measure_notify_payload,
    resolve_backend_name,
)
```

Database-native pub/sub (`LISTEN/NOTIFY`, Oracle Advanced Queuing) and durable table-backed event queues across all supported adapters. Adapter-specific `EventQueueStore` and native `EventsBackend` classes are documented on each [Database Adapter](../adapters/index.md) page. See the [Event Channels Guide](../../integrations/events.md) for usage examples.

## Event Channels & Listeners

::: sqlspec.extensions.events._channel.SyncEventChannel
    options:
      heading_level: 3
      members:
        - publish
        - iter_events
        - listen
        - ack
        - nack
        - shutdown

::: sqlspec.extensions.events._channel.AsyncEventChannel
    options:
      heading_level: 3
      members:
        - publish
        - iter_events
        - listen
        - ack
        - nack
        - shutdown

::: sqlspec.extensions.events._channel.SyncEventListener
    options:
      heading_level: 3
      members: false

::: sqlspec.extensions.events._channel.AsyncEventListener
    options:
      heading_level: 3
      members: false

::: sqlspec.extensions.events._models.EventMessage
    options:
      heading_level: 3
      members: false

## Durable Table Queues & Stores

::: sqlspec.extensions.events._queue.SyncTableEventQueue
    options:
      heading_level: 3
      members:
        - publish
        - publish_many
        - dequeue
        - dequeue_by_event_id
        - ack
        - nack
        - shutdown

::: sqlspec.extensions.events._queue.AsyncTableEventQueue
    options:
      heading_level: 3
      members:
        - publish
        - publish_many
        - dequeue
        - dequeue_by_event_id
        - ack
        - nack
        - shutdown

::: sqlspec.extensions.events._store.BaseEventQueueStore
    options:
      heading_level: 3
      members: false

::: sqlspec.extensions.events._queue.build_queue_backend
    options:
      heading_level: 4

## Runtime Hints, Protocols & Payload Helpers

::: sqlspec.extensions.events._hints.EventRuntimeHints
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.events._hints.get_runtime_hints
    options:
      heading_level: 4

Use `resolve_backend_name` in standalone schema migrations and custom adapter tooling to resolve and validate the active event channel backend from `extension_config["events"]`, `driver_features["events_backend"]`, or the adapter default.

::: sqlspec.extensions.events._channel.resolve_backend_name
    options:
      heading_level: 4

::: sqlspec.extensions.events._protocols.SyncEventBackendProtocol
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.events._protocols.AsyncEventBackendProtocol
    options:
      heading_level: 4
      members: false

::: sqlspec.extensions.events._payload.encode_notify_payload
    options:
      heading_level: 4

::: sqlspec.extensions.events._payload.decode_notify_payload
    options:
      heading_level: 4

::: sqlspec.extensions.events._payload.fits_notify_payload
    options:
      heading_level: 4

::: sqlspec.extensions.events._payload.measure_notify_payload
    options:
      heading_level: 4

## Configuration Options

Configure `extension_config["events"]` using [`EventsConfig`](../config.md#sqlspec.config.EventsConfig):

<!-- GENERATED:START config-table:sqlspec.config.EventsConfig -->
| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `migrations_path` | `str or Path` | - | Directory containing this extension's migrations, or a `'<dotted.module>:<subdir>'` specification. Overrides the default `sqlspec.extensions.<name>` lookup. Setting this auto-includes the extension in `migration_config["include_extensions"]`. |
| `manage_schema` | `bool` | `True` | Apply additive target-schema reconciliation. Default: True. |
| `create_schema` | `bool` | `True` | Create the queue table during managed reconciliation. Default: True. |
| `backend` | `Literal['notify', 'notify_queue', 'poll_queue', 'aq', 'txeventq']` | - | Backend implementation. PostgreSQL adapters default to 'notify', others to 'poll_queue'. notify: Transient PostgreSQL LISTEN/NOTIFY wakeup; not a durable event ledger; notify_queue: Durable table queue with PostgreSQL LISTEN/NOTIFY wakeups; poll_queue: Durable table queue discovered by polling; aq: Oracle Advanced Queuing; txeventq: Oracle Transactional Event Queues |
| `queue_table` | `str` | - | Name of the fallback queue table. Defaults to 'sqlspec_event_queue'. |
| `lease_seconds` | `int` | `30` | Lease duration for claimed events before they can be retried. Defaults to 30 seconds. |
| `retention_seconds` | `int` | `86400` | Retention window for acknowledged events before cleanup. Defaults to 86400 (24 hours). |
| `max_attempts` | `int` | `5` | Maximum claims per event before `nack` marks it failed. Defaults to 5. |
| `retry_backoff_seconds` | `float` | `1.0` | Base delay for exponential redelivery backoff after `nack`. Defaults to 1.0. |
| `poll_interval` | `float` | `1.0` | Compatibility alias for event_poll_interval. Defaults to 1.0. |
| `event_poll_interval` | `float` | - | Durable event reconciliation interval in seconds. Takes precedence over poll_interval. |
| `select_for_update` | `bool` | `False` | Use SELECT FOR UPDATE locking when claiming events. Defaults to False. |
| `skip_locked` | `bool` | `False` | Use SKIP LOCKED for non-blocking event claims. Defaults to False. |
| `shard_count` | `int` | `1` | Number of hash shards for queue table and index prefixing (e.g. Cloud Spanner). Defaults to 1. |
| `migration_mode` | `ExtensionMigrationMode` | `'reconcile'` | Deprecated in 0.80.0 for the built-in `events` extension; only `'reconcile'` is supported. Default: `'reconcile'`. |
<!-- GENERATED:END config-table:sqlspec.config.EventsConfig -->
