"""AsyncPG event queue store for PostgreSQL JSONB storage."""

from typing import NotRequired

from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.asyncpg.core import build_postgres_storage_params_sql
from sqlspec.config import EventsConfig
from sqlspec.extensions.events._store import PostgresEventQueueStoreBase

__all__ = ("AsyncpgEventQueueStore", "AsyncpgEventsConfig")


class AsyncpgEventsConfig(EventsConfig):
    """Asyncpg events settings for queue storage and supported native transports."""

    fillfactor: NotRequired[int]
    """PostgreSQL queue-table fillfactor; omitted to use the server default."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """PostgreSQL queue vacuum threshold fraction; omitted to use the server default."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """PostgreSQL queue analyze threshold fraction; omitted to use the server default."""

    listener_queue_capacity: NotRequired[int]
    """Maximum buffered notifications per native listener; omitted for an unbounded queue."""


class AsyncpgEventQueueStore(PostgresEventQueueStoreBase[AsyncpgConfig]):
    """PostgreSQL event queue store with JSONB columns."""

    __slots__ = ()
    extension_config_options = (
        PostgresEventQueueStoreBase.extension_config_options
        | PostgresEventQueueStoreBase.postgres_storage_options
        | frozenset({"listener_queue_capacity"})
    )

    def _table_clause(self) -> str:
        """Return explicitly configured PostgreSQL table tuning options."""
        return build_postgres_storage_params_sql(self.settings, include_autovacuum=True, section="events")
