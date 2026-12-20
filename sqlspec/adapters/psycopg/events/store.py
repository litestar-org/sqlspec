"""Psycopg event queue stores for sync and async drivers."""

from typing import NotRequired

from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.psycopg.core import build_postgres_storage_params_sql
from sqlspec.config import EventsConfig
from sqlspec.extensions.events._store import PostgresEventQueueStoreBase

__all__ = ("PsycopgAsyncEventQueueStore", "PsycopgEventsConfig", "PsycopgSyncEventQueueStore")


class PsycopgEventsConfig(EventsConfig):
    """Psycopg events settings for queue storage and supported native transports."""

    fillfactor: NotRequired[int]
    """PostgreSQL queue-table fillfactor; omitted to use the server default."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """PostgreSQL queue vacuum threshold fraction; omitted to use the server default."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """PostgreSQL queue analyze threshold fraction; omitted to use the server default."""

    listener_queue_capacity: NotRequired[int]
    """Maximum buffered notifications per native listener; omitted for an unbounded queue."""


class _PsycopgEventStoreMixin:
    __slots__ = ()
    extension_config_options = (
        PostgresEventQueueStoreBase.extension_config_options
        | PostgresEventQueueStoreBase.postgres_storage_options
        | frozenset({"listener_queue_capacity"})
    )

    def _table_clause(self) -> str:
        """Return explicitly configured PostgreSQL table tuning options."""
        return build_postgres_storage_params_sql(self.settings, include_autovacuum=True, section="events")  # type: ignore[attr-defined]


class PsycopgSyncEventQueueStore(_PsycopgEventStoreMixin, PostgresEventQueueStoreBase[PsycopgSyncConfig]):
    """Queue DDL for psycopg synchronous configs."""

    __slots__ = ()


class PsycopgAsyncEventQueueStore(_PsycopgEventStoreMixin, PostgresEventQueueStoreBase[PsycopgAsyncConfig]):
    """Queue DDL for psycopg async configs."""

    __slots__ = ()
