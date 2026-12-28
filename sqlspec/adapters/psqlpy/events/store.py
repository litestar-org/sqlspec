"""Psqlpy event queue store."""

from typing import NotRequired

from sqlspec.adapters.psqlpy.config import PsqlpyConfig
from sqlspec.adapters.psqlpy.core import build_postgres_storage_params_sql
from sqlspec.config import EventsConfig
from sqlspec.extensions.events._store import PostgresEventQueueStoreBase

__all__ = ("PsqlpyEventQueueStore", "PsqlpyEventsConfig")


class PsqlpyEventsConfig(EventsConfig):
    """Psqlpy events settings for queue storage and supported native transports."""

    fillfactor: NotRequired[int]
    """PostgreSQL queue-table fillfactor; omitted to use the server default."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """PostgreSQL queue vacuum threshold fraction; omitted to use the server default."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """PostgreSQL queue analyze threshold fraction; omitted to use the server default."""

    listener_queue_capacity: NotRequired[int]
    """Maximum buffered notifications per native listener; omitted for an unbounded queue."""


class PsqlpyEventQueueStore(PostgresEventQueueStoreBase[PsqlpyConfig]):
    """Provide PostgreSQL column mappings for the queue table."""

    __slots__ = ()
    extension_config_options = (
        PostgresEventQueueStoreBase.extension_config_options
        | PostgresEventQueueStoreBase.postgres_storage_options
        | frozenset({"listener_queue_capacity"})
    )

    def _table_clause(self) -> str:
        """Return explicitly configured PostgreSQL table tuning options."""
        return build_postgres_storage_params_sql(self.settings, include_autovacuum=True, section="events")
