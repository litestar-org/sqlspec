"""Pg8000 event queue store for PostgreSQL JSONB storage."""

from typing import ClassVar, NotRequired

from sqlspec.adapters.pg8000.config import Pg8000Config
from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql
from sqlspec.config import EventsConfig
from sqlspec.extensions.events import BaseEventQueueStore

__all__ = ("Pg8000EventQueueStore", "Pg8000EventsConfig")


class Pg8000EventsConfig(EventsConfig):
    """Pg8000 events settings for queue table storage."""

    fillfactor: NotRequired[int]
    """PostgreSQL queue-table fillfactor; omitted to use the server default."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """PostgreSQL queue vacuum threshold fraction; omitted to use the server default."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """PostgreSQL queue analyze threshold fraction; omitted to use the server default."""


class Pg8000EventQueueStore(BaseEventQueueStore[Pg8000Config]):
    """Queue DDL for pg8000 synchronous configs.

    PostgreSQL uses JSONB for efficient binary JSON storage with indexing support,
    and TIMESTAMPTZ for timezone-aware timestamps.
    """

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "pg8000"
    extension_config_options: ClassVar[frozenset[str]] = BaseEventQueueStore.extension_config_options | frozenset({
        "autovacuum_analyze_scale_factor",
        "autovacuum_vacuum_scale_factor",
        "fillfactor",
    })

    def _column_types(self) -> "tuple[str, str, str]":
        """Return PostgreSQL-optimized column types for the event queue.

        Returns:
            Tuple of (payload_type, metadata_type, timestamp_type).
        """
        return "JSONB", "JSONB", "TIMESTAMPTZ"

    def _table_clause(self) -> str:
        """Return explicitly configured PostgreSQL table tuning options."""
        return build_postgres_storage_params_sql(self.settings, include_autovacuum=True, section="events")
