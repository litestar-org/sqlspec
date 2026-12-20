"""DuckDB event queue store."""

from sqlspec.adapters.duckdb.config import DuckDBConfig
from sqlspec.extensions.events import BaseEventQueueStore

__all__ = ("DuckDBEventQueueStore",)


class DuckDBEventQueueStore(BaseEventQueueStore[DuckDBConfig]):
    """DuckDB event queue store with native JSON support."""

    __slots__ = ()
    column_types = ("JSON", "JSON", "TIMESTAMP")
