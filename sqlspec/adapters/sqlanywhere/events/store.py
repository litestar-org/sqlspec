"""SAP SQL Anywhere event queue store with SQL Anywhere-compatible DDL."""

from sqlspec.adapters.sqlanywhere.config import SqlanywhereConfig
from sqlspec.extensions.events import BaseEventQueueStore

__all__ = ("SqlanywhereEventQueueStore",)


class SqlanywhereEventQueueStore(BaseEventQueueStore[SqlanywhereConfig]):
    """SAP SQL Anywhere DDL hooks for the event queue store."""

    __slots__ = ()
    column_types = ("LONG VARCHAR", "LONG VARCHAR", "TIMESTAMP")
    long_string_type = "LONG VARCHAR"
    timestamp_default = "CURRENT UTC TIMESTAMP"
