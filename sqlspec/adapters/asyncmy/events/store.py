"""AsyncMy event queue store with MySQL-specific DDL."""

from sqlspec.adapters.asyncmy.config import AsyncmyConfig
from sqlspec.extensions.events._store import MySQLEventQueueStoreBase

__all__ = ("AsyncmyEventQueueStore",)


class AsyncmyEventQueueStore(MySQLEventQueueStoreBase[AsyncmyConfig]):
    """MySQL-specific event queue store using JSON payloads and DATETIME(6) timestamps."""

    __slots__ = ()
