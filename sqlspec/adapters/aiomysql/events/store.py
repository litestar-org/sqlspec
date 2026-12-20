"""aiomysql event queue store with MySQL-specific DDL."""

from sqlspec.adapters.aiomysql.config import AiomysqlConfig
from sqlspec.extensions.events._store import MySQLEventQueueStoreBase

__all__ = ("AiomysqlEventQueueStore",)


class AiomysqlEventQueueStore(MySQLEventQueueStoreBase[AiomysqlConfig]):
    """MySQL-specific event queue store using JSON payloads and DATETIME(6) timestamps."""

    __slots__ = ()
