"""PyMySQL event queue store with MySQL-specific DDL."""

from sqlspec.adapters.pymysql.config import PyMysqlConfig
from sqlspec.extensions.events._store import MySQLEventQueueStoreBase

__all__ = ("PyMysqlEventQueueStore",)


class PyMysqlEventQueueStore(MySQLEventQueueStoreBase[PyMysqlConfig]):
    """Queue DDL for PyMySQL configs using JSON payloads and DATETIME(6) timestamps."""

    __slots__ = ()
