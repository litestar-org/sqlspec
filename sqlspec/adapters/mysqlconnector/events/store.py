"""MysqlConnector event queue store with MySQL-specific DDL."""

from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig, MysqlConnectorSyncConfig
from sqlspec.extensions.events._store import MySQLEventQueueStoreBase

__all__ = ("MysqlConnectorAsyncEventQueueStore", "MysqlConnectorSyncEventQueueStore")


class MysqlConnectorSyncEventQueueStore(MySQLEventQueueStoreBase[MysqlConnectorSyncConfig]):
    """Queue DDL for mysql-connector synchronous configs."""

    __slots__ = ()


class MysqlConnectorAsyncEventQueueStore(MySQLEventQueueStoreBase[MysqlConnectorAsyncConfig]):
    """Queue DDL for mysql-connector asynchronous configs."""

    __slots__ = ()
