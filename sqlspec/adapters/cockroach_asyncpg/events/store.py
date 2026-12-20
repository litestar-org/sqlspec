"""CockroachDB event queue store for asyncpg driver."""

from sqlspec.adapters.cockroach_asyncpg.config import CockroachAsyncpgConfig
from sqlspec.extensions.events._store import PostgresEventQueueStoreBase

__all__ = ("CockroachAsyncpgEventQueueStore",)


class CockroachAsyncpgEventQueueStore(PostgresEventQueueStoreBase[CockroachAsyncpgConfig]):
    """Queue DDL for CockroachDB asyncpg configs."""

    __slots__ = ()
