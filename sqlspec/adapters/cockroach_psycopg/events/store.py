"""CockroachDB event queue stores for psycopg sync/async drivers."""

from sqlspec.adapters.cockroach_psycopg.config import CockroachPsycopgAsyncConfig, CockroachPsycopgSyncConfig
from sqlspec.extensions.events._store import PostgresEventQueueStoreBase

__all__ = ("CockroachPsycopgAsyncEventQueueStore", "CockroachPsycopgSyncEventQueueStore")


class CockroachPsycopgSyncEventQueueStore(PostgresEventQueueStoreBase[CockroachPsycopgSyncConfig]):
    """Queue DDL for CockroachDB psycopg synchronous configs."""

    __slots__ = ()


class CockroachPsycopgAsyncEventQueueStore(PostgresEventQueueStoreBase[CockroachPsycopgAsyncConfig]):
    """Queue DDL for CockroachDB psycopg async configs."""

    __slots__ = ()
