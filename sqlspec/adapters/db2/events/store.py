"""IBM Db2 event queue store implementation."""

from typing import TYPE_CHECKING

from sqlspec.adapters.db2.config import Db2AsyncConfig, Db2SyncConfig
from sqlspec.adapters.db2.core import split_db2_table_name
from sqlspec.adapters.db2.migrations import build_guarded_drop_table
from sqlspec.extensions.events._store import Db2EventQueueStoreBase

if TYPE_CHECKING:
    from sqlspec.migrations.schema import DropStatement

__all__ = ("Db2AsyncEventQueueStore", "Db2SyncEventQueueStore")


class _Db2EventStoreMixin:
    """Db2 LUW catalog hooks for sync and async event queue stores."""

    __slots__ = ()

    if TYPE_CHECKING:

        @property
        def table_name(self) -> str: ...

        def drop_statements(self) -> "list[str]": ...

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop for the queue table."""
        return [build_guarded_drop_table(self.table_name, statement) for statement in self.drop_statements()]

    def _index_existence_target(self) -> "tuple[str | None, str]":
        """Return the upper-folded catalog schema and table used to check for the queue index."""
        return split_db2_table_name(self.table_name.upper())


class Db2SyncEventQueueStore(_Db2EventStoreMixin, Db2EventQueueStoreBase[Db2SyncConfig]):
    """IBM Db2 event queue store for synchronous configs."""

    __slots__ = ()


class Db2AsyncEventQueueStore(_Db2EventStoreMixin, Db2EventQueueStoreBase[Db2AsyncConfig]):
    """IBM Db2 event queue store for asynchronous configs."""

    __slots__ = ()
