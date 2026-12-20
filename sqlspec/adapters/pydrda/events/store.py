"""IBM Db2 pyDRDA event queue store implementation."""

from typing import TYPE_CHECKING, ClassVar

from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import split_db2_table_name
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.extensions.events._store import Db2EventQueueStoreBase

if TYPE_CHECKING:
    from sqlspec.migrations.schema import DropStatement

__all__ = ("PydrdaAsyncEventQueueStore", "PydrdaSyncEventQueueStore")


class _PydrdaEventStoreMixin:
    """Db2 LUW catalog hooks for sync and async pyDRDA event queue stores."""

    __slots__ = ()

    if TYPE_CHECKING:

        @property
        def table_name(self) -> str: ...

        def drop_statements(self) -> list[str]: ...

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop statements for the queue table."""
        return [build_guarded_drop_table(self.table_name, statement) for statement in self.drop_statements()]

    def _index_existence_target(self) -> tuple[str | None, str]:
        """Return the upper-folded catalog schema and table used to check for the queue index."""
        return split_db2_table_name(self.table_name.upper())


class PydrdaSyncEventQueueStore(_PydrdaEventStoreMixin, Db2EventQueueStoreBase[PydrdaSyncConfig]):
    """IBM Db2 pyDRDA event queue store for synchronous configs."""

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "pydrda"


class PydrdaAsyncEventQueueStore(_PydrdaEventStoreMixin, Db2EventQueueStoreBase[PydrdaAsyncConfig]):
    """IBM Db2 pyDRDA event queue store for asynchronous configs."""

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "pydrda"
