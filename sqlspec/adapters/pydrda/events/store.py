"""IBM Db2 pyDRDA event queue store implementation."""

from typing import TYPE_CHECKING, ClassVar, Final

from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import split_db2_table_name
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.extensions.events import BaseEventQueueStore

if TYPE_CHECKING:
    from sqlspec.migrations.schema import DropStatement

__all__ = ("PydrdaAsyncEventQueueStore", "PydrdaSyncEventQueueStore")

PYDRDA_EVENT_TABLE_DDL: Final[str] = (
    "CREATE TABLE {table} (event_id VARCHAR(64) NOT NULL PRIMARY KEY, channel VARCHAR(128) NOT NULL, "
    "payload_json VARCHAR(2048) NOT NULL, metadata_json VARCHAR(1024), status VARCHAR(32) NOT NULL DEFAULT 'pending', "
    "available_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, lease_expires_at TIMESTAMP, "
    "attempts INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
    "acknowledged_at TIMESTAMP)"
)


class _PydrdaEventStoreMixin:
    """Db2 LUW DDL hooks for sync and async pyDRDA event queue stores.

    The queue table is created with plain ``CREATE TABLE`` and ``CREATE INDEX`` statements;
    the events migration checks the catalog for the table and index before running them.
    """

    __slots__ = ()

    if TYPE_CHECKING:

        @property
        def table_name(self) -> str: ...

        def drop_statements(self) -> list[str]: ...

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop statements for the queue table."""
        return [build_guarded_drop_table(self.table_name, statement) for statement in self.drop_statements()]

    def _column_types(self) -> tuple[str, str, str]:
        """Return the payload, metadata, and timestamp column types."""
        return "VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP"

    def _table_ddl(self) -> str:
        """Return the queue table DDL with a NOT NULL primary key."""
        return PYDRDA_EVENT_TABLE_DDL.format(table=self.table_name)

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Return the CREATE statement unchanged; existence is checked in the catalog."""
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        """Return the DROP statement unchanged."""
        return statement

    def _index_existence_target(self) -> tuple[str | None, str]:
        """Return the catalog schema and table used to check for the queue index.

        The queue DDL writes the table name unquoted, so both parts are upper-folded.
        """
        return split_db2_table_name(self.table_name.upper())


class PydrdaSyncEventQueueStore(_PydrdaEventStoreMixin, BaseEventQueueStore[PydrdaSyncConfig]):
    """IBM Db2 pyDRDA event queue store for synchronous configs."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"


class PydrdaAsyncEventQueueStore(_PydrdaEventStoreMixin, BaseEventQueueStore[PydrdaAsyncConfig]):
    """IBM Db2 pyDRDA event queue store for asynchronous configs."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"
