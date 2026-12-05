"""IBM Db2 DRDA (pydrda) ADK memory stores for synchronous and asynchronous configs."""

import contextlib
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from sqlspec.adapters.pydrda.adk._sql import (
    INDEX_EXISTS_SQL,
    TABLE_EXISTS_SQL,
    create_index_sql,
    create_missing_async,
    create_missing_sync,
    db2_schema_target,
    drop_table_sql,
    is_table_missing,
    memory_index_specs,
    memory_insert_row,
    memory_insert_sql,
    memory_record_from_row,
    memory_retention_statements,
    memory_row_key,
    memory_search_statement,
    memory_session_delete_statements,
    memory_table_ddl,
    reconcile_db2_indexes_async,
    reconcile_db2_indexes_sync,
    require_memory_enabled,
)
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.exceptions import SQLSpecError
from sqlspec.extensions.adk.memory import BaseAsyncADKMemoryStore, BaseSyncADKMemoryStore, StoredMemory

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.migrations.schema import DropStatement, SchemaTarget

__all__ = ("PydrdaAsyncADKMemoryStore", "PydrdaSyncADKMemoryStore")


class _PydrdaADKMemoryStoreMixin:
    """Memory-table index and drop builders shared by the pydrda ADK memory stores."""

    __slots__ = ()

    _max_table_name_parts: ClassVar[int] = 2

    if TYPE_CHECKING:
        _memory_table: str

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop for the memory table."""
        return [build_guarded_drop_table(self._memory_table, drop_table_sql(self._memory_table))]

    def _memory_index_specs(self) -> list[tuple[str, str, str]]:
        return memory_index_specs(self._memory_table)

    def _drop_memory_table_sql(self) -> list[str]:
        return [drop_table_sql(self._memory_table)]


class PydrdaSyncADKMemoryStore(_PydrdaADKMemoryStoreMixin, BaseSyncADKMemoryStore[PydrdaSyncConfig]):
    """IBM Db2 DRDA (pydrda) ADK memory store for synchronous configs."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"

    def create_tables(self) -> None:
        """Create the memory table and indexes the Db2 catalog does not list."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        if not self._enabled:
            return
        with self._config.provide_session() as driver:
            create_missing_sync(driver, TABLE_EXISTS_SQL, self._memory_table, self._memory_table_ddl())
            for index_name, index_table, columns in self._memory_index_specs():
                create_missing_sync(
                    driver,
                    INDEX_EXISTS_SQL,
                    index_name,
                    create_index_sql(index_table, index_name, columns),
                    table=index_table,
                )
            driver.commit()

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory entries in a single transaction, skipping duplicates by event_id."""
        require_memory_enabled(self._enabled)
        if not entries:
            return 0

        unique_entries = _deduplicate_entries(entries)
        inserted_count = 0
        insert_sql = memory_insert_sql(self._memory_table, self._owner_id_column_name)
        has_owner = self._owner_id_column_name is not None
        placeholders = ", ".join("?" for _ in unique_entries)
        existing_sql = (
            f"SELECT app_name, user_id, event_id FROM {self._memory_table} WHERE event_id IN ({placeholders})"
        )
        event_ids = tuple(entry["event_id"] for entry in unique_entries)

        with self._config.provide_session(transaction=True) as driver:
            try:
                existing_rows = driver.select(existing_sql, event_ids)
                existing_keys = {memory_row_key(row) for row in existing_rows}
                for entry in unique_entries:
                    if (entry["app_name"], entry["user_id"], entry["event_id"]) in existing_keys:
                        continue
                    driver.execute(insert_sql, memory_insert_row(entry, has_owner, owner_id))
                    inserted_count += 1
                driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    driver.rollback()
                raise
        return inserted_count

    def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: "Sequence[float] | None" = None,
    ) -> list[StoredMemory]:
        """Search memory entries with case-insensitive LOCATE matching."""
        del embedding
        require_memory_enabled(self._enabled)
        effective_limit = max(0, int(limit if limit is not None else self._max_results))
        if effective_limit == 0:
            return []
        sql, params = memory_search_statement(
            self._memory_table, query, app_name, user_id, scope_filter, effective_limit
        )
        try:
            rows = self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        return [memory_record_from_row(row) for row in rows]

    def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session using transactional count-then-delete."""
        return self._delete_counted(
            *memory_session_delete_statements(self._memory_table, session_id, app_name, user_id)
        )

    def delete_entries_older_than(self, days: int, app_name: str | None = None, scope: str | None = None) -> int:
        """Delete memory entries older than specified days using transactional count-then-delete."""
        return self._delete_counted(*memory_retention_statements(self._memory_table, days, app_name, scope))

    def get_schema_targets_sync(self, driver: Any) -> "list[SchemaTarget]":
        """Return Db2 memory-store SchemaTarget definitions without opening a session."""
        del driver
        return self._schema_targets()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing Db2 ADK memory indexes when enabled without committing."""
        if not self._enabled:
            return
        reconcile_db2_indexes_sync(driver, self._memory_index_specs())

    def _memory_table_ddl(self) -> str:
        return memory_table_ddl(self._memory_table, self._owner_id_column_ddl)

    def _schema_targets(self) -> "list[SchemaTarget]":
        """Build the Db2 SchemaTarget definition for the ADK memory table when enabled."""
        if not self._enabled:
            return []
        return [db2_schema_target(self._memory_table, self._memory_table_ddl())]

    def _execute_fetchall(self, sql: str, params: tuple[Any, ...] = (), *, read: bool = False) -> list[dict[str, Any]]:
        with self._provide_replica_session(primary=not read) as driver:
            return cast("list[dict[str, Any]]", driver.select(sql, params))

    def _delete_counted(self, count_sql: str, delete_sql: str, params: tuple[Any, ...]) -> int:
        """Count matching rows before deleting inside one transaction when pyDRDA returns rowcount -1."""
        try:
            with self._config.provide_session(transaction=True) as driver:
                try:
                    counted = int(driver.select_value(count_sql, params) or 0)
                    result = driver.execute(delete_sql, params)
                    driver.commit()
                except Exception:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    raise
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return 0
            raise
        return int(result.rows_affected) if result.rows_affected >= 0 else counted


class PydrdaAsyncADKMemoryStore(_PydrdaADKMemoryStoreMixin, BaseAsyncADKMemoryStore[PydrdaAsyncConfig]):
    """IBM Db2 DRDA (pydrda) ADK memory store for asynchronous configs."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"

    async def create_tables(self) -> None:
        """Create the memory table and indexes the Db2 catalog does not list."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return

        if not self._enabled:
            return
        async with self._config.provide_session() as driver:
            await create_missing_async(driver, TABLE_EXISTS_SQL, self._memory_table, await self._memory_table_ddl())
            for index_name, index_table, columns in self._memory_index_specs():
                await create_missing_async(
                    driver,
                    INDEX_EXISTS_SQL,
                    index_name,
                    create_index_sql(index_table, index_name, columns),
                    table=index_table,
                )
            await driver.commit()

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory entries in a single transaction, skipping duplicates by event_id."""
        require_memory_enabled(self._enabled)
        if not entries:
            return 0

        unique_entries = _deduplicate_entries(entries)
        inserted_count = 0
        insert_sql = memory_insert_sql(self._memory_table, self._owner_id_column_name)
        has_owner = self._owner_id_column_name is not None
        placeholders = ", ".join("?" for _ in unique_entries)
        existing_sql = (
            f"SELECT app_name, user_id, event_id FROM {self._memory_table} WHERE event_id IN ({placeholders})"
        )
        event_ids = tuple(entry["event_id"] for entry in unique_entries)

        async with self._config.provide_session(transaction=True) as driver:
            try:
                existing_rows = await driver.select(existing_sql, event_ids)
                existing_keys = {memory_row_key(row) for row in existing_rows}
                for entry in unique_entries:
                    if (entry["app_name"], entry["user_id"], entry["event_id"]) in existing_keys:
                        continue
                    await driver.execute(insert_sql, memory_insert_row(entry, has_owner, owner_id))
                    inserted_count += 1
                await driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    await driver.rollback()
                raise
        return inserted_count

    async def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: "Sequence[float] | None" = None,
    ) -> list[StoredMemory]:
        """Search memory entries with case-insensitive LOCATE matching."""
        del embedding
        require_memory_enabled(self._enabled)
        effective_limit = max(0, int(limit if limit is not None else self._max_results))
        if effective_limit == 0:
            return []
        sql, params = memory_search_statement(
            self._memory_table, query, app_name, user_id, scope_filter, effective_limit
        )
        try:
            rows = await self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        return [memory_record_from_row(row) for row in rows]

    async def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session using transactional count-then-delete."""
        return await self._delete_counted(
            *memory_session_delete_statements(self._memory_table, session_id, app_name, user_id)
        )

    async def delete_entries_older_than(self, days: int, app_name: str | None = None, scope: str | None = None) -> int:
        """Delete memory entries older than specified days using transactional count-then-delete."""
        return await self._delete_counted(*memory_retention_statements(self._memory_table, days, app_name, scope))

    async def get_schema_targets_async(self, driver: Any) -> "list[SchemaTarget]":
        """Return Db2 memory-store SchemaTarget definitions without opening a session."""
        del driver
        return await self._schema_targets()

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing Db2 ADK memory indexes when enabled without committing."""
        if not self._enabled:
            return
        await reconcile_db2_indexes_async(driver, self._memory_index_specs())

    async def _memory_table_ddl(self) -> str:
        return memory_table_ddl(self._memory_table, self._owner_id_column_ddl)

    async def _schema_targets(self) -> "list[SchemaTarget]":
        """Build the Db2 SchemaTarget definition for the ADK memory table when enabled."""
        if not self._enabled:
            return []
        return [db2_schema_target(self._memory_table, await self._memory_table_ddl())]

    async def _execute_fetchall(
        self, sql: str, params: tuple[Any, ...] = (), *, read: bool = False
    ) -> list[dict[str, Any]]:
        async with self._provide_replica_session(primary=not read) as driver:
            return cast("list[dict[str, Any]]", await driver.select(sql, params))

    async def _delete_counted(self, count_sql: str, delete_sql: str, params: tuple[Any, ...]) -> int:
        """Count matching rows before deleting inside one transaction when pyDRDA returns rowcount -1."""
        try:
            async with self._config.provide_session(transaction=True) as driver:
                try:
                    counted = int(await driver.select_value(count_sql, params) or 0)
                    result = await driver.execute(delete_sql, params)
                    await driver.commit()
                except Exception:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    raise
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return 0
            raise
        return int(result.rows_affected) if result.rows_affected >= 0 else counted


def _deduplicate_entries(entries: list[StoredMemory]) -> list[StoredMemory]:
    """Return entries with duplicate (app_name, user_id, event_id) keys removed while preserving order."""
    unique_entries: list[StoredMemory] = []
    seen_batch: set[tuple[str, str, str]] = set()
    for entry in entries:
        key = (entry["app_name"], entry["user_id"], entry["event_id"])
        if key not in seen_batch:
            seen_batch.add(key)
            unique_entries.append(entry)
    return unique_entries
