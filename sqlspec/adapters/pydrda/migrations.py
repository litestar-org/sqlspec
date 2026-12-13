"""IBM Db2 DRDA (pydrda) migration trackers."""

from typing import TYPE_CHECKING

from mypy_extensions import mypyc_attr, trait

from sqlspec.adapters.pydrda.core import TABLE_EXISTS_SQL, split_db2_table_name
from sqlspec.adapters.pydrda.type_converter import utc_now
from sqlspec.builder._factory import sql
from sqlspec.migrations.schema import DropStatement, SchemaTarget
from sqlspec.migrations.tracker import AsyncMigrationTracker, SyncMigrationTracker
from sqlspec.utils.text import normalize_identifier, quote_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.builder._ddl import CreateTable
    from sqlspec.builder._insert import Insert
    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase

__all__ = (
    "PydrdaAsyncMigrationTracker",
    "PydrdaMigrationTrackerMixin",
    "PydrdaSyncMigrationTracker",
    "build_guarded_drop_table",
)


def build_guarded_drop_table(table_name: str, statement: str) -> DropStatement:
    """Return a DROP TABLE that runs only when ``SYSCAT.TABLES`` lists the table.

    Args:
        table_name: Table or schema.table name; unquoted parts are upper-folded for the catalog probe.
        statement: DROP statement to run.

    Returns:
        Catalog-probed drop for extension downgrades.
    """
    return DropStatement(statement, exists_sql=TABLE_EXISTS_SQL, exists_parameters=split_db2_table_name(table_name))


@trait
@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaMigrationTrackerMixin:
    """Db2 DRDA tracking-table DDL, catalog existence probe, and UTC audit timestamps."""

    __slots__ = ()

    version_table: str

    def catalog_schema_name(self) -> "str | None":
        """Return the tracking table's catalog schema in the form the Db2 data dictionary accepts.

        Returns:
            Schema name for metadata lookups, or None when the table is unqualified.
        """
        schema, _ = split_db2_table_name(self.version_table)
        return None if schema is None else self._dictionary_identifier(schema)

    @staticmethod
    def _dictionary_identifier(catalog_name: str) -> str:
        """Return a catalog name in the form the Db2 data dictionary resolves back to that exact name.

        Args:
            catalog_name: Exact name stored in the Db2 catalog.

        Returns:
            The name, quoted when the dictionary's normalization would otherwise change it.
        """
        return (
            catalog_name
            if normalize_identifier(catalog_name, "db2") == catalog_name
            else quote_identifier(catalog_name)
        )

    def _tracking_table_ddl(self) -> "CreateTable":
        """Return Db2 DDL for the migration tracking table.

        Returns:
            CREATE TABLE builder without an existence clause.
        """
        return (
            sql
            .create_table(self.version_table)
            .column("version_num", "VARCHAR(32)", primary_key=True, not_null=True)
            .column("version_type", "VARCHAR(16)")
            .column("execution_sequence", "INTEGER")
            .column("description", "VARCHAR(2000)")
            .column("applied_at", "TIMESTAMP", default="CURRENT_TIMESTAMP", not_null=True)
            .column("execution_time_ms", "INTEGER")
            .column("checksum", "VARCHAR(64)")
            .column("down_checksum", "VARCHAR(64)")
            .column("applied_by", "VARCHAR(255)")
            .column("replaces", "VARCHAR(1000)")
        )

    def _tracking_schema_target(self) -> SchemaTarget:
        """Return the schema target that reads the tracking table's columns by its catalog names.

        Returns:
            Target whose introspection names resolve to the table the DDL created.
        """
        target = SchemaTarget(self.version_table, self._tracking_table_ddl())
        schema, table = split_db2_table_name(self.version_table)
        target.table_name = self._dictionary_identifier(table)
        target.schema = None if schema is None else self._dictionary_identifier(schema)
        return target

    def _tracking_table_exists_sql(self) -> "tuple[str, tuple[str | None, str]]":
        """Return the catalog probe for the tracking table and its bound names.

        Unquoted identifiers are upper-folded while quoted identifiers keep their case, matching how
        Db2 catalogs the tracking table DDL.

        Returns:
            The probe SQL and its ``(schema, table)`` parameters; the schema is ``None`` for an
            unqualified table so the probe checks ``CURRENT SCHEMA``.
        """
        return TABLE_EXISTS_SQL, split_db2_table_name(self.version_table)

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str | None" = None,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        """Build an INSERT statement for a standard or squashed Db2 migration record."""
        columns = [
            "version_num",
            "version_type",
            "execution_sequence",
            "description",
            "applied_at",
            "execution_time_ms",
            "checksum",
            "applied_by",
        ]
        values: list[object] = [
            version,
            version_type,
            execution_sequence,
            description,
            utc_now(),
            execution_time_ms,
            checksum,
            applied_by,
        ]
        if down_checksum is not None:
            columns.append("down_checksum")
            values.append(down_checksum)
        if replaces:
            columns.append("replaces")
            values.append(replaces if isinstance(replaces, str) else ",".join(replaces))
        return sql.insert(self.version_table).columns(*columns).values(*values)

    def _record_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        """Return an INSERT for a migration record with a naive-UTC applied_at."""
        return self._record_statement(
            version=version,
            version_type=version_type,
            execution_sequence=execution_sequence,
            description=description,
            execution_time_ms=execution_time_ms,
            checksum=checksum,
            applied_by=applied_by,
            down_checksum=down_checksum,
        )

    def _record_squashed_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str",
        down_checksum: "str | None" = None,
    ) -> "Insert":
        """Return an INSERT for a squashed migration record with a naive-UTC applied_at."""
        return self._record_statement(
            version=version,
            version_type=version_type,
            execution_sequence=execution_sequence,
            description=description,
            execution_time_ms=execution_time_ms,
            checksum=checksum,
            applied_by=applied_by,
            replaces=replaces,
            down_checksum=down_checksum,
        )


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaSyncMigrationTracker(SyncMigrationTracker, PydrdaMigrationTrackerMixin):
    """Db2 DRDA synchronous migration tracker."""

    def catalog_schema_name(self) -> "str | None":
        """Delegate catalog schema normalization to the PyDRDA trait."""
        return PydrdaMigrationTrackerMixin.catalog_schema_name(self)

    def ensure_tracking_table(self, driver: "SyncDriverAdapterBase") -> None:
        """Create the tracking table when the catalog does not list it, then add missing columns.

        Args:
            driver: The database driver to use.
        """
        probe_sql, parameters = self._tracking_table_exists_sql()
        if driver.select_value_or_none(probe_sql, parameters) is None:
            driver.execute(self._tracking_table_ddl())
            self._safe_commit(driver)
        self._migrate_schema_if_needed(driver)

    def _tracking_table_ddl(self) -> "CreateTable":
        return PydrdaMigrationTrackerMixin._tracking_table_ddl(self)

    def _tracking_schema_target(self) -> SchemaTarget:
        return PydrdaMigrationTrackerMixin._tracking_schema_target(self)

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str | None" = None,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            replaces,
            down_checksum,
        )

    def _record_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_migration_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            down_checksum,
        )

    def _record_squashed_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str",
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_squashed_migration_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            replaces,
            down_checksum,
        )


@mypyc_attr(allow_interpreted_subclasses=True)
class PydrdaAsyncMigrationTracker(AsyncMigrationTracker, PydrdaMigrationTrackerMixin):
    """Db2 DRDA asynchronous migration tracker."""

    def catalog_schema_name(self) -> "str | None":
        """Delegate catalog schema normalization to the PyDRDA trait."""
        return PydrdaMigrationTrackerMixin.catalog_schema_name(self)

    async def ensure_tracking_table(self, driver: "AsyncDriverAdapterBase") -> None:
        """Create the tracking table when the catalog does not list it, then add missing columns.

        Args:
            driver: The async database driver to use.
        """
        probe_sql, parameters = self._tracking_table_exists_sql()
        if await driver.select_value_or_none(probe_sql, parameters) is None:
            await driver.execute(self._tracking_table_ddl())
            await self._safe_commit(driver)
        await self._migrate_schema_if_needed(driver)

    def _tracking_table_ddl(self) -> "CreateTable":
        return PydrdaMigrationTrackerMixin._tracking_table_ddl(self)

    def _tracking_schema_target(self) -> SchemaTarget:
        return PydrdaMigrationTrackerMixin._tracking_schema_target(self)

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str | None" = None,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            replaces,
            down_checksum,
        )

    def _record_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_migration_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            down_checksum,
        )

    def _record_squashed_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | str",
        down_checksum: "str | None" = None,
    ) -> "Insert":
        return PydrdaMigrationTrackerMixin._record_squashed_migration_statement(
            self,
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            replaces,
            down_checksum,
        )
