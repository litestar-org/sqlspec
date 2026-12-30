"""Oracle-specific migration implementations.

This module provides Oracle Database-specific overrides for migration functionality
to handle Oracle's unique SQL syntax requirements.
"""

import getpass
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from mypy_extensions import mypyc_attr, trait

from sqlspec.adapters.oracledb.core import format_table_identifier
from sqlspec.builder._ddl import CreateTable
from sqlspec.builder._factory import sql
from sqlspec.builder._select import Select
from sqlspec.migrations.tracker import (
    AsyncMigrationTracker,
    SyncMigrationTracker,
    _log_migration_recorded,
    _log_migration_removed,
    _log_version_updated,
)
from sqlspec.migrations.version import parse_version
from sqlspec.utils._console import create_console
from sqlspec.utils.logging import get_logger
from sqlspec.utils.text import normalize_identifier, quote_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase
    from sqlspec.migrations.base import AppliedMigrationRecord

__all__ = ("OracleAsyncMigrationTracker", "OracleSyncMigrationTracker")

logger: Final = get_logger("sqlspec.migrations.oracle")
_console: Any = None


@trait
@mypyc_attr(allow_interpreted_subclasses=True)
class OracleMigrationTrackerMixin:
    """Mixin providing Oracle-specific migration table creation and querying.

    Oracle has unique identifier handling rules:
        - Unquoted identifiers are case-insensitive and stored as UPPERCASE
        - Quoted identifiers are case-sensitive and stored exactly as written

    This mixin overrides SQL builder methods to add quoted identifiers for
    all column references, ensuring they match the lowercase column names
    created by the migration table.
    """

    __slots__ = ()

    version_table: str
    version_table_name: str
    version_table_schema: str | None

    @staticmethod
    def _quote_oracle_identifier(identifier: str) -> str:
        """Return a quoted Oracle identifier after dialect normalization."""
        return quote_identifier(normalize_identifier(identifier, "oracle"))

    def _qualify_version_table(self, version_table_name: str, version_table_schema: str | None) -> str:
        """Return a safely quoted Oracle tracker table name."""
        quoted_table_name = self._quote_oracle_identifier(version_table_name)
        if version_table_schema:
            return f"{self._quote_oracle_identifier(version_table_schema)}.{quoted_table_name}"
        return quoted_table_name

    def _escaped_plsql_version_table(self) -> str:
        """Validate version_table and escape single quotes for PL/SQL string literals."""
        formatted_table = format_table_identifier(self.version_table)
        return formatted_table.replace("'", "''")

    def _tracking_table_ddl(self) -> CreateTable:
        """Get Oracle-specific SQL builder for creating the tracking table.

        Oracle doesn't support:
        - CREATE TABLE IF NOT EXISTS (need try/catch logic)
        - TEXT type (use VARCHAR2)
        - DEFAULT before NOT NULL is required

        Returns:
            SQL builder object for Oracle table creation.
        """
        return (
            CreateTable(self.version_table)
            .column("version_num", "VARCHAR2(32)", primary_key=True)
            .column("version_type", "VARCHAR2(16)")
            .column("execution_sequence", "INTEGER")
            .column("description", "VARCHAR2(2000)")
            .column("applied_at", "TIMESTAMP", default="CURRENT_TIMESTAMP")
            .column("execution_time_ms", "INTEGER")
            .column("checksum", "VARCHAR2(64)")
            .column("down_checksum", "VARCHAR2(64)")
            .column("applied_by", "VARCHAR2(255)")
            .column("replaces", "VARCHAR2(4000)")
        )

    def _current_version_query(self) -> Select:
        """Get Oracle-specific SQL for retrieving current version.

        Uses uppercase column names with lowercase aliases to match Python expectations.
        Oracle stores unquoted identifiers as UPPERCASE, so we query UPPERCASE columns
        and alias them as quoted "lowercase" for result consistency.

        Returns:
            SQL builder object for version query.
        """
        return (
            sql
            .select('VERSION_NUM AS "version_num"')
            .from_(self.version_table)
            .order_by("EXECUTION_SEQUENCE DESC")
            .limit(1)
        )

    def _applied_migrations_query(self, *, include_down_checksum: bool = True) -> Select:
        """Get Oracle-specific SQL for retrieving all applied migrations.

        Uses uppercase column names with lowercase aliases to match Python expectations.
        Oracle stores unquoted identifiers as UPPERCASE, so we query UPPERCASE columns
        and alias them as quoted "lowercase" for result consistency.

        Args:
            include_down_checksum: Whether to include ``DOWN_CHECKSUM`` in the SELECT list.

        Returns:
            SQL builder object for migrations query.
        """
        columns = [
            'VERSION_NUM AS "version_num"',
            'VERSION_TYPE AS "version_type"',
            'EXECUTION_SEQUENCE AS "execution_sequence"',
            'DESCRIPTION AS "description"',
            'APPLIED_AT AS "applied_at"',
            'EXECUTION_TIME_MS AS "execution_time_ms"',
            'CHECKSUM AS "checksum"',
        ]
        if include_down_checksum:
            columns.append('DOWN_CHECKSUM AS "down_checksum"')
        columns.extend(['APPLIED_BY AS "applied_by"', 'REPLACES AS "replaces"'])
        return sql.select(*columns).from_(self.version_table).order_by("EXECUTION_SEQUENCE")

    def _next_execution_sequence_query(self) -> Select:
        """Get Oracle-specific SQL for retrieving next execution sequence.

        Uses uppercase column names with lowercase alias to match Python expectations.
        Oracle stores unquoted identifiers as UPPERCASE, so we query UPPERCASE columns
        and alias them as quoted "lowercase" for result consistency.

        Returns:
            SQL builder object for sequence query.
        """
        return sql.select('COALESCE(MAX(EXECUTION_SEQUENCE), 0) + 1 AS "next_seq"').from_(self.version_table)

    def _check_versions_query(self, versions: "list[str]") -> Select:
        """Get Oracle-specific SQL for checking which of ``versions`` are recorded.

        Aliases the UPPERCASE column as quoted lowercase so squash reconciliation can read
        ``version_num`` from the result rows.

        Args:
            versions: Version strings to look up.

        Returns:
            SQL builder object for the version existence query.
        """
        return sql.select('VERSION_NUM AS "version_num"').from_(self.version_table).where_in("VERSION_NUM", versions)

    def _applied_by(self) -> str:
        """Return the operating-system user recorded as having applied a migration."""
        return getpass.getuser()

    def _create_tracking_table_script(self) -> str:
        """Return the PL/SQL block that creates the Oracle tracking table if missing."""
        escaped_table = self._escaped_plsql_version_table()
        return f"""
        BEGIN
            EXECUTE IMMEDIATE '
            CREATE TABLE {escaped_table} (
                version_num VARCHAR2(32) PRIMARY KEY,
                version_type VARCHAR2(16),
                execution_sequence INTEGER,
                description VARCHAR2(2000),
                applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                execution_time_ms INTEGER,
                checksum VARCHAR2(64),
                down_checksum VARCHAR2(64),
                applied_by VARCHAR2(255),
                replaces VARCHAR2(4000)
            )';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE = -955 THEN
                    NULL; -- Table already exists
                ELSE
                    RAISE;
                END IF;
        END;
        """

    def _add_column_sql(self, column_name: str) -> "str | None":
        """Return the ALTER TABLE DDL for a missing migration-tracker column, or None if unknown."""
        target_create = self._tracking_table_ddl()
        column_def = next((col for col in target_create.columns if col.name.lower() == column_name), None)

        if not column_def:
            return None

        formatted_table = format_table_identifier(self.version_table)
        quoted_col = self._quote_oracle_identifier(column_def.name)
        default_clause = f" DEFAULT {column_def.default}" if column_def.default else ""
        not_null_clause = " NOT NULL" if column_def.not_null else ""

        return f"""
            ALTER TABLE {formatted_table}
            ADD {quoted_col} {column_def.dtype}{default_clause}{not_null_clause}
        """


@mypyc_attr(allow_interpreted_subclasses=True)
class OracleSyncMigrationTracker(SyncMigrationTracker, OracleMigrationTrackerMixin):
    """Oracle-specific sync migration tracker."""

    uses_explicit_applied_columns: ClassVar[bool] = True

    def ensure_tracking_table(self, driver: "SyncDriverAdapterBase") -> None:
        """Create the migration tracking table if it doesn't exist.

        Uses a PL/SQL block to make the operation atomic and prevent race conditions.
        Also checks for and adds missing columns to support schema migrations.

        Args:
            driver: The database driver to use.
        """
        create_script = self._create_tracking_table_script()
        driver.execute_script(create_script)
        driver.commit()

        self._migrate_schema_if_needed(driver)

    def get_current_version(self, driver: "SyncDriverAdapterBase") -> "str | None":
        """Get the latest applied migration version.

        Args:
            driver: The database driver to use.

        Returns:
            The current migration version or None if no migrations applied.
        """
        result = driver.execute(self._current_version_query())
        data = result.get_data()
        return data[0]["version_num"] if data else None

    def get_applied_migrations(
        self, driver: "SyncDriverAdapterBase", *, include_down_checksum: bool = True
    ) -> "list[AppliedMigrationRecord]":
        """Get all applied migrations in order.

        Args:
            driver: The database driver to use.
            include_down_checksum: Whether to select ``DOWN_CHECKSUM``.

        Returns:
            List of migration records as dictionaries with lowercase keys.
        """
        result = driver.execute(self._applied_migrations_query(include_down_checksum=include_down_checksum))
        return cast("list[AppliedMigrationRecord]", result.get_data())

    def record_migration(
        self,
        driver: "SyncDriverAdapterBase",
        version: str,
        description: str,
        execution_time_ms: int,
        checksum: str,
        *,
        down_checksum: "str | None" = None,
        commit: bool = True,
        replaces: "Sequence[str] | None" = None,
    ) -> None:
        """Record a successfully applied migration.

        Squashed migrations persist their replaced versions in the ``replaces`` column so
        multi-environment reconciliation can recognize fully applied pre-squash histories.

        Args:
            driver: The database driver to use.
            version: Version number of the migration.
            description: Description of the migration.
            execution_time_ms: Execution time in milliseconds.
            checksum: SHA-256 checksum of the migration upgrade content.
            down_checksum: Optional SHA-256 checksum of the downgrade content.
            commit: Whether to commit the transaction after recording.
            replaces: Optional sequence of replaced migration versions for squashed migrations.
        """
        applied_by = self._applied_by()
        version_type = self._derive_version_type(version)

        next_seq_result = driver.execute(self._next_execution_sequence_query())
        seq_data = next_seq_result.get_data()
        execution_sequence = seq_data[0]["next_seq"] if seq_data else 1

        record_sql = self._record_statement(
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
        driver.execute(record_sql)
        if commit:
            driver.commit()
        _log_migration_recorded(driver, version)

    def remove_migration(self, driver: "SyncDriverAdapterBase", version: str, *, commit: bool = True) -> None:
        """Remove a migration record.

        Args:
            driver: The database driver to use.
            version: Version number to remove.
            commit: Whether to commit the transaction after removal.
        """
        remove_sql = self._remove_migration_statement(version)
        driver.execute(remove_sql)
        if commit:
            driver.commit()
        _log_migration_removed(driver, version)

    def update_version_record(
        self,
        driver: "SyncDriverAdapterBase",
        old_version: str,
        new_version: str,
        applied_versions: "set[str] | None" = None,
        *,
        commit: bool = True,
    ) -> None:
        """Update migration version record from timestamp to sequential.

        Updates version_num and version_type while preserving execution_sequence,
        applied_at, and other tracking metadata. Used during fix command.

        Idempotent: If the version is already updated, logs and continues without error.
        This allows fix command to be safely re-run after pulling changes.

        Args:
            driver: The database driver to use.
            old_version: Current timestamp version string.
            new_version: New sequential version string.
            applied_versions: Previously loaded version set for batch reuse.
            commit: Whether to commit after updating the tracking record.

        Raises:
            ValueError: If neither old_version nor new_version found in database.
        """
        parsed_new_version = parse_version(new_version)
        new_version_type = parsed_new_version.type.value

        result = driver.execute(self._update_version_statement(old_version, new_version, new_version_type))

        if result.rows_affected == 0:
            if applied_versions is None:
                check_result = driver.execute(self._applied_migrations_query())
                applied_versions = (
                    {row["version_num"] for row in check_result.get_data()} if check_result.data else set()
                )

            if new_version in applied_versions:
                logger.debug("Version already updated: %s -> %s", old_version, new_version)
                return

            msg = f"Migration {old_version} not found in database for update to {new_version}"
            raise ValueError(msg)

        if commit:
            driver.commit()
        _log_version_updated(driver, old_version, new_version)

    def _qualify_version_table(self, version_table_name: str, version_table_schema: str | None) -> str:
        return OracleMigrationTrackerMixin._qualify_version_table(self, version_table_name, version_table_schema)

    def _tracking_table_ddl(self) -> CreateTable:
        return OracleMigrationTrackerMixin._tracking_table_ddl(self)

    def _current_version_query(self) -> Select:
        return OracleMigrationTrackerMixin._current_version_query(self)

    def _applied_migrations_query(self, *, include_down_checksum: bool = True) -> Select:
        return OracleMigrationTrackerMixin._applied_migrations_query(self, include_down_checksum=include_down_checksum)

    def _next_execution_sequence_query(self) -> Select:
        return OracleMigrationTrackerMixin._next_execution_sequence_query(self)

    def _check_versions_query(self, versions: "list[str]") -> Select:
        return OracleMigrationTrackerMixin._check_versions_query(self, versions)

    def _applied_by(self) -> str:
        return OracleMigrationTrackerMixin._applied_by(self)

    def _migrate_schema_if_needed(self, driver: "SyncDriverAdapterBase") -> None:
        """Check for and add any missing columns to the tracking table.

        Uses the driver's data dictionary to query existing columns from Oracle's
        USER_TAB_COLUMNS metadata table.

        Args:
            driver: The database driver to use.
        """
        try:
            if self.version_table_schema:
                columns_data = driver.data_dictionary.get_columns(
                    driver, self.version_table_name, schema=self.version_table_schema
                )
            else:
                columns_data = driver.data_dictionary.get_columns(driver, self.version_table_name)
            existing_columns = {str(row["column_name"]).upper() for row in columns_data}
            missing_columns = self._detect_missing_columns(existing_columns)

            if not missing_columns:
                logger.debug("Migration tracking table schema is up-to-date")
                return

            if self._should_echo():
                _get_console().print(
                    f"[cyan]Migrating tracking table schema, adding columns: {', '.join(sorted(missing_columns))}[/]"
                )

            for col_name in sorted(missing_columns):
                self._add_column(driver, col_name)

            driver.commit()
            if self._should_echo():
                _get_console().print("[green]Migration tracking table schema updated successfully[/]")

        except Exception as e:
            logger.warning("Could not check or migrate tracking table schema: %s", e)

    def _add_column(self, driver: "SyncDriverAdapterBase", column_name: str) -> None:
        """Add a single column to the tracking table.

        Args:
            driver: The database driver to use.
            column_name: Name of the column to add (lowercase).
        """
        alter_sql = self._add_column_sql(column_name)
        if not alter_sql:
            return

        driver.execute(alter_sql)
        logger.debug("Added column %s to tracking table", column_name)


@mypyc_attr(allow_interpreted_subclasses=True)
class OracleAsyncMigrationTracker(AsyncMigrationTracker, OracleMigrationTrackerMixin):
    """Oracle-specific async migration tracker."""

    uses_explicit_applied_columns: ClassVar[bool] = True

    async def ensure_tracking_table(self, driver: "AsyncDriverAdapterBase") -> None:
        """Create the migration tracking table if it doesn't exist.

        Uses a PL/SQL block to make the operation atomic and prevent race conditions.
        Also checks for and adds missing columns to support schema migrations.

        Args:
            driver: The database driver to use.
        """
        create_script = self._create_tracking_table_script()
        await driver.execute_script(create_script)
        await driver.commit()

        await self._migrate_schema_if_needed(driver)

    async def get_current_version(self, driver: "AsyncDriverAdapterBase") -> "str | None":
        """Get the latest applied migration version.

        Args:
            driver: The database driver to use.

        Returns:
            The current migration version or None if no migrations applied.
        """
        result = await driver.execute(self._current_version_query())
        data = result.get_data()
        return data[0]["version_num"] if data else None

    async def get_applied_migrations(
        self, driver: "AsyncDriverAdapterBase", *, include_down_checksum: bool = True
    ) -> "list[AppliedMigrationRecord]":
        """Get all applied migrations in order.

        Args:
            driver: The database driver to use.
            include_down_checksum: Whether to select ``DOWN_CHECKSUM``.

        Returns:
            List of migration records as dictionaries with lowercase keys.
        """
        result = await driver.execute(self._applied_migrations_query(include_down_checksum=include_down_checksum))
        return cast("list[AppliedMigrationRecord]", result.get_data())

    async def record_migration(
        self,
        driver: "AsyncDriverAdapterBase",
        version: str,
        description: str,
        execution_time_ms: int,
        checksum: str,
        *,
        down_checksum: "str | None" = None,
        commit: bool = True,
        replaces: "Sequence[str] | None" = None,
    ) -> None:
        """Record a successfully applied migration.

        Squashed migrations persist their replaced versions in the ``replaces`` column so
        multi-environment reconciliation can recognize fully applied pre-squash histories.

        Args:
            driver: The database driver to use.
            version: Version number of the migration.
            description: Description of the migration.
            execution_time_ms: Execution time in milliseconds.
            checksum: SHA-256 checksum of the migration upgrade content.
            down_checksum: Optional SHA-256 checksum of the downgrade content.
            commit: Whether to commit the transaction after recording.
            replaces: Optional sequence of replaced migration versions for squashed migrations.
        """

        applied_by = self._applied_by()
        version_type = self._derive_version_type(version)

        next_seq_result = await driver.execute(self._next_execution_sequence_query())
        seq_data = next_seq_result.get_data()
        execution_sequence = seq_data[0]["next_seq"] if seq_data else 1

        record_sql = self._record_statement(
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
        await driver.execute(record_sql)
        if commit:
            await driver.commit()
        _log_migration_recorded(driver, version)

    async def remove_migration(self, driver: "AsyncDriverAdapterBase", version: str, *, commit: bool = True) -> None:
        """Remove a migration record.

        Args:
            driver: The database driver to use.
            version: Version number to remove.
            commit: Whether to commit the transaction after removal.
        """
        remove_sql = self._remove_migration_statement(version)
        await driver.execute(remove_sql)
        if commit:
            await driver.commit()
        _log_migration_removed(driver, version)

    async def update_version_record(
        self,
        driver: "AsyncDriverAdapterBase",
        old_version: str,
        new_version: str,
        applied_versions: "set[str] | None" = None,
        *,
        commit: bool = True,
    ) -> None:
        """Update migration version record from timestamp to sequential.

        Updates version_num and version_type while preserving execution_sequence,
        applied_at, and other tracking metadata. Used during fix command.

        Idempotent: If the version is already updated, logs and continues without error.
        This allows fix command to be safely re-run after pulling changes.

        Args:
            driver: The database driver to use.
            old_version: Current timestamp version string.
            new_version: New sequential version string.
            applied_versions: Previously loaded version set for batch reuse.
            commit: Whether to commit after updating the tracking record.

        Raises:
            ValueError: If neither old_version nor new_version found in database.
        """
        parsed_new_version = parse_version(new_version)
        new_version_type = parsed_new_version.type.value

        result = await driver.execute(self._update_version_statement(old_version, new_version, new_version_type))

        if result.rows_affected == 0:
            if applied_versions is None:
                check_result = await driver.execute(self._applied_migrations_query())
                applied_versions = (
                    {row["version_num"] for row in check_result.get_data()} if check_result.data else set()
                )

            if new_version in applied_versions:
                logger.debug("Version already updated: %s -> %s", old_version, new_version)
                return

            msg = f"Migration {old_version} not found in database for update to {new_version}"
            raise ValueError(msg)

        if commit:
            await driver.commit()
        _log_version_updated(driver, old_version, new_version)

    def _qualify_version_table(self, version_table_name: str, version_table_schema: str | None) -> str:
        return OracleMigrationTrackerMixin._qualify_version_table(self, version_table_name, version_table_schema)

    def _tracking_table_ddl(self) -> CreateTable:
        return OracleMigrationTrackerMixin._tracking_table_ddl(self)

    def _current_version_query(self) -> Select:
        return OracleMigrationTrackerMixin._current_version_query(self)

    def _applied_migrations_query(self, *, include_down_checksum: bool = True) -> Select:
        return OracleMigrationTrackerMixin._applied_migrations_query(self, include_down_checksum=include_down_checksum)

    def _next_execution_sequence_query(self) -> Select:
        return OracleMigrationTrackerMixin._next_execution_sequence_query(self)

    def _check_versions_query(self, versions: "list[str]") -> Select:
        return OracleMigrationTrackerMixin._check_versions_query(self, versions)

    def _applied_by(self) -> str:
        return OracleMigrationTrackerMixin._applied_by(self)

    async def _migrate_schema_if_needed(self, driver: "AsyncDriverAdapterBase") -> None:
        """Check for and add any missing columns to the tracking table.

        Uses the driver's data dictionary to query existing columns from Oracle's
        USER_TAB_COLUMNS metadata table.

        Args:
            driver: The database driver to use.
        """
        try:
            if self.version_table_schema:
                columns_data = await driver.data_dictionary.get_columns(
                    driver, self.version_table_name, schema=self.version_table_schema
                )
            else:
                columns_data = await driver.data_dictionary.get_columns(driver, self.version_table_name)
            existing_columns = {str(row["column_name"]).upper() for row in columns_data}
            missing_columns = self._detect_missing_columns(existing_columns)

            if not missing_columns:
                logger.debug("Migration tracking table schema is up-to-date")
                return

            if self._should_echo():
                _get_console().print(
                    f"[cyan]Migrating tracking table schema, adding columns: {', '.join(sorted(missing_columns))}[/]"
                )

            for col_name in sorted(missing_columns):
                await self._add_column(driver, col_name)

            await driver.commit()
            if self._should_echo():
                _get_console().print("[green]Migration tracking table schema updated successfully[/]")

        except Exception as e:
            logger.warning("Could not check or migrate tracking table schema: %s", e)

    async def _add_column(self, driver: "AsyncDriverAdapterBase", column_name: str) -> None:
        """Add a single column to the tracking table.

        Args:
            driver: The database driver to use.
            column_name: Name of the column to add (lowercase).
        """
        alter_sql = self._add_column_sql(column_name)
        if not alter_sql:
            return

        await driver.execute(alter_sql)
        logger.debug("Added column %s to tracking table", column_name)


def _get_console() -> Any:
    global _console
    if _console is None:
        _console = create_console()
    return _console
