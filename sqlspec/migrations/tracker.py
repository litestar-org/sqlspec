"""Migration version tracking for SQLSpec.

This module provides functionality to track applied migrations in the database.
"""

import importlib
import logging
from asyncio import sleep as _async_sleep
from collections.abc import Sequence
from contextlib import suppress
from time import monotonic as _monotonic
from time import sleep as _sleep
from time import time as _time
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import (
    DeadlockError,
    IntegrityError,
    MigrationError,
    SerializationConflictError,
    SQLSpecError,
    with_cause,
)
from sqlspec.migrations.base import (
    _PG_RELATION_GUARD_SQL,
    BaseMigrationTracker,
    _extract_catalog_rows,
    _supports_postgres_row_security,
)
from sqlspec.migrations.runner import _driver_in_transaction_async, _driver_in_transaction_sync
from sqlspec.migrations.schema import ensure_schema_async, ensure_schema_sync
from sqlspec.observability._common import resolve_db_system
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.uuids import uuid4

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if TYPE_CHECKING:
    from collections.abc import Mapping
    from types import TracebackType

    from rich.console import Console

    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase
    from sqlspec.migrations.base import AppliedMigrationRecord

__all__ = ("AsyncMigrationTracker", "SyncMigrationTracker")

logger: Final = get_logger("sqlspec.migrations.tracker")
_CONSOLE_LOCK: Final = _Lock()
_console: "Console | None" = None
_MILLISECONDS_PER_SECOND: Final[int] = 1000
_POSTGRES_LOCK_POLL_INTERVAL_SECONDS: Final[float] = 0.05
_LEASE_LOCK_POLL_INTERVAL_SECONDS: Final[float] = 0.25


@mypyc_attr(allow_interpreted_subclasses=True)
class SyncMigrationTracker(BaseMigrationTracker["SyncDriverAdapterBase"]):
    """Synchronous migration version tracker."""

    def ensure_tracking_table(self, driver: "SyncDriverAdapterBase") -> None:
        """Create the migration tracking table if it doesn't exist.

        Also checks for and adds any missing columns to support schema migrations.

        Args:
            driver: The database driver to use.
        """
        self._recheck_tracking_relation_sync(driver)

        driver.execute(self._tracking_table_ddl())
        self._safe_commit(driver)

        self._migrate_schema_if_needed(driver)

    def get_current_version(self, driver: "SyncDriverAdapterBase") -> str | None:
        """Get the latest applied migration version.

        Args:
            driver: The database driver to use.

        Returns:
            The current version number or None if no migrations applied.
        """
        result = driver.execute(self._current_version_query())
        return _finalize_current_version(driver, result)

    def get_applied_migrations(
        self, driver: "SyncDriverAdapterBase", *, include_down_checksum: bool = True
    ) -> "list[AppliedMigrationRecord]":
        """Get all applied migrations in order.

        Args:
            driver: The database driver to use.
            include_down_checksum: Whether explicit-column trackers should select ``down_checksum``.

        Returns:
            List of migration records.
        """
        result = driver.execute(self._applied_migrations_query(include_down_checksum=include_down_checksum))
        return _finalize_applied_migrations(driver, result)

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

        Parses version to determine type (sequential or timestamp) and
        auto-increments execution_sequence for application order tracking.

        Args:
            driver: The database driver to use.
            version: Version number of the migration.
            description: Description of the migration.
            execution_time_ms: Execution time in milliseconds.
            checksum: SHA-256 checksum hex string of the migration upgrade content.
            down_checksum: Optional SHA-256 checksum hex string of the downgrade content.
            commit: Whether to commit immediately after recording.
            replaces: Optional sequence of replaced migration versions for squashed migrations.
        """
        version_type = self._derive_version_type(version)
        replaces_csv = ",".join(replaces) if replaces else None
        if self._uses_sequenced_insert(driver):
            statement: Any = self._record_sequenced_migration_statement(
                version,
                version_type,
                description,
                execution_time_ms,
                checksum,
                self._applied_by(),
                replaces_csv,
                down_checksum,
            )
        else:
            seq_result = driver.execute(self._next_execution_sequence_query())
            next_sequence = self._extract_next_sequence(seq_result)

            statement = self._record_statement(
                version,
                version_type,
                next_sequence,
                description,
                execution_time_ms,
                checksum,
                self._applied_by(),
                replaces,
                down_checksum,
            )
        driver.execute(statement)
        if commit:
            self._safe_commit(driver)
        _log_migration_recorded(driver, version)

    def remove_migration(self, driver: "SyncDriverAdapterBase", version: str, *, commit: bool = True) -> None:
        """Remove a migration record (used during downgrade).

        Args:
            driver: The database driver to use.
            version: Version number to remove.
            commit: Whether to commit immediately after removing.
        """
        driver.execute(self._remove_migration_statement(version))
        if commit:
            self._safe_commit(driver)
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
            commit: Whether to commit immediately after updating.

        Raises:
            ValueError: If neither old_version nor new_version found in database.
        """
        new_version_type = self._derive_version_type(new_version)

        result = driver.execute(self._update_version_statement(old_version, new_version, new_version_type))

        if result.rows_affected == 0:
            if applied_versions is None:
                check_result = driver.execute(self._applied_migrations_query())
                applied_versions = self._extract_applied_versions(check_result)
            if _resolve_version_update_miss(driver, old_version, new_version, applied_versions):
                return

        if commit:
            self._safe_commit(driver)
        _log_version_updated(driver, old_version, new_version)

    def update_checksum(
        self,
        driver: "SyncDriverAdapterBase",
        version: str,
        checksum: str,
        down_checksum: "str | None" = None,
        *,
        description: "str | None" = None,
        commit: bool = True,
    ) -> None:
        """Replace the recorded checksums (and optionally description) of an applied migration.

        Args:
            driver: The database driver to use.
            version: Version whose checksum is replaced.
            checksum: New upgrade checksum hex string.
            down_checksum: New downgrade checksum hex string, or None.
            description: Optional updated description.
            commit: Whether to commit immediately after updating.
        """
        driver.execute(self._update_checksum_statement(version, checksum, down_checksum, description=description))
        if commit:
            self._safe_commit(driver)

    def replace_with_squash(
        self,
        driver: "SyncDriverAdapterBase",
        squashed_version: str,
        replaced_versions: "list[str]",
        description: str,
        checksum: str,
        *,
        down_checksum: "str | None" = None,
        commit: bool = True,
    ) -> None:
        """Replace multiple migration records with a single squashed record.

        Deletes all replaced version records and inserts a new record for the
        squashed migration with metadata about which versions it replaces.
        When ``commit`` is True and the driver is not already inside a transaction,
        starts an explicit transaction so autocommit drivers commit DELETE and INSERT
        atomically and roll back both on failure.

        Args:
            driver: The database driver to use.
            squashed_version: Version number of the squashed migration.
            replaced_versions: List of version strings being replaced.
            description: Description of the squashed migration.
            checksum: SHA-256 checksum hex string of the squashed migration upgrade content.
            down_checksum: Optional SHA-256 checksum hex string of the downgrade content.
            commit: Whether to commit immediately after replacing.
        """
        can_manage = _can_manage_transaction(driver)
        holds_lock = self.holds_transaction_scoped_lock(driver)
        owns_txn = commit and not holds_lock and can_manage and not _is_in_transaction_sync(driver)
        if owns_txn:
            driver.begin()
        replace_error: BaseException | None = None
        try:
            driver.execute(self._delete_versions_statement(replaced_versions))

            version_type = self._derive_version_type(squashed_version)
            replaces_csv = ",".join(replaced_versions) if replaced_versions else None
            if self._uses_sequenced_insert(driver):
                statement: Any = self._record_sequenced_migration_statement(
                    squashed_version,
                    version_type,
                    description,
                    0,
                    checksum,
                    self._applied_by(),
                    replaces_csv,
                    down_checksum,
                )
            else:
                seq_result = driver.execute(self._next_execution_sequence_query())
                next_sequence = self._extract_next_sequence(seq_result)
                statement = self._record_statement(
                    squashed_version,
                    version_type,
                    next_sequence,
                    description,
                    0,
                    checksum,
                    self._applied_by(),
                    replaced_versions,
                    down_checksum,
                )
            driver.execute(statement)

            if owns_txn:
                driver.commit()
            elif commit:
                self._safe_commit(driver)
        except BaseException as exc:
            replace_error = exc
        if replace_error is not None:
            if commit and not holds_lock and can_manage:
                with suppress(Exception):
                    driver.rollback()
            raise replace_error
        _log_squash_recorded(driver, squashed_version, len(replaced_versions))

    def is_squash_already_applied(
        self, driver: "SyncDriverAdapterBase", squashed_version: str, replaced_versions: "list[str]"
    ) -> bool:
        """Check if a squash operation has already been applied.

        Determines if all of the replaced versions exist in the database,
        indicating that the original migrations were applied before the squash.

        Args:
            driver: The database driver to use.
            squashed_version: Version number of the squashed migration.
            replaced_versions: List of version strings that would be replaced.

        Returns:
            True if all replaced versions exist (squash already applied), False if none exist.

        Raises:
            MigrationError: If only a strict subset of replaced_versions exists in the database.
        """
        result = driver.execute(self._check_versions_query(replaced_versions))
        return _validate_squash_applied_state(result, squashed_version, replaced_versions)

    def renew_lock(self, driver: "SyncDriverAdapterBase") -> None:
        """Extend the lease this tracker holds on ``driver``.

        A no-op unless a lease lock is held.

        Args:
            driver: Active session driver.

        Raises:
            MigrationError: If this tracker no longer holds the lease. A driver that reports no affected
                rows is checked against the stored lease row.
        """
        held = self._lease_owners.get(id(driver))
        if held is None:
            return
        expires_at = _wall_clock_ms() + self.lock_lease_seconds * _MILLISECONDS_PER_SECOND
        result = driver.execute(self._lease_renew(held[0], held[1], expires_at))
        rows_affected = getattr(result, "rows_affected", None)
        if rows_affected is None or rows_affected <= 0:
            holder = self._lease_holder(driver.execute(self._lease_owner_query(held[0])))
            if holder != (held[1], expires_at):
                raise _lease_expired_error()
        self._safe_commit(driver)

    def acquire_lock(
        self, driver: "SyncDriverAdapterBase", *, timeout_seconds: int = 30
    ) -> "_SyncMigrationLockContext":
        """Serialize mutating migration sessions using a dialect-appropriate lock.

        PostgreSQL uses session advisory locks (skipped for CockroachDB drivers), MySQL and
        MariaDB use ``GET_LOCK`` / ``RELEASE_LOCK``, SQL Server uses ``sp_getapplock`` /
        ``sp_releaseapplock``, and SQLite takes an immediate transaction lock when no
        transaction is already open. CockroachDB, Oracle, DuckDB, Spanner, Db2, Sybase, SQL Anywhere,
        Teradata, and bridge-driver SQLite take a lease row in ``<version_table>_lock``. BigQuery and
        Snowflake log a warning and proceed unserialized.

        Args:
            driver: Active session driver.
            timeout_seconds: Lock acquisition timeout for timed lock backends.

        Returns:
            Synchronous context manager holding the migration lock while entered.
        """
        return _SyncMigrationLockContext(self, driver, timeout_seconds=timeout_seconds)

    def _recheck_tracking_relation_sync(self, driver: "SyncDriverAdapterBase") -> None:
        """Pin the tracking schema and validate the PostgreSQL tracking relation.

        Args:
            driver: The database driver to use.

        Raises:
            MigrationError: If the schema cannot be resolved or the relation is unsafe.
        """
        if not _supports_postgres_row_security(driver):
            return
        self._reset_version_table_schema()
        if self.version_table_schema is None:
            schema_result = driver.execute("SELECT current_schema() AS schema_name")
            self._pin_version_table_schema(_resolve_current_schema(schema_result))
        relation_result = driver.execute(_PG_RELATION_GUARD_SQL, self._pg_relation_guard_parameters())
        _validate_pg_relation_rows(_extract_catalog_rows(relation_result), self.version_table)

    def _migrate_schema_if_needed(self, driver: "SyncDriverAdapterBase") -> None:
        """Add missing tracking-table columns through the shared schema engine.

        Args:
            driver: The database driver to use.
        """
        locked = self.holds_transaction_scoped_lock(driver)
        savepoint = "sqlspec_tracker_schema"
        schema_error: BaseException | None = None
        if locked:
            driver.create_savepoint(savepoint)
        try:
            target = self._tracking_schema_target()
            result = ensure_schema_sync(
                driver, [target], manage_schema=True, create_schema=False, assume_existing=True, commit=not locked
            )
            added_columns = result.added_columns.get(target.identity, [])
            if not added_columns:
                if locked:
                    driver.release_savepoint(savepoint)
                _log_schema_current(driver, self.version_table)
                return
            if self._should_echo():
                _get_console().print(
                    f"[cyan]Migrating tracking table schema, adding columns: {', '.join(added_columns)}[/]"
                )
            for column_name in added_columns:
                _log_column_added(driver, self.version_table, column_name)
            if self._should_echo():
                _get_console().print("[green]Migration tracking table schema updated successfully[/]")
            if locked:
                driver.release_savepoint(savepoint)
        except BaseException as exc:
            schema_error = exc
        if schema_error is not None:
            if locked:
                with suppress(Exception):
                    driver.rollback_to_savepoint(savepoint)
                with suppress(Exception):
                    driver.release_savepoint(savepoint)
            else:
                with suppress(Exception):
                    driver.rollback()
            if not isinstance(schema_error, Exception):
                raise schema_error
            _log_schema_check_failed(driver, self.version_table, schema_error)

    def _safe_commit(self, driver: "SyncDriverAdapterBase") -> None:
        """Safely commit a transaction only if autocommit is disabled.

        Args:
            driver: The database driver to use.
        """
        if self.holds_transaction_scoped_lock(driver) or driver.driver_features.get("autocommit", False):
            return

        try:
            driver.commit()
        except Exception as exc:
            if self._is_autocommit_error(exc):
                _log_commit_skipped(driver, exc)
            else:
                raise

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | None" = None,
        down_checksum: "str | None" = None,
    ) -> Any:
        """Build an INSERT statement for a standard or squashed migration record."""
        return _build_record_statement(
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
class AsyncMigrationTracker(BaseMigrationTracker["AsyncDriverAdapterBase"]):
    """Asynchronous migration version tracker."""

    async def ensure_tracking_table(self, driver: "AsyncDriverAdapterBase") -> None:
        """Create the migration tracking table if it doesn't exist.

        Also checks for and adds any missing columns to support schema migrations.

        Args:
            driver: The database driver to use.
        """
        await self._recheck_tracking_relation_async(driver)

        await driver.execute(self._tracking_table_ddl())
        await self._safe_commit(driver)

        await self._migrate_schema_if_needed(driver)

    async def get_current_version(self, driver: "AsyncDriverAdapterBase") -> str | None:
        """Get the latest applied migration version.

        Args:
            driver: The database driver to use.

        Returns:
            The current version number or None if no migrations applied.
        """
        result = await driver.execute(self._current_version_query())
        return _finalize_current_version(driver, result)

    async def get_applied_migrations(
        self, driver: "AsyncDriverAdapterBase", *, include_down_checksum: bool = True
    ) -> "list[AppliedMigrationRecord]":
        """Get all applied migrations in order.

        Args:
            driver: The database driver to use.
            include_down_checksum: Whether explicit-column trackers should select ``down_checksum``.

        Returns:
            List of migration records.
        """
        result = await driver.execute(self._applied_migrations_query(include_down_checksum=include_down_checksum))
        return _finalize_applied_migrations(driver, result)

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

        Parses version to determine type (sequential or timestamp) and
        auto-increments execution_sequence for application order tracking.

        Args:
            driver: The database driver to use.
            version: Version number of the migration.
            description: Description of the migration.
            execution_time_ms: Execution time in milliseconds.
            checksum: SHA-256 checksum hex string of the migration upgrade content.
            down_checksum: Optional SHA-256 checksum hex string of the downgrade content.
            commit: Whether to commit immediately after recording.
            replaces: Optional sequence of replaced migration versions for squashed migrations.
        """
        version_type = self._derive_version_type(version)
        replaces_csv = ",".join(replaces) if replaces else None
        if self._uses_sequenced_insert(driver):
            statement: Any = self._record_sequenced_migration_statement(
                version,
                version_type,
                description,
                execution_time_ms,
                checksum,
                self._applied_by(),
                replaces_csv,
                down_checksum,
            )
        else:
            seq_result = await driver.execute(self._next_execution_sequence_query())
            next_sequence = self._extract_next_sequence(seq_result)

            statement = self._record_statement(
                version,
                version_type,
                next_sequence,
                description,
                execution_time_ms,
                checksum,
                self._applied_by(),
                replaces,
                down_checksum,
            )
        await driver.execute(statement)
        if commit:
            await self._safe_commit(driver)
        _log_migration_recorded(driver, version)

    async def remove_migration(self, driver: "AsyncDriverAdapterBase", version: str, *, commit: bool = True) -> None:
        """Remove a migration record (used during downgrade).

        Args:
            driver: The database driver to use.
            version: Version number to remove.
            commit: Whether to commit immediately after removing.
        """
        await driver.execute(self._remove_migration_statement(version))
        if commit:
            await self._safe_commit(driver)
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
            commit: Whether to commit immediately after updating.

        Raises:
            ValueError: If neither old_version nor new_version found in database.
        """
        new_version_type = self._derive_version_type(new_version)

        result = await driver.execute(self._update_version_statement(old_version, new_version, new_version_type))

        if result.rows_affected == 0:
            if applied_versions is None:
                check_result = await driver.execute(self._applied_migrations_query())
                applied_versions = self._extract_applied_versions(check_result)
            if _resolve_version_update_miss(driver, old_version, new_version, applied_versions):
                return

        if commit:
            await self._safe_commit(driver)
        _log_version_updated(driver, old_version, new_version)

    async def update_checksum(
        self,
        driver: "AsyncDriverAdapterBase",
        version: str,
        checksum: str,
        down_checksum: "str | None" = None,
        *,
        description: "str | None" = None,
        commit: bool = True,
    ) -> None:
        """Replace the recorded checksums (and optionally description) of an applied migration.

        Args:
            driver: The database driver to use.
            version: Version whose checksum is replaced.
            checksum: New upgrade checksum hex string.
            down_checksum: New downgrade checksum hex string, or None.
            description: Optional updated description.
            commit: Whether to commit immediately after updating.
        """
        await driver.execute(self._update_checksum_statement(version, checksum, down_checksum, description=description))
        if commit:
            await self._safe_commit(driver)

    async def replace_with_squash(
        self,
        driver: "AsyncDriverAdapterBase",
        squashed_version: str,
        replaced_versions: "list[str]",
        description: str,
        checksum: str,
        *,
        down_checksum: "str | None" = None,
        commit: bool = True,
    ) -> None:
        """Replace multiple migration records with a single squashed record.

        Deletes all replaced version records and inserts a new record for the
        squashed migration with metadata about which versions it replaces.
        When ``commit`` is True and the driver is not already inside a transaction,
        starts an explicit transaction so autocommit drivers commit DELETE and INSERT
        atomically and roll back both on failure.

        Args:
            driver: The database driver to use.
            squashed_version: Version number of the squashed migration.
            replaced_versions: List of version strings being replaced.
            description: Description of the squashed migration.
            checksum: SHA-256 checksum hex string of the squashed migration upgrade content.
            down_checksum: Optional SHA-256 checksum hex string of the downgrade content.
            commit: Whether to commit immediately after replacing.
        """
        can_manage = _can_manage_transaction(driver)
        holds_lock = self.holds_transaction_scoped_lock(driver)
        owns_txn = commit and not holds_lock and can_manage and not await _is_in_transaction_async(driver)
        if owns_txn:
            await driver.begin()
        replace_error: BaseException | None = None
        try:
            await driver.execute(self._delete_versions_statement(replaced_versions))

            version_type = self._derive_version_type(squashed_version)
            replaces_csv = ",".join(replaced_versions) if replaced_versions else None
            if self._uses_sequenced_insert(driver):
                statement: Any = self._record_sequenced_migration_statement(
                    squashed_version,
                    version_type,
                    description,
                    0,
                    checksum,
                    self._applied_by(),
                    replaces_csv,
                    down_checksum,
                )
            else:
                seq_result = await driver.execute(self._next_execution_sequence_query())
                next_sequence = self._extract_next_sequence(seq_result)
                statement = self._record_statement(
                    squashed_version,
                    version_type,
                    next_sequence,
                    description,
                    0,
                    checksum,
                    self._applied_by(),
                    replaced_versions,
                    down_checksum,
                )
            await driver.execute(statement)

            if owns_txn:
                await driver.commit()
            elif commit:
                await self._safe_commit(driver)
        except BaseException as exc:
            replace_error = exc
        if replace_error is not None:
            if commit and not holds_lock and can_manage:
                with suppress(Exception):
                    await driver.rollback()
            raise replace_error
        _log_squash_recorded(driver, squashed_version, len(replaced_versions))

    async def is_squash_already_applied(
        self, driver: "AsyncDriverAdapterBase", squashed_version: str, replaced_versions: "list[str]"
    ) -> bool:
        """Check if a squash operation has already been applied.

        Determines if all of the replaced versions exist in the database,
        indicating that the original migrations were applied before the squash.

        Args:
            driver: The database driver to use.
            squashed_version: Version number of the squashed migration.
            replaced_versions: List of version strings that would be replaced.

        Returns:
            True if all replaced versions exist (squash already applied), False if none exist.

        Raises:
            MigrationError: If only a strict subset of replaced_versions exists in the database.
        """
        result = await driver.execute(self._check_versions_query(replaced_versions))
        return _validate_squash_applied_state(result, squashed_version, replaced_versions)

    async def renew_lock(self, driver: "AsyncDriverAdapterBase") -> None:
        """Extend the lease this tracker holds on ``driver``.

        A no-op unless a lease lock is held.

        Args:
            driver: Active async session driver.

        Raises:
            MigrationError: If this tracker no longer holds the lease. A driver that reports no affected
                rows is checked against the stored lease row.
        """
        held = self._lease_owners.get(id(driver))
        if held is None:
            return
        expires_at = _wall_clock_ms() + self.lock_lease_seconds * _MILLISECONDS_PER_SECOND
        result = await driver.execute(self._lease_renew(held[0], held[1], expires_at))
        rows_affected = getattr(result, "rows_affected", None)
        if rows_affected is None or rows_affected <= 0:
            holder = self._lease_holder(await driver.execute(self._lease_owner_query(held[0])))
            if holder != (held[1], expires_at):
                raise _lease_expired_error()
        await self._safe_commit(driver)

    def acquire_lock(
        self, driver: "AsyncDriverAdapterBase", *, timeout_seconds: int = 30
    ) -> "_AsyncMigrationLockContext":
        """Serialize mutating migration sessions using a dialect-appropriate lock.

        PostgreSQL uses session advisory locks (skipped for CockroachDB drivers), MySQL and
        MariaDB use ``GET_LOCK`` / ``RELEASE_LOCK``, SQL Server uses ``sp_getapplock`` /
        ``sp_releaseapplock``, and SQLite takes an immediate transaction lock when no
        transaction is already open. CockroachDB, Oracle, DuckDB, Spanner, Db2, Sybase, SQL Anywhere,
        Teradata, and bridge-driver SQLite take a lease row in ``<version_table>_lock``. BigQuery and
        Snowflake log a warning and proceed unserialized.

        Args:
            driver: Active async session driver.
            timeout_seconds: Lock acquisition timeout for timed lock backends.

        Returns:
            Asynchronous context manager holding the migration lock while entered.
        """
        return _AsyncMigrationLockContext(self, driver, timeout_seconds=timeout_seconds)

    async def _recheck_tracking_relation_async(self, driver: "AsyncDriverAdapterBase") -> None:
        """Pin the tracking schema and validate the PostgreSQL tracking relation.

        Args:
            driver: The database driver to use.

        Raises:
            MigrationError: If the schema cannot be resolved or the relation is unsafe.
        """
        if not _supports_postgres_row_security(driver):
            return
        self._reset_version_table_schema()
        if self.version_table_schema is None:
            schema_result = await driver.execute("SELECT current_schema() AS schema_name")
            self._pin_version_table_schema(_resolve_current_schema(schema_result))
        relation_result = await driver.execute(_PG_RELATION_GUARD_SQL, self._pg_relation_guard_parameters())
        _validate_pg_relation_rows(_extract_catalog_rows(relation_result), self.version_table)

    async def _migrate_schema_if_needed(self, driver: "AsyncDriverAdapterBase") -> None:
        """Add missing tracking-table columns through the shared schema engine.

        Args:
            driver: The database driver to use.
        """
        locked = self.holds_transaction_scoped_lock(driver)
        savepoint = "sqlspec_tracker_schema"
        schema_error: BaseException | None = None
        if locked:
            await driver.create_savepoint(savepoint)
        try:
            target = self._tracking_schema_target()
            result = await ensure_schema_async(
                driver, [target], manage_schema=True, create_schema=False, assume_existing=True, commit=not locked
            )
            added_columns = result.added_columns.get(target.identity, [])
            if not added_columns:
                if locked:
                    await driver.release_savepoint(savepoint)
                _log_schema_current(driver, self.version_table)
                return
            if self._should_echo():
                _get_console().print(
                    f"[cyan]Migrating tracking table schema, adding columns: {', '.join(added_columns)}[/]"
                )
            for column_name in added_columns:
                _log_column_added(driver, self.version_table, column_name)
            if self._should_echo():
                _get_console().print("[green]Migration tracking table schema updated successfully[/]")
            if locked:
                await driver.release_savepoint(savepoint)
        except BaseException as exc:
            schema_error = exc
        if schema_error is not None:
            if locked:
                with suppress(Exception):
                    await driver.rollback_to_savepoint(savepoint)
                with suppress(Exception):
                    await driver.release_savepoint(savepoint)
            else:
                with suppress(Exception):
                    await driver.rollback()
            if not isinstance(schema_error, Exception):
                raise schema_error
            _log_schema_check_failed(driver, self.version_table, schema_error)

    async def _safe_commit(self, driver: "AsyncDriverAdapterBase") -> None:
        """Safely commit a transaction only if autocommit is disabled.

        Args:
            driver: The database driver to use.
        """
        if self.holds_transaction_scoped_lock(driver) or driver.driver_features.get("autocommit", False):
            return

        try:
            await driver.commit()
        except Exception as exc:
            if self._is_autocommit_error(exc):
                _log_commit_skipped(driver, exc)
            else:
                raise

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: "Sequence[str] | None" = None,
        down_checksum: "str | None" = None,
    ) -> Any:
        """Build an INSERT statement for a standard or squashed migration record."""
        return _build_record_statement(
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


def _build_record_statement(
    tracker: BaseMigrationTracker[Any],
    version: str,
    version_type: str,
    execution_sequence: int,
    description: str,
    execution_time_ms: int,
    checksum: str,
    applied_by: str,
    replaces: "Sequence[str] | None" = None,
    down_checksum: "str | None" = None,
) -> Any:
    """Return an INSERT builder for either a standard or squashed migration record."""
    if replaces:
        return tracker._record_squashed_migration_statement(
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            ",".join(replaces),
            down_checksum,
        )
    return tracker._record_migration_statement(
        version, version_type, execution_sequence, description, execution_time_ms, checksum, applied_by, down_checksum
    )


with suppress(TypeError):
    setattr(BaseMigrationTracker, "_record_statement", _build_record_statement)


def _validate_squash_applied_state(result: Any, squashed_version: str, replaced_versions: "list[str]") -> bool:
    """Validate that either all or none of the replaced versions are applied."""
    if not result.data:
        return False
    data = result.get_data() if callable(getattr(result, "get_data", None)) else result.data
    if isinstance(data, list) and data and isinstance(data[0], dict) and "version_num" in data[0]:
        found_versions = {row["version_num"] for row in data if "version_num" in row}
        expected_versions = set(replaced_versions)
        if 0 < len(found_versions) < len(expected_versions):
            missing = sorted(expected_versions - found_versions)
            msg = (
                f"Partial squash state detected for {squashed_version}: "
                f"found {sorted(found_versions)}, missing {missing}"
            )
            raise MigrationError(msg)
    return True


def _get_console() -> "Console":
    global _console
    console = _console
    if console is not None:
        return console
    with _CONSOLE_LOCK:
        if _console is None:
            _console = cast("Console", importlib.import_module("rich.console").Console())
        return _console


def _log_schema_current(driver: Any, version_table: str) -> None:
    """Log that the tracking table schema already has all columns."""
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        table=version_table,
        operation="schema_check",
        status="current",
    )


def _log_schema_check_failed(driver: Any, version_table: str, exc: Exception) -> None:
    """Log that a tracking-table schema check failed."""
    log_with_context(
        logger,
        logging.ERROR,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        table=version_table,
        operation="schema_check",
        status="failed",
        error_type=type(exc).__name__,
    )


def _log_column_added(driver: Any, version_table: str, column_name: str) -> None:
    """Log that a column was added to the tracking table."""
    log_with_context(
        logger,
        logging.INFO,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        table=version_table,
        column_name=column_name,
        operation="schema_update",
        status="column_added",
    )


def _finalize_current_version(driver: Any, result: Any) -> "str | None":
    """Extract, log, and return the current migration version from a query result."""
    current: str | None = None
    if result.data:
        first_row = result.get_data()[0]
        raw_version = first_row.get("version_num") if "version_num" in first_row else first_row.get("VERSION_NUM")
        current = str(raw_version) if raw_version is not None else None
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.history",
        db_system=resolve_db_system(type(driver).__name__),
        current_version=current,
        status="current",
    )
    return current


def _finalize_applied_migrations(driver: Any, result: Any) -> "list[AppliedMigrationRecord]":
    """Extract, log, and return applied migration records from a query result."""
    rows = result.get_data()
    if rows and isinstance(rows[0], dict) and "version_num" not in rows[0] and "VERSION_NUM" in rows[0]:
        rows = [{str(key).lower(): value for key, value in row.items()} for row in rows]
    applied = cast("list[AppliedMigrationRecord]", rows)
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.history",
        db_system=resolve_db_system(type(driver).__name__),
        applied_count=len(applied),
        status="listed",
    )
    return applied


def _log_migration_recorded(driver: Any, version: str) -> None:
    """Log that a migration was recorded."""
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        version=version,
        operation="record",
        status="recorded",
    )


def _log_migration_removed(driver: Any, version: str) -> None:
    """Log that a migration record was removed."""
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        version=version,
        operation="remove",
        status="removed",
    )


def _resolve_version_update_miss(driver: Any, old_version: str, new_version: str, applied_versions: "set[str]") -> bool:
    """Resolve a zero-row version update.

    Args:
        driver: The database driver in use.
        old_version: Current timestamp version string.
        new_version: New sequential version string.
        applied_versions: Version numbers already recorded in the database.

    Returns:
        True when the update is a no-op re-run and should be skipped.

    Raises:
        ValueError: If neither old_version nor new_version found in database.
    """
    if new_version in applied_versions:
        log_with_context(
            logger,
            logging.DEBUG,
            "migration.track",
            db_system=resolve_db_system(type(driver).__name__),
            old_version=old_version,
            new_version=new_version,
            operation="version_update",
            status="skipped",
        )
        return True

    msg = f"Migration version {old_version} not found in database"
    raise ValueError(msg)


def _log_version_updated(driver: Any, old_version: str, new_version: str) -> None:
    """Log that a migration version record was updated."""
    log_with_context(
        logger,
        logging.INFO,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        old_version=old_version,
        new_version=new_version,
        operation="version_update",
        status="updated",
    )


def _log_squash_recorded(driver: Any, squashed_version: str, replaced_count: int) -> None:
    """Log that a squashed migration record was written."""
    log_with_context(
        logger,
        logging.INFO,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        squashed_version=squashed_version,
        replaced_count=replaced_count,
        operation="squash",
        status="recorded",
    )


def _log_commit_skipped(driver: Any, exc: Exception) -> None:
    """Log that a commit was skipped because the driver manages autocommit."""
    log_with_context(
        logger,
        logging.DEBUG,
        "migration.track",
        db_system=resolve_db_system(type(driver).__name__),
        operation="commit",
        status="skipped",
        reason="autocommit",
        error_type=type(exc).__name__,
    )


def _resolve_current_schema(result: Any) -> str:
    """Return the schema name from a ``SELECT current_schema()`` result.

    Raises:
        MigrationError: If the session has no current schema.
    """
    rows = _extract_catalog_rows(result)
    schema_name = rows[0].get("schema_name") if rows else None
    if not isinstance(schema_name, str) or not schema_name:
        msg = "Cannot resolve the migration tracking schema: current_schema() is NULL; set version_table_schema"
        raise MigrationError(msg)
    return schema_name


def _validate_pg_relation_rows(rows: "Sequence[Mapping[str, Any]]", version_table: str) -> None:
    """Validate pre-existing PostgreSQL tracking relation kind, owner, trigger, rule, and RLS state."""
    for row in rows:
        relkind = row.get("relkind")
        if isinstance(relkind, str) and relkind.strip() not in {"r", "p"}:
            msg = (
                f"Migration tracking table '{version_table}' must be an ordinary or partitioned table "
                f"(found relkind={relkind.strip()!r})"
            )
            raise MigrationError(msg)
        if row.get("owned_by_current_role") is False:
            msg = (
                f"Migration tracking table '{version_table}' must be owned by the current role, "
                "a role it belongs to, or a superuser"
            )
            raise MigrationError(msg)
        has_triggers = row.get("has_user_triggers")
        if has_triggers is True or (isinstance(has_triggers, int) and has_triggers > 0):
            msg = f"Migration tracking table '{version_table}' cannot have non-internal triggers attached"
            raise MigrationError(msg)
        has_rules = row.get("has_rules")
        if has_rules is True or (isinstance(has_rules, int) and has_rules > 0):
            msg = f"Migration tracking table '{version_table}' cannot have rewrite rules attached"
            raise MigrationError(msg)
        has_rls = row.get("has_row_security")
        if has_rls is True or (isinstance(has_rls, int) and has_rls > 0):
            msg = (
                f"Migration tracking table '{version_table}' cannot have row-level security active for the current role"
            )
            raise MigrationError(msg)


def _log_lock_release_failure(driver: Any, lock_name: str, exc: Exception) -> None:
    """Log a migration lock release or cleanup error while preserving the caller failure."""
    log_with_context(
        logger,
        logging.WARNING,
        "migration.lock.release_failed",
        db_system=resolve_db_system(type(driver).__name__),
        lock_name=lock_name,
        error_type=type(exc).__name__,
    )


def _is_postgres_lock_acquired(result: Any) -> bool:
    """Return True when a ``pg_try_advisory_lock`` result reports ownership."""
    if result is None:
        return False
    if isinstance(result, bool):
        return result
    rows = _extract_catalog_rows(result)
    if rows:
        return bool(next(iter(rows[0].values()), False))
    data = getattr(result, "data", None)
    if isinstance(data, Sequence) and not isinstance(data, (str, bytes)) and data:
        first_row = data[0]
        if isinstance(first_row, Sequence) and not isinstance(first_row, (str, bytes)) and first_row:
            return bool(first_row[0])
    scalar_or_none = getattr(result, "scalar_or_none", None)
    if callable(scalar_or_none):
        value = scalar_or_none()
        if isinstance(value, (bool, int)):
            return bool(value)
    return False


def _wall_clock_ms() -> int:
    """Return the client wall clock in epoch milliseconds."""
    return int(_time() * _MILLISECONDS_PER_SECOND)


def _lease_timeout_error(lock_name: str, timeout_seconds: int) -> MigrationError:
    """Build a ``MigrationError`` for lease lock acquisition timeout."""
    msg = f"Failed to acquire migration lock {lock_name!r} within {timeout_seconds}s; another migrator holds the lease"
    return MigrationError(msg)


def _lease_expired_error() -> MigrationError:
    """Build a ``MigrationError`` for a renewal that found no lease row."""
    return MigrationError("Migration lock lease expired; another migrator may have taken over")


def _can_manage_transaction(driver: Any) -> bool:
    """Return True when ``driver`` exposes explicit begin, commit, and rollback methods."""
    return (
        callable(getattr(driver, "begin", None))
        and callable(getattr(driver, "commit", None))
        and callable(getattr(driver, "rollback", None))
    )


def _is_in_transaction_sync(driver: Any) -> bool:
    """Return whether a synchronous driver currently holds an open transaction."""
    if not callable(getattr(driver, "_connection_in_transaction", None)):
        return False
    return _driver_in_transaction_sync(driver)


async def _is_in_transaction_async(driver: Any) -> bool:
    """Return whether an asynchronous driver currently holds an open transaction."""
    if not callable(getattr(driver, "_connection_in_transaction_async", None)):
        return False
    return await _driver_in_transaction_async(driver)


def _postgres_lock_timeout_error(lock_name: str, timeout_seconds: int) -> MigrationError:
    """Build a ``MigrationError`` for PostgreSQL advisory lock acquisition timeout."""
    msg = f"Failed to acquire PostgreSQL migration lock {lock_name!r} within {timeout_seconds}s"
    return MigrationError(msg)


@mypyc_attr(allow_interpreted_subclasses=False)
class _SyncMigrationLockContext:
    """Slotted synchronous migration lock context manager."""

    __slots__ = (
        "_driver",
        "_driver_id",
        "_lock_id",
        "_lock_kind",
        "_lock_name",
        "_owner_token",
        "_sqlite_locked",
        "_timeout_seconds",
        "_tracker",
    )

    def __init__(self, tracker: "SyncMigrationTracker", driver: Any, *, timeout_seconds: int = 30) -> None:
        self._tracker = tracker
        self._driver = driver
        self._timeout_seconds = timeout_seconds
        self._lock_kind = tracker._resolve_lock_backend(driver)
        self._lock_name = ""
        self._lock_id = 0
        self._driver_id = id(driver)
        self._owner_token = ""
        self._sqlite_locked = False

    def __enter__(self) -> None:
        if not self._lock_kind:
            return
        if self._lock_kind == "unsupported":
            self._tracker._warn_unsupported_lock(self._driver)
            return
        self._lock_name, self._lock_id = self._tracker._migration_lock_key()
        if self._lock_kind == "lease":
            self._enter_lease()
            return
        if self._lock_kind == "postgres":
            timeout_seconds = max(self._timeout_seconds, 0)
            deadline = _monotonic() + timeout_seconds
            while True:
                lock_result = self._driver.execute(
                    "SELECT pg_try_advisory_lock(:lock_id) AS acquired", {"lock_id": self._lock_id}
                )
                if _is_postgres_lock_acquired(lock_result):
                    recheck_error: BaseException | None = None
                    try:
                        self._tracker._recheck_tracking_relation_sync(self._driver)
                    except BaseException as exc:
                        recheck_error = exc
                    if recheck_error is not None:
                        self._release_postgres_lock(True)
                        raise recheck_error
                    return
                remaining = deadline - _monotonic()
                if remaining <= 0:
                    raise _postgres_lock_timeout_error(self._lock_name, timeout_seconds)
                _sleep(min(_POSTGRES_LOCK_POLL_INTERVAL_SECONDS, remaining))
        if self._lock_kind == "mysql":
            lock_result = self._driver.select_value(
                "SELECT GET_LOCK(:lock_name, :timeout)",
                {"lock_name": self._lock_name, "timeout": max(self._timeout_seconds, 0)},
            )
            self._tracker._validate_mysql_lock_result(self._lock_name, self._timeout_seconds, lock_result)
            return
        if self._lock_kind == "mssql":
            timeout_ms = max(self._timeout_seconds, 0) * _MILLISECONDS_PER_SECOND
            try:
                ms_result = self._driver.execute(
                    self._tracker._MSSQL_ACQUIRE_LOCK_SQL, {"lock_name": self._lock_name, "timeout_ms": timeout_ms}
                )
            except SQLSpecError as exc:
                translated = self._tracker._translate_mssql_lock_exception(self._lock_name, self._timeout_seconds, exc)
                if translated is not None:
                    translated.__cause__ = exc
                    raise translated from exc
                raise
            self._tracker._validate_mssql_lock_result(self._lock_name, ms_result)
            return
        if self._lock_kind == "sqlite":
            if self._driver._connection_in_transaction():  # pyright: ignore[reportPrivateUsage]
                return
            self._driver.execute("BEGIN IMMEDIATE")
            self._tracker._sqlite_lock_owners.add(self._driver_id)
            self._sqlite_locked = True

    def _enter_lease(self) -> None:
        tracker = self._tracker
        target = tracker._lock_schema_target()
        lease_error: SQLSpecError | None = None
        try:
            ensure_schema_sync(self._driver, [target], manage_schema=True, commit=True)
        except SQLSpecError as exc:
            lease_error = exc
        if lease_error is not None:
            with suppress(Exception):
                if _driver_in_transaction_sync(self._driver):
                    self._driver.rollback()
            ensure_schema_sync(self._driver, [target], manage_schema=True, commit=True)
        owner_token = uuid4().hex
        timeout_seconds = max(self._timeout_seconds, 0)
        deadline = _monotonic() + timeout_seconds
        lease_ms = tracker.lock_lease_seconds * _MILLISECONDS_PER_SECOND
        while True:
            now_ms = _wall_clock_ms()
            claim_error: DeadlockError | IntegrityError | SerializationConflictError | None = None
            try:
                self._driver.execute(tracker._lease_delete_expired(self._lock_name, now_ms))
                self._driver.execute(tracker._lease_insert(self._lock_name, owner_token, now_ms + lease_ms))
                tracker._safe_commit(self._driver)
            except (DeadlockError, IntegrityError, SerializationConflictError) as exc:
                claim_error = exc
            if claim_error is not None:
                with suppress(Exception):
                    if _driver_in_transaction_sync(self._driver):
                        self._driver.rollback()
                remaining = deadline - _monotonic()
                if remaining <= 0:
                    raise with_cause(_lease_timeout_error(self._lock_name, timeout_seconds), None) from None
                _sleep(min(_LEASE_LOCK_POLL_INTERVAL_SECONDS, remaining))
                continue
            self._owner_token = owner_token
            tracker._lease_owners[self._driver_id] = (self._lock_name, owner_token)
            return

    def _exit_lease(self, has_error: bool) -> None:
        self._tracker._lease_owners.pop(self._driver_id, None)
        if has_error:
            with suppress(Exception):
                if _driver_in_transaction_sync(self._driver):
                    self._driver.rollback()
            try:
                self._release_lease()
            except Exception as unlock_exc:
                _log_lock_release_failure(self._driver, self._lock_name, unlock_exc)
            return
        self._release_lease()

    def _release_lease(self) -> None:
        if not self._tracker._supports_reliable_rowcount(self._driver):
            holder = self._tracker._lease_holder(
                self._driver.execute(self._tracker._lease_owner_query(self._lock_name))
            )
            if holder is None or holder[0] != self._owner_token:
                self._tracker._safe_commit(self._driver)
                raise _lease_expired_error()
            self._driver.execute(self._tracker._lease_release(self._lock_name, self._owner_token))
            remaining = self._tracker._lease_holder(
                self._driver.execute(self._tracker._lease_owner_query(self._lock_name))
            )
            self._tracker._safe_commit(self._driver)
            if remaining is not None:
                raise _lease_expired_error()
            return
        result = self._driver.execute(self._tracker._lease_release(self._lock_name, self._owner_token))
        rows_affected = getattr(result, "rows_affected", None)
        if rows_affected is not None and rows_affected > 0:
            self._tracker._safe_commit(self._driver)
            return
        holder = self._tracker._lease_holder(self._driver.execute(self._tracker._lease_owner_query(self._lock_name)))
        self._tracker._safe_commit(self._driver)
        if holder is not None or rows_affected == 0:
            raise _lease_expired_error()

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Literal[False]:
        if not self._lock_kind:
            return False
        has_error = exc_type is not None
        if self._lock_kind == "lease":
            self._exit_lease(has_error)
            return False
        if self._lock_kind == "postgres":
            self._release_postgres_lock(has_error)
            return False
        if self._lock_kind == "mysql":
            self._release_named_lock("SELECT RELEASE_LOCK(:lock_name)", {"lock_name": self._lock_name}, has_error)
            return False
        if self._lock_kind == "mssql":
            self._release_named_lock(self._tracker._MSSQL_RELEASE_LOCK_SQL, {"lock_name": self._lock_name}, has_error)
            return False
        if self._lock_kind == "sqlite" and self._sqlite_locked:
            self._release_sqlite_lock(has_error)
        return False

    def _release_postgres_lock(self, has_error: bool) -> None:
        if has_error:
            with suppress(Exception):
                if _driver_in_transaction_sync(self._driver):
                    self._driver.rollback()
        self._release_named_lock("SELECT pg_advisory_unlock(:lock_id)", {"lock_id": self._lock_id}, has_error)

    def _release_named_lock(self, sql_stmt: str, params: "dict[str, Any]", has_error: bool) -> None:
        if has_error:
            try:
                self._driver.execute(sql_stmt, params)
            except Exception as unlock_exc:
                _log_lock_release_failure(self._driver, self._lock_name, unlock_exc)
            return
        self._driver.execute(sql_stmt, params)

    def _release_sqlite_lock(self, has_error: bool) -> None:
        self._sqlite_locked = False
        self._tracker._sqlite_lock_owners.discard(self._driver_id)
        if has_error:
            try:
                if self._driver._connection_in_transaction():  # pyright: ignore[reportPrivateUsage]
                    self._driver.rollback()
            except Exception as rollback_exc:
                _log_lock_release_failure(self._driver, self._lock_name, rollback_exc)
            return
        if self._driver._connection_in_transaction():  # pyright: ignore[reportPrivateUsage]
            self._driver.commit()


@mypyc_attr(allow_interpreted_subclasses=False)
class _AsyncMigrationLockContext:
    """Slotted asynchronous migration lock context manager."""

    __slots__ = (
        "_driver",
        "_driver_id",
        "_lock_id",
        "_lock_kind",
        "_lock_name",
        "_owner_token",
        "_sqlite_locked",
        "_timeout_seconds",
        "_tracker",
    )

    def __init__(self, tracker: "AsyncMigrationTracker", driver: Any, *, timeout_seconds: int = 30) -> None:
        self._tracker = tracker
        self._driver = driver
        self._timeout_seconds = timeout_seconds
        self._lock_kind = tracker._resolve_lock_backend(driver)
        self._lock_name = ""
        self._lock_id = 0
        self._driver_id = id(driver)
        self._owner_token = ""
        self._sqlite_locked = False

    async def __aenter__(self) -> None:
        if not self._lock_kind:
            return
        if self._lock_kind == "unsupported":
            self._tracker._warn_unsupported_lock(self._driver)
            return
        self._lock_name, self._lock_id = self._tracker._migration_lock_key()
        if self._lock_kind == "lease":
            await self._enter_lease()
            return
        if self._lock_kind == "postgres":
            timeout_seconds = max(self._timeout_seconds, 0)
            deadline = _monotonic() + timeout_seconds
            while True:
                lock_result = await self._driver.execute(
                    "SELECT pg_try_advisory_lock(:lock_id) AS acquired", {"lock_id": self._lock_id}
                )
                if _is_postgres_lock_acquired(lock_result):
                    recheck_error: BaseException | None = None
                    try:
                        await self._tracker._recheck_tracking_relation_async(self._driver)
                    except BaseException as exc:
                        recheck_error = exc
                    if recheck_error is not None:
                        await self._release_postgres_lock(True)
                        raise recheck_error
                    return
                remaining = deadline - _monotonic()
                if remaining <= 0:
                    raise _postgres_lock_timeout_error(self._lock_name, timeout_seconds)
                await _async_sleep(min(_POSTGRES_LOCK_POLL_INTERVAL_SECONDS, remaining))
        if self._lock_kind == "mysql":
            lock_result = await self._driver.select_value(
                "SELECT GET_LOCK(:lock_name, :timeout)",
                {"lock_name": self._lock_name, "timeout": max(self._timeout_seconds, 0)},
            )
            self._tracker._validate_mysql_lock_result(self._lock_name, self._timeout_seconds, lock_result)
            return
        if self._lock_kind == "mssql":
            timeout_ms = max(self._timeout_seconds, 0) * _MILLISECONDS_PER_SECOND
            try:
                ms_result = await self._driver.execute(
                    self._tracker._MSSQL_ACQUIRE_LOCK_SQL, {"lock_name": self._lock_name, "timeout_ms": timeout_ms}
                )
            except SQLSpecError as exc:
                translated = self._tracker._translate_mssql_lock_exception(self._lock_name, self._timeout_seconds, exc)
                if translated is not None:
                    translated.__cause__ = exc
                    raise translated from exc
                raise
            self._tracker._validate_mssql_lock_result(self._lock_name, ms_result)
            return
        if self._lock_kind == "sqlite":
            if await _driver_in_transaction_async(self._driver):
                return
            await self._driver.execute("BEGIN IMMEDIATE")
            self._tracker._sqlite_lock_owners.add(self._driver_id)
            self._sqlite_locked = True

    async def _enter_lease(self) -> None:
        tracker = self._tracker
        target = tracker._lock_schema_target()
        lease_error: SQLSpecError | None = None
        try:
            await ensure_schema_async(self._driver, [target], manage_schema=True, commit=True)
        except SQLSpecError as exc:
            lease_error = exc
        if lease_error is not None:
            with suppress(Exception):
                if await _driver_in_transaction_async(self._driver):
                    await self._driver.rollback()
            await ensure_schema_async(self._driver, [target], manage_schema=True, commit=True)
        owner_token = uuid4().hex
        timeout_seconds = max(self._timeout_seconds, 0)
        deadline = _monotonic() + timeout_seconds
        lease_ms = tracker.lock_lease_seconds * _MILLISECONDS_PER_SECOND
        while True:
            now_ms = _wall_clock_ms()
            claim_error: DeadlockError | IntegrityError | SerializationConflictError | None = None
            try:
                await self._driver.execute(tracker._lease_delete_expired(self._lock_name, now_ms))
                await self._driver.execute(tracker._lease_insert(self._lock_name, owner_token, now_ms + lease_ms))
                await tracker._safe_commit(self._driver)
            except (DeadlockError, IntegrityError, SerializationConflictError) as exc:
                claim_error = exc
            if claim_error is not None:
                with suppress(Exception):
                    if await _driver_in_transaction_async(self._driver):
                        await self._driver.rollback()
                remaining = deadline - _monotonic()
                if remaining <= 0:
                    raise with_cause(_lease_timeout_error(self._lock_name, timeout_seconds), None) from None
                await _async_sleep(min(_LEASE_LOCK_POLL_INTERVAL_SECONDS, remaining))
                continue
            self._owner_token = owner_token
            tracker._lease_owners[self._driver_id] = (self._lock_name, owner_token)
            return

    async def _exit_lease(self, has_error: bool) -> None:
        self._tracker._lease_owners.pop(self._driver_id, None)
        if has_error:
            with suppress(Exception):
                if await _driver_in_transaction_async(self._driver):
                    await self._driver.rollback()
            try:
                await self._release_lease()
            except Exception as unlock_exc:
                _log_lock_release_failure(self._driver, self._lock_name, unlock_exc)
            return
        await self._release_lease()

    async def _release_lease(self) -> None:
        if not self._tracker._supports_reliable_rowcount(self._driver):
            holder = self._tracker._lease_holder(
                await self._driver.execute(self._tracker._lease_owner_query(self._lock_name))
            )
            if holder is None or holder[0] != self._owner_token:
                await self._tracker._safe_commit(self._driver)
                raise _lease_expired_error()
            await self._driver.execute(self._tracker._lease_release(self._lock_name, self._owner_token))
            remaining = self._tracker._lease_holder(
                await self._driver.execute(self._tracker._lease_owner_query(self._lock_name))
            )
            await self._tracker._safe_commit(self._driver)
            if remaining is not None:
                raise _lease_expired_error()
            return
        result = await self._driver.execute(self._tracker._lease_release(self._lock_name, self._owner_token))
        rows_affected = getattr(result, "rows_affected", None)
        if rows_affected is not None and rows_affected > 0:
            await self._tracker._safe_commit(self._driver)
            return
        holder = self._tracker._lease_holder(
            await self._driver.execute(self._tracker._lease_owner_query(self._lock_name))
        )
        await self._tracker._safe_commit(self._driver)
        if holder is not None or rows_affected == 0:
            raise _lease_expired_error()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> Literal[False]:
        if not self._lock_kind:
            return False
        has_error = exc_type is not None
        if self._lock_kind == "lease":
            await self._exit_lease(has_error)
            return False
        if self._lock_kind == "postgres":
            await self._release_postgres_lock(has_error)
            return False
        if self._lock_kind == "mysql":
            await self._release_named_lock("SELECT RELEASE_LOCK(:lock_name)", {"lock_name": self._lock_name}, has_error)
            return False
        if self._lock_kind == "mssql":
            await self._release_named_lock(
                self._tracker._MSSQL_RELEASE_LOCK_SQL, {"lock_name": self._lock_name}, has_error
            )
            return False
        if self._lock_kind == "sqlite" and self._sqlite_locked:
            await self._release_sqlite_lock(has_error)
        return False

    async def _release_postgres_lock(self, has_error: bool) -> None:
        if has_error:
            with suppress(Exception):
                if await _driver_in_transaction_async(self._driver):
                    await self._driver.rollback()
        await self._release_named_lock("SELECT pg_advisory_unlock(:lock_id)", {"lock_id": self._lock_id}, has_error)

    async def _release_named_lock(self, sql_stmt: str, params: "dict[str, Any]", has_error: bool) -> None:
        if has_error:
            try:
                await self._driver.execute(sql_stmt, params)
            except Exception as unlock_exc:
                _log_lock_release_failure(self._driver, self._lock_name, unlock_exc)
            return
        await self._driver.execute(sql_stmt, params)

    async def _release_sqlite_lock(self, has_error: bool) -> None:
        self._sqlite_locked = False
        self._tracker._sqlite_lock_owners.discard(self._driver_id)
        if has_error:
            try:
                if await _driver_in_transaction_async(self._driver):
                    await self._driver.rollback()
            except Exception as rollback_exc:
                _log_lock_release_failure(self._driver, self._lock_name, rollback_exc)
            return
        if await _driver_in_transaction_async(self._driver):
            await self._driver.commit()
