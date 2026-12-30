"""Migration execution engine for SQLSpec."""

import ast
import contextlib
import copy
import hashlib
import inspect
import logging
import re
import sys
import time
from abc import abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast, overload

from sqlspec.core.statement import SQL
from sqlspec.exceptions import MigrationError, with_cause
from sqlspec.loader import SQLFileLoader
from sqlspec.migrations.checksum import MigrationChecksums, _canonicalize_marker_content, match_migration_checksums
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.loaders import (
    PythonFileLoader,
    _load_migration_sql,
    get_migration_loader,
    load_reconcile_callable,
    load_reconcile_downgrade_callable,
)
from sqlspec.migrations.templates import TemplateDescriptionHints
from sqlspec.migrations.utils import resolve_default_schema as _resolve_default_schema
from sqlspec.migrations.version import extract_migration_version, parse_extension_stem, parse_version
from sqlspec.observability._common import resolve_db_system
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.sync_tools import async_

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator

    from sqlspec.config import DatabaseConfigProtocol
    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase
    from sqlspec.migrations.base import ExtensionReconcilerDescriptor, LoadedMigrationMetadata
    from sqlspec.observability._runtime import ObservabilityRuntime

__all__ = (
    "AsyncMigrationRunner",
    "BaseMigrationRunner",
    "SyncMigrationRunner",
    "create_migration_runner",
    "extract_replaces_versions",
)

logger: Final = get_logger("sqlspec.migrations.runner")

_TRANSACTIONAL_HEADER_PATTERN: Final = re.compile(r"^transactional:\s*(true|false)\s*$", re.IGNORECASE)
_SCHEMA_HEADER_PATTERN: Final = re.compile(r"^schema:\s*(\S+)\s*$", re.IGNORECASE)
_SCHEMA_IDENTIFIER_PATTERN: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


class BaseMigrationRunner:
    """Base migration runner with common functionality shared between sync and async implementations."""

    def __init__(
        self,
        migrations_path: Path,
        extension_migrations: "dict[str, Path] | None" = None,
        context: "MigrationContext | None" = None,
        extension_configs: "dict[str, dict[str, Any]] | None" = None,
        runtime: "ObservabilityRuntime | None" = None,
        description_hints: "TemplateDescriptionHints | None" = None,
        summary_only: bool = False,
        use_logger: bool = False,
    ) -> None:
        """Initialize the migration runner.

        Args:
            migrations_path: Path to the directory containing migration files.
            extension_migrations: Optional mapping of extension names to their migration paths.
            context: Optional migration context for Python migrations.
            extension_configs: Optional mapping of extension names to their configurations.
            runtime: Observability runtime shared with command/context consumers.
            description_hints: Hints for extracting migration descriptions.
            summary_only: Whether summary-only logging is enabled.
            use_logger: Whether to emit log output. Defaults to False (CLI mode).
        """
        self.migrations_path = migrations_path
        self.extension_migrations = extension_migrations or {}
        self.runtime = runtime
        self.loader = SQLFileLoader(runtime=runtime)
        self._extension_sql_loaders: dict[str, SQLFileLoader] = {}
        self.project_root: Path | None = None
        self.context = context
        self.extension_configs = extension_configs or {}
        self._listing_digest: str | None = None
        self._listing_cache: list[tuple[str, Path]] | None = None
        self._listing_signatures: dict[str, tuple[int, int]] = {}
        self._metadata_cache: dict[str, _CachedMigrationMetadata] = {}
        self._step_savepoint_drivers: set[int] = set()
        self._savepoint_recovered_drivers: set[int] = set()
        self._unrecovered_step_drivers: set[int] = set()
        self.description_hints = description_hints or TemplateDescriptionHints()
        self.summary_only = summary_only
        self.use_logger = use_logger

    @staticmethod
    def verify_migration_checksum(
        content: str,
        recorded_checksum: str,
        *,
        previous_version: "str | None" = None,
        recorded_down_checksum: "str | None" = None,
        suffix: str = ".sql",
        dialect: "str | None" = None,
    ) -> bool:
        """Verify migration content against a stored SHA-256 or MD5 checksum.

        Args:
            content: The migration file content.
            recorded_checksum: Hex digest recorded in the migration tracking table.
            previous_version: Optional prior version string when reconciling a renamed migration.
            recorded_down_checksum: Optional downgrade digest recorded in ``ddl_migrations.down_checksum``.
            suffix: Migration file suffix (``.sql`` or ``.py``).
            dialect: Optional SQL dialect name.

        Returns:
            True when the canonicalized content digest matches ``recorded_checksum``.
        """
        return match_migration_checksums(
            content,
            recorded_checksum,
            recorded_down_checksum,
            suffix=suffix,
            dialect=dialect,
            previous_version=previous_version,
        ).matched

    @staticmethod
    def match_migration_checksum(
        content: str,
        recorded_checksum: str,
        *,
        previous_version: "str | None" = None,
        recorded_down_checksum: "str | None" = None,
        suffix: str = ".sql",
        dialect: "str | None" = None,
    ) -> "Literal['content', 'marker', 'legacy'] | None":
        """Identify which canonical form of migration content matches a recorded checksum.

        The content-only form is compared first, followed by the full-file marker form,
        the stripped-header form, and (for 32-character hex MD5 digests only) pre-v0.67.0
        forms that retained ``Version:`` headers or raw content.

        Args:
            content: The migration file content.
            recorded_checksum: Hex digest recorded in the migration tracking table.
            previous_version: Optional prior version string when reconciling a renamed migration
                against an MD5 checksum that retained header versions.
            recorded_down_checksum: Optional downgrade digest recorded in ``ddl_migrations.down_checksum``.
            suffix: Migration file suffix (``.sql`` or ``.py``).
            dialect: Optional SQL dialect name.

        Returns:
            ``"content"``, ``"marker"``, or ``"legacy"`` for the matching form, or None when no form matches.
        """
        result = match_migration_checksums(
            content,
            recorded_checksum,
            recorded_down_checksum,
            suffix=suffix,
            dialect=dialect,
            previous_version=previous_version,
        )
        if not result.matched:
            return None
        return cast("Literal['content', 'marker', 'legacy']", result.format)

    def set_summary_only(self, value: bool) -> None:
        """Set summary-only logging behavior for migration runner."""
        self.summary_only = value

    def set_use_logger(self, value: bool) -> None:
        """Set whether to emit log output.

        Args:
            value: True to enable logging, False for silent mode (CLI default).
        """
        self.use_logger = value

    def set_driver(self, driver: "SyncDriverAdapterBase | AsyncDriverAdapterBase") -> None:
        """Bind the active session driver to the migration context."""
        if self.context is not None:
            self.context.driver = driver

    @contextlib.contextmanager
    def use_step_savepoints(self, driver: Any) -> "Generator[None, None, None]":
        """Isolate transactional migration steps in savepoints when an outer transaction lock is held.

        Yields:
            Control to the caller while outer-lock savepoints isolate transactional steps.
        """
        driver_id = id(driver)
        self._step_savepoint_drivers.add(driver_id)
        self._savepoint_recovered_drivers.discard(driver_id)
        self._unrecovered_step_drivers.discard(driver_id)
        try:
            yield
        finally:
            self._step_savepoint_drivers.discard(driver_id)

    def pop_savepoint_recovered(self, driver: Any) -> bool:
        """Return and clear whether ``driver`` just unwound via a clean step savepoint rollback."""
        driver_id = id(driver)
        if driver_id in self._savepoint_recovered_drivers:
            self._savepoint_recovered_drivers.discard(driver_id)
            return True
        return False

    def pop_unrecovered_step_failure(self, driver: Any) -> bool:
        """Return and clear whether ``driver`` failed under an outer lock without savepoint recovery."""
        driver_id = id(driver)
        if driver_id in self._unrecovered_step_drivers:
            self._unrecovered_step_drivers.discard(driver_id)
            return True
        return False

    def clear_caches(self) -> None:
        """Clear the SQL loader caches and the migration metadata cache.

        Call after migration files are created, rewritten, renamed, or deleted on disk so the
        next load re-reads them instead of resolving query names against stale paths.
        """
        self.loader.clear_cache()
        for extension_loader in self._extension_sql_loaders.values():
            extension_loader.clear_cache()
        self._metadata_cache.clear()

    def calculate_checksum(self, content: str, *, suffix: str = ".sql", dialect: "str | None" = None) -> str:
        """Calculate content-only SHA-256 upgrade checksum of migration content.

        Canonicalizes content by dropping plain comments, insignificant whitespace,
        empty statements, and version-dependent headers while keeping executable
        SQL, directives, optimizer hints, and MySQL executable comments intact.

        Args:
            content: The migration file content.
            suffix: Migration file suffix (``.sql`` or ``.py``).
            dialect: Optional SQL dialect override. Defaults to the runner's context dialect.

        Returns:
            SHA-256 upgrade checksum hex string.
        """
        return self.calculate_checksums(content, suffix=suffix, dialect=dialect).up

    def calculate_checksums(
        self, content: str, *, suffix: str = ".sql", dialect: "str | None" = None
    ) -> MigrationChecksums:
        """Calculate independent content-only SHA-256 digests for upgrade and downgrade sections.

        Args:
            content: The migration file content.
            suffix: Migration file suffix (``.sql`` or ``.py``).
            dialect: Optional SQL dialect override. Defaults to the runner's context dialect.

        Returns:
            ``MigrationChecksums`` containing ``up`` and optional ``down`` digests.
        """
        raw_dialect = self.context.dialect if self.context is not None else None
        resolved_dialect = (raw_dialect or None) if dialect is None else (dialect or None)
        return MigrationChecksums.from_content(content, suffix=suffix, dialect=resolved_dialect)

    @abstractmethod
    def load_migration(self, file_path: Path) -> "LoadedMigrationMetadata | Awaitable[LoadedMigrationMetadata]":
        """Load a migration file and extract its components.

        Args:
            file_path: Path to the migration file.

        Returns:
            Dictionary containing migration metadata and queries.
            For async implementations, returns a coroutine.
        """

    @abstractmethod
    def get_migration_files(self) -> "list[tuple[str, Path]] | Awaitable[list[tuple[str, Path]]]":
        """Get all migration files sorted by version."""

    def should_use_transaction(
        self, migration: "LoadedMigrationMetadata", config: "DatabaseConfigProtocol[Any, Any, Any]"
    ) -> bool:
        """Determine if migration should run in a transaction.

        An explicit per-migration directive takes precedence over the config's
        transactional-DDL capability, so a data migration can still run
        atomically on a backend that restricts DDL in transactions.

        Args:
            migration: Migration metadata dictionary.
            config: The database configuration instance.

        Returns:
            True if migration should be wrapped in a transaction.
        """
        if migration.get("transactional") is not None:
            return bool(migration["transactional"])

        if not config.supports_transactional_ddl:
            return False

        migration_config = cast("dict[str, Any]", config.migration_config) or {}
        return bool(migration_config.get("transactional", True))

    @staticmethod
    def _canonicalize_migration_content(content: str) -> str:
        """Replace version-dependent headers with version-free markers before hashing."""
        return _canonicalize_marker_content(content)

    def _log_migration_event(self, level: int, event: str, **extra_fields: Any) -> None:
        """Log migration events, respecting use_logger and summary_only settings."""
        if not self.use_logger:
            return
        if self.summary_only and level == logging.INFO:
            return
        log_with_context(logger, level, event, **extra_fields)

    def _metric(self, name: str, amount: float = 1.0) -> None:
        if self.runtime is None:
            return
        self.runtime.increment_metric(name, amount)

    def _iter_directory_entries(self, base_path: Path, extension_name: "str | None") -> "list[_MigrationFileEntry]":
        """Collect migration files discovered under a base path."""

        if not base_path.exists():
            return []

        entries: list[_MigrationFileEntry] = []
        for pattern in ("*.sql", "*.py"):
            for file_path in sorted(base_path.glob(pattern)):
                if file_path.name.startswith("."):
                    continue
                entries.append(_MigrationFileEntry(path=file_path, extension_name=extension_name))
        return entries

    def _collect_listing_entries(self) -> "tuple[list[_MigrationFileEntry], dict[str, tuple[int, int]], str]":
        """Gather migration files, stat signatures, and digest for cache validation."""

        entries: list[_MigrationFileEntry] = []
        signatures: dict[str, tuple[int, int]] = {}
        digest_source = hashlib.md5(usedforsecurity=False)

        for entry in self._iter_directory_entries(self.migrations_path, None):
            self._record_entry(entry, entries, signatures, digest_source)

        for ext_name, ext_path in self.extension_migrations.items():
            for entry in self._iter_directory_entries(ext_path, ext_name):
                self._record_entry(entry, entries, signatures, digest_source)

        return entries, signatures, digest_source.hexdigest()

    def _record_entry(
        self,
        entry: "_MigrationFileEntry",
        entries: "list[_MigrationFileEntry]",
        signatures: "dict[str, tuple[int, int]]",
        digest_source: Any,
    ) -> None:
        """Record entry metadata for cache decisions."""

        try:
            stat_result = entry.path.stat()
        except FileNotFoundError:
            return

        path_str = str(entry.path)
        token = (stat_result.st_mtime_ns, stat_result.st_size)
        signatures[path_str] = token
        digest_source.update(path_str.encode("utf-8"))
        digest_source.update(f"{token[0]}:{token[1]}".encode())
        entries.append(entry)

    def _build_sorted_listing(self, entries: "list[_MigrationFileEntry]") -> "list[tuple[str, Path]]":
        """Construct sorted migration listing from directory entries.

        Raises:
            MigrationError: If two migration files resolve to the same version.
        """
        migrations: list[tuple[str, Path]] = []
        seen_versions: dict[str, Path] = {}
        ext_order = {name: idx for idx, name in enumerate(self.extension_migrations)}

        for entry in entries:
            version = self._extract_version(entry.path.name)
            if not version:
                continue
            if entry.extension_name and not version.startswith("ext_"):
                version = f"ext_{entry.extension_name}_{version}"
            previous_path = seen_versions.get(version)
            if previous_path is not None:
                msg = f"Duplicate migration version {version!r} found in {previous_path} and {entry.path}"
                raise MigrationError(msg)
            seen_versions[version] = entry.path
            migrations.append((version, entry.path))

        def version_sort_key(migration_tuple: "tuple[str, Path]") -> "Any":
            version_str = migration_tuple[0]
            try:
                parsed = parse_version(version_str)
            except ValueError:
                return (2, 0, version_str)
            if parsed.extension is not None:
                return (0, ext_order.get(parsed.extension, len(ext_order)), parsed)
            return (1, 0, parsed)

        return sorted(migrations, key=version_sort_key)

    def _log_listing_invalidation(
        self, previous: "dict[str, tuple[int, int]]", current: "dict[str, tuple[int, int]]"
    ) -> None:
        """Log cache invalidation details at INFO level."""

        prev_keys = set(previous)
        curr_keys = set(current)
        added = curr_keys - prev_keys
        removed = prev_keys - curr_keys
        modified = {key for key in prev_keys & curr_keys if previous[key] != current[key]}
        self._log_migration_event(
            logging.INFO,
            "migration.listing.invalidated",
            added_count=len(added),
            removed_count=len(removed),
            modified_count=len(modified),
        )
        self._metric("migrations.listing.cache_invalidations")
        if added:
            self._metric("migrations.listing.added", float(len(added)))
        if removed:
            self._metric("migrations.listing.removed", float(len(removed)))
        if modified:
            self._metric("migrations.listing.modified", float(len(modified)))

    def _extract_version(self, filename: str) -> "str | None":
        """Extract version from filename.

        Supports sequential (0001), timestamp (20251011120000), and extension-prefixed
        (ext_litestar_0001) version formats.

        Args:
            filename: The migration filename.

        Returns:
            The extracted version string or None.
        """
        return extract_migration_version(filename)

    def _load_migration_listing(self) -> "list[tuple[str, Path]]":
        """Build the cached migration listing shared by sync/async runners."""
        entries, signatures, digest = self._collect_listing_entries()
        cached_listing = self._listing_cache

        if cached_listing is not None and self._listing_digest == digest:
            self._metric("migrations.listing.cache_hit")
            self._metric("migrations.listing.files_cached", float(len(cached_listing)))
            self._log_migration_event(logging.DEBUG, "migration.listing.cache_hit", file_count=len(cached_listing))
            return cached_listing

        files = self._build_sorted_listing(entries)
        previous_digest = self._listing_digest
        previous_signatures = self._listing_signatures

        self._metric("migrations.listing.cache_miss")
        self._metric("migrations.listing.files_scanned", float(len(files)))

        self._listing_cache = files
        self._listing_signatures = signatures
        self._listing_digest = digest

        if previous_digest is None:
            self._log_migration_event(logging.DEBUG, "migration.listing.cache_primed", file_count=len(files))
        else:
            self._log_listing_invalidation(previous_signatures, signatures)

        return files

    def _load_metadata(self, file_path: Path, version: "str | None" = None) -> "LoadedMigrationMetadata":
        """Load common migration metadata that doesn't require async operations.

        Args:
            file_path: Path to the migration file.
            version: Optional pre-extracted version (preserves prefixes like ext_adk_0001).

        Returns:
            Partial migration metadata dictionary.
        """
        cache_key = str(file_path)
        stat_result = file_path.stat()
        cached_metadata = self._metadata_cache.get(cache_key)
        if (
            cached_metadata
            and cached_metadata.mtime_ns == stat_result.st_mtime_ns
            and cached_metadata.size == stat_result.st_size
        ):
            self._metric("migrations.metadata.cache_hit")
            self._log_migration_event(logging.DEBUG, "migration.metadata.cache_hit", file_path=cache_key)
            metadata = cast("LoadedMigrationMetadata", cached_metadata.clone())
            metadata["file_path"] = file_path
            if version is not None:
                metadata["version"] = version
            return metadata

        self._metric("migrations.metadata.cache_miss")
        self._metric("migrations.metadata.bytes", float(stat_result.st_size))

        content = file_path.read_text(encoding="utf-8")
        checksums = self.calculate_checksums(content, suffix=file_path.suffix)
        checksum = checksums.up
        down_checksum = checksums.down
        if version is None:
            version = self._extract_version(file_path.name)
            if version and not version.startswith("ext_"):
                for ext_name, ext_path in self.extension_migrations.items():
                    if file_path.parent == ext_path:
                        version = f"ext_{ext_name}_{version}"
                        break
        description = self._extract_description(content, file_path)
        if not description:
            description = file_path.stem.split("_", 1)[1] if "_" in file_path.stem else ""

        transactional: bool | None = None
        schema: str | None = None
        if file_path.suffix == ".sql":
            transactional, candidate_schema = _extract_sql_header_directives(content)
            if candidate_schema is not None:
                if not _SCHEMA_IDENTIFIER_PATTERN.fullmatch(candidate_schema):
                    msg = f"Invalid schema directive '{candidate_schema}' in migration {file_path.name}"
                    raise MigrationError(msg)
                schema = candidate_schema

        replaces = extract_replaces_versions(content, file_path.suffix)

        metadata = cast(
            "LoadedMigrationMetadata",
            {
                "version": version,
                "description": description,
                "file_path": file_path,
                "checksum": checksum,
                "down_checksum": down_checksum,
                "content": content,
                "transactional": transactional,
                "schema": schema,
                "replaces": replaces,
            },
        )
        self._metadata_cache[cache_key] = _CachedMigrationMetadata(
            metadata=dict(metadata), mtime_ns=stat_result.st_mtime_ns, size=stat_result.st_size
        )
        if cached_metadata:
            self._log_migration_event(logging.DEBUG, "migration.metadata.cache_invalidated", file_path=cache_key)
        else:
            self._log_migration_event(logging.DEBUG, "migration.metadata.cached", file_path=cache_key)
        return metadata

    def _extract_description(self, content: str, file_path: Path) -> str:
        if file_path.suffix == ".sql":
            return self._extract_sql_description(content)
        if file_path.suffix == ".py":
            return self._extract_python_description(content)
        return ""

    def _extract_sql_description(self, content: str) -> str:
        keys = self.description_hints.sql_keys
        for line in _split_header_lines(content):
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith("--"):
                body = stripped.lstrip("-").strip()
                if not body:
                    continue
                if ":" in body:
                    key, value = body.split(":", 1)
                    if key.strip() in keys:
                        return value.strip()
                continue
            break
        return ""

    def _extract_python_description(self, content: str) -> str:
        try:
            module = ast.parse(content)
        except SyntaxError:
            return ""
        docstring = ast.get_docstring(module) or ""
        keys = self.description_hints.python_keys
        for line in _split_header_lines(docstring):
            stripped = line.strip()
            if not stripped:
                continue
            if ":" in stripped:
                key, value = stripped.split(":", 1)
                if key.strip() in keys:
                    return value.strip()
            return stripped
        return ""

    def _migration_context(self, file_path: Path) -> "MigrationContext | None":
        """Get the appropriate context for a migration file.

        Args:
            file_path: Path to the migration file.

        Returns:
            Migration context to use, or None to use default.
        """
        context_to_use = self.context
        if context_to_use and file_path.name.startswith("ext_"):
            version = self._extract_version(file_path.name)
            if version and version.startswith("ext_"):
                extension = parse_extension_stem(version)
                if extension is not None:
                    ext_name = extension[0]
                    if ext_name in self.extension_configs:
                        context_to_use = MigrationContext(
                            dialect=self.context.dialect if self.context else None,
                            config=self.context.config if self.context else None,
                            driver=self.context.driver if self.context else None,
                            metadata=self.context.metadata.copy() if self.context and self.context.metadata else {},
                            extension_config=self.extension_configs[ext_name],
                        )

        for ext_name, ext_path in self.extension_migrations.items():
            if file_path.parent == ext_path:
                if ext_name in self.extension_configs and self.context:
                    context_to_use = MigrationContext(
                        config=self.context.config,
                        dialect=self.context.dialect,
                        driver=self.context.driver,
                        metadata=self.context.metadata.copy() if self.context.metadata else {},
                        extension_config=self.extension_configs[ext_name],
                    )
                break

        return context_to_use

    def _build_reconciler_context(
        self, driver: "SyncDriverAdapterBase | AsyncDriverAdapterBase", descriptor: "ExtensionReconcilerDescriptor"
    ) -> MigrationContext:
        """Build an isolated MigrationContext for a single reconciler execution."""
        if self.context is not None and self.context.config is not None:
            context = MigrationContext.from_config(self.context.config)
            if context.dialect is None and self.context.dialect is not None:
                context.dialect = self.context.dialect
        else:
            context = MigrationContext(
                dialect=self.context.dialect if self.context else None,
                config=self.context.config if self.context else None,
            )
        context.driver = driver
        context.extension_config = copy.deepcopy(self.extension_configs.get(descriptor.name, {}))
        context.metadata = {}
        return context

    @staticmethod
    def _validate_reconciler_return_value(descriptor: "ExtensionReconcilerDescriptor", result: Any) -> None:
        """Validate that a reconcile(context) callback returned None."""
        if result is not None:
            msg = (
                f"Extension reconciler '{descriptor.name}' ({descriptor.module_path}) "
                f"must return None, got {type(result).__name__}"
            )
            raise MigrationError(msg)

    @staticmethod
    def _wrap_reconciler_error(descriptor: "ExtensionReconcilerDescriptor", exc: Exception) -> MigrationError:
        """Wrap non-MigrationError callback exceptions without interpolating raw messages."""
        if isinstance(exc, MigrationError):
            return exc
        msg = f"Extension reconciler '{descriptor.name}' ({descriptor.module_path}) failed with {type(exc).__name__}"
        error = MigrationError(msg)
        error.__cause__ = exc
        return error

    def _resolve_migration_schema(self, migration: "LoadedMigrationMetadata") -> str | None:
        """Return the migration's schema directive when present, otherwise the configured default.

        Args:
            migration: Migration metadata.

        Returns:
            The schema to apply, or None when no schema applies.

        Raises:
            MigrationError: The adapter lacks schema support and a directive or default schema is set.
        """
        config = self.context.config if self.context else None
        supports_schemas = bool(getattr(config, "supports_migration_schemas", False))
        adapter = type(config).__name__ if config else "Adapter"
        directive_schema = migration.get("schema")
        if directive_schema is not None:
            if not supports_schemas:
                msg = f"{adapter} does not support migration schema directives; schema={directive_schema!r}"
                raise MigrationError(msg)
            return directive_schema
        migration_config = cast("dict[str, Any] | None", getattr(config, "migration_config", None))
        default_schema = _resolve_default_schema(migration_config)
        if default_schema is not None and not supports_schemas:
            msg = (
                f"{adapter} does not support migration default schemas; "
                f"remove default_schema={default_schema!r} from migration_config."
            )
            raise MigrationError(msg)
        return default_schema

    def _resolve_use_transaction(self, migration: "LoadedMigrationMetadata", use_transaction: "bool | None") -> bool:
        """Resolve the effective transaction flag for a migration."""
        if use_transaction is None:
            config = self.context.config if self.context else None
            use_transaction = self.should_use_transaction(migration, config) if config else False
        return bool(use_transaction)

    def _log_migration_missing(
        self, driver: Any, migration: "LoadedMigrationMetadata", operation: str, event: str
    ) -> None:
        """Record metrics and a warning for a migration with no SQL to apply."""
        self._metric(f"migrations.{operation}.skipped")
        self._log_migration_event(
            logging.WARNING,
            event,
            db_system=resolve_db_system(type(driver).__name__),
            version=migration.get("version"),
            status="missing",
        )

    def _begin_migration_span(
        self, driver: Any, migration: "LoadedMigrationMetadata", operation: str, event: str, use_transaction: bool
    ) -> Any:
        """Start the observability span for a migration and log the start event."""
        runtime = self.runtime
        span = None
        if runtime is not None:
            span = runtime.start_migration_span(operation, version=migration.get("version"))
            runtime.increment_metric(f"migrations.{operation}.invocations")
        self._log_migration_event(
            logging.INFO,
            event,
            db_system=resolve_db_system(type(driver).__name__),
            version=migration.get("version"),
            use_transaction=use_transaction,
            status="start",
        )
        return span

    def _finish_migration_span_success(
        self,
        span: Any,
        driver: Any,
        migration: "LoadedMigrationMetadata",
        operation: str,
        event: str,
        execution_time: int,
    ) -> None:
        """Close the observability span and log completion for a successful migration."""
        runtime = self.runtime
        if runtime is not None:
            runtime.increment_metric(f"migrations.{operation}.applied")
            runtime.increment_metric(f"migrations.{operation}.duration_ms", float(execution_time))
            runtime.end_migration_span(span, duration_ms=execution_time)
        self._log_migration_event(
            logging.INFO,
            event,
            db_system=resolve_db_system(type(driver).__name__),
            version=migration.get("version"),
            duration_ms=execution_time,
            status="complete",
        )

    def _finish_migration_span_error(
        self,
        span: Any,
        driver: Any,
        migration: "LoadedMigrationMetadata",
        operation: str,
        event: str,
        start_time: float,
        exc: Exception,
    ) -> None:
        """Close the observability span and log failure for a migration."""
        duration_ms = int((time.perf_counter() - start_time) * 1000)
        runtime = self.runtime
        if runtime is not None:
            runtime.increment_metric(f"migrations.{operation}.errors")
            runtime.end_migration_span(span, duration_ms=duration_ms, error=exc)
        self._log_migration_event(
            logging.ERROR,
            event,
            db_system=resolve_db_system(type(driver).__name__),
            version=migration.get("version"),
            duration_ms=duration_ms,
            error_type=type(exc).__name__,
            status="failed",
        )

    def _check_missing_direction(self, migration: "LoadedMigrationMetadata", direction: str) -> bool:
        """Return True when a migration lacks the requested direction's query.

        Called during migration loading before the ``has_*grade`` fields exist, so
        an absent field is treated as "not yet known" and does not short-circuit.

        Raises:
            ValueError: When an upgrade query is required but absent.
        """
        if f"has_{direction}grade" in migration and not migration.get(f"has_{direction}grade"):
            if direction == "down":
                self._log_migration_event(
                    logging.WARNING, "migration.downgrade.missing", version=migration.get("version")
                )
                return True
            msg = f"Migration {migration.get('version')} has no upgrade query"
            raise ValueError(msg)
        return False

    def _handle_migration_sql_error(
        self, migration: "LoadedMigrationMetadata", direction: str, error: Exception
    ) -> None:
        """Swallow a downgrade loader failure with a warning; re-raise for upgrades.

        Raises:
            ValueError: When an upgrade query fails to load.
        """
        if direction == "down":
            self._log_migration_event(
                logging.WARNING, "migration.downgrade.load_failed", version=migration.get("version"), error=str(error)
            )
            return
        msg = f"Failed to load upgrade for migration {migration.get('version')}: {error}"
        raise with_cause(ValueError(msg), error) from error

    def _finalize_migration_sql(self, sql_statements: Any) -> "list[str] | None":
        """Normalize loader output into a SQL statement list, or None when absent.

        An empty list is preserved as a no-op the caller still records.
        """
        if sql_statements is None:
            return None
        return cast("list[str]", sql_statements)

    def _migration_sql_loader(self, file_path: Path, version: "str | None") -> SQLFileLoader:
        """Return the isolated core SQL loader for an extension migration."""
        extension = parse_extension_stem(version) if version else None
        if file_path.suffix != ".sql" or extension is None:
            return self.loader

        extension_name, _ = extension
        if self.extension_migrations.get(extension_name) != file_path.parent:
            return self.loader

        loader = self._extension_sql_loaders.get(extension_name)
        if loader is None:
            loader = SQLFileLoader(runtime=self.runtime)
            self._extension_sql_loaders[extension_name] = loader
        return loader

    def _prepare_migration_load(self, file_path: Path, version: "str | None") -> "tuple[LoadedMigrationMetadata, Any]":
        """Load base migration metadata, construct and validate the file loader."""
        metadata = self._load_metadata(file_path, version)
        context_to_use = self._migration_context(file_path)
        sql_loader = self._migration_sql_loader(file_path, metadata["version"])
        loader = get_migration_loader(file_path, self.migrations_path, self.project_root, context_to_use, sql_loader)
        loader.validate_migration_file(file_path)
        return (metadata, loader)

    @staticmethod
    def _record_bulk_migration_queries(
        all_queries: "dict[str, SQL]", version: str, up_sql: "list[str] | None", down_sql: "list[str] | None"
    ) -> None:
        """Store upgrade/downgrade SQL text in ``all_queries`` for bulk loading."""
        if up_sql:
            all_queries[f"migrate-{version}-up"] = SQL(";\n".join(up_sql))
        if down_sql:
            all_queries[f"migrate-{version}-down"] = SQL(";\n".join(down_sql))

    @staticmethod
    def _reconcile_step_metadata(
        descriptor: "ExtensionReconcilerDescriptor", direction: Literal["up", "down"]
    ) -> "LoadedMigrationMetadata":
        """Build synthetic migration metadata for an extension reconciler step."""
        suffix = "reconcile" if direction == "up" else "reconcile_down"
        return cast("LoadedMigrationMetadata", {"version": f"ext_{descriptor.name}_{suffix}", "transactional": None})

    def _load_reconciler_callable(
        self, descriptor: "ExtensionReconcilerDescriptor", *, direction: Literal["up", "down"]
    ) -> "Callable[[Any], Any] | None":
        """Load the reconcile or downgrade callable for an extension descriptor."""
        if direction == "down":
            return load_reconcile_downgrade_callable(
                descriptor.module_path, extension_name=descriptor.name, project_root=self.project_root
            )
        return load_reconcile_callable(
            descriptor.module_path, extension_name=descriptor.name, project_root=self.project_root
        )

    def _clear_step_savepoint_state(self, driver: Any) -> None:
        """Reset per-driver savepoint recovery flags before starting a step savepoint."""
        driver_id = id(driver)
        self._savepoint_recovered_drivers.discard(driver_id)
        self._unrecovered_step_drivers.discard(driver_id)

    def _record_savepoint_recovery_outcome(self, driver: Any, *, rolled_back: bool, released: bool) -> None:
        """Record whether step-savepoint rollback and release both succeeded."""
        if rolled_back and released:
            self._savepoint_recovered_drivers.add(id(driver))
        else:
            self._unrecovered_step_drivers.add(id(driver))


class SyncMigrationRunner(BaseMigrationRunner):
    """Synchronous migration runner with pure sync methods."""

    def get_migration_files(self) -> "list[tuple[str, Path]]":
        """Get all migration files sorted by version.

        Returns:
            List of (version, path) tuples sorted by version.
        """
        return self._load_migration_listing()

    def load_migration(self, file_path: Path, version: "str | None" = None) -> "LoadedMigrationMetadata":
        """Load a migration file and extract its components.

        Args:
            file_path: Path to the migration file.
            version: Optional pre-extracted version (preserves prefixes like ext_adk_0001).

        Returns:
            Dictionary containing migration metadata and queries.
        """
        metadata, loader = self._prepare_migration_load(file_path, version)

        has_upgrade, has_downgrade = True, False

        if file_path.suffix == ".sql":
            partial = cast("LoadedMigrationMetadata", {"loader": loader, "file_path": file_path})
            has_upgrade = self._migration_sql(partial, "up") is not None
            has_downgrade = self._migration_sql(partial, "down") is not None
        elif isinstance(loader, PythonFileLoader):
            has_downgrade = loader.has_downgrade(file_path)
        else:
            try:
                partial = cast("LoadedMigrationMetadata", {"loader": loader, "file_path": file_path})
                has_downgrade = self._migration_sql(partial, "down") is not None
            except Exception:
                has_downgrade = False

        metadata.update({"has_upgrade": has_upgrade, "has_downgrade": has_downgrade, "loader": loader})
        return metadata

    def execute_upgrade(
        self,
        driver: "SyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        *,
        use_transaction: "bool | None" = None,
        on_success: "Callable[[int], None] | None" = None,
    ) -> "tuple[str | None, int]":
        """Execute an upgrade migration.

        Args:
            driver: The sync database driver to use.
            migration: Migration metadata dictionary.
            use_transaction: Override transaction behavior. If None, uses should_use_transaction logic.
            on_success: Callback invoked with execution_time_ms before commit (for version tracking).

        Returns:
            Tuple of (sql_content, execution_time_ms).
        """
        return self._execute_migration_step(
            driver, migration, "up", "upgrade", "migration.apply", use_transaction, on_success
        )

    def execute_downgrade(
        self,
        driver: "SyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        *,
        use_transaction: "bool | None" = None,
        on_success: "Callable[[int], None] | None" = None,
    ) -> "tuple[str | None, int]":
        """Execute a downgrade migration.

        Args:
            driver: The sync database driver to use.
            migration: Migration metadata dictionary.
            use_transaction: Override transaction behavior. If None, uses should_use_transaction logic.
            on_success: Callback invoked with execution_time_ms before commit (for version tracking).

        Returns:
            Tuple of (sql_content, execution_time_ms).
        """
        return self._execute_migration_step(
            driver, migration, "down", "downgrade", "migration.rollback", use_transaction, on_success
        )

    def execute_reconciliation(
        self, driver: "SyncDriverAdapterBase", descriptor: "ExtensionReconcilerDescriptor"
    ) -> int:
        """Execute an extension reconcile(context) callback synchronously.

        Args:
            driver: Active synchronous database driver.
            descriptor: Extension reconciler descriptor to execute.

        Returns:
            Elapsed execution time in milliseconds.
        """
        return self._execute_reconciler_step(driver, descriptor, direction="up")

    def execute_reconciliation_downgrade(
        self, driver: "SyncDriverAdapterBase", descriptor: "ExtensionReconcilerDescriptor"
    ) -> int:
        """Execute an extension downgrade(context) callback synchronously.

        Args:
            driver: Active synchronous database driver.
            descriptor: Extension reconciler descriptor to downgrade.

        Returns:
            Elapsed execution time in milliseconds.
        """
        return self._execute_reconciler_step(driver, descriptor, direction="down")

    def load_all_migrations(self) -> "dict[str, SQL]":
        """Load all migrations into a single namespace for bulk operations.

        Returns:
            Dictionary mapping query names to SQL objects.
        """
        all_queries: dict[str, SQL] = {}
        migrations = self.get_migration_files()
        loaded_core_sql = False

        for version, file_path in migrations:
            if file_path.suffix == ".sql":
                if self._migration_sql_loader(file_path, version) is not self.loader:
                    migration = self.load_migration(file_path, version)
                    self._record_bulk_migration_queries(
                        all_queries,
                        version,
                        self._migration_sql(migration, "up"),
                        self._migration_sql(migration, "down"),
                    )
                    continue
                if not self.loader.has_query(f"migrate-{version}-up"):
                    self.loader.load_sql(file_path)
                loaded_core_sql = True
            else:
                context_to_use = self._migration_context(file_path)
                loader = get_migration_loader(
                    file_path, self.migrations_path, self.project_root, context_to_use, self.loader
                )

                try:
                    self._record_bulk_migration_queries(
                        all_queries,
                        version,
                        _load_migration_sql(loader, file_path, "up"),
                        _load_migration_sql(loader, file_path, "down"),
                    )
                except Exception as e:
                    self._log_migration_event(
                        logging.DEBUG, "migration.python.load_failed", file_path=str(file_path), error=str(e)
                    )

        if loaded_core_sql:
            for query_name in self.loader.list_queries():
                all_queries[query_name] = self.loader.get_sql(query_name)

        return all_queries

    def _commit_nontransactional_if_needed(self, driver: "SyncDriverAdapterBase") -> None:
        """Commit an open implicit DBAPI transaction when running outside explicit transaction mode."""
        if id(driver) in self._step_savepoint_drivers:
            return
        if _driver_in_transaction_sync(driver):
            driver.commit()

    def _invoke_reconciler(
        self,
        driver: "SyncDriverAdapterBase",
        descriptor: "ExtensionReconcilerDescriptor",
        *,
        direction: Literal["up", "down"] = "up",
    ) -> None:
        """Load and execute a synchronous reconcile(context) or downgrade(context) callback."""
        context = self._build_reconciler_context(driver, descriptor)
        reconcile_fn = self._load_reconciler_callable(descriptor, direction=direction)
        if reconcile_fn is None:
            return
        result: Any = reconcile_fn(context)
        if inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            msg = (
                f"Extension reconciler '{descriptor.name}' ({descriptor.module_path}) "
                "returned an awaitable in synchronous execution"
            )
            raise MigrationError(msg)
        self._validate_reconciler_return_value(descriptor, result)

    def _execute_reconciler_step(
        self,
        driver: "SyncDriverAdapterBase",
        descriptor: "ExtensionReconcilerDescriptor",
        *,
        direction: Literal["up", "down"],
    ) -> int:
        """Execute an extension reconcile or downgrade callback synchronously."""
        self.set_driver(driver)
        reconcile_meta = self._reconcile_step_metadata(descriptor, direction)
        default_schema = self._resolve_migration_schema(reconcile_meta)
        use_transaction = self._resolve_use_transaction(reconcile_meta, None)
        span = self._begin_migration_span(driver, reconcile_meta, "reconcile", "migration.reconcile", use_transaction)
        start_time = time.perf_counter()
        execution_time = 0

        uses_step_savepoints = id(driver) in self._step_savepoint_drivers
        if use_transaction or uses_step_savepoints:
            step_savepoint = "sqlspec_reconcile_step"
            try:
                if uses_step_savepoints:
                    self._clear_step_savepoint_state(driver)
                    driver.create_savepoint(step_savepoint)
                else:
                    driver.begin()
            except Exception as exc:
                if uses_step_savepoints:
                    self._unrecovered_step_drivers.add(id(driver))
                self._finish_migration_span_error(
                    span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, exc
                )
                raise
            step_error: BaseException | None = None
            try:
                if default_schema:
                    if use_transaction:
                        driver.set_migration_session_schema(default_schema)
                    else:
                        driver.set_migration_non_transactional_schema(default_schema)
                self._invoke_reconciler(driver, descriptor, direction=direction)
                execution_time = int((time.perf_counter() - start_time) * 1000)
                if uses_step_savepoints:
                    driver.release_savepoint(step_savepoint)
                else:
                    driver.commit()
            except BaseException as exc:
                step_error = exc
            if step_error is not None:
                if uses_step_savepoints:
                    self._recover_failed_savepoint(driver, step_savepoint, schema_active=bool(default_schema))
                else:
                    self._recover_failed_migration(driver, in_transaction=True, schema_active=bool(default_schema))
                if isinstance(step_error, Exception):
                    wrapped = self._wrap_reconciler_error(descriptor, step_error)
                    self._finish_migration_span_error(
                        span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, wrapped
                    )
                    raise wrapped
                raise step_error
        else:
            try:
                if default_schema:
                    driver.set_migration_non_transactional_schema(default_schema)
                self._invoke_reconciler(driver, descriptor, direction=direction)
                self._commit_nontransactional_if_needed(driver)
                execution_time = int((time.perf_counter() - start_time) * 1000)
            except BaseException as exc:
                self._recover_failed_migration(driver, in_transaction=False, schema_active=bool(default_schema))
                if isinstance(exc, Exception):
                    wrapped = self._wrap_reconciler_error(descriptor, exc)
                    self._finish_migration_span_error(
                        span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, wrapped
                    )
                    raise wrapped
                raise

        try:
            if default_schema:
                driver.reset_migration_session_schema()
                if not use_transaction:
                    self._commit_nontransactional_if_needed(driver)
        except Exception as exc:
            self._finish_migration_span_error(
                span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, exc
            )
            raise

        self._finish_migration_span_success(
            span, driver, reconcile_meta, "reconcile", "migration.reconcile", execution_time
        )
        return execution_time

    def _execute_migration_step(
        self,
        driver: "SyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        direction: str,
        operation: str,
        event: str,
        use_transaction: "bool | None",
        on_success: "Callable[[int], None] | None",
    ) -> "tuple[str | None, int]":
        """Load one direction of a migration, execute it, and report its span and log events."""
        self.set_driver(driver)
        sql_list = self._migration_sql(migration, direction)
        if sql_list is None:
            self._log_migration_missing(driver, migration, operation, event)
            return None, 0

        use_transaction = self._resolve_use_transaction(migration, use_transaction)
        span = self._begin_migration_span(driver, migration, operation, event, use_transaction)

        start_time = time.perf_counter()
        execution_time = 0

        try:
            execution_time = self._execute_migration_sql(
                driver,
                sql_list,
                migration=migration,
                use_transaction=use_transaction,
                on_success=on_success,
                start_time=start_time,
            )
        except Exception as exc:
            self.clear_caches()
            self._finish_migration_span_error(span, driver, migration, operation, event, start_time, exc)
            raise

        self._finish_migration_span_success(span, driver, migration, operation, event, execution_time)
        return None, execution_time

    def _execute_migration_sql(
        self,
        driver: "SyncDriverAdapterBase",
        sql_list: list[str],
        *,
        migration: "LoadedMigrationMetadata",
        use_transaction: bool,
        on_success: "Callable[[int], None] | None",
        start_time: float,
    ) -> int:
        default_schema = self._resolve_migration_schema(migration)
        directive_schema = migration.get("schema")
        if directive_schema is not None and not driver.has_schema(directive_schema):
            msg = f"Migration schema '{directive_schema}' does not exist"
            raise MigrationError(msg)
        uses_step_savepoints = id(driver) in self._step_savepoint_drivers
        explicit_non_transactional = (
            uses_step_savepoints and not use_transaction and migration.get("transactional") is False
        )
        if explicit_non_transactional:
            return self._execute_non_transactional_under_sqlite_lock(
                driver, sql_list, default_schema=default_schema, on_success=on_success, start_time=start_time
            )
        if use_transaction or uses_step_savepoints:
            step_savepoint = "sqlspec_migration_step"
            if uses_step_savepoints:
                self._clear_step_savepoint_state(driver)
                try:
                    driver.create_savepoint(step_savepoint)
                except BaseException:
                    self._unrecovered_step_drivers.add(id(driver))
                    raise
            else:
                driver.begin()
            schema_reset = False
            execution_time = 0
            step_error: BaseException | None = None
            try:
                if default_schema:
                    if use_transaction:
                        driver.set_migration_session_schema(default_schema)
                    else:
                        driver.set_migration_non_transactional_schema(default_schema)
                for sql_statement in sql_list:
                    if sql_statement.strip():
                        driver.execute_script(sql_statement)
                execution_time = int((time.perf_counter() - start_time) * 1000)
                if on_success:
                    if default_schema:
                        driver.reset_migration_session_schema()
                        schema_reset = True
                    on_success(execution_time)
                if uses_step_savepoints:
                    driver.release_savepoint(step_savepoint)
                else:
                    driver.commit()
            except BaseException as exc:
                step_error = exc
            if step_error is not None:
                if uses_step_savepoints:
                    self._recover_failed_savepoint(
                        driver, step_savepoint, schema_active=bool(default_schema) and not schema_reset
                    )
                else:
                    self._recover_failed_migration(
                        driver, in_transaction=True, schema_active=bool(default_schema) and not schema_reset
                    )
                raise step_error
            if default_schema and not schema_reset:
                driver.reset_migration_session_schema()
            return execution_time

        schema_reset = False
        try:
            if default_schema:
                driver.set_migration_non_transactional_schema(default_schema)
            for sql_statement in sql_list:
                if sql_statement.strip():
                    driver.execute_script(sql_statement)
            execution_time = int((time.perf_counter() - start_time) * 1000)
            if on_success:
                if default_schema:
                    driver.reset_migration_session_schema()
                    schema_reset = True
                on_success(execution_time)
        except BaseException:
            self._recover_failed_migration(
                driver, in_transaction=False, schema_active=bool(default_schema) and not schema_reset
            )
            raise
        if default_schema and not schema_reset:
            driver.reset_migration_session_schema()
        return execution_time

    def _execute_non_transactional_under_sqlite_lock(
        self,
        driver: "SyncDriverAdapterBase",
        sql_list: list[str],
        *,
        default_schema: "str | None",
        on_success: "Callable[[int], None] | None",
        start_time: float,
    ) -> int:
        """Commit and re-acquire SQLite ``BEGIN IMMEDIATE`` around an explicit non-transactional step."""
        self._clear_step_savepoint_state(driver)
        if _driver_in_transaction_sync(driver):
            driver.commit()
        schema_reset = False
        execution_time = 0
        step_error: BaseException | None = None
        try:
            if default_schema:
                driver.set_migration_non_transactional_schema(default_schema)
            for sql_statement in sql_list:
                if sql_statement.strip():
                    driver.execute_script(sql_statement)
            execution_time = int((time.perf_counter() - start_time) * 1000)
            if on_success:
                if default_schema:
                    driver.reset_migration_session_schema()
                    schema_reset = True
                on_success(execution_time)
            if _driver_in_transaction_sync(driver):
                driver.commit()
        except BaseException as exc:
            step_error = exc
        finally:
            if step_error is not None:
                in_tx = False
                in_tx_checked = False
                try:
                    in_tx = _driver_in_transaction_sync(driver)
                    in_tx_checked = True
                except Exception as check_exc:
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "migration.recovery.failed",
                        step="check_transaction",
                        error=str(check_exc),
                    )
                if not in_tx_checked or (in_tx and not self._attempt_recovery(driver.rollback, "rollback")):
                    self._unrecovered_step_drivers.add(id(driver))
                if default_schema and not schema_reset:
                    self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
            elif default_schema and not schema_reset:
                driver.reset_migration_session_schema()
            try:
                if not _driver_in_transaction_sync(driver):
                    driver.execute("BEGIN IMMEDIATE")
            except Exception as reacquire_exc:
                if step_error is None:
                    raise
                logger.warning("Failed to re-acquire SQLite migration lock after error: %s", reacquire_exc)
        if step_error is not None:
            raise step_error
        return execution_time

    def _recover_failed_savepoint(
        self, driver: "SyncDriverAdapterBase", savepoint: str, *, schema_active: bool
    ) -> None:
        """Roll back a failed step savepoint while preserving the outer transaction lock."""
        rolled_back = self._attempt_recovery(lambda: driver.rollback_to_savepoint(savepoint), "rollback_savepoint")
        released = self._attempt_recovery(lambda: driver.release_savepoint(savepoint), "release_savepoint")
        if schema_active:
            self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
        self._record_savepoint_recovery_outcome(driver, rolled_back=rolled_back, released=released)

    def _recover_failed_migration(
        self, driver: "SyncDriverAdapterBase", *, in_transaction: bool, schema_active: bool
    ) -> None:
        """Roll back a failed migration and restore the session schema without raising.

        Args:
            driver: Driver that ran the migration.
            in_transaction: Whether the runner began a transaction for this migration.
            schema_active: Whether a session schema reset is still outstanding.
        """
        in_implicit_tx = False
        if not in_transaction and id(driver) not in self._step_savepoint_drivers:
            with contextlib.suppress(Exception):
                in_implicit_tx = _driver_in_transaction_sync(driver)
        if in_transaction or in_implicit_tx:
            self._attempt_recovery(driver.rollback, "rollback")
        if not schema_active:
            return
        if (
            self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
            or in_transaction
            or in_implicit_tx
        ):
            return
        self._attempt_recovery(driver.rollback, "rollback")
        self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")

    def _attempt_recovery(self, step: "Callable[[], None]", step_name: str) -> bool:
        """Run one recovery step, logging a failure instead of raising.

        Args:
            step: Driver operation to run.
            step_name: Name recorded in the warning.

        Returns:
            True when the step succeeded.
        """
        try:
            step()
        except Exception as exc:
            log_with_context(logger, logging.WARNING, "migration.recovery.failed", step=step_name, error=str(exc))
            return False
        return True

    def _migration_sql(self, migration: "LoadedMigrationMetadata", direction: str) -> "list[str] | None":
        """Get migration SQL for given direction (sync version).

        Args:
            migration: Migration metadata.
            direction: Either 'up' or 'down'.

        Returns:
            SQL statements for the migration.
        """
        if self._check_missing_direction(migration, direction):
            return None

        file_path, loader = migration["file_path"], migration["loader"]

        try:
            sql_statements = _load_migration_sql(loader, file_path, direction)
        except Exception as e:
            self._handle_migration_sql_error(migration, direction, e)
            return None
        else:
            return self._finalize_migration_sql(sql_statements)


class AsyncMigrationRunner(BaseMigrationRunner):
    """Asynchronous migration runner with pure async methods."""

    async def get_migration_files(self) -> "list[tuple[str, Path]]":
        """Get all migration files sorted by version.

        Returns:
            List of (version, path) tuples sorted by version.
        """
        return await async_(self._load_migration_listing)()

    async def load_migration(self, file_path: Path, version: "str | None" = None) -> "LoadedMigrationMetadata":
        """Load a migration file and extract its components.

        Args:
            file_path: Path to the migration file.
            version: Optional pre-extracted version (preserves prefixes like ext_adk_0001).

        Returns:
            Dictionary containing migration metadata and queries.
        """
        metadata, loader = self._prepare_migration_load(file_path, version)

        has_upgrade, has_downgrade = True, False

        if file_path.suffix == ".sql":
            partial = cast("LoadedMigrationMetadata", {"loader": loader, "file_path": file_path})
            has_upgrade = (await self._migration_sql(partial, "up")) is not None
            has_downgrade = (await self._migration_sql(partial, "down")) is not None
        elif isinstance(loader, PythonFileLoader):
            has_downgrade = loader.has_downgrade(file_path)
        else:
            try:
                partial = cast("LoadedMigrationMetadata", {"loader": loader, "file_path": file_path})
                has_downgrade = (await self._migration_sql(partial, "down")) is not None
            except Exception:
                has_downgrade = False

        metadata.update({"has_upgrade": has_upgrade, "has_downgrade": has_downgrade, "loader": loader})
        return metadata

    async def execute_upgrade(
        self,
        driver: "AsyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        *,
        use_transaction: "bool | None" = None,
        on_success: "Callable[[int], Awaitable[None]] | None" = None,
    ) -> "tuple[str | None, int]":
        """Execute an upgrade migration.

        Args:
            driver: The async database driver to use.
            migration: Migration metadata dictionary.
            use_transaction: Override transaction behavior. If None, uses should_use_transaction logic.
            on_success: Async callback invoked with execution_time_ms before commit (for version tracking).

        Returns:
            Tuple of (sql_content, execution_time_ms).
        """
        return await self._execute_migration_step(
            driver, migration, "up", "upgrade", "migration.apply", use_transaction, on_success
        )

    async def execute_downgrade(
        self,
        driver: "AsyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        *,
        use_transaction: "bool | None" = None,
        on_success: "Callable[[int], Awaitable[None]] | None" = None,
    ) -> "tuple[str | None, int]":
        """Execute a downgrade migration.

        Args:
            driver: The async database driver to use.
            migration: Migration metadata dictionary.
            use_transaction: Override transaction behavior. If None, uses should_use_transaction logic.
            on_success: Async callback invoked with execution_time_ms before commit (for version tracking).

        Returns:
            Tuple of (sql_content, execution_time_ms).
        """
        return await self._execute_migration_step(
            driver, migration, "down", "downgrade", "migration.rollback", use_transaction, on_success
        )

    async def execute_reconciliation(
        self, driver: "AsyncDriverAdapterBase", descriptor: "ExtensionReconcilerDescriptor"
    ) -> int:
        """Execute an extension reconcile(context) callback asynchronously.

        Args:
            driver: Active asynchronous database driver.
            descriptor: Extension reconciler descriptor to execute.

        Returns:
            Elapsed execution time in milliseconds.
        """
        return await self._execute_reconciler_step(driver, descriptor, direction="up")

    async def execute_reconciliation_downgrade(
        self, driver: "AsyncDriverAdapterBase", descriptor: "ExtensionReconcilerDescriptor"
    ) -> int:
        """Execute an extension downgrade(context) callback asynchronously.

        Args:
            driver: Active asynchronous database driver.
            descriptor: Extension reconciler descriptor to downgrade.

        Returns:
            Elapsed execution time in milliseconds.
        """
        return await self._execute_reconciler_step(driver, descriptor, direction="down")

    async def load_all_migrations(self) -> "dict[str, SQL]":
        """Load all migrations into a single namespace for bulk operations.

        Returns:
            Dictionary mapping query names to SQL objects.
        """
        all_queries: dict[str, SQL] = {}
        migrations = await self.get_migration_files()
        loaded_core_sql = False

        for version, file_path in migrations:
            if file_path.suffix == ".sql":
                if self._migration_sql_loader(file_path, version) is not self.loader:
                    migration = await self.load_migration(file_path, version)
                    self._record_bulk_migration_queries(
                        all_queries,
                        version,
                        await self._migration_sql(migration, "up"),
                        await self._migration_sql(migration, "down"),
                    )
                    continue
                if not self.loader.has_query(f"migrate-{version}-up"):
                    await async_(self.loader.load_sql)(file_path)
                loaded_core_sql = True
            else:
                context_to_use = self._migration_context(file_path)
                loader = get_migration_loader(
                    file_path, self.migrations_path, self.project_root, context_to_use, self.loader
                )

                try:
                    self._record_bulk_migration_queries(
                        all_queries, version, await loader.get_up_sql(file_path), await loader.get_down_sql(file_path)
                    )
                except Exception as e:
                    self._log_migration_event(
                        logging.DEBUG, "migration.python.load_failed", file_path=str(file_path), error=str(e)
                    )

        if loaded_core_sql:
            for query_name in self.loader.list_queries():
                all_queries[query_name] = self.loader.get_sql(query_name)

        return all_queries

    async def _commit_nontransactional_if_needed(self, driver: "AsyncDriverAdapterBase") -> None:
        """Commit an open implicit DBAPI transaction when running outside explicit transaction mode."""
        if id(driver) in self._step_savepoint_drivers:
            return
        if await _driver_in_transaction_async(driver):
            await driver.commit()

    async def _invoke_reconciler(
        self,
        driver: "AsyncDriverAdapterBase",
        descriptor: "ExtensionReconcilerDescriptor",
        *,
        direction: Literal["up", "down"] = "up",
    ) -> None:
        """Load and execute a sync or async reconcile(context) or downgrade(context) callback."""
        context = self._build_reconciler_context(driver, descriptor)
        reconcile_fn = self._load_reconciler_callable(descriptor, direction=direction)
        if reconcile_fn is None:
            return
        result: Any = reconcile_fn(context)
        if inspect.isawaitable(result):
            result = await result
        self._validate_reconciler_return_value(descriptor, result)

    async def _execute_reconciler_step(
        self,
        driver: "AsyncDriverAdapterBase",
        descriptor: "ExtensionReconcilerDescriptor",
        *,
        direction: Literal["up", "down"],
    ) -> int:
        """Execute an extension reconcile or downgrade callback asynchronously."""
        self.set_driver(driver)
        reconcile_meta = self._reconcile_step_metadata(descriptor, direction)
        default_schema = self._resolve_migration_schema(reconcile_meta)
        use_transaction = self._resolve_use_transaction(reconcile_meta, None)
        span = self._begin_migration_span(driver, reconcile_meta, "reconcile", "migration.reconcile", use_transaction)
        start_time = time.perf_counter()
        execution_time = 0

        uses_step_savepoints = id(driver) in self._step_savepoint_drivers
        if use_transaction or uses_step_savepoints:
            step_savepoint = "sqlspec_reconcile_step"
            try:
                if uses_step_savepoints:
                    self._clear_step_savepoint_state(driver)
                    await driver.create_savepoint(step_savepoint)
                else:
                    await driver.begin()
            except Exception as exc:
                if uses_step_savepoints:
                    self._unrecovered_step_drivers.add(id(driver))
                self._finish_migration_span_error(
                    span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, exc
                )
                raise
            step_error: BaseException | None = None
            try:
                if default_schema:
                    if use_transaction:
                        await driver.set_migration_session_schema(default_schema)
                    else:
                        await driver.set_migration_non_transactional_schema(default_schema)
                await self._invoke_reconciler(driver, descriptor, direction=direction)
                execution_time = int((time.perf_counter() - start_time) * 1000)
                if uses_step_savepoints:
                    await driver.release_savepoint(step_savepoint)
                else:
                    await driver.commit()
            except BaseException as exc:
                step_error = exc
            if step_error is not None:
                if uses_step_savepoints:
                    await self._recover_failed_savepoint(driver, step_savepoint, schema_active=bool(default_schema))
                else:
                    await self._recover_failed_migration(
                        driver, in_transaction=True, schema_active=bool(default_schema)
                    )
                if isinstance(step_error, Exception):
                    wrapped = self._wrap_reconciler_error(descriptor, step_error)
                    self._finish_migration_span_error(
                        span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, wrapped
                    )
                    raise wrapped
                raise step_error
        else:
            reconcile_error: BaseException | None = None
            try:
                if default_schema:
                    await driver.set_migration_non_transactional_schema(default_schema)
                await self._invoke_reconciler(driver, descriptor, direction=direction)
                await self._commit_nontransactional_if_needed(driver)
                execution_time = int((time.perf_counter() - start_time) * 1000)
            except BaseException as exc:
                reconcile_error = exc
            if reconcile_error is not None:
                await self._recover_failed_migration(driver, in_transaction=False, schema_active=bool(default_schema))
                if isinstance(reconcile_error, Exception):
                    wrapped = self._wrap_reconciler_error(descriptor, reconcile_error)
                    self._finish_migration_span_error(
                        span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, wrapped
                    )
                    raise wrapped
                raise reconcile_error

        try:
            if default_schema:
                await driver.reset_migration_session_schema()
                if not use_transaction:
                    await self._commit_nontransactional_if_needed(driver)
        except Exception as exc:
            self._finish_migration_span_error(
                span, driver, reconcile_meta, "reconcile", "migration.reconcile", start_time, exc
            )
            raise

        self._finish_migration_span_success(
            span, driver, reconcile_meta, "reconcile", "migration.reconcile", execution_time
        )
        return execution_time

    async def _execute_migration_step(
        self,
        driver: "AsyncDriverAdapterBase",
        migration: "LoadedMigrationMetadata",
        direction: str,
        operation: str,
        event: str,
        use_transaction: "bool | None",
        on_success: "Callable[[int], Awaitable[None]] | None",
    ) -> "tuple[str | None, int]":
        """Load one direction of a migration, execute it, and report its span and log events."""
        self.set_driver(driver)
        sql_list = await self._migration_sql(migration, direction)
        if sql_list is None:
            self._log_migration_missing(driver, migration, operation, event)
            return None, 0

        use_transaction = self._resolve_use_transaction(migration, use_transaction)
        span = self._begin_migration_span(driver, migration, operation, event, use_transaction)

        start_time = time.perf_counter()
        execution_time = 0

        try:
            execution_time = await self._execute_migration_sql(
                driver,
                sql_list,
                migration=migration,
                use_transaction=use_transaction,
                on_success=on_success,
                start_time=start_time,
            )
        except Exception as exc:
            self.clear_caches()
            self._finish_migration_span_error(span, driver, migration, operation, event, start_time, exc)
            raise

        self._finish_migration_span_success(span, driver, migration, operation, event, execution_time)
        return None, execution_time

    async def _execute_migration_sql(
        self,
        driver: "AsyncDriverAdapterBase",
        sql_list: list[str],
        *,
        migration: "LoadedMigrationMetadata",
        use_transaction: bool,
        on_success: "Callable[[int], Awaitable[None]] | None",
        start_time: float,
    ) -> int:
        default_schema = self._resolve_migration_schema(migration)
        directive_schema = migration.get("schema")
        if directive_schema is not None and not await driver.has_schema(directive_schema):
            msg = f"Migration schema '{directive_schema}' does not exist"
            raise MigrationError(msg)
        uses_step_savepoints = id(driver) in self._step_savepoint_drivers
        explicit_non_transactional = (
            uses_step_savepoints and not use_transaction and migration.get("transactional") is False
        )
        if explicit_non_transactional:
            return await self._execute_non_transactional_under_sqlite_lock(
                driver, sql_list, default_schema=default_schema, on_success=on_success, start_time=start_time
            )
        if use_transaction or uses_step_savepoints:
            step_savepoint = "sqlspec_migration_step"
            if uses_step_savepoints:
                self._clear_step_savepoint_state(driver)
                try:
                    await driver.create_savepoint(step_savepoint)
                except BaseException:
                    self._unrecovered_step_drivers.add(id(driver))
                    raise
            else:
                await driver.begin()
            schema_reset = False
            execution_time = 0
            step_error: BaseException | None = None
            try:
                if default_schema:
                    if use_transaction:
                        await driver.set_migration_session_schema(default_schema)
                    else:
                        await driver.set_migration_non_transactional_schema(default_schema)
                for sql_statement in sql_list:
                    if sql_statement.strip():
                        await driver.execute_script(sql_statement)
                execution_time = int((time.perf_counter() - start_time) * 1000)
                if on_success:
                    if default_schema:
                        await driver.reset_migration_session_schema()
                        schema_reset = True
                    await on_success(execution_time)
                if uses_step_savepoints:
                    await driver.release_savepoint(step_savepoint)
                else:
                    await driver.commit()
            except BaseException as exc:
                step_error = exc
            if step_error is not None:
                if uses_step_savepoints:
                    await self._recover_failed_savepoint(
                        driver, step_savepoint, schema_active=bool(default_schema) and not schema_reset
                    )
                else:
                    await self._recover_failed_migration(
                        driver, in_transaction=True, schema_active=bool(default_schema) and not schema_reset
                    )
                raise step_error
            if default_schema and not schema_reset:
                await driver.reset_migration_session_schema()
            return execution_time

        schema_reset = False
        execution_time = 0
        script_error: BaseException | None = None
        try:
            if default_schema:
                await driver.set_migration_non_transactional_schema(default_schema)
            for sql_statement in sql_list:
                if sql_statement.strip():
                    await driver.execute_script(sql_statement)
            execution_time = int((time.perf_counter() - start_time) * 1000)
            if on_success:
                if default_schema:
                    await driver.reset_migration_session_schema()
                    schema_reset = True
                await on_success(execution_time)
        except BaseException as exc:
            script_error = exc
        if script_error is not None:
            await self._recover_failed_migration(
                driver, in_transaction=False, schema_active=bool(default_schema) and not schema_reset
            )
            raise script_error
        if default_schema and not schema_reset:
            await driver.reset_migration_session_schema()
        return execution_time

    async def _execute_non_transactional_under_sqlite_lock(
        self,
        driver: "AsyncDriverAdapterBase",
        sql_list: list[str],
        *,
        default_schema: "str | None",
        on_success: "Callable[[int], Awaitable[None]] | None",
        start_time: float,
    ) -> int:
        """Commit and re-acquire SQLite ``BEGIN IMMEDIATE`` around an explicit non-transactional step."""
        self._clear_step_savepoint_state(driver)
        if await _driver_in_transaction_async(driver):
            await driver.commit()
        schema_reset = False
        execution_time = 0
        step_error: BaseException | None = None
        try:
            if default_schema:
                await driver.set_migration_non_transactional_schema(default_schema)
            for sql_statement in sql_list:
                if sql_statement.strip():
                    await driver.execute_script(sql_statement)
            execution_time = int((time.perf_counter() - start_time) * 1000)
            if on_success:
                if default_schema:
                    await driver.reset_migration_session_schema()
                    schema_reset = True
                await on_success(execution_time)
            if await _driver_in_transaction_async(driver):
                await driver.commit()
        except BaseException as exc:
            step_error = exc
        finally:
            if step_error is not None:
                in_tx = False
                in_tx_checked = False
                try:
                    in_tx = await _driver_in_transaction_async(driver)
                    in_tx_checked = True
                except Exception as check_exc:
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "migration.recovery.failed",
                        step="check_transaction",
                        error=str(check_exc),
                    )
                if not in_tx_checked or (in_tx and not await self._attempt_recovery(driver.rollback, "rollback")):
                    self._unrecovered_step_drivers.add(id(driver))
                if default_schema and not schema_reset:
                    await self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
            elif default_schema and not schema_reset:
                await driver.reset_migration_session_schema()
            try:
                if not await _driver_in_transaction_async(driver):
                    await driver.execute("BEGIN IMMEDIATE")
            except Exception as reacquire_exc:
                if step_error is None:
                    raise
                logger.warning("Failed to re-acquire SQLite migration lock after error: %s", reacquire_exc)
        if step_error is not None:
            raise step_error
        return execution_time

    async def _recover_failed_savepoint(
        self, driver: "AsyncDriverAdapterBase", savepoint: str, *, schema_active: bool
    ) -> None:
        """Roll back a failed async step savepoint while preserving the outer transaction lock."""
        rolled_back = await self._attempt_recovery(
            lambda: driver.rollback_to_savepoint(savepoint), "rollback_savepoint"
        )
        released = await self._attempt_recovery(lambda: driver.release_savepoint(savepoint), "release_savepoint")
        if schema_active:
            await self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
        self._record_savepoint_recovery_outcome(driver, rolled_back=rolled_back, released=released)

    async def _recover_failed_migration(
        self, driver: "AsyncDriverAdapterBase", *, in_transaction: bool, schema_active: bool
    ) -> None:
        """Roll back a failed migration and restore the session schema without raising.

        Args:
            driver: Driver that ran the migration.
            in_transaction: Whether the runner began a transaction for this migration.
            schema_active: Whether a session schema reset is still outstanding.
        """
        in_implicit_tx = False
        if not in_transaction and id(driver) not in self._step_savepoint_drivers:
            with contextlib.suppress(Exception):
                in_implicit_tx = await _driver_in_transaction_async(driver)
        if in_transaction or in_implicit_tx:
            await self._attempt_recovery(driver.rollback, "rollback")
        if not schema_active:
            return
        if (
            await self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")
            or in_transaction
            or in_implicit_tx
        ):
            return
        await self._attempt_recovery(driver.rollback, "rollback")
        await self._attempt_recovery(driver.reset_migration_session_schema, "reset_schema")

    async def _attempt_recovery(self, step: "Callable[[], Awaitable[None]]", step_name: str) -> bool:
        """Run one recovery step, logging a failure instead of raising.

        Args:
            step: Driver operation to run.
            step_name: Name recorded in the warning.

        Returns:
            True when the step succeeded.
        """
        try:
            await step()
        except Exception as exc:
            log_with_context(logger, logging.WARNING, "migration.recovery.failed", step=step_name, error=str(exc))
            return False
        return True

    async def _migration_sql(self, migration: "LoadedMigrationMetadata", direction: str) -> "list[str] | None":
        """Get migration SQL for given direction (async version).

        Args:
            migration: Migration metadata.
            direction: Either 'up' or 'down'.

        Returns:
            SQL statements for the migration.
        """
        if self._check_missing_direction(migration, direction):
            return None

        file_path, loader = migration["file_path"], migration["loader"]

        try:
            method = loader.get_up_sql if direction == "up" else loader.get_down_sql
            sql_statements = await method(file_path)
        except Exception as e:
            self._handle_migration_sql_error(migration, direction, e)
            return None
        else:
            return self._finalize_migration_sql(sql_statements)


@overload
def create_migration_runner(
    migrations_path: Path,
    extension_migrations: "dict[str, Path]",
    context: "MigrationContext | None",
    extension_configs: "dict[str, Any]",
    is_async: "Literal[False]" = False,
    runtime: "ObservabilityRuntime | None" = None,
    description_hints: "TemplateDescriptionHints | None" = None,
) -> SyncMigrationRunner: ...


@overload
def create_migration_runner(
    migrations_path: Path,
    extension_migrations: "dict[str, Path]",
    context: "MigrationContext | None",
    extension_configs: "dict[str, Any]",
    is_async: "Literal[True]",
    runtime: "ObservabilityRuntime | None" = None,
    description_hints: "TemplateDescriptionHints | None" = None,
) -> AsyncMigrationRunner: ...


def create_migration_runner(
    migrations_path: Path,
    extension_migrations: "dict[str, Path]",
    context: "MigrationContext | None",
    extension_configs: "dict[str, Any]",
    is_async: bool = False,
    runtime: "ObservabilityRuntime | None" = None,
    description_hints: "TemplateDescriptionHints | None" = None,
) -> "SyncMigrationRunner | AsyncMigrationRunner":
    """Factory function to create the appropriate migration runner.

    Args:
        migrations_path: Path to migrations directory.
        extension_migrations: Extension migration paths.
        context: Migration context.
        extension_configs: Extension configurations.
        is_async: Whether to create async or sync runner.
        runtime: Observability runtime shared with loaders and execution steps.
        description_hints: Optional description extraction hints from template profiles.

    Returns:
        Appropriate migration runner instance.
    """
    if is_async:
        return AsyncMigrationRunner(
            migrations_path,
            extension_migrations,
            context,
            extension_configs,
            runtime=runtime,
            description_hints=description_hints,
        )
    return SyncMigrationRunner(
        migrations_path,
        extension_migrations,
        context,
        extension_configs,
        runtime=runtime,
        description_hints=description_hints,
    )


def extract_replaces_versions(content: str, suffix: str) -> list[str]:
    """Extract the versions a squashed migration replaces.

    Only the migration header is consulted, so comments in the migration body never change
    tracking state. For ``.sql`` files the header is the leading contiguous block of ``--``
    comment lines (blank lines allowed) that ends at the first statement or ``-- name:`` query
    marker. For ``.py`` files a module-level ``__replaces__`` assignment takes precedence over a
    ``Squashed from:`` line in the module docstring. Only the markers the squasher generates
    (``Squashed from:`` and ``__replaces__``) are honored, so prose comments such as
    ``-- Replaces: the legacy audit table`` are inert.

    Args:
        content: Raw migration file text.
        suffix: Migration file suffix (``.sql`` or ``.py``).

    Returns:
        Ordered list of replaced version strings, or an empty list when absent.

    Raises:
        MigrationError: If a listed version is not a valid migration version.
    """
    if suffix == ".py":
        return _python_replaces_versions(content)
    return _header_replaces_versions(_sql_header_lines(content))


def _driver_in_transaction_sync(driver: Any) -> bool:
    """Return whether a synchronous driver holds an explicit or implicit open transaction.

    Args:
        driver: Synchronous driver adapter.

    Returns:
        True when the driver reports an open transaction.
    """
    try:
        if driver._connection_in_transaction():
            return True
    except NotImplementedError:
        pass
    return bool(driver._has_implicit_transaction())


async def _driver_in_transaction_async(driver: Any) -> bool:
    """Return whether an asynchronous driver holds an open transaction.

    Args:
        driver: Asynchronous driver adapter.

    Returns:
        True when the awaited probe or the synchronous state reports an open transaction.
    """
    if await driver._connection_in_transaction_async():
        return True
    async_driver_mod = sys.modules.get("sqlspec.driver._async")
    base_cls = getattr(async_driver_mod, "AsyncDriverAdapterBase", None) if async_driver_mod is not None else None
    if (
        base_cls is not None
        and issubclass(type(driver), base_cls)
        and type(driver)._connection_in_transaction_async is not base_cls._connection_in_transaction_async
    ):
        return False
    try:
        return bool(driver._connection_in_transaction())
    except NotImplementedError:
        return False


def _extract_sql_header_directives(content: str) -> "tuple[bool | None, str | None]":
    """Extract ``-- transactional:`` and ``-- schema:`` directives from leading SQL header comments."""
    transactional: bool | None = None
    schema: str | None = None
    for comment in _sql_header_lines(content):
        if transactional is None:
            tx_match = _TRANSACTIONAL_HEADER_PATTERN.match(comment)
            if tx_match is not None:
                transactional = tx_match.group(1).lower() == "true"
        if schema is None:
            schema_match = _SCHEMA_HEADER_PATTERN.match(comment)
            if schema_match is not None:
                schema = schema_match.group(1)
        if transactional is not None and schema is not None:
            break
    return transactional, schema


def _split_header_lines(text: str) -> list[str]:
    """Split text on newline only, normalizing CRLF and lone CR line endings first."""
    return text.replace("\r\n", "\n").replace("\r", "\n").split("\n")


def _sql_header_lines(content: str) -> list[str]:
    """Return the comment text of the leading SQL comment header."""
    header: list[str] = []
    for line in _split_header_lines(content):
        stripped = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("--"):
            break
        comment = stripped[2:].strip()
        if comment.lower().startswith("name:"):
            break
        header.append(comment)
    return header


def _python_replaces_versions(content: str) -> list[str]:
    """Return replaced versions from a module-level ``__replaces__`` or the module docstring."""
    try:
        module = ast.parse(content)
    except SyntaxError:
        return []
    for node in module.body:
        if isinstance(node, ast.Assign):
            targets: list[ast.expr] = list(node.targets)
            value: ast.expr | None = node.value
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
            value = node.value
        else:
            continue
        if value is None or not any(isinstance(t, ast.Name) and t.id == "__replaces__" for t in targets):
            continue
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            return _parse_replaces_tokens(value.value)
        if isinstance(value, (ast.List, ast.Tuple)) and all(
            isinstance(elt, ast.Constant) and isinstance(elt.value, str) for elt in value.elts
        ):
            return _parse_replaces_tokens(",".join(str(cast("ast.Constant", elt).value) for elt in value.elts))
        msg = "__replaces__ must be a string or a list/tuple of version strings"
        raise MigrationError(msg)
    docstring = ast.get_docstring(module)
    if docstring is None:
        return []
    return _header_replaces_versions([line.strip() for line in _split_header_lines(docstring)])


def _header_replaces_versions(header_lines: list[str]) -> list[str]:
    """Return versions from the first ``Squashed from:`` header line."""
    prefix = "squashed from:"
    for line in header_lines:
        if line.lower().startswith(prefix):
            return _parse_replaces_tokens(line[len(prefix) :])
    return []


def _parse_replaces_tokens(raw_versions: str) -> list[str]:
    """Split a comma-separated version list, strip trailing punctuation, and validate each version."""
    versions: list[str] = []
    for token in raw_versions.split(","):
        version = token.strip().rstrip(";,").strip()
        if not version:
            continue
        try:
            parse_version(version)
        except ValueError as error:
            msg = f"Invalid version {version!r} in migration replaces header"
            raise with_cause(MigrationError(msg), error) from error
        versions.append(version)
    return versions


class _CachedMigrationMetadata:
    """Cached migration metadata keyed by file path."""

    __slots__ = ("metadata", "mtime_ns", "size")

    def __init__(self, metadata: "dict[str, Any]", mtime_ns: int, size: int) -> None:
        self.metadata = metadata
        self.mtime_ns = mtime_ns
        self.size = size

    def clone(self) -> "dict[str, Any]":
        cloned = dict(self.metadata)
        if "replaces" in cloned and isinstance(cloned["replaces"], list):
            cloned["replaces"] = list(cloned["replaces"])
        return cloned


class _MigrationFileEntry:
    """Represents a migration file discovered during directory scanning."""

    __slots__ = ("extension_name", "path")

    def __init__(self, path: Path, extension_name: "str | None") -> None:
        self.path = path
        self.extension_name = extension_name
