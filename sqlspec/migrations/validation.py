"""Migration validation and out-of-order detection for SQLSpec.

This module provides functionality to detect and handle out-of-order migrations,
which can occur when branches with migrations merge in different orders across
staging and production environments.
"""

import importlib
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from sqlspec.exceptions import OutOfOrderMigrationError, SquashValidationError, with_cause
from sqlspec.migrations.version import VersionType, parse_version
from sqlspec.utils.logging import get_logger, log_with_context

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from sqlspec.migrations.version import MigrationVersion

__all__ = (
    "MigrationGap",
    "detect_out_of_order_migrations",
    "format_out_of_order_warning",
    "validate_extension_consistency",
    "validate_squash_idempotency",
    "validate_squash_range",
)

logger: Final = get_logger("sqlspec.migrations.validation")


@dataclass(frozen=True, slots=True)
class MigrationGap:
    """Represents a migration that is out of order.

    An out-of-order migration occurs when a pending migration has a timestamp
    earlier than already-applied migrations, indicating it was created in a branch
    that merged after other migrations were already applied.

    Attributes:
        missing_version: The out-of-order migration version.
        applied_after: List of already-applied migrations with later timestamps.
    """

    missing_version: "MigrationVersion"
    applied_after: "list[MigrationVersion]"

    def __post_init__(self) -> None:
        object.__setattr__(self, "applied_after", list(self.applied_after))

    def __hash__(self) -> int:
        return hash((self.missing_version, tuple(self.applied_after)))


def detect_out_of_order_migrations(
    pending_versions: "Sequence[str | None]", applied_versions: "Sequence[str | None]"
) -> "list[MigrationGap]":
    """Detect migrations created before already-applied migrations.

    Identifies pending migrations with timestamps earlier than the latest applied
    migration, which indicates they were created in branches that merged late or
    were cherry-picked across environments.

    Extension migrations are excluded from out-of-order detection as they maintain
    independent sequences within their own namespaces.

    Args:
        pending_versions: List of migration versions not yet applied (may contain None).
        applied_versions: List of migration versions already applied (may contain None).

    Returns:
        List of migration gaps where pending versions are older than applied.
    """
    if not applied_versions or not pending_versions:
        return []

    gaps: list[MigrationGap] = []

    valid_applied = [v for v in applied_versions if v is not None and v.strip() and not v.strip().startswith("ext_")]
    valid_pending = [v for v in pending_versions if v is not None and v.strip() and not v.strip().startswith("ext_")]

    if not valid_applied or not valid_pending:
        return []

    parsed_applied = [parse_version(v) for v in valid_applied]
    parsed_pending = [parse_version(v) for v in valid_pending]

    core_applied = [v for v in parsed_applied if v.extension is None]
    core_pending = [v for v in parsed_pending if v.extension is None]

    if not core_applied or not core_pending:
        return []

    latest_applied = max(core_applied)

    for pending in core_pending:
        if pending < latest_applied:
            applied_after = [a for a in core_applied if a > pending]
            if applied_after:
                gaps.append(MigrationGap(missing_version=pending, applied_after=applied_after))

    return gaps


def format_out_of_order_warning(gaps: "list[MigrationGap]") -> str:
    """Create user-friendly warning message for out-of-order migrations.

    Formats migration gaps into a clear warning message explaining which migrations
    are out of order and what migrations were already applied after them.

    Args:
        gaps: List of migration gaps to format.

    Returns:
        Formatted warning message string.
    """
    if not gaps:
        return ""

    lines = ["Out-of-order migrations detected:", ""]

    for gap in gaps:
        lines.append(f"- {gap.missing_version.raw} created before:")
        lines.extend(f"  - {applied.raw}" for applied in gap.applied_after)
        lines.append("")

    lines.extend((
        "These migrations will be applied but may cause issues if they",
        "depend on schema changes from later migrations.",
        "",
        "To prevent this in the future, ensure migrations are merged in",
        "chronological order or use strict_ordering mode in migration_config.",
    ))

    return "\n".join(lines)


def validate_migration_order(
    pending_versions: "list[str]",
    applied_versions: "list[str]",
    strict_ordering: bool = False,
    *,
    use_logger: bool = False,
    echo: bool = True,
    summary_only: bool = False,
) -> None:
    """Validate migration order and raise error if out-of-order in strict mode.

    Checks for out-of-order migrations and either warns or raises an error
    depending on the strict_ordering configuration.

    Args:
        pending_versions: List of migration versions not yet applied.
        applied_versions: List of migration versions already applied.
        strict_ordering: If True, raise error for out-of-order migrations.
            If False (default), log warning but allow.
        use_logger: If True, emit warning via logger instead of console.
        echo: Whether to echo output to the console.
        summary_only: Whether summary-only logging is enabled.

    Raises:
        OutOfOrderMigrationError: If out-of-order migrations detected and
            strict_ordering is True.
    """
    gaps = detect_out_of_order_migrations(pending_versions, applied_versions)

    if not gaps:
        return

    warning_message = format_out_of_order_warning(gaps)

    if strict_ordering:
        msg = f"{warning_message}\n\nStrict ordering is enabled. Use --allow-missing to override."
        raise OutOfOrderMigrationError(msg)

    if use_logger:
        if not summary_only:
            log_with_context(logger, logging.WARNING, "migration.order.warning", warning_message=warning_message)
        return
    if not echo:
        return
    console = importlib.import_module("rich.console").Console()
    console.print("[yellow]Out-of-order migrations detected[/]")
    console.print(f"[yellow]{warning_message}[/]")


def validate_squash_range(
    migrations: "list[tuple[str, Path]]", start_version: str, end_version: str, *, allow_gaps: bool = False
) -> "list[tuple[str, Path]]":
    """Validate and filter migrations within a squash range.

    Filters migrations to those within [start, end] range (inclusive),
    validates the range exists, and optionally checks for gaps.

    Args:
        migrations: List of (version, path) tuples for all available migrations.
        start_version: First version in the range to squash (inclusive).
        end_version: Last version in the range to squash (inclusive).
        allow_gaps: If True, skip gap detection. If False (default), raise error on gaps.

    Returns:
        Sorted list of (version, path) tuples within the range.

    Raises:
        SquashValidationError: If validation fails (invalid range, missing versions, gaps).
    """
    try:
        parsed_start = parse_version(start_version)
        parsed_end = parse_version(end_version)
    except ValueError as exc:
        msg = f"Squash range versions must be numeric: {start_version} to {end_version}"
        raise with_cause(SquashValidationError(msg), exc) from exc

    if parsed_start.extension != parsed_end.extension:
        msg = f"Cannot squash migrations from different extensions: {start_version} to {end_version}"
        raise SquashValidationError(msg)

    if parsed_start > parsed_end:
        msg = f"Invalid range: start version {start_version} is greater than end version {end_version}"
        raise SquashValidationError(msg)

    parsed_map: dict[MigrationVersion, str] = {}
    for version, _ in migrations:
        try:
            parsed_map[parse_version(version)] = version
        except ValueError:
            continue

    if parsed_start not in parsed_map:
        msg = f"Start version {start_version} not found in migrations"
        raise SquashValidationError(msg)
    if parsed_end not in parsed_map:
        msg = f"End version {end_version} not found in migrations"
        raise SquashValidationError(msg)

    result: list[tuple[str, Path]] = []

    for version, path in migrations:
        try:
            parsed = parse_version(version)
        except ValueError:
            continue
        if parsed.extension == parsed_start.extension and parsed_start <= parsed <= parsed_end:
            result.append((version, path))

    result.sort(key=lambda x: parse_version(x[0]))

    if not result:
        msg = f"No migrations found in range {start_version} to {end_version}"
        raise SquashValidationError(msg)

    if not allow_gaps and len(result) > 1:
        parsed_versions = [parse_version(v) for v, _ in result]
        for i in range(1, len(parsed_versions)):
            prev_ver = parsed_versions[i - 1]
            curr_ver = parsed_versions[i]
            if (
                prev_ver.type == VersionType.SEQUENTIAL
                and curr_ver.type == VersionType.SEQUENTIAL
                and prev_ver.sequence is not None
                and curr_ver.sequence is not None
                and curr_ver.sequence - prev_ver.sequence != 1
            ):
                msg = f"Gap detected in version sequence between {prev_ver.sequence:04d} and {curr_ver.sequence:04d}"
                raise SquashValidationError(msg)

    return result


def validate_extension_consistency(migrations: "list[tuple[str, Path]]") -> None:
    """Validate all migrations belong to same namespace (core or single extension).

    Ensures migrations can be safely squashed together by verifying they all
    belong to either core migrations or the same extension namespace.

    Args:
        migrations: List of (version, path) tuples to validate.

    Raises:
        SquashValidationError: If migrations mix core and extension, or different extensions.
    """
    if not migrations:
        return

    extensions: set[str | None] = set()

    for version, _ in migrations:
        parsed = parse_version(version)
        extensions.add(parsed.extension)

    if len(extensions) > 1:
        has_core = None in extensions
        ext_names = [e for e in extensions if e is not None]

        if has_core:
            msg = f"Cannot squash migrations mixing core and extension ({', '.join(ext_names)})"
            raise SquashValidationError(msg)

        msg = f"Cannot squash migrations from different extensions: {', '.join(sorted(ext_names))}"
        raise SquashValidationError(msg)


def validate_squash_idempotency(
    source_files: "list[Path]",
    target_file: "Path",
    *,
    all_source_files: "set[Path] | None" = None,
    all_target_files: "set[Path] | None" = None,
) -> str:
    """Check if a squash operation has already been performed.

    Determines the current state of a squash operation based on file existence.

    Args:
        source_files: List of original migration file paths that would be squashed.
        target_file: Path where the squashed migration would be written.
        all_source_files: Optional full set of source files across a multi-plan squash batch.
        all_target_files: Optional full set of target files across a multi-plan squash batch.

    Returns:
        Status string: "ready" (can squash), "already_squashed" (already done),
            or "partial" (inconsistent state - target exists but some sources remain).
    """
    source_set = all_source_files if all_source_files is not None else set(source_files)
    target_set = all_target_files if all_target_files is not None else {target_file}
    target_exists = target_file.exists()
    remaining_sources = [f for f in source_files if f not in target_set]
    sources_exist = [f.exists() for f in remaining_sources]
    any_source_exists = any(sources_exist)

    if not target_exists and any(f.exists() for f in source_files):
        return "ready"

    if target_file in source_set:
        if not remaining_sources:
            if target_exists and "Squashed from:" in target_file.read_text(encoding="utf-8"):
                return "already_squashed"
            return "ready"
        if target_exists and all(sources_exist):
            return "ready"
        if target_exists and not any_source_exists:
            return "already_squashed"
        if target_exists and any_source_exists:
            return "partial"

    if target_exists and not any_source_exists:
        return "already_squashed"

    if target_exists and any_source_exists:
        return "partial"

    return "ready"
