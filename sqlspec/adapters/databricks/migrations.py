"""Databricks Delta Lake migration tracking with Unity Catalog qualification."""

import datetime as dt
from collections.abc import Sequence
from typing import ClassVar, Final

from mypy_extensions import mypyc_attr

from sqlspec.builder._ddl import CreateTable
from sqlspec.builder._insert import Insert
from sqlspec.builder._select import Select
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.migrations.tracker import SyncMigrationTracker
from sqlspec.utils.text import quote_backtick_identifier, quote_identifier, split_qualified_identifier

__all__ = ("DatabricksSyncMigrationTracker",)

_SINGLE_PART: Final[int] = 1
_MAX_SCHEMA_PARTS: Final[int] = 2
_MAX_TABLE_PARTS: Final[int] = 3
_LEDGER_COLUMNS: Final[tuple[str, ...]] = (
    "version_num",
    "version_type",
    "execution_sequence",
    "description",
    "applied_at",
    "execution_time_ms",
    "checksum",
    "down_checksum",
    "applied_by",
    "replaces",
)
_LEGACY_LEDGER_COLUMNS: Final[tuple[str, ...]] = tuple(c for c in _LEDGER_COLUMNS if c != "down_checksum")


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksSyncMigrationTracker(SyncMigrationTracker):
    """Track migrations with Delta Lake column types, backtick qualification, and UTC timestamps."""

    uses_explicit_applied_columns: ClassVar[bool] = True
    _version_table_catalog: str | None

    def __init__(
        self,
        version_table_name: str = "ddl_migrations",
        version_table_schema: str | None = None,
        lock_lease_seconds: int = 900,
    ) -> None:
        """Initialize the Databricks migration tracker.

        Args:
            version_table_name: 1-, 2-, or 3-part tracking table name (``table``, ``schema.table``,
                or ``catalog.schema.table``).
            version_table_schema: Optional 1-part (``schema``) or 2-part (``catalog.schema``) qualifier.
            lock_lease_seconds: Lease duration passed to the base tracker.

        Raises:
            MigrationError: If qualification depth is exceeded, any identifier segment is blank or
                contains NUL bytes, or embedded and explicit qualifiers conflict.
        """
        catalog_name, schema_name, table_name = _resolve_databricks_table_parts(
            version_table_name, version_table_schema
        )
        self._version_table_catalog = catalog_name
        super().__init__(
            quote_identifier(table_name),
            quote_identifier(schema_name) if schema_name is not None else None,
            lock_lease_seconds=lock_lease_seconds,
        )
        qualified_table = _format_backtick_table(catalog_name, schema_name, table_name)
        self.version_table = qualified_table
        self._configured_version_table = qualified_table

    def catalog_schema_name(self) -> str | None:
        """Return the backtick-quoted catalog and schema qualifier for metadata lookups.

        Returns:
            Backtick-quoted ``catalog.schema`` or ``schema``, or ``None`` when unqualified.
        """
        if self._version_table_catalog is not None and self.version_table_schema is not None:
            return (
                f"{quote_backtick_identifier(self._version_table_catalog)}."
                f"{quote_backtick_identifier(self.version_table_schema)}"
            )
        if self.version_table_schema is not None:
            return quote_backtick_identifier(self.version_table_schema)
        return None

    def _qualify_version_table(self, version_table_name: str, version_table_schema: str | None) -> str:
        table_parts = split_qualified_identifier(version_table_name, quote_chars='`"', allow_bracket_quotes=False)
        table_name = table_parts[-1] if table_parts else version_table_name
        schema_name: str | None = None
        if version_table_schema:
            schema_parts = split_qualified_identifier(
                version_table_schema, quote_chars='`"', allow_bracket_quotes=False
            )
            schema_name = schema_parts[-1] if schema_parts else version_table_schema
        return _format_backtick_table(self._version_table_catalog, schema_name, table_name)

    def _tracking_table_builder(self) -> CreateTable:
        return CreateTable(self.version_table, dialect="databricks")

    def _tracking_schema_target(self) -> SchemaTarget:
        target = SchemaTarget(self.version_table, self._tracking_table_ddl())
        target.table_name = self.version_table_name
        target.schema = self.catalog_schema_name()
        return target

    def _tracking_table_ddl(self) -> CreateTable:
        return (
            self
            ._tracking_table_builder()
            .if_not_exists()
            .column("version_num", "STRING", primary_key=True, not_null=True)
            .column("version_type", "STRING")
            .column("execution_sequence", "INT")
            .column("description", "STRING")
            .column("applied_at", "TIMESTAMP", not_null=True)
            .column("execution_time_ms", "INT")
            .column("checksum", "STRING")
            .column("down_checksum", "STRING")
            .column("applied_by", "STRING")
            .column("replaces", "STRING")
        )

    def _current_version_query(self) -> Select:
        return (
            Select("version_num AS `version_num`", dialect="databricks")
            .from_(self.version_table)
            .order_by("execution_sequence DESC")
            .limit(1)
        )

    def _applied_migrations_query(self, *, include_down_checksum: bool = True) -> Select:
        columns = _LEDGER_COLUMNS if include_down_checksum else _LEGACY_LEDGER_COLUMNS
        return (
            Select(*(f"{name} AS `{name}`" for name in columns), dialect="databricks")
            .from_(self.version_table)
            .order_by("execution_sequence")
        )

    def _next_execution_sequence_query(self) -> Select:
        return Select("COALESCE(MAX(execution_sequence), 0) + 1 AS `next_seq`", dialect="databricks").from_(
            self.version_table
        )

    def _check_versions_query(self, versions: list[str]) -> Select:
        return (
            Select("version_num AS `version_num`", dialect="databricks")
            .from_(self.version_table)
            .where_in("version_num", versions)
        )

    def _record_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        replaces: Sequence[str] | str | None = None,
        down_checksum: str | None = None,
    ) -> Insert:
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
            dt.datetime.now(dt.UTC),
            execution_time_ms,
            checksum,
            applied_by,
        ]
        if down_checksum is not None:
            columns.append("down_checksum")
            values.append(down_checksum)
        if replaces:
            replaces_value = replaces if isinstance(replaces, str) else ",".join(replaces)
            columns.append("replaces")
            values.append(replaces_value)
        return Insert(self.version_table, dialect="databricks").columns(*columns).values(*values)

    def _record_migration_statement(
        self,
        version: str,
        version_type: str,
        execution_sequence: int,
        description: str,
        execution_time_ms: int,
        checksum: str,
        applied_by: str,
        down_checksum: str | None = None,
    ) -> Insert:
        return self._record_statement(
            version,
            version_type,
            execution_sequence,
            description,
            execution_time_ms,
            checksum,
            applied_by,
            None,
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
        replaces: Sequence[str] | str,
        down_checksum: str | None = None,
    ) -> Insert:
        return self._record_statement(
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


def _count_unquoted_dots(value: str) -> int:
    dot_count = 0
    quote_end = ""
    at_segment_start = True
    index = 0
    length = len(value)
    while index < length:
        char = value[index]
        if quote_end:
            if char == quote_end:
                if index + 1 < length and value[index + 1] == quote_end:
                    index += 2
                    continue
                quote_end = ""
            index += 1
            continue
        if at_segment_start and char in '`"':
            quote_end = char
            at_segment_start = False
            index += 1
            continue
        if char == ".":
            dot_count += 1
            at_segment_start = True
            index += 1
            continue
        if not char.isspace():
            at_segment_start = False
        index += 1
    if quote_end:
        msg = f"Unclosed identifier quote in {value!r}"
        raise MigrationError(msg)
    return dot_count


def _parse_qualified_parts(value: str, *, max_parts: int, label: str) -> tuple[str, ...]:
    if "\x00" in value:
        msg = f"{label} must not contain NUL bytes"
        raise MigrationError(msg)
    cleaned = value.strip()
    if not cleaned:
        msg = f"{label} must not be blank"
        raise MigrationError(msg)
    expected_parts = _count_unquoted_dots(cleaned) + 1
    parts = split_qualified_identifier(cleaned, quote_chars='`"', allow_bracket_quotes=False)
    if len(parts) != expected_parts or not parts or any(not part.strip() or "\x00" in part for part in parts):
        msg = f"{label} {value!r} contains a blank identifier segment"
        raise MigrationError(msg)
    if len(parts) > max_parts:
        msg = f"{label} {value!r} exceeds maximum of {max_parts} identifier parts"
        raise MigrationError(msg)
    return parts


def _resolve_databricks_table_parts(
    version_table_name: str, version_table_schema: str | None
) -> tuple[str | None, str | None, str]:
    name_parts = _parse_qualified_parts(version_table_name, max_parts=_MAX_TABLE_PARTS, label="version_table_name")
    if len(name_parts) == _SINGLE_PART:
        embedded_catalog: str | None = None
        embedded_schema: str | None = None
        table_name = name_parts[0]
    elif len(name_parts) == _MAX_SCHEMA_PARTS:
        embedded_catalog = None
        embedded_schema, table_name = name_parts
    else:
        embedded_catalog, embedded_schema, table_name = name_parts

    explicit_catalog: str | None = None
    explicit_schema: str | None = None
    if version_table_schema is not None:
        schema_parts = _parse_qualified_parts(
            version_table_schema, max_parts=_MAX_SCHEMA_PARTS, label="version_table_schema"
        )
        if len(schema_parts) == _SINGLE_PART:
            explicit_schema = schema_parts[0]
        else:
            explicit_catalog, explicit_schema = schema_parts

    if (
        embedded_catalog is not None
        and explicit_catalog is not None
        and embedded_catalog.lower() != explicit_catalog.lower()
    ):
        msg = (
            f"Conflicting migration version table catalogs: '{embedded_catalog}' in "
            f"version_table_name '{version_table_name}' vs explicit version_table_schema '{version_table_schema}'"
        )
        raise MigrationError(msg)

    if (
        embedded_schema is not None
        and explicit_schema is not None
        and embedded_schema.lower() != explicit_schema.lower()
    ):
        msg = (
            f"Conflicting migration version table schemas: '{embedded_schema}' in "
            f"version_table_name '{version_table_name}' vs explicit version_table_schema '{version_table_schema}'"
        )
        raise MigrationError(msg)

    catalog_name = explicit_catalog if explicit_catalog is not None else embedded_catalog
    schema_name = explicit_schema if explicit_schema is not None else embedded_schema
    return catalog_name, schema_name, table_name


def _format_backtick_table(catalog_name: str | None, schema_name: str | None, table_name: str) -> str:
    parts = [part for part in (catalog_name, schema_name, table_name) if part is not None]
    return ".".join(quote_backtick_identifier(part) for part in parts)
