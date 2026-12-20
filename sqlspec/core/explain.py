"""EXPLAIN plan options and format definitions.

Provides types for configuring EXPLAIN statement generation across different
database dialects.
"""

from enum import StrEnum
from typing import Any, Final, final

from mypy_extensions import mypyc_attr

__all__ = (
    "ORACLE_EXPLAIN_DISPLAY_CURSOR_META_KEY",
    "ORACLE_EXPLAIN_PREFIX",
    "ORACLE_EXPLAIN_XPLAN_FORMAT_META_KEY",
    "ORACLE_MANAGED_EXPLAIN_META_KEY",
    "ExplainFormat",
    "ExplainOptions",
)


EXPLAIN_OPTION_FIELDS: Final[tuple[str, ...]] = (
    "analyze",
    "verbose",
    "format",
    "costs",
    "buffers",
    "timing",
    "summary",
    "memory",
    "settings",
    "wal",
    "generic_plan",
    "display_cursor",
    "xplan_format",
)
EXPLAIN_OPTIONS_SLOTS: Final = EXPLAIN_OPTION_FIELDS
ORACLE_MANAGED_EXPLAIN_META_KEY: Final[str] = "sqlspec_managed_oracle_explain"
ORACLE_EXPLAIN_DISPLAY_CURSOR_META_KEY: Final[str] = "sqlspec_oracle_explain_display_cursor"
ORACLE_EXPLAIN_XPLAN_FORMAT_META_KEY: Final[str] = "sqlspec_oracle_explain_xplan_format"
ORACLE_EXPLAIN_PREFIX: Final[str] = "EXPLAIN PLAN FOR "


class ExplainFormat(StrEnum):
    """Output formats for EXPLAIN statements.

    Different databases support different output formats:
        - TEXT: All databases (default)
        - JSON: PostgreSQL, MySQL (8.0+), DuckDB
        - XML: PostgreSQL
        - YAML: PostgreSQL
        - TREE: MySQL (8.0+), DuckDB
        - TRADITIONAL: MySQL (tabular output)
    """

    TEXT = "text"
    JSON = "json"
    XML = "xml"
    YAML = "yaml"
    TREE = "tree"
    TRADITIONAL = "traditional"


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class ExplainOptions:
    """Configuration options for EXPLAIN statements.

    Encapsulates all possible EXPLAIN options across different database dialects.
    Not all options are supported by all databases - the builder will select
    appropriate options based on the target dialect.

    PostgreSQL Options:
        analyze: Execute the statement and show actual runtime statistics
        verbose: Show additional information (schema-qualified names, etc.)
        costs: Include estimated costs (default True in PostgreSQL)
        buffers: Include buffer usage information (requires ANALYZE)
        timing: Include actual timing information (requires ANALYZE)
        summary: Include summary information after the query plan
        memory: Include memory usage information (PostgreSQL 17+)
        settings: Include configuration parameter information (PostgreSQL 12+)
        wal: Include WAL usage information (requires ANALYZE, PostgreSQL 13+)
        generic_plan: Generate a generic plan ignoring parameter values (PostgreSQL 16+)
        format: Output format (TEXT, JSON, XML, YAML)

    MySQL Options:
        analyze: Execute and show actual statistics (always uses TREE format)
        format: Output format (TRADITIONAL, JSON, TREE)

    SQLite:
        Only supports EXPLAIN QUERY PLAN (no additional options)

    DuckDB:
        analyze: Execute and show actual statistics
        format: Output format (TEXT, JSON)

    Oracle:
        Uses EXPLAIN PLAN FOR + DBMS_XPLAN.DISPLAY (special handling)

    BigQuery:
        analyze: Execute and show actual statistics (incurs costs!)
    """

    __slots__ = EXPLAIN_OPTIONS_SLOTS

    def __init__(
        self,
        analyze: bool = False,
        verbose: bool = False,
        format: "ExplainFormat | str | None" = None,
        costs: bool | None = None,
        buffers: bool | None = None,
        timing: bool | None = None,
        summary: bool | None = None,
        memory: bool | None = None,
        settings: bool | None = None,
        wal: bool | None = None,
        generic_plan: bool | None = None,
        display_cursor: bool | None = None,
        xplan_format: str | None = None,
    ) -> None:
        """Initialize ExplainOptions.

        Args:
            analyze: Execute the statement and show actual runtime statistics
            verbose: Show additional information
            format: Output format (TEXT, JSON, XML, YAML, TREE, TRADITIONAL)
            costs: Include estimated costs
            buffers: Include buffer usage information
            timing: Include actual timing information
            summary: Include summary information
            memory: Include memory usage information
            settings: Include configuration parameter information
            wal: Include WAL usage information
            generic_plan: Generate a generic plan ignoring parameter values
            display_cursor: Use Oracle DBMS_XPLAN.DISPLAY_CURSOR instead of PLAN_TABLE
            xplan_format: Custom Oracle DBMS_XPLAN format string
        """
        self.analyze: Final[bool] = analyze
        self.verbose: Final[bool] = verbose
        self.costs: Final[bool | None] = costs
        self.buffers: Final[bool | None] = buffers
        self.timing: Final[bool | None] = timing
        self.summary: Final[bool | None] = summary
        self.memory: Final[bool | None] = memory
        self.settings: Final[bool | None] = settings
        self.wal: Final[bool | None] = wal
        self.generic_plan: Final[bool | None] = generic_plan
        self.display_cursor: Final[bool | None] = display_cursor
        self.xplan_format: Final[str | None] = xplan_format

        resolved_format: ExplainFormat | None
        if format is not None:
            resolved_format = format if isinstance(format, ExplainFormat) else ExplainFormat(format.lower())
        else:
            resolved_format = None
        self.format: Final[ExplainFormat | None] = resolved_format

    def __repr__(self) -> str:
        """String representation of ExplainOptions."""
        parts = []
        for field_name, value in zip(EXPLAIN_OPTION_FIELDS, self._key(), strict=True):
            if field_name in ("analyze", "verbose"):
                if value is not True:
                    continue
            elif value is None:
                continue
            if isinstance(value, ExplainFormat):
                parts.append(f"{field_name}={value.value!r}")
            else:
                parts.append(f"{field_name}={value}")
        return f"ExplainOptions({', '.join(parts)})"

    def __eq__(self, other: object) -> bool:
        """Equality comparison."""
        if not isinstance(other, ExplainOptions):
            return False
        return self._key() == other._key()

    def __hash__(self) -> int:
        """Hash computation."""
        return hash(self._key())

    def __reduce__(self) -> "tuple[type[ExplainOptions], tuple[Any, ...]]":
        """Reconstruct via the public constructor for pickle and copy compatibility on compiled builds."""
        return (ExplainOptions, self._key())

    def copy(
        self,
        analyze: "bool | None" = None,
        verbose: "bool | None" = None,
        format: "ExplainFormat | str | None" = None,
        costs: "bool | None" = None,
        buffers: "bool | None" = None,
        timing: "bool | None" = None,
        summary: "bool | None" = None,
        memory: "bool | None" = None,
        settings: "bool | None" = None,
        wal: "bool | None" = None,
        generic_plan: "bool | None" = None,
        display_cursor: "bool | None" = None,
        xplan_format: "str | None" = None,
    ) -> "ExplainOptions":
        """Create a copy with modifications.

        Args:
            analyze: Override analyze setting
            verbose: Override verbose setting
            format: Override format setting
            costs: Override costs setting
            buffers: Override buffers setting
            timing: Override timing setting
            summary: Override summary setting
            memory: Override memory setting
            settings: Override settings setting
            wal: Override wal setting
            generic_plan: Override generic_plan setting
            display_cursor: Override Oracle display_cursor setting
            xplan_format: Override Oracle xplan_format setting

        Returns:
            New ExplainOptions instance with modifications applied
        """
        return ExplainOptions(
            analyze=analyze if analyze is not None else self.analyze,
            verbose=verbose if verbose is not None else self.verbose,
            format=format if format is not None else self.format,
            costs=costs if costs is not None else self.costs,
            buffers=buffers if buffers is not None else self.buffers,
            timing=timing if timing is not None else self.timing,
            summary=summary if summary is not None else self.summary,
            memory=memory if memory is not None else self.memory,
            settings=settings if settings is not None else self.settings,
            wal=wal if wal is not None else self.wal,
            generic_plan=generic_plan if generic_plan is not None else self.generic_plan,
            display_cursor=display_cursor if display_cursor is not None else self.display_cursor,
            xplan_format=xplan_format if xplan_format is not None else self.xplan_format,
        )

    def to_dict(self) -> "dict[str, Any]":
        """Convert options to dictionary (only non-None values).

        Returns:
            Dictionary of option names to values
        """
        result: dict[str, Any] = {}
        for field_name, value in zip(EXPLAIN_OPTION_FIELDS, self._key(), strict=True):
            if field_name in ("analyze", "verbose"):
                if value is not True:
                    continue
            elif value is None:
                continue
            result[field_name] = value.value.upper() if isinstance(value, ExplainFormat) else value
        return result

    def _key(self) -> "tuple[Any, ...]":
        return (
            self.analyze,
            self.verbose,
            self.format,
            self.costs,
            self.buffers,
            self.timing,
            self.summary,
            self.memory,
            self.settings,
            self.wal,
            self.generic_plan,
            self.display_cursor,
            self.xplan_format,
        )
