"""EXPLAIN statement builder.

Provides a fluent interface for building EXPLAIN statements with
dialect-aware SQL generation.
"""

from typing import TYPE_CHECKING, Any, Final, Self

from mypy_extensions import mypyc_attr, trait
from sqlglot import Dialect, exp

from sqlspec.core.explain import (
    ORACLE_EXPLAIN_DISPLAY_CURSOR_META_KEY,
    ORACLE_EXPLAIN_PREFIX,
    ORACLE_EXPLAIN_XPLAN_FORMAT_META_KEY,
    ORACLE_MANAGED_EXPLAIN_META_KEY,
    ExplainFormat,
    ExplainOptions,
)
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.exceptions import SQLBuilderError
from sqlspec.utils.type_guards import has_expression_and_sql, has_parameter_builder, is_expression

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.protocols import SQLBuilderProtocol


__all__ = (
    "Explain",
    "ExplainMixin",
    "build_bigquery_explain",
    "build_duckdb_explain",
    "build_explain_sql",
    "build_generic_explain",
    "build_mysql_explain",
    "build_oracle_display_cursor",
    "build_oracle_explain",
    "build_postgres_explain",
    "build_sqlite_explain",
    "normalize_dialect_name",
)


POSTGRES_DIALECTS: Final = frozenset({"postgres", "postgresql", "redshift"})
MYSQL_DIALECTS: Final = frozenset({"mysql", "mariadb"})
SQLITE_DIALECTS: Final = frozenset({"sqlite"})
DUCKDB_DIALECTS: Final = frozenset({"duckdb"})
ORACLE_DIALECTS: Final = frozenset({"oracle"})
BIGQUERY_DIALECTS: Final = frozenset({"bigquery"})
_MYSQL_FORMAT_MAP: Final[dict[ExplainFormat, str]] = {
    ExplainFormat.JSON: "JSON",
    ExplainFormat.TREE: "TREE",
    ExplainFormat.TRADITIONAL: "TRADITIONAL",
    ExplainFormat.TEXT: "TRADITIONAL",
}


def normalize_dialect_name(dialect: "DialectType | None") -> str | None:
    """Normalize dialect to lowercase string.

    Args:
        dialect: Dialect type, string, or None

    Returns:
        Lowercase string representation of dialect or None
    """
    if dialect is None:
        return None
    if isinstance(dialect, str):
        return dialect.lower()
    if isinstance(dialect, type) and issubclass(dialect, Dialect):
        return dialect.__name__.lower()
    return type(dialect).__name__.lower()


def build_postgres_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build PostgreSQL EXPLAIN statement.

    PostgreSQL uses the syntax: EXPLAIN (OPTIONS) statement

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration

    Returns:
        Complete EXPLAIN SQL string
    """
    option_parts: list[str] = []

    if options.analyze:
        option_parts.append("ANALYZE")
    if options.verbose:
        option_parts.append("VERBOSE")
    if options.costs is not None:
        option_parts.append(f"COSTS {'TRUE' if options.costs else 'FALSE'}")
    if options.buffers is not None:
        option_parts.append(f"BUFFERS {'TRUE' if options.buffers else 'FALSE'}")
    if options.timing is not None:
        option_parts.append(f"TIMING {'TRUE' if options.timing else 'FALSE'}")
    if options.summary is not None:
        option_parts.append(f"SUMMARY {'TRUE' if options.summary else 'FALSE'}")
    if options.memory is not None:
        option_parts.append(f"MEMORY {'TRUE' if options.memory else 'FALSE'}")
    if options.settings is not None:
        option_parts.append(f"SETTINGS {'TRUE' if options.settings else 'FALSE'}")
    if options.wal is not None:
        option_parts.append(f"WAL {'TRUE' if options.wal else 'FALSE'}")
    if options.generic_plan is not None:
        option_parts.append(f"GENERIC_PLAN {'TRUE' if options.generic_plan else 'FALSE'}")
    if options.format is not None:
        option_parts.append(f"FORMAT {options.format.value.upper()}")

    if option_parts:
        options_str = ", ".join(option_parts)
        return f"EXPLAIN ({options_str}) {statement_sql}"
    return f"EXPLAIN {statement_sql}"


def build_mysql_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build MySQL EXPLAIN statement.

    MySQL uses:
        - EXPLAIN [FORMAT = TRADITIONAL|JSON|TREE] statement
        - EXPLAIN ANALYZE statement (always TREE format)

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration

    Returns:
        Complete EXPLAIN SQL string
    """
    if options.analyze:
        return f"EXPLAIN ANALYZE {statement_sql}"

    if options.format is not None:
        fmt = _MYSQL_FORMAT_MAP.get(options.format, "TRADITIONAL")
        return f"EXPLAIN FORMAT = {fmt} {statement_sql}"

    return f"EXPLAIN {statement_sql}"


def build_sqlite_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build SQLite EXPLAIN statement.

    SQLite only supports EXPLAIN QUERY PLAN (no additional options).
    Raw EXPLAIN returns virtual machine opcodes which is rarely useful.

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration (mostly ignored for SQLite)

    Returns:
        Complete EXPLAIN SQL string
    """
    return f"EXPLAIN QUERY PLAN {statement_sql}"


def build_duckdb_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build DuckDB EXPLAIN statement.

    DuckDB supports:
        - EXPLAIN statement
        - EXPLAIN ANALYZE statement
        - EXPLAIN (FORMAT JSON) statement
        - EXPLAIN (ANALYZE, FORMAT JSON) statement

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration

    Returns:
        Complete EXPLAIN SQL string
    """
    if options.analyze and options.format == ExplainFormat.JSON:
        return f"EXPLAIN (ANALYZE, FORMAT JSON) {statement_sql}"

    if options.analyze:
        return f"EXPLAIN ANALYZE {statement_sql}"

    if options.format == ExplainFormat.JSON:
        return f"EXPLAIN (FORMAT JSON) {statement_sql}"

    return f"EXPLAIN {statement_sql}"


def build_oracle_display_cursor(
    sql_id: str | None = None, cursor_child_no: int | None = None, format: str = "TYPICAL"
) -> str:
    """Build an Oracle DBMS_XPLAN.DISPLAY_CURSOR query.

    Args:
        sql_id: Optional SQL_ID to inspect (defaults to NULL for last statement in session).
        cursor_child_no: Optional cursor child number (defaults to NULL).
        format: DBMS_XPLAN format string (e.g. 'TYPICAL +PREDICATE', 'ALLSTATS LAST +PEEKED_BINDS').

    Returns:
        SELECT statement querying TABLE(DBMS_XPLAN.DISPLAY_CURSOR(...)).
    """
    if "'" in format:
        msg = f"Invalid Oracle XPLAN format string: {format!r}"
        raise SQLBuilderError(msg)
    if sql_id is not None and "'" in sql_id:
        msg = f"Invalid Oracle sql_id: {sql_id!r}"
        raise SQLBuilderError(msg)
    sql_id_arg = f"'{sql_id}'" if sql_id is not None else "NULL"
    child_arg = str(cursor_child_no) if cursor_child_no is not None else "NULL"
    return f"SELECT plan_table_output FROM TABLE(DBMS_XPLAN.DISPLAY_CURSOR({sql_id_arg}, {child_arg}, '{format}'))"


def build_oracle_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build Oracle EXPLAIN statement.

    Oracle requires a two-step process:
        1. EXPLAIN PLAN FOR statement
        2. SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY())

    This function returns only the first step. The driver must handle
    executing both statements.

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration (mostly ignored for Oracle)

    Returns:
        EXPLAIN PLAN FOR SQL string
    """
    return f"{ORACLE_EXPLAIN_PREFIX}{statement_sql}"


def build_bigquery_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build BigQuery EXPLAIN statement.

    BigQuery supports:
        - EXPLAIN statement
        - EXPLAIN ANALYZE statement (incurs query execution costs!)

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration

    Returns:
        Complete EXPLAIN SQL string
    """
    if options.analyze:
        return f"EXPLAIN ANALYZE {statement_sql}"
    return f"EXPLAIN {statement_sql}"


def build_generic_explain(statement_sql: str, options: "ExplainOptions") -> str:
    """Build generic EXPLAIN statement for unknown dialects.

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration

    Returns:
        Complete EXPLAIN SQL string
    """
    if options.analyze:
        return f"EXPLAIN ANALYZE {statement_sql}"
    return f"EXPLAIN {statement_sql}"


def build_explain_sql(statement_sql: str, options: "ExplainOptions", dialect: "DialectType | None" = None) -> str:
    """Build dialect-specific EXPLAIN SQL.

    Args:
        statement_sql: The SQL statement to explain
        options: ExplainOptions configuration
        dialect: Target SQL dialect

    Returns:
        Complete EXPLAIN SQL string for the target dialect
    """
    dialect_name = normalize_dialect_name(dialect)

    if dialect_name in POSTGRES_DIALECTS:
        return build_postgres_explain(statement_sql, options)
    if dialect_name in MYSQL_DIALECTS:
        return build_mysql_explain(statement_sql, options)
    if dialect_name in SQLITE_DIALECTS:
        return build_sqlite_explain(statement_sql, options)
    if dialect_name in DUCKDB_DIALECTS:
        return build_duckdb_explain(statement_sql, options)
    if dialect_name in ORACLE_DIALECTS:
        return build_oracle_explain(statement_sql, options)
    if dialect_name in BIGQUERY_DIALECTS:
        return build_bigquery_explain(statement_sql, options)

    return build_generic_explain(statement_sql, options)


@mypyc_attr(allow_interpreted_subclasses=True)
class Explain:
    """Builder for EXPLAIN statements with dialect-aware rendering.

    Provides a fluent API for constructing EXPLAIN statements with
    various options that are translated to dialect-specific syntax.
    """

    __slots__ = ("_dialect", "_options", "_parameters", "_positional_parameters", "_source_config", "_statement_sql")

    def __init__(
        self,
        statement: "str | exp.Expr | SQL | SQLBuilderProtocol",
        dialect: "DialectType | None" = None,
        options: "ExplainOptions | None" = None,
    ) -> None:
        """Initialize ExplainBuilder.

        Args:
            statement: SQL statement to explain (string, expression, SQL object, or builder)
            dialect: Target SQL dialect
            options: Initial ExplainOptions (or None for defaults)
        """
        self._dialect = dialect
        self._options = options if options is not None else ExplainOptions()
        self._parameters: dict[str, Any] = {}
        self._positional_parameters: list[Any] = []
        self._source_config: StatementConfig | None = None

        self._statement_sql = self._resolve_statement_sql(statement)

    def __repr__(self) -> str:
        """String representation."""
        return f"Explain({self._statement_sql!r}, dialect={self._dialect!r}, options={self._options!r})"

    @property
    def options(self) -> "ExplainOptions":
        """Get current ExplainOptions."""
        return self._options

    @property
    def dialect(self) -> "DialectType | None":
        """Get current dialect."""
        return self._dialect

    @property
    def parameters(self) -> dict[str, Any]:
        """Get parameters from the underlying statement."""
        return self._parameters.copy()

    def analyze(self, enabled: bool = True) -> Self:
        """Enable ANALYZE option (execute statement for real statistics).

        Args:
            enabled: Whether to enable ANALYZE

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(analyze=enabled)
        return self

    def verbose(self, enabled: bool = True) -> Self:
        """Enable VERBOSE option (show additional information).

        Args:
            enabled: Whether to enable VERBOSE

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(verbose=enabled)
        return self

    def format(self, fmt: "ExplainFormat | str") -> Self:
        """Set output format.

        Args:
            fmt: Output format (TEXT, JSON, XML, YAML, TREE, TRADITIONAL)

        Returns:
            Self for method chaining
        """
        if isinstance(fmt, str):
            fmt = ExplainFormat(fmt.lower())
        self._options = self._options.copy(format=fmt)
        return self

    def costs(self, enabled: bool = True) -> Self:
        """Enable COSTS option (show estimated costs).

        Args:
            enabled: Whether to show costs

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(costs=enabled)
        return self

    def buffers(self, enabled: bool = True) -> Self:
        """Enable BUFFERS option (show buffer usage).

        Args:
            enabled: Whether to show buffer usage

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(buffers=enabled)
        return self

    def timing(self, enabled: bool = True) -> Self:
        """Enable TIMING option (show actual timing).

        Args:
            enabled: Whether to show timing

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(timing=enabled)
        return self

    def summary(self, enabled: bool = True) -> Self:
        """Enable SUMMARY option (show summary information).

        Args:
            enabled: Whether to show summary

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(summary=enabled)
        return self

    def memory(self, enabled: bool = True) -> Self:
        """Enable MEMORY option (show memory usage, PostgreSQL 17+).

        Args:
            enabled: Whether to show memory usage

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(memory=enabled)
        return self

    def settings(self, enabled: bool = True) -> Self:
        """Enable SETTINGS option (show configuration parameters, PostgreSQL 12+).

        Args:
            enabled: Whether to show settings

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(settings=enabled)
        return self

    def wal(self, enabled: bool = True) -> Self:
        """Enable WAL option (show WAL usage, PostgreSQL 13+).

        Args:
            enabled: Whether to show WAL usage

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(wal=enabled)
        return self

    def generic_plan(self, enabled: bool = True) -> Self:
        """Enable GENERIC_PLAN option (ignore parameter values, PostgreSQL 16+).

        Args:
            enabled: Whether to use generic plan

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(generic_plan=enabled)
        return self

    def display_cursor(self, enabled: bool = True) -> Self:
        """Enable Oracle DBMS_XPLAN.DISPLAY_CURSOR post-execution plan inspection.

        Args:
            enabled: Whether to use DISPLAY_CURSOR instead of EXPLAIN PLAN FOR.

        Returns:
            Self for method chaining
        """
        self._options = self._options.copy(display_cursor=enabled)
        return self

    def xplan_format(self, fmt: str) -> Self:
        """Set Oracle DBMS_XPLAN format string (e.g. 'TYPICAL +PREDICATE +NOTE').

        Args:
            fmt: Oracle DBMS_XPLAN format string.

        Returns:
            Self for method chaining
        """
        if "'" in fmt:
            msg = f"Invalid Oracle XPLAN format string: {fmt!r}"
            raise SQLBuilderError(msg)
        self._options = self._options.copy(xplan_format=fmt)
        return self

    def with_options(self, options: "ExplainOptions") -> Self:
        """Replace all options with the provided ExplainOptions.

        Args:
            options: New options to use

        Returns:
            Self for method chaining
        """
        self._options = options
        return self

    def build(self, dialect: "DialectType | None" = None) -> "SQL":
        """Build the EXPLAIN statement as a SQL object.

        Args:
            dialect: Optional dialect override

        Returns:
            SQL object containing the EXPLAIN statement
        """
        target_dialect = dialect or self._dialect
        statement_config = self._resolve_statement_config(target_dialect)
        if normalize_dialect_name(target_dialect) in ORACLE_DIALECTS:
            oracle_statement = exp.Command(this="EXPLAIN PLAN FOR", expression=exp.var(self._statement_sql))
            oracle_statement.meta[ORACLE_MANAGED_EXPLAIN_META_KEY] = True
            if self._options.display_cursor:
                oracle_statement.meta[ORACLE_EXPLAIN_DISPLAY_CURSOR_META_KEY] = True
            if self._options.xplan_format is not None:
                oracle_statement.meta[ORACLE_EXPLAIN_XPLAN_FORMAT_META_KEY] = self._options.xplan_format
            elif self._options.analyze and self._options.display_cursor:
                oracle_statement.meta[ORACLE_EXPLAIN_XPLAN_FORMAT_META_KEY] = "ALLSTATS LAST"
            statement: str | exp.Expr = oracle_statement
        else:
            statement = build_explain_sql(self._statement_sql, self._options, target_dialect)

        if self._parameters:
            if statement_config is None:
                return SQL(statement, self._parameters)
            return SQL(statement, self._parameters, statement_config=statement_config)
        if self._positional_parameters:
            if statement_config is None:
                return SQL(statement, *self._positional_parameters)
            return SQL(statement, *self._positional_parameters, statement_config=statement_config)
        if statement_config is None:
            return SQL(statement)
        return SQL(statement, statement_config=statement_config)

    def to_sql(self, dialect: "DialectType | None" = None) -> str:
        """Build and return just the SQL string.

        Args:
            dialect: Optional dialect override

        Returns:
            EXPLAIN SQL string
        """
        target_dialect = dialect or self._dialect
        return build_explain_sql(self._statement_sql, self._options, target_dialect)

    def _resolve_statement_sql(self, statement: "str | exp.Expr | SQL | SQLBuilderProtocol") -> str:
        """Resolve statement to SQL string.

        Args:
            statement: The statement to resolve

        Returns:
            SQL string representation of the statement
        """
        if isinstance(statement, str):
            return statement

        if isinstance(statement, SQL):
            if statement.positional_parameters:
                self._positional_parameters.extend(statement.positional_parameters)
            self._parameters.update(statement.named_parameters)
            self._source_config = statement.statement_config
            return statement.raw_sql

        if is_expression(statement):
            dialect_str = normalize_dialect_name(self._dialect)
            return statement.sql(dialect=dialect_str)

        if has_parameter_builder(statement):
            safe_query = statement.build(dialect=self._dialect)
            if safe_query.parameters:
                self._parameters.update(safe_query.parameters)
            return str(safe_query.sql)

        if has_expression_and_sql(statement):
            return statement.sql

        msg = f"Cannot resolve statement to SQL: {type(statement).__name__}"
        raise SQLBuilderError(msg)

    def _resolve_statement_config(self, target_dialect: "DialectType | None") -> "StatementConfig | None":
        """Resolve the configuration the explained statement should carry.

        A source ``SQL`` object supplies its own configuration so the explained
        statement keeps its placeholder style and parameter handling. An explicit
        builder dialect overrides only the dialect.

        Args:
            target_dialect: Dialect the EXPLAIN is being rendered for.

        Returns:
            Configuration for the explained statement, or None when neither a source
            configuration nor a dialect is available.
        """
        source_config = self._source_config
        if source_config is None:
            return StatementConfig(dialect=target_dialect) if target_dialect is not None else None

        if target_dialect is not None and source_config.dialect != target_dialect:
            return source_config.replace(dialect=target_dialect)
        return source_config


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class ExplainMixin:
    """Mixin to add .explain() method to QueryBuilder subclasses.

    This mixin can be added to any QueryBuilder subclass to provide
    EXPLAIN plan functionality.
    """

    __slots__ = ()

    dialect: "DialectType | None"

    def explain(
        self, analyze: bool = False, verbose: bool = False, format: "ExplainFormat | str | None" = None
    ) -> "Explain":
        """Create an EXPLAIN builder for this query.

        Args:
            analyze: Execute the statement for real statistics
            verbose: Show additional information
            format: Output format (TEXT, JSON, XML, YAML, TREE)

        Returns:
            Explain builder for further configuration
        """
        fmt = None
        if format is not None:
            fmt = ExplainFormat(format.lower()) if isinstance(format, str) else format

        options = ExplainOptions(analyze=analyze, verbose=verbose, format=fmt)

        return Explain(self, dialect=self.dialect, options=options)  # type: ignore[arg-type]
