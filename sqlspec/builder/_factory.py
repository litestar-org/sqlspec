"""SQL factory for creating SQL builders and column expressions.

Provides statement builders (select, insert, update, etc.) and column expressions.
"""

import hashlib
import logging
import math
import re
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, TypeAlias, TypeVar, Union, cast, final

import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import ParseError as SQLGlotParseError

from sqlspec.builder._base import BuiltQuery, QueryBuilder, _PlaceholderReplacer, register_subquery_fragment
from sqlspec.builder._column import Column, ColumnExpression, ColumnNamespace, FunctionColumn
from sqlspec.builder._column import _convert_value as convert_column_value
from sqlspec.builder._delete import Delete
from sqlspec.builder._explain import Explain
from sqlspec.builder._expression_wrappers import (
    AggregateExpression,
    ConversionExpression,
    ExpressionWrapper,
    FunctionExpression,
    MathExpression,
    StringExpression,
)
from sqlspec.builder._insert import Insert
from sqlspec.builder._join import JoinBuilder, create_join_builder
from sqlspec.builder._merge import Merge
from sqlspec.builder._parsing_utils import (
    _coerce_column,
    _cube_expression,
    _grouping_sets_expression,
    _normalize_dialect,
    _normalize_order_by,
    _normalize_partition_by,
    _parse_table_reference,
    _resolve_dialect,
    _rollup_expression,
    extract_expression,
    extract_sql_object_expression,
    parse_column_expression,
    sql_named_parameters,
    to_expression,
)
from sqlspec.builder._select import Case, Select, SubqueryBuilder, WindowFunctionBuilder
from sqlspec.builder._update import Update
from sqlspec.builder._values import Values
from sqlspec.core.explain import ExplainFormat, ExplainOptions
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.exceptions import SQLBuilderError, with_cause
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.builder._ddl import (
        AlterTable,
        CommentOn,
        CreateIndex,
        CreateMaterializedView,
        CreateSchema,
        CreateSequence,
        CreateTable,
        CreateTableAsSelect,
        CreateView,
        DropIndex,
        DropMaterializedView,
        DropSchema,
        DropSequence,
        DropTable,
        DropView,
        RenameTable,
        Truncate,
    )
    from sqlspec.protocols import SQLBuilderProtocol


__all__ = ("SQLFactory", "build_copy_from_statement", "build_copy_statement", "build_copy_to_statement", "sql")

logger: Final = get_logger("sqlspec.builder.factory")

BuilderT = TypeVar("BuilderT", bound=QueryBuilder)
ColumnLike: TypeAlias = str | exp.Expr | ExpressionWrapper | Case | Column | FunctionColumn | ColumnExpression
OrderBySpec: TypeAlias = (
    str | list[Any] | tuple[Any, ...] | exp.Expr | ExpressionWrapper | Column | FunctionColumn | ColumnExpression
)

MIN_SQL_LIKE_STRING_LENGTH: Final = 6
MIN_DECODE_ARGS: Final = 2
_COLUMN_NAMESPACE: Final[ColumnNamespace] = ColumnNamespace()
_FIRST_WORD_RE: Final["re.Pattern[str]"] = re.compile(r"\w+")
_COPY_OPTION_KEY_PATTERN: Final["re.Pattern[str]"] = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
SQL_STARTERS: Final = {
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "WITH",
    "CALL",
    "DECLARE",
    "BEGIN",
    "END",
    "CREATE",
    "DROP",
    "ALTER",
    "TRUNCATE",
    "RENAME",
    "GRANT",
    "REVOKE",
    "SET",
    "SHOW",
    "USE",
    "EXPLAIN",
    "OPTIMIZE",
    "VACUUM",
    "COPY",
}


def build_copy_statement(
    *,
    direction: str,
    table: str,
    location: str,
    columns: "Sequence[str] | None" = None,
    options: "Mapping[str, Any] | None" = None,
    dialect: DialectType | None = None,
) -> SQL:
    normalized_dialect = _normalize_copy_dialect(dialect)
    expression = _build_copy_expression(
        direction=direction,
        table=table,
        location=location,
        columns=columns,
        options=options,
        dialect=normalized_dialect,
    )
    rendered = expression.sql(dialect=normalized_dialect, copy=False)
    return SQL(rendered)


def build_copy_from_statement(
    table: str,
    source: str,
    *,
    columns: "Sequence[str] | None" = None,
    options: "Mapping[str, Any] | None" = None,
    dialect: DialectType | None = None,
) -> SQL:
    return build_copy_statement(
        direction="from", table=table, location=source, columns=columns, options=options, dialect=dialect
    )


def build_copy_to_statement(
    table: str,
    target: str,
    *,
    columns: "Sequence[str] | None" = None,
    options: "Mapping[str, Any] | None" = None,
    dialect: DialectType | None = None,
) -> SQL:
    return build_copy_statement(
        direction="to", table=table, location=target, columns=columns, options=options, dialect=dialect
    )


@final
class SQLFactory:
    """Factory for creating SQL builders and column expressions."""

    __slots__ = ("dialect",)

    def __init__(self, dialect: DialectType = None) -> None:
        """Initialize the SQL factory.

        Args:
            dialect: Default SQL dialect to use for all builders.
        """
        self.dialect = dialect

    def __call__(self, statement: str, dialect: DialectType = None) -> "Any":
        """Create a SelectBuilder from a SQL string, or SQL object for DML with RETURNING.

        Args:
            statement: The SQL statement string.
            dialect: Optional SQL dialect.

        Returns:
            SelectBuilder instance for SELECT/WITH statements,
            SQL object for DML statements with RETURNING clause.

        Raises:
            SQLBuilderError: If the SQL is not a SELECT/CTE/DML+RETURNING statement.
        """

        resolved_dialect = _normalize_dialect(_resolve_dialect(dialect, self.dialect))
        try:
            parsed_expr = sqlglot.parse_one(statement, read=resolved_dialect)
        except Exception as e:
            msg = f"Failed to parse SQL: {e}"
            raise with_cause(SQLBuilderError(msg), e) from e
        actual_type = type(parsed_expr).__name__.upper()
        actual_type_str = actual_type
        if actual_type_str == "SELECT" or (
            actual_type_str == "WITH" and parsed_expr.this and isinstance(parsed_expr.this, exp.Select)
        ):
            builder = Select(dialect=resolved_dialect)
            builder.set_expression(parsed_expr)
            return builder

        if actual_type_str in {"INSERT", "UPDATE", "DELETE"} and parsed_expr.args.get("returning") is not None:
            if resolved_dialect is not None:
                return SQL(parsed_expr, statement_config=StatementConfig(dialect=resolved_dialect))
            return SQL(parsed_expr)

        msg = (
            f"sql(...) only supports SELECT statements or DML statements with RETURNING clause. "
            f"Detected type: {actual_type_str}. "
            f"Use sql.{actual_type_str.lower()}() instead."
        )
        raise SQLBuilderError(msg)

    @property
    def c(self) -> ColumnNamespace:
        """Return the column namespace supporting call, attribute, and subscript access.

        Returns:
            ColumnNamespace instance for constructing Column references.
        """
        return _COLUMN_NAMESPACE

    @property
    def merge_(self) -> "Merge":
        """Create a new MERGE builder (property shorthand).

        Property that returns a new Merge builder instance using the factory's
        default dialect. Cleaner syntax alternative to merge() method.

        Returns:
            New Merge builder instance
        """
        return Merge(dialect=self.dialect)

    @property
    def case_(self) -> "Case":
        """Create a CASE expression builder.

        Returns:
            Case builder instance for CASE expression building.
        """
        return Case()

    @property
    def row_number_(self) -> "WindowFunctionBuilder":
        """Create a ROW_NUMBER() window function builder."""
        return WindowFunctionBuilder("row_number")

    @property
    def rank_(self) -> "WindowFunctionBuilder":
        """Create a RANK() window function builder."""
        return WindowFunctionBuilder("rank")

    @property
    def dense_rank_(self) -> "WindowFunctionBuilder":
        """Create a DENSE_RANK() window function builder."""
        return WindowFunctionBuilder("dense_rank")

    @property
    def lag_(self) -> "WindowFunctionBuilder":
        """Create a LAG() window function builder."""
        return WindowFunctionBuilder("lag")

    @property
    def lead_(self) -> "WindowFunctionBuilder":
        """Create a LEAD() window function builder."""
        return WindowFunctionBuilder("lead")

    @property
    def count_over_(self) -> "WindowFunctionBuilder":
        """Create a COUNT(*) OVER() window function builder.

        Returns a WindowFunctionBuilder pre-configured with COUNT(*) for fluent chaining.
        Useful for pagination queries where you want to get the total count in the same query.

        Returns:
            WindowFunctionBuilder configured for COUNT(*) OVER()
        """
        return WindowFunctionBuilder("count", exp.Star())

    @property
    def sum_over_(self) -> "WindowFunctionBuilder":
        """Create a SUM() OVER() window function builder."""
        return WindowFunctionBuilder("sum")

    @property
    def avg_over_(self) -> "WindowFunctionBuilder":
        """Create an AVG() OVER() window function builder."""
        return WindowFunctionBuilder("avg")

    @property
    def max_over_(self) -> "WindowFunctionBuilder":
        """Create a MAX() OVER() window function builder."""
        return WindowFunctionBuilder("max")

    @property
    def min_over_(self) -> "WindowFunctionBuilder":
        """Create a MIN() OVER() window function builder."""
        return WindowFunctionBuilder("min")

    @property
    def exists_(self) -> "SubqueryBuilder":
        """Create an EXISTS subquery builder."""
        return SubqueryBuilder("exists")

    @property
    def in_(self) -> "SubqueryBuilder":
        """Create an IN subquery builder."""
        return SubqueryBuilder("in")

    @property
    def any_(self) -> "SubqueryBuilder":
        """Create an ANY subquery builder."""
        return SubqueryBuilder("any")

    @property
    def all_(self) -> "SubqueryBuilder":
        """Create an ALL subquery builder."""
        return SubqueryBuilder("all")

    @property
    def inner_join_(self) -> "JoinBuilder":
        """Create an INNER JOIN builder."""
        return create_join_builder("inner join")

    @property
    def left_join_(self) -> "JoinBuilder":
        """Create a LEFT JOIN builder."""
        return create_join_builder("left join")

    @property
    def right_join_(self) -> "JoinBuilder":
        """Create a RIGHT JOIN builder."""
        return create_join_builder("right join")

    @property
    def full_join_(self) -> "JoinBuilder":
        """Create a FULL OUTER JOIN builder."""
        return create_join_builder("full join")

    @property
    def cross_join_(self) -> "JoinBuilder":
        """Create a CROSS JOIN builder."""
        return create_join_builder("cross join")

    @property
    def lateral_join_(self) -> "JoinBuilder":
        """Create a LATERAL JOIN builder.

        Returns:
            JoinBuilder configured for LATERAL JOIN
        """
        return create_join_builder("lateral join", lateral=True)

    @property
    def left_lateral_join_(self) -> "JoinBuilder":
        """Create a LEFT LATERAL JOIN builder.

        Returns:
            JoinBuilder configured for LEFT LATERAL JOIN
        """
        return create_join_builder("left join", lateral=True)

    @property
    def cross_lateral_join_(self) -> "JoinBuilder":
        """Create a CROSS LATERAL JOIN builder.

        Returns:
            JoinBuilder configured for CROSS LATERAL JOIN
        """
        return create_join_builder("cross join", lateral=True)

    def select(
        self,
        *columns_or_sql: Union[
            str, exp.Expr, Column, FunctionColumn, ColumnExpression, "ExpressionWrapper", "SQL", "Case", "QueryBuilder"
        ],
        dialect: DialectType = None,
    ) -> "Select":
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        if len(columns_or_sql) == 1 and isinstance(columns_or_sql[0], str):
            sql_candidate = columns_or_sql[0].strip()
            if self._looks_like_sql(sql_candidate):
                parsed_expr = self._detect_or_raise(
                    sql_candidate,
                    builder_dialect,
                    {"SELECT", "WITH"},
                    "sql.select() expects a SELECT or WITH statement, got {detected}. "
                    "Use sql.{detected_lower}() if a dedicated builder exists, or ensure the SQL is SELECT/WITH.",
                )
                select_builder = Select(dialect=builder_dialect)
                return self._populate_builder_from_sql(select_builder, exp.Select, parsed_expr)
        select_builder = Select(dialect=builder_dialect)
        if columns_or_sql:
            select_builder.select(*columns_or_sql)
        return select_builder

    def insert(self, table_or_sql: str | None = None, dialect: DialectType = None) -> "Insert":
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        builder = Insert(dialect=builder_dialect)
        if table_or_sql:
            if self._looks_like_sql(table_or_sql):
                parsed_expr = self._detect_or_raise(
                    table_or_sql,
                    builder_dialect,
                    {"INSERT", "SELECT"},
                    "sql.insert() expects INSERT or SELECT (for insert-from-select), got {detected}. "
                    "Use sql.{detected_lower}() if a dedicated builder exists, or ensure the SQL is INSERT/SELECT.",
                )
                return self._populate_builder_from_sql(builder, exp.Insert, parsed_expr)
            return builder.into(table_or_sql)
        return builder

    def update(self, table_or_sql: str | None = None, dialect: DialectType = None) -> "Update":
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        builder = Update(dialect=builder_dialect)
        if table_or_sql:
            if self._looks_like_sql(table_or_sql):
                parsed_expr = self._detect_or_raise(
                    table_or_sql,
                    builder_dialect,
                    {"UPDATE"},
                    "sql.update() expects UPDATE statement, got {detected}. "
                    "Use sql.{detected_lower}() if a dedicated builder exists.",
                )
                return self._populate_builder_from_sql(builder, exp.Update, parsed_expr)
            return builder.table(table_or_sql)
        return builder

    def delete(self, table_or_sql: str | None = None, dialect: DialectType = None) -> "Delete":
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        if table_or_sql and self._looks_like_sql(table_or_sql):
            builder = Delete(dialect=builder_dialect)
            parsed_expr = self._detect_or_raise(
                table_or_sql,
                builder_dialect,
                {"DELETE"},
                "sql.delete() expects DELETE statement, got {detected}. "
                "Use sql.{detected_lower}() if a dedicated builder exists.",
            )
            return self._populate_builder_from_sql(builder, exp.Delete, parsed_expr)

        return Delete(table_or_sql, dialect=builder_dialect) if table_or_sql else Delete(dialect=builder_dialect)

    def merge(self, table_or_sql: str | None = None, dialect: DialectType = None) -> "Merge":
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        if table_or_sql and self._looks_like_sql(table_or_sql):
            builder = Merge(dialect=builder_dialect)
            parsed_expr = self._detect_or_raise(
                table_or_sql,
                builder_dialect,
                {"MERGE"},
                "sql.merge() expects MERGE statement, got {detected}. "
                "Use sql.{detected_lower}() if a dedicated builder exists.",
            )
            return self._populate_builder_from_sql(builder, exp.Merge, parsed_expr)

        return Merge(table_or_sql, dialect=builder_dialect) if table_or_sql else Merge(dialect=builder_dialect)

    def values(
        self,
        rows: "Sequence[Sequence[Any] | Mapping[str, Any]]",
        *,
        alias: str | None = None,
        columns: "Sequence[str] | None" = None,
        dialect: DialectType = None,
    ) -> Values:
        """Create a VALUES builder for bulk rows.

        Args:
            rows: Sequence of row tuples/lists or mappings.
            alias: Optional table alias for the VALUES clause.
            columns: Optional column names for the table alias.
            dialect: Optional SQL dialect override.

        Returns:
            Values builder instance.
        """
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        return Values(rows, alias=alias, columns=columns, dialect=builder_dialect)

    def explain(
        self,
        statement: "str | exp.Expr | SQL | SQLBuilderProtocol",
        *,
        analyze: bool = False,
        verbose: bool = False,
        format: "ExplainFormat | str | None" = None,
        dialect: DialectType = None,
    ) -> "Explain":
        """Create an EXPLAIN builder for a SQL statement.

        Wraps any SQL statement in an EXPLAIN clause with dialect-aware
        syntax generation.

        Args:
            statement: SQL statement to explain (string, expression, SQL object, or builder)
            analyze: Execute the statement and show actual runtime statistics
            verbose: Show additional information
            format: Output format (TEXT, JSON, XML, YAML, TREE, TRADITIONAL)
            dialect: Optional SQL dialect override

        Returns:
            Explain builder for further configuration
        """
        builder_dialect = _resolve_dialect(dialect, self.dialect)

        fmt = None
        if format is not None:
            fmt = ExplainFormat(format.lower()) if isinstance(format, str) else format

        options = ExplainOptions(analyze=analyze, verbose=verbose, format=fmt)

        return Explain(statement, dialect=builder_dialect, options=options)

    def upsert(self, table: str, dialect: DialectType = None) -> "Merge | Insert":
        """Create an upsert builder (MERGE or INSERT ON CONFLICT).

        Automatically selects the appropriate builder based on database dialect:
            - PostgreSQL 15+, Oracle, BigQuery, Db2: Returns MERGE builder
            - SQLite, DuckDB, MySQL: Returns INSERT builder with ON CONFLICT support

        Args:
            table: Target table name
            dialect: Optional SQL dialect (uses factory default if not provided)

        Returns:
            MERGE builder for supported databases, INSERT builder otherwise
        """
        builder_dialect = _resolve_dialect(dialect, self.dialect)
        dialect_str = str(builder_dialect).lower() if builder_dialect else None

        merge_supported = {"postgres", "postgresql", "oracle", "bigquery", "db2", "teradata", "vantage"}

        if dialect_str in merge_supported:
            return self.merge(table, dialect=builder_dialect)

        return self.insert(table, dialect=builder_dialect)

    def create_table(self, table_name: str, dialect: DialectType = None) -> "CreateTable":
        """Create a CREATE TABLE builder.

        Args:
            table_name: Name of the table to create
            dialect: Optional SQL dialect

        Returns:
            CreateTable builder instance
        """
        return cast(
            "CreateTable", _ddl_module().CreateTable(table_name, dialect=_resolve_dialect(dialect, self.dialect))
        )

    def create_table_as_select(self, dialect: DialectType = None) -> "CreateTableAsSelect":
        """Create a CREATE TABLE AS SELECT builder.

        Args:
            dialect: Optional SQL dialect

        Returns:
            CreateTableAsSelect builder instance
        """
        return cast(
            "CreateTableAsSelect", _ddl_module().CreateTableAsSelect(dialect=_resolve_dialect(dialect, self.dialect))
        )

    def create_view(self, view_name: str, dialect: DialectType = None) -> "CreateView":
        """Create a CREATE VIEW builder.

        Args:
            view_name: Name of the view to create
            dialect: Optional SQL dialect

        Returns:
            CreateView builder instance
        """
        return cast("CreateView", _ddl_module().CreateView(view_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def create_materialized_view(self, view_name: str, dialect: DialectType = None) -> "CreateMaterializedView":
        """Create a CREATE MATERIALIZED VIEW builder.

        Args:
            view_name: Name of the materialized view to create
            dialect: Optional SQL dialect

        Returns:
            CreateMaterializedView builder instance
        """
        return cast(
            "CreateMaterializedView",
            _ddl_module().CreateMaterializedView(view_name, dialect=_resolve_dialect(dialect, self.dialect)),
        )

    def create_index(self, index_name: str, dialect: DialectType = None) -> "CreateIndex":
        """Create a CREATE INDEX builder.

        Args:
            index_name: Name of the index to create
            dialect: Optional SQL dialect

        Returns:
            CreateIndex builder instance
        """
        return cast(
            "CreateIndex", _ddl_module().CreateIndex(index_name, dialect=_resolve_dialect(dialect, self.dialect))
        )

    def create_schema(self, schema_name: str, dialect: DialectType = None) -> "CreateSchema":
        """Create a CREATE SCHEMA builder.

        Args:
            schema_name: Name of the schema to create
            dialect: Optional SQL dialect

        Returns:
            CreateSchema builder instance
        """
        return cast(
            "CreateSchema", _ddl_module().CreateSchema(schema_name, dialect=_resolve_dialect(dialect, self.dialect))
        )

    def create_sequence(
        self,
        sequence_name: str,
        dialect: DialectType = None,
        *,
        schema: str | None = None,
        if_not_exists: bool = False,
        start_with: int | None = None,
        increment_by: int | None = None,
        min_value: int | None = None,
        max_value: int | None = None,
        cycle: bool = False,
        cache: int | None = None,
    ) -> "CreateSequence":
        """Create a CREATE SEQUENCE builder.

        Args:
            sequence_name: Name of the sequence to create
            dialect: Optional SQL dialect
            schema: Optional schema name
            if_not_exists: Whether to include IF NOT EXISTS
            start_with: Optional initial value
            increment_by: Optional step increment
            min_value: Optional minimum sequence value
            max_value: Optional maximum sequence value
            cycle: Whether the sequence cycles
            cache: Optional sequence cache size

        Returns:
            CreateSequence builder instance
        """
        return cast(
            "CreateSequence",
            _ddl_module().CreateSequence(
                sequence_name,
                schema=schema,
                if_not_exists=if_not_exists,
                start_with=start_with,
                increment_by=increment_by,
                min_value=min_value,
                max_value=max_value,
                cycle=cycle,
                cache=cache,
                dialect=_resolve_dialect(dialect, self.dialect),
            ),
        )

    def drop_table(self, table_name: str, dialect: DialectType = None) -> "DropTable":
        """Create a DROP TABLE builder.

        Args:
            table_name: Name of the table to drop
            dialect: Optional SQL dialect

        Returns:
            DropTable builder instance
        """
        return cast("DropTable", _ddl_module().DropTable(table_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def drop_view(self, view_name: str, dialect: DialectType = None) -> "DropView":
        """Create a DROP VIEW builder.

        Args:
            view_name: Name of the view to drop
            dialect: Optional SQL dialect

        Returns:
            DropView builder instance
        """
        return cast("DropView", _ddl_module().DropView(view_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def drop_materialized_view(self, view_name: str, dialect: DialectType = None) -> "DropMaterializedView":
        """Create a DROP MATERIALIZED VIEW builder.

        Args:
            view_name: Name of the materialized view to drop
            dialect: Optional SQL dialect

        Returns:
            DropMaterializedView builder instance
        """
        return cast(
            "DropMaterializedView",
            _ddl_module().DropMaterializedView(view_name, dialect=_resolve_dialect(dialect, self.dialect)),
        )

    def drop_index(self, index_name: str, dialect: DialectType = None) -> "DropIndex":
        """Create a DROP INDEX builder.

        Args:
            index_name: Name of the index to drop
            dialect: Optional SQL dialect

        Returns:
            DropIndex builder instance
        """
        return cast("DropIndex", _ddl_module().DropIndex(index_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def drop_schema(self, schema_name: str, dialect: DialectType = None) -> "DropSchema":
        """Create a DROP SCHEMA builder.

        Args:
            schema_name: Name of the schema to drop
            dialect: Optional SQL dialect

        Returns:
            DropSchema builder instance
        """
        return cast(
            "DropSchema", _ddl_module().DropSchema(schema_name, dialect=_resolve_dialect(dialect, self.dialect))
        )

    def drop_sequence(
        self,
        sequence_name: str,
        dialect: DialectType = None,
        *,
        schema: str | None = None,
        if_exists: bool = False,
        cascade: bool = False,
    ) -> "DropSequence":
        """Create a DROP SEQUENCE builder.

        Args:
            sequence_name: Name of the sequence to drop
            dialect: Optional SQL dialect
            schema: Optional schema name
            if_exists: Whether to include IF EXISTS
            cascade: Whether to include CASCADE

        Returns:
            DropSequence builder instance
        """
        return cast(
            "DropSequence",
            _ddl_module().DropSequence(
                sequence_name,
                schema=schema,
                if_exists=if_exists,
                cascade=cascade,
                dialect=_resolve_dialect(dialect, self.dialect),
            ),
        )

    def alter_table(self, table_name: str, dialect: DialectType = None) -> "AlterTable":
        """Create an ALTER TABLE builder.

        Args:
            table_name: Name of the table to alter
            dialect: Optional SQL dialect

        Returns:
            AlterTable builder instance
        """
        return cast("AlterTable", _ddl_module().AlterTable(table_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def rename_table(self, old_name: str, dialect: DialectType = None) -> "RenameTable":
        """Create a RENAME TABLE builder.

        Args:
            old_name: Current name of the table
            dialect: Optional SQL dialect

        Returns:
            RenameTable builder instance
        """
        return cast("RenameTable", _ddl_module().RenameTable(old_name, dialect=_resolve_dialect(dialect, self.dialect)))

    def comment_on(self, dialect: DialectType = None) -> "CommentOn":
        """Create a COMMENT ON builder.

        Args:
            dialect: Optional SQL dialect

        Returns:
            CommentOn builder instance
        """
        return cast("CommentOn", _ddl_module().CommentOn(dialect=_resolve_dialect(dialect, self.dialect)))

    def copy_from(
        self,
        table: str,
        source: str,
        *,
        columns: "Sequence[str] | None" = None,
        options: "Mapping[str, Any] | None" = None,
        dialect: DialectType | None = None,
    ) -> SQL:
        """Build a COPY ... FROM statement."""

        effective_dialect = _resolve_dialect(dialect, self.dialect)
        return build_copy_from_statement(table, source, columns=columns, options=options, dialect=effective_dialect)

    def copy_to(
        self,
        table: str,
        target: str,
        *,
        columns: "Sequence[str] | None" = None,
        options: "Mapping[str, Any] | None" = None,
        dialect: DialectType | None = None,
    ) -> SQL:
        """Build a COPY ... TO statement."""

        effective_dialect = _resolve_dialect(dialect, self.dialect)
        return build_copy_to_statement(table, target, columns=columns, options=options, dialect=effective_dialect)

    def copy(
        self,
        table: str,
        *,
        source: str | None = None,
        target: str | None = None,
        columns: "Sequence[str] | None" = None,
        options: "Mapping[str, Any] | None" = None,
        dialect: DialectType | None = None,
    ) -> SQL:
        """Build a COPY statement, inferring direction from provided arguments."""

        if (source is None and target is None) or (source is not None and target is not None):
            msg = "Provide either 'source' or 'target' (but not both) to sql.copy()."
            raise SQLBuilderError(msg)

        if source is not None:
            return self.copy_from(table, source, columns=columns, options=options, dialect=dialect)

        target_value = cast("str", target)
        return self.copy_to(table, target_value, columns=columns, options=options, dialect=dialect)

    def column(self, name: str, table: str | None = None) -> Column:
        """Create a column reference.

        Args:
            name: Column name.
            table: Optional table name.

        Returns:
            Column object that supports method chaining and operator overloading.
        """
        return Column(name, table)

    def col(self, name: str, table: str | None = None) -> Column:
        """Create a column reference (alias for :meth:`column`).

        Args:
            name: Column name.
            table: Optional table name.

        Returns:
            Column object that supports method chaining and operator overloading.
        """
        return Column(name, table)

    def func(self, name: str, *args: Any, dialect: DialectType | None = None) -> FunctionColumn:
        """Create a SQL function expression for scalar or table-valued function calls.

        Python primitives in ``args`` are converted to SQL literals, while builder
        column/expression objects and SQLGlot nodes are unwrapped as SQL expressions.

        Args:
            name: SQL function name.
            *args: Function arguments (Python literals, Column, FunctionColumn, ExpressionWrapper, or SQLGlot nodes).
            dialect: Optional SQL dialect for function resolution.

        Returns:
            FunctionColumn wrapping the SQLGlot function expression.

        Raises:
            SQLBuilderError: If ``name`` is not a non-empty string or an argument cannot be converted.
        """
        if not isinstance(name, str) or not name.strip():
            msg = "Function name must be a non-empty string."
            raise SQLBuilderError(msg)

        resolved_dialect = _normalize_dialect(_resolve_dialect(dialect, self.dialect))
        converted_args: list[exp.Expr] = []
        merged_params: dict[str, Any] = {}
        for arg in args:
            if isinstance(arg, SQL):
                named_params = sql_named_parameters(arg)
                sql_expr = extract_sql_object_expression(
                    arg,
                    parse_sql=lambda sql_text: (
                        exp.maybe_parse(sql_text, dialect=resolved_dialect) or exp.convert(sql_text)
                    ),
                )
                if named_params:
                    rename_map: dict[str, str] = {}
                    for param_name, param_value in named_params.items():
                        target_name = param_name
                        if target_name in merged_params:
                            suffix = 1
                            while f"{param_name}_{suffix}" in merged_params:
                                suffix += 1
                            target_name = f"{param_name}_{suffix}"
                            rename_map[param_name] = target_name
                        merged_params[target_name] = param_value
                    if rename_map:
                        sql_expr = sql_expr.transform(_PlaceholderReplacer(rename_map), copy=False)
                converted_args.append(sql_expr)
            elif isinstance(arg, Case):
                converted_args.append(convert_column_value(arg.expression))
            else:
                converted_args.append(convert_column_value(arg))

        func_expr: exp.Expr = exp.func(name.strip(), *converted_args, dialect=resolved_dialect)
        if merged_params:
            func_expr = register_subquery_fragment(func_expr, merged_params)
        return FunctionColumn(func_expr)

    @staticmethod
    def var(name: str) -> FunctionColumn:
        """Create an unquoted SQL variable or keyword expression (such as DEFAULT or CURRENT_TIMESTAMP).

        Args:
            name: SQL keyword or variable token.

        Returns:
            FunctionColumn wrapping ``exp.var(name)``.

        Raises:
            SQLBuilderError: If ``name`` is not a non-empty string.
        """
        if not isinstance(name, str) or not name.strip():
            msg = "Variable name must be a non-empty string."
            raise SQLBuilderError(msg)
        return FunctionColumn(exp.var(name.strip()))

    @staticmethod
    def raw(sql_fragment: str, **parameters: Any) -> "exp.Expr | SQL":
        """Create a raw SQL expression from a string fragment with optional parameters.

        Args:
            sql_fragment: Raw SQL string to parse into an expression.
            **parameters: Named parameters for parameter binding.

        Returns:
            SQLGlot expression from the parsed SQL fragment (if no parameters).
            SQL statement object (if parameters provided).

        Raises:
            SQLBuilderError: If the SQL fragment cannot be parsed.
        """
        if not parameters:
            try:
                parsed: exp.Expr = exp.maybe_parse(sql_fragment)
            except Exception as e:
                msg = f"Failed to parse raw SQL fragment '{sql_fragment}': {e}"
                raise with_cause(SQLBuilderError(msg), e) from e
            return parsed

        return SQL(sql_fragment, parameters)

    def count(self, column: ColumnLike = "*", distinct: bool = False) -> AggregateExpression:
        """Create a COUNT expression.

        Args:
            column: Column to count (default "*").
            distinct: Whether to use COUNT DISTINCT.

        Returns:
            COUNT expression.
        """
        if isinstance(column, str) and column == "*":
            if distinct:
                msg = "COUNT(DISTINCT *) is not valid SQL; pass a column to count distinct values."
                raise SQLBuilderError(msg)
            expr = exp.Count(this=exp.Star())
        else:
            col_expr = extract_expression(column)
            expr = exp.Count(this=exp.Distinct(expressions=[col_expr])) if distinct else exp.Count(this=col_expr)
        return AggregateExpression(expr)

    def count_distinct(self, column: ColumnLike) -> AggregateExpression:
        """Create a COUNT(DISTINCT column) expression.

        Args:
            column: Column to count distinct values.

        Returns:
            COUNT DISTINCT expression.
        """
        return self.count(column, distinct=True)

    def count_over(
        self,
        column: ColumnLike = "*",
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a COUNT() OVER() window function for inline total counts.

        This is particularly useful for pagination queries where you want to get
        the total count in the same query as the paginated results.

        Args:
            column: Column to count (default "*" for COUNT(*)).
            partition_by: Optional columns to partition by.
            order_by: Optional columns to order by.

        Returns:
            COUNT() OVER() window function expression.
        """
        if isinstance(column, str) and column == "*":
            count_expr = exp.Count(this=exp.Star())
        else:
            col_expr = extract_expression(column)
            count_expr = exp.Count(this=col_expr)

        over_args: dict[str, Any] = {}
        normalized_partition = _normalize_partition_by(partition_by)
        if normalized_partition is not None:
            over_args["partition_by"] = normalized_partition
        normalized_order = _normalize_order_by(order_by)
        if normalized_order is not None:
            over_args["order"] = normalized_order

        return FunctionExpression(exp.Window(this=count_expr, **over_args))

    def sum_over(
        self,
        column: ColumnLike,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a SUM() OVER() window function.

        Args:
            column: Column to sum.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            SUM() OVER() window function expression.
        """
        col_expr = extract_expression(column)
        return self._create_window_function("SUM", [col_expr], partition_by, order_by)

    def avg_over(
        self,
        column: ColumnLike,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create an AVG() OVER() window function.

        Args:
            column: Column to average.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            AVG() OVER() window function expression.
        """
        col_expr = extract_expression(column)
        return self._create_window_function("AVG", [col_expr], partition_by, order_by)

    def max_over(
        self,
        column: ColumnLike,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a MAX() OVER() window function.

        Args:
            column: Column to find maximum.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            MAX() OVER() window function expression.
        """
        col_expr = extract_expression(column)
        return self._create_window_function("MAX", [col_expr], partition_by, order_by)

    def min_over(
        self,
        column: ColumnLike,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a MIN() OVER() window function.

        Args:
            column: Column to find minimum.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            MIN() OVER() window function expression.
        """
        col_expr = extract_expression(column)
        return self._create_window_function("MIN", [col_expr], partition_by, order_by)

    @staticmethod
    def sum(column: ColumnLike, distinct: bool = False) -> AggregateExpression:
        """Create a SUM expression.

        Args:
            column: Column to sum.
            distinct: Whether to use SUM DISTINCT.

        Returns:
            SUM expression.
        """
        col_expr = extract_expression(column)
        if distinct:
            return AggregateExpression(exp.Sum(this=exp.Distinct(expressions=[col_expr])))
        return AggregateExpression(exp.Sum(this=col_expr))

    @staticmethod
    def avg(column: ColumnLike) -> AggregateExpression:
        """Create an AVG expression.

        Args:
            column: Column to average.

        Returns:
            AVG expression.
        """
        col_expr = extract_expression(column)
        return AggregateExpression(exp.Avg(this=col_expr))

    @staticmethod
    def max(column: ColumnLike) -> AggregateExpression:
        """Create a MAX expression.

        Args:
            column: Column to find maximum.

        Returns:
            MAX expression.
        """
        col_expr = extract_expression(column)
        return AggregateExpression(exp.Max(this=col_expr))

    @staticmethod
    def min(column: ColumnLike) -> AggregateExpression:
        """Create a MIN expression.

        Args:
            column: Column to find minimum.

        Returns:
            MIN expression.
        """
        col_expr = extract_expression(column)
        return AggregateExpression(exp.Min(this=col_expr))

    @staticmethod
    def rollup(*columns: str | exp.Expr) -> FunctionExpression:
        """Create a ROLLUP expression for GROUP BY clauses.

        Args:
            *columns: Columns to include in the rollup.

        Returns:
            ROLLUP expression.
        """
        return FunctionExpression(_rollup_expression(*columns))

    @staticmethod
    def cube(*columns: str | exp.Expr) -> FunctionExpression:
        """Create a CUBE expression for GROUP BY clauses.

        Args:
            *columns: Columns to include in the cube.

        Returns:
            CUBE expression.
        """
        return FunctionExpression(_cube_expression(*columns))

    @staticmethod
    def grouping_sets(*column_sets: tuple[str, ...] | list[str]) -> FunctionExpression:
        """Create a GROUPING SETS expression for GROUP BY clauses.

        Args:
            *column_sets: Sets of columns to group by.

        Returns:
            GROUPING SETS expression.

        Raises:
            SQLBuilderError: If a grouping set is not a tuple or list.
        """
        return FunctionExpression(_grouping_sets_expression(*column_sets))

    @staticmethod
    def any(values: list[Any] | exp.Expr | str) -> FunctionExpression:
        """Create an ANY expression for use with comparison operators.

        Args:
            values: Values, expression, or subquery for the ANY clause.

        Returns:
            ANY expression.
        """
        if isinstance(values, list):
            literals = [SQLFactory.to_literal(v).expression for v in values]
            return FunctionExpression(exp.Any(this=exp.Paren(this=exp.Array(expressions=literals))))
        if isinstance(values, str):
            parsed: exp.Expr = exp.maybe_parse(values)
            return FunctionExpression(exp.Any(this=parsed))
        return FunctionExpression(exp.Any(this=values))

    @staticmethod
    def not_any_(column: "str | Column | exp.Expr", values: Any) -> ColumnExpression:
        """Create a ``NOT (column = ANY(...))`` condition.

        ``column <> ANY(...)`` is true whenever any element differs, so the negation
        wraps the ``= ANY`` comparison. The result matches ``Column.not_any_`` and
        ``NotAnyCollectionFilter`` and renders as ``column <> ALL (...)`` on optimizing
        dialects such as PostgreSQL.

        Args:
            column: Column name (``"status"`` or ``"t.status"``), ``Column``, or expression.
            values: Iterable of values bound as parameters, or a subquery given as a
                query builder or sqlglot expression. Parameters bound by a
                subquery builder are merged into the outer query. Subqueries stay
                parenthesized so the optimizer keeps ``<> ALL (subquery)`` instead of
                rewriting it into an anti-join, which would change the result when the
                subquery returns ``NULL``.

        Returns:
            Condition usable with ``.where()``, ``.having()``, ``&``, ``|``, and ``~``.

        Raises:
            SQLBuilderError: If ``values`` is neither an iterable of values nor a query object.
        """
        left = column.sqlglot_expression if isinstance(column, Column) else parse_column_expression(column)
        any_expression: exp.Expr
        if isinstance(values, (exp.Expr, QueryBuilder, SQL, BuiltQuery)):
            any_expression = SubqueryBuilder("any")(values)
            any_expression.set("this", exp.paren(any_expression.this, copy=False))
        elif isinstance(values, Iterable) and not isinstance(values, (str, bytes, bytearray, Mapping)):
            converted = [convert_column_value(value) for value in values]
            any_expression = exp.Any(this=exp.Paren(this=exp.Array(expressions=converted)))
        else:
            msg = "sql.not_any_() takes an iterable of values, or a query builder for a subquery"
            raise SQLBuilderError(msg)
        return ColumnExpression(exp.Not(this=exp.EQ(this=left, expression=any_expression)))

    @staticmethod
    def concat(*expressions: str | exp.Expr) -> StringExpression:
        """Create a CONCAT expression.

        Args:
            *expressions: Expressions to concatenate.

        Returns:
            CONCAT expression.
        """
        exprs = [_coerce_column(expr) for expr in expressions]
        return StringExpression(exp.Concat(expressions=exprs))

    @staticmethod
    def upper(column: ColumnLike) -> StringExpression:
        """Create an UPPER expression.

        Args:
            column: Column to convert to uppercase.

        Returns:
            UPPER expression.
        """
        col_expr = extract_expression(column)
        return StringExpression(exp.Upper(this=col_expr))

    @staticmethod
    def lower(column: ColumnLike) -> StringExpression:
        """Create a LOWER expression.

        Args:
            column: Column to convert to lowercase.

        Returns:
            LOWER expression.
        """
        col_expr = extract_expression(column)
        return StringExpression(exp.Lower(this=col_expr))

    @staticmethod
    def length(column: ColumnLike) -> StringExpression:
        """Create a LENGTH expression.

        Args:
            column: Column to get length of.

        Returns:
            LENGTH expression.
        """
        col_expr = extract_expression(column)
        return StringExpression(exp.Length(this=col_expr))

    @staticmethod
    def round(column: ColumnLike, decimals: object = 0) -> MathExpression:
        """Create a ROUND expression.

        Args:
            column: Column to round.
            decimals: Number of decimal places.

        Returns:
            ROUND expression.
        """
        col_expr = extract_expression(column)
        coerced_decimals = _coerce_numeric_argument(decimals, name="decimals")
        if coerced_decimals == 0:
            return MathExpression(exp.Round(this=col_expr))
        return MathExpression(exp.Round(this=col_expr, decimals=exp.Literal.number(coerced_decimals)))

    @staticmethod
    def to_literal(value: Any) -> FunctionExpression:
        """Convert a Python value to a SQLGlot literal expression.

        Uses SQLGlot's built-in exp.convert() function for literal creation.
        Handles all Python primitive types:
            - None -> exp.Null (renders as NULL)
            - bool -> exp.Boolean (renders as TRUE/FALSE or 1/0 based on dialect)
            - int/float -> exp.Literal with is_number=True
            - str -> exp.Literal with is_string=True
            - exp.Expr -> returned as-is (passthrough)

        Args:
            value: Python value or SQLGlot expression to convert.

        Returns:
            SQLGlot expression representing the literal value.
        """
        if isinstance(value, exp.Expr):
            return FunctionExpression(value)
        return FunctionExpression(exp.convert(value))

    @staticmethod
    def decode(column: ColumnLike, *args: str | exp.Expr | Any) -> FunctionExpression:
        """Create a DECODE expression (Oracle-style conditional logic).

        DECODE compares column to each search value and returns the corresponding result.
        If no match is found, returns the default value (if provided) or NULL.

        Args:
            column: Column to compare.
            *args: Alternating search values and results (`search1, result1, ...`), with optional default at the end.

        Raises:
            ValueError: If fewer than two search/result pairs are provided.

        Returns:
            CASE expression equivalent to DECODE.
        """
        col_expr = extract_expression(column)

        if len(args) < MIN_DECODE_ARGS:
            msg = "DECODE requires at least one search/result pair"
            raise ValueError(msg)

        conditions = []
        default = None
        paired_args = args
        if len(args) % 2 == 1:
            default = to_expression(args[-1])
            paired_args = args[:-1]

        for i in range(0, len(paired_args), 2):
            search_val = paired_args[i]
            result_val = paired_args[i + 1]

            search_expr = to_expression(search_val)
            result_expr = to_expression(result_val)

            condition = exp.EQ(this=col_expr, expression=search_expr)
            conditions.append(exp.If(this=condition, true=result_expr))

        return FunctionExpression(exp.Case(ifs=conditions, default=default))

    @staticmethod
    def cast(column: ColumnLike, data_type: str) -> ConversionExpression:
        """Create a CAST expression for type conversion.

        Args:
            column: Column or expression to cast.
            data_type: Target data type.

        Returns:
            CAST expression.
        """
        col_expr = extract_expression(column)
        return ConversionExpression(exp.Cast(this=col_expr, to=exp.DataType.build(data_type)))

    @staticmethod
    def coalesce(*expressions: str | exp.Expr) -> ConversionExpression:
        """Create a COALESCE expression.

        Args:
            *expressions: Expressions to coalesce.

        Returns:
            COALESCE expression.
        """
        exprs = [_coerce_column(expr) for expr in expressions]
        return ConversionExpression(
            exp.Coalesce(this=exprs[0], expressions=exprs[1:]) if exprs else exp.Coalesce(this=exp.Var(this=""))
        )

    @staticmethod
    def nvl(column: ColumnLike, substitute_value: str | exp.Expr | Any) -> ConversionExpression:
        """Create an NVL (Oracle-style) expression using COALESCE.

        Args:
            column: Column to check for NULL.
            substitute_value: Value to use if column is NULL.

        Returns:
            COALESCE expression equivalent to NVL.
        """
        col_expr = extract_expression(column)
        sub_expr = to_expression(substitute_value)
        return ConversionExpression(exp.Coalesce(this=col_expr, expressions=[sub_expr]))

    @staticmethod
    def nvl2(
        column: ColumnLike, value_if_not_null: str | exp.Expr | Any, value_if_null: str | exp.Expr | Any
    ) -> ConversionExpression:
        """Create an NVL2 (Oracle-style) expression using CASE.

        NVL2 returns value_if_not_null if column is not NULL,
        otherwise returns value_if_null.

        Args:
            column: Column to check for NULL.
            value_if_not_null: Value to use if column is NOT NULL.
            value_if_null: Value to use if column is NULL.

        Returns:
            CASE expression equivalent to NVL2.
        """
        col_expr = extract_expression(column)
        not_null_expr = to_expression(value_if_not_null)
        null_expr = to_expression(value_if_null)

        is_null = exp.Is(this=col_expr, expression=exp.Null())
        condition = exp.Not(this=is_null)
        when_clause = exp.If(this=condition, true=not_null_expr)

        return ConversionExpression(exp.Case(ifs=[when_clause], default=null_expr))

    @staticmethod
    def bulk_insert(table_name: str, column_count: int, placeholder_style: str = "?") -> FunctionExpression:
        """Create bulk INSERT expression for executemany operations.

        For bulk loading operations like CSV ingestion where
        an INSERT expression with placeholders for executemany() is needed.

        Args:
            table_name: Name of the table to insert into
            column_count: Number of columns (for placeholder generation)
            placeholder_style: Positional placeholder style: ``"?"`` (qmark), ``"%s"`` (format),
                ``":1"`` (Oracle numeric), or ``"$1"`` (PostgreSQL numeric). Numeric styles
                number the placeholders from 1.

        Returns:
            INSERT expression with placeholders for bulk operations

        Raises:
            SQLBuilderError: If ``column_count``, ``table_name``, or ``placeholder_style`` is invalid.
        """
        if isinstance(column_count, bool) or not isinstance(column_count, int) or column_count < 1:
            msg = f"column_count must be a positive integer, got {column_count!r}"
            raise SQLBuilderError(msg)
        table_expr = _parse_table_reference(table_name)
        if table_expr.args.get("alias") is not None:
            msg = f"Invalid table reference {table_name!r}: bulk_insert does not support table aliases."
            raise SQLBuilderError(msg)
        if not isinstance(placeholder_style, str):
            msg = f"Unsupported placeholder_style for bulk_insert: {placeholder_style!r}"
            raise SQLBuilderError(msg)
        placeholders: list[exp.Expr]
        if placeholder_style == "?":
            placeholders = [exp.Placeholder() for _ in range(column_count)]
        elif placeholder_style == "%s":
            placeholders = [exp.Var(this="%s") for _ in range(column_count)]
        elif (
            placeholder_style[:1] in {":", "$"} and placeholder_style[1:].isdigit() and int(placeholder_style[1:]) >= 1
        ):
            prefix = placeholder_style[0]
            placeholders = [exp.Var(this=f"{prefix}{index}") for index in range(1, column_count + 1)]
        else:
            msg = f"Unsupported placeholder_style for bulk_insert: {placeholder_style!r}"
            raise SQLBuilderError(msg)
        return FunctionExpression(
            exp.Insert(this=table_expr, expression=exp.Values(expressions=[exp.Tuple(expressions=placeholders)]))
        )

    def truncate(self, table_name: str, dialect: DialectType = None) -> "Truncate":
        """Create a TRUNCATE TABLE builder.

        Args:
            table_name: Name of the table to truncate
            dialect: Optional SQL dialect

        Returns:
            TruncateTable builder instance
        """
        return cast("Truncate", _ddl_module().Truncate(table_name, dialect=_resolve_dialect(dialect, self.dialect)))

    @staticmethod
    def case() -> "Case":
        """Create a CASE expression builder.

        Returns:
            CaseExpressionBuilder for building CASE expressions.
        """
        return Case()

    def row_number(
        self, partition_by: str | list[str] | exp.Expr | None = None, order_by: "OrderBySpec | None" = None
    ) -> FunctionExpression:
        """Create a ROW_NUMBER() window function.

        Args:
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            ROW_NUMBER window function expression.
        """
        return self._create_window_function("ROW_NUMBER", [], partition_by, order_by)

    def rank(
        self, partition_by: str | list[str] | exp.Expr | None = None, order_by: "OrderBySpec | None" = None
    ) -> FunctionExpression:
        """Create a RANK() window function.

        Args:
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            RANK window function expression.
        """
        return self._create_window_function("RANK", [], partition_by, order_by)

    def dense_rank(
        self, partition_by: str | list[str] | exp.Expr | None = None, order_by: "OrderBySpec | None" = None
    ) -> FunctionExpression:
        """Create a DENSE_RANK() window function.

        Args:
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            DENSE_RANK window function expression.
        """
        return self._create_window_function("DENSE_RANK", [], partition_by, order_by)

    def lag(
        self,
        column: ColumnLike,
        offset: object = 1,
        default: Any = None,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a LAG() window function.

        LAG accesses data from a previous row in the same result set without using a self-join.

        Args:
            column: The column to get the lagged value from.
            offset: Number of rows to look back (default 1).
            default: Value to return when there is no row at the offset.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            LAG window function expression.
        """
        col_expr = extract_expression(column)
        coerced_offset = _coerce_numeric_argument(offset, name="offset")
        func_args: list[exp.Expr] = [col_expr, exp.Literal.number(coerced_offset)]
        if default is not None:
            func_args.append(exp.convert(default))
        return self._create_window_function("LAG", func_args, partition_by, order_by)

    def lead(
        self,
        column: ColumnLike,
        offset: object = 1,
        default: Any = None,
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Create a LEAD() window function.

        LEAD accesses data from a subsequent row in the same result set without using a self-join.

        Args:
            column: The column to get the lead value from.
            offset: Number of rows to look forward (default 1).
            default: Value to return when there is no row at the offset.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            LEAD window function expression.
        """
        col_expr = extract_expression(column)
        coerced_offset = _coerce_numeric_argument(offset, name="offset")
        func_args: list[exp.Expr] = [col_expr, exp.Literal.number(coerced_offset)]
        if default is not None:
            func_args.append(exp.convert(default))
        return self._create_window_function("LEAD", func_args, partition_by, order_by)

    @staticmethod
    def _detect_type_from_expression(parsed_expr: exp.Expr) -> str:
        if parsed_expr.key:
            return parsed_expr.key.upper()
        command_type = type(parsed_expr).__name__.upper()
        if command_type == "COMMAND" and parsed_expr.this:
            return str(parsed_expr.this).upper()
        return command_type

    @staticmethod
    def _parse_sql_expression(sql: str, dialect: DialectType | None) -> "exp.Expr | None":
        try:
            return sqlglot.parse_one(sql, read=_normalize_dialect(dialect))
        except SQLGlotParseError:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "Failed to parse SQL for type detection",
                    extra={"sql_length": len(sql), "sql_hash": _fingerprint_sql(sql)},
                )
        except (ValueError, TypeError, AttributeError):
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "Unexpected error during SQL type detection",
                    exc_info=True,
                    extra={"sql_length": len(sql), "sql_hash": _fingerprint_sql(sql)},
                )
        return None

    @staticmethod
    def _looks_like_sql(candidate: str) -> bool:
        """Determine if a string looks like SQL.

        Args:
            candidate: String to check

        Returns:
            True if the string appears to be SQL
        """
        if not candidate or len(candidate.strip()) < MIN_SQL_LIKE_STRING_LENGTH:
            return False

        candidate_upper = candidate.strip().upper()

        first_word = _FIRST_WORD_RE.match(candidate_upper)
        if first_word is not None and first_word.group() in SQL_STARTERS:
            return " " in candidate

        return False

    def _populate_builder_from_sql(
        self, builder: BuilderT, expected_type: type[exp.Expr], parsed_expr: exp.Expr
    ) -> BuilderT:
        """Populate a builder from a parsed SQL statement."""
        builder_name = expected_type.__name__.lower()
        try:
            if expected_type is exp.Select and isinstance(parsed_expr, exp.With):
                base_expression = parsed_expr.this
                if isinstance(builder, Select) and isinstance(base_expression, exp.Select):
                    builder.set_expression(base_expression)
                    builder.load_ctes(list(parsed_expr.expressions))
                    return builder

            if isinstance(parsed_expr, expected_type):
                builder.set_expression(parsed_expr)
                return builder

            if expected_type is exp.Insert and isinstance(parsed_expr, exp.Select):
                logger.debug(
                    "Detected SELECT statement for INSERT; builder requires explicit target table",
                    extra={"builder": "insert"},
                )
                return builder

            logger.debug(
                "Cannot create %s from parsed statement type",
                builder_name.upper(),
                extra={"builder": builder_name, "parsed_type": type(parsed_expr).__name__},
            )

        except Exception:
            logger.debug(
                "Failed to parse %s SQL; falling back to traditional mode",
                builder_name.upper(),
                exc_info=True,
                extra={"builder": builder_name},
            )
        return builder

    def _detect_or_raise(
        self, sql_string: str, dialect: DialectType, expected_types: set[str], error_message: str
    ) -> exp.Expr:
        parsed_expr = self._parse_sql_expression(sql_string, dialect)
        detected = "COMMAND" if parsed_expr is None else self._detect_type_from_expression(parsed_expr)
        if parsed_expr is None or detected not in expected_types:
            raise SQLBuilderError(error_message.format(detected=detected, detected_lower=detected.lower()))
        return parsed_expr

    @staticmethod
    def _create_window_function(
        func_name: str,
        func_args: list[exp.Expr],
        partition_by: str | list[str] | exp.Expr | None = None,
        order_by: "OrderBySpec | None" = None,
    ) -> FunctionExpression:
        """Helper to create window function expressions.

        Args:
            func_name: Name of the window function.
            func_args: Arguments to the function.
            partition_by: Columns to partition by.
            order_by: Columns to order by.

        Returns:
            Window function expression.
        """
        func_expr = exp.Anonymous(this=func_name, expressions=func_args)

        over_args: dict[str, Any] = {}

        normalized_partition = _normalize_partition_by(partition_by)
        if normalized_partition is not None:
            over_args["partition_by"] = normalized_partition
        normalized_order = _normalize_order_by(order_by)
        if normalized_order is not None:
            over_args["order"] = normalized_order

        return FunctionExpression(exp.Window(this=func_expr, **over_args))


def _coerce_numeric_argument(value: Any, *, name: str) -> int | float:
    """Validate and coerce a numeric builder argument to int or finite float.

    Raises:
        SQLBuilderError: If ``value`` is a bool, non-numeric, or non-finite.
    """
    if isinstance(value, bool):
        msg = f"{name} must be a numeric value, got bool"
        raise SQLBuilderError(msg)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            msg = f"{name} must be a finite numeric value, got {value!r}"
            raise SQLBuilderError(msg)
        return float(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            msg = f"{name} must be a numeric value, got {value!r}"
            raise SQLBuilderError(msg)
        try:
            return int(stripped)
        except ValueError:
            try:
                parsed = float(stripped)
            except ValueError as exc:
                msg = f"{name} must be a numeric value, got {value!r}"
                raise with_cause(SQLBuilderError(msg), exc) from exc
            if not math.isfinite(parsed):
                msg = f"{name} must be a finite numeric value, got {value!r}"
                raise SQLBuilderError(msg)
            return parsed
    msg = f"{name} must be a numeric value, got {type(value).__name__}"
    raise SQLBuilderError(msg)


def _fingerprint_sql(sql: str) -> str:
    digest = hashlib.sha256(sql.encode("utf-8", errors="replace")).hexdigest()
    return digest[:12]


def _normalize_copy_dialect(dialect: DialectType | None) -> str:
    if dialect is None:
        return "postgres"
    normalized = _normalize_dialect(dialect)
    return normalized if normalized is not None else str(dialect)


def _to_copy_schema(table: str, columns: "Sequence[str] | None", *, dialect: DialectType | None = None) -> exp.Expr:
    base = _parse_table_reference(table, dialect=dialect)
    if base.args.get("alias") is not None:
        msg = f"Invalid table reference {table!r}: COPY does not support table aliases."
        raise SQLBuilderError(msg)
    if not columns:
        return base
    column_nodes = [exp.column(column_name, copy=False) for column_name in columns]
    return exp.Schema(this=base, expressions=column_nodes)


def _build_copy_expression(
    *,
    direction: str,
    table: str,
    location: str,
    columns: "Sequence[str] | None",
    options: "Mapping[str, Any] | None",
    dialect: DialectType | None = None,
) -> exp.Copy:
    copy_args: dict[str, Any] = {
        "this": _to_copy_schema(table, columns, dialect=dialect),
        "files": [exp.Literal.string(location)],
    }

    if direction == "from":
        copy_args["kind"] = True
    elif direction == "to":
        copy_args["kind"] = False

    if options:
        params: list[exp.CopyParameter] = []
        for key, value in options.items():
            if not isinstance(key, str) or not _COPY_OPTION_KEY_PATTERN.fullmatch(key):
                msg = f"Invalid COPY option key: {key!r}"
                raise SQLBuilderError(msg)
            identifier = exp.Var(this=key.upper())
            value_expression: exp.Expr
            if isinstance(value, bool):
                value_expression = exp.Boolean(this=value)
            elif value is None:
                value_expression = exp.null()
            elif isinstance(value, int):
                value_expression = exp.Literal.number(int.__repr__(int(value)))
            elif isinstance(value, float):
                if not math.isfinite(value):
                    msg = f"COPY option {key!r} numeric value must be finite, got {value!r}"
                    raise SQLBuilderError(msg)
                value_expression = exp.Literal.number(float.__repr__(float(value)))
            elif isinstance(value, Decimal):
                if not value.is_finite():
                    msg = f"COPY option {key!r} numeric value must be finite, got {value!r}"
                    raise SQLBuilderError(msg)
                value_expression = exp.Literal.number(Decimal.__str__(value))
            elif isinstance(value, (list, tuple)):
                elements: list[exp.Expr] = []
                for item in value:
                    item_text = str(item)
                    if "\x00" in item_text:
                        msg = f"COPY option {key!r} string value cannot contain NUL bytes"
                        raise SQLBuilderError(msg)
                    elements.append(exp.Literal.string(item_text))
                value_expression = exp.Array(expressions=elements)
            else:
                text = str(value)
                if "\x00" in text:
                    msg = f"COPY option {key!r} string value cannot contain NUL bytes"
                    raise SQLBuilderError(msg)
                value_expression = exp.Literal.string(text)
            params.append(exp.CopyParameter(this=identifier, expression=value_expression))
        copy_args["params"] = params

    return exp.Copy(**copy_args)


def _ddl_module() -> Any:
    """Import ``sqlspec.builder._ddl`` lazily to preserve layer boundaries and startup time."""
    from sqlspec.builder import _ddl

    return _ddl


sql = SQLFactory()
