"""Column expressions for query building.

Provides Column objects that support Python operators for building
SQL conditions with parameter binding.
"""

import re
from collections.abc import Iterable, Sequence
from datetime import date, datetime
from typing import Any, Final, cast, final

from sqlglot import exp
from sqlglot.tokens import Tokenizer

from sqlspec.builder._vector_distance import VectorDistance, validate_vector_elements
from sqlspec.core._ordering import NullsPlacement, ordered

__all__ = ("Column", "ColumnExpression", "ColumnNamespace", "FunctionColumn")

_QUALIFIED_COLUMN_PARTS: Final = 2
_PLAIN_IDENTIFIER_RE: Final["re.Pattern[str]"] = re.compile(r"^[a-z_][a-z0-9_]*$")
_SQL_KEYWORDS: Final[frozenset[str]] = frozenset(Tokenizer.KEYWORDS) | frozenset({"CHECK", "GROUP", "ORDER"})


class ColumnExpression:
    """Base class for column expressions that can be combined with operators."""

    __slots__ = ("_expression",)

    def __init__(self, expression: exp.Expr) -> None:
        self._expression = expression

    @property
    def expression(self) -> exp.Expr:
        """Get the underlying SQLGlot expression."""
        return self._expression

    @property
    def sqlglot_expression(self) -> exp.Expr:
        """Get the underlying SQLGlot expression."""
        return self._expression

    def __and__(self, other: "ColumnExpression") -> "ColumnExpression":
        """Combine with AND operator (&).

        ``OR`` operands are wrapped in parentheses because ``AND`` binds tighter
        than ``OR`` in SQL, so ``a & (b | c)`` must not render as ``a AND b OR c``.
        """
        if not isinstance(other, ColumnExpression):
            return NotImplemented
        return ColumnExpression(
            exp.And(
                this=_wrap_operand(self._expression.copy(), exp.Or),
                expression=_wrap_operand(other._expression.copy(), exp.Or),
            )
        )

    def __or__(self, other: "ColumnExpression") -> "ColumnExpression":
        """Combine with OR operator (|)."""
        if not isinstance(other, ColumnExpression):
            return NotImplemented
        return ColumnExpression(exp.Or(this=self._expression.copy(), expression=other._expression.copy()))

    def __invert__(self) -> "ColumnExpression":
        """Apply NOT operator (~).

        ``AND`` / ``OR`` operands are wrapped in parentheses because ``NOT`` binds
        tighter than both connectors, so ``~(a & b)`` must render as ``NOT (a AND b)``.
        """
        return ColumnExpression(exp.Not(this=_wrap_operand(self._expression.copy(), exp.Connector)))

    def __bool__(self) -> bool:
        """Prevent accidental use of 'and'/'or' keywords."""
        msg = (
            "Cannot use 'and'/'or' operators on ColumnExpression. "
            "Use '&'/'|' operators instead. "
            f"Expression: {self._expression.sql(copy=False)}"
        )
        raise TypeError(msg)


class _ScalarExpressionMixin:
    """Shared operator and helper methods for scalar column-like expressions.

    Hosts the comparison, membership, casting, and ordering helpers that are
    identical between :class:`Column` and :class:`FunctionColumn`. Concrete
    subclasses own the ``_expression`` slot along with their own ``__init__``
    and hashing semantics.
    """

    __slots__ = ("_expression",)

    _expression: exp.Expr

    @property
    def expression(self) -> exp.Expr:
        """Get the underlying SQLGlot expression."""
        return self._expression

    @property
    def sqlglot_expression(self) -> exp.Expr:
        """Get the underlying SQLGlot expression."""
        return self._expression

    def __eq__(self, other: object) -> ColumnExpression:  # type: ignore[override]
        """Equal to (==)."""
        if other is None:
            return ColumnExpression(exp.Is(this=self._expression, expression=exp.Null()))
        return ColumnExpression(exp.EQ(this=self._expression, expression=self._convert_value(other)))

    def __ne__(self, other: object) -> ColumnExpression:  # type: ignore[override]
        """Not equal to (!=)."""
        if other is None:
            return ColumnExpression(exp.Not(this=exp.Is(this=self._expression, expression=exp.Null())))
        return ColumnExpression(exp.NEQ(this=self._expression, expression=self._convert_value(other)))

    def __hash__(self) -> int:
        """Hash based on the expression identity."""
        return hash(id(self._expression))

    def __gt__(self, other: Any) -> ColumnExpression:
        """Greater than (>)."""
        return ColumnExpression(exp.GT(this=self._expression, expression=self._convert_value(other)))

    def __ge__(self, other: Any) -> ColumnExpression:
        """Greater than or equal (>=)."""
        return ColumnExpression(exp.GTE(this=self._expression, expression=self._convert_value(other)))

    def __lt__(self, other: Any) -> ColumnExpression:
        """Less than (<)."""
        return ColumnExpression(exp.LT(this=self._expression, expression=self._convert_value(other)))

    def __le__(self, other: Any) -> ColumnExpression:
        """Less than or equal (<=)."""
        return ColumnExpression(exp.LTE(this=self._expression, expression=self._convert_value(other)))

    def __invert__(self) -> ColumnExpression:
        """Apply NOT operator (~)."""
        return ColumnExpression(exp.Not(this=self._expression))

    def like(self, pattern: str, escape: str | None = None) -> ColumnExpression:
        """SQL LIKE pattern matching."""
        like_expr: exp.Expr = exp.Like(this=self._expression, expression=self._convert_value(pattern))
        if escape:
            like_expr = exp.Escape(this=like_expr, expression=self._convert_value(escape))
        return ColumnExpression(like_expr)

    def ilike(self, pattern: str) -> ColumnExpression:
        """Case-insensitive LIKE."""
        return ColumnExpression(exp.ILike(this=self._expression, expression=self._convert_value(pattern)))

    def in_(self, values: Iterable[Any]) -> ColumnExpression:
        """SQL IN clause."""
        converted_values = [self._convert_value(v) for v in values]
        if not converted_values:
            return ColumnExpression(exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(0)))
        return ColumnExpression(exp.In(this=self._expression, expressions=converted_values))

    def not_in(self, values: Iterable[Any]) -> ColumnExpression:
        """SQL NOT IN clause."""
        converted_values = [self._convert_value(v) for v in values]
        if not converted_values:
            return ColumnExpression(exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(1)))
        return ColumnExpression(exp.Not(this=exp.In(this=self._expression, expressions=converted_values)))

    def not_in_(self, values: Iterable[Any]) -> ColumnExpression:
        """SQL NOT IN clause."""
        return self.not_in(values)

    def not_like(self, pattern: str, escape: str | None = None) -> ColumnExpression:
        """SQL NOT LIKE pattern matching."""
        return ~self.like(pattern, escape)

    def not_ilike(self, pattern: str) -> ColumnExpression:
        """Case-insensitive NOT LIKE."""
        return ~self.ilike(pattern)

    def between(self, start: Any, end: Any) -> ColumnExpression:
        """SQL BETWEEN clause."""
        return ColumnExpression(
            exp.Between(this=self._expression, low=self._convert_value(start), high=self._convert_value(end))
        )

    def is_null(self) -> ColumnExpression:
        """SQL IS NULL."""
        return ColumnExpression(exp.Is(this=self._expression, expression=exp.Null()))

    def is_not_null(self) -> ColumnExpression:
        """SQL IS NOT NULL."""
        return ColumnExpression(exp.Not(this=exp.Is(this=self._expression, expression=exp.Null())))

    def any_(self, values: Iterable[Any]) -> ColumnExpression:
        """SQL = ANY(...) clause."""
        converted_values = [self._convert_value(v) for v in values]
        return ColumnExpression(
            exp.EQ(
                this=self._expression, expression=exp.Any(this=exp.Paren(this=exp.Array(expressions=converted_values)))
            )
        )

    def not_any_(self, values: Iterable[Any]) -> ColumnExpression:
        """SQL NOT (column = ANY(...)) clause.

        ``column <> ANY(...)`` is true when any element differs, so the negation
        wraps the ``= ANY`` comparison, matching ``NotAnyCollectionFilter``.
        """
        return ColumnExpression(exp.Not(this=self.any_(values)._expression))

    def cast(self, data_type: str) -> "FunctionColumn":
        """SQL CAST() function."""
        return FunctionColumn(exp.Cast(this=self._expression, to=exp.DataType.build(data_type)))

    def alias(self, alias_name: str) -> exp.Expr:
        """Create an aliased column expression."""
        return exp.Alias(
            this=self._expression, alias=exp.to_identifier(alias_name, quoted=_needs_identifier_quoting(alias_name))
        )

    def asc(self, nulls: "NullsPlacement | None" = None) -> exp.Ordered:
        """Create a ASC ordering expression.

        Args:
            nulls: Explicit NULL placement, or None for the database default.

        Returns:
            The ordering expression.
        """
        return ordered(self._expression, desc=False, nulls=nulls)

    def desc(self, nulls: "NullsPlacement | None" = None) -> exp.Ordered:
        """Create a DESC ordering expression.

        Args:
            nulls: Explicit NULL placement, or None for the database default.

        Returns:
            The ordering expression.
        """
        return ordered(self._expression, desc=True, nulls=nulls)

    def as_(self, alias: str) -> exp.Alias:
        """Create an aliased expression."""
        return cast("exp.Alias", exp.alias_(self._expression, alias))

    def _convert_value(self, value: Any) -> exp.Expr:
        """Convert a Python value to a SQLGlot expression."""
        return _convert_value(value)


class Column(_ScalarExpressionMixin):
    """Represents a database column with Python operator support."""

    __slots__ = ("name", "table")

    def __init__(self, name: str, table: str | None = None) -> None:
        self.name = name
        self.table = table

        if table:
            self._expression = exp.Column(
                this=exp.to_identifier(name, quoted=_needs_identifier_quoting(name)),
                table=exp.to_identifier(table, quoted=_needs_identifier_quoting(table)),
            )
        else:
            self._expression = exp.Column(this=exp.to_identifier(name, quoted=_needs_identifier_quoting(name)))

    def __repr__(self) -> str:
        if self.table:
            return f"Column<{self.table}.{self.name}>"
        return f"Column<{self.name}>"

    def __hash__(self) -> int:
        """Hash based on table and column name."""
        return hash((self.table, self.name))

    def lower(self) -> "FunctionColumn":
        """SQL LOWER() function."""
        return FunctionColumn(exp.Lower(this=self._expression))

    def upper(self) -> "FunctionColumn":
        """SQL UPPER() function."""
        return FunctionColumn(exp.Upper(this=self._expression))

    def length(self) -> "FunctionColumn":
        """SQL LENGTH() function."""
        return FunctionColumn(exp.Length(this=self._expression))

    def trim(self) -> "FunctionColumn":
        """SQL TRIM() function."""
        return FunctionColumn(exp.Trim(this=self._expression))

    def abs(self) -> "FunctionColumn":
        """SQL ABS() function."""
        return FunctionColumn(exp.Abs(this=self._expression))

    def round(self, decimals: int = 0) -> "FunctionColumn":
        """SQL ROUND() function."""
        if decimals == 0:
            return FunctionColumn(exp.Round(this=self._expression))
        return FunctionColumn(exp.Round(this=self._expression, decimals=exp.convert(decimals)))

    def floor(self) -> "FunctionColumn":
        """SQL FLOOR() function."""
        return FunctionColumn(exp.Floor(this=self._expression))

    def ceil(self) -> "FunctionColumn":
        """SQL CEIL() function."""
        return FunctionColumn(exp.Ceil(this=self._expression))

    def substring(self, start: int, length: int | None = None) -> "FunctionColumn":
        """SQL SUBSTRING() function."""
        if length is None:
            return FunctionColumn(exp.Substring(this=self._expression, start=self._convert_value(start)))
        return FunctionColumn(
            exp.Substring(this=self._expression, start=self._convert_value(start), length=self._convert_value(length))
        )

    def coalesce(self, *values: Any) -> "FunctionColumn":
        """SQL COALESCE() function."""
        expressions = [self._expression] + [self._convert_value(v) for v in values]
        return FunctionColumn(
            exp.Coalesce(this=expressions[0], expressions=expressions[1:])
            if expressions
            else exp.Coalesce(this=exp.Var(this=""))
        )

    def count(self) -> "FunctionColumn":
        """SQL COUNT() function."""
        return FunctionColumn(exp.Count(this=self._expression))

    def sum(self) -> "FunctionColumn":
        """SQL SUM() function."""
        return FunctionColumn(exp.Sum(this=self._expression))

    def avg(self) -> "FunctionColumn":
        """SQL AVG() function."""
        return FunctionColumn(exp.Avg(this=self._expression))

    def min(self) -> "FunctionColumn":
        """SQL MIN() function."""
        return FunctionColumn(exp.Min(this=self._expression))

    def max(self) -> "FunctionColumn":
        """SQL MAX() function."""
        return FunctionColumn(exp.Max(this=self._expression))

    def count_distinct(self) -> "FunctionColumn":
        """SQL COUNT(DISTINCT column) function."""
        return FunctionColumn(exp.Count(this=exp.Distinct(expressions=[self._expression])))

    @staticmethod
    def count_all() -> "FunctionColumn":
        """SQL COUNT(*) function."""
        return FunctionColumn(exp.Count(this=exp.Star()))

    def vector_distance(
        self, other_vector: "Sequence[float | int] | Any | Column | exp.Expr", metric: str = "euclidean"
    ) -> "FunctionColumn":
        """Calculate vector distance using specified metric.

        Generates dialect-specific SQL for vector distance calculation:
            - PostgreSQL (pgvector): Operators <->, <=>, <#>
            - MySQL 9+: DISTANCE(col, vec, 'METRIC') function
            - Oracle 23ai+: VECTOR_DISTANCE(col, vec, METRIC) function

        Args:
            other_vector: Vector to compare against (sequence, 1-D array, Column, or SQLGlot expression).
            metric: Distance metric to use (`"euclidean"`, `"cosine"`, `"inner_product"`, or `"euclidean_squared"`).

        Returns:
            FunctionColumn expression for use in SELECT, WHERE, ORDER BY.
        """
        normalized_metric = self._normalize_metric(metric)
        vec_expr = self._convert_vector_value(other_vector)
        distance_expr = VectorDistance(this=self._expression, expression=vec_expr, metric=normalized_metric)
        return FunctionColumn(distance_expr)

    def cosine_similarity(self, other_vector: "Sequence[float | int] | Any | Column | exp.Expr") -> "FunctionColumn":
        """Calculate cosine similarity (1 - cosine_distance).

        Convenience method that computes similarity instead of distance.
        Returns values in range [-1, 1] where 1 = identical vectors.

        Args:
            other_vector: Vector to compare against (sequence, 1-D array, Column, or expression).

        Returns:
            FunctionColumn expression: 1 - cosine_distance(self, other_vector).
        """
        cosine_dist = self.vector_distance(other_vector, metric="cosine")
        similarity_expr = exp.Sub(this=exp.Literal.number(1), expression=exp.Paren(this=cosine_dist._expression))  # pyright: ignore[reportPrivateUsage]
        return FunctionColumn(similarity_expr)

    @staticmethod
    def _normalize_metric(metric: str) -> str:
        """Normalize and validate vector distance metric."""
        normalized_metric = metric.lower()
        valid_metrics = {"euclidean", "cosine", "inner_product", "euclidean_squared"}
        if normalized_metric not in valid_metrics:
            msg = f"Invalid metric: {metric}. Must be one of {valid_metrics}"
            raise ValueError(msg)
        return normalized_metric

    def _convert_vector_value(self, value: "Sequence[float | int] | Any | Column | exp.Expr") -> "exp.Expr":
        """Convert a vector input into a SQLGlot expression."""
        if isinstance(value, (Column, FunctionColumn, ColumnExpression)):
            return value._expression
        if isinstance(value, exp.Expr):
            return value
        items = validate_vector_elements(value)
        return exp.Array(expressions=[exp.Literal.number(v) for v in items])


class FunctionColumn(_ScalarExpressionMixin):
    """Represents the result of a SQL function call on a column."""

    __slots__ = ()

    def __init__(self, expression: "exp.Expr") -> None:
        self._expression = expression

    def __hash__(self) -> int:
        """Hash based on the expression identity."""
        return hash(id(self._expression))


@final
class ColumnNamespace:
    """Namespace for constructing Column references via call, attribute, or item access.

    Supports ``sql.c("name", table="u")``, ``sql.c.name``, ``sql.c["first-name"]``,
    ``sql.c["u.name"]``, and ``sql.c["u", "first.name"]``.
    """

    __slots__ = ()

    def __call__(self, name: str, table: str | None = None) -> Column:
        """Create a Column reference with an optional table qualifier.

        Args:
            name: Column name.
            table: Optional table name.

        Returns:
            Column expression for the given identifier.
        """
        return Column(name, table)

    def __getattr__(self, name: str) -> Column:
        """Create an unqualified Column reference from attribute access.

        Args:
            name: Column attribute name.

        Returns:
            Column expression for the given attribute name.

        Raises:
            AttributeError: If a dunder attribute is accessed.
        """
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        return Column(name)

    def __getitem__(self, name: str | tuple[str, str]) -> Column:
        """Create a Column reference from subscript access.

        Args:
            name: Column name, ``"table.column"`` string, or ``(table, column)`` tuple.

        Returns:
            Column expression for the requested identifier.
        """
        if isinstance(name, tuple):
            table_name, col_name = name
            return Column(col_name, table_name)
        if "." in name:
            parts = name.split(".")
            if len(parts) == _QUALIFIED_COLUMN_PARTS and parts[0] and parts[1]:
                return Column(parts[1], parts[0])
        return Column(name)


def _needs_identifier_quoting(name: str) -> bool:
    """Return whether an identifier requires quoting due to case, punctuation, or keyword status."""
    return _PLAIN_IDENTIFIER_RE.fullmatch(name) is None or name.upper() in _SQL_KEYWORDS


def _wrap_operand(expression: exp.Expr, lower_precedence: type[exp.Expr]) -> exp.Expr:
    """Parenthesize an operand whose operator binds looser than its new parent.

    Args:
        expression: The operand expression.
        lower_precedence: Expression type that needs parentheses under the parent operator.

    Returns:
        The operand, wrapped in ``exp.Paren`` when required.
    """
    if isinstance(expression, lower_precedence):
        return exp.Paren(this=expression)
    return expression


def _convert_value(value: Any) -> exp.Expr:
    """Convert a Python value or builder expression to a SQLGlot expression.

    Special handling for datetime objects prevents SQLGlot from converting them
    to TIME_STR_TO_TIME function calls. Builder column and expression wrappers
    unwrap to copies of their underlying SQLGlot expressions.

    Args:
        value: The value or expression to convert.

    Returns:
        A SQLGlot expression representing the value.
    """
    if isinstance(value, (datetime, date)):
        return exp.Literal(this=value, is_string=False)
    if isinstance(value, (ColumnExpression, _ScalarExpressionMixin)):
        return value.sqlglot_expression.copy()
    if isinstance(value, exp.Expr):
        return value.copy()
    if hasattr(value, "expression"):
        expr = value.expression
        if isinstance(expr, exp.Expr):
            return expr.copy()
    return exp.convert(value)
