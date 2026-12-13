"""UPDATE statement builder.

Provides a fluent interface for building SQL UPDATE queries with
parameter binding and validation.
"""

from typing import TYPE_CHECKING, ClassVar, Self

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.builder._base import QueryBuilder
from sqlspec.builder._dml import (
    ReturningClauseMixin,
    UpdateFromClauseMixin,
    UpdateSetClauseMixin,
    UpdateTableClauseMixin,
)
from sqlspec.builder._explain import ExplainMixin
from sqlspec.builder._join import build_join_clause
from sqlspec.builder._parsing_utils import _parse_table_reference
from sqlspec.builder._select import WhereClauseMixin, _build_where_shape_condition
from sqlspec.exceptions import SQLBuilderError

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._select import Select

__all__ = ("Update",)


@mypyc_attr(allow_interpreted_subclasses=True)
class Update(
    QueryBuilder,
    WhereClauseMixin,
    ReturningClauseMixin,
    UpdateSetClauseMixin,
    UpdateFromClauseMixin,
    UpdateTableClauseMixin,
    ExplainMixin,
):
    """Builder for UPDATE statements.

    Constructs SQL UPDATE statements with parameter binding and validation.
    """

    __slots__ = ()

    _SUPPORTS_LAZY_SHAPE: ClassVar[bool] = True

    def __init__(
        self,
        table: str | None = None,
        dialect: "DialectType | None" = None,
        *,
        schema: dict[str, dict[str, str]] | None = None,
        enable_optimization: bool = True,
        optimize_joins: bool = True,
        optimize_predicates: bool = True,
        simplify_expressions: bool = False,
    ) -> None:
        """Initialize UPDATE with optional table.

        Args:
            table: Target table name.
            dialect: Target SQL dialect.
            schema: Optional schema mapping for optimization.
            enable_optimization: Enable SQLGlot query optimization.
            optimize_joins: Enable join optimization when optimization is enabled.
            optimize_predicates: Enable predicate pushdown when optimization is enabled.
            simplify_expressions: Enable expression simplification when optimization is enabled.
        """
        QueryBuilder.__init__(
            self,
            dialect=dialect,
            schema=schema,
            enable_optimization=enable_optimization,
            optimize_joins=optimize_joins,
            optimize_predicates=optimize_predicates,
            simplify_expressions=simplify_expressions,
        )
        self._initialize_expression()

        if table:
            self.table(table)

    def join(
        self,
        table: "str | exp.Expr | Select",
        on: "str | exp.Expr",
        alias: "str | None" = None,
        join_type: str = "INNER",
    ) -> "Self":
        """Add JOIN clause to the UPDATE statement.

        Args:
            table: The table name, expression, or subquery to join.
            on: The JOIN condition.
            alias: Optional alias for the joined table.
            join_type: Type of join (INNER, LEFT, RIGHT, FULL).

        Returns:
            The current builder instance for method chaining.

        Raises:
            SQLBuilderError: If the current expression is not an UPDATE statement.
        """
        if self._expression is None or not isinstance(self._expression, exp.Update):
            msg = "Cannot add JOIN clause to non-UPDATE expression."
            raise SQLBuilderError(msg)

        target_table = self._expression.this
        if not isinstance(target_table, exp.Table):
            msg = "Cannot add JOIN clause before the UPDATE target table is set."
            raise SQLBuilderError(msg)

        join_expr = build_join_clause(self, table, on, alias, join_type)
        target_table.append("joins", join_expr)

        return self

    def _initialize_expression(self) -> None:
        """Initialize lazy shape state for UPDATE without allocating an AST."""
        self._raw_expr = None
        self._shape_ops = [("update",)]
        self._shape_valid = True

    def _materialize_expression(self) -> exp.Update:
        """Materialize a SQLGlot Update AST from recorded shape operations."""
        expr = exp.Update(this=None, expressions=[])
        ops = self._shape_ops
        if not ops:
            return expr
        for op in ops:
            if len(op) == 1:
                continue
            op_name = op[0]
            if op_name == "update_table":
                expr.set("this", _parse_table_reference(op[1], op[2], self.dialect))
            elif op_name == "update_set":
                assignments: list[exp.Expr] = [
                    exp.EQ(
                        this=exp.Column(this=exp.Identifier(this=col, quoted=False)),
                        expression=exp.Placeholder(this=param_name),
                    )
                    for col, param_name in op[1]
                ]
                existing = expr.args.get("expressions", [])
                expr.set("expressions", existing + assignments)
            else:
                condition = _build_where_shape_condition(op)
                if condition is not None:
                    expr = expr.where(condition, copy=False)
        return expr

    def _prepare_expression_for_build(self, dialect: "DialectType" = None, *, copy: bool = True) -> exp.Expr:
        """Validate that the UPDATE target table and SET clauses are set before building."""
        expr = self._materialize_for_build()
        if expr is None:
            msg = "UPDATE expression not initialized."
            raise SQLBuilderError(msg)

        if not isinstance(expr, exp.Update):
            msg = "No UPDATE expression to build or expression is of the wrong type."
            raise SQLBuilderError(msg)

        if expr.this is None:
            msg = "No table specified for UPDATE statement."
            raise SQLBuilderError(msg)

        if not expr.args.get("expressions"):
            msg = "At least one SET clause must be specified for UPDATE statement."
            raise SQLBuilderError(msg)

        if not self._with_ctes and expr is not self._raw_expr:
            return expr
        return super()._prepare_expression_for_build(dialect=dialect, copy=copy)

    def _create_base_expression(self) -> exp.Update:
        """Create a base UPDATE expression.

        Returns:
            A new sqlglot Update expression with empty clauses.
        """
        return exp.Update(this=None, expressions=[])
