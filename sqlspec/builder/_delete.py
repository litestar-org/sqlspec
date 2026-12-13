"""DELETE statement builder.

Provides a fluent interface for building SQL DELETE queries with
parameter binding and validation.
"""

from typing import TYPE_CHECKING, ClassVar

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.builder._base import QueryBuilder
from sqlspec.builder._dml import DeleteFromClauseMixin, ReturningClauseMixin
from sqlspec.builder._explain import ExplainMixin
from sqlspec.builder._parsing_utils import _parse_table_reference
from sqlspec.builder._select import WhereClauseMixin, _build_where_shape_condition
from sqlspec.exceptions import SQLBuilderError

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

__all__ = ("Delete",)


@mypyc_attr(allow_interpreted_subclasses=True)
class Delete(QueryBuilder, WhereClauseMixin, ReturningClauseMixin, DeleteFromClauseMixin, ExplainMixin):
    """Builder for DELETE statements.

    Constructs SQL DELETE statements with parameter binding and validation.
    Does not support JOIN operations to maintain cross-dialect compatibility.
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
        """Initialize DELETE with optional table.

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
            self.from_(table)

    def _initialize_expression(self) -> None:
        """Initialize lazy shape state for DELETE without allocating an AST."""
        self._raw_expr = None
        self._shape_ops = [("delete",)]
        self._shape_valid = True

    def _materialize_expression(self) -> exp.Delete:
        """Materialize a SQLGlot Delete AST from recorded shape operations."""
        expr = exp.Delete()
        ops = self._shape_ops
        if not ops:
            return expr
        for op in ops:
            if len(op) == 1:
                continue
            op_name = op[0]
            if op_name == "delete_from":
                expr.set("this", _parse_table_reference(op[1], dialect=self.dialect))
            else:
                condition = _build_where_shape_condition(op)
                if condition is not None:
                    expr = expr.where(condition, copy=False)
        return expr

    def _prepare_expression_for_build(self, dialect: "DialectType" = None, *, copy: bool = True) -> exp.Expr:
        """Validate that the DELETE target table is set before building."""
        expr = self._materialize_for_build()
        if expr is None or not isinstance(expr, exp.Delete) or expr.this is None:
            msg = "DELETE requires a table to be specified. Use from() to set the table."
            raise SQLBuilderError(msg)
        if not self._with_ctes and expr is not self._raw_expr:
            return expr
        return super()._prepare_expression_for_build(dialect=dialect, copy=copy)

    def _create_base_expression(self) -> "exp.Delete":
        """Create a new sqlglot Delete expression.

        Returns:
            A new sqlglot Delete expression.
        """
        return exp.Delete()
