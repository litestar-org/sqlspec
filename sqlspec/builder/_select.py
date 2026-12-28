"""SELECT statement builder.

Provides a fluent interface for building SQL SELECT queries with
parameter binding and validation.
"""

# pyright: reportPrivateUsage=false, reportPrivateImportUsage=false

import re
from collections.abc import Iterable, Mapping
from functools import lru_cache
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self, Union, cast

from mypy_extensions import mypyc_attr, trait
from sqlglot import exp

from sqlspec.builder._base import BuiltQuery, QueryBuilder, register_subquery_fragment
from sqlspec.builder._column import Column, ColumnExpression, FunctionColumn
from sqlspec.builder._explain import ExplainMixin
from sqlspec.builder._expression_wrappers import ExpressionWrapper
from sqlspec.builder._join import JoinClauseMixin, _attach_as_of_version
from sqlspec.builder._parsing_utils import (
    _BARE_KEYWORDS,
    _PARAMETER_VALIDATOR,
    _coerce_column,
    _cube_expression,
    _grouping_sets_expression,
    _is_simple_identifier,
    _normalize_dialect,
    _parse_alias_identifier,
    _parse_order_items,
    _parse_table_reference,
    _rollup_expression,
    _simple_column_expression,
    extract_column_name,
    extract_expression,
    extract_sql_object_expression,
    parse_column_expression,
    parse_condition_expression,
    parse_table_expression,
    resolve_value_expression,
    sql_named_parameters,
    to_expression,
    unwrap_expression_source,
)
from sqlspec.core._ordering import NullsPlacement, ordered
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.core.query_modifiers import expr_eq, expr_gt, expr_gte, expr_lt, expr_lte, expr_neq, expr_not_like
from sqlspec.core.statement import SQL
from sqlspec.exceptions import SQLBuilderError
from sqlspec.utils.type_guards import has_parameter_builder, is_iterable_parameters

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlglot.dialects.dialect import DialectType

__all__ = (
    "Case",
    "CaseBuilder",
    "CommonTableExpressionMixin",
    "HavingClauseMixin",
    "LimitOffsetClauseMixin",
    "OrderByClauseMixin",
    "PivotClauseMixin",
    "Select",
    "SelectClauseMixin",
    "SetOperationMixin",
    "SubqueryBuilder",
    "UnpivotClauseMixin",
    "WhereClauseMixin",
    "WindowFunctionBuilder",
)

BETWEEN_BOUND_COUNT: Final = 2
PAIR_LENGTH: Final = 2
TRIPLE_LENGTH: Final = 3
_APPROX_LIMIT_FETCH_RE: Final[re.Pattern[str]] = re.compile(r"\bFETCH\s+FIRST\s+(\S+)\s+ROWS\s+ONLY\b", re.IGNORECASE)
_SQL_VALUE_CARRIER_TYPES: Final[tuple[type[Any], ...]] = (
    exp.Expr,
    QueryBuilder,
    SQL,
    Column,
    FunctionColumn,
    ColumnExpression,
    ExpressionWrapper,
)


def is_explicitly_quoted(identifier: Any) -> bool:
    """Detect if identifier was provided with explicit quotes."""
    if not isinstance(identifier, str):
        return False
    stripped = identifier.strip()
    return (stripped.startswith('"') and stripped.endswith('"')) or (
        stripped.startswith("`") and stripped.endswith("`")
    )


class Case(ExpressionWrapper):
    """Represent a SQL CASE expression with structured components."""

    __slots__ = ("conditions", "default")

    def __init__(self, *ifs: exp.Expr, default: exp.Expr | None = None) -> None:
        super().__init__(exp.Case())
        self.conditions = list(ifs)
        self.default = default

    @property
    def expression(self) -> exp.Case:
        return exp.Case(ifs=self.conditions, default=self.default)

    def when(self, condition: "str | exp.Expr | ColumnExpression | SQL", result: Any) -> "Case":
        condition_expr = parse_condition_expression(condition)
        result_expr = to_expression(result)
        self.conditions.append(exp.If(this=condition_expr, true=result_expr))
        return self

    def else_(self, value: Any) -> "Case":
        self.default = to_expression(value)
        return self

    def end(self) -> "Case":
        return self


class CaseBuilder:
    """Fluent builder for CASE expressions used within SELECT clauses."""

    __slots__ = ()

    def __call__(self, *args: Any, default: Any | None = None) -> Case:
        conditions = [to_expression(arg) for arg in args]
        default_expr = to_expression(default) if default is not None else None
        return Case(*conditions, default=default_expr)


class SubqueryBuilder:
    """Helper to build subquery expressions for EXISTS/IN/ANY/ALL operations.

    Fragments built from a parameterized subquery builder carry its parameters in
    expression metadata; ``.where()``, ``.having()``, and ``Column`` comparisons merge
    them into the outer query.
    """

    __slots__ = ("_operation",)

    def __init__(self, operation: str) -> None:
        self._operation = operation

    def __call__(self, subquery: Any) -> exp.Expr:
        parameters: dict[str, Any] = {}
        subquery_expr: exp.Expr
        if isinstance(subquery, exp.Expr):
            subquery_expr = subquery
        elif isinstance(subquery, QueryBuilder):
            subquery_expr = subquery._build_final_expression(copy=True)
            parameters = subquery.parameters
        elif isinstance(subquery, SQL):
            parameters = dict(sql_named_parameters(subquery))
            subquery_expr = extract_sql_object_expression(subquery)
        elif isinstance(subquery, BuiltQuery):
            parsed_expr: exp.Expr | None = exp.maybe_parse(subquery.sql, dialect=subquery.dialect)
            if parsed_expr is None:
                msg = f"Could not convert subquery to expression: {subquery}"
                raise SQLBuilderError(msg)
            subquery_expr = parsed_expr
            parameters = dict(subquery.parameters)
        else:
            msg = f"Unsupported subquery type: {type(subquery).__name__}"
            raise SQLBuilderError(msg)

        fragment: exp.Expr
        if self._operation == "exists":
            fragment = exp.Exists(this=subquery_expr)
        elif self._operation == "in":
            fragment = exp.In(this=exp.Var(this=""), expressions=[subquery_expr])
        elif self._operation == "any":
            fragment = exp.Any(this=subquery_expr)
        elif self._operation == "all":
            fragment = exp.All(this=subquery_expr)
        else:
            msg = f"Unknown subquery operation: {self._operation}"
            raise SQLBuilderError(msg)
        return register_subquery_fragment(fragment, parameters)


class WindowFunctionBuilder:
    """Helper to fluently construct window function expressions."""

    __slots__ = ("_function_args", "_function_name", "_order_by", "_partition_by")

    def __init__(self, function_name: str, *function_args: Any) -> None:
        self._function_name = function_name
        self._function_args: list[exp.Expr] = [to_expression(arg) for arg in function_args]
        self._partition_by: list[exp.Expr] = []
        self._order_by: list[exp.Ordered] = []

    def __call__(self, *function_args: Any) -> "WindowFunctionBuilder":
        self._function_args = [to_expression(arg) for arg in function_args]
        return self

    def partition_by(self, *columns: str | exp.Expr) -> "WindowFunctionBuilder":
        self._partition_by = [_coerce_column(column) for column in columns]
        return self

    def order_by(
        self,
        *columns: Union[
            str,
            exp.Ordered,
            exp.Expr,
            "Column",
            "FunctionColumn",
            "ColumnExpression",
            "ExpressionWrapper",
            tuple[Any, ...],
        ],
        desc: bool = False,
        nulls: "NullsPlacement | None" = None,
    ) -> "WindowFunctionBuilder":
        parsed_items = _parse_order_items(columns, desc=desc, nulls=nulls)
        self._order_by = [item if isinstance(item, exp.Ordered) else ordered(item) for item in parsed_items]
        return self

    def build(self) -> exp.Window:
        over_args: dict[str, Any] = {}
        if self._partition_by:
            over_args["partition_by"] = self._partition_by
        if self._order_by:
            over_args["order"] = exp.Order(expressions=self._order_by)
        return exp.Window(this=self._build_function_expression(), **over_args)

    def as_(self, alias: str) -> exp.Alias:
        return cast("exp.Alias", exp.alias_(self.build(), alias, copy=False))

    def _build_function_expression(self) -> exp.Expr:
        expressions = self._function_args or []
        return exp.Anonymous(this=self._function_name, expressions=expressions)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class SelectClauseMixin:
    """Mixin providing SELECT clause methods."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def select(
        self,
        *columns: Union[
            str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", ExpressionWrapper, SQL, Case, "QueryBuilder"
        ],
    ) -> Self:
        builder = cast("QueryBuilder", self)
        if (
            builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("select",)
        ):
            if not columns:
                return self
            simple_cols: list[str] = []
            all_simple = True
            for column in columns:
                if type(column) is str and (column == "*" or _is_simple_identifier(column)):
                    simple_cols.append("*" if column == "*" else column.strip())
                else:
                    all_simple = False
                    break
            if all_simple:
                builder._shape_ops.append(("select", tuple(simple_cols)))
                return self
        select_expr = _ensure_select_expression(builder, error_message="Cannot add columns to non-SELECT expression.")
        for column in columns:
            column_expr = column.expression if isinstance(column, Case) else parse_column_expression(column, builder)
            column_expr = builder._merge_subquery_fragments(column_expr)
            select_expr = select_expr.select(column_expr, copy=False)
        builder.set_expression(select_expr)
        return self

    def select_only(
        self,
        *columns: Union[
            str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", ExpressionWrapper, SQL, Case, "QueryBuilder"
        ],
    ) -> Self:
        """Replace currently selected columns with new ones."""
        builder = cast("QueryBuilder", self)
        select_expr = _ensure_select_expression(builder, error_message="Cannot add columns to non-SELECT expression.")
        select_expr.set("expressions", [])
        for column in columns:
            column_expr = column.expression if isinstance(column, Case) else parse_column_expression(column, builder)
            column_expr = builder._merge_subquery_fragments(column_expr)
            select_expr = select_expr.select(column_expr, copy=False)
        builder.set_expression(select_expr)
        return self

    def distinct(
        self, *columns: Union[str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", ExpressionWrapper, SQL]
    ) -> Self:
        builder = cast("QueryBuilder", self)
        select_expr = _ensure_select_expression(builder, error_message="Cannot add DISTINCT to non-SELECT expression.")
        if not columns:
            select_expr.set("distinct", exp.Distinct())
        else:
            distinct_columns = [parse_column_expression(column, builder) for column in columns]
            select_expr.set("distinct", exp.Distinct(expressions=distinct_columns))
        builder.set_expression(select_expr)
        return self

    def from_(
        self,
        table: str | exp.Expr | Any,
        alias: str | None = None,
        as_of: Any | None = None,
        as_of_type: str | None = None,
    ) -> Self:
        """Set the FROM clause and optionally attach temporal versioning.

        ``as_of`` copies the resolved table expression, normalizes aliases, and adds an ``exp.Version`` so sqlglot's generator emits dialect-specific time-travel SQL.

        A string ``table`` is a table name with an optional alias. Pass function sources and subqueries as
        expressions or builders, for example ``from_(sql.func("fn", 1), alias="f")`` or
        ``from_(sql.raw("fn(:n)", n=1), alias="f")``. Table text must be trusted, because engines may resolve
        names to files or external sources.
        """
        builder = cast("QueryBuilder", self)
        if (
            as_of is None
            and builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("select",)
            and _is_bare_table_identifier(table)
            and (alias is None or _is_bare_alias_identifier(alias))
        ):
            builder._shape_ops.append(("from", table, alias))
            return self
        select_expr = _ensure_select_expression(builder, error_message="FROM clause only valid for SELECT.")
        from_expr: exp.Expr
        unwrapped_source = unwrap_expression_source(table)

        if isinstance(table, str):
            from_expr = parse_table_expression(table, alias, dialect=builder.dialect)
        elif unwrapped_source is not None:
            from_expr = (
                exp.alias_(unwrapped_source, alias, copy=isinstance(table, exp.Expr)) if alias else unwrapped_source
            )
            from_expr = builder._merge_subquery_fragments(from_expr)
        elif has_parameter_builder(table):
            subquery_expression = (
                cast("QueryBuilder", table)._build_final_expression(copy=True)
                if hasattr(table, "_build_final_expression")
                else table.get_expression()
            )
            if subquery_expression is None:
                msg = "Subquery builder has no expression to include in FROM clause."
                raise SQLBuilderError(msg)

            subquery_copy = subquery_expression if isinstance(table, QueryBuilder) else subquery_expression.copy()
            param_mapping = builder._merge_cte_parameters(alias or "subquery", table.parameters)
            if param_mapping:
                subquery_copy = builder._update_placeholders(subquery_copy, param_mapping)

            if isinstance(subquery_copy, exp.Values):
                if alias:
                    columns = getattr(table, "columns", None)
                    subquery_copy = exp.alias_(subquery_copy, alias, table=columns or True, copy=False)
                from_expr = subquery_copy
            else:
                wrapped_subquery = exp.paren(subquery_copy, copy=False)
                from_expr = exp.alias_(wrapped_subquery, alias, copy=False) if alias else wrapped_subquery
        elif isinstance(table, SQL):
            sql_expression = extract_sql_object_expression(table, builder=builder)
            from_expr = exp.alias_(sql_expression, alias, copy=False) if alias else sql_expression
        else:
            from_expr = table

        if as_of is not None:
            from_expr = _attach_as_of_version(from_expr, alias, as_of, as_of_type)

        builder.set_expression(select_expr.from_(from_expr, copy=False))
        return self

    def group_by(
        self, *columns: Union[str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", "ExpressionWrapper"]
    ) -> Self:
        builder = cast("QueryBuilder", self)
        select_expr = builder.get_expression()
        if select_expr is None or not isinstance(select_expr, exp.Select):
            return self

        for column in columns:
            column_expr = extract_expression(column)
            select_expr = select_expr.group_by(column_expr, copy=False)
        builder.set_expression(select_expr)
        return self

    def group_by_rollup(
        self, *columns: Union[str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", "ExpressionWrapper"]
    ) -> Self:
        return self.group_by(_rollup_expression(*columns))

    def group_by_cube(
        self, *columns: Union[str, exp.Expr, "Column", "FunctionColumn", "ColumnExpression", "ExpressionWrapper"]
    ) -> Self:
        return self.group_by(_cube_expression(*columns))

    def group_by_grouping_sets(self, *column_sets: tuple[Any, ...] | list[Any]) -> Self:
        return self.group_by(_grouping_sets_expression(*column_sets))


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class OrderByClauseMixin:
    __slots__ = ()

    def order_by(
        self,
        *items: Union[
            str,
            exp.Ordered,
            exp.Expr,
            "Column",
            "FunctionColumn",
            "ColumnExpression",
            "ExpressionWrapper",
            tuple[Any, ...],
        ],
        desc: bool = False,
        nulls: object = None,
    ) -> Self:
        """Add one or more ORDER BY items to the SELECT statement.

        Supports column/expression strings (with optional inline direction and NULLS
        placement such as ``"u.name DESC NULLS LAST"``), trailing direction/NULLS
        modifiers (``order_by("u.name", "desc")``, ``order_by("u.name", "asc", "u.id", "desc")``,
        ``order_by("u.name", "desc nulls last")``), ``(column, direction)`` or
        ``(column, direction, nulls)`` tuples, and typed column/expression objects.
        """
        builder = cast("QueryBuilder", self)
        if (
            nulls is None
            and builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("select",)
        ):
            if not items:
                return self
            simple_items: list[str] = []
            all_simple = True
            for item in items:
                if type(item) is str and _is_simple_identifier(item):
                    stripped = item.strip()
                    if stripped.lower() not in {"asc", "desc"}:
                        simple_items.append(stripped)
                        continue
                all_simple = False
                break
            if all_simple:
                builder._shape_ops.append(("order_by", tuple(simple_items), bool(desc)))
                return self
        select_expr = _ensure_select_expression(builder, error_message="ORDER BY only valid for SELECT.")
        parsed_items = _parse_order_items(items, dialect=builder.dialect, desc=desc, nulls=nulls)

        current_expr = select_expr
        for order_item in parsed_items:
            current_expr = current_expr.order_by(order_item, copy=False)
        builder.set_expression(current_expr)
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class LimitOffsetClauseMixin:
    __slots__ = ()

    def limit(self, value: int) -> Self:
        builder = cast("QueryBuilder", self)
        if (
            type(value) is int
            and builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("select",)
        ):
            builder._shape_ops.append(("limit", value))
            return self
        select_expr = _ensure_select_expression(builder, error_message="LIMIT only valid for SELECT.")
        builder.set_expression(select_expr.limit(exp.convert(value), copy=False))
        return self

    def approx_limit(self, value: int, *, target_accuracy: int | None = None) -> Self:
        self.limit(value)
        hints = getattr(self, "_hints", None)
        if isinstance(hints, list):
            hints.append({"location": "approx_limit", "target_accuracy": target_accuracy})
        return self

    def offset(self, value: int) -> Self:
        builder = cast("QueryBuilder", self)
        if (
            type(value) is int
            and builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("select",)
        ):
            builder._shape_ops.append(("offset", value))
            return self
        select_expr = _ensure_select_expression(builder, error_message="OFFSET only valid for SELECT.")
        builder.set_expression(select_expr.offset(exp.convert(value), copy=False))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class WhereClauseMixin:
    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...
    def where(
        self,
        condition: Union[str, exp.Expr, tuple[str, Any], tuple[str, str, Any], "ColumnExpression", SQL],
        *values: Any,
        operator: str | None = None,
        **kwargs: Any,
    ) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if current_expr is None:
            msg = "Cannot add WHERE clause: expression is not initialized."
            raise SQLBuilderError(msg)

        if isinstance(current_expr, exp.Delete) and not current_expr.args.get("this"):
            msg = "WHERE clause requires a table to be set. Use from() to set the table first."
            raise SQLBuilderError(msg)

        where_expr = self._process_where_condition(condition, values, operator, kwargs)
        return self._attach_where_expr(where_expr)

    def where_eq(self, column: str | exp.Column, value: Any) -> Self:
        builder = cast("QueryBuilder", self)
        if value is None:
            if _record_lazy_where_null(builder, "where_is_null", column):
                return self
        elif _record_lazy_where_comparison(builder, "where_eq", column, value):
            return self
        return self._attach_where_expr(self._equality_condition(column, value, negate=False))

    def where_neq(self, column: str | exp.Column, value: Any) -> Self:
        builder = cast("QueryBuilder", self)
        if value is None:
            if _record_lazy_where_null(builder, "where_is_not_null", column):
                return self
        elif _record_lazy_where_comparison(builder, "where_neq", column, value):
            return self
        return self._attach_where_expr(self._equality_condition(column, value, negate=True))

    def where_lt(self, column: str | exp.Column, value: Any) -> Self:
        if _record_lazy_where_comparison(cast("QueryBuilder", self), "where_lt", column, value):
            return self
        return self._attach_where_expr(self._create_parameterized_condition(column, value, expr_lt))

    def where_lte(self, column: str | exp.Column, value: Any) -> Self:
        if _record_lazy_where_comparison(cast("QueryBuilder", self), "where_lte", column, value):
            return self
        return self._attach_where_expr(self._create_parameterized_condition(column, value, expr_lte))

    def where_gt(self, column: str | exp.Column, value: Any) -> Self:
        if _record_lazy_where_comparison(cast("QueryBuilder", self), "where_gt", column, value):
            return self
        return self._attach_where_expr(self._create_parameterized_condition(column, value, expr_gt))

    def where_gte(self, column: str | exp.Column, value: Any) -> Self:
        if _record_lazy_where_comparison(cast("QueryBuilder", self), "where_gte", column, value):
            return self
        return self._attach_where_expr(self._create_parameterized_condition(column, value, expr_gte))

    def where_between(self, column: str | exp.Column, low: Any, high: Any) -> Self:
        return self._attach_where_expr(self._build_between_condition(column, low, high))

    def where_like(self, column: str | exp.Column, pattern: Any, escape: str | None = None) -> Self:
        if (
            escape is None
            and type(pattern) is str
            and _record_lazy_where_comparison(cast("QueryBuilder", self), "where_like", column, pattern)
        ):
            return self
        return self._attach_where_expr(self._build_like_condition(column, pattern, escape))

    def where_not_like(self, column: str | exp.Column, pattern: str) -> Self:
        return self._attach_where_expr(self._create_parameterized_condition(column, pattern, expr_not_like))

    def where_ilike(self, column: str | exp.Column, pattern: str) -> Self:
        return self._attach_where_expr(self._create_parameterized_condition(column, pattern, _expr_ilike))

    def where_is_null(self, column: str | exp.Column) -> Self:
        if _record_lazy_where_null(cast("QueryBuilder", self), "where_is_null", column):
            return self
        return self._attach_where_expr(self._build_is_null_condition(column))

    def where_is_not_null(self, column: str | exp.Column) -> Self:
        if _record_lazy_where_null(cast("QueryBuilder", self), "where_is_not_null", column):
            return self
        return self._attach_where_expr(self._build_is_not_null_condition(column))

    def where_in(self, column: str | exp.Column, values: Any) -> Self:
        return self._attach_where_expr(self._build_in_condition(column, values))

    def where_not_in(self, column: str | exp.Column, values: Any) -> Self:
        return self._attach_where_expr(self._build_not_in_condition(column, values))

    def where_any(self, column: str | exp.Column, subquery: Any) -> Self:
        return self._attach_where_expr(self._build_any_condition(column, subquery))

    def where_not_any(self, column: str | exp.Column, subquery: Any) -> Self:
        return self._attach_where_expr(self._build_not_any_condition(column, subquery))

    def where_exists(self, subquery: Any) -> Self:
        return self._attach_where_expr(self._build_exists_condition(subquery))

    def where_not_exists(self, subquery: Any) -> Self:
        return self._attach_where_expr(self._build_not_exists_condition(subquery))

    def where_like_any(self, column: str | exp.Column, patterns: list[str]) -> Self:
        conditions = [self._create_parameterized_condition(column, pattern, _expr_like_exp) for pattern in patterns]
        or_condition = self._create_or_expression(conditions)
        return self._attach_where_expr(or_condition)

    def or_where_eq(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._equality_condition(column, value, negate=False))

    def or_where_neq(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._equality_condition(column, value, negate=True))

    def or_where_lt(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, value, expr_lt))

    def or_where_lte(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, value, expr_lte))

    def or_where_gt(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, value, expr_gt))

    def or_where_gte(self, column: str | exp.Column, value: Any) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, value, expr_gte))

    def or_where_between(self, column: str | exp.Column, low: Any, high: Any) -> Self:
        return self._combine_with_or(self._build_between_condition(column, low, high))

    def or_where_like(self, column: str | exp.Column, pattern: Any, escape: str | None = None) -> Self:
        return self._combine_with_or(self._build_like_condition(column, pattern, escape))

    def or_where_not_like(self, column: str | exp.Column, pattern: str) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, pattern, expr_not_like))

    def or_where_ilike(self, column: str | exp.Column, pattern: str) -> Self:
        return self._combine_with_or(self._create_parameterized_condition(column, pattern, _expr_ilike))

    def or_where_is_null(self, column: str | exp.Column) -> Self:
        return self._combine_with_or(self._build_is_null_condition(column))

    def or_where_is_not_null(self, column: str | exp.Column) -> Self:
        return self._combine_with_or(self._build_is_not_null_condition(column))

    def or_where_null(self, column: str | exp.Column) -> Self:
        return self.or_where_is_null(column)

    def or_where_not_null(self, column: str | exp.Column) -> Self:
        return self.or_where_is_not_null(column)

    def or_where_in(self, column: str | exp.Column, values: Any) -> Self:
        return self._combine_with_or(self._build_in_condition(column, values))

    def or_where_not_in(self, column: str | exp.Column, values: Any) -> Self:
        return self._combine_with_or(self._build_not_in_condition(column, values))

    def or_where_any(self, column: str | exp.Column, subquery: Any) -> Self:
        return self._combine_with_or(self._build_any_condition(column, subquery))

    def or_where_not_any(self, column: str | exp.Column, subquery: Any) -> Self:
        return self._combine_with_or(self._build_not_any_condition(column, subquery))

    def or_where_exists(self, subquery: Any) -> Self:
        return self._combine_with_or(self._build_exists_condition(subquery))

    def or_where_not_exists(self, subquery: Any) -> Self:
        return self._combine_with_or(self._build_not_exists_condition(subquery))

    def where_or(self, *conditions: str | tuple[str, Any] | tuple[str, str, Any] | exp.Expr) -> Self:
        if not conditions:
            msg = "where_or() requires at least one condition"
            raise SQLBuilderError(msg)

        builder = cast("QueryBuilder", self)
        if builder.get_expression() is None:
            msg = "Cannot add WHERE OR clause: expression is not initialized."
            raise SQLBuilderError(msg)

        processed_conditions = [self._process_where_condition(condition, (), None, {}) for condition in conditions]
        or_condition = self._create_or_expression(processed_conditions)
        return self._attach_where_expr(or_condition)

    def or_where(
        self,
        condition: Union[str, exp.Expr, exp.Condition, tuple[str, Any], tuple[str, str, Any], "ColumnExpression", SQL],
        *values: Any,
        operator: str | None = None,
        **kwargs: Any,
    ) -> Self:
        or_condition = self._process_where_condition(condition, values, operator, kwargs)
        return self._combine_with_or(or_condition)

    def _attach_where_expr(self, where_expr: exp.Expr) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if current_expr is None:
            msg = "Cannot add WHERE clause: expression is not initialized."
            raise SQLBuilderError(msg)

        if isinstance(current_expr, exp.Delete) and not current_expr.args.get("this"):
            msg = "WHERE clause requires a table to be set. Use from() to set the table first."
            raise SQLBuilderError(msg)

        if isinstance(current_expr, (exp.Select, exp.Update, exp.Delete)):
            updated_expr = current_expr.where(where_expr, copy=False)
            builder.set_expression(updated_expr)
            return self
        msg = f"WHERE clause not supported for {type(current_expr).__name__}"
        raise SQLBuilderError(msg)

    def _equality_condition(self, column: str | exp.Column, value: Any, *, negate: bool) -> exp.Expr:
        """Build ``column = :param`` / ``column <> :param``, or a NULL test for ``None``.

        ``column = NULL`` is never true, so ``None`` renders ``IS NULL`` /
        ``NOT ... IS NULL`` instead of binding a NULL parameter.
        """
        if value is None:
            return self._build_is_not_null_condition(column) if negate else self._build_is_null_condition(column)
        return self._create_parameterized_condition(column, value, expr_neq if negate else expr_eq)

    def _parse_predicate_column(self, column: Any) -> exp.Expr:
        if type(column) is exp.Column:
            return column
        builder = cast("QueryBuilder", self)
        return parse_column_expression(column, builder, dialect=builder.dialect, allow_alias=False)

    def _create_parameterized_condition(
        self, column: str | exp.Column, value: Any, condition_factory: "Callable[[exp.Expr, exp.Expr], exp.Expr]"
    ) -> exp.Expr:
        builder = cast("QueryBuilder", self)
        col_expr = (
            column
            if type(column) is exp.Column
            else parse_column_expression(column, builder, dialect=builder.dialect, allow_alias=False)
        )
        column_name = col_expr.name if isinstance(col_expr, exp.Column) else extract_column_name(column)
        resolved = resolve_value_expression(value, self, column_name)
        if resolved is not None:
            return condition_factory(col_expr, resolved)
        param_name = builder._bind_unique_parameter(value, column_name)
        return condition_factory(col_expr, exp.Placeholder(this=param_name))

    def _current_where_clause(self) -> exp.Where | None:
        builder = cast("QueryBuilder", self)
        expression = builder.get_expression()
        if isinstance(expression, (exp.Select, exp.Update, exp.Delete)):
            where_clause = expression.args.get("where")
            if isinstance(where_clause, exp.Where):
                return where_clause
        return None

    def _combine_with_or(self, new_condition: exp.Expr) -> Self:
        builder = cast("QueryBuilder", self)
        expression = builder.get_expression()
        if expression is None or not isinstance(expression, (exp.Select, exp.Update, exp.Delete)):
            msg = "OR WHERE clause not supported for current expression. Use where() first."
            raise SQLBuilderError(msg)

        where_clause = self._current_where_clause()
        if where_clause is None or where_clause.this is None:
            msg = "Cannot add OR WHERE clause: no existing WHERE clause found. Use where() before or_where()."
            raise SQLBuilderError(msg)

        merged_condition = builder._merge_subquery_fragments(new_condition)
        combined_condition = exp.Or(this=where_clause.this, expression=merged_condition)
        where_clause.set("this", combined_condition)
        builder.set_expression(expression)
        return self

    def _handle_in_operator(self, column_exp: exp.Expr, value: Any, column_name: str = "column") -> exp.Expr:
        builder = cast("QueryBuilder", self)
        if isinstance(value, (QueryBuilder, exp.Expr)):
            subquery_expr = self._normalize_subquery_expression(value, builder)
            return exp.In(this=column_exp, expressions=[subquery_expr])
        resolved = resolve_value_expression(value, self, column_name)
        if resolved is not None:
            return exp.In(this=column_exp, expressions=[resolved])
        if is_iterable_parameters(value):
            if len(value) == 0:
                return exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(0))
            elements: list[exp.Expr] = []
            for index, element in enumerate(value):
                name_seed = column_name if len(value) == 1 else f"{column_name}_{index + 1}"
                resolved_element = resolve_value_expression(element, self, name_seed)
                if resolved_element is not None:
                    elements.append(resolved_element)
                    continue
                param_name = builder._bind_unique_parameter(element, name_seed)
                elements.append(exp.Placeholder(this=param_name))
            return exp.In(this=column_exp, expressions=elements)

        param_name = builder._bind_unique_parameter(value, column_name)
        return exp.In(this=column_exp, expressions=[exp.Placeholder(this=param_name)])

    def _handle_not_in_operator(self, column_exp: exp.Expr, value: Any, column_name: str = "column") -> exp.Expr:
        if is_iterable_parameters(value) and len(value) == 0:
            return exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(1))
        return exp.Not(this=self._handle_in_operator(column_exp, value, column_name=column_name))

    def _handle_is_operator(self, column_exp: exp.Expr, value: Any) -> exp.Expr:
        value_expr = exp.Null() if value is None else exp.convert(value)
        return exp.Is(this=column_exp, expression=value_expr)

    def _handle_is_not_operator(self, column_exp: exp.Expr, value: Any) -> exp.Expr:
        value_expr = exp.Null() if value is None else exp.convert(value)
        return exp.Not(this=exp.Is(this=column_exp, expression=value_expr))

    def _handle_between_operator(self, column_exp: exp.Expr, value: Any, column_name: str = "column") -> exp.Expr:
        if is_iterable_parameters(value) and len(value) == BETWEEN_BOUND_COUNT:
            low, high = value
            return exp.Between(
                this=column_exp,
                low=self._between_bound(low, f"{column_name}_low"),
                high=self._between_bound(high, f"{column_name}_high"),
            )
        msg = f"BETWEEN operator requires a tuple of two values, got {type(value).__name__}"
        raise SQLBuilderError(msg)

    def _handle_not_between_operator(self, column_exp: exp.Expr, value: Any, column_name: str = "column") -> exp.Expr:
        if is_iterable_parameters(value) and len(value) == BETWEEN_BOUND_COUNT:
            low, high = value
            return exp.Not(
                this=exp.Between(
                    this=column_exp,
                    low=self._between_bound(low, f"{column_name}_low"),
                    high=self._between_bound(high, f"{column_name}_high"),
                )
            )
        msg = f"NOT BETWEEN operator requires a tuple of two values, got {type(value).__name__}"
        raise SQLBuilderError(msg)

    def _between_bound(self, value: Any, name_seed: str) -> exp.Expr:
        resolved = resolve_value_expression(value, self, name_seed)
        if resolved is not None:
            return resolved
        builder = cast("QueryBuilder", self)
        param_name = builder._bind_unique_parameter(value, name_seed)
        return exp.Placeholder(this=param_name)

    def _any_comparison(self, column_expr: exp.Expr, values: Any, column_name: str, *, negate: bool) -> exp.Expr:
        """Build ``column = ANY(...)``, or ``NOT (column = ANY(...))`` when negated.

        ``column <> ANY(...)`` is true when any element differs, so negation wraps
        the ``= ANY`` comparison, matching ``NotAnyCollectionFilter``. Value lists
        bind one parameter per element inside ``ARRAY[...]``.
        """
        any_expr = exp.EQ(this=column_expr, expression=self._any_operand(values, column_name, negate=negate))
        return exp.Not(this=any_expr) if negate else any_expr

    def _any_operand(self, values: Any, column_name: str, *, negate: bool) -> exp.Expr:
        builder = cast("QueryBuilder", self)
        error_context = "WHERE NOT ANY" if negate else "WHERE ANY"
        parameter_suffix = "not_any" if negate else "any"
        if isinstance(values, QueryBuilder):
            return exp.Any(this=self._normalize_subquery_expression(values, builder))
        if isinstance(values, exp.Expr):
            return exp.Any(this=builder._merge_subquery_fragments(values))
        if isinstance(values, SQL):

            def parse_any_sql(sql_text: str) -> exp.Expr:
                parsed: exp.Expr | None = exp.maybe_parse(sql_text, dialect=builder.dialect)
                if parsed is None:
                    msg = f"Unsupported type for 'values' in {error_context}"
                    raise SQLBuilderError(msg)
                return parsed

            return exp.Any(this=extract_sql_object_expression(values, builder=self, parse_sql=parse_any_sql))
        resolved = resolve_value_expression(values, self, column_name)
        if resolved is not None:
            return exp.Any(this=resolved)
        if isinstance(values, str):
            msg = f"{error_context} does not accept a string; pass a list of values, or a query builder for a subquery"
            raise SQLBuilderError(msg)
        if not isinstance(values, Iterable) or isinstance(values, (bytes, bytearray, Mapping)):
            msg = f"Unsupported type for 'values' in {error_context}"
            raise SQLBuilderError(msg)
        placeholders: list[exp.Expr] = []
        values_list = list(values)
        for index, element in enumerate(values_list):
            resolved_element = resolve_value_expression(element, self, column_name)
            if resolved_element is not None:
                placeholders.append(resolved_element)
                continue
            name_seed = column_name if len(values_list) == 1 else f"{column_name}_{parameter_suffix}_{index + 1}"
            param_name = builder._bind_unique_parameter(element, name_seed)
            placeholders.append(exp.Placeholder(this=param_name))
        return exp.Any(this=exp.Paren(this=exp.Array(expressions=placeholders)))

    def _create_any_condition(self, column_expr: exp.Expr, values: Any, column_name: str) -> exp.Expr:
        return self._any_comparison(column_expr, values, column_name, negate=False)

    def _create_not_any_condition(self, column_expr: exp.Expr, values: Any, column_name: str) -> exp.Expr:
        return self._any_comparison(column_expr, values, column_name, negate=True)

    def _normalize_subquery_expression(self, subquery: Any, builder: QueryBuilder) -> exp.Expr:
        if isinstance(subquery, QueryBuilder):
            subquery_builder = subquery
            parsed_subquery = subquery_builder._build_final_expression(copy=True)
            parameters: Any = subquery_builder.parameters
            if isinstance(parameters, dict):
                param_mapping = builder._merge_parameter_dict(parameters)
                if param_mapping:
                    parsed_subquery = builder._update_placeholders(parsed_subquery, param_mapping)
            elif isinstance(parameters, (list, tuple)):
                for param_value in parameters:
                    builder.add_parameter(param_value)
            elif parameters is not None:
                builder.add_parameter(parameters)
            return exp.paren(parsed_subquery, copy=False)

        if isinstance(subquery, SQL):

            def parse_subquery(sql_text: str) -> exp.Expr:
                parsed_from_sql: exp.Expr | None = exp.maybe_parse(sql_text, dialect=builder.dialect)
                if parsed_from_sql is None:
                    msg = f"Could not parse subquery SQL: {sql_text}"
                    raise SQLBuilderError(msg)
                return parsed_from_sql

            return extract_sql_object_expression(subquery, builder=self, parse_sql=parse_subquery)

        if isinstance(subquery, exp.Expr):
            return builder._merge_subquery_fragments(subquery.copy())

        msg = f"Unsupported subquery type: {type(subquery).__name__}"
        raise SQLBuilderError(msg)

    def _create_or_expression(self, conditions: "list[exp.Expr]") -> exp.Expr:
        if not conditions:
            msg = "OR expression requires at least one condition"
            raise SQLBuilderError(msg)

        return exp.or_(*conditions, copy=False)

    def _process_tuple_condition(self, condition: "tuple[Any, ...]") -> exp.Expr:
        if len(condition) == PAIR_LENGTH:
            return self._equality_condition(condition[0], condition[1], negate=False)

        if len(condition) != TRIPLE_LENGTH:
            msg = f"Condition tuple must have 2 or 3 elements, got {len(condition)}"
            raise SQLBuilderError(msg)

        column_raw: Any = condition[0]
        operator: Any = condition[1]
        value: Any = condition[2]
        operator_upper = str(operator).upper()
        column_expr = self._parse_predicate_column(column_raw)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column_raw)

        if value is None and operator_upper in _EQUALITY_OPERATORS:
            return self._equality_condition(column_raw, value, negate=operator_upper in {"!=", "<>"})
        if operator_upper in _SIMPLE_OPERATOR_MAP:
            return self._create_parameterized_condition(column_raw, value, _SIMPLE_OPERATOR_MAP[operator_upper])

        if operator_upper == "IN":
            return self._handle_in_operator(column_expr, value, column_name)
        if operator_upper == "NOT IN":
            return self._handle_not_in_operator(column_expr, value, column_name)
        if operator_upper == "IS":
            return self._handle_is_operator(column_expr, value)
        if operator_upper == "IS NOT":
            return self._handle_is_not_operator(column_expr, value)
        if operator_upper == "BETWEEN":
            return self._handle_between_operator(column_expr, value, column_name)
        if operator_upper == "NOT BETWEEN":
            return self._handle_not_between_operator(column_expr, value, column_name)

        msg = f"Unsupported operator: {operator}"
        raise SQLBuilderError(msg)

    def _process_where_condition(
        self,
        condition: Union[str, exp.Expr, tuple[str, Any], tuple[str, str, Any], "ColumnExpression", SQL],
        values: tuple[Any, ...],
        operator: str | None,
        kwargs: dict[str, Any],
    ) -> exp.Expr:
        builder = cast("QueryBuilder", self)

        if values or kwargs:
            if not isinstance(condition, str):
                msg = "When values are provided, condition must be a string"
                raise SQLBuilderError(msg)

            resolved_dialect = _normalize_dialect(builder.dialect)
            param_info = (
                _PARAMETER_VALIDATOR.extract_parameters(condition, dialect=resolved_dialect)
                if resolved_dialect is not None
                else _PARAMETER_VALIDATOR.extract_parameters(condition)
            )

            if param_info:
                param_dict = dict(kwargs)
                positional_params = [
                    info
                    for info in param_info
                    if info.style
                    in {
                        ParameterStyle.NUMERIC,
                        ParameterStyle.POSITIONAL_COLON,
                        ParameterStyle.POSITIONAL_PYFORMAT,
                        ParameterStyle.QMARK,
                    }
                ]

                if len(values) != len(positional_params):
                    msg = (
                        "Parameter count mismatch: condition has "
                        f"{len(positional_params)} positional placeholders, got {len(values)} values"
                    )
                    raise SQLBuilderError(msg)

                for param, value in zip(positional_params, values, strict=True):
                    param_dict[f"param_{param.ordinal}"] = value

                condition = SQL(condition, param_dict)
            elif len(values) == 1 and not kwargs:
                if operator is not None:
                    return self._process_tuple_condition((condition, operator, values[0]))
                return self._process_tuple_condition((condition, values[0]))
            else:
                msg = f"Cannot bind parameters to condition without placeholders: {condition}"
                raise SQLBuilderError(msg)

        if isinstance(condition, str):
            return parse_condition_expression(condition, builder)
        if isinstance(condition, exp.Expr):
            return builder._merge_subquery_fragments(
                _normalize_condition_expression(parse_condition_expression(condition, builder))
            )
        if isinstance(condition, tuple):
            return self._process_tuple_condition(condition)
        if isinstance(condition, QueryBuilder):
            expression_attr = condition._expression
            if expression_attr is None:
                msg = "Column expression is missing underlying sqlglot expression."
                raise SQLBuilderError(msg)
            return _normalize_condition_expression(expression_attr)
        if isinstance(condition, (Column, FunctionColumn, ColumnExpression)):
            merged_expr = builder._merge_subquery_fragments(
                _normalize_condition_expression(condition.sqlglot_expression)
            )
            return builder._parameterize_expression(merged_expr)
        if isinstance(condition, SQL):
            return _normalize_condition_expression(
                extract_sql_object_expression(
                    condition, builder=self, parse_sql=lambda sql_text: parse_condition_expression(sql_text, builder)
                )
            )

        msg = f"Unsupported condition type: {type(condition).__name__}"
        raise SQLBuilderError(msg)

    def _build_between_condition(self, column: str | exp.Column, low: Any, high: Any) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        return self._handle_between_operator(column_expr, (low, high), column_name)

    def _build_like_condition(self, column: str | exp.Column, pattern: Any, escape: str | None) -> exp.Expr:
        builder = cast("QueryBuilder", self)
        column_expr = (
            column
            if type(column) is exp.Column
            else parse_column_expression(column, builder, dialect=builder.dialect, allow_alias=False)
        )
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        resolved = resolve_value_expression(pattern, self, column_name)
        operand: exp.Expr
        if resolved is not None:
            operand = resolved
        else:
            param_name = builder._bind_unique_parameter(pattern, column_name)
            operand = exp.Placeholder(this=param_name)
        if escape is not None:
            return exp.Escape(this=exp.Like(this=column_expr, expression=operand), expression=exp.convert(str(escape)))
        return column_expr.like(operand)

    def _build_is_null_condition(self, column: str | exp.Column) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        return column_expr.is_(exp.null())

    def _build_is_not_null_condition(self, column: str | exp.Column) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        return column_expr.is_(exp.null()).not_()

    def _build_in_condition(self, column: str | exp.Column, values: Any) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        return self._handle_in_operator(column_expr, values, column_name)

    def _build_not_in_condition(self, column: str | exp.Column, values: Any) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        return self._handle_not_in_operator(column_expr, values, column_name)

    def _build_any_condition(self, column: str | exp.Column, subquery: Any) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        return self._create_any_condition(column_expr, subquery, column_name)

    def _build_not_any_condition(self, column: str | exp.Column, subquery: Any) -> exp.Expr:
        column_expr = self._parse_predicate_column(column)
        column_name = column_expr.name if isinstance(column_expr, exp.Column) else extract_column_name(column)
        return self._create_not_any_condition(column_expr, subquery, column_name)

    def _build_exists_condition(self, subquery: Any) -> exp.Expr:
        builder = cast("QueryBuilder", self)
        return exp.Exists(this=self._normalize_subquery_expression(subquery, builder))

    def _build_not_exists_condition(self, subquery: Any) -> exp.Expr:
        return exp.Not(this=self._build_exists_condition(subquery))


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class HavingClauseMixin:
    __slots__ = ()

    def having(
        self,
        condition: "str | exp.Expr | exp.Condition | tuple[str, Any] | tuple[str, str, Any] | ColumnExpression | SQL",
    ) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if current_expr is None or not isinstance(current_expr, exp.Select):
            return self

        if isinstance(condition, tuple):
            where_mixin = cast("WhereClauseMixin", self)
            having_expr = where_mixin._process_tuple_condition(condition)
        else:
            having_expr = builder._merge_subquery_fragments(parse_condition_expression(condition, builder))

        builder.set_expression(current_expr.having(having_expr, copy=False))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class PivotClauseMixin:
    __slots__ = ()

    def pivot(
        self,
        aggregate_function: str | exp.Expr,
        aggregate_column: str | exp.Expr,
        pivot_column: str | exp.Expr,
        pivot_values: list[str | int | float | exp.Expr],
        alias: str | None = None,
    ) -> "Select":
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if not isinstance(current_expr, exp.Select):
            msg = "Pivot can only be applied to a Select expression managed by SelectBuilder."
            raise TypeError(msg)

        agg_name = aggregate_function if isinstance(aggregate_function, str) else aggregate_function.name
        agg_column = _coerce_column(aggregate_column)
        pivot_col_expr = _coerce_column(pivot_column)

        pivot_agg_expr = exp.func(agg_name, agg_column, copy=not isinstance(aggregate_column, exp.Expr))

        pivot_value_exprs: list[exp.Expr] = []
        for raw_value in pivot_values:
            if isinstance(raw_value, exp.Expr):
                pivot_value_exprs.append(raw_value)
            elif isinstance(raw_value, (str, int, float)):
                pivot_value_exprs.append(exp.convert(raw_value))
            else:
                pivot_value_exprs.append(exp.convert(str(raw_value)))

        in_expr = exp.In(this=pivot_col_expr, expressions=pivot_value_exprs)
        pivot_node = exp.Pivot(expressions=[pivot_agg_expr], fields=[in_expr], unpivot=False)

        if alias:
            pivot_node.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))

        from_clause = current_expr.args.get("from_")
        if from_clause and isinstance(from_clause, exp.From):
            table = from_clause.this
            if isinstance(table, exp.Table):
                existing = table.args.get("pivots", [])
                existing.append(pivot_node)
                table.set("pivots", existing)

        return cast("Select", self)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class UnpivotClauseMixin:
    __slots__ = ()

    def unpivot(
        self,
        value_column_name: str,
        name_column_name: str,
        columns_to_unpivot: list[str | exp.Expr],
        alias: str | None = None,
    ) -> "Select":
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if not isinstance(current_expr, exp.Select):
            msg = "Unpivot can only be applied to a Select expression managed by Select."
            raise TypeError(msg)

        value_identifier = exp.to_identifier(value_column_name)
        name_identifier = exp.to_identifier(name_column_name)

        unpivot_columns: list[exp.Expr] = []
        for column in columns_to_unpivot:
            if isinstance(column, exp.Expr):
                unpivot_columns.append(column)
            elif isinstance(column, str):
                unpivot_columns.append(extract_expression(column))
            else:
                unpivot_columns.append(exp.column(str(column), copy=False))

        in_expr = exp.In(this=name_identifier, expressions=unpivot_columns)
        unpivot_node = exp.Pivot(expressions=[value_identifier], fields=[in_expr], unpivot=True)

        if alias:
            unpivot_node.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))

        from_clause = current_expr.args.get("from_")
        if from_clause and isinstance(from_clause, exp.From):
            table = from_clause.this
            if isinstance(table, exp.Table):
                existing = table.args.get("pivots", [])
                existing.append(unpivot_node)
                table.set("pivots", existing)

        return cast("Select", self)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class CommonTableExpressionMixin:
    """Mixin for Common Table Expression (CTE) support.

    CTE functionality is provided directly by :class:`~sqlspec.builder._base.QueryBuilder`.
    This class is retained for backward compatibility.
    """

    __slots__ = ()


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class SetOperationMixin:
    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...
    def set_parameters(self, parameters: dict[str, Any]) -> None: ...

    dialect: Any = None

    def union(self, other: Any, all_: bool = False) -> Self:
        return self._combine_with_other(other, operator="union", distinct=not all_)

    def intersect(self, other: Any) -> Self:
        return self._combine_with_other(other, operator="intersect", distinct=True)

    def except_(self, other: Any) -> Self:
        return self._combine_with_other(other, operator="except", distinct=True)

    def _combine_with_other(self, other: Any, *, operator: str, distinct: bool) -> Self:
        builder = cast("QueryBuilder", self)

        if not isinstance(other, QueryBuilder):
            msg = "Set operations require another SQLSpec query builder."
            raise SQLBuilderError(msg)

        other_builder = other
        left_expr = builder._build_final_expression(copy=True)
        right_expr = other_builder._build_final_expression(copy=True)

        merged_parameters: dict[str, Any] = dict(builder.parameters)
        rename_map: dict[str, str] = {}
        for param_name, param_value in other_builder.parameters.items():
            target_name = param_name
            if target_name in merged_parameters:
                counter = 1
                while True:
                    candidate = f"{param_name}_right_{counter}"
                    if candidate not in merged_parameters:
                        target_name = candidate
                        break
                    counter += 1
                rename_map[param_name] = target_name
            merged_parameters[target_name] = param_value

        if rename_map:
            right_expr = builder._update_placeholders(right_expr, rename_map)

        left_with = left_expr.args.pop("with_", None)
        right_with = right_expr.args.pop("with_", None)

        combined: exp.Expr
        if operator == "union":
            combined = exp.union(left_expr, right_expr, distinct=distinct, copy=False)
        elif operator == "intersect":
            combined = exp.intersect(left_expr, right_expr, distinct=distinct, copy=False)
        elif operator == "except":
            combined = exp.except_(left_expr, right_expr, copy=False)
        else:  # pragma: no cover
            msg = f"Unsupported set operation: {operator}"
            raise SQLBuilderError(msg)

        new_builder = builder._spawn_like_self()
        new_builder.set_expression(combined)
        new_builder.set_parameters(merged_parameters)

        _merge_set_operation_ctes(new_builder, builder, left_with, other_builder, right_with)
        if isinstance(new_builder, Select):
            merged_hints: list[dict[str, object]] = []
            for source_builder in (builder, other_builder):
                if isinstance(source_builder, Select):
                    for hint_entry in source_builder._hints:
                        if hint_entry not in merged_hints:
                            merged_hints.append(dict(hint_entry))
            new_builder._hints = merged_hints
        return cast("Self", new_builder)


TABLE_HINT_PATTERN: Final[str] = (
    r"(\b(?:FROM|JOIN)\s+)"
    r"((?:(?:\"[^\"]+\"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][\w$#]*)\.)*"
    r"(?:\"{0}\"|`{0}`|\[{0}\]|\b{0}\b))"
    r"(\s+(?:AS\s+)?(?:\"[^\"]+\"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][\w$#]*))?"
)


@mypyc_attr(allow_interpreted_subclasses=True)
class Select(
    QueryBuilder,
    WhereClauseMixin,
    OrderByClauseMixin,
    LimitOffsetClauseMixin,
    SelectClauseMixin,
    JoinClauseMixin,
    HavingClauseMixin,
    SetOperationMixin,
    CommonTableExpressionMixin,
    PivotClauseMixin,
    UnpivotClauseMixin,
    ExplainMixin,
):
    """Builder for SELECT queries.

    Provides a fluent interface for constructing SQL SELECT statements
    with parameter binding and validation.
    """

    __slots__ = ("_hints",)

    _SUPPORTS_LAZY_SHAPE: ClassVar[bool] = True

    def __init__(
        self,
        *columns: Any,
        dialect: "DialectType | None" = None,
        schema: dict[str, dict[str, str]] | None = None,
        enable_optimization: bool = True,
        optimize_joins: bool = True,
        optimize_predicates: bool = True,
        simplify_expressions: bool = False,
    ) -> None:
        """Initialize SELECT with optional columns.

        Args:
            *columns: Column names or expressions to select.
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

        self._hints: list[dict[str, object]] = []

        self._initialize_expression()

        if columns:
            self.select(*columns)

    def with_hint(
        self, hint: "str", *, location: "str" = "statement", table: "str | None" = None, dialect: "str | None" = None
    ) -> "Self":
        """Attach an optimizer or dialect-specific hint to the query.

        Args:
            hint: The raw hint string.
            location: Where to apply the hint ('statement', 'table').
            table: Table name if the hint is for a specific table.
            dialect: Restrict the hint to a specific dialect (optional).

        Returns:
            The current builder instance for method chaining.
        """
        validated_hint = _validate_hint_text(hint)
        if table is not None:
            _parse_alias_identifier(table)
        self._hints.append({"hint": validated_hint, "location": location, "table": table, "dialect": dialect})
        return self

    def for_update(
        self, *, skip_locked: bool = False, nowait: bool = False, of: "str | list[str] | None" = None
    ) -> "Self":
        """Add FOR UPDATE clause to SELECT statement for row-level locking.

        Args:
            skip_locked: Skip rows that are already locked (SKIP LOCKED)
            nowait: Return immediately if row is locked (NOWAIT)
            of: Table names/aliases to lock (FOR UPDATE OF table)

        Returns:
            Self for method chaining
        """
        return self._add_lock(update=True, skip_locked=skip_locked, nowait=nowait, of=of)

    def for_share(
        self, *, skip_locked: bool = False, nowait: bool = False, of: "str | list[str] | None" = None
    ) -> "Self":
        """Add FOR SHARE clause for shared row-level locking.

        Args:
            skip_locked: Skip rows that are already locked (SKIP LOCKED)
            nowait: Return immediately if row is locked (NOWAIT)
            of: Table names/aliases to lock (FOR SHARE OF table)

        Returns:
            Self for method chaining
        """
        return self._add_lock(update=False, skip_locked=skip_locked, nowait=nowait, of=of)

    def for_key_share(self) -> "Self":
        """Add FOR KEY SHARE clause (PostgreSQL-specific).

        FOR KEY SHARE is like FOR SHARE, but the lock is weaker:
        SELECT FOR UPDATE is blocked, but not SELECT FOR NO KEY UPDATE.

        Returns:
            Self for method chaining
        """
        return self._add_lock(update=False, key=True)

    def for_no_key_update(self) -> "Self":
        """Add FOR NO KEY UPDATE clause (PostgreSQL-specific).

        FOR NO KEY UPDATE is like FOR UPDATE, but the lock is weaker:
        it does not block SELECT FOR KEY SHARE commands that attempt to
        acquire a share lock on the same rows.

        Returns:
            Self for method chaining
        """
        return self._add_lock(update=True, key=True)

    def _extra_cache_key_state(self) -> Any:
        """Include hint metadata in builder cache keys."""
        if not self._hints:
            return None
        return tuple(
            (h.get("hint"), h.get("location"), h.get("table"), h.get("dialect"), h.get("target_accuracy"))
            for h in self._hints
        )

    def _prepare_expression_for_build(self, dialect: "DialectType" = None, *, copy: bool = True) -> exp.Expr:
        target_dialect = _normalize_dialect(dialect or self.dialect)
        base_expr = super()._prepare_expression_for_build(dialect=dialect, copy=True if self._hints else copy)
        if self._hints:
            statement_hints = [
                h["hint"]
                for h in self._hints
                if h.get("location") == "statement"
                and (
                    not h.get("dialect") or _normalize_dialect(cast("DialectType", h.get("dialect"))) == target_dialect
                )
            ]
            if statement_hints:
                target_select: exp.Expr = base_expr
                while isinstance(target_select, exp.SetOperation):
                    target_select = target_select.this
                if isinstance(target_select, exp.Select):
                    target_select.set(
                        "hint", exp.Hint(expressions=[_hint_expression(hint) for hint in statement_hints])
                    )
        return base_expr

    def _postprocess_built_sql(self, sql_string: str, dialect: "DialectType" = None) -> str:
        if not self._hints:
            return sql_string
        target_dialect = _normalize_dialect(dialect or self.dialect)
        modified_sql = sql_string
        for hint_dict in self._hints:
            if hint_dict.get("location") == "approx_limit":
                acc = hint_dict.get("target_accuracy")
                replacement = (
                    r"FETCH APPROX FIRST \1 ROWS ONLY"
                    if acc is None
                    else rf"FETCH APPROX FIRST \1 ROWS ONLY WITH TARGET ACCURACY {int(cast('int', acc))}"
                )
                modified_sql = _APPROX_LIMIT_FETCH_RE.sub(replacement, modified_sql, count=1)
                continue
            if (
                hint_dict.get("location") == "table"
                and hint_dict.get("table")
                and (
                    not hint_dict.get("dialect")
                    or _normalize_dialect(cast("DialectType", hint_dict.get("dialect"))) == target_dialect
                )
            ):
                table = str(hint_dict["table"])
                hint = str(hint_dict["hint"])
                modified_sql = _compile_table_hint_pattern(table).sub(
                    _TableHintReplacer(hint, table), modified_sql, count=1
                )
        return modified_sql

    def _has_sql_postprocessing(self) -> bool:
        return bool(self._hints)

    def _initialize_expression(self) -> None:
        """Initialize lazy shape state for SELECT without allocating an AST."""
        self._raw_expr = None
        self._shape_ops = [("select",)]
        self._shape_valid = True

    def _materialize_expression(self) -> exp.Select:
        """Materialize a SQLGlot Select AST from recorded shape operations."""
        expr = exp.Select()
        ops = self._shape_ops
        if not ops:
            return expr
        for op in ops:
            if len(op) == 1:
                continue
            op_name = op[0]
            if op_name == "select":
                for col in op[1]:
                    col_expr: exp.Expr = exp.Star() if col == "*" else _simple_column_expression(col)
                    expr = expr.select(col_expr, copy=False)
            elif op_name == "from":
                expr = expr.from_(_parse_table_reference(op[1], op[2], self.dialect), copy=False)
            elif op_name == "order_by":
                desc_arg: bool | None = True if op[2] else None
                for item in op[1]:
                    expr = expr.order_by(ordered(_simple_column_expression(item), desc=desc_arg), copy=False)
            elif op_name == "limit":
                expr = expr.limit(exp.convert(op[1]), copy=False)
            elif op_name == "offset":
                expr = expr.offset(exp.convert(op[1]), copy=False)
            else:
                condition = _build_where_shape_condition(op)
                if condition is not None:
                    expr = expr.where(condition, copy=False)
        return expr

    def _create_base_expression(self) -> exp.Select:
        """Create base SELECT expression."""
        return exp.Select()

    def _validate_select_expression(self) -> None:
        """Validate that current expression is a valid SELECT statement.

        Raises:
            SQLBuilderError: If expression is None or not a SELECT statement
        """
        if self._expression is None or not isinstance(self._expression, exp.Select):
            msg = "Locking clauses can only be applied to SELECT statements"
            raise SQLBuilderError(msg)

    def _add_lock(
        self,
        *,
        update: bool,
        key: bool = False,
        skip_locked: bool = False,
        nowait: bool = False,
        of: "str | list[str] | None" = None,
    ) -> "Self":
        self._validate_select_expression()
        if skip_locked and nowait:
            msg = "Cannot use both skip_locked and nowait"
            raise SQLBuilderError(msg)

        if not isinstance(self._expression, exp.Select):
            msg = "Locking clauses can only be applied to SELECT statements"
            raise SQLBuilderError(msg)
        select_expr = self._expression

        lock_args: dict[str, Any] = {"update": update}
        if key:
            lock_args["key"] = True

        if skip_locked:
            lock_args["wait"] = False
        elif nowait:
            lock_args["wait"] = True

        if of:
            tables = [of] if isinstance(of, str) else of
            lock_args["expressions"] = [exp.to_identifier(str(t), quoted=is_explicitly_quoted(t)) for t in tables]

        lock = exp.Lock(**lock_args)

        current_locks = select_expr.args.get("locks", [])
        current_locks.append(lock)
        select_expr.set("locks", current_locks)

        return self


@mypyc_attr(allow_interpreted_subclasses=False)
class _TableHintReplacer:
    __slots__ = ("_hint", "_table")

    def __init__(self, hint: str, table: str) -> None:
        self._hint = _validate_hint_text(hint)
        _parse_alias_identifier(table)
        self._table = table

    def __call__(self, match: "re.Match[str]") -> str:
        return f"{match.group(1)}/*+ {self._hint} */ {match.group(2)}{match.group(3) or ''}"


def _merge_set_operation_ctes(
    target_builder: QueryBuilder,
    left_builder: QueryBuilder,
    left_with: exp.Expr | None,
    right_builder: QueryBuilder,
    right_with: exp.Expr | None,
) -> None:
    """Attach operand CTEs and recursive flags onto a combined set-operation builder."""
    for source_builder, with_node in ((left_builder, left_with), (right_builder, right_with)):
        if not isinstance(with_node, exp.With):
            continue
        with_recursive = bool(with_node.args.get("recursive"))
        for cte in with_node.expressions:
            alias = target_builder._resolve_cte_alias(cte)
            source_cte = source_builder._with_ctes.get(alias)
            is_recursive = with_recursive or bool(source_cte is not None and source_cte.meta.get("recursive"))
            if alias in target_builder._with_ctes:
                existing = target_builder._with_ctes[alias]
                if existing != cte:
                    msg = f"CTE '{alias}' conflicts across set operation operands."
                    raise SQLBuilderError(msg)
                if is_recursive:
                    existing.meta["recursive"] = True
                continue
            cte_copy = cte.copy()
            cte_copy.meta["recursive"] = is_recursive
            target_builder._with_ctes[alias] = cte_copy


def _expr_like_exp(col: "exp.Expr", operand: "exp.Expr") -> "exp.Expr":
    return exp.Like(this=col, expression=operand)


_EQUALITY_OPERATORS: Final[frozenset[str]] = frozenset({"=", "==", "!=", "<>"})
_SIMPLE_OPERATOR_MAP: Final[dict[str, Any]] = {
    "=": expr_eq,
    "==": expr_eq,
    "!=": expr_neq,
    "<>": expr_neq,
    ">": expr_gt,
    ">=": expr_gte,
    "<": expr_lt,
    "<=": expr_lte,
    "LIKE": _expr_like_exp,
    "NOT LIKE": expr_not_like,
}


def _expr_ilike(col: "exp.Expr", operand: "exp.Expr") -> "exp.Expr":
    return cast("exp.Expr", col.ilike(operand))


def _normalize_condition_expression(expression: exp.Expr) -> exp.Expr:
    if isinstance(expression, exp.Alias) and isinstance(expression.this, exp.Expr):
        return expression.this
    return expression


def _ensure_select_expression(mixin: QueryBuilder, *, error_message: str, initialize: bool = True) -> exp.Select:
    expression = mixin.get_expression()
    if expression is None and initialize:
        mixin.set_expression(exp.Select())
        expression = mixin.get_expression()

    if not isinstance(expression, exp.Select):
        raise SQLBuilderError(error_message)

    return expression


def _validate_hint_text(hint: Any) -> str:
    if not isinstance(hint, str) or not hint.strip() or "\x00" in hint or "*/" in hint:
        msg = f"Invalid SQL hint: {hint!r}"
        raise SQLBuilderError(msg)
    return hint


def _hint_expression(hint: Any) -> exp.Expr:
    """Wrap a statement hint as verbatim text.

    Hint bodies such as ``INDEX(users idx_users_email)`` are not SQL expressions:
    parsing them fails or rewrites identifiers, so the text is emitted unchanged
    inside ``/*+ ... */``.
    """
    return exp.Var(this=_validate_hint_text(hint))


@lru_cache(maxsize=128)
def _compile_table_hint_pattern(table: str) -> re.Pattern[str]:
    """Compile and cache the table-hint replacement pattern for ``table``."""
    return re.compile(TABLE_HINT_PATTERN.format(re.escape(table)), re.IGNORECASE)


def _is_bare_table_identifier(value: Any) -> bool:
    if type(value) is not str:
        return False
    if not value.isascii() or not value.isidentifier():
        return False
    lowered = value.lower()
    return lowered not in _BARE_KEYWORDS and lowered != "as"


def _is_bare_alias_identifier(value: Any) -> bool:
    return type(value) is str and value.isascii() and value.isidentifier() and value.lower() != "as"


def _is_scalar_where_value(value: Any) -> bool:
    if (
        type(value) is str
        or type(value) is int
        or type(value) is float
        or type(value) is bool
        or type(value) is bytes
        or type(value) is bytearray
    ):
        return True
    return not isinstance(value, _SQL_VALUE_CARRIER_TYPES)


def _can_record_lazy_where(builder: QueryBuilder) -> bool:
    ops = builder._shape_ops
    if not ops:
        return False
    kind = ops[0][0]
    if kind == "delete":
        if not any(op[0] == "delete_from" for op in ops):
            msg = "WHERE clause requires a table to be set. Use from() to set the table first."
            raise SQLBuilderError(msg)
        return True
    return kind in {"select", "update"}


def _record_lazy_where_comparison(builder: QueryBuilder, op_name: str, column: str | exp.Column, value: Any) -> bool:
    if (
        not builder._shape_valid
        or builder._raw_expr is not None
        or builder._shape_ops is None
        or type(column) is not str
        or not _is_scalar_where_value(value)
        or not _is_simple_identifier(column)
    ):
        return False
    if not _can_record_lazy_where(builder):
        return False
    stripped = column.strip()
    col_name = stripped.rsplit(".", 1)[-1] if "." in stripped else stripped
    param_name = builder._bind_unique_parameter(value, col_name)
    builder._shape_ops.append((op_name, stripped, param_name))
    return True


def _record_lazy_where_null(builder: QueryBuilder, op_name: str, column: str | exp.Column) -> bool:
    if (
        not builder._shape_valid
        or builder._raw_expr is not None
        or builder._shape_ops is None
        or type(column) is not str
        or not _is_simple_identifier(column)
    ):
        return False
    if not _can_record_lazy_where(builder):
        return False
    builder._shape_ops.append((op_name, column.strip()))
    return True


def _build_where_shape_condition(op: tuple[Any, ...]) -> exp.Expr | None:
    op_name = op[0]
    if op_name == "where_eq":
        return exp.EQ(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_neq":
        return exp.NEQ(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_lt":
        return exp.LT(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_lte":
        return exp.LTE(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_gt":
        return exp.GT(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_gte":
        return exp.GTE(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_like":
        return exp.Like(this=_simple_column_expression(op[1]), expression=exp.Placeholder(this=op[2]))
    if op_name == "where_is_null":
        return exp.Is(this=_simple_column_expression(op[1]), expression=exp.Null())
    if op_name == "where_is_not_null":
        return exp.Not(this=exp.Is(this=_simple_column_expression(op[1]), expression=exp.Null()))
    return None
