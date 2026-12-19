"""Shared query modification utilities for SQL and builder classes.

This module provides pure functions for building SQL expressions that can be
shared by both the immutable SQL class and the mutable builder classes. All
functions are designed to be mypyc-compatible with no dynamic dispatch.

The utilities are organized in layers:
    - Expression factories: Create comparison expressions (eq, lt, like, etc.)
    - Condition builders: Create parameterized WHERE conditions
    - Expression modifiers: Apply WHERE, LIMIT, OFFSET to expressions
    - CTE utilities: Safe CTE extraction and reattachment
"""

import re
from collections.abc import Callable
from typing import Any, Final

from sqlglot import exp

from sqlspec.core._sqlglot_transforms import _outer_order
from sqlspec.exceptions import SQLSpecError

__all__ = (
    "apply_column_pruning",
    "apply_limit",
    "apply_offset",
    "apply_or_where",
    "apply_select_only",
    "apply_where",
    "create_between_condition",
    "create_condition",
    "create_exists_condition",
    "create_in_condition",
    "create_not_exists_condition",
    "create_not_in_condition",
    "expr_eq",
    "expr_gt",
    "expr_gte",
    "expr_ilike",
    "expr_is_not_null",
    "expr_is_null",
    "expr_like",
    "expr_lt",
    "expr_lte",
    "expr_neq",
    "expr_not_like",
    "extract_column_name",
    "is_valid_parameter_name",
    "parse_column_for_condition",
    "safe_modify_with_cte",
    "sanitize_parameter_name",
    "wrap_as_subquery",
)

ConditionFactory = Callable[[exp.Expr, exp.Expr], exp.Expr]
_COLUMN_SEGMENT_RE: Final["re.Pattern[str]"] = re.compile(r"\A[\w$-]+\Z", re.UNICODE)
_TABLE_QUALIFIED_PARTS: Final[int] = 2
_DATABASE_QUALIFIED_PARTS: Final[int] = 3
_CATALOG_QUALIFIED_PARTS: Final[int] = 4
_NON_PARAM_IDENT_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]+")


def expr_eq(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create equality expression: column = operand."""
    return exp.EQ(this=col, expression=operand)


def expr_neq(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create not-equal expression: column != operand."""
    return exp.NEQ(this=col, expression=operand)


def expr_lt(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create less-than expression: column < operand."""
    return exp.LT(this=col, expression=operand)


def expr_lte(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create less-than-or-equal expression: column <= operand."""
    return exp.LTE(this=col, expression=operand)


def expr_gt(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create greater-than expression: column > operand."""
    return exp.GT(this=col, expression=operand)


def expr_gte(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create greater-than-or-equal expression: column >= operand."""
    return exp.GTE(this=col, expression=operand)


def expr_like(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create LIKE expression: column LIKE operand."""
    return exp.Like(this=col, expression=operand)


def expr_not_like(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create NOT LIKE expression: NOT (column LIKE operand)."""
    return exp.Not(this=exp.Like(this=col, expression=operand))


def expr_ilike(col: exp.Expr, operand: exp.Expr) -> exp.Expr:
    """Create case-insensitive LIKE expression: column ILIKE operand."""
    return exp.ILike(this=col, expression=operand)


def expr_is_null(col: exp.Expr, _operand: exp.Expr) -> exp.Expr:
    """Create IS NULL expression: column IS NULL.

    Note: operand is ignored but kept for consistent factory signature.
    """
    return exp.Is(this=col, expression=exp.null())


def expr_is_not_null(col: exp.Expr, _operand: exp.Expr) -> exp.Expr:
    """Create IS NOT NULL expression: column IS NOT NULL.

    Note: operand is ignored but kept for consistent factory signature.
    """
    return exp.Not(this=exp.Is(this=col, expression=exp.null()))


def is_valid_parameter_name(name: object) -> bool:
    """Return whether a value is an ASCII identifier or a positional number usable as a bind name.

    Args:
        name: Candidate parameter name.

    Returns:
        ``True`` for strings matching ``[A-Za-z_][A-Za-z0-9_]*`` or ``[0-9]+``.
    """
    return isinstance(name, str) and bool(name) and name.isascii() and (name.isidentifier() or name.isdigit())


def sanitize_parameter_name(name: str) -> str:
    """Normalize a column or key label into an ASCII identifier usable as a bind parameter name.

    Labels that are already ASCII identifiers are returned unchanged. Other
    labels have each run of non-word characters collapsed to an underscore so
    the generated placeholder matches named-parameter grammar on every dialect.

    Args:
        name: Column name, mapping key, or other label.

    Returns:
        A nonempty ASCII identifier.
    """
    if name and name.isascii() and name.isidentifier():
        return name
    cleaned = _NON_PARAM_IDENT_RE.sub("_", name).strip("_")
    if not cleaned:
        return "p_param"
    if cleaned[0].isdigit():
        return f"p_{cleaned}"
    return cleaned


def parse_column_for_condition(column: str | exp.Column | exp.Expr) -> exp.Expr:
    """Parse column specification for use in conditions.

    Fast-paths simple ASCII column identifiers (``col`` and ``table.col``)
    directly to ``exp.Column`` without regex validation or ``exp.column``
    parsing overhead, falling back to full validation and ``exp.column`` for
    deeper qualifiers, non-identifier names, or invalid-token rejection.

    Handles various input formats:
        - "column_name" -> exp.Column
        - "table.column" -> exp.Column with table
        - exp.Column -> returned as-is
        - Other exp.Expr -> returned as-is

    Args:
        column: Column specification

    Returns:
        SQLGlot column expression

    Raises:
        SQLSpecError: If a column name is empty, contains a NUL character, has an
            empty qualifier segment, or has more than four dotted parts.
    """
    if type(column) is str:
        if column.isascii():
            if column.isidentifier():
                return exp.Column(this=exp.Identifier(this=column, quoted=False))
            dot_idx = column.find(".")
            if dot_idx > 0:
                table_part = column[:dot_idx]
                col_part = column[dot_idx + 1 :]
                if table_part.isidentifier() and col_part.isidentifier():
                    return exp.Column(
                        this=exp.Identifier(this=col_part, quoted=False),
                        table=exp.Identifier(this=table_part, quoted=False),
                    )
        col_name = column
    elif isinstance(column, exp.Expr):
        return column
    else:
        col_name = str(column)

    if not col_name.strip() or "\x00" in col_name:
        msg = "Column name must be nonempty and must not contain NUL characters"
        raise SQLSpecError(msg)
    if "." in col_name:
        parts = col_name.split(".")
        if len(parts) > _CATALOG_QUALIFIED_PARTS or not all(_is_valid_column_segment(part) for part in parts):
            msg = f"Invalid qualified column name: {col_name!r}"
            raise SQLSpecError(msg)
        if len(parts) == _TABLE_QUALIFIED_PARTS:
            return exp.column(parts[1], table=parts[0], copy=False)
        if len(parts) == _DATABASE_QUALIFIED_PARTS:
            return exp.column(parts[2], table=parts[1], db=parts[0], copy=False)
        return exp.column(parts[3], table=parts[2], db=parts[1], catalog=parts[0], copy=False)
    if not _is_valid_column_segment(col_name):
        msg = f"Invalid column name: {col_name!r}"
        raise SQLSpecError(msg)
    return exp.column(col_name, copy=False)


def extract_column_name(column: str | exp.Column | exp.Expr) -> str:
    """Extract column name from column expression for parameter naming.

    Args:
        column: Column expression (string or SQLGlot Column)

    Returns:
        Column name normalized for use as parameter name base
    """
    if isinstance(column, str):
        return sanitize_parameter_name(column.split(".")[-1] if "." in column else column)

    if isinstance(column, exp.Column):
        return sanitize_parameter_name(column.name)

    if isinstance(column, exp.Expr) and hasattr(column, "name") and column.name:
        return sanitize_parameter_name(str(column.name))

    return "column"


def create_condition(
    column: str | exp.Column | exp.Expr, param_name: str, condition_factory: ConditionFactory
) -> exp.Expr:
    """Create parameterized condition expression.

    This is a pure function - parameter value binding happens in the caller.

    Args:
        column: Column name or expression
        param_name: Pre-generated unique parameter name
        condition_factory: Factory function for the condition type

    Returns:
        Condition expression with placeholder
    """
    col_expr = parse_column_for_condition(column)
    placeholder = exp.Placeholder(this=param_name)
    return condition_factory(col_expr, placeholder)


def create_in_condition(column: str | exp.Column | exp.Expr, param_names: list[str]) -> exp.Expr:
    """Create IN condition with multiple placeholders.

    Args:
        column: Column name or expression
        param_names: Pre-generated parameter names (one per value)

    Returns:
        IN expression with placeholders
    """
    col_expr = parse_column_for_condition(column)
    placeholders = [exp.Placeholder(this=name) for name in param_names]
    return exp.In(this=col_expr, expressions=placeholders)


def create_not_in_condition(column: str | exp.Column | exp.Expr, param_names: list[str]) -> exp.Expr:
    """Create NOT IN condition with multiple placeholders.

    Args:
        column: Column name or expression
        param_names: Pre-generated parameter names (one per value)

    Returns:
        NOT IN expression with placeholders
    """
    in_expr = create_in_condition(column, param_names)
    return exp.Not(this=in_expr)


def create_between_condition(column: str | exp.Column | exp.Expr, low_param: str, high_param: str) -> exp.Expr:
    """Create BETWEEN condition.

    Args:
        column: Column name or expression
        low_param: Parameter name for low bound
        high_param: Parameter name for high bound

    Returns:
        BETWEEN expression with placeholders
    """
    col_expr = parse_column_for_condition(column)
    low_placeholder = exp.Placeholder(this=low_param)
    high_placeholder = exp.Placeholder(this=high_param)
    return exp.Between(this=col_expr, low=low_placeholder, high=high_placeholder)


def create_exists_condition(subquery: exp.Expr) -> exp.Expr:
    """Create EXISTS condition.

    Args:
        subquery: Subquery expression

    Returns:
        EXISTS expression
    """
    return exp.Exists(this=subquery)


def create_not_exists_condition(subquery: exp.Expr) -> exp.Expr:
    """Create NOT EXISTS condition.

    Args:
        subquery: Subquery expression

    Returns:
        NOT EXISTS expression
    """
    return exp.Not(this=exp.Exists(this=subquery))


def apply_where(expression: "exp.Expr", condition: exp.Expr) -> "exp.Expr":
    """Apply WHERE condition to an expression using AND.

    Works with SELECT, UPDATE, and DELETE expressions.

    Args:
        expression: Base expression to modify (will be copied)
        condition: WHERE condition to add

    Returns:
        Modified expression with WHERE condition

    Raises:
        SQLSpecError: If expression type doesn't support WHERE
    """
    if not isinstance(expression, (exp.Select, exp.Update, exp.Delete)):
        msg = f"Cannot apply WHERE to {type(expression).__name__}"
        raise SQLSpecError(msg)

    return expression.where(condition, copy=False)


def apply_or_where(expression: "exp.Expr", condition: exp.Expr) -> "exp.Expr":
    """Apply WHERE condition to an expression using OR.

    Combines the new condition with any existing WHERE clause using OR.

    Args:
        expression: Base expression with existing WHERE
        condition: New condition to add with OR

    Returns:
        Modified expression with OR condition

    Raises:
        SQLSpecError: If expression type doesn't support WHERE or has no existing WHERE
    """
    if not isinstance(expression, (exp.Select, exp.Update, exp.Delete)):
        msg = f"Cannot apply WHERE to {type(expression).__name__}"
        raise SQLSpecError(msg)

    existing_where = expression.args.get("where")
    if not existing_where or not isinstance(existing_where, exp.Where):
        msg = "Cannot use OR without existing WHERE clause"
        raise SQLSpecError(msg)

    combined = exp.Or(this=existing_where.this, expression=condition)
    existing_where.set("this", combined)
    return expression


def apply_limit(expression: "exp.Expr", limit_value: int) -> "exp.Expr":
    """Apply LIMIT clause to expression.

    Args:
        expression: Base expression (must be SELECT or set operation)
        limit_value: LIMIT value

    Returns:
        Modified expression with LIMIT

    Raises:
        SQLSpecError: If expression does not support LIMIT
    """
    if not isinstance(expression, (exp.Select, exp.SetOperation)):
        msg = f"LIMIT only valid for SELECT or set operations, got {type(expression).__name__}"
        raise SQLSpecError(msg)

    return expression.limit(limit_value, copy=False)


def apply_offset(expression: "exp.Expr", offset_value: int) -> "exp.Expr":
    """Apply OFFSET clause to expression.

    Args:
        expression: Base expression (must be SELECT or set operation)
        offset_value: OFFSET value

    Returns:
        Modified expression with OFFSET

    Raises:
        SQLSpecError: If expression does not support OFFSET
    """
    if not isinstance(expression, (exp.Select, exp.SetOperation)):
        msg = f"OFFSET only valid for SELECT or set operations, got {type(expression).__name__}"
        raise SQLSpecError(msg)

    return expression.offset(offset_value, copy=False)


def apply_select_only(expression: "exp.Expr", columns: "tuple[str | exp.Expr, ...]") -> "exp.Expr":
    """Replace SELECT clause with only specified columns.

    Args:
        expression: Base expression (must be SELECT)
        columns: Column names or expressions to select

    Returns:
        Modified expression with new SELECT columns

    Raises:
        SQLSpecError: If expression is not SELECT
    """
    if not isinstance(expression, exp.Select):
        msg = f"select_only only valid for SELECT, got {type(expression).__name__}"
        raise SQLSpecError(msg)

    expression.set("expressions", [])

    for col in columns:
        col_expr = parse_column_for_condition(col) if isinstance(col, str) else col
        expression = expression.select(col_expr, copy=False)

    return expression


def safe_modify_with_cte(expression: "exp.Expr", modification_fn: "Callable[[exp.Expr], exp.Expr]") -> "exp.Expr":
    """Safely apply a modification, preserving CTEs at top level.

    This ensures CTEs stay at the outermost level even when the modification
    would normally wrap them in a subquery. This fixes issue #301 where
    CTEs inside subqueries generate invalid SQL.

    Args:
        expression: Expression that may contain CTEs
        modification_fn: Function to apply to the expression

    Returns:
        Modified expression with CTE preserved at top level
    """
    cte: Any = None
    working_expr = expression

    if isinstance(expression, (exp.Select, exp.SetOperation)):
        cte = expression.args.get("with_")
        if cte:
            working_expr = expression.copy()
            working_expr.set("with_", None)

    result = modification_fn(working_expr)

    if cte and isinstance(result, (exp.Select, exp.SetOperation)):
        result.set("with_", cte)

    return result


def wrap_as_subquery(expression: exp.Expr, alias: str = "filtered") -> exp.Select:
    """Wrap a query while keeping CTEs and unrestricted ordering outside.

    Predicates on the result must reference output column names rather than
    columns qualified by tables inside the original query.

    Args:
        expression: Query expression to wrap without modifying it.
        alias: Alias for the derived table.

    Returns:
        A SELECT over the wrapped query with its CTEs at the top level.
    """
    working = expression.copy()
    with_ = working.args.get("with_")
    if with_ is not None:
        working.set("with_", None)
    order = None
    bounded = working.args.get("limit") is not None or working.args.get("offset") is not None
    if not bounded:
        order = working.args.get("order")
        if order is not None:
            working.set("order", None)
        elif isinstance(working, exp.SetOperation):
            right = working.expression
            if isinstance(right, exp.Select) and right.args.get("limit") is None and right.args.get("offset") is None:
                order = right.args.get("order")
                if order is not None:
                    right.set("order", None)
    subquery = working if isinstance(working, exp.Subquery) and not bounded else exp.Subquery(this=working)
    subquery.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
    outer = exp.Select().select("*", copy=False).from_(subquery, copy=False)
    if with_ is not None:
        outer.set("with_", with_)
    if order is not None:
        outer.set("order", _outer_order(working, order))
    return outer


def apply_column_pruning(
    expression: "exp.Expr", dialect: str | None = None, cache_key: str | None = None
) -> "exp.Expr":
    """Apply column pruning optimization to remove unused columns from subqueries.

    Uses SQLGlot's `qualify()` to resolve column references and table aliases,
    then `pushdown_projections()` to remove columns from subqueries that aren't
    needed by outer queries.

    This optimization can improve query performance by:
        - Reducing I/O by selecting fewer columns from disk
        - Reducing network transfer when fetching results
        - Enabling better query plans in some databases

    Args:
        expression: Base expression (must be SELECT)
        dialect: SQL dialect for qualification
        cache_key: Optional cache key for looking up/storing optimized result

    Returns:
        Optimized expression with unused columns removed from subqueries
    """
    from sqlglot.optimizer import pushdown_projections as pushdown_projections_module
    from sqlglot.optimizer import qualify as qualify_module

    from sqlspec.core.cache import get_cache

    if not isinstance(expression, exp.Select):
        return expression

    if cache_key is not None:
        cache = get_cache()
        cached = cache.get_optimized(cache_key, dialect)
        if cached is not None and isinstance(cached, exp.Expr):
            cached_expr: exp.Expr = cached
            return cached_expr.copy()

    try:
        qualified = qualify_module.qualify(expression.copy(), dialect=dialect, validate_qualify_columns=False)
    except Exception:
        return expression

    try:
        pruned: exp.Expr = pushdown_projections_module.pushdown_projections(qualified)
    except Exception:
        pruned = qualified

    if cache_key is not None:
        cache = get_cache()
        cache.put_optimized(cache_key, pruned.copy(), dialect)

    if isinstance(pruned, exp.Expr):
        return pruned
    return expression


def _is_valid_column_segment(segment: str) -> bool:
    return "--" not in segment and _COLUMN_SEGMENT_RE.fullmatch(segment) is not None
