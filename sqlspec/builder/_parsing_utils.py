"""Parsing utilities for SQL builders.

Provides common parsing functions to handle SQL expressions
passed as strings to builder methods.
"""

import importlib
import re
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final

import sqlglot
from sqlglot import exp, maybe_parse
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError
from sqlglot.tokenizer_core import TokenType
from sqlglot.tokens import Tokenizer

from sqlspec.builder._column import Column, ColumnExpression, FunctionColumn
from sqlspec.builder._expression_wrappers import ExpressionWrapper
from sqlspec.core._ordering import (
    apply_direction,
    apply_order_modifier,
    default_nulls,
    ordered,
    parse_nulls_placement,
    parse_order_modifier,
    parse_order_tuple_modifiers,
)
from sqlspec.core.compiler import _get_cached_dialect
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.core.parameters._validator import ParameterValidator
from sqlspec.core.query_modifiers import is_valid_parameter_name, parse_column_for_condition
from sqlspec.core.splitter import contains_statement_terminator
from sqlspec.core.statement import SQL
from sqlspec.exceptions import SQLBuilderError, SQLSpecError, with_cause
from sqlspec.utils.type_guards import has_expression_attr, has_parameter_builder

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType
    from sqlglot.tokenizer_core import Token

__all__ = (
    "extract_expression",
    "extract_sql_object_expression",
    "parse_column_expression",
    "parse_condition_expression",
    "parse_order_expression",
    "parse_table_expression",
    "parse_table_function",
    "resolve_value_expression",
    "sql_named_parameters",
    "to_expression",
    "unwrap_expression_source",
)

ALIAS_PARTS_EXPECTED_COUNT: Final = 2
QUALIFIED_IDENTIFIER_PARTS: Final = 2
_SIMPLE_IDENTIFIER_RE: Final["re.Pattern[str]"] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*){0,2}$"
)
_QUOTED_NAME_PATTERN: Final[str] = r'"(?:[^"]|"")+"|`(?:[^`]|``)+`|\[(?:[^\]]|\]\])+\]'
_COLUMN_PART_PATTERN: Final[str] = rf"(?:{_QUOTED_NAME_PATTERN}|[A-Za-z_][A-Za-z0-9_$]*)"
_COLUMN_PART_RE: Final["re.Pattern[str]"] = re.compile(_COLUMN_PART_PATTERN)
_QUALIFIED_COLUMN_RE: Final["re.Pattern[str]"] = re.compile(
    rf"^{_COLUMN_PART_PATTERN}(?:\.{_COLUMN_PART_PATTERN}){{1,2}}$"
)
_TABLE_NAME_PART_PATTERN: Final[str] = rf"(?:{_QUOTED_NAME_PATTERN}|[\w$#]+(?:-[\w$#]+)*)"
_ALIAS_PATTERN: Final[str] = rf"(?:{_QUOTED_NAME_PATTERN}|[\w$]+)"
_TABLE_NAME_PART_RE: Final["re.Pattern[str]"] = re.compile(_TABLE_NAME_PART_PATTERN)
_TABLE_REFERENCE_RE: Final["re.Pattern[str]"] = re.compile(
    rf"(?P<table>{_TABLE_NAME_PART_PATTERN}(?:\.{_TABLE_NAME_PART_PATTERN})*)"
    rf"(?:\s+(?:as\s+)?(?P<alias>{_ALIAS_PATTERN}))?",
    re.IGNORECASE,
)
_ALIAS_RE: Final["re.Pattern[str]"] = re.compile(_ALIAS_PATTERN)
_TSQL_VARIABLE_RE: Final["re.Pattern[str]"] = re.compile(
    rf"@(?P<name>[A-Za-z_][\w$#@]*)(?:\s+(?:as\s+)?(?P<alias>{_ALIAS_PATTERN}))?", re.IGNORECASE
)
_ALIAS_KEYWORD: Final[str] = "as"
_TABLE_TEXT_SEPARATOR_CHARACTERS: Final[str] = " \t\r\n"
_INVISIBLE_CATEGORIES: Final[frozenset[str]] = frozenset({"Cc", "Cf", "Zl", "Zp", "Zs"})
_QUOTED_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({TokenType.IDENTIFIER, TokenType.STRING})
_EXPLICIT_QUOTE_META_KEY: Final[str] = "sqlspec_explicit_table_quote"
_MAX_DIRECT_TABLE_PARTS: Final[int] = 3
_QUOTE_CLOSERS: Final[dict[str, str]] = {'"': '"', "`": "`", "[": "]"}
_BARE_KEYWORDS: Final[frozenset[str]] = frozenset({
    "all",
    "and",
    "any",
    "asc",
    "between",
    "case",
    "curdate",
    "current_catalog",
    "current_date",
    "current_date_utc",
    "current_datetime",
    "current_path",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "current_user_id",
    "default",
    "delete",
    "desc",
    "distinct",
    "end",
    "exists",
    "false",
    "from",
    "in",
    "insert",
    "interval",
    "is",
    "like",
    "localtime",
    "localtimestamp",
    "not",
    "null",
    "or",
    "select",
    "session_user",
    "some",
    "sysdate",
    "system_user",
    "systimestamp",
    "true",
    "update",
    "user",
    "utc_date",
    "utc_time",
    "utc_timestamp",
    "where",
})
_BASE_SQLGLOT_DIALECT: Final[Dialect] = Dialect()
_EXPRESSION_TEMPLATE_CACHE_SIZE: Final[int] = 512
_PARAMETER_VALIDATOR = ParameterValidator()
_NON_IDENTIFIER_PATTERN: Final["re.Pattern[str]"] = re.compile(r"\W+")
_SQLSPEC_DIALECT_MODULES: Final[dict[str, str]] = {
    "sqlanywhere": "sqlspec.dialects.sybase",
    "sybase": "sqlspec.dialects.sybase",
    "vantage": "sqlspec.dialects.teradata",
}
_LOADED_SQLSPEC_DIALECTS: Final[set[str]] = set()
_SQL_KEYWORDS: Final[frozenset[str]] = frozenset(Tokenizer.KEYWORDS)
_DIALECT_ALIASES: Final[dict[str, str]] = {
    "ase": "sybase",
    "teradata": "vantage",
    "cockroach": "postgres",
    "cockroachdb": "postgres",
    "mariadb": "mysql",
    "mssql": "tsql",
    "postgresql": "postgres",
    "sa": "sqlanywhere",
}
_FORBIDDEN_STATEMENT_NODES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Block,
    exp.Command,
    exp.DDL,
    exp.DML,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
)
_FORBIDDEN_SCALAR_AST_NODES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Block,
    exp.Command,
    exp.DDL,
    exp.DML,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
    exp.Subquery,
    exp.Select,
    exp.SetOperation,
    exp.Ordered,
    exp.Alias,
)


def extract_column_name(column: str | exp.Column, *, dialect: "DialectType | None" = None) -> str:
    """Extract column name from column expression for parameter naming.

    Non-column expressions such as ``COUNT(*)`` or ``SUM(o.amount)`` become
    identifier-safe names (``count``, ``sum_o_amount``) so placeholders stay valid.

    Args:
        column: Column expression (string or SQLGlot Column)
        dialect: Optional SQL dialect for parsing string expressions

    Returns:
        Column name as string for use as parameter name
    """
    if isinstance(column, str):
        if _is_simple_identifier(column):
            stripped = column.strip()
            if "." not in stripped:
                if stripped.upper() not in _SQL_KEYWORDS:
                    return stripped
            else:
                parts = stripped.split(".")
                is_keyword = False
                for part in parts:
                    if part.upper() in _SQL_KEYWORDS:
                        is_keyword = True
                        break
                if not is_keyword:
                    return parts[-1]
        col_expr: exp.Expr | None = exp.maybe_parse(column, dialect=_normalize_dialect(dialect))
        if isinstance(col_expr, exp.Column):
            return col_expr.name
        return _NON_IDENTIFIER_PATTERN.sub("_", column).strip("_").lower() or "column"
    if isinstance(column, exp.Column):
        return column.name
    return "column"


def parse_column_expression(
    column_input: str | exp.Expr | Any,
    builder: Any | None = None,
    *,
    dialect: "DialectType | None" = None,
    allow_alias: bool = True,
) -> exp.Expr:
    """Parse a column input that might be a complex expression.

    Handles cases like:
        - Simple column names: "name" -> Column(this=name)
        - Qualified names: "users.name" -> Column(table=users, this=name)
        - Aliased columns: "name AS user_name" -> Alias(this=Column(name), alias=user_name)
        - Function calls: "MAX(price)" -> Max(this=Column(price))
        - Complex expressions: "CASE WHEN ... END" -> Case(...)
        - Custom Column objects from our builder
        - SQL objects with raw SQL expressions
        - Query builders and query nodes, as scalar subqueries when a builder is given

    Args:
        column_input: String, SQLGlot expression, SQL object, Column object, or query builder
        builder: Optional builder instance for parameter merging
        dialect: Optional SQL dialect for parsing string expressions
        allow_alias: Whether top-level ``AS`` aliases are permitted on string or AST inputs

    Returns:
        exp.Expr: Parsed SQLGlot expression

    Raises:
        SQLBuilderError: If the input contains forbidden statement, subquery, or predicate nodes.
    """
    if isinstance(column_input, exp.Expr):
        if isinstance(column_input, _FORBIDDEN_STATEMENT_NODES) or (
            column_input.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if not allow_alias and isinstance(
            column_input,
            (exp.Alias, exp.Ordered, exp.Subquery, exp.Select, exp.SetOperation, exp.Connector, exp.Predicate),
        ):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if builder is not None and isinstance(column_input, (exp.Select, exp.SetOperation)):
            return _scalar_subquery(column_input.copy())
        return column_input

    if isinstance(column_input, str):
        if not column_input or not column_input.strip() or "\x00" in column_input:
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if _is_simple_identifier(column_input):
            return _simple_column_expression(column_input)
        resolved_dialect = _normalize_dialect(dialect if dialect is not None else getattr(builder, "dialect", None))
        return _parse_column_expression_cached(column_input, resolved_dialect, allow_alias).copy()

    from sqlspec.builder._base import QueryBuilder

    if isinstance(column_input, QueryBuilder):
        if not allow_alias:
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if builder is not None:
            return _scalar_subquery(builder._embed_subquery(column_input))

    if isinstance(column_input, SQL):
        extracted = extract_sql_object_expression(column_input, builder)
        if isinstance(extracted, _FORBIDDEN_STATEMENT_NODES) or (
            extracted.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if not allow_alias and isinstance(
            extracted,
            (exp.Alias, exp.Ordered, exp.Subquery, exp.Select, exp.SetOperation, exp.Connector, exp.Predicate),
        ):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        if builder is not None and isinstance(extracted, (exp.Select, exp.SetOperation)):
            return _scalar_subquery(extracted)
        return extracted

    if has_expression_attr(column_input) and isinstance(column_input._expression, exp.Expr):  # pyright: ignore[reportPrivateUsage]
        inner_expr = column_input._expression  # pyright: ignore[reportPrivateUsage]
        if not allow_alias and isinstance(
            inner_expr,
            (exp.Alias, exp.Ordered, exp.Subquery, exp.Select, exp.SetOperation, exp.Connector, exp.Predicate),
        ):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        return inner_expr

    msg = f"Invalid column expression: {column_input!r}"
    raise SQLBuilderError(msg)


def parse_table_expression(
    table_input: str, explicit_alias: "str | None" = None, dialect: "DialectType | None" = None
) -> exp.Expr:
    r"""Parse table text into a table expression.

    The accepted form is a dotted table name followed by an optional alias written ``name alias``
    or ``name AS alias``. The text is read once with the tokenizer of ``dialect``, so BigQuery's
    ``\`project.dataset.table\``` becomes its qualified parts.

    Args:
        table_input: The table text.
        explicit_alias: Optional alias supplied separately from the table text.
        dialect: Dialect used to read the text.

    Returns:
        The parsed table expression.

    Raises:
        SQLBuilderError: If the text is not a table name with an optional alias.
    """
    return _parse_table_reference(table_input, explicit_alias, dialect)


def parse_table_function(
    function_input: str, explicit_alias: "str | None" = None, dialect: "DialectType | None" = None
) -> exp.Expr:
    """Parse a possibly qualified function call used as a lateral join source.

    Arguments may hold literals, placeholders, and column references. A named function runs with the
    arguments it is given, and some engines provide functions that read files or run SQL text, so the
    text must be trusted.

    Args:
        function_input: A single function call with an optional alias.
        explicit_alias: Optional alias supplied separately from the call text.
        dialect: Dialect used to read the call.

    Returns:
        The parsed function source, aliased when an alias is present.

    Raises:
        SQLBuilderError: If the text is anything other than one function call without subqueries,
            statements, or comments, or if the alias is not a single identifier.
    """
    msg = f"Invalid table function {function_input!r}: expected a single function call with an optional alias."
    tokens = _read_table_tokens(function_input, dialect, msg)
    if any(token.token_type in {TokenType.UNKNOWN, TokenType.SEMICOLON} for token in tokens):
        raise SQLBuilderError(msg)
    try:
        statements = sqlglot.parse(f"SELECT * FROM {function_input}", dialect=_table_reader(dialect))
    except SqlglotError as error:
        raise with_cause(SQLBuilderError(msg), error) from error

    statement = statements[0] if len(statements) == 1 else None
    if not isinstance(statement, exp.Select) or _set_arguments(statement) != {"expressions", "from_"}:
        raise SQLBuilderError(msg)

    source = statement.args["from_"].this
    call = source.this if isinstance(source, exp.Table) else source
    if (
        not isinstance(call, exp.Func)
        or (isinstance(source, exp.Table) and not _set_arguments(source) <= {"this", "db", "catalog", "alias"})
        or source.find(exp.Query, exp.DDL, exp.DML, exp.Command) is not None
        or any(node.comments for node in statement.walk())
    ):
        raise SQLBuilderError(msg)

    if explicit_alias:
        if source.args.get("alias"):
            msg = f"Invalid table alias {explicit_alias!r}: table function {function_input!r} already has an alias."
            raise SQLBuilderError(msg)
        return exp.alias_(source, _parse_alias_identifier(explicit_alias), copy=False)
    return source  # type: ignore[no-any-return]


def parse_order_expression(order_input: str | exp.Expr, *, dialect: "DialectType | None" = None) -> exp.Expr:
    """Parse an ORDER BY expression that might include direction.

    Handles cases like:
        - Simple column: "name" -> Column(this=name)
        - With direction: "name DESC" -> Ordered(this=Column(name), desc=True)
        - Qualified: "users.name ASC" -> Ordered(this=Column(table=users, this=name), desc=False)
        - Function: "COUNT(*) DESC" -> Ordered(this=Count(this=Star), desc=True)

    Args:
        order_input: String or SQLGlot expression for ORDER BY
        dialect: Optional SQL dialect for parsing

    Returns:
        exp.Expr: Parsed SQLGlot expression (usually Ordered or Column)

    Raises:
        SQLBuilderError: If the input contains forbidden statement, subquery, or predicate nodes.
    """
    if isinstance(order_input, exp.Expr):
        if isinstance(order_input, _FORBIDDEN_STATEMENT_NODES) or (
            order_input.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid ORDER BY expression: {order_input!r}"
            raise SQLBuilderError(msg)
        return order_input

    order_value = str(order_input)
    stripped = order_value.strip()
    if not stripped or "\x00" in order_value:
        msg = f"Invalid ORDER BY expression: {order_input!r}"
        raise SQLBuilderError(msg)
    if parse_order_modifier(stripped) is not None:
        msg = (
            f"Invalid ORDER BY expression {order_input!r}: {stripped!r} specifies a sort direction without a column. "
            "Pass a column before it (such as order_by('col', 'desc') or order_by('col DESC')), "
            "or quote the identifier or pass sql.c(...) for a column literally named 'asc' or 'desc'."
        )
        raise SQLBuilderError(msg)
    if _is_simple_identifier(stripped):
        return ordered(_simple_column_expression(stripped))
    parts = order_value.rsplit(None, 1)
    if len(parts) == ALIAS_PARTS_EXPECTED_COUNT and parts[1].lower() in {"asc", "desc"}:
        base, direction = parts
        if _is_simple_identifier(base):
            column_expr = _simple_column_expression(base)
            return ordered(column_expr, desc=direction.lower() == "desc")

    resolved_dialect = _normalize_dialect(dialect)
    if contains_statement_terminator(order_value, dialect=resolved_dialect):
        msg = f"Invalid ORDER BY expression: {order_input!r}"
        raise SQLBuilderError(msg)

    try:
        parsed = maybe_parse(order_value, into=exp.Ordered, dialect=resolved_dialect)
    except SqlglotError as exc:
        msg = f"Invalid ORDER BY expression: {order_input!r}"
        raise with_cause(SQLBuilderError(msg), exc) from exc
    if parsed:
        inner = parsed.this if isinstance(parsed, exp.Ordered) and isinstance(parsed.this, exp.Expr) else parsed
        _validate_scalar_ast_nodes(inner, raw=order_value, allow_raw_hint=True, label="ORDER BY")
        return default_nulls(parsed, order_value, resolved_dialect)

    return parse_column_expression(order_value, dialect=resolved_dialect, allow_alias=False)


def parse_condition_expression(
    condition_input: str | exp.Expr | tuple[str, Any] | Column | FunctionColumn | ColumnExpression | SQL,
    builder: "Any" = None,
) -> exp.Expr:
    """Parse a condition that might be complex SQL.

    Handles cases like:
        - Simple conditions: "name = 'John'" -> EQ(Column(name), Literal('John'))
        - Tuple format: ("name", "John") -> EQ(Column(name), Literal('John'))
        - Complex conditions: "age > 18 AND status = 'active'" -> And(GT(...), EQ(...))
        - Function conditions: "LENGTH(name) > 5" -> GT(Length(Column(name)), Literal(5))

    Args:
        condition_input: String, tuple, or SQLGlot expression for condition
        builder: Optional builder instance for parameter binding

    Returns:
        exp.Expr: Parsed SQLGlot expression (usually a comparison or logical op)

    Raises:
        SQLBuilderError: If the condition is empty, multi-statement, or contains DDL/DML/Command nodes.
    """
    if isinstance(condition_input, exp.Expr):
        if isinstance(condition_input, _FORBIDDEN_STATEMENT_NODES) or (
            condition_input.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid condition expression: {condition_input!r}"
            raise SQLBuilderError(msg)
        return condition_input

    if isinstance(condition_input, (Column, FunctionColumn, ColumnExpression)):
        col_condition = condition_input.sqlglot_expression.copy()
        if isinstance(col_condition, _FORBIDDEN_STATEMENT_NODES) or (
            col_condition.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid condition expression: {condition_input!r}"
            raise SQLBuilderError(msg)
        return col_condition

    if isinstance(condition_input, SQL):
        extracted_condition = extract_sql_object_expression(
            condition_input, builder=builder, parse_sql=lambda sql_text: parse_condition_expression(sql_text, builder)
        )
        if isinstance(extracted_condition, _FORBIDDEN_STATEMENT_NODES) or (
            extracted_condition.find(*_FORBIDDEN_STATEMENT_NODES) is not None
        ):
            msg = f"Invalid condition expression: {condition_input!r}"
            raise SQLBuilderError(msg)
        if builder is None and condition_input.named_parameters:
            from sqlspec.builder._base import register_subquery_fragment

            return register_subquery_fragment(extracted_condition, condition_input.named_parameters)
        return extracted_condition

    tuple_condition_parts: Final[int] = 2
    if isinstance(condition_input, tuple) and len(condition_input) == tuple_condition_parts:
        column, value = condition_input
        builder_dialect = getattr(builder, "dialect", None) if builder is not None else None
        column_expr = parse_column_expression(column, builder, dialect=builder_dialect, allow_alias=False)
        if value is None:
            return exp.Is(this=column_expr, expression=exp.null())
        if builder and has_parameter_builder(builder):
            column_name = extract_column_name(column, dialect=builder_dialect)
            param_name = builder.generate_unique_parameter_name(column_name)  # pyright: ignore[reportAttributeAccessIssue]
            _, param_name = builder.add_parameter(value, name=param_name)
            return exp.EQ(this=column_expr, expression=exp.Placeholder(this=param_name))
        return exp.EQ(this=column_expr, expression=exp.convert(value))

    if not isinstance(condition_input, str):
        condition_input = str(condition_input)

    resolved_dialect = _normalize_dialect(getattr(builder, "dialect", None))
    if not condition_input or not condition_input.strip() or "\x00" in condition_input:
        msg = f"Invalid condition expression: {condition_input!r}"
        raise SQLBuilderError(msg)
    return _parse_condition_expression_cached(condition_input, resolved_dialect).copy()


def extract_sql_object_expression(
    value: Any, builder: Any | None = None, parse_sql: Callable[[str], exp.Expr] | None = None
) -> exp.Expr:
    """Extract the SQLGlot expression from a SQL object and merge its parameters.

    Only ``SQL`` instances are accepted, so an object that merely exposes the same attributes
    never renders as SQL.

    Args:
        value: The SQL object to process
        builder: Optional builder instance for parameter merging (must have add_parameter method)
        parse_sql: Optional parser for raw SQL fallback text.

    Returns:
        SQLGlot Expression extracted from the SQL object

    Raises:
        TypeError: If the value is not a SQL object
    """
    if not isinstance(value, SQL):
        msg = f"Value is not a SQL object: {type(value)}"
        raise TypeError(msg)

    raw_expr = value._get_shared_expression()  # pyright: ignore[reportPrivateUsage]
    if raw_expr is not None and isinstance(raw_expr, exp.Expr):
        expr = raw_expr.copy()
        param_mapping = _merge_sql_parameters(value, builder)
        if param_mapping and builder is not None and hasattr(builder, "_update_placeholders"):
            expr = builder._update_placeholders(expr, param_mapping)
        return expr

    param_mapping = _merge_sql_parameters(value, builder)
    sql_text = value.raw_sql
    resolved_dialect = (
        _normalize_dialect(getattr(builder, "dialect", None))
        if builder is not None
        else _normalize_dialect(value.dialect)
    )
    expr = (
        parse_sql(sql_text)
        if parse_sql is not None
        else (exp.maybe_parse(sql_text, dialect=resolved_dialect) or exp.convert(str(sql_text)))
    )
    if param_mapping and builder is not None and hasattr(builder, "_update_placeholders"):
        expr = builder._update_placeholders(expr, param_mapping)
    return expr


def resolve_value_expression(value: Any, builder: Any, alias_hint: str) -> exp.Expr | None:
    """Resolve a builder value to the expression it renders as.

    Only SQLGlot nodes, SQLSpec expression wrappers, ``SQL`` objects, and query builders render as SQL.
    Every other value binds as a parameter, whatever attributes it exposes, so application data cannot
    become SQL by having fields named like a SQL carrier's.

    Args:
        value: Value passed to a builder method.
        builder: Query builder receiving merged parameters.
        alias_hint: Name seed for parameters merged from a subquery builder.

    Returns:
        An expression independent of the caller's objects, or None when the value binds as a parameter.
    """
    if value is None or isinstance(value, (str, int, float, bytes, bytearray)):
        return None
    from sqlspec.builder._base import QueryBuilder

    expression: exp.Expr
    if isinstance(value, exp.Expr):
        expression = value.copy()
    elif isinstance(value, ExpressionWrapper):
        expression = value.expression.copy()
    elif isinstance(value, (Column, FunctionColumn, ColumnExpression)):
        expression = value.sqlglot_expression.copy()
    elif isinstance(value, QueryBuilder):
        return _scalar_subquery(builder._embed_subquery(value))
    elif isinstance(value, SQL):
        expression = extract_sql_object_expression(value, builder=builder)
    else:
        return None
    merged: exp.Expr = builder._merge_subquery_fragments(expression)
    if isinstance(merged, (exp.Select, exp.SetOperation)):
        return _scalar_subquery(merged)
    return merged


def extract_expression(value: Any) -> exp.Expr:
    """Extract SQLGlot expression from value, handling wrapper types.

    Args:
        value: String, SQLGlot expression, or wrapper type.

    Returns:
        Raw SQLGlot expression.
    """
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or "\x00" in value:
            msg = f"Invalid column expression: {value!r}"
            raise SQLBuilderError(msg)
        if _is_simple_identifier(stripped):
            return _simple_column_expression(stripped)
        if "." in stripped and _QUALIFIED_COLUMN_RE.fullmatch(stripped) is not None:
            parts = _COLUMN_PART_RE.findall(stripped)
            identifiers = [_identifier_from_text(part) for part in parts]
            if len(identifiers) == QUALIFIED_IDENTIFIER_PARTS:
                return exp.Column(this=identifiers[1], table=identifiers[0])
            if len(identifiers) == _MAX_DIRECT_TABLE_PARTS:
                return exp.Column(this=identifiers[2], table=identifiers[1], db=identifiers[0])
        return exp.column(value, copy=False)
    if isinstance(value, (Column, FunctionColumn, ColumnExpression)):
        return value.sqlglot_expression
    if isinstance(value, ExpressionWrapper):
        return value.expression
    if isinstance(value, exp.Expr):
        return value
    return exp.convert(value)


def unwrap_expression_source(value: Any, builder: Any = None) -> exp.Expr | None:
    """Extract a SQLGlot expression from an expression, builder wrapper, or SQL object.

    Args:
        value: Candidate expression, wrapper, or SQL object.
        builder: Optional builder for merging SQL object parameters.

    Returns:
        Underlying ``exp.Expr``, or ``None`` when ``value`` is not an expression or wrapper.
    """
    if isinstance(value, exp.Expr):
        return value
    if isinstance(value, (Column, FunctionColumn, ColumnExpression)):
        return value.sqlglot_expression.copy()
    if isinstance(value, ExpressionWrapper):
        return value.expression.copy()
    if builder is not None and isinstance(value, SQL):
        return extract_sql_object_expression(value, builder=builder)
    return None


def to_expression(value: Any) -> exp.Expr:
    """Convert a Python value to a raw SQLGlot expression.

    Args:
        value: Python value or SQLGlot expression to convert.

    Returns:
        Raw SQLGlot expression.
    """
    if isinstance(value, (Column, FunctionColumn, ColumnExpression)):
        return value.sqlglot_expression
    if isinstance(value, ExpressionWrapper):
        return value.expression
    if isinstance(value, exp.Expr):
        return value
    return exp.convert(value)


def sql_named_parameters(sql_obj: Any) -> "Mapping[str, Any]":
    """Return a SQL object's named parameters.

    Args:
        sql_obj: SQL object with parameters attribute

    Returns:
        The named parameters, empty when the object has none.

    Raises:
        SQLBuilderError: If the SQL object carries positional parameters.
    """
    parameters = sql_obj.parameters
    if sql_obj.positional_parameters or (
        parameters and type(parameters) is not dict and not isinstance(parameters, Mapping)
    ):
        msg = "Positional parameters on a SQL object cannot merge into a builder; use named parameters."
        raise SQLBuilderError(msg)
    return parameters or {}


@lru_cache(maxsize=_EXPRESSION_TEMPLATE_CACHE_SIZE)
def _parse_column_expression_cached(column_input: str, resolved_dialect: str | None, allow_alias: bool) -> exp.Expr:
    if contains_statement_terminator(column_input, dialect=resolved_dialect):
        msg = f"Invalid column expression: {column_input!r}"
        raise SQLBuilderError(msg)
    try:
        parsed: exp.Expr | None = exp.maybe_parse(column_input, dialect=resolved_dialect)
    except SqlglotError as exc:
        msg = f"Invalid column expression: {column_input!r}"
        raise with_cause(SQLBuilderError(msg), exc) from exc
    if parsed is None:
        msg = f"Invalid column expression: {column_input!r}"
        raise SQLBuilderError(msg)
    if isinstance(parsed, exp.Alias):
        if not allow_alias or not parsed.alias or not isinstance(parsed.this, exp.Expr):
            msg = f"Invalid column expression: {column_input!r}"
            raise SQLBuilderError(msg)
        _validate_scalar_ast_nodes(parsed.this, raw=column_input, allow_raw_hint=allow_alias)
        return parsed
    _validate_scalar_ast_nodes(parsed, raw=column_input, allow_raw_hint=allow_alias)
    if isinstance(parsed, exp.Binary):
        return exp.Paren(this=parsed)
    return parsed


@lru_cache(maxsize=_EXPRESSION_TEMPLATE_CACHE_SIZE)
def _parse_condition_expression_cached(condition_input: str, resolved_dialect: str | None) -> exp.Expr:
    if contains_statement_terminator(condition_input, dialect=resolved_dialect):
        msg = f"Invalid condition expression: {condition_input!r}"
        raise SQLBuilderError(msg)

    param_info = (
        _PARAMETER_VALIDATOR.extract_parameters(condition_input, dialect=resolved_dialect)
        if resolved_dialect is not None
        else _PARAMETER_VALIDATOR.extract_parameters(condition_input)
    )

    parsed_input = condition_input
    if param_info:
        converted_condition = condition_input
        for param in param_info[::-1]:
            if param.style in {
                ParameterStyle.NUMERIC,
                ParameterStyle.POSITIONAL_PYFORMAT,
                ParameterStyle.POSITIONAL_COLON,
                ParameterStyle.QMARK,
            }:
                placeholder = f":param_{param.ordinal}"
                converted_condition = (
                    converted_condition[: param.position]
                    + placeholder
                    + converted_condition[param.position + len(param.placeholder_text) :]
                )
        parsed_input = converted_condition

    try:
        parsed: exp.Expr | None = exp.maybe_parse(parsed_input, dialect=resolved_dialect)
        if parsed is None:
            parsed = exp.condition(parsed_input, dialect=resolved_dialect, copy=False)
    except SqlglotError as exc:
        msg = f"Invalid condition expression: {parsed_input!r}"
        raise with_cause(SQLBuilderError(msg), exc) from exc

    if (
        isinstance(parsed, (*_FORBIDDEN_STATEMENT_NODES, exp.Select, exp.SetOperation))
        or parsed.find(*_FORBIDDEN_STATEMENT_NODES) is not None
    ):
        msg = f"Invalid condition expression: {parsed_input!r}"
        raise SQLBuilderError(msg)
    return parsed


def _scalar_subquery(query: exp.Expr) -> exp.Expr:
    """Wrap a query as a scalar operand.

    Set operations use ``exp.Subquery`` because the optimizer unwraps their parentheses.
    Other queries use ``exp.Paren`` because the optimizer unnests ``exp.Subquery`` into joins.

    Args:
        query: Query expression to wrap.

    Returns:
        The wrapped query.
    """
    if isinstance(query, exp.SetOperation):
        return exp.Subquery(this=query)
    return exp.paren(query, copy=False)


def _parse_table_reference(
    table_input: str, explicit_alias: "str | None" = None, dialect: "DialectType | None" = None
) -> exp.Table:
    """Parse table reference text into an ``exp.Table``.

    The result is built from parsed identifiers and is never read again as SQL. Names the dialect
    cannot parse, such as quoting styles it does not define or ``#`` inside a bare name, become
    identifiers directly.

    Args:
        table_input: The table reference text.
        explicit_alias: Optional alias supplied separately from the table text.
        dialect: Dialect used to read the text.

    Returns:
        The table expression carrying its alias as a single identifier.

    Raises:
        SQLBuilderError: If the text is anything other than a table name and optional alias, or
            if an alias appears both in the text and as ``explicit_alias``.
    """
    if table_input.isascii() and table_input.isidentifier():
        lowered = table_input.lower()
        if lowered not in _BARE_KEYWORDS and lowered != _ALIAS_KEYWORD:
            fast_table = exp.Table(this=exp.Identifier(this=table_input, quoted=False))
            if explicit_alias:
                fast_table.set("alias", exp.TableAlias(this=_parse_alias_identifier(explicit_alias)))
            return fast_table

    if "(" in table_input and any(
        token.token_type == TokenType.L_PAREN
        for token in _read_table_tokens(table_input, dialect, _table_reference_error(table_input))
    ):
        msg = (
            f"Invalid table reference {table_input!r}: table text cannot hold function calls or subqueries. "
            "Pass an expression or builder instead, such as sql.func('fn', 1) or sql.raw('fn(1)'), with alias=."
        )
        raise SQLBuilderError(msg)

    stripped = table_input.strip(_TABLE_TEXT_SEPARATOR_CHARACTERS)
    inline_alias: str | None = None
    table: exp.Table | None
    variable = (
        _TSQL_VARIABLE_RE.fullmatch(stripped)
        if stripped.startswith("@") and dialect is not None and _reads_as_tsql(dialect)
        else None
    )
    is_simple = _SIMPLE_IDENTIFIER_RE.fullmatch(stripped) is not None and _is_simple_identifier(stripped)
    if is_simple and stripped.lower() != _ALIAS_KEYWORD:
        table = _table_from_identifiers([exp.Identifier(this=part, quoted=False) for part in stripped.split(".")])
    elif variable is not None:
        table = exp.Table(this=exp.Parameter(this=exp.Var(this=variable.group("name"))))
        inline_alias = variable.group("alias")
    else:
        error = _table_reference_error(table_input)
        tokens = _read_table_tokens(stripped, dialect, error)
        if TokenType.DOT in {tokens[0].token_type, tokens[-1].token_type}:
            raise SQLBuilderError(error)
        table_name, inline_alias = _split_inline_alias(stripped, tokens, error)
        has_separator = any(token.token_type == TokenType.SEMICOLON for token in tokens)
        table = None if has_separator else _read_table_name(table_name, dialect)
        if table is None:
            table, inline_alias = _table_from_text(stripped, error)

    if inline_alias is not None and explicit_alias:
        msg = f"Invalid table alias {explicit_alias!r}: table reference {table_input!r} already has an alias."
        raise SQLBuilderError(msg)
    alias_text = inline_alias if inline_alias is not None else explicit_alias
    if alias_text:
        table.set("alias", exp.TableAlias(this=_parse_alias_identifier(alias_text)))
    return table


def _reads_as_tsql(dialect: "DialectType | None") -> bool:
    return type(_table_reader(dialect)).__name__ == "TSQL"


def _table_reference_error(table_input: str) -> str:
    return f"Invalid table reference {table_input!r}: expected a table name with an optional alias."


def _table_reader(dialect: "DialectType | None") -> Dialect:
    """Resolve the dialect that reads table text, using the base dialect for unknown names."""
    if dialect is None:
        return _BASE_SQLGLOT_DIALECT
    if isinstance(dialect, Dialect):
        return dialect
    if isinstance(dialect, str):
        resolved = _normalize_dialect(dialect)
        try:
            cached = _get_cached_dialect(resolved)
        except ValueError:
            return _BASE_SQLGLOT_DIALECT
        return cached if cached is not None else _BASE_SQLGLOT_DIALECT
    try:
        return Dialect.get_or_raise(dialect)
    except ValueError:
        return _BASE_SQLGLOT_DIALECT


def _read_table_tokens(text: str, dialect: "DialectType | None", error: str) -> "list[Token]":
    """Tokenize table text, rejecting comments and invisible characters outside quotes.

    Args:
        text: The table text.
        dialect: Dialect whose tokenizer reads the text.
        error: Message raised for rejected text.

    Returns:
        The tokens of the text.

    Raises:
        SQLBuilderError: If the text cannot be tokenized, is empty, holds a comment, or holds
            whitespace, format, control, or separator characters outside quotes other than
            the ASCII space, tab, and line breaks.
    """
    try:
        tokens = list(_table_reader(dialect).tokenize(text))
    except SqlglotError as exc:
        raise with_cause(SQLBuilderError(error), exc) from exc
    if not tokens or any(token.comments for token in tokens) or _has_invisible_unquoted_text(text, tokens):
        raise SQLBuilderError(error)
    return tokens


def _has_invisible_unquoted_text(text: str, tokens: "list[Token]") -> bool:
    """Report whether text outside quoted tokens holds characters an engine may read as separators."""
    position = 0
    for token in tokens:
        if token.token_type in _QUOTED_TOKEN_TYPES:
            if _holds_invisible_character(text[position : token.start]):
                return True
            position = token.end + 1
    return _holds_invisible_character(text[position:])


def _holds_invisible_character(text: str) -> bool:
    return any(
        character not in _TABLE_TEXT_SEPARATOR_CHARACTERS and unicodedata.category(character) in _INVISIBLE_CATEGORIES
        for character in text
    )


def _split_inline_alias(text: str, tokens: "list[Token]", error: str) -> "tuple[str, str | None]":
    """Split a trailing alias token from table text.

    Args:
        text: The table text the tokens were read from.
        tokens: The tokens of the text.
        error: Message raised when the text ends in a bare ``AS``.

    Returns:
        The table name text and the alias text, if any.

    Raises:
        SQLBuilderError: If ``AS`` has no table name or no alias beside it.
    """
    last = tokens[-1]
    if last.token_type == TokenType.ALIAS:
        raise SQLBuilderError(error)
    if len(tokens) == 1:
        return text, None

    previous = tokens[-2]
    alias_text = text[last.start : last.end + 1]
    if _ALIAS_RE.fullmatch(alias_text) is None:
        return text, None
    if previous.token_type == TokenType.ALIAS:
        if len(tokens) == ALIAS_PARTS_EXPECTED_COUNT:
            raise SQLBuilderError(error)
        return text[: tokens[-3].end + 1], alias_text
    if previous.token_type != TokenType.DOT and last.start > previous.end + 1:
        return text[: previous.end + 1], alias_text
    return text, None


def _read_table_name(name: str, dialect: "DialectType | None") -> "exp.Table | None":
    """Parse a table name, returning ``None`` unless the result is only identifiers."""
    try:
        table = sqlglot.parse_one(name, into=exp.Table, dialect=_table_reader(dialect))
    except SqlglotError:
        return None
    if (
        not isinstance(table, exp.Table)
        or not _set_arguments(table) <= {"this", "db", "catalog"}
        or not all(isinstance(part, exp.Identifier) for part in table.parts)
        or any(node.comments for node in table.walk())
    ):
        return None
    for part in table.parts:
        if part.args.get("quoted"):
            part.meta[_EXPLICIT_QUOTE_META_KEY] = True
    return table


def _table_from_text(text: str, error: str) -> "tuple[exp.Table, str | None]":
    """Build a table directly from text matching the table name grammar.

    Args:
        text: The table text.
        error: Message raised when the text does not match.

    Returns:
        The table expression and the alias text, if any.

    Raises:
        SQLBuilderError: If the text does not match or has too many name parts.
    """
    match = _TABLE_REFERENCE_RE.fullmatch(text)
    if match is None:
        raise SQLBuilderError(error)
    parts = _TABLE_NAME_PART_RE.findall(match.group("table"))
    if len(parts) > _MAX_DIRECT_TABLE_PARTS:
        raise SQLBuilderError(error)
    return _table_from_identifiers([_identifier_from_text(part) for part in parts]), match.group("alias")


def _table_from_identifiers(identifiers: "list[exp.Identifier]") -> exp.Table:
    ordered_parts = identifiers[::-1]
    table = exp.Table(this=ordered_parts[0])
    for key, part in zip(("db", "catalog"), ordered_parts[1:], strict=False):
        table.set(key, part)
    return table


def _set_arguments(expression: exp.Expr) -> "set[str]":
    return {key for key, value in expression.args.items() if value}


def _parse_alias_identifier(alias: str) -> exp.Identifier:
    """Parse alias text into a single identifier.

    Args:
        alias: A bare word or a quoted identifier.

    Returns:
        The alias identifier.

    Raises:
        SQLBuilderError: If the text is not a single identifier.
    """
    stripped = alias.strip(_TABLE_TEXT_SEPARATOR_CHARACTERS)
    if _ALIAS_RE.fullmatch(stripped) is None or stripped.lower() == _ALIAS_KEYWORD:
        msg = f"Invalid alias {alias!r}: expected a single identifier."
        raise SQLBuilderError(msg)
    return _identifier_from_text(stripped)


def _identifier_from_text(text: str) -> exp.Identifier:
    """Build an identifier from a bare word or a quoted span."""
    closing = _QUOTE_CLOSERS.get(text[0])
    if closing is None:
        return exp.to_identifier(text)
    identifier = exp.to_identifier(text[1:-1].replace(closing * 2, closing), quoted=True)
    identifier.meta[_EXPLICIT_QUOTE_META_KEY] = True
    return identifier


def _mark_explicit_table_quotes(table: exp.Table, source: str) -> exp.Table:
    """Distinguish supplied table quotes from quoting added by optimization."""
    if not any(quote in source for quote in ('"', "`", "[")):
        return table
    remaining = source.strip()
    for identifier in table.parts:
        if not isinstance(identifier, exp.Identifier) or not remaining:
            break
        name = identifier.name
        opening = remaining[0]
        if opening in ('"', "`", "["):
            closing = "]" if opening == "[" else opening
            spelling = opening + name.replace(closing, closing * 2) + closing
            if not remaining.startswith(spelling):
                if not (name.startswith(opening) and name.endswith(closing) and remaining.startswith(name)):
                    break
                spelling = name
                identifier.set("this", name[1:-1].replace(closing * 2, closing))
            identifier.set("quoted", True)
            identifier.meta["sqlspec_explicit_table_quote"] = True
        else:
            spelling = name
            if not remaining.startswith(spelling):
                break
        remaining = remaining[len(spelling) :].lstrip()
        if not remaining.startswith("."):
            break
        remaining = remaining[1:].lstrip()
    return table


def _normalize_partition_by(
    partition_by: str | list[Any] | exp.Expr | Column | FunctionColumn | ColumnExpression | ExpressionWrapper | None,
) -> list[exp.Expr] | None:
    if isinstance(partition_by, str):
        return [_coerce_column(partition_by)]
    if isinstance(partition_by, list):
        return [
            _coerce_column(column) if isinstance(column, str) else extract_expression(column) for column in partition_by
        ]
    if isinstance(partition_by, (Column, FunctionColumn, ColumnExpression, ExpressionWrapper)):
        return [extract_expression(partition_by)]
    if isinstance(partition_by, exp.Expr):
        return [partition_by]
    return None


def _parse_single_order_target(item: Any, *, dialect: "DialectType | None" = None) -> exp.Expr:
    """Normalize a single ORDER BY target expression before applying modifiers."""
    if isinstance(item, str):
        return parse_order_expression(item, dialect=dialect)
    if isinstance(item, list):
        msg = (
            f"Invalid ORDER BY expression {item!r}: pass each column as a separate argument "
            "or as a (column, direction) tuple instead of a list."
        )
        raise SQLBuilderError(msg)
    extracted_item = extract_expression(item)
    if isinstance(extracted_item, exp.Alias):
        alias_name = (extracted_item.alias or "").lower()
        if alias_name in {"asc", "desc"}:
            return ordered(extracted_item.this.copy(), desc=alias_name == "desc")
    return extracted_item.copy()


def _parse_order_items(
    items: "Sequence[Any]", *, dialect: "DialectType | None" = None, desc: bool = False, nulls: object = None
) -> "list[exp.Expr]":
    """Parse a sequence of ORDER BY targets, trailing modifiers, and tuples.

    Supports inline direction strings (``"col DESC NULLS LAST"``), trailing direction
    or NULLS modifiers (``("col", "desc")`` passed as separate positional arguments or
    as tuples), ``(col, direction, nulls)`` tuples, and expression wrappers.

    Args:
        items: Sequence of ORDER BY items, trailing modifiers, or tuples.
        dialect: Optional SQL dialect for parsing quoted identifiers and expressions.
        desc: Apply descending order to items without an explicit direction.
        nulls: Apply NULL placement to items without explicit NULL placement.

    Returns:
        Parsed SQLGlot ordering expressions.

    Raises:
        SQLBuilderError: If an item, modifier, tuple, or NULLS placement is invalid.
    """
    try:
        resolved_nulls = parse_nulls_placement(nulls)
    except (TypeError, ValueError) as exc:
        raise with_cause(SQLBuilderError(str(exc)), exc) from exc

    parsed_items: list[exp.Expr] = []
    for item in items:
        if isinstance(item, str):
            modifier = parse_order_modifier(item)
            if modifier is not None:
                if not parsed_items:
                    stripped = item.strip()
                    msg = (
                        f"Invalid ORDER BY expression {item!r}: {stripped!r} specifies a sort direction "
                        "without a preceding column. Pass a column before it (such as order_by('col', 'desc') "
                        "or order_by('col DESC')), or quote the identifier or pass sql.c(...) for a column "
                        "literally named 'asc' or 'desc'."
                    )
                    raise SQLBuilderError(msg)
                mod_desc, mod_nulls = modifier
                try:
                    parsed_items[-1] = apply_order_modifier(parsed_items[-1], desc=mod_desc, nulls=mod_nulls)
                except ValueError as exc:
                    msg = f"Invalid ORDER BY modifier {item!r}: {exc}"
                    raise with_cause(SQLBuilderError(msg), exc) from exc
            else:
                parsed_items.append(parse_order_expression(item, dialect=dialect))
        elif isinstance(item, tuple):
            if not item:
                msg = "ORDER BY tuple must be (column, direction) or (column, direction, nulls)."
                raise SQLBuilderError(msg)
            try:
                mod_desc, mod_nulls = parse_order_tuple_modifiers(item[1:])
            except (TypeError, ValueError) as exc:
                raise with_cause(SQLBuilderError(str(exc)), exc) from exc
            target_expr = _parse_single_order_target(item[0], dialect=dialect)
            try:
                parsed_items.append(apply_order_modifier(target_expr, desc=mod_desc, nulls=mod_nulls))
            except ValueError as exc:
                msg = f"Invalid ORDER BY tuple {item!r}: {exc}"
                raise with_cause(SQLBuilderError(msg), exc) from exc
        else:
            parsed_items.append(_parse_single_order_target(item, dialect=dialect))

    return [apply_direction(entry, desc, resolved_nulls) for entry in parsed_items]


def _normalize_order_by(
    order_by: (
        str
        | list[Any]
        | tuple[Any, ...]
        | exp.Expr
        | Column
        | FunctionColumn
        | ColumnExpression
        | ExpressionWrapper
        | None
    ),
) -> exp.Order | None:
    if order_by is None:
        return None
    raw_items: Sequence[Any] = order_by if isinstance(order_by, list) else (order_by,)
    parsed_items = _parse_order_items(raw_items)
    expressions = [entry if isinstance(entry, exp.Ordered) else ordered(entry) for entry in parsed_items]
    return exp.Order(expressions=expressions)


def _coerce_column(value: str | exp.Expr | Column | FunctionColumn | ColumnExpression | ExpressionWrapper) -> exp.Expr:
    if isinstance(value, str):
        try:
            return parse_column_for_condition(value)
        except SQLSpecError as exc:
            raise with_cause(SQLBuilderError(str(exc)), exc) from exc
    if isinstance(value, (Column, FunctionColumn, ColumnExpression)):
        return value.sqlglot_expression
    if isinstance(value, ExpressionWrapper):
        return value.expression
    return value


def _rollup_expression(
    *columns: str | exp.Expr | Column | FunctionColumn | ColumnExpression | ExpressionWrapper,
) -> exp.Rollup:
    return exp.Rollup(expressions=[_coerce_column(column) for column in columns])


def _cube_expression(
    *columns: str | exp.Expr | Column | FunctionColumn | ColumnExpression | ExpressionWrapper,
) -> exp.Cube:
    return exp.Cube(expressions=[_coerce_column(column) for column in columns])


def _grouping_sets_expression(*column_sets: tuple[Any, ...] | list[Any]) -> exp.GroupingSets:
    sets: list[exp.Tuple] = []
    for column_set in column_sets:
        if not isinstance(column_set, (tuple, list)):
            msg = "Each grouping set must be a tuple or list of columns."
            raise SQLBuilderError(msg)
        sets.append(exp.Tuple(expressions=[_coerce_column(column) for column in column_set]))
    return exp.GroupingSets(expressions=sets)


def _resolve_dialect(dialect: "DialectType | None", default: "DialectType | None") -> "DialectType | None":
    return dialect or default


def _ensure_sqlspec_dialects_loaded(dialect_name: str) -> None:
    """Register SQLSpec dialects that sqlglot does not ship before resolving their names."""
    module_name = _SQLSPEC_DIALECT_MODULES.get(dialect_name)
    if module_name is None or dialect_name in _LOADED_SQLSPEC_DIALECTS:
        return
    if dialect_name not in Dialect.classes:
        importlib.import_module(module_name)
    _LOADED_SQLSPEC_DIALECTS.add(dialect_name)


def _normalize_dialect(dialect: "DialectType | None") -> str | None:
    """Resolve public dialect aliases to SQLGlot dialect names."""
    if dialect is None:
        return None
    if isinstance(dialect, str):
        name = dialect.lower()
    elif isinstance(dialect, type):
        name = dialect.__name__.lower()
    else:
        name = type(dialect).__name__.lower()
    resolved = _DIALECT_ALIASES.get(name, name)
    _ensure_sqlspec_dialects_loaded(resolved)
    return resolved


def _truthy_metadata_flag(value: Any) -> bool:
    """Interpret a catalog flag value (bool, number, or ``yes``/``true``/``1`` text) as a boolean.

    Args:
        value: Raw catalog flag value.

    Returns:
        Whether the flag is set.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "t", "yes", "y"}
    return bool(value)


def _merge_sql_parameters(sql_obj: Any, builder: Any) -> dict[str, str]:
    """Merge parameters from SQL object into builder and return renamed placeholder mapping.

    Args:
        sql_obj: SQL object with parameters attribute
        builder: Builder instance with add_parameter method

    Returns:
        Mapping of original parameter names to renamed parameter names.

    Raises:
        SQLBuilderError: If the SQL object carries positional parameters.
    """
    param_mapping: dict[str, str] = {}
    if not (builder and has_parameter_builder(builder)):
        return param_mapping

    parameters = sql_named_parameters(sql_obj)
    if not parameters:
        return param_mapping

    existing_params = getattr(builder, "parameters", None)
    if existing_params is None:
        existing_params = getattr(builder, "_parameters", {})
    for param_name, param_value in parameters.items():
        target_name = param_name
        if param_name in existing_params or not is_valid_parameter_name(param_name):
            if hasattr(builder, "generate_unique_parameter_name"):
                target_name = builder.generate_unique_parameter_name(param_name)  # pyright: ignore[reportAttributeAccessIssue]
            elif hasattr(builder, "_next_parameter_name"):
                target_name = builder._next_parameter_name(param_name)  # pyright: ignore[reportAttributeAccessIssue,reportPrivateUsage]
        _, actual_name = builder.add_parameter(param_value, name=target_name)
        if actual_name != param_name:
            param_mapping[param_name] = actual_name
    return param_mapping


def _validate_scalar_ast_nodes(root: exp.Expr, *, raw: str, allow_raw_hint: bool = True, label: str = "column") -> None:
    """Validate that a parsed scalar expression contains no statement, subquery, or top-level predicate nodes."""
    stack: list[tuple[exp.Expr, bool]] = [(root, False)]
    while stack:
        current, in_condition_slot = stack.pop()
        if isinstance(current, _FORBIDDEN_SCALAR_AST_NODES):
            msg = f"Invalid {label} expression: {raw!r}"
            raise SQLBuilderError(msg)
        if not in_condition_slot and isinstance(current, (exp.Connector, exp.Predicate)):
            if root.find(*_FORBIDDEN_SCALAR_AST_NODES) is not None:
                msg = f"Invalid {label} expression: {raw!r}"
                raise SQLBuilderError(msg)
            if allow_raw_hint:
                msg = (
                    f"Invalid {label} expression {raw!r}: {label} text cannot be a top-level comparison or AND/OR "
                    f"expression. Pass an expression instead, such as sql.raw({raw!r}), or wrap it in CASE WHEN."
                )
            else:
                msg = (
                    f"Invalid {label} expression {raw!r}: {label} text cannot be a top-level comparison or AND/OR "
                    "expression. Pass a predicate to where() or wrap it in CASE WHEN."
                )
            raise SQLBuilderError(msg)
        if isinstance(current, exp.If):
            cond = current.this
            if isinstance(cond, exp.Expr):
                stack.append((cond, True))
            for key in ("true", "false"):
                branch = current.args.get(key)
                if isinstance(branch, exp.Expr):
                    stack.append((branch, False))
            continue
        if isinstance(current, exp.Filter):
            if isinstance(current.this, exp.Expr):
                stack.append((current.this, False))
            where_node = current.args.get("expression")
            if isinstance(where_node, exp.Where) and isinstance(where_node.this, exp.Expr):
                stack.append((where_node.this, True))
            elif isinstance(where_node, exp.Expr):
                stack.append((where_node, True))
            continue
        if isinstance(current, exp.Window):
            if isinstance(current.this, exp.Expr):
                stack.append((current.this, False))
            stack.extend(
                (part_expr, False)
                for part_expr in current.args.get("partition_by") or ()
                if isinstance(part_expr, exp.Expr)
            )
            order_node = current.args.get("order")
            if isinstance(order_node, exp.Order):
                for order_item in order_node.expressions:
                    target = order_item.this if isinstance(order_item, exp.Ordered) else order_item
                    if isinstance(target, exp.Expr):
                        stack.append((target, False))
            continue
        stack.extend((child, in_condition_slot) for child in current.iter_expressions())


def _is_bare_table_identifier(value: Any) -> bool:
    if type(value) is not str:
        return False
    if not value.isascii() or not value.isidentifier():
        return False
    lowered = value.lower()
    return lowered not in _BARE_KEYWORDS and lowered != "as"


def _is_bare_alias_identifier(value: Any) -> bool:
    return type(value) is str and value.isascii() and value.isidentifier() and value.lower() != "as"


def _is_simple_identifier(value: str) -> bool:
    stripped = value.strip()
    if not stripped:
        return False
    if "$" not in stripped:
        if "." not in stripped:
            return stripped.isascii() and stripped.isidentifier() and stripped.lower() not in _BARE_KEYWORDS
        parts = stripped.split(".")
        return 1 <= len(parts) <= _MAX_DIRECT_TABLE_PARTS and all(p.isascii() and p.isidentifier() for p in parts)
    if not _SIMPLE_IDENTIFIER_RE.fullmatch(stripped):
        return False
    return "." in stripped or stripped.lower() not in _BARE_KEYWORDS


def _simple_column_expression(value: str) -> exp.Column:
    parts = value.strip().split(".")
    identifiers = [exp.Identifier(this=part, quoted=False) for part in parts]
    if len(parts) == 1:
        return exp.Column(this=identifiers[0])
    if len(parts) == QUALIFIED_IDENTIFIER_PARTS:
        return exp.Column(this=identifiers[1], table=identifiers[0])
    return exp.Column(this=identifiers[2], table=identifiers[1], db=identifiers[0])
