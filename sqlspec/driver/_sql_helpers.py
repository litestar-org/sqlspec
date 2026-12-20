"""Pure helper functions for SQL dialect translation.

These functions are extracted from SQLTranslatorMixin to eliminate
cross-trait attribute access that causes mypyc segmentation faults.
"""

from typing import TYPE_CHECKING, Final, NoReturn

from sqlglot import exp, parse_one

from sqlspec.core.statement import SQL
from sqlspec.exceptions import SQLConversionError

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.core.statement import Statement


__all__ = (
    "DEFAULT_PRETTY",
    "convert_to_dialect",
    "generate_sql_safely",
    "parse_statement_safely",
    "raise_conversion_error",
    "raise_parse_error",
    "raise_statement_parse_error",
)


DEFAULT_PRETTY: Final[bool] = True


def parse_statement_safely(statement: "Statement", dialect: "DialectType | None") -> "exp.Expr":
    """Parse statement with error handling.

    Args:
        statement: SQL statement to parse.
        dialect: Source dialect for parsing.

    Returns:
        Parsed expression.
    """
    try:
        sql_string = str(statement)
        return parse_one(sql_string, dialect=dialect)
    except Exception as e:
        raise_parse_error(e)


def generate_sql_safely(expression: "exp.Expr", dialect: "DialectType | None", pretty: bool) -> str:
    """Generate SQL with error handling.

    Args:
        expression: Parsed expression to convert.
        dialect: Target SQL dialect.
        pretty: Whether to format the output SQL.

    Returns:
        Generated SQL string.
    """
    try:
        return expression.sql(dialect=dialect, pretty=pretty)
    except Exception as e:
        raise_conversion_error(dialect, e)


def convert_to_dialect(
    statement: "Statement",
    source_dialect: "DialectType | None",
    to_dialect: "DialectType | None" = None,
    pretty: bool = DEFAULT_PRETTY,
) -> str:
    """Convert a statement to a target SQL dialect.

    Args:
        statement: SQL statement to convert.
        source_dialect: Source dialect for parsing.
        to_dialect: Target dialect (defaults to source_dialect).
        pretty: Whether to format the output SQL.

    Returns:
        SQL string in target dialect.
    """
    parsed_expression: exp.Expr

    if statement is not None and isinstance(statement, SQL):
        expr = statement._get_shared_expression()
        if expr is None:
            raise_statement_parse_error()
        parsed_expression = expr
    elif isinstance(statement, exp.Expr):
        parsed_expression = statement
    else:
        parsed_expression = parse_statement_safely(statement, source_dialect)

    target_dialect = to_dialect or source_dialect

    return generate_sql_safely(parsed_expression, target_dialect, pretty)


def raise_statement_parse_error() -> "NoReturn":
    """Raise error for unparsable statements.

    Raises:
        SQLConversionError: Always raised.
    """
    msg = "Statement could not be parsed"
    raise SQLConversionError(msg)


def raise_parse_error(e: Exception) -> "NoReturn":
    """Raise error for parsing failures.

    Args:
        e: Original exception that caused the failure.

    Raises:
        SQLConversionError: Always raised.
    """
    error_msg = f"Failed to parse SQL statement: {e!s}"
    error = SQLConversionError(error_msg)
    error.__cause__ = e
    raise error from e


def raise_conversion_error(dialect: "DialectType | None", e: Exception) -> "NoReturn":
    """Raise error for conversion failures.

    Args:
        dialect: Target dialect that caused the failure.
        e: Original exception that caused the failure.

    Raises:
        SQLConversionError: Always raised.
    """
    error_msg = f"Failed to convert SQL expression to {dialect}: {e!s}"
    error = SQLConversionError(error_msg)
    error.__cause__ = e
    raise error from e
