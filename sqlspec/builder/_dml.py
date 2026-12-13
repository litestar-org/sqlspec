"""Reusable mixins for INSERT/UPDATE/DELETE builders."""

import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Self, cast

import sqlglot
from mypy_extensions import mypyc_attr, trait
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from sqlspec.builder._base import QueryBuilder
from sqlspec.builder._column import Column, ColumnExpression, FunctionColumn
from sqlspec.builder._expression_wrappers import ExpressionWrapper
from sqlspec.builder._parsing_utils import (
    _BARE_KEYWORDS,
    _SIMPLE_IDENTIFIER_RE,
    _normalize_dialect,
    _parse_table_reference,
    _simple_column_expression,
    resolve_value_expression,
    unwrap_expression_source,
)
from sqlspec.core.query_modifiers import parse_column_for_condition
from sqlspec.core.statement import SQL
from sqlspec.exceptions import SQLBuilderError, SQLSpecError, with_cause
from sqlspec.protocols import SQLBuilderProtocol
from sqlspec.utils.serializers._schema import schema_dump
from sqlspec.utils.type_guards import is_dict

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._select import Case

__all__ = (
    "DeleteFromClauseMixin",
    "InsertFromSelectMixin",
    "InsertIntoClauseMixin",
    "InsertValuesMixin",
    "ReturningClauseMixin",
    "UpdateFromClauseMixin",
    "UpdateSetClauseMixin",
    "UpdateTableClauseMixin",
)

ARG_PAIR_COUNT = 2
SINGLE_VALUE_COUNT = 1
_RETURNING_WORD_PART = r"[A-Za-z0-9_$]*[A-Za-z_$][A-Za-z0-9_$]*"
_RETURNING_WORD_RE: Final["re.Pattern[str]"] = re.compile(rf"{_RETURNING_WORD_PART}(?:\.{_RETURNING_WORD_PART}){{0,2}}")
_SQL_VALUE_CARRIER_TYPES: Final[tuple[type[Any], ...]] = (
    exp.Expr,
    QueryBuilder,
    SQL,
    Column,
    FunctionColumn,
    ColumnExpression,
    ExpressionWrapper,
)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class DeleteFromClauseMixin:
    """Mixin providing FROM clause support for DELETE builders."""

    __slots__ = ()

    dialect: "DialectType | None"

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def from_(self, table: str) -> Self:
        builder = cast("QueryBuilder", self)
        if (
            builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("delete",)
            and _is_bare_table_identifier(table)
        ):
            builder._shape_ops.append(("delete_from", table))
            return self
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Delete())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Delete):
            msg = f"Base expression for Delete is {type(current_expr).__name__}, expected Delete."
            raise SQLBuilderError(msg)

        assert current_expr is not None
        current_expr.set("this", _parse_table_reference(table, dialect=cast("QueryBuilder", self).dialect))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class InsertIntoClauseMixin:
    __slots__ = ()

    dialect: "DialectType | None"

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def into(self, table: str) -> Self:
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Insert())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Insert):
            msg = "Cannot set target table on a non-INSERT expression."
            raise SQLBuilderError(msg)

        assert current_expr is not None
        current_expr.set("this", _parse_table_reference(table, dialect=cast("QueryBuilder", self).dialect))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class InsertValuesMixin:
    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    _columns: list[str]

    def columns(self, *columns: str | exp.Expr) -> Self:
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Insert())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Insert):
            msg = "Cannot set columns on a non-INSERT expression."
            raise SQLBuilderError(msg)

        assert current_expr is not None
        current_this = current_expr.args.get("this")
        if current_this is None:
            msg = "Table must be set using .into() before setting columns."
            raise SQLBuilderError(msg)

        if columns:
            identifiers = [exp.to_identifier(col) if isinstance(col, str) else col for col in columns]
            table_expression = current_this.this if isinstance(current_this, exp.Schema) else current_this
            current_expr.set("this", exp.Schema(this=table_expression.copy(), expressions=identifiers))
        elif isinstance(current_this, exp.Schema):
            table_name = current_this.this
            current_expr.set("this", exp.Table(this=table_name))

        try:
            cols = self._columns
            if not columns:
                cols.clear()
            else:
                cols[:] = [col if isinstance(col, str) else str(col) for col in columns]
        except AttributeError:
            pass
        return self

    def values(self, *values: Any, **kwargs: Any) -> Self:
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Insert())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Insert):
            msg = "Cannot add values to a non-INSERT expression."
            raise SQLBuilderError(msg)

        assert current_expr is not None
        if current_expr.args.get("this") is None:
            msg = "The target table must be set using .into() before adding values."
            raise SQLBuilderError(msg)

        builder = cast("QueryBuilder", self)

        positional_values = list(values)
        if len(positional_values) == SINGLE_VALUE_COUNT and is_dict(positional_values[0]) and not kwargs:
            kwargs = positional_values[0]
            positional_values = []

        if kwargs and positional_values:
            msg = "Cannot mix positional values with keyword values."
            raise SQLBuilderError(msg)

        row_expressions: list[exp.Expr] = []
        column_defs: list[str] = list(self._columns or [])

        if kwargs:
            if not column_defs:
                self.columns(*kwargs.keys())
                column_defs = list(self._columns or [])
                ordered_items = list(kwargs.items())
            else:
                ordered_items = self._align_mapping_to_columns(kwargs, column_defs)
            for col, val in ordered_items:
                column_name = str(col).split(".")[-1]
                resolved = resolve_value_expression(val, self, column_name)
                if resolved is not None:
                    row_expressions.append(resolved)
                    continue
                placeholder, _ = builder.create_placeholder(val, column_name)
                row_expressions.append(placeholder)
        else:
            if column_defs and len(positional_values) != len(column_defs):
                msg = (
                    f"Number of values ({len(positional_values)}) does not match the number of specified columns "
                    f"({len(column_defs)})."
                )
                raise SQLBuilderError(msg)

            for index, raw_value in enumerate(positional_values):
                if column_defs and index < len(column_defs):
                    column_token = column_defs[index]
                    column_name = column_token.rsplit(".", maxsplit=1)[-1]
                else:
                    column_name = f"value_{index + 1}"
                resolved = resolve_value_expression(raw_value, self, column_name)
                if resolved is not None:
                    row_expressions.append(resolved)
                    continue
                placeholder, _ = builder.create_placeholder(raw_value, column_name)
                row_expressions.append(placeholder)

        values_node = current_expr.args.get("expression")
        tuple_expression = exp.Tuple(expressions=row_expressions)
        if isinstance(values_node, exp.Values):
            values_node.append("expressions", tuple_expression)
        else:
            current_expr.set("expression", exp.Values(expressions=[tuple_expression]))
        return self

    def add_values(self, values: Sequence[Any]) -> Self:
        return self.values(*values)

    def _align_mapping_to_columns(self, row: "Mapping[str, Any]", column_defs: list[str]) -> "list[tuple[str, Any]]":
        """Order a mapping row to match the declared INSERT column list.

        Keys match declared columns by exact name, or by the unqualified column
        name when the declared columns are qualified and their leaf names are
        distinct. A row whose key set differs from the declared columns is
        rejected rather than bound positionally.

        Args:
            row: Mapping of column name to value for one row.
            column_defs: Column names in the order they appear in the INSERT column list.

        Returns:
            Key-value pairs in declared column order.

        Raises:
            SQLBuilderError: If the row keys do not match the declared columns.
        """
        if len(row) == len(column_defs):
            if all(column in row for column in column_defs):
                return [(column, row[column]) for column in column_defs]
            leaf_names = [column.rsplit(".", maxsplit=1)[-1] for column in column_defs]
            if len(set(leaf_names)) == len(leaf_names) and all(leaf in row for leaf in leaf_names):
                return [(leaf, row[leaf]) for leaf in leaf_names]
        msg = f"Mapping keys {sorted(map(str, row))} do not match the declared columns {column_defs}."
        raise SQLBuilderError(msg)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class InsertFromSelectMixin:
    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def from_select(self, select_builder: SQLBuilderProtocol) -> Self:
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Insert())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Insert):
            msg = "Cannot set INSERT source on a non-INSERT expression."
            raise SQLBuilderError(msg)

        assert current_expr is not None
        if current_expr.args.get("this") is None:
            msg = "The target table must be set using .into() before adding values."
            raise SQLBuilderError(msg)

        builder = cast("QueryBuilder", self)
        select_expr: exp.Expr | None = builder._embed_subquery(select_builder, alias_hint="insert_src")

        if select_expr is not None and isinstance(select_expr, (exp.Select, exp.SetOperation)):
            select_with = select_expr.args.get("with_")
            if isinstance(select_with, exp.With):
                select_expr.set("with_", None)
                existing_with = current_expr.args.get("with_")
                if isinstance(existing_with, exp.With):
                    for cte_node in select_with.expressions:
                        if cte_node not in existing_with.expressions:
                            existing_with.append("expressions", cte_node.copy())
                    if select_with.args.get("recursive"):
                        existing_with.set("recursive", True)
                else:
                    current_expr.set("with_", select_with)
            current_expr.set("expression", select_expr)
        else:
            msg = "SelectBuilder must have a valid SELECT expression."
            raise SQLBuilderError(msg)
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class UpdateTableClauseMixin:
    __slots__ = ()

    dialect: "DialectType | None"

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def table(self, table_name: str, alias: str | None = None) -> Self:
        builder = cast("QueryBuilder", self)
        if (
            builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("update",)
            and _is_bare_table_identifier(table_name)
            and (alias is None or _is_bare_alias_identifier(alias))
        ):
            builder._shape_ops.append(("update_table", table_name, alias))
            return self
        current_expr = self.get_expression()
        if current_expr is None or not isinstance(current_expr, exp.Update):
            self.set_expression(exp.Update(this=None, expressions=[]))
            current_expr = self.get_expression()

        assert current_expr is not None

        current_expr.set("this", _parse_table_reference(table_name, alias, cast("QueryBuilder", self).dialect))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class UpdateSetClauseMixin:
    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...
    def set(self, *args: Any, **kwargs: Any) -> Self:
        if not args and not kwargs:
            return self
        builder = cast("QueryBuilder", self)
        if (
            builder._shape_valid
            and builder._raw_expr is None
            and builder._shape_ops
            and builder._shape_ops[0] == ("update",)
        ):
            if not args and kwargs:
                if all(
                    col.isascii() and col.isidentifier() and _is_scalar_update_value(val) for col, val in kwargs.items()
                ):
                    pairs = tuple((col, builder._bind_unique_parameter(val, col)) for col, val in kwargs.items())
                    builder._shape_ops.append(("update_set", pairs))
                    return self
            elif len(args) == ARG_PAIR_COUNT and not kwargs:
                col, val = args
                if type(col) is str and col.isascii() and col.isidentifier() and _is_scalar_update_value(val):
                    param_name = builder._bind_unique_parameter(val, col)
                    builder._shape_ops.append(("update_set", ((col, param_name),)))
                    return self
            elif len(args) == SINGLE_VALUE_COUNT and (type(args[0]) is dict or isinstance(args[0], Mapping)):
                all_values = dict(args[0], **kwargs) if kwargs else args[0]
                if not all_values:
                    return self
                if all(
                    type(col) is str and col.isascii() and col.isidentifier() and _is_scalar_update_value(val)
                    for col, val in all_values.items()
                ):
                    pairs = tuple((col, builder._bind_unique_parameter(val, col)) for col, val in all_values.items())
                    builder._shape_ops.append(("update_set", pairs))
                    return self
        current_expr = self.get_expression()
        if current_expr is None:
            self.set_expression(exp.Update())
            current_expr = self.get_expression()

        if not isinstance(current_expr, exp.Update):
            msg = "Cannot add SET clause to non-UPDATE expression."
            raise SQLBuilderError(msg)

        assert current_expr is not None

        assignments: list[exp.Expr] = []
        if len(args) == ARG_PAIR_COUNT and not kwargs:
            col, val = args
            col_expr = col if isinstance(col, exp.Column) else self._assignment_target(col)
            assignments.append(exp.EQ(this=col_expr, expression=self._process_update_value(val, col)))
        elif (len(args) == SINGLE_VALUE_COUNT and (type(args[0]) is dict or isinstance(args[0], Mapping))) or kwargs:
            all_values = dict(args[0] if args else {}, **kwargs)
            for col, val in all_values.items():
                assignments.append(
                    exp.EQ(this=self._assignment_target(col), expression=self._process_update_value(val, col))
                )
        else:
            msg = "Invalid arguments for set(): use (column, value), mapping, or kwargs."
            raise SQLBuilderError(msg)

        existing = current_expr.args.get("expressions", [])
        current_expr.set("expressions", existing + assignments)
        return self

    def set_from(self, data: Any, *, exclude_unset: bool = True) -> Self:
        """Set columns from a dict, dataclass, msgspec.Struct, Pydantic model, or attrs class.

        Schema instances are normalised via :func:`sqlspec.utils.serializers.schema_dump`
        with ``wire_format=False`` and dispatched to :meth:`set` via keyword unpack. The
        dict shape uses Python attribute names regardless of msgspec ``rename=`` or
        Pydantic ``Field(alias=...)``.

        Args:
            data: A dict, dataclass instance, ``msgspec.Struct``, ``pydantic.BaseModel``,
                or ``attrs``-decorated class instance.
            exclude_unset: If True, exclude fields that were never set (msgspec UNSET,
                Pydantic ``model_fields_set``, dataclass empty defaults). No-op for attrs.

        Returns:
            The current builder instance for method chaining.
        """
        payload = schema_dump(data, exclude_unset=exclude_unset, wire_format=False)
        return self.set(**payload)

    def _assignment_target(self, col: Any) -> exp.Expr:
        """Build the SET target column, splitting dotted names into qualifier and column."""
        if isinstance(col, str):
            try:
                return parse_column_for_condition(col)
            except SQLSpecError as exc:
                raise with_cause(SQLBuilderError(str(exc)), exc) from exc
        return exp.column(col, copy=False)

    def _process_update_value(self, val: Any, col: Any) -> exp.Expr:
        column_name = col if isinstance(col, str) else str(col)
        if "." in column_name:
            column_name = column_name.split(".")[-1]
        resolved = resolve_value_expression(val, self, column_name or "set_src")
        if resolved is not None:
            return resolved
        sql_builder = cast("QueryBuilder", self)
        param_name = sql_builder._bind_unique_parameter(val, column_name)
        return exp.Placeholder(this=param_name)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class UpdateFromClauseMixin:
    __slots__ = ()

    dialect: "DialectType | None"

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def from_(self, table: str | exp.Expr | Any, alias: str | None = None) -> Self:
        """Add a table or subquery to the UPDATE statement's FROM clause.

        Args:
            table: Target table name, expression, or builder instance.
            alias: Optional alias for the source table or subquery.

        Returns:
            The current builder instance for method chaining.

        Raises:
            SQLBuilderError: If called on a non-UPDATE expression or with an unsupported table type.
        """
        current_expr = self.get_expression()
        if current_expr is None or not isinstance(current_expr, exp.Update):
            msg = "Cannot add FROM clause to non-UPDATE expression. Set the main table first."
            raise SQLBuilderError(msg)

        builder = cast("QueryBuilder", self)
        table_expr: exp.Expr
        unwrapped_source = unwrap_expression_source(table, builder=builder)
        if isinstance(table, str):
            table_expr = _parse_table_reference(table, alias, builder.dialect)
        elif unwrapped_source is not None:
            source_copy = unwrapped_source.copy() if isinstance(table, exp.Expr) else unwrapped_source
            source_copy = builder._merge_subquery_fragments(source_copy)
            if isinstance(source_copy, (exp.Select, exp.SetOperation)):
                table_expr = exp.Subquery(this=source_copy)
                if alias:
                    table_expr = exp.alias_(table_expr, alias, table=True, copy=False)
            else:
                table_expr = (
                    exp.alias_(source_copy, alias, table=not isinstance(source_copy, exp.Func), copy=False)
                    if alias
                    else source_copy
                )
        elif (
            hasattr(table, "build")
            or hasattr(table, "to_statement")
            or hasattr(table, "get_expression")
            or hasattr(table, "_expression")
        ):
            raw_expression: Any = None
            build_final = getattr(table, "_build_final_expression", None)
            get_expr = getattr(table, "get_expression", None)
            if callable(build_final):
                raw_expression = build_final(copy=True)
            elif callable(get_expr):
                raw_expression = get_expr()
            else:
                raw_expression = getattr(table, "_expression", None)

            if raw_expression is None:
                msg = "Subquery builder has no expression to include in FROM clause."
                raise SQLBuilderError(msg)

            subquery_copy = (
                raw_expression
                if isinstance(table, QueryBuilder)
                else raw_expression.copy()
                if hasattr(raw_expression, "copy")
                else raw_expression
            )
            builder_alias = getattr(table, "alias_name", None) or getattr(table, "alias", None)
            if not isinstance(builder_alias, str):
                builder_alias = None
            if not builder_alias and hasattr(raw_expression, "alias_or_name"):
                builder_alias = raw_expression.alias_or_name
            effective_alias = alias or builder_alias or "subquery"

            subquery_params = getattr(table, "parameters", {})
            if subquery_params and isinstance(subquery_params, dict):
                param_mapping = builder._merge_cte_parameters(effective_alias, subquery_params)
                if param_mapping:
                    subquery_copy = builder._update_placeholders(subquery_copy, param_mapping)

            if isinstance(subquery_copy, exp.Values):
                if alias:
                    cols: list[str] = []
                    existing_alias = subquery_copy.args.get("alias")
                    source_columns = getattr(table, "columns", None)
                    if existing_alias and existing_alias.args.get("columns"):
                        cols = [c.name for c in existing_alias.args["columns"]]
                    elif isinstance(source_columns, (list, tuple)):
                        cols = [str(c) for c in source_columns]
                    table_expr = exp.alias_(subquery_copy, alias, table=cols or False, copy=False)
                else:
                    table_expr = subquery_copy
            elif isinstance(subquery_copy, exp.Subquery):
                table_expr = exp.alias_(subquery_copy, alias, table=True, copy=False) if alias else subquery_copy
            elif isinstance(subquery_copy, (exp.Select, exp.SetOperation)):
                table_expr = exp.Subquery(this=subquery_copy)
                if alias or builder_alias:
                    table_expr = exp.alias_(table_expr, alias or builder_alias, table=True, copy=False)
            else:
                msg = "UPDATE FROM builder sources must be SELECT, VALUES, or subquery expressions."
                raise SQLBuilderError(msg)
        else:
            msg = f"Unsupported table type for FROM clause: {type(table)}"
            raise SQLBuilderError(msg)

        from_clause = current_expr.args.get("from_")
        if from_clause is None:
            current_expr.set("from_", exp.From(this=table_expr))
        else:
            from_table = from_clause.this
            from_table.append("joins", exp.Join(this=table_expr))

        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class ReturningClauseMixin:
    """Mixin providing RETURNING clause support for DML builders."""

    __slots__ = ()

    dialect: "DialectType | None"

    def returning(self, *columns: "str | exp.Expr | Column | ExpressionWrapper | Case") -> Self:
        """Add RETURNING clause to the DML statement.

        Each string is one SQL projection parsed with the builder dialect, so it must be trusted
        text, as with ``Select.select``. Other arguments must be SQLGlot nodes, SQLSpec expression
        wrappers, ``SQL`` objects, or query builders.

        Args:
            *columns: Columns or expressions to return.

        Returns:
            The builder instance for method chaining.

        Raises:
            SQLBuilderError: If expression not initialized or not DML, if no column is given, if a
                string is not exactly one projection, or if an argument cannot render as SQL.
        """
        builder = cast("QueryBuilder", self)
        current_expr = builder.get_expression()
        if current_expr is None:
            msg = "Cannot add RETURNING: expression not initialized."
            raise SQLBuilderError(msg)
        if not isinstance(current_expr, (exp.Insert, exp.Update, exp.Delete)):
            msg = "RETURNING only supported for INSERT, UPDATE, DELETE statements."
            raise SQLBuilderError(msg)
        if not columns:
            msg = "RETURNING requires at least one column or expression."
            raise SQLBuilderError(msg)
        returning_exprs = [
            _parse_returning_column(col, builder.dialect)
            if isinstance(col, str)
            else _resolve_returning_value(col, builder)
            for col in columns
        ]
        current_expr.set("returning", exp.Returning(expressions=returning_exprs))
        return self


def _parse_returning_column(column: str, dialect: "DialectType | None") -> exp.Expr:
    """Parse one ``.returning()`` string into a single projection.

    Bare and dotted words stay columns, including keyword spellings such as ``user`` and words
    starting with a digit such as ``2fa``. A word of only digits is a number.

    Args:
        column: Projection text.
        dialect: Dialect whose tokenizer and parser read the text.

    Returns:
        The parsed projection.

    Raises:
        SQLBuilderError: If the text is not exactly one projection.
    """
    stripped = column.strip()
    if _SIMPLE_IDENTIFIER_RE.fullmatch(stripped):
        return _simple_column_expression(stripped)
    if _RETURNING_WORD_RE.fullmatch(stripped):
        return exp.column(*stripped.split(".")[::-1], copy=False)
    msg = f"Invalid RETURNING expression {column!r}: pass one column or expression per argument."
    try:
        statements = sqlglot.parse(f"SELECT {stripped}", dialect=_normalize_dialect(dialect))
    except (ParseError, TokenError) as exc:
        raise with_cause(SQLBuilderError(msg), exc) from exc
    select = statements[0] if len(statements) == 1 else None
    if not isinstance(select, exp.Select) or len(select.expressions) != 1:
        raise SQLBuilderError(msg)
    if any(value for key, value in select.args.items() if key != "expressions"):
        raise SQLBuilderError(msg)
    projection: exp.Expr = select.expressions[0]
    return projection


def _resolve_returning_value(value: Any, builder: Any) -> exp.Expr:
    """Render a non-string ``.returning()`` argument, rejecting anything that is not a SQL carrier.

    Args:
        value: Argument passed to ``.returning()``.
        builder: Query builder receiving merged parameters.

    Returns:
        The projection expression.

    Raises:
        SQLBuilderError: If the value is not a SQLGlot node, expression wrapper, ``SQL`` object,
            or query builder.
    """
    resolved = resolve_value_expression(value, builder, "returning")
    if resolved is None:
        msg = f"Unsupported RETURNING value of type {type(value).__name__}."
        raise SQLBuilderError(msg)
    return resolved


def _is_bare_table_identifier(value: Any) -> bool:
    if type(value) is not str:
        return False
    if not value.isascii() or not value.isidentifier():
        return False
    lowered = value.lower()
    return lowered not in _BARE_KEYWORDS and lowered != "as"


def _is_bare_alias_identifier(value: Any) -> bool:
    return type(value) is str and value.isascii() and value.isidentifier() and value.lower() != "as"


def _is_scalar_update_value(value: Any) -> bool:
    if (
        value is None
        or type(value) is str
        or type(value) is int
        or type(value) is float
        or type(value) is bool
        or type(value) is bytes
        or type(value) is bytearray
    ):
        return True
    return not isinstance(value, _SQL_VALUE_CARRIER_TYPES)
