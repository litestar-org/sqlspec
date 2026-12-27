"""INSERT statement builder.

Provides a fluent interface for building SQL INSERT queries with
parameter binding and validation.
"""

from typing import TYPE_CHECKING, Any, ClassVar, Final, Self, cast

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.builder._base import QueryBuilder
from sqlspec.builder._dml import (
    _RETURNING_WORD_RE,
    InsertFromSelectMixin,
    InsertIntoClauseMixin,
    InsertValuesMixin,
    ReturningClauseMixin,
    _is_bare_table_identifier,
    _is_scalar_update_value,
)
from sqlspec.builder._explain import ExplainMixin
from sqlspec.builder._parsing_utils import (
    _SIMPLE_IDENTIFIER_RE,
    _parse_table_reference,
    _simple_column_expression,
    resolve_value_expression,
)
from sqlspec.core.query_modifiers import parse_column_for_condition
from sqlspec.exceptions import SQLBuilderError, SQLSpecError, with_cause
from sqlspec.utils.serializers._schema import schema_dump, serialize_collection
from sqlspec.utils.type_guards import is_dict

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._column import Column
    from sqlspec.builder._expression_wrappers import ExpressionWrapper
    from sqlspec.builder._select import Case


__all__ = ("ConflictBuilder", "Insert")

ERR_MSG_TABLE_NOT_SET: Final[str] = "The target table must be set using .into() before adding values."
ERR_MSG_INTERNAL_EXPRESSION_TYPE: Final[str] = "Internal error: expression is not an Insert instance as expected."
ERR_MSG_EXPRESSION_NOT_INITIALIZED: Final[str] = "Internal error: base expression not initialized."


@mypyc_attr(allow_interpreted_subclasses=True)
class Insert(
    QueryBuilder, ReturningClauseMixin, InsertValuesMixin, InsertFromSelectMixin, InsertIntoClauseMixin, ExplainMixin
):
    """Builder for INSERT statements.

    Constructs SQL INSERT queries with parameter binding and validation.
    """

    __slots__ = ("_columns",)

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
        """Initialize INSERT with optional table.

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

        self._columns: list[str] = []

        self._initialize_expression()

        if table:
            self.into(table)

    def into(self, table: str) -> Self:
        """Set target table, recording lazily for bare table identifiers."""
        if (
            self._shape_valid
            and self._raw_expr is None
            and self._shape_ops
            and self._shape_ops[0] == ("insert",)
            and _is_bare_table_identifier(table)
        ):
            self._shape_ops.append(("insert_into", table))
            return self
        InsertIntoClauseMixin.into(self, table)
        return self

    def columns(self, *columns: str | exp.Expr) -> Self:
        """Set target column list, recording lazily for plain string column names."""
        if (
            columns
            and self._shape_valid
            and self._raw_expr is None
            and self._shape_ops
            and self._shape_ops[0] == ("insert",)
            and self._has_lazy_table()
            and all(type(col) is str for col in columns)
        ):
            col_names = cast("tuple[str, ...]", columns)
            self._shape_ops.append(("insert_columns", col_names))
            self._columns[:] = col_names
            return self
        InsertValuesMixin.columns(self, *columns)
        return self

    def values(self, *values: Any, **kwargs: Any) -> Self:
        """Bind a row of values, recording lazily when all values are bound parameters."""
        if (
            self._shape_valid
            and self._raw_expr is None
            and self._shape_ops
            and self._shape_ops[0] == ("insert",)
            and self._has_lazy_table()
        ):
            if len(values) == 1 and is_dict(values[0]) and not kwargs:
                mapping_values = cast("Mapping[str, Any]", values[0])
                if mapping_values and all(type(key) is str for key in mapping_values):
                    return self._record_lazy_mapping_values(mapping_values)
            elif kwargs and not values:
                return self._record_lazy_mapping_values(kwargs)
            elif values and not kwargs:
                return self._record_lazy_positional_values(values)
        InsertValuesMixin.values(self, *values, **kwargs)
        return self

    def returning(self, *columns: "str | exp.Expr | Column | ExpressionWrapper | Case") -> Self:
        """Add RETURNING clause, recording lazily for simple identifier or star projections."""
        if (
            columns
            and self._shape_valid
            and self._raw_expr is None
            and self._shape_ops
            and self._shape_ops[0] == ("insert",)
        ):
            normalized: list[str] = []
            for col in columns:
                simple_col = _normalize_lazy_returning_column(col)
                if simple_col is None:
                    ReturningClauseMixin.returning(self, *columns)
                    return self
                normalized.append(simple_col)
            self._shape_ops.append(("insert_returning", tuple(normalized)))
            return self
        ReturningClauseMixin.returning(self, *columns)
        return self

    def get_insert_expression(self) -> exp.Insert:
        """Get the insert expression (public API)."""
        return self._insert_expression()

    def values_from(self, data: Any, *, exclude_unset: bool = True) -> "Self":
        """Add a row of values from a dict, dataclass, msgspec.Struct, Pydantic model, or attrs class.

        Schema instances are normalised via :func:`sqlspec.utils.serializers.schema_dump`
        with ``wire_format=False`` then bound as a single row. The dict shape uses Python
        attribute names regardless of msgspec ``rename=`` or Pydantic ``Field(alias=...)``;
        wire-aligned names never make sense for SQL column binding.

        Args:
            data: A dict, dataclass instance, ``msgspec.Struct``, ``pydantic.BaseModel``,
                or ``attrs``-decorated class instance.
            exclude_unset: If True, exclude fields that were never set. Honoured by
                msgspec (UNSET fields), Pydantic (``model_fields_set``), and dataclass
                (via empty default-field semantics). No-op for attrs.

        Returns:
            The current builder instance for method chaining.
        """
        payload = schema_dump(data, exclude_unset=exclude_unset, wire_format=False)
        return self._bind_mapping_values(payload)

    def values_from_many(self, items: "Sequence[Any]", *, exclude_unset: bool = True) -> "Self":
        """Add multiple rows from a sequence of dicts, dataclasses, msgspec Structs, Pydantic models, or attrs classes.

        Each item is normalised via :func:`sqlspec.utils.serializers.schema_dump` with
        ``wire_format=False`` then bound as a multi-row INSERT. Mixed schema kinds in the
        same sequence are supported (each item normalises independently); however, the
        resulting dict shapes must agree on key sets.

        Args:
            items: A sequence of schema instances or dicts.
            exclude_unset: See :meth:`values_from` for per-library semantics.

        Returns:
            The current builder instance for method chaining. Empty input returns the
            builder unchanged.
        """
        if not items:
            return self
        payload = serialize_collection(items, exclude_unset=exclude_unset, wire_format=False)
        return self._bind_mapping_values_many(payload)

    def on_conflict(self, *columns: str) -> "ConflictBuilder":
        """Adds an ON CONFLICT clause with specified columns.

        Args:
            *columns: Column names that define the conflict. If no columns provided,
                creates an ON CONFLICT without specific columns (catches all conflicts).

        Returns:
            A ConflictBuilder instance for chaining conflict resolution methods.
        """
        return ConflictBuilder(self, columns)

    def on_conflict_do_nothing(self, *columns: str) -> "Insert":
        """Adds an ON CONFLICT DO NOTHING clause (convenience method).

        Args:
            *columns: Column names that define the conflict. If no columns provided,
                creates an ON CONFLICT without specific columns.

        Returns:
            The current builder instance for method chaining.
        """
        return self.on_conflict(*columns).do_nothing()

    def on_duplicate_key_update(self, **kwargs: Any) -> "Insert":
        """Adds MySQL-style ON DUPLICATE KEY UPDATE clause.

        Args:
            **kwargs: Column-value pairs to update on duplicate key.

        Returns:
            The current builder instance for method chaining.
        """
        if not kwargs:
            return self

        insert_expr = self._insert_expression()

        set_expressions = _build_conflict_set_expressions(self, kwargs)

        on_conflict = exp.OnConflict(duplicate=True, action=exp.var("UPDATE"), expressions=set_expressions or None)

        insert_expr.set("conflict", on_conflict)

        return self

    def _initialize_expression(self) -> None:
        """Initialize lazy shape state for INSERT without allocating an AST."""
        self._raw_expr = None
        self._shape_ops = [("insert",)]
        self._shape_valid = True

    def _materialize_expression(self) -> exp.Insert:
        """Materialize a SQLGlot Insert AST from recorded shape operations."""
        expr = exp.Insert()
        ops = self._shape_ops
        if not ops:
            return expr
        for op in ops:
            if len(op) == 1:
                continue
            op_name = op[0]
            if op_name == "insert_into":
                expr.set("this", _parse_table_reference(op[1], dialect=self.dialect))
            elif op_name == "insert_columns":
                current_this = expr.args.get("this")
                if current_this is not None:
                    identifiers = [exp.to_identifier(col) for col in op[1]]
                    table_expression = current_this.this if isinstance(current_this, exp.Schema) else current_this
                    expr.set("this", exp.Schema(this=table_expression.copy(), expressions=identifiers))
            elif op_name == "insert_values":
                row_expressions: list[exp.Expr] = [exp.Placeholder(this=param_name) for param_name in op[1]]
                tuple_expression = exp.Tuple(expressions=row_expressions)
                values_node = expr.args.get("expression")
                if isinstance(values_node, exp.Values):
                    values_node.append("expressions", tuple_expression)
                else:
                    expr.set("expression", exp.Values(expressions=[tuple_expression]))
            elif op_name == "insert_returning":
                returning_exprs: list[exp.Expr] = [
                    exp.Star()
                    if col == "*"
                    else (
                        _simple_column_expression(col)
                        if _SIMPLE_IDENTIFIER_RE.fullmatch(col)
                        else exp.column(*col.split(".")[::-1], copy=False)
                    )
                    for col in op[1]
                ]
                expr.set("returning", exp.Returning(expressions=returning_exprs))
        return expr

    def _has_lazy_table(self) -> bool:
        """Return whether a lazy ``insert_into`` op has already been recorded."""
        ops = self._shape_ops
        if not ops or len(ops) <= 1:
            return False
        if ops[1][0] == "insert_into":
            return True
        return any(op[0] == "insert_into" for op in ops)

    def _has_target_table(self) -> bool:
        """Return whether a target table is configured without prematurely materializing lazy state."""
        if self._shape_valid and self._raw_expr is None and self._shape_ops is not None:
            return self._has_lazy_table()
        insert_expr = self._insert_expression()
        return insert_expr.args.get("this") is not None

    def _record_lazy_mapping_values(self, mapping: "Mapping[str, Any]") -> Self:
        """Record mapping values lazily when every value is a plain bound parameter."""
        if not all(_is_scalar_update_value(val) for val in mapping.values()):
            InsertValuesMixin.values(self, mapping)
            return self

        column_defs = self._columns
        if not column_defs:
            self.columns(*mapping.keys())
            ordered_items = list(mapping.items())
        else:
            ordered_items = self._align_mapping_to_columns(mapping, column_defs)

        param_names: list[str] = []
        for col, val in ordered_items:
            column_name = col.rsplit(".", maxsplit=1)[-1]
            param_names.append(self._bind_unique_parameter(val, column_name))

        if self._shape_ops is None:
            msg = "Lazy insert operations buffer is not initialized."
            raise SQLBuilderError(msg)
        self._shape_ops.append(("insert_values", tuple(param_names)))
        return self

    def _record_lazy_positional_values(self, values: tuple[Any, ...]) -> Self:
        """Record positional values lazily when every value is a plain bound parameter."""
        if not all(_is_scalar_update_value(val) for val in values):
            InsertValuesMixin.values(self, *values)
            return self

        column_defs = self._columns
        if column_defs and len(values) != len(column_defs):
            msg = (
                f"Number of values ({len(values)}) does not match the number of specified columns ({len(column_defs)})."
            )
            raise SQLBuilderError(msg)

        param_names: list[str] = []
        for index, raw_value in enumerate(values):
            if column_defs and index < len(column_defs):
                column_name = column_defs[index].rsplit(".", maxsplit=1)[-1]
            else:
                column_name = f"value_{index + 1}"
            param_names.append(self._bind_unique_parameter(raw_value, column_name))

        if self._shape_ops is None:
            msg = "Lazy insert operations buffer is not initialized."
            raise SQLBuilderError(msg)
        self._shape_ops.append(("insert_values", tuple(param_names)))
        return self

    def _create_base_expression(self) -> exp.Insert:
        """Create a base INSERT expression.

        This method is called by the base QueryBuilder during initialization.

        Returns:
            A new sqlglot Insert expression.
        """
        return exp.Insert()

    def _insert_expression(self) -> exp.Insert:
        """Safely gets and casts the internal expression to exp.Insert.

        Returns:
            The internal expression as exp.Insert.

        Raises:
            SQLBuilderError: If the expression is not initialized or is not an Insert.
        """
        if self._expression is None:
            raise SQLBuilderError(ERR_MSG_EXPRESSION_NOT_INITIALIZED)
        if not isinstance(self._expression, exp.Insert):
            raise SQLBuilderError(ERR_MSG_INTERNAL_EXPRESSION_TYPE)
        return self._expression

    def _bind_mapping_values(self, data: "Mapping[str, Any]") -> "Self":
        """Bind a single mapping row."""
        if not self._has_target_table():
            raise SQLBuilderError(ERR_MSG_TABLE_NOT_SET)

        data_keys = list(data.keys())
        if not self._columns:
            self.columns(*data_keys)
        elif set(self._columns) != set(data_keys):
            msg = f"Dictionary keys {set(data_keys)} do not match existing columns {set(self._columns)}."
            raise SQLBuilderError(msg)

        return self.values(*[data[col] for col in self._columns])

    def _bind_mapping_values_many(self, data: "Sequence[Mapping[str, Any]]") -> "Self":
        """Bind many mapping rows."""
        if not data:
            return self

        first_dict = data[0]
        if not self._columns:
            self.columns(*first_dict.keys())

        expected_keys = set(self._columns)
        for i, row_dict in enumerate(data):
            if set(row_dict.keys()) != expected_keys:
                msg = (
                    f"Dictionary at index {i} has keys {set(row_dict.keys())} "
                    f"which do not match expected keys {expected_keys}."
                )
                raise SQLBuilderError(msg)

        for row_dict in data:
            self.values(*[row_dict[col] for col in self._columns])

        return self


class ConflictBuilder:
    """Builder for ON CONFLICT clauses in INSERT statements.

    Constructs conflict resolution clauses using PostgreSQL-style syntax,
    which SQLGlot can transpile to other dialects.
    """

    __slots__ = ("_columns", "_insert_builder")

    def __init__(self, insert_builder: "Insert", columns: tuple[str, ...]) -> None:
        """Initialize ConflictBuilder.

        Args:
            insert_builder: The parent Insert builder
            columns: Column names that define the conflict
        """
        self._insert_builder = insert_builder
        self._columns = columns

    def do_nothing(self) -> "Insert":
        """Add DO NOTHING conflict resolution.

        Returns:
            The parent Insert builder for method chaining.
        """
        insert_expr = self._insert_builder.get_insert_expression()

        conflict_keys = self._build_conflict_keys()
        on_conflict = exp.OnConflict(conflict_keys=conflict_keys, action=exp.var("DO NOTHING"))

        insert_expr.set("conflict", on_conflict)
        return self._insert_builder

    def do_update(self, **kwargs: Any) -> "Insert":
        """Add DO UPDATE conflict resolution with SET clauses.

        Args:
            **kwargs: Column-value pairs to update on conflict.

        Returns:
            The parent Insert builder for method chaining.
        """
        insert_expr = self._insert_builder.get_insert_expression()

        set_expressions = _build_conflict_set_expressions(self._insert_builder, kwargs)

        conflict_keys = self._build_conflict_keys()
        on_conflict = exp.OnConflict(
            conflict_keys=conflict_keys, action=exp.var("DO UPDATE"), expressions=set_expressions or None
        )

        insert_expr.set("conflict", on_conflict)
        return self._insert_builder

    def _build_conflict_keys(self) -> list[exp.Expr] | None:
        """Build conflict key expressions, splitting dotted column names."""
        if not self._columns:
            return None
        keys: list[exp.Expr] = []
        for col in self._columns:
            if not isinstance(col, str) or not col.strip() or "\x00" in col:
                msg = f"Invalid conflict column name: {col!r}"
                raise SQLBuilderError(msg)
            if "." in col:
                try:
                    keys.append(parse_column_for_condition(col))
                except SQLSpecError as exc:
                    raise with_cause(SQLBuilderError(str(exc)), exc) from exc
            else:
                keys.append(exp.to_identifier(col))
        return keys


def _build_conflict_set_expressions(builder: "Insert", kwargs: dict[str, Any]) -> list[exp.Expr]:
    """Build ``column = value`` assignments for a conflict update clause.

    Dotted column names are split into qualifier and column, and the bound
    parameter is named after the unqualified column.
    """
    set_expressions: list[exp.Expr] = []
    for col, val in kwargs.items():
        try:
            target = parse_column_for_condition(col)
        except SQLSpecError as exc:
            raise with_cause(SQLBuilderError(str(exc)), exc) from exc
        leaf_name = col.rsplit(".", maxsplit=1)[-1]
        value_expr = resolve_value_expression(val, builder, leaf_name)
        if value_expr is None:
            param_name = builder.generate_unique_parameter_name(leaf_name)
            _, param_name = builder.add_parameter(val, name=param_name)
            value_expr = exp.Placeholder(this=param_name)

        set_expressions.append(exp.EQ(this=target, expression=value_expr))
    return set_expressions


def _normalize_lazy_returning_column(column: Any) -> str | None:
    """Return normalized column text when ``.returning()`` can stay on the lazy shape path."""
    if type(column) is not str:
        return None
    stripped = column.strip()
    if stripped == "*" or _SIMPLE_IDENTIFIER_RE.fullmatch(stripped) or _RETURNING_WORD_RE.fullmatch(stripped):
        return stripped
    return None
