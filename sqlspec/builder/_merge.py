"""MERGE statement builder.

Provides a fluent interface for building SQL MERGE queries with
parameter binding and validation.
"""

import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from itertools import starmap
from typing import TYPE_CHECKING, Any, Final, Self, cast
from uuid import UUID

import sqlglot
from mypy_extensions import mypyc_attr, trait
from sqlglot import exp
from sqlglot.errors import SqlglotError

from sqlspec.builder._base import QueryBuilder
from sqlspec.builder._explain import ExplainMixin
from sqlspec.builder._parsing_utils import (
    _coerce_column,
    _normalize_dialect,
    _parse_alias_identifier,
    _parse_table_reference,
    resolve_value_expression,
    unwrap_expression_source,
)
from sqlspec.core.splitter import contains_statement_terminator
from sqlspec.exceptions import DialectNotSupportedError, SQLBuilderError, with_cause
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.serializers._json import to_json

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

__all__ = ("Merge",)


MERGE_UNSUPPORTED_DIALECTS: Final = frozenset({"mysql", "sqlite", "duckdb", "sybase"})
_POSTGRES_TYPE_DISPATCHER: Final = TypeDispatcher[str]()
_ORACLE_TYPE_DISPATCHER: Final = TypeDispatcher[str]()

_POSTGRES_TYPE_DISPATCHER.register(bool, "BOOLEAN")
_POSTGRES_TYPE_DISPATCHER.register(int, "INTEGER")
_POSTGRES_TYPE_DISPATCHER.register(float, "DOUBLE PRECISION")
_POSTGRES_TYPE_DISPATCHER.register(Decimal, "NUMERIC")
_POSTGRES_TYPE_DISPATCHER.register(dict, "JSONB")
_POSTGRES_TYPE_DISPATCHER.register(list, "JSONB")
_POSTGRES_TYPE_DISPATCHER.register(datetime, "TIMESTAMP")

_ORACLE_TYPE_DISPATCHER.register(bool, "NUMBER(1)")
_ORACLE_TYPE_DISPATCHER.register(int, "NUMBER")
_ORACLE_TYPE_DISPATCHER.register(float, "NUMBER")
_ORACLE_TYPE_DISPATCHER.register(Decimal, "NUMBER")
_ORACLE_TYPE_DISPATCHER.register(dict, "JSON")
_ORACLE_TYPE_DISPATCHER.register(list, "JSON")
_ORACLE_TYPE_DISPATCHER.register(datetime, "TIMESTAMP")

_ORACLE_VARCHAR2_MAX_BYTES: Final[int] = 4000
_TERADATA_DECIMAL_MAX_PRECISION: Final[int] = 38
_TERADATA_VARBYTE_MAX_LENGTH: Final[int] = 64000
_TERADATA_VARCHAR_MAX_LENGTH: Final[int] = 32000

_DB2_VARCHAR_MAX_LENGTH: Final[int] = 32672
_DB2_DEFAULT_TYPE: Final[str] = f"VARCHAR({_DB2_VARCHAR_MAX_LENGTH})"
_DB2_TYPE_DISPATCHER: Final = TypeDispatcher[str]()
_DB2_TYPE_DISPATCHER.register(bool, "BOOLEAN")
_DB2_TYPE_DISPATCHER.register(int, "BIGINT")
_DB2_TYPE_DISPATCHER.register(float, "DOUBLE")
_DB2_TYPE_DISPATCHER.register(Decimal, "DECFLOAT(34)")
_DB2_TYPE_DISPATCHER.register(datetime, "TIMESTAMP")
_DB2_TYPE_DISPATCHER.register(date, "DATE")
_DB2_TYPE_DISPATCHER.register(time, "TIME")
_DB2_TYPE_DISPATCHER.register(bytes, f"VARBINARY({_DB2_VARCHAR_MAX_LENGTH})")
_DB2_TYPE_DISPATCHER.register(dict, "CLOB")
_DB2_TYPE_DISPATCHER.register(list, "CLOB")
_DB2_TYPE_DISPATCHER.register(UUID, "VARCHAR(36)")

_SIMPLE_JSON_STEP_RE: Final["re.Pattern[str]"] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORBIDDEN_MERGE_CONDITION_NODES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Block,
    exp.Command,
    exp.DDL,
    exp.DML,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class _MergeAssignmentMixin:
    """Shared assignment helpers for MERGE clause mixins."""

    __slots__ = ()

    def _process_assignment(self, target_column: str, value: Any) -> exp.Expr:
        column_identifier = _coerce_column(target_column)
        column_name = target_column if isinstance(target_column, str) else str(target_column)
        column_leaf = column_name.split(".")[-1]
        resolved = resolve_value_expression(value, self, column_leaf)
        if resolved is not None:
            return exp.EQ(this=column_identifier, expression=resolved)
        placeholder, _ = cast("QueryBuilder", self).create_placeholder(value, column_leaf)
        return exp.EQ(this=column_identifier, expression=placeholder)

    def _append_when(self, current_expr: exp.Merge, when_node: exp.When) -> None:
        whens = current_expr.args.get("whens")
        if not isinstance(whens, exp.Whens):
            whens = exp.Whens(expressions=[])
            current_expr.set("whens", whens)
        whens.append("expressions", when_node)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class MergeUsingClauseMixin(_MergeAssignmentMixin):
    """Mixin providing USING clause for MERGE builders."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...
    def using(self, source: str | exp.Expr | Any, alias: str | None = None) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = _ensure_merge_expression(builder)
        is_teradata = builder.dialect_name == "vantage"
        if alias is not None:
            _parse_alias_identifier(alias)
        source_expr: exp.Expr
        unwrapped_source = unwrap_expression_source(source, builder=builder)
        if isinstance(source, str):
            source_expr = _parse_table_reference(source, alias, builder.dialect)
        elif isinstance(source, (dict, list)):
            paren_expr = self._create_dict_source_expression(source, alias)
            if alias and isinstance(paren_expr, exp.Paren):
                source_expr = exp.Subquery(this=paren_expr.this, alias=_parse_alias_identifier(alias))
            else:
                source_expr = paren_expr
        elif isinstance(source, QueryBuilder):
            effective_alias = alias or ("src" if is_teradata else None)
            subquery_expression_source = builder._embed_subquery(source, alias_hint=effective_alias or "using_src")
            if isinstance(subquery_expression_source, exp.Subquery):
                if alias:
                    subquery_expression_source.set("alias", _parse_alias_identifier(alias))
                elif effective_alias and not subquery_expression_source.alias:
                    subquery_expression_source.set("alias", _parse_alias_identifier(effective_alias))
                source_expr = subquery_expression_source
            elif effective_alias:
                source_expr = exp.Subquery(
                    this=subquery_expression_source, alias=_parse_alias_identifier(effective_alias)
                )
            else:
                source_expr = exp.paren(subquery_expression_source, copy=False)
        elif unwrapped_source is not None:
            effective_alias = alias or ("src" if is_teradata else None)
            source_copy = unwrapped_source.copy() if isinstance(source, exp.Expr) else unwrapped_source
            source_copy = builder._merge_subquery_fragments(source_copy)
            if isinstance(source_copy, (exp.Select, exp.SetOperation)):
                source_expr = (
                    exp.Subquery(this=source_copy, alias=_parse_alias_identifier(effective_alias))
                    if effective_alias
                    else exp.paren(source_copy, copy=False)
                )
            elif isinstance(source_copy, exp.Paren) and (
                alias or (is_teradata and isinstance(source_copy.this, (exp.Select, exp.SetOperation)))
            ):
                inner = source_copy.this
                source_expr = exp.Subquery(this=inner, alias=_parse_alias_identifier(effective_alias or "src"))
            elif isinstance(source_copy, exp.Subquery):
                if alias:
                    source_copy.set("alias", _parse_alias_identifier(alias))
                elif is_teradata and not source_copy.alias:
                    source_copy.set("alias", exp.to_identifier("src"))
                source_expr = source_copy
            else:
                source_expr = (
                    exp.alias_(source_copy, _parse_alias_identifier(alias), copy=False) if alias else source_copy
                )
        else:
            msg = f"Unsupported source type for USING clause: {type(source)}"
            raise SQLBuilderError(msg)

        current_expr.set("using", source_expr)
        return self

    def _create_dict_source_expression(
        self, source: "dict[str, Any] | list[dict[str, Any]]", alias: "str | None"
    ) -> "exp.Expr":
        """Create USING clause expression from dict or list of dicts.

        Uses JSON-based approach for type-safe bulk operations:
            - PostgreSQL: json_populate_recordset(NULL::table_name, $1::jsonb)
            - Oracle: JSON_TABLE(:payload, '$[*]' ERROR ON ERROR COLUMNS (...))
            - Db2: SELECT of CAST parameter markers per row, joined with UNION ALL
            - Others: Fall back to SELECT with parameterized values

        Args:
            source: Dict or list of dicts for USING clause
            alias: Optional alias for the source

        Returns:
            Expression for USING clause
        """
        raw_rows: list[Any]
        is_list: bool
        if isinstance(source, list):
            raw_rows = source
            is_list = True
        else:
            raw_rows = [source]
            is_list = False

        if not raw_rows:
            msg = "Cannot create USING clause from empty list"
            raise SQLBuilderError(msg)

        for index, record in enumerate(raw_rows):
            if (type(record) is not dict and not isinstance(record, Mapping)) or not record:
                msg = f"MERGE USING row {index} must be a non-empty mapping."
                raise SQLBuilderError(msg)
            for key in record:
                if not isinstance(key, str) or not key.strip() or "\x00" in key:
                    msg = f"Invalid column key {key!r} in MERGE USING row {index}."
                    raise SQLBuilderError(msg)

        columns: list[str] = []
        seen_columns: set[str] = set()
        for record in raw_rows:
            for key in record:
                if key not in seen_columns:
                    seen_columns.add(key)
                    columns.append(key)
        column_tuple = tuple(columns)
        differs = False
        for record in raw_rows:
            if tuple(record.keys()) != column_tuple:
                differs = True
                break
        data: list[dict[str, Any]] = (
            [{col: record.get(col) for col in columns} for record in raw_rows]
            if differs
            else [dict(record) for record in raw_rows]
        )
        builder = cast("QueryBuilder", self)
        dialect = builder.dialect_name

        if dialect in {"postgres", "oracle"}:
            for record in data:
                for column, value in record.items():
                    if resolve_value_expression(value, self, str(column)) is not None:
                        msg = (
                            f"MERGE USING on {dialect} passes source rows as JSON, so column '{column}' "
                            "must hold a plain value. Use a SELECT source for expressions."
                        )
                        raise SQLBuilderError(msg)
        if dialect == "postgres":
            return self._create_postgres_json_source(data, columns, is_list, alias)
        if dialect == "oracle":
            return self._create_oracle_json_source(data, columns, alias)
        if dialect == "vantage":
            return self._create_teradata_select_source(data, alias)
        if dialect == "db2":
            return self._create_db2_select_source(data, columns, alias)

        return self._create_select_union_source(data, columns)

    def _create_postgres_json_source(
        self, data: "list[dict[str, Any]]", columns: "list[str]", is_list: bool, alias: "str | None"
    ) -> "exp.Expr":
        """Create PostgreSQL jsonb_to_recordset source with explicit column definitions.

        Uses jsonb_to_recordset(jsonb) AS alias(col1 type1, col2 type2, ...) pattern
        which avoids composite type dependencies and provides explicit type definitions.

        Passes native Python list to driver for JSON serialization via driver-specific
        mechanisms (AsyncPG json_serializer, Psycopg/Psqlpy JSON codecs).
        """

        json_value = data if is_list else [data[0]]
        _, json_param_name = cast("QueryBuilder", self).create_placeholder(json_value, "json_data")

        column_values: dict[str, list[Any]] = {column: [] for column in columns}
        for record in data:
            for column, value in record.items():
                if value is not None:
                    column_values[column].append(value)

        alias_name = alias or "src"
        recordset_alias = f"{alias_name}_data"

        recordset_table = exp.Table(
            this=exp.Anonymous(
                this="jsonb_to_recordset",
                expressions=[
                    exp.Cast(
                        this=exp.Placeholder(this=json_param_name), to=exp.DataType.build("JSONB", dialect="postgres")
                    )
                ],
            ),
            alias=exp.TableAlias(
                this=exp.to_identifier(recordset_alias),
                columns=[
                    exp.ColumnDef(
                        this=exp.to_identifier(column, quoted=self._needs_column_quoting(column)),
                        kind=exp.DataType.build(
                            self._infer_postgres_column_type(column_values[column]), dialect="postgres"
                        ),
                    )
                    for column in columns
                ],
            ),
        )

        parsed = exp.Select(
            expressions=[
                exp.Column(this=exp.to_identifier(column, quoted=self._needs_column_quoting(column)))
                for column in columns
            ],
            from_=exp.From(this=recordset_table),
        )
        return exp.Subquery(
            this=parsed,
            alias=exp.TableAlias(
                this=exp.to_identifier(alias_name),
                columns=[exp.to_identifier(col, quoted=self._needs_column_quoting(col)) for col in columns],
            ),
        )

    def _create_oracle_json_source(
        self, data: "list[dict[str, Any]]", columns: "list[str]", alias: "str | None"
    ) -> "exp.Expr":
        """Create Oracle JSON_TABLE source with UTF-8 byte type inference and ERROR ON ERROR."""
        column_values: dict[str, list[Any]] = {column: [] for column in columns}
        has_bool_value = False
        for record in data:
            for column, value in record.items():
                if value is None:
                    continue
                if isinstance(value, bool):
                    has_bool_value = True
                bucket = column_values.get(column)
                if bucket is not None:
                    bucket.append(value)

        payload_rows = (
            [{col: (int(val) if isinstance(val, bool) else val) for col, val in record.items()} for record in data]
            if has_bool_value
            else data
        )
        json_value = to_json(payload_rows)
        _, json_param_name = cast("QueryBuilder", self).create_placeholder(json_value, "json_payload")

        alias_name = alias or "src"
        json_table = exp.Table(
            this=exp.JSONTable(
                this=exp.Placeholder(this=json_param_name),
                path=exp.Literal.string("$[*]"),
                error_handling="ERROR ON ERROR",
                schema=exp.JSONSchema(
                    expressions=[
                        exp.JSONColumnDef(
                            this=exp.to_identifier(column),
                            kind=exp.DataType.build(
                                self._infer_oracle_column_type(column_values[column]), dialect="oracle"
                            ),
                            path=exp.Literal.string(self._format_oracle_json_path(column)),
                        )
                        for column in columns
                    ]
                ),
            )
        )
        parsed = exp.Select(
            expressions=[exp.column(column, copy=False) for column in columns], from_=exp.From(this=json_table)
        )
        return exp.Subquery(this=parsed, alias=exp.TableAlias(this=exp.to_identifier(alias_name)))

    def _infer_postgres_type(self, value: "Any") -> str:
        """Infer PostgreSQL column type from Python value.

        Maps Python types to PostgreSQL types for jsonb_to_recordset column definitions.

        Note: When value is None and we cannot infer the type from other records,
        we default to NUMERIC which is more permissive than TEXT for NULL values
        and commonly used for business data.
        """
        if value is None:
            return "NUMERIC"
        if isinstance(value, datetime):
            return "TIMESTAMPTZ" if value.tzinfo is not None else "TIMESTAMP"
        resolved_type = _POSTGRES_TYPE_DISPATCHER.get(value)
        if resolved_type is not None:
            return resolved_type
        return "TEXT"

    def _infer_postgres_column_type(self, values: Sequence[Any]) -> str:
        """Infer a single widened PostgreSQL column type across all non-null row values."""
        if not values:
            return "NUMERIC"
        if any(isinstance(value, (dict, list)) for value in values):
            return "JSONB" if all(isinstance(value, (dict, list)) for value in values) else "TEXT"
        if all(isinstance(value, bool) for value in values):
            return "BOOLEAN"
        if all(isinstance(value, (int, float, Decimal)) and not isinstance(value, bool) for value in values):
            if any(isinstance(value, float) for value in values):
                return "DOUBLE PRECISION"
            if any(isinstance(value, Decimal) for value in values):
                return "NUMERIC"
            return "INTEGER"
        if all(isinstance(value, datetime) for value in values):
            return "TIMESTAMPTZ" if any(value.tzinfo is not None for value in values) else "TIMESTAMP"
        if all(isinstance(value, date) for value in values):
            datetimes = [value for value in values if isinstance(value, datetime)]
            if datetimes:
                return "TIMESTAMPTZ" if any(value.tzinfo is not None for value in datetimes) else "TIMESTAMP"
            return "DATE"
        return "TEXT"

    def _infer_db2_column_type(self, values: Sequence[Any]) -> str:
        """Infer a single widened Db2 column type across all non-null row values."""
        if not values:
            return _DB2_DEFAULT_TYPE
        if any(isinstance(value, (dict, list)) for value in values):
            return "CLOB"
        if all(isinstance(value, bool) for value in values):
            return "BOOLEAN"
        if all(isinstance(value, (int, float, Decimal)) and not isinstance(value, bool) for value in values):
            if any(isinstance(value, Decimal) for value in values):
                return "DECFLOAT(34)"
            if any(isinstance(value, float) for value in values):
                return "DOUBLE"
            return "BIGINT"
        if all(isinstance(value, date) for value in values):
            if any(isinstance(value, datetime) for value in values):
                return "TIMESTAMP"
            return "DATE"
        if all(isinstance(value, time) for value in values):
            return "TIME"
        if all(isinstance(value, UUID) for value in values):
            return "VARCHAR(36)"
        if all(isinstance(value, bytes) for value in values):
            return f"VARBINARY({_DB2_VARCHAR_MAX_LENGTH})"
        if any(isinstance(value, str) and len(value) > _DB2_VARCHAR_MAX_LENGTH for value in values):
            return "CLOB"
        return _DB2_DEFAULT_TYPE

    def _infer_oracle_type(self, value: "Any") -> str:
        """Infer Oracle column type for JSON_TABLE projection using UTF-8 byte length."""
        resolved_type = _ORACLE_TYPE_DISPATCHER.get(value)
        if resolved_type is not None:
            return resolved_type
        if value is not None and self._oracle_utf8_byte_length(value) > _ORACLE_VARCHAR2_MAX_BYTES:
            return "CLOB"
        return f"VARCHAR2({_ORACLE_VARCHAR2_MAX_BYTES})"

    def _infer_oracle_column_type(self, values: Sequence[Any]) -> str:
        """Infer a single widened Oracle JSON_TABLE column type across all non-null row values."""
        if not values:
            return f"VARCHAR2({_ORACLE_VARCHAR2_MAX_BYTES})"
        if any(isinstance(value, (dict, list)) for value in values):
            return "JSON" if all(isinstance(value, (dict, list)) for value in values) else "CLOB"
        if all(isinstance(value, bool) for value in values):
            return "NUMBER(1)"
        if all(isinstance(value, (int, float, Decimal)) for value in values):
            return "NUMBER"
        if all(isinstance(value, datetime) for value in values):
            return "TIMESTAMP"
        if any(self._oracle_utf8_byte_length(value) > _ORACLE_VARCHAR2_MAX_BYTES for value in values):
            return "CLOB"
        return f"VARCHAR2({_ORACLE_VARCHAR2_MAX_BYTES})"

    def _infer_db2_type(self, value: "Any") -> str:
        """Infer the Db2 type used to CAST a USING-source parameter marker.

        Args:
            value: Sample value for the column.

        Returns:
            Db2 data type name.
        """
        resolved_type = _DB2_TYPE_DISPATCHER.get(value)
        if resolved_type is not None:
            return resolved_type
        if isinstance(value, str) and len(value) > _DB2_VARCHAR_MAX_LENGTH:
            return "CLOB"
        return _DB2_DEFAULT_TYPE

    def _infer_teradata_column_type(self, values: Sequence[Any]) -> str:
        """Choose one non-truncating type for every branch of a source column."""
        values = [value for value in values if value is not None]
        if not values:
            return "VARCHAR(32000)"
        if any(isinstance(value, (dict, list)) for value in values):
            return "CLOB"
        if all(isinstance(value, bool) for value in values):
            return "BYTEINT"
        decimals = [value for value in values if isinstance(value, Decimal)]
        if any(not value.is_finite() for value in decimals):
            msg = "Cannot infer Teradata DECIMAL type for non-finite Decimal value."
            raise SQLBuilderError(msg)
        if all(isinstance(value, (int, float, Decimal)) for value in values):
            if any(isinstance(value, float) for value in values):
                return "DOUBLE PRECISION"
            if decimals:
                decimals = [Decimal(value) for value in values]
                scale = max(max(0, -int(value.as_tuple().exponent)) for value in decimals)
                integer_digits = max(
                    max(1, len(value.as_tuple().digits) + int(value.as_tuple().exponent)) for value in decimals
                )
                precision = max(18, integer_digits + scale)
                if precision > _TERADATA_DECIMAL_MAX_PRECISION:
                    msg = "Teradata DECIMAL precision exceeds 38 digits."
                    raise SQLBuilderError(msg)
                return f"DECIMAL({precision}, {scale})"
            return "BIGINT"
        if all(isinstance(value, date) for value in values):
            datetimes = [value for value in values if isinstance(value, datetime)]
            if datetimes:
                return (
                    "TIMESTAMP WITH TIME ZONE" if any(value.tzinfo is not None for value in datetimes) else "TIMESTAMP"
                )
            return "DATE"
        if all(isinstance(value, time) for value in values):
            return "TIME"
        if all(isinstance(value, UUID) for value in values):
            return "VARCHAR(36)"
        if all(isinstance(value, (bytes, bytearray)) for value in values):
            size = max(1, *(len(value) for value in values))
            return "BLOB" if size > _TERADATA_VARBYTE_MAX_LENGTH else f"VARBYTE({size})"
        size = max(1, *(len(str(value)) for value in values))
        return "CLOB" if size > _TERADATA_VARCHAR_MAX_LENGTH else f"VARCHAR({size})"

    def _create_teradata_select_source(self, rows: list[dict[str, Any]], alias: str | None) -> exp.Expr:
        """Build typed SELECT branches for Teradata MERGE sources.

        A single row is a FROM-less SELECT. Multiple rows are joined with ``UNION ALL``, and each
        branch reads from a one-row derived table because Teradata rejects set-operation branches
        that reference no table (error 3888).
        """
        builder = cast("QueryBuilder", self)
        columns = list(rows[0])
        resolved_rows = [
            [resolve_value_expression(row.get(column), self, column.split(".")[-1]) for column in columns]
            for row in rows
        ]
        column_types = {
            column: exp.DataType.build(
                self._infer_teradata_column_type([
                    row.get(column)
                    for row, resolved_row in zip(rows, resolved_rows, strict=True)
                    if resolved_row[index] is None
                ]),
                dialect="vantage",
            )
            for index, column in enumerate(columns)
        }
        query: exp.Expr | None = None
        for row, resolved_row in zip(rows, resolved_rows, strict=True):
            projections: list[exp.Expr] = []
            for index, column in enumerate(columns):
                value = row.get(column)
                leaf = column.split(".")[-1]
                resolved = resolved_row[index]
                if resolved is None:
                    if isinstance(value, (dict, list)):
                        value = to_json(value)
                    elif isinstance(value, bytearray):
                        value = bytes(value)
                    placeholder, _ = builder.create_placeholder(value, leaf)
                    resolved = exp.Cast(this=placeholder, to=column_types[column].copy())
                projections.append(exp.alias_(resolved, column, copy=False))
            branch = exp.Select(expressions=projections)
            if len(rows) > 1:
                branch.set("from_", exp.From(this=self._teradata_single_row_table()))
            query = branch if query is None else exp.Union(this=query, expression=branch, distinct=False)
        effective_alias = alias or "src"
        return exp.Subquery(
            this=query,
            alias=exp.TableAlias(
                this=exp.to_identifier(effective_alias), columns=[exp.to_identifier(column) for column in columns]
            ),
        )

    def _create_db2_select_source(
        self, data: "list[dict[str, Any]]", columns: "list[str]", alias: "str | None"
    ) -> "exp.Expr":
        """Create a Db2 USING source whose parameter markers are CAST to value-derived types.

        Each row becomes a SELECT of ``CAST(:param AS <type>) AS column``; rows are joined with
        UNION ALL. Column types come from the first non-None value of each column across all
        rows. ``dict`` and ``list`` values are bound as JSON text.

        Args:
            data: Source rows.
            columns: Column names taken from the first row.
            alias: Optional alias for the source.

        Returns:
            Subquery aliased with its column list when ``alias`` is given, otherwise a
            parenthesized query.
        """
        builder = cast("QueryBuilder", self)
        column_values: dict[str, list[Any]] = {column: [] for column in columns}
        for record in data:
            for column, value in record.items():
                if value is not None:
                    column_values[column].append(value)
        column_types = {
            column: exp.DataType.build(self._infer_db2_column_type(column_values[column]), dialect="db2")
            for column in columns
        }

        source_expr: exp.Expr | None = None
        for row in data:
            select_items: list[exp.Expr] = []
            for column in columns:
                value = row.get(column)
                if isinstance(value, (dict, list)):
                    value = to_json(value)
                column_name = str(column).split(".")[-1]
                resolved = resolve_value_expression(value, self, column_name)
                if resolved is not None:
                    select_items.append(exp.alias_(resolved, column, copy=False))
                    continue
                placeholder, _ = builder.create_placeholder(value, column_name)
                cast_expr = exp.Cast(this=placeholder, to=column_types[column].copy())
                select_items.append(exp.alias_(cast_expr, column, copy=False))
            select_expr = exp.Select(expressions=select_items)
            source_expr = (
                select_expr
                if source_expr is None
                else exp.Union(this=source_expr, expression=select_expr, distinct=False)
            )

        query = cast("exp.Expr", source_expr)
        if alias:
            return exp.Subquery(
                this=query,
                alias=exp.TableAlias(
                    this=exp.to_identifier(alias), columns=[exp.to_identifier(column) for column in columns]
                ),
            )
        return exp.paren(query, copy=False)

    def _create_select_union_source(self, data: "list[dict[str, Any]]", columns: "list[str]") -> "exp.Expr":
        """Create fallback SELECT UNION source for other databases."""
        parameterized_values: list[list[exp.Expr]] = []
        for row in data:
            row_params: list[exp.Expr] = []
            for column in columns:
                value = row.get(column)
                column_name = column if isinstance(column, str) else str(column)
                if "." in column_name:
                    column_name = column_name.split(".")[-1]
                resolved = resolve_value_expression(value, self, column_name)
                if resolved is not None:
                    row_params.append(resolved)
                    continue
                placeholder, _ = cast("QueryBuilder", self).create_placeholder(value, column_name)
                row_params.append(placeholder)
            parameterized_values.append(row_params)

        source_expr: exp.Expr | None = None
        for row_params in parameterized_values:
            select_expr = exp.Select()
            select_expr.set(
                "expressions",
                [exp.alias_(row_params[index], column, copy=False) for index, column in enumerate(columns)],
            )
            source_expr = (
                select_expr
                if source_expr is None
                else exp.Union(this=source_expr, expression=select_expr, distinct=False)
            )
        return exp.paren(cast("exp.Expr", source_expr), copy=False)

    @staticmethod
    def _needs_column_quoting(column: str) -> bool:
        """Return whether a column identifier contains uppercase or non-identifier characters."""
        return any(ch.isupper() for ch in column) or not column.isidentifier()

    @staticmethod
    def _format_oracle_json_path(column: str) -> str:
        """Format a column name as an Oracle JSON path step."""
        if _SIMPLE_JSON_STEP_RE.fullmatch(column):
            return f"$.{column}"
        escaped = column.replace("\\", "\\\\").replace('"', '\\"')
        return f'$."{escaped}"'

    @staticmethod
    def _oracle_utf8_byte_length(value: Any) -> int:
        """Return UTF-8 encoded byte length for an Oracle VARCHAR2/CLOB candidate."""
        text = value if isinstance(value, str) else str(value)
        if text.isascii():
            return len(text)
        return len(text.encode("utf-8"))

    @staticmethod
    def _teradata_single_row_table() -> exp.Expr:
        """Return a one-row derived table for Teradata set-operation branches."""
        return exp.Subquery(
            this=exp.Select(expressions=[exp.alias_(exp.Literal.number(1), "sqlspec_one", copy=False)]),
            alias=exp.TableAlias(this=exp.to_identifier("sqlspec_row")),
        )


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class MergeOnClauseMixin:
    """Mixin providing ON clause for MERGE builders."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def on(self, condition: str | exp.Expr) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = _ensure_merge_expression(builder)
        condition_expr = _parse_merge_condition(builder, condition, "ON condition", "ON")

        current_expr.set("on", exp.paren(condition_expr, copy=isinstance(condition, exp.Expr)))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class MergeMatchedClauseMixin(_MergeAssignmentMixin):
    """Mixin providing WHEN MATCHED THEN ... clauses for MERGE builders."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def when_matched_then_update(
        self, set_values: dict[str, Any] | None = None, condition: str | exp.Expr | None = None, **assignments: Any
    ) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = _ensure_merge_expression(builder)
        combined_assignments: dict[str, Any] = {}
        if set_values:
            combined_assignments.update(set_values)
        if assignments:
            combined_assignments.update(assignments)

        if not combined_assignments:
            msg = "No update values provided. Use set_values or keyword arguments."
            raise SQLBuilderError(msg)

        set_expressions = list(starmap(self._process_assignment, combined_assignments.items()))
        update_expression = exp.Update(expressions=set_expressions)

        when_kwargs: dict[str, Any] = {"matched": True, "then": update_expression}
        if condition is not None:
            when_kwargs["condition"] = _parse_merge_condition(builder, condition, "WHEN clause condition", "WHEN")

        self._append_when(current_expr, exp.When(**when_kwargs))
        return self

    def when_matched_then_delete(self, condition: str | exp.Expr | None = None) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = _ensure_merge_expression(builder)
        when_kwargs: dict[str, Any] = {"matched": True, "then": exp.Var(this="DELETE")}
        if condition is not None:
            when_kwargs["condition"] = _parse_merge_condition(builder, condition, "WHEN clause condition", "WHEN")

        self._append_when(current_expr, exp.When(**when_kwargs))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class MergeNotMatchedClauseMixin(_MergeAssignmentMixin):
    """Mixin providing WHEN NOT MATCHED THEN ... clauses for MERGE builders."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def when_not_matched_then_insert(
        self,
        columns: Mapping[str, Any] | Sequence[str] | None = None,
        values: Sequence[Any] | None = None,
        **value_kwargs: Any,
    ) -> Self:
        builder = cast("QueryBuilder", self)
        current_expr = _ensure_merge_expression(builder)
        insert_expr = exp.Insert()
        column_names: list[str]
        column_values: list[Any]

        if type(columns) is dict or isinstance(columns, Mapping):
            combined = dict(columns)
            if value_kwargs:
                combined.update(value_kwargs)
            column_names = list(combined.keys())
            column_values = list(combined.values())
        elif value_kwargs:
            column_names = list(value_kwargs.keys())
            column_values = list(value_kwargs.values())
        else:
            if columns is None:
                msg = "Columns must be provided when not using keyword arguments."
                raise SQLBuilderError(msg)
            column_names = [str(column) for column in columns]
            if values is None:
                using_alias: str | None = None
                using_expr = current_expr.args.get("using")
                if using_expr is not None and isinstance(using_expr, (exp.Subquery, exp.Table)):
                    using_alias = using_expr.alias or None
                elif using_expr is not None:
                    try:
                        using_alias = using_expr.alias or None
                    except AttributeError:
                        using_alias = None
                column_values = [
                    exp.column(col, table=using_alias, copy=False) if using_alias else exp.column(col, copy=False)
                    for col in column_names
                ]
            else:
                column_values = list(values)
                if len(column_names) != len(column_values):
                    msg = "Number of columns must match number of values for MERGE insert"
                    raise SQLBuilderError(msg)

        insert_columns = [_coerce_column(name) for name in column_names]

        insert_values: list[exp.Expr] = []
        for column_name, value in zip(column_names, column_values, strict=True):
            resolved = resolve_value_expression(value, self, column_name.split(".")[-1])
            if resolved is not None:
                insert_values.append(resolved)
            else:
                placeholder, _ = builder.create_placeholder(value, column_name.split(".")[-1])
                insert_values.append(placeholder)

        insert_expr.set("this", exp.Tuple(expressions=insert_columns))
        insert_expr.set("expression", exp.Tuple(expressions=insert_values))
        self._append_when(current_expr, exp.When(matched=False, then=insert_expr))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class MergeNotMatchedBySourceClauseMixin(_MergeAssignmentMixin):
    """Mixin providing WHEN NOT MATCHED BY SOURCE THEN ... clauses."""

    __slots__ = ()

    def get_expression(self) -> exp.Expr | None: ...
    def set_expression(self, expression: exp.Expr) -> None: ...

    def when_not_matched_by_source_then_update(
        self, set_values: dict[str, Any] | None = None, **assignments: Any
    ) -> Self:
        current_expr = _ensure_merge_expression(cast("QueryBuilder", self))
        combined_assignments: dict[str, Any] = {}
        if set_values:
            combined_assignments.update(set_values)
        if assignments:
            combined_assignments.update(assignments)

        if not combined_assignments:
            msg = "No update values provided. Use set_values or keyword arguments."
            raise SQLBuilderError(msg)

        set_expressions = list(starmap(self._process_assignment, combined_assignments.items()))
        update_expr = exp.Update(expressions=set_expressions)
        self._append_when(current_expr, exp.When(matched=False, source=True, then=update_expr))
        return self

    def when_not_matched_by_source_then_delete(self) -> Self:
        current_expr = _ensure_merge_expression(cast("QueryBuilder", self))
        self._append_when(current_expr, exp.When(matched=False, source=True, then=exp.Delete()))
        return self


@mypyc_attr(allow_interpreted_subclasses=True)
class Merge(
    QueryBuilder,
    MergeUsingClauseMixin,
    MergeOnClauseMixin,
    MergeMatchedClauseMixin,
    MergeNotMatchedClauseMixin,
    MergeNotMatchedBySourceClauseMixin,
    ExplainMixin,
):
    """Builder for MERGE statements.

    Constructs SQL MERGE statements (also known as UPSERT in some databases)
    with parameter binding and validation.
    """

    __slots__ = ()
    _merge_target_quoted: bool

    def __init__(
        self,
        target_table: str | None = None,
        dialect: "DialectType | None" = None,
        *,
        schema: dict[str, dict[str, str]] | None = None,
        enable_optimization: bool = False,
        optimize_joins: bool = True,
        optimize_predicates: bool = True,
        simplify_expressions: bool = False,
    ) -> None:
        """Initialize MERGE with optional target table.

        Args:
            target_table: Target table name.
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
        self._merge_target_quoted = False
        self._initialize_expression()

        if target_table:
            self.into(target_table)

    def into(self, table: str | exp.Expr, alias: str | None = None) -> Self:
        current_expr = _ensure_merge_expression(self)

        table_expr: exp.Expr
        if isinstance(table, str):
            table_expr = _parse_table_reference(table, alias, self.dialect)
            self._merge_target_quoted = any(part.meta.get("sqlspec_explicit_table_quote") for part in table_expr.parts)
        else:
            self._merge_target_quoted = isinstance(table, exp.Table) and any(
                part.quoted for part in table.parts if isinstance(part, exp.Identifier)
            )
            table_expr = exp.alias_(table, _parse_alias_identifier(alias), table=True) if alias is not None else table

        current_expr.set("this", table_expr)
        return self

    def _extra_cache_key_state(self) -> Any:
        """Include explicit target quoting state in builder cache keys."""
        return ("merge_target_quoted", True) if self._merge_target_quoted else None

    def _prepare_expression_for_build(self, dialect: "DialectType" = None, *, copy: bool = True) -> exp.Expr:
        """Validate MERGE dialect support and apply dialect-specific expression lowering."""
        self._validate_dialect_support(dialect)
        expression = super()._prepare_expression_for_build(dialect=dialect, copy=copy)
        resolved_dialect = self._build_dialect(dialect)
        if resolved_dialect == "oracle":
            if not copy:
                expression = expression.copy()
            self._move_oracle_when_conditions_on_expr(expression)
        elif resolved_dialect == "vantage":
            if not copy:
                expression = expression.copy()
            self._ensure_teradata_using_alias_on_expr(expression)
        return expression

    def _ensure_teradata_using_alias_on_expr(self, merge_expr: exp.Expr) -> None:
        """Ensure subquery USING sources carry a correlation alias on Teradata."""
        if not isinstance(merge_expr, exp.Merge):
            return
        using_expr = merge_expr.args.get("using")
        if isinstance(using_expr, exp.Paren) and isinstance(using_expr.this, (exp.Select, exp.SetOperation)):
            merge_expr.set("using", exp.Subquery(this=using_expr.this, alias=exp.to_identifier("src")))
        elif isinstance(using_expr, exp.Subquery) and not using_expr.alias:
            using_expr.set("alias", exp.to_identifier("src"))

    def _create_base_expression(self) -> "exp.Merge":
        """Create a base MERGE expression.

        Returns:
            A new sqlglot Merge expression with empty clauses.
        """
        return exp.Merge(this=None, using=None, on=None, whens=exp.Whens(expressions=[]))

    def _validate_dialect_support(self, dialect: "DialectType" = None) -> None:
        """Validate that the target dialect supports MERGE statements."""
        resolved_dialect = self._build_dialect(dialect)
        if resolved_dialect and resolved_dialect in MERGE_UNSUPPORTED_DIALECTS:
            self._raise_dialect_not_supported(resolved_dialect)

    def _raise_dialect_not_supported(self, dialect: str) -> None:
        """Raise error with helpful alternatives for unsupported dialects.

        Args:
            dialect: Name of the unsupported dialect.

        Raises:
            DialectNotSupportedError: Always raised with dialect-specific message.
        """
        alternatives = {
            "mysql": "INSERT ... ON DUPLICATE KEY UPDATE",
            "sqlite": "INSERT ... ON CONFLICT DO UPDATE",
            "duckdb": "INSERT ... ON CONFLICT DO UPDATE",
        }

        alternative = alternatives.get(dialect, "INSERT ... ON CONFLICT or equivalent")
        msg = (
            f"MERGE statements are not supported in {dialect.upper()}. "
            f"Use {alternative} instead. "
            f"See the SQLSpec documentation for examples."
        )
        raise DialectNotSupportedError(msg)

    def _move_oracle_when_conditions_on_expr(self, merge_expr: exp.Expr) -> None:
        """Normalize WHEN clause conditions for Oracle on a target MERGE expression."""
        if not isinstance(merge_expr, exp.Merge):
            return

        whens = merge_expr.args.get("whens")
        if not isinstance(whens, exp.Whens):
            return

        for when_expr in list(whens.expressions):
            condition_expr = when_expr.args.get("condition")
            if condition_expr is None:
                continue
            then_expr = when_expr.args.get("then")
            if isinstance(then_expr, exp.Update):
                then_expr.set("where", exp.Where(this=condition_expr))
                when_expr.set("condition", None)


def _ensure_merge_expression(builder: QueryBuilder) -> exp.Merge:
    """Return the builder's MERGE expression, initializing it when absent.

    Raises:
        SQLBuilderError: If the builder state cannot provide a MERGE expression.
    """
    expression = builder.get_expression()
    if expression is None or not isinstance(expression, exp.Merge):
        builder.set_expression(exp.Merge(this=None, using=None, on=None, whens=exp.Whens(expressions=[])))
        expression = builder.get_expression()
    if not isinstance(expression, exp.Merge):
        msg = "Merge builder is in an invalid state: expected a MERGE expression."
        raise SQLBuilderError(msg)
    return expression


def _parse_merge_condition(
    builder: QueryBuilder, condition: "str | exp.Expr", condition_label: str, clause_label: str
) -> exp.Expr:
    """Parse a MERGE condition into a SQLGlot expression.

    Raises:
        SQLBuilderError: If a condition string cannot be parsed or the condition type is unsupported.
    """
    if isinstance(condition, str):
        dialect_name = _normalize_dialect(builder.dialect)
        if (
            not condition.strip()
            or "\x00" in condition
            or contains_statement_terminator(condition, dialect=dialect_name)
        ):
            msg = f"Could not parse {condition_label}: {condition}"
            raise SQLBuilderError(msg)
        try:
            statements = sqlglot.parse(condition, read=dialect_name)
        except SqlglotError as exc:
            msg = f"Could not parse {condition_label}: {condition}"
            raise with_cause(SQLBuilderError(msg), exc) from exc
        if len(statements) != 1 or statements[0] is None:
            msg = f"Could not parse {condition_label}: {condition}"
            raise SQLBuilderError(msg)
        parsed_condition = statements[0]
        if (
            isinstance(parsed_condition, _FORBIDDEN_MERGE_CONDITION_NODES)
            or parsed_condition.find(*_FORBIDDEN_MERGE_CONDITION_NODES) is not None
            or not isinstance(parsed_condition, (exp.Condition, exp.Paren))
        ):
            msg = f"Could not parse {condition_label}: {condition}"
            raise SQLBuilderError(msg)
        return parsed_condition
    if isinstance(condition, exp.Expr):
        if (
            isinstance(condition, _FORBIDDEN_MERGE_CONDITION_NODES)
            or condition.find(*_FORBIDDEN_MERGE_CONDITION_NODES) is not None
        ):
            msg = f"Unsupported condition expression for {clause_label} clause: {type(condition)}"
            raise SQLBuilderError(msg)
        return builder._merge_subquery_fragments(condition)
    msg = f"Unsupported condition type for {clause_label} clause: {type(condition)}"
    raise SQLBuilderError(msg)
