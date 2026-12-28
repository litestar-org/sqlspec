"""Filter system for SQL statement manipulation.

This module provides filters that can be applied to SQL statements to add
WHERE clauses, ORDER BY clauses, LIMIT/OFFSET, and other modifications.

Components:
    - StatementFilter: Abstract base class for all filters
    - BeforeAfterFilter: Date range filtering
    - InCollectionFilter: IN clause filtering
    - LimitOffsetFilter: Pagination support
    - CursorFilter: Bidirectional keyset pagination
    - OrderByFilter: Sorting support
    - SearchFilter: Text search filtering
    - Various collection and negation filters

Features:
    - Parameter conflict resolution
    - Type-safe filter application
    - Cacheable filter configurations
"""

import datetime as dt
import hashlib
import re
from abc import abstractmethod
from collections import abc
from typing import TYPE_CHECKING, Any, ClassVar, Final, Generic, Literal, TypeAlias, cast, final

from mypy_extensions import mypyc_attr
from sqlglot import exp
from typing_extensions import TypeVar

from sqlspec.core._cursor import decode_cursor, encode_cursor, normalize_cursor_ttl, order_fingerprint
from sqlspec.core._ordering import NullsPlacement, ordered
from sqlspec.core._pagination import CursorPagination, OffsetPagination
from sqlspec.core.query_modifiers import (
    parse_column_for_condition,
    safe_modify_with_cte,
    sanitize_parameter_name,
    wrap_as_subquery,
)
from sqlspec.exceptions import ImproperConfigurationError, InvalidCursorError, with_cause
from sqlspec.utils.type_guards import has_field_name

if TYPE_CHECKING:
    from sqlglot.expressions import Condition

    from sqlspec.core.statement import SQL

__all__ = (
    "LIKE_ESCAPE_CHAR",
    "AnyCollectionFilter",
    "BeforeAfterFilter",
    "BooleanFilter",
    "ChoicesFilter",
    "CursorFilter",
    "CursorKey",
    "CursorKeys",
    "CursorPagination",
    "FilterTypeT",
    "FilterTypes",
    "InAnyFilter",
    "InCollectionFilter",
    "LimitOffsetFilter",
    "NotAnyCollectionFilter",
    "NotInCollectionFilter",
    "NotInSearchFilter",
    "NotNullFilter",
    "NullFilter",
    "OffsetPagination",
    "OnBeforeAfterFilter",
    "OrderByFilter",
    "PaginationFilter",
    "SearchFilter",
    "StatementFilter",
    "apply_filter",
    "canonicalize_filters",
    "find_filter",
    "normalize_cursor_keys",
)

LIKE_ESCAPE_CHAR: Final[str] = "/"
_MAX_QUALIFIED_PARTS: Final[int] = 4
_CURSOR_KEY_PAIR_LENGTH: Final[int] = 2
_CURSOR_KEY_NAME_PATTERN: Final[re.Pattern[str]] = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")

T = TypeVar("T")
FilterTypeT = TypeVar("FilterTypeT", bound="StatementFilter")


@mypyc_attr(allow_interpreted_subclasses=True)
class StatementFilter:
    """Abstract base class for filters that can be appended to a statement."""

    __slots__ = ()

    _is_statement_filter: bool = True

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via ``cls(*ctor_args)`` — works on mypyc native classes."""
        return (type(self), self._reconstruction_args())

    def __eq__(self, other: object) -> bool:
        """Compare filters by their cache key for round-trip and deduplication checks."""
        if not isinstance(other, StatementFilter):
            return NotImplemented
        return self.get_cache_key() == other.get_cache_key()

    def __hash__(self) -> int:
        """Hash via the canonical filter key so unhashable members are normalized."""
        return hash(_canonical_filter_key(self))

    @abstractmethod
    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Append the filter to the statement.

        This method modifies the SQL expression and adds parameters via
        ``add_named_parameter()`` on the returned statement.
        """

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Return the parameters this filter would contribute.

        This is an introspection helper and is not called during the normal
        filter-application path (``append_to_statement`` handles both
        expression modification and parameter addition).

        Returns:
            Tuple of (positional_parameters, named_parameters) where:
            - positional_parameters: List of positional parameter values
            - named_parameters: Dict of parameter name to value
        """
        return [], {}

    @abstractmethod
    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return a cache key for this filter's configuration.

        Returns:
            Tuple of hashable values representing the filter's configuration
        """

    def _resolve_parameter_conflicts(self, statement: "SQL", proposed_names: "list[str]") -> "list[str]":
        """Resolve parameter name conflicts.

        Args:
            statement: The SQL statement to check for existing parameters
            proposed_names: List of proposed parameter names

        Returns:
            List of resolved parameter names (same length as proposed_names)
        """
        if not statement._positional_parameters and not statement._is_cache_direct:
            named_params = statement._named_parameters
            if not named_params and len(proposed_names) <= 1:
                return list(proposed_names)
            existing_params = set(named_params)
        else:
            parameters = statement.parameters
            existing_params = (
                set(parameters.keys()) if isinstance(parameters, dict) else set(statement.named_parameters.keys())
            )

        resolved_names: list[str] = []
        for name in proposed_names:
            resolved_name = name
            suffix = 0
            while resolved_name in existing_params:
                suffix += 1
                resolved_name = f"{name}_{suffix}"
            resolved_names.append(resolved_name)
            existing_params.add(resolved_name)

        return resolved_names

    def _shape_key(self) -> "tuple[Any, ...] | None":
        """Return a hashable key for the SQL this filter produces, ignoring its bound values.

        Returns:
            Key shared by every filter that renders the same SQL, or None when the SQL cannot
            be reused.
        """
        return None

    def _get_column_expression(self, field_name: "str | exp.Expression") -> exp.Expr:
        """Parse field name into a qualified column if dotted, else bare column.

        Args:
            field_name: Field name string or SQLGlot expression

        Returns:
            exp.Column | exp.Expression: SQLGlot column expression or provided expression
        """
        return parse_column_for_condition(field_name)

    def _sanitize_param_name(self, name: "str | exp.Expression") -> str:
        """Normalize a field name into an identifier usable as a bind parameter name.

        Args:
            name: Original parameter name string or expression

        Returns:
            str: Sanitized parameter name
        """
        if isinstance(name, exp.Expression):
            digest = hashlib.blake2b(name.sql(copy=False).encode("utf-8"), digest_size=4).hexdigest()
            return f"expr_{digest}"
        return sanitize_parameter_name(name)

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        """Return the positional ``__init__`` args needed to rebuild this filter.

        Subclasses must override this to support :func:`copy.deepcopy` and :mod:`pickle`.
        The default raises only when reconstruction is actually attempted, so filters
        that never need to be copied or pickled don't pay an implementation cost.
        """
        msg = (
            f"{type(self).__name__} does not implement _reconstruction_args(); "
            "override it to support copy.deepcopy and pickle"
        )
        raise NotImplementedError(msg)


class _DatetimeBoundFilter(StatementFilter):
    """Private base for datetime lower/upper-bound filters."""

    __slots__ = ("_field_name", "_lower_value", "_upper_value")

    _cache_key_name: ClassVar[str] = "_DatetimeBoundFilter"
    _lower_condition: ClassVar["type[Condition]"] = exp.GT
    _lower_param_suffix: ClassVar[str] = "after"
    _upper_condition: ClassVar["type[Condition]"] = exp.LT
    _upper_param_suffix: ClassVar[str] = "before"

    def __init__(
        self,
        field_name: "str | exp.Expression",
        upper_value: "dt.datetime | None" = None,
        lower_value: "dt.datetime | None" = None,
    ) -> None:
        self._field_name = field_name
        self._upper_value = upper_value
        self._lower_value = lower_value

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    def get_param_names(self) -> "list[str]":
        """Get parameter names without storing them."""
        names = []
        sanitized_field = self._sanitize_param_name(self.field_name)
        if self._upper_value:
            names.append(f"{sanitized_field}_{self._upper_param_suffix}")
        if self._lower_value:
            names.append(f"{sanitized_field}_{self._lower_param_suffix}")
        return names

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Extract filter parameters."""
        named_parameters = {}
        param_names = self.get_param_names()
        param_idx = 0
        if self._upper_value:
            named_parameters[param_names[param_idx]] = self._upper_value
            param_idx += 1
        if self._lower_value:
            named_parameters[param_names[param_idx]] = self._lower_value
        return [], named_parameters

    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Apply filter to SQL expression only."""
        conditions: list[Condition] = []

        proposed_names = self.get_param_names()
        if not proposed_names:
            return statement

        resolved_names = self._resolve_parameter_conflicts(statement, proposed_names)

        param_idx = 0
        named_params: dict[str, Any] = {}
        if self._upper_value:
            upper_param_name = resolved_names[param_idx]
            param_idx += 1
            conditions.append(
                self._upper_condition(
                    this=self._get_column_expression(self.field_name), expression=exp.Placeholder(this=upper_param_name)
                )
            )
            named_params[upper_param_name] = self._upper_value

        if self._lower_value:
            lower_param_name = resolved_names[param_idx]
            conditions.append(
                self._lower_condition(
                    this=self._get_column_expression(self.field_name), expression=exp.Placeholder(this=lower_param_name)
                )
            )
            named_params[lower_param_name] = self._lower_value

        final_condition = conditions[0]
        for cond in conditions[1:]:
            final_condition = exp.And(this=final_condition, expression=cond)
        new_expr = statement._apply_where_expr(final_condition)
        return statement._copy_with_expression_and_params(new_expr, named_params)

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return (self._cache_key_name, self.field_name, self._upper_value, self._lower_value)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        if type(self._field_name) is not str:
            return None
        return (self._cache_key_name, self._field_name, bool(self._upper_value), bool(self._lower_value))

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name, self._upper_value, self._lower_value)


@final
class BeforeAfterFilter(_DatetimeBoundFilter):
    """Filter for datetime range queries.

    Applies WHERE clauses for before/after datetime filtering.
    """

    __slots__ = ()

    _cache_key_name: ClassVar[str] = "BeforeAfterFilter"
    _lower_condition: ClassVar["type[Condition]"] = exp.GT
    _lower_param_suffix: ClassVar[str] = "after"
    _upper_condition: ClassVar["type[Condition]"] = exp.LT
    _upper_param_suffix: ClassVar[str] = "before"

    def __init__(
        self,
        field_name: "str | exp.Expression",
        before: "dt.datetime | None" = None,
        after: "dt.datetime | None" = None,
    ) -> None:
        super().__init__(field_name, before, after)

    @property
    def before(self) -> "dt.datetime | None":
        return self._upper_value

    @property
    def after(self) -> "dt.datetime | None":
        return self._lower_value


@final
class OnBeforeAfterFilter(_DatetimeBoundFilter):
    """Filter for inclusive datetime range queries.

    Applies WHERE clauses for on-or-before/on-or-after datetime filtering.
    """

    __slots__ = ()

    _cache_key_name: ClassVar[str] = "OnBeforeAfterFilter"
    _lower_condition: ClassVar["type[Condition]"] = exp.GTE
    _lower_param_suffix: ClassVar[str] = "on_or_after"
    _upper_condition: ClassVar["type[Condition]"] = exp.LTE
    _upper_param_suffix: ClassVar[str] = "on_or_before"

    def __init__(
        self,
        field_name: "str | exp.Expression",
        on_or_before: "dt.datetime | None" = None,
        on_or_after: "dt.datetime | None" = None,
    ) -> None:
        super().__init__(field_name, on_or_before, on_or_after)

    @property
    def on_or_before(self) -> "dt.datetime | None":
        return self._upper_value

    @property
    def on_or_after(self) -> "dt.datetime | None":
        return self._lower_value


class InAnyFilter(StatementFilter, Generic[T]):
    """Base class for collection-based filters that support ANY operations."""

    __slots__ = ("_field_name", "_values")

    _cache_key_name: ClassVar[str] = "InAnyFilter"
    _condition_type: ClassVar[Literal["in", "not_in", "any", "not_any"]] = "in"
    _empty_values_return_false: ClassVar[bool] = False
    _parameter_suffix: ClassVar[str] = "value"

    def __init__(self, field_name: "str | exp.Expression", values: abc.Collection[T] | None = None) -> None:
        self._field_name = field_name
        self._values = values

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    @property
    def values(self) -> abc.Collection[T] | None:
        return self._values

    def get_param_names(self) -> "list[str]":
        """Get parameter names without storing them."""
        if not self.values:
            return []
        sanitized_field = self._sanitize_param_name(self.field_name)
        suffix = self._parameter_suffix
        return [f"{sanitized_field}_{suffix}_{i}" for i, _ in enumerate(self.values)]

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Extract filter parameters."""
        named_parameters = {}
        if self.values:
            param_names = self.get_param_names()
            for i, value in enumerate(self.values):
                named_parameters[param_names[i]] = value
        return [], named_parameters

    def append_to_statement(self, statement: "SQL") -> "SQL":
        values = self.values
        if values is None:
            return statement

        if not values:
            return statement.where(exp.false()) if self._empty_values_return_false else statement

        col_expr = self._get_column_expression(self.field_name)
        resolved_names = self._resolve_parameter_conflicts(statement, self.get_param_names())
        placeholders: list[exp.Expr] = [exp.Placeholder(this=param_name) for param_name in resolved_names]
        condition = self._build_collection_condition(col_expr, placeholders)
        new_expr = statement._apply_where_expr(condition)
        named_params = dict(zip(resolved_names, values, strict=False))
        return statement._copy_with_expression_and_params(new_expr, named_params)

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        values_tuple = tuple(self.values) if self.values is not None else None
        return (self._cache_key_name, self.field_name, values_tuple)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        if type(self._field_name) is not str:
            return None
        return (self._cache_key_name, self._field_name, None if self._values is None else len(self._values))

    def _build_collection_condition(self, col_expr: exp.Expr, placeholders: "list[exp.Expr]") -> exp.Expr:
        condition_type = self._condition_type
        if condition_type == "in":
            return exp.In(this=col_expr, expressions=placeholders)
        if condition_type == "not_in":
            return exp.Not(this=exp.In(this=col_expr, expressions=placeholders))

        array_expr = exp.Paren(this=exp.Array(expressions=placeholders))
        condition = exp.EQ(this=col_expr, expression=exp.Any(this=array_expr))
        if condition_type == "not_any":
            return exp.Not(this=condition)
        return condition

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name, self._values)


class InCollectionFilter(InAnyFilter[T]):
    """Filter for IN clause queries.

    Constructs WHERE ... IN (...) clauses.
    """

    __slots__ = ()
    _cache_key_name: ClassVar[str] = "InCollectionFilter"
    _condition_type: ClassVar[Literal["in", "not_in", "any", "not_any"]] = "in"
    _empty_values_return_false: ClassVar[bool] = True
    _parameter_suffix: ClassVar[str] = "in"


@final
class ChoicesFilter(InCollectionFilter[T]):
    """Filter for field matching a defined set of choice values.

    Constructs WHERE ... IN (...) clauses.
    """

    __slots__ = ()
    _cache_key_name: ClassVar[str] = "ChoicesFilter"
    _parameter_suffix: ClassVar[str] = "choices"


@final
class NotInCollectionFilter(InAnyFilter[T]):
    """Filter for NOT IN clause queries.

    Constructs WHERE ... NOT IN (...) clauses.
    """

    __slots__ = ()
    _cache_key_name: ClassVar[str] = "NotInCollectionFilter"
    _condition_type: ClassVar[Literal["in", "not_in", "any", "not_any"]] = "not_in"
    _parameter_suffix: ClassVar[str] = "notin"


@final
class AnyCollectionFilter(InAnyFilter[T]):
    """Filter for PostgreSQL-style ANY clause queries.

    Constructs WHERE column_name = ANY (array_expression) clauses.
    """

    __slots__ = ()
    _cache_key_name: ClassVar[str] = "AnyCollectionFilter"
    _condition_type: ClassVar[Literal["in", "not_in", "any", "not_any"]] = "any"
    _empty_values_return_false: ClassVar[bool] = True
    _parameter_suffix: ClassVar[str] = "any"


@final
class NotAnyCollectionFilter(InAnyFilter[T]):
    """Filter for PostgreSQL-style NOT ANY clause queries.

    Constructs WHERE NOT (column_name = ANY (array_expression)) clauses.
    """

    __slots__ = ()
    _cache_key_name: ClassVar[str] = "NotAnyCollectionFilter"
    _condition_type: ClassVar[Literal["in", "not_in", "any", "not_any"]] = "not_any"
    _parameter_suffix: ClassVar[str] = "not_any"


class PaginationFilter(StatementFilter):
    """Base class for pagination-related filters."""

    __slots__ = ()

    @abstractmethod
    def append_to_statement(self, statement: "SQL") -> "SQL":
        raise NotImplementedError


@final
class LimitOffsetFilter(PaginationFilter):
    """Filter for LIMIT and OFFSET clauses.

    Adds pagination support through LIMIT/OFFSET SQL clauses.
    """

    __slots__ = ("_limit", "_offset")

    def __init__(self, limit: int, offset: int) -> None:
        self._limit = limit
        self._offset = offset

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def offset(self) -> int:
        return self._offset

    def get_param_names(self) -> "list[str]":
        """Get parameter names without storing them."""
        return ["limit", "offset"]

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Extract filter parameters."""
        param_names = self.get_param_names()
        return [], {param_names[0]: self.limit, param_names[1]: self.offset}

    def append_to_statement(self, statement: "SQL") -> "SQL":
        resolved_names = self._resolve_parameter_conflicts(statement, self.get_param_names())
        limit_param_name, offset_param_name = resolved_names

        limit_placeholder = exp.Placeholder(this=limit_param_name)
        offset_placeholder = exp.Placeholder(this=offset_param_name)

        current_statement = statement._filter_expression()

        target = (
            current_statement
            if isinstance(current_statement, (exp.Select, exp.SetOperation))
            else wrap_as_subquery(current_statement)
        )
        new_statement = safe_modify_with_cte(
            target,
            lambda expression: (
                cast("exp.Select | exp.SetOperation", expression)
                .limit(limit_placeholder, copy=False)
                .offset(offset_placeholder, copy=False)
            ),
        )

        return statement._copy_with_expression_and_params(
            new_statement, {limit_param_name: self.limit, offset_param_name: self.offset}
        )

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return ("LimitOffsetFilter", self.limit, self.offset)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        return ("LimitOffsetFilter",)

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._limit, self._offset)


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class CursorKey:
    """Declare a sort key and its result-column name.

    Args:
        field_name: Nonempty SQL column name, optionally qualified.
        sort_order: Ascending or descending traversal.
        nulls: Explicit NULL placement, or ``None`` for a non-nullable key.
        result_name: Selected column name used to extract cursor values.

    Raises:
        ValueError: A name, direction, or NULL placement is invalid.
    """

    __slots__ = ("_field_name", "_nulls", "_result_name", "_sort_order")
    _sort_order: Literal["asc", "desc"]
    _nulls: Literal["first", "last"] | None

    def __init__(
        self,
        field_name: str,
        sort_order: Literal["asc", "desc"] = "asc",
        nulls: Literal["first", "last"] | None = None,
        result_name: str | None = None,
    ) -> None:
        if not field_name:
            msg = "field_name must not be empty"
            raise ValueError(msg)
        field_parts = field_name.split(".")
        if (
            "\x00" in field_name
            or len(field_parts) > _MAX_QUALIFIED_PARTS
            or not all(part.strip() for part in field_parts)
        ):
            msg = "field_name must be a valid column or qualified column name"
            raise ValueError(msg)
        if sort_order not in ("asc", "desc"):
            msg = "sort_order must be 'asc' or 'desc'"
            raise ValueError(msg)
        if nulls not in (None, "first", "last"):
            msg = "nulls must be 'first', 'last', or None"
            raise ValueError(msg)
        name = field_name.rsplit(".", 1)[-1] if result_name is None else result_name
        if not _CURSOR_KEY_NAME_PATTERN.fullmatch(name):
            msg = "result_name must be a simple column name"
            raise ValueError(msg)
        self._field_name = field_name
        self._sort_order = sort_order
        self._nulls = nulls
        self._result_name = name

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CursorKey):
            return NotImplemented
        return self._identity() == other._identity()

    def __hash__(self) -> int:
        return hash(self._identity())

    def __repr__(self) -> str:
        return f"CursorKey({self._field_name!r}, {self._sort_order!r}, nulls={self._nulls!r}, result_name={self._result_name!r})"

    def __reduce__(self) -> tuple[Any, ...]:
        return CursorKey, self._identity()

    @property
    def field_name(self) -> str:
        return self._field_name

    @property
    def sort_order(self) -> Literal["asc", "desc"]:
        return self._sort_order

    @property
    def nulls(self) -> Literal["first", "last"] | None:
        return self._nulls

    @property
    def result_name(self) -> str:
        return self._result_name

    def _identity(self) -> tuple[str, str, str | None, str]:
        return self._field_name, self._sort_order, self._nulls, self._result_name


CursorKeys: TypeAlias = str | abc.Sequence[CursorKey | str | tuple[str, Literal["asc", "desc"]]]


def normalize_cursor_keys(keys: CursorKeys) -> tuple[CursorKey, ...]:
    """Normalize column names and direction pairs into cursor keys.

    Args:
        keys: A column name or ordered sequence of names, ``(name, direction)``
            tuples, and explicit cursor keys. Bare names sort ascending.

    Returns:
        Cursor keys in the supplied order.

    Raises:
        ValueError: A key specification is invalid or the sequence is empty.
    """
    normalized: list[CursorKey] = []
    for key in (keys,) if isinstance(keys, str) else keys:
        if isinstance(key, CursorKey):
            normalized.append(key)
        elif isinstance(key, str):
            normalized.append(CursorKey(key))
        elif isinstance(key, tuple) and len(key) == _CURSOR_KEY_PAIR_LENGTH and isinstance(key[0], str):
            normalized.append(CursorKey(key[0], key[1]))
        else:
            msg = "Cursor keys must be column names, (name, direction) tuples, or CursorKey objects"
            raise ValueError(msg)
    if not normalized:
        msg = "CursorFilter requires at least one cursor key"
        raise ValueError(msg)
    return tuple(normalized)


@final
class CursorFilter(PaginationFilter):
    """Paginate by ordered keys whose last key uniquely identifies each row.

    Replaces ORDER BY, LIMIT, and OFFSET and fetches ``limit + 1`` rows.
    Assemble results with ``build_page()`` or the service's ``paginate()``.
    Apply this filter last so other filters constrain the inner query when
    grouping or set operations require wrapping. ``paginate()``
    enforces that order automatically.

    Args:
        keys: A column name or sequence of names, ``(name, direction)`` tuples,
            or ``CursorKey`` objects, including a unique final tiebreaker.
            Bare names sort ascending.
        limit: Maximum page size.
        cursor: Optional token identifying the next or previous page.
        secret: Optional nonempty signing or encryption key.
        ttl: Optional positive finite cursor lifetime in seconds or timedelta.
        encrypted: Encrypt cursor tokens using HMAC-SHA256 CTR + Encrypt-then-MAC.

    Raises:
        ValueError: Keys, limit, secret, or ttl are invalid.
        InvalidCursorError: The token does not match the requested ordering, is invalid, or has expired.
    """

    __slots__ = ("_backward", "_cursor", "_encrypted", "_fingerprint", "_keys", "_limit", "_secret", "_ttl", "_values")
    _keys: tuple[CursorKey, ...]
    _secret: bytes | None
    _ttl: float | dt.timedelta | None
    _encrypted: bool
    _values: tuple[Any, ...] | None

    def __init__(
        self,
        keys: CursorKeys,
        limit: int,
        cursor: str | None = None,
        secret: str | bytes | None = None,
        *,
        ttl: float | dt.timedelta | None = None,
        encrypted: bool = False,
    ) -> None:
        self._keys = normalize_cursor_keys(keys)
        if len({key.field_name for key in self._keys}) != len(self._keys) or len({
            key.result_name for key in self._keys
        }) != len(self._keys):
            msg = "CursorFilter keys must have unique field and result names"
            raise ValueError(msg)
        if limit < 1:
            msg = "limit must be at least 1"
            raise ValueError(msg)
        self._secret = secret.encode("utf-8") if isinstance(secret, str) else secret
        if self._secret == b"":
            msg = "secret must not be empty"
            raise ValueError(msg)
        if encrypted and not self._secret:
            msg = "secret must not be empty when encrypted=True"
            raise ValueError(msg)
        normalize_cursor_ttl(ttl)
        self._limit = limit
        self._cursor = cursor
        self._ttl = ttl
        self._encrypted = bool(encrypted)
        self._fingerprint = order_fingerprint([(key.field_name, key.sort_order, key.nulls) for key in self._keys])
        self._values = None
        self._backward = False
        if cursor is not None:
            decoded = decode_cursor(
                cursor,
                self._fingerprint,
                len(self._keys),
                secret=self._secret,
                ttl=self._ttl,
                encrypted=self._encrypted,
            )
            self._values = decoded.values
            self._backward = decoded.backward
            if any(value is None and key.nulls is None for key, value in zip(self._keys, self._values, strict=True)):
                msg = "Invalid pagination cursor: ordering mismatch"
                raise InvalidCursorError(msg)

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via helper supporting keyword-only ttl and encrypted options."""
        return (_rebuild_cursor_filter, self._reconstruction_args())

    @property
    def keys(self) -> tuple[CursorKey, ...]:
        return self._keys

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def cursor(self) -> str | None:
        return self._cursor

    @property
    def ttl(self) -> "float | dt.timedelta | None":
        return self._ttl

    @property
    def encrypted(self) -> bool:
        return self._encrypted

    @property
    def backward(self) -> bool:
        return self._backward

    @property
    def values(self) -> tuple[Any, ...] | None:
        return self._values

    @property
    def fingerprint(self) -> str:
        return self._fingerprint

    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Apply cursor predicates, ordering and sentinel over-fetch.

        Args:
            statement: Base query with any earlier filters applied.

        Returns:
            A query with cursor values bound as named parameters.
        """
        current = statement._filter_expression()
        has_window = isinstance(current, exp.Select) and any(
            isinstance(node, exp.Window) for select_expr in current.expressions for node in select_expr.walk()
        )
        wrap = not isinstance(current, exp.Select) or bool(
            current.args.get("group")
            or current.args.get("having")
            or current.args.get("distinct")
            or current.args.get("qualify")
            or has_window
        )
        target = (
            current if isinstance(current, exp.Select) and not wrap else wrap_as_subquery(current, alias="cursor_page")
        )
        _, extracted_parameters = self.extract_parameters()
        proposed = list(extracted_parameters)
        resolved = dict(zip(proposed, self._resolve_parameter_conflicts(statement, proposed), strict=True))
        items: list[exp.Ordered] = []
        predicates: list[tuple[exp.Expr | bool, exp.Expr | bool]] = []
        for index, key in enumerate(self._keys):
            col = exp.column(key.result_name, copy=False) if wrap else self._get_column_expression(key.field_name)
            ascending = (key.sort_order == "asc") != self._backward
            nulls = key.nulls
            if self._backward and nulls is not None:
                nulls = "last" if nulls == "first" else "first"
            items.append(ordered(col.copy(), desc=not ascending, nulls=nulls))
            if self._values is not None:
                value = self._values[index]
                is_null = exp.Is(this=col.copy(), expression=exp.Null())
                if value is None:
                    after: exp.Expr | bool = exp.Not(this=is_null.copy()) if nulls == "first" else False
                    aoe: exp.Expr | bool = True if nulls == "first" else is_null
                else:
                    ph = exp.Placeholder(this=resolved[f"cursor_k{index}"])
                    after = (exp.GT if ascending else exp.LT)(this=col.copy(), expression=ph.copy())
                    aoe = (exp.GTE if ascending else exp.LTE)(this=col.copy(), expression=ph.copy())
                    if nulls == "last":
                        after = _fold_or(after, is_null.copy())
                        aoe = _fold_or(aoe, is_null.copy())
                predicates.append((after, aoe))
        target.order_by(*items, append=False, copy=False)
        if predicates:
            predicate = predicates[-1][0]
            for after, aoe in predicates[-2::-1]:
                predicate = _fold_and(aoe, _fold_or(after, predicate))
            if predicate is False:
                target.where(exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(0)), copy=False)
            elif predicate is not True:
                target.where(predicate, copy=False)
        target.limit(exp.Placeholder(this=resolved["cursor_limit"]), copy=False)
        target.set("offset", None)
        named_params = {resolved[name]: value for name, value in extracted_parameters.items()}
        return statement._copy_with_expression_and_params(target, named_params)

    def encode(self, row: abc.Mapping[str, Any], *, backward: bool) -> str:
        """Mint a token from a selected row.

        Args:
            row: Result row containing all declared key columns.
            backward: Whether the token traverses backward.

        Returns:
            A token bound to this filter's ordering and signing key.

        Raises:
            ImproperConfigurationError: A key is missing or unexpectedly NULL.
        """
        return encode_cursor(
            self._row_values(row),
            self._fingerprint,
            backward=backward,
            secret=self._secret,
            ttl=self._ttl,
            encrypted=self._encrypted,
        )

    def build_page(self, rows: list[dict[str, Any]]) -> CursorPagination[dict[str, Any]]:
        """Trim the sentinel and mint adjacent-page cursors.

        Args:
            rows: Raw result rows in effective query order.

        Returns:
            Items in declared order with page availability and cursor tokens.
        """
        has_more = len(rows) > self._limit
        items = rows[: self._limit]
        for row in items:
            self._row_values(row)
        if self._backward:
            items = items[::-1]
        has_next = bool(items) and (True if self._backward else has_more)
        has_previous = bool(items) and (has_more if self._backward else self._cursor is not None)
        return CursorPagination(
            items=items,
            limit=self._limit,
            next_cursor=self.encode(items[-1], backward=False) if has_next else None,
            previous_cursor=self.encode(items[0], backward=True) if has_previous else None,
            has_next=has_next,
            has_previous=has_previous,
        )

    def get_cache_key(self) -> tuple[Any, ...]:
        """Return SQL-affecting configuration without the signing secret."""
        return ("CursorFilter", tuple(key._identity() for key in self._keys), self._limit, self._cursor)

    def extract_parameters(self) -> tuple[list[Any], dict[str, Any]]:
        """Return the proposed names and values for cursor parameters."""
        parameters: dict[str, Any] = {"cursor_limit": self._limit + 1}
        if self._values is not None:
            parameters.update({
                f"cursor_k{index}": value for index, value in enumerate(self._values) if value is not None
            })
        return [], parameters

    def _shape_key(self) -> "tuple[Any, ...] | None":
        null_flags = None if self._values is None else tuple(value is None for value in self._values)
        return ("CursorFilter", self._keys, self._backward, null_flags)

    def _row_values(self, row: abc.Mapping[str, Any]) -> list[Any]:
        values = []
        for key in self._keys:
            try:
                value = row[key.result_name]
            except KeyError as exc:
                msg = f"Cursor key column '{key.result_name}' is not present in the result row; select it or set CursorKey.result_name"
                raise with_cause(ImproperConfigurationError(msg), exc) from exc
            if value is None and key.nulls is None:
                msg = f"Cursor key '{key.field_name}' returned NULL; declare nulls='first' or nulls='last'"
                raise ImproperConfigurationError(msg)
            values.append(value)
        return values

    def _reconstruction_args(self) -> tuple[Any, ...]:
        return self._keys, self._limit, self._cursor, self._secret, self._ttl, self._encrypted


@final
class OrderByFilter(StatementFilter):
    """Filter for ORDER BY clauses.

    Adds sorting capability to SQL queries.

    Args:
        field_name: Column name or expression to order by.
        sort_order: Ascending or descending direction.
        nulls: Explicit NULL placement, or None for the database default.
    """

    __slots__ = ("_field_name", "_nulls", "_sort_order")
    _field_name: str | exp.Expression
    _sort_order: Literal["asc", "desc"]
    _nulls: "NullsPlacement | None"

    def __init__(
        self,
        field_name: "str | exp.Expression",
        sort_order: Literal["asc", "desc"] = "asc",
        nulls: "NullsPlacement | None" = None,
    ) -> None:
        if sort_order not in ("asc", "desc"):
            msg = "sort_order must be 'asc' or 'desc'"
            raise ValueError(msg)
        if nulls not in (None, "first", "last"):
            msg = "nulls must be 'first', 'last', or None"
            raise ValueError(msg)
        self._field_name = field_name
        self._sort_order = sort_order
        self._nulls = nulls

    @property
    def nulls(self) -> "NullsPlacement | None":
        """Return the requested NULL placement, or None for the database default."""
        return self._nulls

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    @property
    def sort_order(self) -> Literal["asc", "desc"]:
        return self._sort_order

    def append_to_statement(self, statement: "SQL") -> "SQL":
        col_expr = self._get_column_expression(self.field_name)
        order_expr = ordered(col_expr, desc=True if self._sort_order == "desc" else None, nulls=self._nulls)

        current_statement = statement._filter_expression()

        if isinstance(current_statement, (exp.Select, exp.SetOperation)):
            new_statement = current_statement.order_by(order_expr, copy=False)
        else:
            new_statement = wrap_as_subquery(current_statement).order_by(order_expr, copy=False)

        return statement._copy_with_expression_and_params(new_statement)

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return ("OrderByFilter", self.field_name, self.sort_order, self._nulls)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        if type(self._field_name) is not str:
            return None
        return ("OrderByFilter", self._field_name, self._sort_order, self._nulls)

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name, self._sort_order, self._nulls)


class _TextSearchFilter(StatementFilter):
    """Private base for LIKE and NOT LIKE filters."""

    __slots__ = ("_escape_wildcards", "_field_name", "_ignore_case", "_value")

    _cache_key_name: ClassVar[str] = "SearchFilter"
    _combine_operator: ClassVar[Literal["and", "or"]] = "or"
    _negate: ClassVar[bool] = False
    _param_suffix: ClassVar[str] = "search"
    _set_param_name: ClassVar[str] = "search_value"

    def __init__(
        self,
        field_name: "str | exp.Expression | set[str | exp.Expression]",
        value: str | None,
        ignore_case: bool | None = False,
        escape_wildcards: bool = False,
    ) -> None:
        self._field_name = field_name
        self._value = value
        self._ignore_case = ignore_case if ignore_case is not None else False
        self._escape_wildcards = bool(escape_wildcards)

    @property
    def field_name(self) -> "str | exp.Expression | set[str | exp.Expression]":
        return self._field_name

    @property
    def value(self) -> str | None:
        return self._value

    @property
    def ignore_case(self) -> bool:
        return self._ignore_case

    @property
    def escape_wildcards(self) -> bool:
        return self._escape_wildcards

    @property
    def like_pattern(self) -> str | None:
        """Return the search value wrapped in LIKE wildcards.

        Returns:
            The pattern for a LIKE operation, or None if no value.
        """
        if not self.value:
            return None
        value = self.escape_like_value(self.value) if self._escape_wildcards else self.value
        return f"%{value}%"

    @staticmethod
    def escape_like_value(value: str, escape_char: str = LIKE_ESCAPE_CHAR) -> str:
        """Escape ``%`` and ``_`` metacharacters for safe LIKE/ILIKE pattern matching.

        Uses ``/`` by default so an explicit ``ESCAPE '/'`` clause works uniformly
        across PostgreSQL, SQLite, DuckDB, MySQL, and Oracle without backslash
        quoting divergence.

        Args:
            value: Raw user input to escape before wrapping in wildcards.
            escape_char: Single escape character used to prefix wildcards.

        Returns:
            The input with ``escape_char``, ``%``, and ``_`` escaped.

        Raises:
            ValueError: If ``escape_char`` is not a single character.
        """
        if len(escape_char) != 1:
            msg = "escape_char must be a single character"
            raise ValueError(msg)
        return (
            value.replace(escape_char, escape_char * 2).replace("%", f"{escape_char}%").replace("_", f"{escape_char}_")
        )

    def get_param_name(self) -> str | None:
        """Get parameter name without storing it."""
        if not self.value:
            return None
        if isinstance(self.field_name, str):
            sanitized_field = self._sanitize_param_name(self.field_name)
            return f"{sanitized_field}_{self._param_suffix}"
        if isinstance(self.field_name, exp.Expression):
            return f"{self._sanitize_param_name(self.field_name)}_{self._param_suffix}"
        if isinstance(self.field_name, set) and not self.field_name:
            return None
        return self._set_param_name

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Extract filter parameters."""
        named_parameters = {}
        param_name = self.get_param_name()
        if self.value and param_name:
            named_parameters[param_name] = self.like_pattern
        return [], named_parameters

    def append_to_statement(self, statement: "SQL") -> "SQL":
        param_name = self.get_param_name()
        if not self.value or not param_name:
            return statement

        resolved_names = self._resolve_parameter_conflicts(statement, [param_name])
        param_name = resolved_names[0]

        if isinstance(self.field_name, (str, exp.Expression)):
            condition: Condition = self._build_search_condition(self.field_name, param_name)
        elif isinstance(self.field_name, set) and self.field_name:
            ordered_fields = sorted(
                self.field_name, key=lambda item: item.sql(copy=False) if isinstance(item, exp.Expression) else item
            )
            field_conditions = [self._build_search_condition(field, param_name) for field in ordered_fields]
            condition = field_conditions[0]
            for cond in field_conditions[1:]:
                if self._combine_operator == "and":
                    condition = exp.And(this=condition, expression=cond)
                else:
                    condition = exp.Or(this=condition, expression=cond)
        elif isinstance(self.field_name, set):
            return statement
        else:
            msg = (
                f"{type(self).__name__}.field_name must be str, exp.Expression, or set thereof; "
                f"got {type(self.field_name).__name__}"
            )
            raise TypeError(msg)

        new_expr = statement._apply_where_expr(condition)
        return statement._copy_with_expression_and_params(new_expr, {param_name: self.like_pattern})

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        if isinstance(self.field_name, set):
            field_names: Any = tuple(
                sorted(item.sql(copy=False) if isinstance(item, exp.Expression) else item for item in self.field_name)
            )
        elif isinstance(self.field_name, exp.Expression):
            field_names = self.field_name.sql(copy=False)
        else:
            field_names = self.field_name
        return (self._cache_key_name, field_names, self.value, self.ignore_case, self.escape_wildcards)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        field_name = self._field_name
        if isinstance(field_name, set):
            if any(type(item) is not str for item in field_name):
                return None
            names: Any = tuple(sorted(cast("set[str]", field_name)))
        elif type(field_name) is str:
            names = field_name
        else:
            return None
        return (self._cache_key_name, names, bool(self._value), self._ignore_case, self._escape_wildcards)

    def _build_search_condition(self, field_name: "str | exp.Expression", param_name: str) -> "Condition":
        like_op = exp.ILike if self.ignore_case else exp.Like
        search_target = (
            field_name if isinstance(field_name, exp.Expression) else self._get_column_expression(field_name)
        )
        condition: exp.Condition = like_op(this=search_target, expression=exp.Placeholder(this=param_name))
        if self._escape_wildcards:
            condition = exp.Escape(this=condition, expression=exp.Literal.string(LIKE_ESCAPE_CHAR))
        return exp.Not(this=condition) if self._negate else condition

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name, self._value, self._ignore_case, self._escape_wildcards)


class SearchFilter(_TextSearchFilter):
    """Filter for text search queries.

    Constructs WHERE field_name LIKE '%value%' clauses.
    """

    __slots__ = ()

    _cache_key_name: ClassVar[str] = "SearchFilter"
    _combine_operator: ClassVar[Literal["and", "or"]] = "or"
    _negate: ClassVar[bool] = False
    _param_suffix: ClassVar[str] = "search"
    _set_param_name: ClassVar[str] = "search_value"


@final
class NotInSearchFilter(SearchFilter):
    """Filter for negated text search queries.

    Constructs WHERE field_name NOT LIKE '%value%' clauses.
    """

    __slots__ = ()

    _cache_key_name: ClassVar[str] = "NotInSearchFilter"
    _combine_operator: ClassVar[Literal["and", "or"]] = "and"
    _negate: ClassVar[bool] = True
    _param_suffix: ClassVar[str] = "not_search"
    _set_param_name: ClassVar[str] = "not_search_value"


@final
class NullFilter(StatementFilter):
    """Filter for IS NULL queries.

    Constructs WHERE field_name IS NULL clauses.
    """

    __slots__ = ("_field_name",)

    def __init__(self, field_name: "str | exp.Expression") -> None:
        self._field_name = field_name

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Apply IS NULL filter to SQL expression."""
        col_expr = self._get_column_expression(self.field_name)
        is_null_condition = exp.Is(this=col_expr, expression=exp.null())
        return statement.where(is_null_condition)

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return ("NullFilter", self.field_name)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        return ("NullFilter", self._field_name) if type(self._field_name) is str else None

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name,)


@final
class NotNullFilter(StatementFilter):
    """Filter for IS NOT NULL queries.

    Constructs WHERE field_name IS NOT NULL clauses.
    """

    __slots__ = ("_field_name",)

    def __init__(self, field_name: "str | exp.Expression") -> None:
        self._field_name = field_name

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Apply IS NOT NULL filter to SQL expression."""
        col_expr = self._get_column_expression(self.field_name)
        is_null_condition = exp.Is(this=col_expr, expression=exp.null())
        is_not_null_condition = exp.Not(this=is_null_condition)
        return statement.where(is_not_null_condition)

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return ("NotNullFilter", self.field_name)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        return ("NotNullFilter", self._field_name) if type(self._field_name) is str else None

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name,)


@final
class BooleanFilter(StatementFilter):
    """Filter for boolean comparison queries.

    Constructs WHERE field_name = :param clauses.
    """

    __slots__ = ("_field_name", "_value")

    def __init__(self, field_name: "str | exp.Expression", value: bool) -> None:
        self._field_name = field_name
        self._value = value

    @property
    def field_name(self) -> "str | exp.Expression":
        return self._field_name

    @property
    def value(self) -> bool:
        return self._value

    def get_param_name(self) -> str:
        """Get parameter name without storing it."""
        sanitized_field = self._sanitize_param_name(self.field_name)
        return f"{sanitized_field}_boolean"

    def extract_parameters(self) -> "tuple[list[Any], dict[str, Any]]":
        """Extract filter parameters."""
        return [], {self.get_param_name(): self.value}

    def append_to_statement(self, statement: "SQL") -> "SQL":
        """Apply boolean filter to SQL expression."""
        param_name = self.get_param_name()
        resolved_names = self._resolve_parameter_conflicts(statement, [param_name])
        param_name = resolved_names[0]

        col_expr = self._get_column_expression(self.field_name)
        condition = exp.EQ(this=col_expr, expression=exp.Placeholder(this=param_name))
        new_expr = statement._apply_where_expr(condition)
        return statement._copy_with_expression_and_params(new_expr, {param_name: self.value})

    def get_cache_key(self) -> "tuple[Any, ...]":
        """Return cache key for this filter configuration."""
        return ("BooleanFilter", self.field_name, self.value)

    def _shape_key(self) -> "tuple[Any, ...] | None":
        return ("BooleanFilter", self._field_name) if type(self._field_name) is str else None

    def _reconstruction_args(self) -> "tuple[Any, ...]":
        return (self._field_name, self._value)


def apply_filter(statement: "SQL", filter_obj: StatementFilter) -> "SQL":
    """Apply a statement filter to a SQL query object.

    Args:
        statement: The SQL query object to modify.
        filter_obj: The filter to apply.

    Returns:
        The modified query object.
    """
    return filter_obj.append_to_statement(statement)


def find_filter(filter_type: type[FilterTypeT], filters: abc.Sequence[StatementFilter | Any]) -> FilterTypeT | None:
    """Get the filter specified by filter type from the filters.

    Args:
        filter_type: The type of filter to find.
        filters: Filters to search through.

    Returns:
        The match filter instance or None.
    """
    for filter_ in filters:
        if isinstance(filter_, filter_type):
            return filter_
    return None


FilterTypes: TypeAlias = (
    BeforeAfterFilter
    | OnBeforeAfterFilter
    | InCollectionFilter[Any]
    | CursorFilter
    | LimitOffsetFilter
    | OrderByFilter
    | SearchFilter
    | NotInCollectionFilter[Any]
    | NotInSearchFilter
    | AnyCollectionFilter[Any]
    | NotAnyCollectionFilter[Any]
    | NullFilter
    | NotNullFilter
    | BooleanFilter
    | ChoicesFilter[Any]
)


def canonicalize_filters(filters: "abc.Sequence[StatementFilter]") -> "tuple[StatementFilter, ...]":
    """Deduplicate and sort filters by type and field name for consistent hashing.

    Args:
        filters: Sequence of StatementFilter objects

    Returns:
        Canonically sorted tuple of unique filters
    """
    unique_filters: dict[tuple[Any, ...], StatementFilter] = {}
    for filter_ in filters:
        unique_filters.setdefault(_canonical_filter_key(filter_), filter_)
    return tuple(sorted(unique_filters.values(), key=_filter_sort_key))


def filter_shapes(filters: "abc.Sequence[StatementFilter]") -> "tuple[Any, ...] | None":
    """Return the combined SQL shape of built-in filters, or None when any filter is custom.

    Args:
        filters: Ordered statement filters.

    Returns:
        Hashable shape that is equal for filters rendering the same SQL.
    """
    shapes: list[Any] = []
    for filter_obj in filters:
        if type(filter_obj) not in _SHAPED_FILTER_TYPES:
            return None
        shape = filter_obj._shape_key()
        if shape is None:
            return None
        shapes.append(shape)
    return tuple(shapes)


def _fold_or(a: exp.Expr | bool, b: exp.Expr | bool) -> exp.Expr | bool:
    if a is True or b is True:
        return True
    if a is False:
        return b
    if b is False:
        return a
    return exp.Paren(this=exp.Or(this=a, expression=b))


def _fold_and(a: exp.Expr | bool, b: exp.Expr | bool) -> exp.Expr | bool:
    if a is False or b is False:
        return False
    if a is True:
        return b
    if b is True:
        return a
    return exp.And(this=a, expression=b)


def _filter_sort_key(f: "StatementFilter") -> "tuple[str, str, str]":
    """Sort key for canonicalizing filters by type, field name, and value."""
    class_name = type(f).__name__
    canonical_key = _canonical_filter_key(f)
    field_name = _stable_filter_key_part(f.field_name) if has_field_name(f) else ""
    return (class_name, repr(field_name), repr(canonical_key))


def _stable_filter_key_part(value: Any) -> Any:
    if isinstance(value, exp.Expression):
        return value.sql(copy=False)
    if isinstance(value, set):
        return tuple(sorted((_stable_filter_key_part(item) for item in value), key=repr))
    if isinstance(value, dict):
        return tuple(
            sorted(
                ((_stable_filter_key_part(key), _stable_filter_key_part(item)) for key, item in value.items()), key=repr
            )
        )
    if isinstance(value, (list, tuple)):
        return tuple(_stable_filter_key_part(item) for item in value)

    try:
        hash(value)
    except TypeError:
        return repr(value)
    return value


def _canonical_filter_key(f: "StatementFilter") -> "tuple[Any, ...]":
    return tuple(_stable_filter_key_part(item) for item in f.get_cache_key())


def _rebuild_cursor_filter(
    keys: CursorKeys,
    limit: int,
    cursor: str | None,
    secret: bytes | None,
    ttl: "float | dt.timedelta | None",
    encrypted: bool,
) -> CursorFilter:
    return CursorFilter(keys, limit, cursor, secret, ttl=ttl, encrypted=encrypted)


_SHAPED_FILTER_TYPES: Final[frozenset[type]] = frozenset({
    AnyCollectionFilter,
    BeforeAfterFilter,
    BooleanFilter,
    ChoicesFilter,
    CursorFilter,
    InCollectionFilter,
    LimitOffsetFilter,
    NotAnyCollectionFilter,
    NotInCollectionFilter,
    NotInSearchFilter,
    NotNullFilter,
    NullFilter,
    OnBeforeAfterFilter,
    OrderByFilter,
    SearchFilter,
})
