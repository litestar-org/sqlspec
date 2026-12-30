"""Base query builder with validation and parameter binding.

Provides abstract base classes and core functionality for SQL query builders.
"""

import re
from abc import abstractmethod
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, NoReturn, Self, cast, final

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import Dialect, exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import OptimizeError as SQLGlotOptimizeError
from sqlglot.errors import ParseError as SQLGlotParseError

from sqlspec.builder._locking import register_lock_generator
from sqlspec.builder._parsing_utils import (
    _NON_IDENTIFIER_PATTERN,
    _normalize_dialect,
    _parse_alias_identifier,
    _resolve_dialect,
)
from sqlspec.builder._vector_distance import has_vector_distance_ancestor, register_vector_distance_generator
from sqlspec.core.cache import get_cache, get_cache_config
from sqlspec.core.compiler import _get_cached_dialect, validate_placeholder_names
from sqlspec.core.filters import StatementFilter
from sqlspec.core.hashing import _expression_cache_fingerprint, _freeze_cache_value, hash_optimized_expression
from sqlspec.core.parameters._types import ParameterStyle, ParameterStyleConfig
from sqlspec.core.parameters._validator import ParameterValidator
from sqlspec.core.query_modifiers import is_valid_parameter_name, sanitize_parameter_name
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.data_dictionary._registry import get_dialect_config
from sqlspec.data_dictionary._types import DialectConfig
from sqlspec.exceptions import SQLBuilderError, with_cause
from sqlspec.utils.logging import get_logger
from sqlspec.utils.type_guards import is_expression
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from sqlglot.optimizer.scope import Scope
    from sqlglot.schema import MappingSchema

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "SUBQUERY_PARAMETERS_META_KEY",
    "BuiltQuery",
    "ExpressionBuilder",
    "QueryBuilder",
    "register_subquery_fragment",
)

MAX_PARAMETER_COLLISION_ATTEMPTS: Final = 1000
PARAMETER_INDEX_PATTERN: Final = re.compile(r"\A(?:.+_)?param_(?P<index>\d+)\Z")
_PARAMETER_SUFFIX_PATTERN: Final = re.compile(r"\A(?P<base>.+)_(?P<index>\d+)\Z")
_UPPER_FOLDING_DIALECTS: Final[frozenset[str]] = frozenset({"oracle", "db2"})
_UNNEST_CROSS_JOIN_DIALECT_CLASSES: Final[frozenset[str]] = frozenset({"Athena", "Presto"})
_UNQUOTED_IDENTIFIER_PATTERN: Final = re.compile(r"^[A-Za-z_][\w$#]*$")
SUBQUERY_PARAMETERS_META_KEY: Final[str] = "sqlspec_subquery_parameters"
_SUBQUERY_FRAGMENTS_ISSUED = False
_PLACEHOLDER_SCANNER: Final[ParameterValidator] = ParameterValidator()
_DEFAULT_QMARK_PARAM_CONFIG: Final[ParameterStyleConfig] = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)
_DEFAULT_STATEMENT_CONFIG_CACHE_LIMIT: Final[int] = 128
_DEFAULT_STATEMENT_CONFIG_CACHE: dict[str | None, StatementConfig] = {}
_DEFAULT_STATEMENT_CONFIG_CACHE_LOCK: Final = _Lock()
_BASE_SQLGLOT_DIALECT: Final[Dialect] = Dialect()

logger: Final = get_logger(__name__)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class BuiltQuery:
    """SQL query with bound parameters."""

    __slots__ = ("dialect", "parameters", "sql")

    def __init__(self, sql: str, parameters: dict[str, Any] | None = None, dialect: DialectType | None = None) -> None:
        self.sql: Final[str] = sql
        self.parameters: Final[dict[str, Any]] = parameters if parameters is not None else {}
        self.dialect: Final[DialectType | None] = dialect

    def __repr__(self) -> str:
        parameter_keys = sorted(self.parameters.keys())
        return f"BuiltQuery(sql={self.sql!r}, parameters={parameter_keys!r}, dialect={self.dialect!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, BuiltQuery):
            return NotImplemented
        return self.sql == other.sql and self.parameters == other.parameters and self.dialect == other.dialect

    def __hash__(self) -> int:
        return hash((self.sql, frozenset(self.parameters.items()), self.dialect))

    def __reduce__(self) -> "tuple[type[BuiltQuery], tuple[str, dict[str, Any], DialectType | None]]":
        """Reconstruct via the public constructor for pickle and copy compatibility on compiled builds."""
        return (BuiltQuery, (self.sql, self.parameters, self.dialect))


@mypyc_attr(allow_interpreted_subclasses=True)
class QueryBuilder:
    """Abstract base class for SQL query builders.

    Provides common functionality for dialect handling, parameter management,
    and query construction using SQLGlot.
    """

    __slots__ = (
        "_merge_target_quoted",
        "_parameter_counter",
        "_parameter_name_counters",
        "_parameters",
        "_raw_expr",
        "_shape_ops",
        "_shape_valid",
        "_with_ctes",
        "dialect",
        "enable_optimization",
        "optimize_joins",
        "optimize_predicates",
        "schema",
        "simplify_expressions",
    )

    _SUPPORTS_LAZY_SHAPE: ClassVar[bool] = False

    def __init__(
        self,
        dialect: DialectType | None = None,
        schema: dict[str, dict[str, str]] | None = None,
        enable_optimization: bool = True,
        optimize_joins: bool = True,
        optimize_predicates: bool = True,
        simplify_expressions: bool = False,
    ) -> None:
        self.dialect = dialect
        self.schema = schema
        self.enable_optimization = enable_optimization
        self.optimize_joins = optimize_joins
        self.optimize_predicates = optimize_predicates
        self.simplify_expressions = simplify_expressions

        self._raw_expr: exp.Expr | None = None
        self._shape_ops: list[tuple[Any, ...]] | None = None
        self._shape_valid: bool = False
        self._parameter_name_counters: dict[str, int] = {}
        self._parameters: dict[str, Any] = {}
        self._parameter_counter: int = 0
        self._with_ctes: dict[str, exp.CTE] = {}
        self._merge_target_quoted = False

    def __str__(self) -> str:
        """Return the SQL string representation of the query.

        Returns:
            str: The SQL string for this query.
        """
        return self.build().sql

    @property
    def dialect_name(self) -> "str | None":
        """Returns the normalized name of the dialect, if set."""
        return _normalize_dialect(self.dialect)

    @property
    def parameters(self) -> dict[str, Any]:
        """Public access to query parameters."""
        return self._parameters

    @property
    def with_ctes(self) -> "dict[str, exp.CTE]":
        """Get WITH clause CTEs (public API)."""
        return dict(self._with_ctes)

    @property
    def _expression(self) -> exp.Expr | None:
        """Return the underlying SQLGlot AST, materializing and invalidating lazy shape state."""
        if self._raw_expr is None and self._shape_ops is not None:
            self._raw_expr = self._materialize_expression()
        self._shape_valid = False
        self._shape_ops = None
        return self._raw_expr

    @_expression.setter
    def _expression(self, value: exp.Expr | None) -> None:
        self._raw_expr = value
        self._shape_ops = None
        self._shape_valid = False

    def get_expression(self) -> exp.Expr | None:
        """Get expression reference (no copy).

        Returns:
            The current SQLGlot expression or None if not set
        """
        return self._expression

    def set_expression(self, expression: exp.Expr) -> None:
        """Set expression with validation.

        Args:
            expression: SQLGlot expression to set
        """
        if not is_expression(expression):
            self._raise_invalid_expression_type(expression)
        self._expression = expression

    def has_expression(self) -> bool:
        """Check if expression exists.

        Returns:
            True if expression is set, False otherwise
        """
        return self._raw_expr is not None or self._shape_ops is not None

    def add_parameter_for_expression(self, value: Any, context: str | None = None) -> str:
        """Add a parameter for expression parameterization.

        Args:
            value: The value of the parameter.
            context: Optional context hint for parameter naming.

        Returns:
            Parameter placeholder name.
        """
        return self._add_parameter(value, context=context)

    def add_parameter(self: Self, value: Any, name: str | None = None) -> tuple[Self, str]:
        """Explicitly adds a parameter to the query.

        This is useful for parameters that are not directly tied to a
        builder method like `where` or `values`.

        Args:
            value: The value of the parameter.
            name: Optional explicit name for the parameter. If None, a name
                will be generated.

        Returns:
            tuple[Self, str]: The builder instance and the parameter name.
        """
        if name:
            if not is_valid_parameter_name(name):
                self._raise_builder_error(f"Parameter name {name!r} must be an ASCII identifier")
            if name in self._parameters:
                self._raise_builder_error(f"Parameter name '{name}' already exists.")
            self._parameters[name] = value
            self._sync_parameter_name_counter(name)
            return self, name

        while True:
            self._parameter_counter += 1
            param_name = f"param_{self._parameter_counter}"
            if param_name not in self._parameters:
                break
        self._parameters[param_name] = value
        counter = self._parameter_counter
        prev = self._parameter_name_counters.get("param", 0)
        if counter > prev:
            self._parameter_name_counters["param"] = counter
        return self, param_name

    def load_parameters(self, parameters: "Mapping[str, Any]") -> None:
        """Load a parameter mapping into the builder.

        Args:
            parameters: Mapping of parameter names to values.
        """
        if not parameters:
            return

        for name, value in parameters.items():
            if not is_valid_parameter_name(name):
                self._raise_builder_error(f"Parameter name {name!r} must be an ASCII identifier")
            if name in self._parameters:
                self._raise_builder_error(f"Parameter name '{name}' already exists.")
            self._parameters[name] = value
            self._sync_parameter_name_counter(name)

    def load_ctes(self, ctes: "Iterable[exp.CTE]") -> None:
        """Load SQLGlot CTE nodes into the builder.

        Args:
            ctes: Iterable of CTE expressions to register.
        """
        for cte in ctes:
            alias = self._resolve_cte_alias(cte)
            if alias in self._with_ctes:
                self._raise_builder_error(f"CTE '{alias}' already exists.")
            self._with_ctes[alias] = cte

    def create_placeholder(self, value: Any, base_name: str) -> tuple[exp.Placeholder, str]:
        """Create placeholder expression with a unique parameter name.

        Args:
            value: Parameter value to bind.
            base_name: Seed for parameter naming.

        Returns:
            Tuple of placeholder expression and the final parameter name.
        """
        param_name = self._bind_unique_parameter(value, base_name)
        return exp.Placeholder(this=param_name), param_name

    def with_cte(
        self: Self,
        alias: str,
        query: "QueryBuilder | exp.Select | exp.SetOperation | exp.Values | str | Any",
        recursive: bool = False,
        columns: "list[str] | None" = None,
    ) -> Self:
        """Adds a Common Table Expression (CTE) to the query.

        Args:
            alias: The alias for the CTE.
            query: The CTE query, which can be another QueryBuilder instance,
                a raw SQL string, or a sqlglot Select or Values expression.
            recursive: Whether the CTE is recursive.
            columns: Optional list of column aliases for the CTE.

        Returns:
            Self: The current builder instance for method chaining.
        """
        if alias in self._with_ctes:
            self._raise_builder_error(f"CTE with alias '{alias}' already exists.")

        alias_identifier = _parse_alias_identifier(alias)
        cte_select_expression = self._resolve_cte_query(alias, query)
        cte_columns = columns
        if cte_columns is None and isinstance(query, exp.Values):
            values_alias = query.args.get("alias")
            if isinstance(values_alias, exp.TableAlias):
                cte_columns = [column.name for column in values_alias.columns]
        if cte_columns is None:
            query_cols = getattr(query, "columns", None)
            query_private_cols = getattr(query, "_columns", None)
            if isinstance(query_cols, (list, tuple)):
                cte_columns = [str(c) for c in query_cols]
            elif isinstance(query_private_cols, (list, tuple)):
                cte_columns = [str(c) for c in query_private_cols]

        alias_node = exp.TableAlias(this=alias_identifier, columns=[exp.to_identifier(c) for c in cte_columns or ()])
        self._with_ctes[alias] = exp.CTE(this=cte_select_expression, alias=alias_node)
        self._with_ctes[alias].meta["recursive"] = recursive
        return self

    def with_(
        self: Self,
        name: str,
        query: "QueryBuilder | exp.Select | exp.SetOperation | exp.Values | str | Any",
        recursive: bool = False,
        columns: "list[str] | None" = None,
    ) -> Self:
        """Alias for with_cte for parity across builders.

        Args:
            name: The alias/name for the CTE.
            query: The CTE query expression or builder.
            recursive: Whether the CTE is recursive.
            columns: Optional list of column aliases for the CTE.

        Returns:
            Self: The current builder instance for method chaining.
        """
        return self.with_cte(name, query, recursive=recursive, columns=columns)

    def build(self, dialect: DialectType = None) -> "BuiltQuery":
        """Builds the SQL query string and parameters.

        Args:
            dialect: Optional dialect override. If provided, generates SQL for this dialect
                instead of the builder's default dialect.

        Returns:
            BuiltQuery: A dataclass containing the SQL string and parameters.
        """
        cache_config = get_cache_config()
        if not cache_config.compiled_cache_enabled or not cache_config.sql_cache_enabled:
            sql_string, target_dialect, _ = self._build_expression_sql(dialect, preserve_expression=False)
            return BuiltQuery(sql=sql_string, parameters=self._parameters.copy(), dialect=target_dialect)

        cache_key = self._cache_key(dialect_override=dialect)
        cache = get_cache()
        cached_entry = cache.get_builder(cache_key)
        if cached_entry is not None:
            entry = cast("_BuilderCacheEntry", cached_entry)
            if entry.built_sql is not None:
                return BuiltQuery(sql=entry.built_sql, parameters=self._parameters.copy(), dialect=entry.dialect)
            sql_string = self._render_entry_built_sql(entry, dialect)
            entry.built_sql = sql_string
            return BuiltQuery(sql=sql_string, parameters=self._parameters.copy(), dialect=entry.dialect)

        has_postprocessing = self._has_sql_postprocessing()
        sql_string, target_dialect, normalized_expression = self._build_expression_sql(
            dialect, preserve_expression=not has_postprocessing
        )
        if normalized_expression is not None:
            entry = _BuilderCacheEntry(
                normalized_expression,
                target_dialect,
                rendered_sql=sql_string if has_postprocessing else None,
                built_sql=sql_string,
                has_postprocessing=has_postprocessing,
            )
            cache.put_builder(cache_key, entry)
        return BuiltQuery(sql=sql_string, parameters=self._parameters.copy(), dialect=target_dialect)

    def to_sql(self, show_parameters: bool = False, dialect: DialectType = None) -> str:
        """Return SQL string with optional parameter substitution.

        Args:
            show_parameters: If True, replace parameter placeholders with actual values (for debugging).
                If False (default), return SQL with parameter placeholders. Every named
                placeholder style the builder renders is substituted (``:name``, ``%(name)s``,
                ``@name``, and ``$name``).
            dialect: Optional dialect override. If provided, generates SQL for this dialect
                instead of the builder's default dialect.

        Returns:
            SQL string with or without parameter values filled in

        Warning:
            SQL with show_parameters=True is for debugging ONLY.
            Never execute SQL with interpolated parameters directly - use parameterized queries.
        """
        safe_query = self.build(dialect=dialect)

        if not show_parameters:
            return safe_query.sql

        sql = safe_query.sql
        parameters = safe_query.parameters
        if not parameters:
            return sql

        dialect_name = safe_query.dialect if isinstance(safe_query.dialect, str) else None
        segments: list[str] = []
        cursor = 0
        for placeholder in _PLACEHOLDER_SCANNER.extract_parameters(sql, dialect=dialect_name):
            if placeholder.name is None or placeholder.name not in parameters:
                continue
            literal = self._format_display_literal(parameters[placeholder.name])
            if literal.startswith("-") and placeholder.position > 0 and sql[placeholder.position - 1] == "-":
                literal = f" {literal}"
            segments.extend((sql[cursor : placeholder.position], literal))
            cursor = placeholder.position + len(placeholder.placeholder_text)
        if not segments:
            return sql
        segments.append(sql[cursor:])
        return "".join(segments)

    def to_statement(self, config: "StatementConfig | None" = None) -> "SQL":
        """Converts the built query into a SQL statement object.

        Args:
            config: Optional SQL configuration.

        Returns:
            SQL: A SQL statement object.
        """
        cache_config = get_cache_config()
        if (
            not cache_config.compiled_cache_enabled
            or not cache_config.sql_cache_enabled
            or (config is not None and not config.enable_caching)
        ):
            return self._statement_from_cache_entry(self._create_builder_cache_entry(config), config)

        cache_key = self._cache_key(config)

        cache = get_cache()
        cached_entry = cache.get_builder(cache_key)
        if cached_entry is None:
            cache_entry = self._create_builder_cache_entry(config)
            cache.put_builder(cache_key, cache_entry)
        else:
            cache_entry = cast("_BuilderCacheEntry", cached_entry)

        return self._statement_from_cache_entry(cache_entry, config)

    def apply_filters(self, *filters: StatementFilter, config: "StatementConfig | None" = None) -> "SQL":
        """Apply statement filters to this query builder.

        Converts the builder to a SQL statement, then applies each filter's
        ``append_to_statement`` method to produce the final SQL with all
        WHERE clauses, ORDER BY, LIMIT/OFFSET, etc.

        Args:
            *filters: Statement filters.
            config: Optional SQL configuration.

        Returns:
            SQL statement with all filters applied.
        """
        sql_statement = self.to_statement(config)
        return sql_statement._apply_filters(filters)

    def set_parameters(self, parameters: dict[str, Any]) -> None:
        """Set query parameters (public API)."""
        self._parameters = parameters.copy()
        self._parameter_counter = 0
        self._parameter_name_counters.clear()
        for name in self._parameters:
            self._sync_parameter_name_counter(name)

    def generate_unique_parameter_name(self, base_name: str) -> str:
        """Generate unique parameter name (public API)."""
        return self._next_parameter_name(base_name)

    def build_static_expression(
        self,
        expression: exp.Expr | None = None,
        parameters: dict[str, Any] | None = None,
        *,
        cache_key: str | None = None,
        expression_factory: Callable[[], exp.Expr] | None = None,
        copy: bool = True,
        optimize_expression: bool | None = None,
        dialect: DialectType | None = None,
    ) -> "BuiltQuery":
        """Compile a pre-built expression with optional caching and parameters.

        Designed for hot paths that construct an AST once and reuse it with
        different parameters, avoiding repeated parse/optimize cycles.

        Args:
            expression: Pre-built sqlglot expression to render (required when cache_key is not provided).
            parameters: Optional parameter mapping to include in the result.
            cache_key: When provided, the expression will be cached under this key.
            expression_factory: Factory used to build the expression on cache miss.
            copy: Copy the expression before rendering to avoid caller mutation.
            optimize_expression: Override builder optimization toggle for this call.
            dialect: Optional dialect override for SQL generation.

        Returns:
            BuiltQuery containing SQL and parameters.
        """
        expr: exp.Expr | None = None
        target_dialect = self._build_dialect(dialect)

        if cache_key is not None:
            cache = get_cache()
            cached_expr = cache.get_expression(cache_key)
            if cached_expr is None:
                if expression_factory is None:
                    msg = "expression_factory is required when cache_key is provided"
                    self._raise_builder_error(msg)
                expr_candidate = expression_factory()
                if not is_expression(expr_candidate):
                    self._raise_invalid_expression_type(expr_candidate)
                expr_to_store = expr_candidate.copy()
                should_optimize = self.enable_optimization if optimize_expression is None else optimize_expression
                if should_optimize:
                    expr_to_store = self._optimize_expression(
                        expr_to_store, force=optimize_expression is True, dialect=target_dialect
                    )
                cache.put_expression(cache_key, expr_to_store)
                cached_expr = expr_to_store
            expr = cached_expr.copy()
        else:
            if expression is None:
                msg = "expression must be provided when cache_key is not set"
                self._raise_builder_error(msg)
            expr = expression.copy() if copy else expression
            should_optimize = self.enable_optimization if optimize_expression is None else optimize_expression
            if should_optimize:
                expr = self._optimize_expression(expr, force=optimize_expression is True, dialect=target_dialect)

        if expr is None:
            self._raise_builder_error("Static expression could not be resolved.")

        self._validate_update_from(expr, _resolve_dialect(dialect, self.dialect))
        expr = self._prepare_dialect_expression(expr, target_dialect, dialect)
        if self._folds_unquoted_to_upper(target_dialect):
            expr = self._unquote_identifiers(expr)
        identify = self._should_identify(target_dialect)
        if expr.find(exp.Lock) and target_dialect != "db2":
            register_lock_generator(target_dialect)
        register_vector_distance_generator(target_dialect)
        sql_string = expr.sql(dialect=target_dialect, pretty=True, identify=identify, copy=not copy)
        sql_string = self._postprocess_built_sql(sql_string, dialect=dialect)
        return BuiltQuery(
            sql=sql_string,
            parameters=parameters.copy() if parameters else {},
            dialect=_resolve_dialect(dialect, self.dialect),
        )

    def _init_query_builder(self, kwargs: "dict[str, Any]") -> None:
        """Consume shared builder options from kwargs and initialize QueryBuilder state."""
        dialect = kwargs.pop("dialect", None)
        schema = kwargs.pop("schema", None)
        enable_optimization = kwargs.pop("enable_optimization", True)
        optimize_joins = kwargs.pop("optimize_joins", True)
        optimize_predicates = kwargs.pop("optimize_predicates", True)
        simplify_expressions = kwargs.pop("simplify_expressions", False)

        if kwargs:
            unknown = ", ".join(sorted(kwargs.keys()))
            self._raise_builder_error(f"Unexpected QueryBuilder arguments: {unknown}")

        QueryBuilder.__init__(
            self,
            dialect=dialect,
            schema=schema,
            enable_optimization=enable_optimization,
            optimize_joins=optimize_joins,
            optimize_predicates=optimize_predicates,
            simplify_expressions=simplify_expressions,
        )

    def _initialize_expression(self) -> None:
        """Initialize the base expression. Called after __init__."""
        expr = self._create_base_expression()
        if not expr:
            self._raise_builder_error("QueryBuilder._create_base_expression must return a valid sqlglot expression.")
        self._raw_expr = expr
        self._shape_ops = None
        self._shape_valid = False

    def _materialize_expression(self) -> exp.Expr:
        """Materialize a SQLGlot expression from recorded shape operations."""
        return self._create_base_expression()

    def _materialize_for_build(self) -> exp.Expr | None:
        """Return an expression for cold-fill builds without exposing ``_raw_expr`` under ``_shape_valid = True``."""
        if self._raw_expr is not None:
            return self._raw_expr
        if self._shape_ops is not None:
            return self._materialize_expression()
        return None

    @abstractmethod
    def _create_base_expression(self) -> exp.Expr:
        """Create the base sqlglot expression for the specific query type.

        Returns:
            A new sqlglot expression appropriate for the query type.
        """

    @staticmethod
    def _raise_builder_error(message: str, cause: BaseException | None = None) -> NoReturn:
        """Helper to raise SQLBuilderError, potentially with a cause.

        Args:
            message: The error message.
            cause: The optional original exception to chain.

        Raises:
            SQLBuilderError: Always raises this exception.
        """
        raise with_cause(SQLBuilderError(message), cause) from cause

    @staticmethod
    def _raise_invalid_expression_type(expression: Any) -> NoReturn:
        """Raise error for invalid expression type.

        Args:
            expression: The invalid expression object

        Raises:
            TypeError: Always raised for type mismatch
        """
        msg = f"Expected Expression, got {type(expression)}"
        raise TypeError(msg)

    @staticmethod
    def _raise_cte_query_error(alias: str, message: str) -> NoReturn:
        """Raise error for CTE query issues.

        Args:
            alias: CTE alias name
            message: Specific error message

        Raises:
            SQLBuilderError: Always raised for CTE errors
        """
        msg = f"CTE '{alias}': {message}"
        raise SQLBuilderError(msg)

    def _prepare_expression_for_build(self, dialect: DialectType = None, *, copy: bool = True) -> exp.Expr:
        """Validate builder state and return the expression ready for optimization and rendering."""
        return self._build_final_expression(copy=copy)

    def _postprocess_built_sql(self, sql_string: str, dialect: DialectType = None) -> str:
        """Apply builder-specific post-processing to a rendered SQL string."""
        return self._strip_merge_target_quotes(sql_string)

    def _build_final_expression(self, *, copy: bool = False) -> exp.Expr:
        """Construct the current expression with attached CTEs.

        Args:
            copy: Whether to copy the underlying expression tree before
                applying transformations.

        Returns:
            Expression representing the current builder state with CTEs applied.
        """
        base_expr = self._materialize_for_build()
        if base_expr is None:
            self._raise_builder_error("QueryBuilder expression not initialized.")

        needs_copy = (copy or bool(self._with_ctes)) and base_expr is self._raw_expr
        base_expression = base_expr.copy() if needs_copy else base_expr

        if not self._with_ctes:
            return base_expression

        final_expression: exp.Expr = base_expression
        existing_with = final_expression.args.get("with_")
        if existing_with is None:
            final_expression.set("with_", exp.With(expressions=[cte.copy() for cte in self._with_ctes.values()]))
        else:
            for cte_node in self._with_ctes.values():
                if cte_node not in existing_with.expressions:
                    existing_with.append("expressions", cte_node.copy())

        if any(cte.meta.get("recursive") for cte in self._with_ctes.values()):
            final_expression.args["with_"].set("recursive", True)
        return final_expression

    def _build_expression_sql(
        self, dialect: DialectType = None, *, preserve_expression: bool = False
    ) -> tuple[str, str | None, exp.Expr | None]:
        """Prepare, optimize, validate, and render SQL for ``build()``."""
        final_expression = self._prepare_expression_for_build(dialect=dialect, copy=True)
        target_dialect = self._build_dialect(dialect)
        self._validate_update_from(final_expression, _resolve_dialect(dialect, self.dialect))

        if self.enable_optimization and isinstance(final_expression, exp.Expr):
            try:
                final_expression = self._optimize_expression(final_expression, dialect=target_dialect)
            except RecursionError as e:
                self._raise_builder_error(f"Error generating SQL from expression: {e!s}", e)

        final_expression = self._prepare_dialect_expression(final_expression, target_dialect, dialect)
        if isinstance(final_expression, exp.Expr):
            validate_placeholder_names(final_expression)

        normalized_expression: exp.Expr | None = None
        try:
            if isinstance(final_expression, exp.Expr):
                normalized_expression = (
                    self._unquote_identifiers(final_expression)
                    if self._folds_unquoted_to_upper(target_dialect)
                    else final_expression
                )
                identify = self._should_identify(target_dialect)
                if target_dialect != "db2" and normalized_expression.find(exp.Lock):
                    register_lock_generator(target_dialect)
                register_vector_distance_generator(target_dialect)
                sql_string = normalized_expression.sql(
                    dialect=target_dialect, pretty=True, identify=identify, copy=preserve_expression
                )
                sql_string = self._postprocess_built_sql(sql_string, dialect=dialect)
            else:
                sql_string = str(final_expression)
        except Exception as e:
            err_msg = f"Error generating SQL from expression: {e!s}"
            self._raise_builder_error(err_msg, e)

        return sql_string, target_dialect, normalized_expression

    def _render_entry_built_sql(self, entry: "_BuilderCacheEntry", dialect: DialectType = None) -> str:
        """Render and postprocess ``built_sql`` from a cached expression entry without mutating it."""
        target_dialect = (
            entry.dialect
            if entry.dialect is None or isinstance(entry.dialect, str)
            else _normalize_dialect(entry.dialect)
        )
        expr_copy = entry.expression.copy()
        validate_placeholder_names(expr_copy)
        try:
            identify = self._should_identify(target_dialect)
            if target_dialect != "db2" and expr_copy.find(exp.Lock):
                register_lock_generator(target_dialect)
            register_vector_distance_generator(target_dialect)
            sql_string = expr_copy.sql(dialect=target_dialect, pretty=True, identify=identify, copy=False)
            return self._postprocess_built_sql(sql_string, dialect=dialect)
        except Exception as e:
            err_msg = f"Error generating SQL from expression: {e!s}"
            self._raise_builder_error(err_msg, e)

    def _spawn_like_self(self: Self) -> Self:
        """Create a new builder instance with matching configuration."""
        return type(self)(
            dialect=self.dialect,
            schema=self.schema,
            enable_optimization=self.enable_optimization,
            optimize_joins=self.optimize_joins,
            optimize_predicates=self.optimize_predicates,
            simplify_expressions=self.simplify_expressions,
        )

    def _embed_subquery(self, subquery: Any, alias_hint: str = "subquery") -> exp.Expr:
        """Extract an AST expression from a subquery builder and merge its parameters without collision."""
        subquery_expression: exp.Expr
        parameters: dict[str, Any] = dict(getattr(subquery, "parameters", None) or {})
        if isinstance(subquery, QueryBuilder):
            subquery_expression = subquery._prepare_expression_for_build(copy=True)
        elif hasattr(subquery, "_build_final_expression"):
            subquery_expression = subquery._build_final_expression(copy=True)
        elif hasattr(subquery, "get_expression") and subquery.get_expression() is not None:
            subquery_expression = subquery.get_expression().copy()
        else:
            built = subquery.build() if hasattr(subquery, "build") else subquery
            sql_text = built.sql if isinstance(built, BuiltQuery) else str(built)
            if isinstance(built, BuiltQuery) and not parameters:
                parameters = dict(built.parameters)
            subquery_expression = exp.maybe_parse(sql_text, dialect=self.dialect_name) or exp.convert(sql_text)

        if parameters:
            param_mapping = self._merge_parameter_dict(parameters)
            if param_mapping:
                subquery_expression = self._update_placeholders(subquery_expression, param_mapping)
        return subquery_expression

    def _resolve_cte_query(
        self, alias: str, query: "QueryBuilder | exp.Select | exp.SetOperation | exp.Values | str | Any"
    ) -> exp.Expr:
        """Resolve a CTE query into a Select or Values expression with merged parameters."""
        if isinstance(query, QueryBuilder):
            query_expr = query._build_final_expression(copy=True)
            if query_expr is None:
                self._raise_cte_query_error(alias, "query builder has no expression")
            if not isinstance(query_expr, (exp.Select, exp.SetOperation, exp.Values)):
                self._raise_cte_query_error(
                    alias, f"expression must be a Select or Values, got {type(query_expr).__name__}"
                )
            cte_select_expression: exp.Expr = query_expr
            if isinstance(cte_select_expression, exp.Values) and cte_select_expression.args.get("alias"):
                cte_select_expression.set("alias", None)
            param_mapping = self._merge_cte_parameters(alias, query.parameters)
            if param_mapping:
                cte_select_expression = self._update_placeholders(cte_select_expression, param_mapping)
            return cte_select_expression

        if hasattr(query, "get_expression"):
            raw_query = cast("Any", query)
            has_build_final = hasattr(raw_query, "_build_final_expression")
            raw_query_expr = (
                raw_query._build_final_expression(copy=True) if has_build_final else raw_query.get_expression()
            )
            if raw_query_expr is None:
                self._raise_cte_query_error(alias, "query builder has no expression")
            if not isinstance(raw_query_expr, (exp.Select, exp.SetOperation, exp.Values)):
                self._raise_cte_query_error(
                    alias, f"expression must be a Select or Values, got {type(raw_query_expr).__name__}"
                )
            cte_duck_expression: exp.Expr = raw_query_expr if has_build_final else raw_query_expr.copy()
            if isinstance(cte_duck_expression, exp.Values) and cte_duck_expression.args.get("alias"):
                cte_duck_expression.set("alias", None)
            if hasattr(raw_query, "parameters"):
                param_mapping = self._merge_cte_parameters(alias, raw_query.parameters)
                if param_mapping:
                    cte_duck_expression = self._update_placeholders(cte_duck_expression, param_mapping)
            return cte_duck_expression

        if isinstance(query, str):
            try:
                parsed_expression = sqlglot.parse_one(query, read=self.dialect_name)
            except SQLGlotParseError as e:  # pragma: no cover
                self._raise_builder_error(f"Failed to parse CTE query: {e!s}", e)
            if not isinstance(parsed_expression, (exp.Select, exp.SetOperation, exp.Values)):
                self._raise_cte_query_error(
                    alias, f"query string must parse to SELECT or VALUES, got {type(parsed_expression).__name__}"
                )
            return parsed_expression

        if isinstance(query, (exp.Select, exp.SetOperation, exp.Values)):
            cte_expression = query.copy()
            if isinstance(cte_expression, exp.Values):
                cte_expression.set("alias", None)
            return cte_expression

        self._raise_cte_query_error(alias, f"invalid query type: {type(query).__name__}")
        msg = "Unreachable"
        raise AssertionError(msg)

    def _format_display_literal(self, value: Any) -> str:
        """Render a bound value as display text for ``to_sql(show_parameters=True)``."""
        if isinstance(value, str):
            escaped = value.replace("'", "''")
            return f"'{escaped}'"
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        return str(value)

    def _add_parameter(self, value: Any, context: str | None = None) -> str:
        """Adds a parameter to the query and returns its placeholder name.

        Args:
            value: The value of the parameter.
            context: Optional context hint for parameter naming

        Returns:
            str: The placeholder name for the parameter.
        """
        base_name = f"{sanitize_parameter_name(context)}_param" if context else "param"
        prefix = f"{base_name}_"
        while True:
            self._parameter_counter += 1
            param_name = f"{prefix}{self._parameter_counter}"
            if param_name not in self._parameters:
                break

        self._parameters[param_name] = value
        counter = self._parameter_counter
        prev = self._parameter_name_counters.get(base_name, 0)
        if counter > prev:
            self._parameter_name_counters[base_name] = counter
        return param_name

    def _parameterize_expression(self, expression: exp.Expr) -> exp.Expr:
        """Replace literal values in an expression with bound parameters.

        This method traverses a SQLGlot expression tree and replaces literal
        values with parameter placeholders, adding the values to the builder's
        parameter collection.

        Args:
            expression: The SQLGlot expression to parameterize

        Returns:
            A new expression with literals replaced by parameter placeholders
        """
        return expression.transform(_ExpressionParameterizer(self), copy=True)

    def _resolve_cte_alias(self, cte: exp.CTE) -> str:
        alias_name = cte.alias_or_name
        if not alias_name:
            self._raise_builder_error("CTE alias is required.")
        return str(alias_name)

    def _update_parameter_counter(self, name: str) -> None:
        match = PARAMETER_INDEX_PATTERN.match(name)
        if not match:
            return
        index = int(match.group("index"))
        self._parameter_counter = max(self._parameter_counter, index)

    def _sync_parameter_name_counter(self, name: str) -> None:
        self._update_parameter_counter(name)
        suffix_match = _PARAMETER_SUFFIX_PATTERN.match(name)
        if suffix_match:
            base_name = suffix_match.group("base")
            index = int(suffix_match.group("index"))
            self._parameter_name_counters[base_name] = max(self._parameter_name_counters.get(base_name, 0), index)
        else:
            self._parameter_name_counters.setdefault(name, 0)

    def _merge_subquery_fragments(self, expression: exp.Expr) -> exp.Expr:
        """Merge parameters carried by ``sql.exists_`` / ``sql.in_`` / ``sql.any_`` / ``sql.all_`` fragments.

        Fragments built from parameterized subquery builders carry their parameters in
        ``SUBQUERY_PARAMETERS_META_KEY`` metadata. The expression is copied before
        placeholders are renamed, so one fragment can be reused across builders. The
        tree is only scanned once any fragment has been created in the process.

        Args:
            expression: Condition expression about to be attached to this builder.

        Returns:
            The expression with fragment parameters merged into this builder.
        """
        if not _SUBQUERY_FRAGMENTS_ISSUED:
            return expression
        has_carriers = False
        for node in expression.walk():
            if isinstance(node, exp.In) and isinstance(node.this, exp.Var) and not node.this.name:
                self._raise_builder_error(
                    "sql.in_() returns an IN fragment without a left operand; use .where_in(column, subquery) instead."
                )
            if node.meta_get(SUBQUERY_PARAMETERS_META_KEY) is not None:
                has_carriers = True
        if not has_carriers:
            return expression

        merged = expression.copy()
        for node in list(merged.walk()):
            parameters = node.meta_get(SUBQUERY_PARAMETERS_META_KEY)
            if parameters is None:
                continue
            del node.meta[SUBQUERY_PARAMETERS_META_KEY]
            param_mapping = self._merge_parameter_dict(parameters)
            if param_mapping:
                updated = self._update_placeholders(node, param_mapping)
                if updated is not node:
                    if node is merged:
                        merged = updated
                    else:
                        node.replace(updated)
        return merged

    def _merge_parameter_dict(self, parameters: "Mapping[str, Any]") -> dict[str, str]:
        """Merge parameter bindings into this builder without overwriting existing keys."""
        param_mapping: dict[str, str] = {}
        for old_name, value in parameters.items():
            target_name = (
                self._next_parameter_name(old_name)
                if old_name in self._parameters or not is_valid_parameter_name(old_name)
                else old_name
            )
            _, actual_name = self.add_parameter(value, name=target_name)
            if actual_name != old_name:
                param_mapping[old_name] = actual_name
        return param_mapping

    def _bind_unique_parameter(self, value: Any, base_name: str) -> str:
        """Bind a value under a unique sanitized parameter name without redundant regex checks.

        Args:
            value: Parameter value to bind.
            base_name: Seed for parameter naming.

        Returns:
            The unique bound parameter name.
        """
        param_name = self._next_parameter_name(base_name)
        self._parameters[param_name] = value
        return param_name

    def _next_parameter_name(self, base_name: str) -> str:
        """Generate unique parameter name when collision occurs.

        Args:
            base_name: The desired base name for the parameter

        Returns:
            A unique parameter name that doesn't exist in current parameters
        """
        base_name = sanitize_parameter_name(base_name)
        current_index = self._parameter_name_counters.get(base_name, 0)

        if base_name not in self._parameters:
            self._parameter_name_counters[base_name] = current_index
            return base_name

        next_index = current_index + 1
        candidate = f"{base_name}_{next_index}"

        while candidate in self._parameters:
            next_index += 1
            if next_index > MAX_PARAMETER_COLLISION_ATTEMPTS:
                return f"{base_name}_{uuid4().hex[:8]}"
            candidate = f"{base_name}_{next_index}"

        self._parameter_name_counters[base_name] = next_index
        return candidate

    def _merge_cte_parameters(self, cte_name: str, parameters: dict[str, Any]) -> dict[str, str]:
        """Merge CTE parameters with unique naming to prevent collisions.

        Args:
            cte_name: The name of the CTE for parameter prefixing
            parameters: The CTE's parameter dictionary

        Returns:
            Mapping of old parameter names to new unique names
        """
        param_mapping = {}
        prefix = _NON_IDENTIFIER_PATTERN.sub("_", cte_name).strip("_") or "subquery"
        for old_name, value in parameters.items():
            new_name = self._next_parameter_name(f"{prefix}_{old_name}")
            param_mapping[old_name] = new_name
            self.add_parameter(value, name=new_name)
        return param_mapping

    def _update_placeholders(self, expression: exp.Expr, param_mapping: dict[str, str]) -> exp.Expr:
        """Update parameter placeholders in expression to use new names.

        Args:
            expression: The SQLGlot expression to update
            param_mapping: Mapping of old parameter names to new names

        Returns:
            Updated expression with new placeholder names
        """
        return expression.transform(_PlaceholderReplacer(param_mapping), copy=False)

    def _extra_cache_key_state(self) -> Any:
        """Return builder-specific hashable state not captured by the base AST."""
        return None

    def _schema_cache_key(self) -> Any:
        """Return a hashable representation of ``self.schema`` for structural cache keys."""
        if self.schema is None:
            return None
        return _freeze_cache_value(self.schema)

    def _cte_cache_key(self, dialect: str | None) -> tuple[Any, ...]:
        """Hash attached CTEs structurally without copying their AST trees."""
        return tuple(
            (
                alias,
                bool(cte.meta.get("recursive")),
                _expression_cache_fingerprint(cte, parameter_signature=(), dialect=dialect, schema=None, settings=None),
            )
            for alias, cte in self._with_ctes.items()
        )

    def _cache_key(
        self, config: "StatementConfig | None" = None, *, dialect_override: "DialectType | None" = None
    ) -> str | tuple[Any, ...]:
        """Generate cache key based on builder state and configuration.

        Args:
            config: Optional SQL configuration that affects the generated SQL.
            dialect_override: Optional explicit dialect override (e.g., from ``build(dialect=...)``).

        Returns:
            A unique hashable cache key representing the builder state and configuration.
        """
        effective_override = (
            dialect_override
            if dialect_override is not None
            else (config.dialect if config is not None and config.dialect is not None else None)
        )
        dialect = self._build_dialect(effective_override)
        extra_state = self._extra_cache_key_state()
        if self._shape_valid and self._shape_ops is not None and not self._with_ctes and extra_state is None:
            return (
                "shape",
                type(self).__name__,
                tuple(self._shape_ops),
                tuple(self._parameters),
                dialect,
                self._schema_cache_key(),
                self.enable_optimization,
                self.optimize_joins,
                self.optimize_predicates,
                self.simplify_expressions,
            )

        settings: dict[str, Any] = {
            "enable_optimization": self.enable_optimization,
            "optimize_joins": self.optimize_joins,
            "optimize_predicates": self.optimize_predicates,
            "simplify_expressions": self.simplify_expressions,
        }
        raw_dialect = _resolve_dialect(effective_override, self.dialect)
        if self._with_ctes:
            base_expr = self._materialize_for_build()
            if base_expr is not None:
                if (
                    isinstance(raw_dialect, str)
                    and raw_dialect.lower() == "mariadb"
                    and (base_expr.find(exp.Lock) or any(cte.find(exp.Lock) for cte in self._with_ctes.values()))
                ):
                    settings["source_dialect"] = "mariadb"
                fingerprint = _expression_cache_fingerprint(
                    base_expr,
                    parameter_signature=tuple(self._parameters),
                    dialect=dialect,
                    schema=self.schema,
                    settings=settings,
                )
                return ("builder", fingerprint, extra_state, self._cte_cache_key(dialect))

        final_expression = self._prepare_expression_for_build(dialect=effective_override, copy=False)
        if isinstance(raw_dialect, str) and raw_dialect.lower() == "mariadb" and final_expression.find(exp.Lock):
            settings["source_dialect"] = "mariadb"
        fingerprint = _expression_cache_fingerprint(
            final_expression,
            parameter_signature=tuple(self._parameters),
            dialect=dialect,
            schema=self.schema,
            settings=settings,
        )
        return ("builder", fingerprint, extra_state)

    def _has_sql_postprocessing(self) -> bool:
        return False

    def _build_dialect(self, dialect: DialectType = None) -> str | None:
        return _normalize_dialect(dialect or self.dialect)

    def _validate_dialect_lock(self, lock: exp.Lock, dialect: str, config: DialectConfig) -> None:
        """Reject lock options the target dialect cannot express."""
        if dialect in {"spanner", "spangres"} and (
            not lock.args.get("update") or lock.args.get("wait") is not None or lock.expressions or lock.args.get("key")
        ):
            self._raise_builder_error(f"Dialect '{dialect}' supports only plain FOR UPDATE without lock modifiers.")
        if lock.args.get("key") and dialect != "postgres":
            self._raise_builder_error(f"Dialect '{dialect}' does not support PostgreSQL key lock modes.")
        if dialect == "oracle" and not lock.args.get("update"):
            self._raise_builder_error("Dialect 'oracle' does not support FOR SHARE.")
        if dialect not in {"spanner", "spangres"} and config.get_feature_flag("supports_for_update") is False:
            self._raise_builder_error(f"Dialect '{dialect}' does not support FOR UPDATE / row locking.")
        if lock.args.get("wait") is False and config.get_feature_flag("supports_skip_locked") is False:
            self._raise_builder_error(f"Dialect '{dialect}' does not support SKIP LOCKED.")
        if dialect == "db2":
            wait = lock.args.get("wait")
            if wait is True or isinstance(wait, exp.Literal):
                self._raise_builder_error(
                    "Dialect 'db2' does not support NOWAIT or WAIT; set CURRENT LOCK TIMEOUT on the session."
                )
            if lock.expressions:
                self._raise_builder_error("Dialect 'db2' does not support FOR UPDATE OF table targets.")

    def _prepare_dialect_expression(
        self, expression: exp.Expr, dialect: str | None, source_dialect: DialectType = None
    ) -> exp.Expr:
        """Validate and translate a copy so builds never mutate the builder AST."""
        if dialect is None:
            return expression
        if dialect == "tsql":
            expression = QueryBuilder._rewrite_tsql_aliased_target(QueryBuilder._qualify_tsql_output(expression))
        try:
            config = get_dialect_config("spanner" if dialect == "spangres" else dialect)
        except ValueError:
            return expression
        if str(source_dialect or self.dialect).lower() == "mariadb" and expression.find(exp.Lock):
            expression = expression.copy()
            for lock in expression.find_all(exp.Lock):
                if lock.expressions:
                    self._raise_builder_error("MariaDB locking clauses do not support OF targets.")
                if not lock.args.get("update"):
                    lock.set("sqlspec_share_mode", True)
        for lock in expression.find_all(exp.Lock):
            self._validate_dialect_lock(lock, dialect, config)
        if dialect == "spangres":
            self._validate_spangres_conflicts(expression)
        if config.get_feature_flag("supports_on_conflict") is not False or not expression.find(exp.OnConflict):
            return expression
        if dialect != "mysql":
            self._raise_builder_error(f"Dialect '{dialect}' does not support ON CONFLICT; use sql.merge() instead.")
        expression = expression.copy()
        for conflict in expression.find_all(exp.OnConflict):
            if conflict.args.get("duplicate"):
                continue
            if any(conflict.args.get(key) for key in ("where", "index_predicate", "constraint")):
                self._raise_builder_error("MySQL cannot preserve ON CONFLICT predicates or named constraints.")
            assignments = conflict.args.get("expressions")
            if str(conflict.args.get("action", "")).upper() == "DO NOTHING":
                keys = conflict.args.get("conflict_keys")
                insert = conflict.find_ancestor(exp.Insert)
                schema = insert.this if insert is not None else None
                columns = keys or (schema.expressions if isinstance(schema, exp.Schema) else None)
                if not columns:
                    self._raise_builder_error("MySQL DO NOTHING requires a conflict column or explicit insert columns.")
                column = exp.column(columns[0].name, copy=False)
                assignments = [exp.EQ(this=column, expression=column.copy())]
            elif not assignments:
                self._raise_builder_error("ON CONFLICT DO UPDATE requires at least one assignment.")
            for assignment in assignments:
                for column in list(assignment.find_all(exp.Column)):
                    if column.table.lower() == "excluded":
                        column.replace(exp.Anonymous(this="VALUES", expressions=[exp.column(column.name, copy=False)]))
            conflict.replace(exp.OnConflict(duplicate=True, action=exp.var("UPDATE"), expressions=assignments))
        return expression

    def _validate_spangres_conflicts(self, expression: exp.Expr) -> None:
        """Check PostgreSQL-mode Spanner upsert restrictions visible in the AST."""
        for conflict in expression.find_all(exp.OnConflict):
            if any(conflict.args.get(key) for key in ("where", "index_predicate", "constraint", "duplicate")):
                self._raise_builder_error("Spanner PostgreSQL does not support these ON CONFLICT modifiers.")
            assignments = conflict.args.get("expressions") or []
            if assignments:
                insert = conflict.find_ancestor(exp.Insert)
                schema = insert.this if insert is not None else None
                assigned_columns = set()
                for assignment in assignments:
                    value = assignment.expression
                    if (
                        not isinstance(value, exp.Column)
                        or value.table.lower() != "excluded"
                        or value.name != assignment.this.name
                    ):
                        self._raise_builder_error("Spanner PostgreSQL conflict updates require excluded column values.")
                    assigned_columns.add(assignment.this.name)
                if isinstance(schema, exp.Schema) and assigned_columns != {
                    column.name for column in schema.expressions
                }:
                    self._raise_builder_error("Spanner PostgreSQL conflict updates must assign every inserted column.")

    def _optimize_expression(
        self, expression: exp.Expr, *, force: bool = False, dialect: DialectType = None
    ) -> exp.Expr:
        """Apply SQLGlot optimizations to the expression.

        The ``ON CONFLICT`` / ``ON DUPLICATE KEY UPDATE`` clause of an INSERT only receives
        identifier normalization and quoting, so each ``SET`` assignment keeps its target
        column on the left.

        Args:
            expression: The expression to optimize
            force: Optimize even when the builder-level toggle is disabled.
            dialect: Optional dialect override for optimization rules.

        Returns:
            The optimized expression
        """
        if not force and not self.enable_optimization:
            return expression

        if not self.optimize_joins and not self.optimize_predicates and not self.simplify_expressions:
            return expression

        target_dialect = _normalize_dialect(dialect) if dialect is not None else self.dialect_name
        optimizer_dialect = None if target_dialect in {"oracle", "db2", "snowflake"} else target_dialect

        conflict = expression.args.get("conflict") if isinstance(expression, exp.Insert) else None
        if isinstance(conflict, exp.OnConflict):
            return self._optimize_insert_with_conflict(expression, conflict, force=force, dialect=optimizer_dialect)

        optimizer_settings = {
            "optimize_joins": self.optimize_joins,
            "pushdown_predicates": self.optimize_predicates,
            "simplify_expressions": self.simplify_expressions,
        }

        cache_key = hash_optimized_expression(
            expression, dialect=optimizer_dialect, schema=self.schema, optimizer_settings=optimizer_settings
        )

        cache = get_cache()
        cached_optimized = cache.get_optimized(cache_key)
        if cached_optimized is not None:
            return cast("exp.Expr", cached_optimized).copy()

        if any(isinstance(cte.this, exp.Values) and cte.alias_column_names for cte in expression.find_all(exp.CTE)):
            return expression

        from sqlglot import optimizer as sqlglot_optimizer
        from sqlglot.optimizer import RULES
        from sqlglot.optimizer.eliminate_ctes import eliminate_ctes as _eliminate_ctes_rule
        from sqlglot.optimizer.merge_subqueries import merge_subqueries as _merge_subqueries_rule
        from sqlglot.optimizer.optimize_joins import optimize_joins as _optimize_joins_rule
        from sqlglot.optimizer.pushdown_predicates import pushdown_predicates as _pushdown_predicates_rule
        from sqlglot.optimizer.pushdown_projections import pushdown_projections as _pushdown_projections_rule
        from sqlglot.optimizer.simplify import simplify as _simplify_rule

        excluded_rules = set()
        if not self.optimize_joins:
            excluded_rules.add(_optimize_joins_rule)
        if not self.optimize_predicates:
            excluded_rules.add(_pushdown_predicates_rule)
        if not self.simplify_expressions:
            excluded_rules.add(_simplify_rule)
        if expression.args.get("with_") is not None or self._with_ctes:
            excluded_rules.add(_eliminate_ctes_rule)
            excluded_rules.add(_merge_subqueries_rule)
            excluded_rules.add(_pushdown_projections_rule)
        elif self.schema is None and (
            (isinstance(expression, exp.Select) and expression.is_star) or expression.find(exp.Star) is not None
        ):
            excluded_rules.add(_pushdown_projections_rule)

        pushdown_rule = (
            _pushdown_predicates_rule if self.simplify_expressions else _pushdown_predicates_without_simplify
        )
        rules = (
            RULES
            if not excluded_rules
            else tuple(
                (pushdown_rule if rule is _pushdown_predicates_rule else rule)
                for rule in RULES
                if rule not in excluded_rules
            )
        )
        rule_sets = [rules]
        if _pushdown_projections_rule not in excluded_rules:
            rule_sets.append(tuple(rule for rule in rules if rule is not _pushdown_projections_rule))

        schema: Any = (
            cast("dict[str, object]", self.schema)
            if self.schema is not None
            else QueryBuilder._infer_single_table_schema(expression, dialect=optimizer_dialect)
        )
        for rule_set in rule_sets:
            try:
                optimized = sqlglot_optimizer.optimize(
                    expression, schema=schema, dialect=optimizer_dialect, rules=rule_set
                )
                cache.put_optimized(cache_key, optimized.copy())
            except SQLGlotOptimizeError:
                continue
            except Exception:
                break
            return optimized
        logger.debug("Expression optimization failed, using original expression")
        return expression

    def _optimize_insert_with_conflict(
        self, expression: exp.Expr, conflict: exp.OnConflict, *, force: bool, dialect: str | None = None
    ) -> exp.Expr:
        """Optimize an INSERT without its conflict clause, then attach the clause with quoted identifiers.

        Args:
            expression: The INSERT expression owning ``conflict``.
            conflict: The INSERT's ``ON CONFLICT`` / ``ON DUPLICATE KEY UPDATE`` clause.
            force: Optimize even when the builder-level toggle is disabled.
            dialect: Optional normalized dialect name for identifier normalization.

        Returns:
            The optimized INSERT with the normalized and quoted conflict clause, or the
            original INSERT with its clause unchanged when optimization fails.
        """
        expression.set("conflict", None)
        try:
            optimized = self._optimize_expression(expression, force=force, dialect=dialect)
        finally:
            expression.set("conflict", conflict)
        if optimized is expression:
            return expression

        from sqlglot.optimizer.normalize_identifiers import normalize_identifiers as _normalize_identifiers_rule
        from sqlglot.optimizer.qualify_columns import quote_identifiers as _quote_identifiers_rule

        quoted_conflict = _quote_identifiers_rule(
            _normalize_identifiers_rule(conflict.copy(), dialect=dialect), dialect=dialect
        )
        optimized.set("conflict", quoted_conflict)
        return optimized

    def _validate_update_from(self, expression: exp.Expr, dialect: DialectType) -> None:
        if not dialect or not any(node.args.get("from_") is not None for node in expression.find_all(exp.Update)):
            return

        if isinstance(dialect, str):
            dialect_name = dialect.lower()
        elif isinstance(dialect, type):
            dialect_name = dialect.__name__.lower()
        else:
            dialect_name = type(dialect).__name__.lower()
        try:
            config = get_dialect_config("spanner" if dialect_name == "spangres" else dialect_name)
        except ValueError:
            return
        if not config.feature_flags.get("supports_update_from", True):
            msg = (
                f"Dialect '{dialect_name}' does not support UPDATE ... FROM clauses. "
                "Consider using MERGE or a JOIN-based UPDATE instead."
            )
            raise SQLBuilderError(msg)

    def _create_builder_cache_entry(self, config: "StatementConfig | None") -> "_BuilderCacheEntry":
        dialect_override = config.dialect if config is not None else None
        resolved_dialect = self._build_dialect(dialect_override)
        statement_expression = self._prepare_expression_for_build(dialect=dialect_override, copy=True)
        self._validate_update_from(statement_expression, _resolve_dialect(dialect_override, self.dialect))

        if self.enable_optimization and isinstance(statement_expression, exp.Expr):
            statement_expression = self._optimize_expression(statement_expression, dialect=resolved_dialect)

        statement_expression = self._prepare_dialect_expression(
            statement_expression, resolved_dialect, dialect_override
        )

        if resolved_dialect != "db2" and statement_expression.find(exp.Lock):
            register_lock_generator(resolved_dialect)
        register_vector_distance_generator(resolved_dialect)
        if self._folds_unquoted_to_upper(resolved_dialect):
            statement_expression = self._unquote_identifiers(statement_expression)
        has_postprocessing = self._has_sql_postprocessing()
        if has_postprocessing:
            validate_placeholder_names(statement_expression)
            identify = self._should_identify(resolved_dialect)
            raw_sql = statement_expression.sql(dialect=resolved_dialect, pretty=True, identify=identify, copy=False)
            rendered_sql = self._postprocess_built_sql(raw_sql, dialect=resolved_dialect)
            return _BuilderCacheEntry(
                statement_expression,
                resolved_dialect,
                rendered_sql=rendered_sql,
                built_sql=rendered_sql,
                has_postprocessing=True,
            )
        return _BuilderCacheEntry(statement_expression, resolved_dialect)

    def _statement_from_cache_entry(self, cache_entry: "_BuilderCacheEntry", config: "StatementConfig | None") -> "SQL":
        """Build a SQL statement from a cached builder entry without re-rendering on warm hits.

        Lazily renders ``cache_entry.rendered_sql`` once on first statement creation using a
        defensive copy so dialect generator transforms (such as T-SQL LIMIT-to-TOP rewrites)
        cannot mutate ``cache_entry.expression`` in place. Attaches the shared expression with
        copy-on-write ownership so ``SQL.raw_expression`` remains isolated on mutation.
        """
        rendered_sql = cache_entry.rendered_sql
        if rendered_sql is None:
            dialect_str = str(cache_entry.dialect) if cache_entry.dialect else None
            identify = self._should_identify(cache_entry.dialect)
            rendered_sql = cache_entry.expression.sql(dialect=dialect_str, identify=identify, copy=True)
            cache_entry.rendered_sql = rendered_sql

        attach_shared_expr = not cache_entry.has_postprocessing

        statement_config = config
        if statement_config is not None and statement_config.dialect != cache_entry.dialect:
            statement_config = statement_config.replace(dialect=cache_entry.dialect)
        if statement_config is None:
            statement_config = QueryBuilder._get_default_statement_config(cache_entry.dialect)

        statement = SQL(rendered_sql, statement_config=statement_config)
        if attach_shared_expr:
            statement._raw_expression = cache_entry.expression
            statement._raw_expression_is_shared = True
        if self._parameters:
            if type(self._parameters) is dict:
                statement._named_parameters.update(self._parameters)
            else:
                kwargs, parameters = self._statement_parameters(self._parameters.copy())
                if kwargs:
                    statement._named_parameters.update(kwargs)
                elif parameters:
                    statement = SQL(rendered_sql, *parameters, statement_config=statement_config)
                    if attach_shared_expr:
                        statement._raw_expression = cache_entry.expression
                        statement._raw_expression_is_shared = True
        return statement

    def _statement_parameters(self, raw_parameters: Any) -> "tuple[dict[str, Any] | None, tuple[Any, ...] | None]":
        """Extract parameters for SQL statement creation.

        Args:
            raw_parameters: Raw parameter data from BuiltQuery

        Returns:
            Tuple of (kwargs, parameters) for SQL statement construction
        """
        if isinstance(raw_parameters, dict):
            return raw_parameters, None

        if isinstance(raw_parameters, tuple):
            return None, raw_parameters

        if raw_parameters:
            return None, tuple(raw_parameters)

        return None, None

    def _folds_unquoted_to_upper(self, dialect: "DialectType | str | None") -> bool:
        """Check if the target dialect folds unquoted identifiers to uppercase."""
        if dialect is None:
            return False
        return str(dialect).lower() in _UPPER_FOLDING_DIALECTS

    def _unquote_identifiers(self, expression: exp.Expr) -> exp.Expr:
        """Remove generated quoting while preserving explicit table identifiers.

        Upper-folding dialects resolve quoted lowercase names case-sensitively, so quoting is
        removed to keep lookups aligned with how unquoted DDL created the objects.
        """
        return expression.transform(QueryBuilder._unquote_identifier, copy=False)

    def _strip_merge_target_quotes(self, sql_string: str) -> str:
        if sql_string.startswith('MERGE INTO "') and not self._merge_target_quoted:
            end_quote = sql_string.find('"', len('MERGE INTO "'))
            if end_quote > 0:
                table_name = sql_string[len('MERGE INTO "') : end_quote]
                remainder = sql_string[end_quote + 1 :]
                if _UNQUOTED_IDENTIFIER_PATTERN.fullmatch(table_name) and remainder[:1] not in {'"', "."}:
                    return f"MERGE INTO {table_name}{remainder}"
        return sql_string

    def _should_identify(self, dialect: "DialectType | str | None") -> bool:
        """Determine whether to quote identifiers for the given dialect."""
        if dialect is None:
            return True
        return str(dialect).lower() not in _UPPER_FOLDING_DIALECTS

    @staticmethod
    def _get_default_statement_config(dialect: "DialectType | None") -> StatementConfig:
        """Return a cached default QMARK StatementConfig for ``dialect``."""
        global _DEFAULT_STATEMENT_CONFIG_CACHE

        if dialect is None or isinstance(dialect, str):
            cached = _DEFAULT_STATEMENT_CONFIG_CACHE.get(dialect)
            if cached is not None:
                return cached
            with _DEFAULT_STATEMENT_CONFIG_CACHE_LOCK:
                cached = _DEFAULT_STATEMENT_CONFIG_CACHE.get(dialect)
                if cached is not None:
                    return cached
                config = StatementConfig(parameter_config=_DEFAULT_QMARK_PARAM_CONFIG, dialect=dialect)
                updated = (
                    {}
                    if len(_DEFAULT_STATEMENT_CONFIG_CACHE) >= _DEFAULT_STATEMENT_CONFIG_CACHE_LIMIT
                    else dict(_DEFAULT_STATEMENT_CONFIG_CACHE)
                )
                updated[dialect] = config
                _DEFAULT_STATEMENT_CONFIG_CACHE = updated
                return config
        return StatementConfig(parameter_config=_DEFAULT_QMARK_PARAM_CONFIG, dialect=dialect)

    @staticmethod
    def _infer_single_table_schema(expression: exp.Expr, dialect: DialectType = None) -> "MappingSchema | None":
        """Synthesize a lightweight MappingSchema for single-table scopes when no schema is provided."""
        from sqlglot.optimizer.scope import build_scope
        from sqlglot.schema import MappingSchema

        try:
            root = build_scope(expression)
            if root is None:
                return None
            inferred: dict[str, Any] = {}
            visible: dict[str, Any] = {}
            for scope in root.traverse():
                if len(scope.selected_sources) != 1 or scope.lateral_sources:
                    continue
                alias_name, (_, source) = next(iter(scope.selected_sources.items()))
                if not isinstance(source, exp.Table) or not source.name:
                    continue
                select_aliases = {
                    s.alias
                    for s in (scope.expression.selects if isinstance(scope.expression, exp.Select) else ())
                    if isinstance(s, exp.Alias)
                    and s.alias
                    and not (isinstance(s.this, exp.Column) and s.this.name == s.alias)
                }
                cols = {
                    col.name: "UNKNOWN"
                    for col in scope.columns
                    if col.name
                    and col.name != "*"
                    and (col.table in {alias_name, source.name} or (not col.table and col.name not in select_aliases))
                }
                if not cols:
                    continue
                parts = [p.name for p in source.parts]
                target = inferred
                vis_target = visible
                for part in parts[:-1]:
                    target = target.setdefault(part, {})
                    vis_target = vis_target.setdefault(part, {})
                leaf = parts[-1]
                existing = target.get(leaf)
                if isinstance(existing, dict):
                    existing.update(cols)
                else:
                    target[leaf] = cols
                vis_target[leaf] = []
            if not inferred:
                return None
            return MappingSchema(inferred, visible=visible, dialect=dialect, normalize=False)
        except Exception:
            return None

    @staticmethod
    def _unquote_identifier(node: exp.Expr) -> exp.Expr:
        if (
            isinstance(node, exp.Identifier)
            and not node.meta.get("sqlspec_explicit_table_quote")
            and _UNQUOTED_IDENTIFIER_PATTERN.fullmatch(node.name)
        ):
            node.set("quoted", False)
        return node

    @staticmethod
    def _rewrite_tsql_aliased_target(expression: exp.Expr) -> exp.Expr:
        """Rewrite a copy of an aliased DML target into the form SQL Server accepts.

        An aliased update becomes ``UPDATE u ... FROM t AS u`` and an aliased delete becomes
        ``DELETE u FROM t AS u``.

        Args:
            expression: Statement about to render for T-SQL.

        Returns:
            The rewritten copy, or the original expression when its target has no alias.

        Raises:
            SQLBuilderError: If the statement is an INSERT with an aliased target.
        """
        if not isinstance(expression, (exp.Insert, exp.Update, exp.Delete)):
            return expression
        target_node = expression.this.this if isinstance(expression.this, exp.Schema) else expression.this
        if not isinstance(target_node, exp.Table) or not target_node.alias:
            return expression
        if isinstance(expression, exp.Insert):
            msg = "T-SQL INSERT targets do not support aliases."
            raise SQLBuilderError(msg)
        rewritten = expression.copy()
        target = rewritten.this
        if isinstance(rewritten, exp.Delete):
            if not rewritten.args.get("tables"):
                rewritten.set("tables", [QueryBuilder._tsql_target_reference(target)])
            return rewritten
        existing_from = rewritten.args.get("from_")
        if existing_from is not None:
            target.append("joins", exp.Join(this=existing_from.this))
        rewritten.set("this", QueryBuilder._tsql_target_reference(target))
        rewritten.set("from_", exp.From(this=target))
        return rewritten

    @staticmethod
    def _qualify_tsql_output(expression: exp.Expr) -> exp.Expr:
        """Rewrite a copy of a DML statement so its ``OUTPUT`` clause is valid T-SQL.

        Projections read from ``INSERTED`` on insert and update and from ``DELETED`` on delete. A delete
        without explicit tables names its target before ``OUTPUT``, the only position SQL Server accepts.

        Args:
            expression: Statement about to render for T-SQL.

        Returns:
            The rewritten copy, or the original expression when it has no ``RETURNING`` clause.
        """
        if not isinstance(expression, (exp.Insert, exp.Update, exp.Delete)) or not expression.args.get("returning"):
            return expression
        qualified = expression.copy()
        source = "DELETED" if isinstance(qualified, exp.Delete) else "INSERTED"
        target_node = qualified.this.this if isinstance(qualified.this, exp.Schema) else qualified.this
        target = target_node if isinstance(target_node, exp.Table) else None
        returning = qualified.args["returning"]
        returning.set(
            "expressions",
            [
                QueryBuilder._qualify_output_projection(projection, source, target)
                for projection in returning.expressions
            ],
        )
        if target is not None and isinstance(qualified, exp.Delete) and not qualified.args.get("tables"):
            qualified.set("tables", [QueryBuilder._tsql_target_reference(target)])
        return qualified

    @staticmethod
    def _qualify_output_projection(projection: exp.Expr, source: str, target: exp.Table | None) -> exp.Expr:
        """Point a projection's unqualified and target-qualified columns at a pseudo-table.

        Args:
            projection: ``RETURNING`` projection.
            source: ``INSERTED`` or ``DELETED``.
            target: Table the statement modifies, when known.

        Returns:
            The projection reading from ``source``.

        Raises:
            SQLBuilderError: If the projection contains a subquery.
        """
        if projection.find(exp.Query):
            msg = "T-SQL OUTPUT clauses do not allow subqueries."
            raise SQLBuilderError(msg)
        if isinstance(projection, exp.Star):
            return exp.Column(this=projection, table=exp.to_identifier(source))
        for column in list(projection.find_all(exp.Column)):
            if not column.table or QueryBuilder._is_output_target_column(column, target):
                column.set("table", exp.to_identifier(source))
                column.set("db", None)
                column.set("catalog", None)
        return projection

    @staticmethod
    def _is_output_target_column(column: exp.Column, target: exp.Table | None) -> bool:
        """Check whether a column names the modified table, comparing any written schema."""
        if target is None or column.table.lower() != (target.alias or target.name).lower():
            return False
        return not column.db or column.db.lower() == target.db.lower()

    @staticmethod
    def _tsql_target_reference(target: exp.Table) -> exp.Table:
        """Return the reference T-SQL uses for a modified table: its alias, or the table itself."""
        if target.alias:
            return exp.Table(this=exp.to_identifier(target.alias))
        return target.copy()


@mypyc_attr(allow_interpreted_subclasses=True)
class ExpressionBuilder(QueryBuilder):
    """Builder wrapper for a pre-parsed SQLGlot expression."""

    __slots__ = ()

    def __init__(self, expression: exp.Expr, **kwargs: Any) -> None:
        self._init_query_builder(kwargs)
        if not is_expression(expression):
            self._raise_invalid_expression_type(expression)
        self._raw_expr = expression
        self._shape_ops = None
        self._shape_valid = False

    def _create_base_expression(self) -> exp.Expr:
        if self._raw_expr is None:
            msg = "ExpressionBuilder requires an expression at construction."
            self._raise_builder_error(msg)
        return self._raw_expr


def register_subquery_fragment(expression: exp.Expr, parameters: "Mapping[str, Any]") -> exp.Expr:
    """Mark a subquery fragment and attach its bound parameters for later merging.

    Args:
        expression: The ``EXISTS`` / ``IN`` / ``ANY`` / ``ALL`` fragment.
        parameters: Parameters bound by the fragment's subquery builder.

    Returns:
        The same expression, carrying ``parameters`` in its metadata when any exist.
    """
    global _SUBQUERY_FRAGMENTS_ISSUED
    _SUBQUERY_FRAGMENTS_ISSUED = True
    if parameters:
        expression.meta[SUBQUERY_PARAMETERS_META_KEY] = dict(parameters)
    return expression


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _BuilderCacheEntry:
    __slots__ = ("built_sql", "dialect", "expression", "has_postprocessing", "rendered_sql")

    def __init__(
        self,
        expression: exp.Expr,
        dialect: "DialectType | None",
        rendered_sql: str | None = None,
        built_sql: str | None = None,
        has_postprocessing: bool = False,
    ) -> None:
        self.expression: Final[exp.Expr] = expression
        self.dialect: Final[DialectType | None] = dialect
        self.rendered_sql = rendered_sql
        self.built_sql = built_sql
        self.has_postprocessing: Final[bool] = has_postprocessing


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _ExpressionParameterizer:
    __slots__ = ("_builder",)

    def __init__(self, builder: "QueryBuilder") -> None:
        self._builder = builder

    def __call__(self, node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Literal):
            if node.this in {True, False, None}:
                return node

            parent = node.parent
            is_vector_array_element = isinstance(parent, exp.Array) or (
                isinstance(parent, exp.Neg) and isinstance(parent.parent, exp.Array)
            )
            if is_vector_array_element and has_vector_distance_ancestor(node):
                return node

            value = node.this
            if node.is_number and isinstance(node.this, str):
                try:
                    value = float(node.this) if "." in node.this or "e" in node.this.lower() else int(node.this)
                except ValueError:
                    value = node.this

            param_name = self._builder.add_parameter_for_expression(value, context="where")
            return exp.Placeholder(this=param_name)
        return node


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PlaceholderReplacer:
    __slots__ = ("_param_mapping",)

    def __init__(self, param_mapping: dict[str, str]) -> None:
        self._param_mapping = param_mapping

    def __call__(self, node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Placeholder) and str(node.this) in self._param_mapping:
            return exp.Placeholder(this=self._param_mapping[str(node.this)])
        if isinstance(node, exp.Parameter):
            param_name = node.this.name if isinstance(node.this, exp.Expr) else str(node.this)
            if param_name in self._param_mapping:
                return exp.Parameter(this=exp.Var(this=self._param_mapping[param_name]))
        return node


def clear_default_statement_config_cache() -> None:
    """Clear cached default QMARK StatementConfig instances keyed by dialect."""
    global _DEFAULT_STATEMENT_CONFIG_CACHE
    with _DEFAULT_STATEMENT_CONFIG_CACHE_LOCK:
        _DEFAULT_STATEMENT_CONFIG_CACHE = {}


def _pushdown_predicates_without_simplify(expression: exp.Expr, dialect: DialectType = None) -> exp.Expr:
    """Push down predicates into JOIN and subquery scopes without invoking ``simplify()``."""
    from sqlglot.optimizer.scope import build_scope

    root = build_scope(expression)
    if not root:
        return expression

    if dialect is None:
        resolved_dialect: Dialect = _BASE_SQLGLOT_DIALECT
    elif isinstance(dialect, str):
        resolved_dialect = _get_cached_dialect(dialect) or _BASE_SQLGLOT_DIALECT
    elif isinstance(dialect, Dialect):
        resolved_dialect = dialect
    else:
        resolved_dialect = Dialect.get_or_raise(dialect)
    unnest_requires_cross_join = any(
        cls.__name__ in _UNNEST_CROSS_JOIN_DIALECT_CLASSES for cls in type(resolved_dialect).__mro__
    )
    scope_ref_count = root.ref_count()

    scopes = list(root.traverse())
    scopes.reverse()
    for scope in scopes:
        select = scope.expression
        where_node = select.args.get("where")
        joins: list[exp.Join] = select.args.get("joins") or []

        if any(
            join.method in ("ASOF", "POSITIONAL") or join.kind in ("ASOF", "ANY", "PASTE") or join.args.get("nearest")
            for join in scope.find_all(exp.Join)
        ):
            continue

        if isinstance(where_node, exp.Where) and where_node.this is not None:
            selected_sources: dict[str, tuple[exp.Selectable, exp.Table | Scope]] = dict(scope.selected_sources)
            source_positions: dict[str, int] = {}
            last_null_extending = max((i for i, join in enumerate(joins) if join.side in ("RIGHT", "FULL")), default=-1)
            pushdown_allowed = True
            reachable: dict[str, tuple[exp.Selectable, exp.Table | Scope]] = {}
            for name, (node, source) in selected_sources.items():
                parent = node.find_ancestor(exp.Join, exp.From)
                if parent is None or parent.parent is not select:
                    continue
                if isinstance(parent, exp.Join):
                    if isinstance(node, exp.Unnest) and unnest_requires_cross_join:
                        pushdown_allowed = False
                        break
                    position = parent.index
                    if position is None:
                        continue
                else:
                    position = -1
                source_positions[name] = position
                if position >= last_null_extending:
                    reachable[name] = (node, source)

            if pushdown_allowed:
                preserved_true_ids = {id(node) for node in where_node.this.find_all(exp.Boolean) if node.this is True}
                _pushdown_condition_without_simplify(where_node.this, reachable, scope_ref_count, source_positions)
                updated_where = where_node.args.get("this")
                if isinstance(updated_where, exp.Expr):
                    pruned_where = _prune_pushed_true(updated_where, preserved_true_ids)
                    if pruned_where is None:
                        select.set("where", None)
                    elif pruned_where is not updated_where:
                        where_node.set("this", pruned_where)

        for join in joins:
            name = join.alias_or_name
            if join.side in ("RIGHT", "FULL"):
                continue
            on_expr = join.args.get("on")
            if isinstance(on_expr, exp.Expr) and name in scope.selected_sources:
                preserved_true_ids = {id(node) for node in on_expr.find_all(exp.Boolean) if node.this is True}
                _pushdown_condition_without_simplify(on_expr, {name: scope.selected_sources[name]}, scope_ref_count)
                updated_on = join.args.get("on")
                if isinstance(updated_on, exp.Expr):
                    pruned_on = _prune_pushed_true(updated_on, preserved_true_ids)
                    if pruned_on is None:
                        join.set("on", exp.true())
                    elif pruned_on is not updated_on:
                        join.set("on", pruned_on)

    return expression


def _pushdown_condition_without_simplify(
    condition: exp.Expr,
    sources: "Mapping[str, tuple[exp.Selectable, exp.Table | Scope]]",
    scope_ref_count: "Mapping[int, int]",
    source_positions: "Mapping[str, int] | None" = None,
) -> None:
    """Push down a predicate using the position map accepted by SQLGlot's CNF and DNF rules."""
    from sqlglot.optimizer.normalize import normalized as _is_normalized_condition
    from sqlglot.optimizer.pushdown_predicates import pushdown_cnf as _pushdown_cnf
    from sqlglot.optimizer.pushdown_predicates import pushdown_dnf as _pushdown_dnf

    unwrapped = condition
    while isinstance(unwrapped, exp.Paren):
        unwrapped = unwrapped.this
    cnf_like = _is_normalized_condition(unwrapped) or not _is_normalized_condition(unwrapped, dnf=True)
    predicates = list(unwrapped.flatten() if isinstance(unwrapped, exp.And if cnf_like else exp.Or) else [unwrapped])
    if cnf_like:
        _pushdown_cnf(predicates, sources, scope_ref_count, source_positions)
    else:
        _pushdown_dnf(predicates, sources, scope_ref_count, source_positions)


def _prune_pushed_true(condition: exp.Expr, preserved_true_ids: set[int]) -> exp.Expr | None:
    if isinstance(condition, exp.Boolean) and condition.this is True:
        return condition if id(condition) in preserved_true_ids else None
    if isinstance(condition, exp.Paren):
        inner = _prune_pushed_true(condition.this, preserved_true_ids)
        if inner is None:
            return None
        if inner is not condition.this:
            return exp.paren(inner, copy=False) if isinstance(inner, exp.Or) else inner
        return condition
    if isinstance(condition, exp.And):
        left = _prune_pushed_true(condition.left, preserved_true_ids)
        right = _prune_pushed_true(condition.right, preserved_true_ids)
        if left is None:
            return right
        if right is None:
            return left
        if left is not condition.left or right is not condition.right:
            return exp.and_(left, right, copy=False)
    return condition
