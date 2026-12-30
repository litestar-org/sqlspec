"""SQL statement and configuration management."""

import hashlib
import re
from collections.abc import Mapping, Sequence
from functools import partial
from types import BuiltinFunctionType, FunctionType, MethodType
from typing import TYPE_CHECKING, Any, Final, TypeAlias, overload

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import Dialect, exp
from sqlglot.errors import ParseError, TokenError

import sqlspec.core._sqlglot_transforms  # noqa: F401 - register SQLGlot transforms before any SQL is generated
import sqlspec.exceptions
from sqlspec.core import _pipeline as pipeline
from sqlspec.core._ordering import (
    NullsPlacement,
    apply_direction,
    apply_order_modifier,
    default_nulls,
    ordered,
    parse_nulls_placement,
    parse_order_modifier,
    parse_order_tuple_modifiers,
)
from sqlspec.core._pool import get_processed_state_pool, get_sql_pool
from sqlspec.core.cache import FiltersView, get_cache
from sqlspec.core.compiler import PROCESSED_STATE_SLOTS, OperationProfile, OperationType, ProcessedState, SQLProcessor
from sqlspec.core.explain import ExplainFormat, ExplainOptions
from sqlspec.core.filters import OrderByFilter, PaginationFilter, filter_shapes
from sqlspec.core.hashing import hash_filters
from sqlspec.core.parameters._converter import ParameterConverter
from sqlspec.core.parameters._processor import ParameterProcessor, get_rebind_processor, structural_fingerprint
from sqlspec.core.parameters._types import ParameterProfile, ParameterStyle, ParameterStyleConfig
from sqlspec.core.parameters._validator import ParameterValidator, unescape_qmark_operator
from sqlspec.core.query_modifiers import (
    ConditionFactory,
    apply_column_pruning,
    apply_limit,
    apply_offset,
    apply_select_only,
    apply_where,
    create_between_condition,
    create_condition,
    create_in_condition,
    create_not_in_condition,
    expr_eq,
    expr_gt,
    expr_gte,
    expr_ilike,
    expr_is_not_null,
    expr_is_null,
    expr_like,
    expr_lt,
    expr_lte,
    expr_neq,
    extract_column_name,
    safe_modify_with_cte,
    sanitize_parameter_name,
    wrap_as_subquery,
)
from sqlspec.core.splitter import contains_statement_terminator
from sqlspec.core.sqlcommenter import create_sqlcommenter_statement_transformer, format_wire_sqlcomment
from sqlspec.exceptions import with_cause
from sqlspec.observability._common import resolve_db_system
from sqlspec.typing import Empty, EmptyEnum
from sqlspec.utils.logging import get_logger
from sqlspec.utils.type_guards import is_statement_filter, supports_where
from sqlspec.utils.uuids import uuid4

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.parameters._declared import ParameterDeclaration


__all__ = (
    "PROCESSED_STATE_SLOTS",
    "SQL",
    "ProcessedState",
    "Statement",
    "StatementConfig",
    "get_default_config",
    "get_default_parameter_config",
)
logger: Final = get_logger("sqlspec.core.statement")

RETURNS_ROWS_OPERATIONS: Final[frozenset[str]] = frozenset({"SELECT", "PRAGMA"})
"""Operation types that return rows independently of the operation profile."""
MODIFYING_OPERATIONS: Final[frozenset[str]] = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT"})
_ORDER_PARTS_COUNT: Final = 2
_MAX_PARAM_COLLISION_ATTEMPTS: Final = 1000
_DEFAULT_COMPILE_WITH_PIPELINE: Final = pipeline.compile_with_pipeline
_EMPTY_FILTERS_LIST: Final[list[Any]] = []
_STATEMENT_START_RE: Final = re.compile(
    r"^\s*(?:DROP|DELETE|INSERT|UPDATE|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|COMMIT|ROLLBACK|EXEC|EXECUTE|CALL|COPY|MERGE)\b",
    re.IGNORECASE,
)


SQL_CONFIG_SLOTS: Final = (
    "dialect",
    "enable_analysis",
    "enable_caching",
    "enable_column_pruning",
    "enable_expression_simplification",
    "enable_parameter_type_wrapping",
    "enable_parsing",
    "enable_sqlcommenter",
    "enable_transformations",
    "enable_validation",
    "execution_mode",
    "execution_args",
    "output_transformer",
    "sqlcommenter_attributes",
    "sqlcommenter_enable_context",
    "sqlcommenter_enable_traceparent",
    "statement_transformers",
    "parameter_config",
    "parameter_converter",
    "parameter_validator",
    "_fingerprint_cache",
    "_hash_cache",
    "_is_frozen",
)

_PUBLIC_CONFIG_FIELDS: Final = frozenset(slot for slot in SQL_CONFIG_SLOTS if not slot.startswith("_"))

SQL_SLOTS: Final = (
    "_compiled_from_cache",
    "_declared_parameters",
    "_dialect",
    "_filters",
    "_hash",
    "_in_place_mutation",
    "_is_cache_direct",
    "_is_many",
    "_is_script",
    "_named_parameters",
    "_original_parameters",
    "_pooled",
    "_positional_parameters",
    "_processed_state",
    "_raw_expression",
    "_raw_expression_is_shared",
    "_raw_sql",
    "_rebind_processor",
    "_sql_param_counters",
    "_statement_config",
)


@mypyc_attr(allow_interpreted_subclasses=False)
class SQL:
    """SQL statement with parameter and filter support.

    Represents a SQL statement that can be compiled with parameters and filters.
    Supports both positional and named parameters, statement filtering,
    and various execution modes including batch operations.
    """

    __slots__ = SQL_SLOTS

    _sql_param_counters: "dict[str, int] | None"

    def __init__(
        self,
        statement: "str | exp.Expr | 'SQL'",
        *parameters: "Any | StatementFilter | list[Any | StatementFilter]",
        statement_config: "StatementConfig | None" = None,
        is_many: bool | None = None,
        declared_parameters: "tuple[ParameterDeclaration, ...]" = (),
        **kwargs: Any,
    ) -> None:
        """Initialize SQL statement.

        Args:
            statement: SQL string, expression, or existing SQL object
            *parameters: Parameters and filters
            statement_config: Configuration
            is_many: Mark as execute_many operation
            declared_parameters: Parameter declarations to validate against at execute time
            **kwargs: Additional parameters
        """
        config = statement_config if statement_config is not None else get_default_config()
        self._statement_config = config
        self._dialect = config._normalized_dialect
        self._compiled_from_cache = False
        self._pooled = False
        self._is_cache_direct = False
        self._processed_state: EmptyEnum | ProcessedState = Empty
        self._hash: int | None = None
        self._filters: list[StatementFilter] | None = None
        self._sql_param_counters = None
        self._is_script = False
        self._raw_expression: exp.Expr | None = None
        self._raw_expression_is_shared: bool = False
        self._rebind_processor: ParameterProcessor | None = None
        self._declared_parameters: tuple[ParameterDeclaration, ...] = declared_parameters
        self._in_place_mutation: bool = False

        if type(statement) is str and not kwargs and is_many is not True:
            param_count = len(parameters)
            if param_count == 0:
                self._raw_sql = statement
                self._is_many = False
                self._original_parameters: tuple[Any, ...] = ()
                self._named_parameters: dict[str, Any] = {}
                self._positional_parameters: list[Any] = []
                return
            if param_count == 1:
                param: Any = parameters[0]
                param_type: type[Any] = type(param)
                if param_type is str or param_type is int or param_type is float or param_type is bool or param is None:
                    self._raw_sql = statement
                    self._is_many = False
                    self._original_parameters = parameters
                    self._named_parameters = {}
                    self._positional_parameters = [param]
                    return
                if param_type is dict and isinstance(param, dict):
                    self._raw_sql = statement
                    self._is_many = False
                    self._original_parameters = parameters
                    self._named_parameters = param.copy()
                    self._positional_parameters = []
                    return
                if param_type is tuple and isinstance(param, tuple):
                    self._raw_sql = statement
                    self._is_many = False
                    self._original_parameters = parameters
                    self._named_parameters = {}
                    self._positional_parameters = list(param)
                    return

        self._named_parameters = {}
        self._positional_parameters = []

        if isinstance(statement, SQL):
            self._init_from_sql_object(statement)
            if is_many is not None:
                self._is_many = is_many
            if (
                parameters
                or kwargs
                or (config != statement._statement_config)
                or (is_many is not None and is_many != statement._is_many)
            ):
                self._processed_state = Empty
                self._compiled_from_cache = False
        else:
            if isinstance(statement, str):
                self._raw_sql = statement
            else:
                self._raw_sql = ""
                self._raw_expression = statement

            self._is_many = is_many if is_many is not None else self._should_auto_detect_many(parameters)

        self._original_parameters = parameters
        self._process_parameters(*parameters, **kwargs)

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor with stored raw SQL, parameters, and filters."""
        original_parameters = self._original_parameters
        if not original_parameters and self._positional_parameters:
            original_parameters = (
                (list(self._positional_parameters),) if self._is_many else tuple(self._positional_parameters)
            )
        return (
            _rebuild_sql,
            (
                self._materialized_raw_sql(),
                original_parameters,
                tuple(self._filters) if self._filters else (),
                self._statement_config,
                self._is_many,
                self._is_script,
                dict(self._named_parameters),
                self._declared_parameters,
            ),
        )

    def __hash__(self) -> int:
        """Hash value computation."""
        if self._hash is None:
            positional_tuple = tuple(self._positional_parameters)
            named_tuple = tuple(sorted(self._named_parameters.items())) if self._named_parameters else ()
            raw_sql = self._materialized_raw_sql()
            is_many = self._is_many
            is_script = self._is_script
            self._hash = hash((
                raw_sql,
                positional_tuple,
                named_tuple,
                is_many,
                is_script,
                self._dialect,
                hash_filters(self._filters) if self._filters else 0,
            ))
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Equality comparison."""
        if not isinstance(other, SQL):
            return False
        return (
            self._materialized_raw_sql() == other._materialized_raw_sql()
            and self._positional_parameters == other._positional_parameters
            and self._named_parameters == other._named_parameters
            and self._is_many == other._is_many
            and self._is_script == other._is_script
            and self._dialect == other._dialect
            and (bool(self._filters) == bool(other._filters))
            and (not self._filters or self._filters == other._filters)
        )

    def __repr__(self) -> str:
        """String representation."""
        params_parts = []
        if self._positional_parameters:
            params_parts.append(f"params={self._positional_parameters}")
        if self._named_parameters:
            params_parts.append(f"named_params={self._named_parameters}")
        params_str = f", {', '.join(params_parts)}" if params_parts else ""

        flags = []
        if self._is_many:
            flags.append("is_many")
        if self._is_script:
            flags.append("is_script")
        flags_str = f", {', '.join(flags)}" if flags else ""

        return f"SQL({self._materialized_raw_sql()!r}{params_str}{flags_str})"

    @property
    def sql(self) -> str:
        """Get the raw SQL string (alias of :attr:`raw_sql`)."""
        return self._materialized_raw_sql()

    @property
    def raw_sql(self) -> str:
        """Get raw SQL string (public API).

        Returns:
            The raw SQL string
        """
        return self._materialized_raw_sql()

    @property
    def parameters(self) -> Any:
        """Get the values that will be bound to the statement."""
        named = self._named_parameters
        positional = self._positional_parameters
        if positional and named and not self._is_many:
            mixed = self._mixed_parameter_inputs()
            if mixed is not None:
                return mixed[1]
        if named:
            return named
        if positional:
            return positional
        if self._is_cache_direct:
            state = self._processed_state
            if isinstance(state, ProcessedState):
                exec_params = state.execution_parameters
                if isinstance(exec_params, dict):
                    return exec_params
                if isinstance(exec_params, tuple):
                    return list(exec_params)
                if isinstance(exec_params, list):
                    return exec_params
        return []

    @property
    def positional_parameters(self) -> "list[Any]":
        """Get positional parameters (public API)."""
        return self._positional_parameters or []

    @property
    def named_parameters(self) -> "dict[str, Any]":
        """Get named parameters (public API)."""
        return self._named_parameters

    @property
    def original_parameters(self) -> Any:
        """Get original parameters (public API)."""
        return self._original_parameters

    @property
    def declared_parameters(self) -> "tuple[ParameterDeclaration, ...]":
        """Get declared parameter metadata carried with this statement (public API)."""
        return self._declared_parameters

    @property
    def operation_type(self) -> "OperationType":
        """SQL operation type."""
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return state.operation_type
        return "COMMAND"

    @property
    def statement_config(self) -> "StatementConfig":
        """Statement configuration."""
        return self._statement_config

    @property
    def expression(self) -> "exp.Expr | None":
        """SQLGlot expression.

        This intentionally mirrors statement_expression for compatibility.
        """
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return state.ensure_owned_expression()
        return self._ensure_owned_raw_expression()

    @property
    def raw_expression(self) -> "exp.Expr | None":
        """Original expression supplied at construction, if available."""
        return self._ensure_owned_raw_expression()

    @property
    def filters(self) -> "list[StatementFilter]":
        """Applied filters."""
        return self._filters.copy() if self._filters else []

    @property
    def is_processed(self) -> bool:
        """Check if SQL has been processed (public API)."""
        return isinstance(self._processed_state, ProcessedState)

    @property
    def dialect(self) -> "str | None":
        """SQL dialect."""
        return self._dialect

    @property
    def statement_expression(self) -> "exp.Expr | None":
        """Get parsed statement expression (public API).

        This intentionally mirrors expression for compatibility.

        Returns:
            Parsed SQLGlot expression or None if not parsed
        """
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return state.ensure_owned_expression()
        return self._ensure_owned_raw_expression()

    @property
    def is_many(self) -> bool:
        """Check if this is execute_many."""
        return self._is_many

    @property
    def is_script(self) -> bool:
        """Check if this is script execution."""
        return self._is_script

    @property
    def validation_errors(self) -> "list[str]":
        """Validation errors."""
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return state.validation_errors.copy()
        return []

    @property
    def has_errors(self) -> bool:
        """Check if there are validation errors."""
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return bool(state.validation_errors)
        return False

    def reset(self) -> None:
        """Reset SQL object for reuse in pooling scenarios."""
        state = self._processed_state
        if self._pooled and not self._compiled_from_cache and isinstance(state, ProcessedState):
            get_processed_state_pool().release(state)
        self._compiled_from_cache = False
        self._is_cache_direct = False
        self._processed_state = Empty
        self._hash = None
        if self._filters is not None:
            self._filters.clear()
        self._named_parameters.clear()
        self._positional_parameters.clear()
        if self._sql_param_counters is not None:
            self._sql_param_counters.clear()
        self._original_parameters = ()
        self._is_many = False
        self._is_script = False
        self._raw_expression = None
        self._raw_expression_is_shared = False
        self._raw_sql = ""
        default_config = get_default_config()
        self._statement_config = default_config
        self._dialect = default_config._normalized_dialect
        self._rebind_processor = None
        self._declared_parameters = ()
        self._in_place_mutation = False

    def get_filters_view(self) -> "FiltersView":
        """Get zero-copy filters view (public API).

        Returns:
            Read-only view of filters without copying
        """
        return FiltersView(self._filters if self._filters is not None else _EMPTY_FILTERS_LIST)

    def get_processed_state(self) -> Any:
        """Get processed state (public API)."""
        return self._processed_state

    def returns_rows(self) -> bool:
        """Check if statement returns rows.

        Returns:
            True if the SQL statement returns result rows
        """
        state = self._processed_state
        if not isinstance(state, ProcessedState):
            self.compile()
            state = self._processed_state
            if not isinstance(state, ProcessedState):
                return False

        profile = state.operation_profile
        if profile.returns_rows:
            return True

        op_type = state.operation_type
        if op_type in RETURNS_ROWS_OPERATIONS:
            return True

        expr = state.parsed_expression
        if isinstance(expr, (exp.Insert, exp.Update, exp.Delete)):
            returning = expr.args.get("returning")
            return bool(returning) and not (isinstance(returning, exp.Returning) and returning.args.get("into"))

        return False

    def is_read_only(self) -> bool:
        """Return whether parsed SQL is provably safe for read replica routing."""
        if self._is_many or self._is_script or not self._statement_config.enable_parsing:
            return False
        state = self._processed_state
        if not isinstance(state, ProcessedState):
            self.compile()
            state = self._processed_state
            if not isinstance(state, ProcessedState):
                return False
        return state.operation_profile.is_read_only

    def is_modifying_operation(self) -> bool:
        """Check if the SQL statement is a modifying operation.

        Returns:
            True if the operation modifies data (INSERT/UPDATE/DELETE)
        """
        state = self._processed_state
        if not isinstance(state, ProcessedState):
            if not self._statement_config.enable_parsing:
                return False
            self.compile()
            state = self._processed_state
            if not isinstance(state, ProcessedState):
                return False

        profile = state.operation_profile
        if profile.modifies_rows:
            return True

        op_type = state.operation_type
        if op_type in MODIFYING_OPERATIONS:
            return True

        if state.parsed_expression:
            return isinstance(state.parsed_expression, (exp.Insert, exp.Update, exp.Delete, exp.Merge))

        return False

    def compile(self) -> "tuple[str, Any]":
        """Compile SQL statement with parameters.

        Returns:
            Tuple of compiled SQL string and execution parameters
        """
        state = self._processed_state
        if isinstance(state, ProcessedState):
            if not self._compiled_from_cache:
                return state.compiled_sql, state.execution_parameters
            if state.execution_parameters is not None and (
                not self._statement_config.parameter_config.needs_static_script_compilation
                and self._can_reuse_cached_state(state)
            ):
                return self._rebind_cached_parameters(state)

        config = self._statement_config
        try:
            if config.dialect is None and self._dialect is not None and Dialect.get(self._dialect) is not None:
                config = config._with_dialect(self._dialect)
            is_many = self._is_many
            positional = self._positional_parameters
            named = self._named_parameters
            mixed = self._resolve_mixed_parameter_inputs() if positional and named and not is_many else None
            raw_sql = (
                mixed[0]
                if mixed is not None
                else (self._raw_sql if self._raw_sql or self._raw_expression is None else self._materialized_raw_sql())
            )
            params: Any = mixed[1] if mixed is not None else (named or positional)
            param_fingerprint = structural_fingerprint(params, is_many=is_many)
            pipeline_fingerprint: Any | None = (
                None if config.parameter_config.needs_static_script_compilation else param_fingerprint
            )
            filter_hash = hash_filters(self._filters) if self._filters else 0
            raw_expression = None if mixed is not None else self._raw_expression
            new_state: ProcessedState | None = None
            if (
                pipeline.compile_with_pipeline is _DEFAULT_COMPILE_WITH_PIPELINE
                and not pipeline._RECORD_PIPELINE_METRICS
            ):
                processor = SQL._resolve_processor(config)
                if processor is not None:
                    new_state = processor.compile_to_state(
                        raw_sql, params, is_many, raw_expression, pipeline_fingerprint, filter_hash, param_fingerprint
                    )

            if new_state is None:
                compiled_result = pipeline.compile_with_pipeline(
                    config,
                    raw_sql,
                    params,
                    is_many=is_many,
                    expression=raw_expression,
                    param_fingerprint=pipeline_fingerprint,
                )
                new_state = self._build_processed_state(
                    compiled_sql=compiled_result.compiled_sql,
                    execution_parameters=compiled_result.execution_parameters,
                    parsed_expression=compiled_result.expression,
                    operation_type=compiled_result.operation_type,
                    input_named_parameters=compiled_result.input_named_parameters,
                    applied_wrap_types=compiled_result.applied_wrap_types,
                    filter_hash=filter_hash,
                    parameter_fingerprint=param_fingerprint,
                    parameter_casts=compiled_result.parameter_casts,
                    parameter_profile=compiled_result.parameter_profile,
                    operation_profile=compiled_result.operation_profile,
                    validation_errors=None,
                    is_many=is_many,
                    expression_is_shared=compiled_result.expression is not None,
                )
        except sqlspec.exceptions.SQLSpecError:
            raise
        except RecursionError as e:
            msg = "Statement nesting exceeds the supported depth"
            raise with_cause(sqlspec.exceptions.SQLParsingError(msg), e) from e
        except Exception as e:
            if (
                config._has_transformers
                or config._has_output_transformer
                or config.parameter_config.ast_transformer is not None
                or config.parameter_config.output_transformer is not None
            ):
                raise
            new_state = self._handle_compile_failure(e)

        self._processed_state = new_state
        self._compiled_from_cache = False
        return new_state.compiled_sql, new_state.execution_parameters

    def as_script(self) -> "SQL":
        """Create copy marked for script execution.

        Script execution binds no parameters, so any supplied parameters are
        embedded statically into the SQL via sqlglot. The script copy forces
        ``needs_static_script_compilation`` so every adapter compiles bind-free.

        Returns:
            New SQL instance configured for script execution
        """
        new_sql = self._copy_base(self._raw_expression or self._raw_sql)
        new_sql._is_script = True
        new_sql._statement_config = self._statement_config._with_script_mode()
        return new_sql

    def copy(self, statement: "str | exp.Expr | None" = None, parameters: Any | None = None, **kwargs: Any) -> "SQL":
        """Create copy with modifications.

        Args:
            statement: New SQL statement to use
            parameters: New parameters to use
            **kwargs: Additional modifications

        Returns:
            New SQL instance with modifications applied
        """
        if statement is None and not kwargs and parameters is not None and not isinstance(parameters, (str, bytes)):
            new_sql = self._create_empty_copy()
            param_tuple = parameters if isinstance(parameters, tuple) else (parameters,)
            new_sql._original_parameters = param_tuple
            new_sql._process_parameters(*param_tuple)
            return new_sql

        statement_expression = self._raw_expression if statement is None else statement
        statement_config = kwargs.pop("statement_config", self._statement_config)
        is_many = kwargs.pop("is_many", self._is_many)
        copied_params: tuple[Any, ...] = (
            self._original_parameters
            if parameters is None
            else (parameters if isinstance(parameters, tuple) else (parameters,))
        )
        new_sql = SQL(
            statement_expression or self._raw_sql,
            *copied_params,
            statement_config=statement_config,
            is_many=is_many,
            **kwargs,
        )
        if statement is None and self._raw_expression is not None and new_sql._raw_expression is self._raw_expression:
            self._raw_expression_is_shared = True
            new_sql._raw_expression_is_shared = True
        if parameters is None:
            new_sql._named_parameters.update(self._named_parameters)
            new_sql._positional_parameters = self._positional_parameters.copy()
        new_sql._filters = self._filters.copy() if self._filters else None
        new_sql._declared_parameters = self._declared_parameters
        return new_sql

    def add_named_parameter(self, name: str, value: Any) -> "SQL":
        """Add a named parameter and return a new SQL instance.

        Args:
            name: Parameter name
            value: Parameter value

        Returns:
            New SQL instance with the added parameter
        """
        if self._in_place_mutation:
            self._named_parameters[name] = value
            self._processed_state = Empty
            self._compiled_from_cache = False
            self._hash = None
            return self
        statement_seed = self._raw_expression or self._raw_sql
        new_sql = self._copy_base(statement_seed)
        new_sql._named_parameters[name] = value
        return new_sql

    def where(self, condition: "str | exp.Expr") -> "SQL":
        """Add WHERE condition to the SQL statement.

        Args:
            condition: WHERE condition as string or SQLGlot expression

        Returns:
            New SQL instance with the WHERE condition applied

        Raises:
            SQLParsingError: If the condition is empty, contains a NUL character,
                contains a statement separator outside quoted text, or is a
                statement rather than a condition.
        """
        current_expr = self._current_expression()

        condition_expr: exp.Expr
        if isinstance(condition, str):
            if not condition.strip() or "\x00" in condition or contains_statement_terminator(condition, self._dialect):
                msg = "WHERE condition must be a single expression without NUL characters or statement separators"
                raise sqlspec.exceptions.SQLParsingError(msg)
            if not self._statement_config.enable_parsing:
                condition_expr = SQL._raw_condition(condition, self._dialect)
            else:
                try:
                    condition_expr = sqlglot.parse_one(condition, dialect=self._dialect)
                except (ParseError, TokenError):
                    condition_expr = SQL._raw_condition(condition, self._dialect)
        else:
            condition_expr = condition
        return self._copy_with_expression(SQL._apply_where_to_expression(current_expr, condition_expr))

    def where_eq(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column = value condition.

        ``None`` renders ``column IS NULL``, because ``column = NULL`` is never true.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        if value is None:
            return self.where_is_null(column)
        return self._where_comparison(column, value, expr_eq)

    def where_neq(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column != value condition.

        ``None`` renders ``column IS NOT NULL``, because ``column <> NULL`` is never true.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        if value is None:
            return self.where_is_not_null(column)
        return self._where_comparison(column, value, expr_neq)

    def where_lt(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column < value condition.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, value, expr_lt)

    def where_lte(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column <= value condition.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, value, expr_lte)

    def where_gt(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column > value condition.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, value, expr_gt)

    def where_gte(self, column: "str | exp.Column", value: Any) -> "SQL":
        """Add WHERE column >= value condition.

        Args:
            column: Column name or expression
            value: Value to compare against

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, value, expr_gte)

    def where_like(self, column: "str | exp.Column", pattern: str) -> "SQL":
        """Add WHERE column LIKE pattern condition.

        Args:
            column: Column name or expression
            pattern: LIKE pattern

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, pattern, expr_like)

    def where_ilike(self, column: "str | exp.Column", pattern: str) -> "SQL":
        """Add WHERE column ILIKE pattern condition (case-insensitive).

        Args:
            column: Column name or expression
            pattern: ILIKE pattern

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_comparison(column, pattern, expr_ilike)

    def where_is_null(self, column: "str | exp.Column") -> "SQL":
        """Add WHERE column IS NULL condition.

        Args:
            column: Column name or expression

        Returns:
            New SQL instance with WHERE condition applied
        """
        condition = create_condition(column, "_unused", expr_is_null)
        return self._where_condition(condition)

    def where_is_not_null(self, column: "str | exp.Column") -> "SQL":
        """Add WHERE column IS NOT NULL condition.

        Args:
            column: Column name or expression

        Returns:
            New SQL instance with WHERE condition applied
        """
        condition = create_condition(column, "_unused", expr_is_not_null)
        return self._where_condition(condition)

    def where_in(self, column: "str | exp.Column", values: "Sequence[Any]") -> "SQL":
        """Add WHERE column IN (values) condition.

        Args:
            column: Column name or expression
            values: Sequence of values for IN clause

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_sequence_membership(column, values, "in", create_in_condition, empty_is_false=True)

    def where_not_in(self, column: "str | exp.Column", values: "Sequence[Any]") -> "SQL":
        """Add WHERE column NOT IN (values) condition.

        Args:
            column: Column name or expression
            values: Sequence of values for NOT IN clause

        Returns:
            New SQL instance with WHERE condition applied
        """
        return self._where_sequence_membership(column, values, "not_in", create_not_in_condition, empty_is_false=False)

    def where_between(self, column: "str | exp.Column", low: Any, high: Any) -> "SQL":
        """Add WHERE column BETWEEN low AND high condition.

        Args:
            column: Column name or expression
            low: Lower bound value
            high: Upper bound value

        Returns:
            New SQL instance with WHERE condition applied
        """
        col_name = extract_column_name(column)
        low_param = self._next_parameter_name(f"{col_name}_low")
        high_param = self._next_parameter_name(f"{col_name}_high")
        condition = create_between_condition(column, low_param, high_param)
        new_sql = self._where_condition(condition)
        new_sql._named_parameters[low_param] = low
        new_sql._named_parameters[high_param] = high
        return new_sql

    @overload
    def order_by(self, *items: "str | exp.Expr | tuple[Any, ...]", desc: bool = False) -> "SQL": ...

    @overload
    def order_by(
        self, *items: "str | exp.Expr | tuple[Any, ...]", desc: bool = False, nulls: "NullsPlacement | None"
    ) -> "SQL": ...

    def order_by(self, *items: "str | exp.Expr | tuple[Any, ...]", desc: bool = False, nulls: object = None) -> "SQL":
        """Add ORDER BY clause to the SQL statement.

        Accepts column/expression strings (with optional inline direction or NULLS
        placement such as ``"name DESC NULLS LAST"``), trailing direction modifiers
        (``order_by("name", "desc")``, ``order_by("name", "desc nulls last")``,
        ``order_by("name", "desc", "id", "asc")``), ``(column, direction)`` or
        ``(column, direction, nulls)`` tuples, and SQLGlot expressions.

        Args:
            *items: ORDER BY expressions, trailing modifiers, or tuples.
            desc: Apply descending order to items without an explicit direction.
            nulls: Apply NULL placement (``"first"`` or ``"last"``) to items without
                explicit NULL placement.

        Returns:
            New SQL instance with ORDER BY applied.

        Raises:
            SQLParsingError: If an item, modifier, tuple, or NULLS placement is invalid.
        """
        if not items:
            return self

        try:
            resolved_nulls = parse_nulls_placement(nulls)
        except (TypeError, ValueError) as exc:
            raise with_cause(sqlspec.exceptions.SQLParsingError(str(exc)), exc) from exc

        dialect = self._dialect
        enable_parsing = self._statement_config.enable_parsing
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
                            "or order_by('col DESC')), or quote the identifier or pass an expression for a column "
                            "literally named 'asc' or 'desc'."
                        )
                        raise sqlspec.exceptions.SQLParsingError(msg)
                    mod_desc, mod_nulls = modifier
                    try:
                        parsed_items[-1] = apply_order_modifier(parsed_items[-1], desc=mod_desc, nulls=mod_nulls)
                    except ValueError as exc:
                        msg = f"Invalid ORDER BY modifier {item!r}: {exc}"
                        raise with_cause(sqlspec.exceptions.SQLParsingError(msg), exc) from exc
                else:
                    parsed_items.append(SQL._parse_order_item(item, dialect, enable_parsing))
            elif isinstance(item, tuple):
                if not item:
                    msg = "ORDER BY tuple must be (column, direction) or (column, direction, nulls)."
                    raise sqlspec.exceptions.SQLParsingError(msg)
                target = item[0]
                try:
                    mod_desc, mod_nulls = parse_order_tuple_modifiers(item[1:])
                except (TypeError, ValueError) as exc:
                    raise with_cause(sqlspec.exceptions.SQLParsingError(str(exc)), exc) from exc
                if isinstance(target, str):
                    target_expr = SQL._parse_order_item(target, dialect, enable_parsing)
                elif isinstance(target, exp.Expr):
                    target_expr = target.copy()
                else:
                    msg = f"Invalid ORDER BY expression: {target!r}"
                    raise sqlspec.exceptions.SQLParsingError(msg)
                try:
                    parsed_items.append(apply_order_modifier(target_expr, desc=mod_desc, nulls=mod_nulls))
                except ValueError as exc:
                    msg = f"Invalid ORDER BY tuple {item!r}: {exc}"
                    raise with_cause(sqlspec.exceptions.SQLParsingError(msg), exc) from exc
            elif isinstance(item, exp.Expr):
                parsed_items.append(item.copy())
            else:
                msg = f"Invalid ORDER BY expression: {item!r}"
                raise sqlspec.exceptions.SQLParsingError(msg)

        current_expr = self._current_expression()
        new_expr: exp.Expr = current_expr
        for parsed_item in parsed_items:
            order_expr = apply_direction(parsed_item, desc, resolved_nulls)
            if isinstance(new_expr, (exp.Select, exp.SetOperation)):
                new_expr = new_expr.order_by(order_expr, copy=False)
            else:
                new_expr = wrap_as_subquery(new_expr).order_by(order_expr, copy=False)

        return self._copy_with_expression(new_expr)

    def limit(self, value: int) -> "SQL":
        """Add LIMIT clause to the SQL statement.

        Args:
            value: Maximum number of rows to return

        Returns:
            New SQL instance with LIMIT applied
        """
        expression = self._current_expression()
        new_expr = safe_modify_with_cte(expression, lambda e: apply_limit(e, value))
        return self._copy_with_expression(new_expr)

    def offset(self, value: int) -> "SQL":
        """Add OFFSET clause to the SQL statement.

        Args:
            value: Number of rows to skip

        Returns:
            New SQL instance with OFFSET applied
        """
        expression = self._current_expression()
        new_expr = safe_modify_with_cte(expression, lambda e: apply_offset(e, value))
        return self._copy_with_expression(new_expr)

    def paginate(self, page: int, page_size: int) -> "SQL":
        """Add LIMIT and OFFSET for pagination.

        Args:
            page: Page number (1-indexed)
            page_size: Number of items per page

        Returns:
            New SQL instance with LIMIT and OFFSET applied
        """
        if page < 1:
            msg = "paginate page must be >= 1"
            raise sqlspec.exceptions.SQLSpecError(msg)
        if page_size < 1:
            msg = "paginate page_size must be >= 1"
            raise sqlspec.exceptions.SQLSpecError(msg)
        offset_value = (page - 1) * page_size
        expression = self._current_expression()
        new_expr = safe_modify_with_cte(expression, lambda e: apply_offset(apply_limit(e, page_size), offset_value))
        return self._copy_with_expression(new_expr)

    def select_only(self, *columns: "str | exp.Expr", prune_columns: bool | None = None) -> "SQL":
        """Replace SELECT columns with only the specified columns.

        This is useful for narrowing down the columns returned by a query
        without modifying the FROM clause or WHERE conditions.

        Args:
            *columns: Column names or expressions to select
            prune_columns: Remove unused columns from subqueries. When True,
                applies SQLGlot's qualify and pushdown_projections optimizations.
                Defaults to the config's enable_column_pruning setting.

        Returns:
            New SQL instance with only the specified columns
        """
        if not columns:
            return self

        expression = self._current_expression()
        new_expr = safe_modify_with_cte(expression, lambda e: apply_select_only(e, columns))

        should_prune = prune_columns if prune_columns is not None else self._statement_config.enable_column_pruning

        if should_prune:
            if self._statement_config.enable_caching:
                expr_sql = new_expr.sql(dialect=self._dialect)
                cache_key = f"prune:{hashlib.blake2b(expr_sql.encode(), digest_size=16).hexdigest()}"
            else:
                cache_key = None
            new_expr = apply_column_pruning(new_expr, dialect=self._dialect, cache_key=cache_key)

        return self._copy_with_expression(new_expr)

    def explain(self, analyze: bool = False, verbose: bool = False, format: "str | None" = None) -> "SQL":
        """Create an EXPLAIN statement for this SQL.

        Wraps the current SQL statement in an EXPLAIN clause with
        dialect-aware syntax generation.

        Args:
            analyze: Execute the statement and show actual runtime statistics
            verbose: Show additional information
            format: Output format (TEXT, JSON, XML, YAML, TREE, TRADITIONAL)

        Returns:
            New SQL instance containing the EXPLAIN statement
        """
        from sqlspec.builder._explain import Explain

        fmt = None
        if format is not None:
            fmt = ExplainFormat(format.lower())

        options = ExplainOptions(analyze=analyze, verbose=verbose, format=fmt)

        explain_builder = Explain(self, dialect=self._dialect, options=options)
        explained = explain_builder.build()
        if self._positional_parameters:
            explained._positional_parameters = self._positional_parameters.copy()
            explained._original_parameters = self._original_parameters
            explained._is_many = self._is_many
            explained._declared_parameters = self._declared_parameters
            explained._hash = None
        return explained

    def builder(self, dialect: "DialectType | None" = None) -> "QueryBuilder":
        """Create a query builder seeded from this SQL statement.

        Args:
            dialect: Optional SQL dialect override for parsing and rendering.

        Returns:
            QueryBuilder instance initialized with the parsed statement.

        Raises:
            SQLBuilderError: If the statement cannot be parsed.
        """
        if self._is_many:
            msg = "QueryBuilder does not support execute_many SQL statements."
            raise sqlspec.exceptions.SQLBuilderError(msg)

        from sqlspec.builder._base import ExpressionBuilder
        from sqlspec.builder._delete import Delete
        from sqlspec.builder._insert import Insert
        from sqlspec.builder._merge import Merge
        from sqlspec.builder._select import Select
        from sqlspec.builder._update import Update

        builder_dialect = dialect or self._dialect
        lexical_dialect = self._normalize_dialect(builder_dialect)
        converter = self._statement_config.parameter_converter or ParameterConverter(
            self._statement_config.parameter_validator
        )
        raw_params = self.parameters
        raw_sql_for_builder = self._materialized_raw_sql()
        converted_sql, converted_params = converter.convert_placeholder_style(
            raw_sql_for_builder, raw_params, ParameterStyle.NAMED_COLON, is_many=False, dialect=lexical_dialect
        )
        state = self._processed_state

        if (
            self._raw_expression is not None
            and converted_sql == raw_sql_for_builder
            and (builder_dialect == self._dialect)
        ):
            expression = self._raw_expression.copy()
        elif (
            isinstance(state, ProcessedState)
            and state.parsed_expression is not None
            and converted_sql == raw_sql_for_builder
            and builder_dialect == self._dialect
        ):
            expression = state.parsed_expression.copy()
        else:
            try:
                expression = sqlglot.parse_one(converted_sql, dialect=builder_dialect)
            except ParseError as exc:
                msg = f"Failed to parse SQL for builder: {exc}"
                raise with_cause(sqlspec.exceptions.SQLBuilderError(msg), exc) from exc

        base_expression = expression
        ctes: list[exp.CTE] | None = None
        if isinstance(expression, exp.With):
            if expression.this is None:
                msg = "WITH expression does not include a base statement."
                raise sqlspec.exceptions.SQLBuilderError(msg)
            base_expression = expression.this
            ctes = list(expression.expressions)

        builder: QueryBuilder
        if isinstance(base_expression, (exp.Select, exp.Union, exp.Except, exp.Intersect, exp.Values)):
            builder = Select(dialect=builder_dialect)
            builder.set_expression(base_expression)
        elif isinstance(base_expression, exp.Insert):
            builder = Insert(dialect=builder_dialect)
            builder.set_expression(base_expression)
        elif isinstance(base_expression, exp.Update):
            builder = Update(dialect=builder_dialect)
            builder.set_expression(base_expression)
        elif isinstance(base_expression, exp.Delete):
            builder = Delete(dialect=builder_dialect)
            builder.set_expression(base_expression)
        elif isinstance(base_expression, exp.Merge):
            builder = Merge(dialect=builder_dialect)
            builder.set_expression(base_expression)
        else:
            if not isinstance(base_expression, exp.Expression):
                msg = f"Unsupported expression type for builder: {type(base_expression).__name__}"
                raise sqlspec.exceptions.SQLBuilderError(msg)
            builder = ExpressionBuilder(base_expression, dialect=builder_dialect)

        if ctes:
            builder.load_ctes(ctes)

        if type(converted_params) is dict or isinstance(converted_params, Mapping):
            builder.load_parameters(converted_params)
            return builder

        if (
            converted_params
            and isinstance(converted_params, Sequence)
            and not isinstance(converted_params, (str, bytes, bytearray))
        ):
            param_info = converter.validator.extract_parameters(converted_sql, dialect=lexical_dialect)
            param_map: dict[str, Any] = {}
            for index, param in enumerate(param_info):
                if index >= len(converted_params):
                    break
                param_name = param.name or f"param_{param.ordinal}"
                param_map[param_name] = converted_params[index]
            builder.load_parameters(param_map)

        return builder

    @classmethod
    def _create_cached_direct(
        cls, sql: str, config: "StatementConfig", processed_state: "ProcessedState", *, pooled: bool = True
    ) -> "SQL":
        """Create a minimal SQL object for direct (fast-path) execution.

        When ``pooled=False``, allocates via the zero-parameter ``SQL``
        constructor fast path instead of acquiring from ``get_sql_pool()``
        (which would drain the pool without a matching release) or calling
        ``object.__new__`` (unsafe on mypyc extension types, see #1011).
        """
        if pooled:
            stmt = get_sql_pool().acquire()
            stmt._raw_sql = sql
            stmt._statement_config = config
            stmt._dialect = config._normalized_dialect
            stmt._processed_state = processed_state
            stmt._pooled = True
            stmt._is_cache_direct = True
            stmt._is_many = False
            stmt._is_script = False
            stmt._rebind_processor = None
            stmt._in_place_mutation = False
            return stmt
        stmt = SQL(sql, statement_config=config)
        stmt._processed_state = processed_state
        stmt._is_cache_direct = True
        return stmt

    @staticmethod
    def _resolve_processor(config: "StatementConfig") -> "SQLProcessor | None":
        cached_pipeline = config._cached_pipeline
        if (
            config._cached_pipeline_epoch == pipeline._PIPELINE_REGISTRY._epoch
            and isinstance(cached_pipeline, pipeline._StatementPipeline)
            and not cached_pipeline._evicted
        ):
            processor = config._cached_processor
        else:
            processor = None
        if processor is None:
            processor = pipeline.resolve_pipeline_processor(config)
            config._cached_processor = processor
        return processor

    @staticmethod
    def _normalize_dialect(dialect: "DialectType") -> "str | None":
        """Convert dialect to string representation.

        Args:
            dialect: Dialect type, string, or None

        Returns:
            String representation of the dialect or None
        """
        if dialect is None:
            return None
        if isinstance(dialect, str):
            return dialect.strip().lower() or None
        if isinstance(dialect, type) and issubclass(dialect, Dialect):
            return dialect.__name__.lower()
        return type(dialect).__name__.lower()

    def _materialized_raw_sql(self) -> str:
        """Return raw SQL, materializing deferred expression SQL when needed."""
        if self._raw_sql == "" and self._raw_expression is not None:
            dialect = self._dialect
            self._raw_sql = self._raw_expression.sql(dialect=str(dialect) if dialect else None)
        return self._raw_sql

    def _ensure_owned_raw_expression(self) -> "exp.Expr | None":
        """Return an owned raw expression, copying once when currently shared with a cache."""
        expr = self._raw_expression
        if expr is not None and self._raw_expression_is_shared:
            expr = expr.copy()
            self._raw_expression = expr
            self._raw_expression_is_shared = False
        return expr

    def _init_from_sql_object(self, sql_obj: "SQL") -> None:
        """Initialize instance attributes from existing SQL object.

        Args:
            sql_obj: Existing SQL object to copy from
        """
        self._raw_sql = sql_obj.raw_sql
        raw_expr = sql_obj._raw_expression
        if raw_expr is not None:
            sql_obj._raw_expression_is_shared = True
            self._raw_expression_is_shared = True
        self._raw_expression = raw_expr
        self._filters = sql_obj._filters.copy() if sql_obj._filters else None
        self._named_parameters = sql_obj._named_parameters.copy()
        self._positional_parameters = sql_obj._positional_parameters.copy()
        self._sql_param_counters = sql_obj._sql_param_counters.copy() if sql_obj._sql_param_counters else None
        self._is_many = sql_obj.is_many
        self._is_script = sql_obj.is_script
        self._declared_parameters = sql_obj._declared_parameters
        source_state = sql_obj._processed_state
        if isinstance(source_state, ProcessedState):
            self._processed_state = source_state

    @staticmethod
    def _should_auto_detect_many(parameters: tuple) -> bool:
        """Detect execute_many mode from parameter structure.

        Args:
            parameters: Parameter tuple to analyze

        Returns:
            True if parameters indicate batch execution
        """
        return len(parameters) == 1 and is_batch_parameters(parameters[0])

    def _process_parameters(self, *parameters: Any, dialect: "DialectType | None" = None, **kwargs: Any) -> None:
        """Process and organize parameters and filters.

        Args:
            *parameters: Variable parameters and filters
            dialect: SQL dialect override
            **kwargs: Additional named parameters
        """
        if dialect is not None:
            self._dialect = self._normalize_dialect(dialect)

        if "is_script" in kwargs:
            self._is_script = bool(kwargs.pop("is_script"))

        filters = self._extract_filters(parameters)
        if filters:
            if self._filters is None:
                self._filters = filters
            else:
                self._filters.extend(filters)
        self._normalize_parameters(parameters, bool(filters))
        self._named_parameters.update(kwargs)

    @staticmethod
    def _extract_filters(parameters: "tuple[Any, ...]") -> "list[StatementFilter]":
        return [p for p in parameters if is_statement_filter(p)]

    def _add_parameter(self, param: Any) -> None:
        if isinstance(param, dict):
            self._named_parameters.update(param)
        elif isinstance(param, (list, tuple)):
            if self._is_many:
                self._positional_parameters = list(param)
            else:
                self._positional_parameters.extend(param)
        else:
            self._positional_parameters.append(param)

    def _normalize_parameters(self, parameters: "tuple[Any, ...]", has_filter: bool) -> None:
        if not parameters:
            return

        if len(parameters) == 1:
            param = parameters[0]
            if isinstance(param, (str, int, float, bool)) or param is None:
                self._positional_parameters.append(param)
                return

            if has_filter:
                return

            self._add_parameter(param)
            return

        if not has_filter:
            self._positional_parameters.extend(parameters)
            return

        actual_params = [p for p in parameters if not is_statement_filter(p)]
        if not actual_params:
            return

        if len(actual_params) == 1:
            self._add_parameter(actual_params[0])
        else:
            self._positional_parameters.extend(actual_params)

    def _mixed_parameter_inputs(self) -> "tuple[str, dict[str, Any]] | None":
        """Normalize coexisting positional and named values without losing either."""
        positional, named = self._positional_parameters, self._named_parameters
        if not positional or not named or self._is_many:
            return None
        raw = self._materialized_raw_sql()
        infos = self._statement_config.parameter_validator.extract_parameters(raw, dialect=self._dialect)
        ordinal_styles = {ParameterStyle.QMARK, ParameterStyle.POSITIONAL_PYFORMAT}
        index_styles = {ParameterStyle.NUMERIC, ParameterStyle.POSITIONAL_COLON}
        positional_styles = ordinal_styles | index_styles
        styles = {info.style for info in infos if info.style in positional_styles}
        unbound = [info for info in infos if info.style not in positional_styles and info.name not in named]
        if len(styles) > 1 or (styles & index_styles and unbound):
            return None
        selected = [info for info in infos if info.style in positional_styles or info.name not in named]
        if not selected:
            return None
        slots: dict[str, int] = {}
        indexes: list[int] = []
        counter = 0
        for info in selected:
            if info.style in index_styles:
                index = int(info.name or "0") - 1
            elif info.style in ordinal_styles:
                index = counter
                counter += 1
            elif info.name in slots:
                index = slots[info.name]
            else:
                index = counter
                slots[info.name or ""] = index
                counter += 1
            if index < 0 or index >= len(positional):
                return None
            indexes.append(index)
        if not styles & index_styles and counter != len(positional):
            return None
        names = {index: name for name, index in slots.items()}
        used = set(named) | set(slots)
        for index in indexes:
            if index not in names:
                name = f"param_{index}"
                while name in used:
                    name += "_p"
                names[index] = name
                used.add(name)
        for info, index in list(zip(selected, indexes, strict=True))[::-1]:
            if info.style in positional_styles:
                raw = raw[: info.position] + ":" + names[index] + raw[info.position + len(info.placeholder_text) :]
        return raw, {**{name: positional[index] for index, name in names.items()}, **named}

    def _resolve_mixed_parameter_inputs(self) -> "tuple[str, dict[str, Any]] | None":
        mixed = self._mixed_parameter_inputs()
        if mixed is None and self._positional_parameters and self._named_parameters and not self._is_many:
            msg = "Cannot combine positional and named parameters when placeholder styles or counts do not match."
            raise sqlspec.exceptions.SQLSpecError(msg)
        return mixed

    def _rebind_cached_parameters(self, state: "ProcessedState") -> "tuple[str, Any]":
        named = self._named_parameters
        positional = self._positional_parameters
        if positional and named and not self._is_many:
            mixed = self._resolve_mixed_parameter_inputs()
            params: Any = mixed[1] if mixed is not None else (named or positional)
        else:
            params = named or positional
        if self._rebind_processor is None:
            self._rebind_processor = get_rebind_processor(
                self._statement_config.parameter_converter, self._statement_config.parameter_validator
            )
        processor = self._rebind_processor
        rebound_params = processor.transform_cached_parameters(
            params,
            state.parameter_profile,
            self._statement_config.parameter_config,
            input_named_parameters=state.input_named_parameters,
            is_many=self._is_many,
            apply_wrap_types=state.applied_wrap_types,
        )
        compiled_sql = state.compiled_sql
        if self._statement_config.enable_sqlcommenter:
            compiled_sql = format_wire_sqlcomment(compiled_sql, self._statement_config)
        output_transformer = self._statement_config.output_transformer
        if output_transformer:
            compiled_sql, rebound_params = output_transformer(compiled_sql, rebound_params)
        if state.parsed_expression is not None:
            state.expression_is_shared = True
        self._processed_state = self._build_processed_state(
            compiled_sql=compiled_sql,
            execution_parameters=rebound_params,
            parsed_expression=state.parsed_expression,
            operation_type=state.operation_type,
            input_named_parameters=state.input_named_parameters,
            applied_wrap_types=state.applied_wrap_types,
            filter_hash=state.filter_hash,
            parameter_fingerprint=state.parameter_fingerprint,
            parameter_casts=state.parameter_casts,
            parameter_profile=state.parameter_profile,
            operation_profile=state.operation_profile,
            validation_errors=state.validation_errors.copy() if state.validation_errors else None,
            is_many=state.is_many,
            expression_is_shared=state.parsed_expression is not None,
        )
        self._compiled_from_cache = False
        return compiled_sql, rebound_params

    def _can_reuse_cached_state(self, state: "ProcessedState") -> bool:
        config = self._statement_config
        if (
            not config.enable_caching
            or config._has_transformers
            or config._has_output_transformer
            or config._has_uncacheable_transformers
            or config.parameter_config.ast_transformer is not None
        ):
            return False
        cached_fingerprint = state.parameter_fingerprint
        if cached_fingerprint is None:
            return False
        if state.is_many != self._is_many:
            return False
        if state.filter_hash != (hash_filters(self._filters) if self._filters else 0):
            return False
        named = self._named_parameters
        positional = self._positional_parameters
        if positional and named and not self._is_many:
            mixed = self._mixed_parameter_inputs()
            params: Any = mixed[1] if mixed is not None else (named or positional)
        else:
            params = named or positional
        return bool(structural_fingerprint(params, is_many=self._is_many) == cached_fingerprint)

    def _create_empty_copy(self) -> "SQL":
        """Create a shell copy with shared immutable state but empty mutable state."""
        new_sql = SQL("", statement_config=self._statement_config, declared_parameters=self._declared_parameters)
        new_sql._raw_sql = self._raw_sql
        if self._raw_expression is not None:
            self._raw_expression_is_shared = True
            new_sql._raw_expression_is_shared = True
        else:
            new_sql._raw_expression_is_shared = False
        new_sql._raw_expression = self._raw_expression
        new_sql._dialect = self._dialect
        new_sql._is_many = self._is_many
        new_sql._is_script = self._is_script

        source_state = self._processed_state
        if isinstance(source_state, ProcessedState):
            if source_state.parsed_expression is not None:
                source_state.expression_is_shared = True
            new_sql._compiled_from_cache = True
            new_sql._processed_state = source_state
        new_sql._filters = self._filters.copy() if self._filters else None
        new_sql._sql_param_counters = self._sql_param_counters.copy() if self._sql_param_counters else None
        new_sql._rebind_processor = self._rebind_processor

        return new_sql

    def _build_processed_state(
        self,
        *,
        compiled_sql: str,
        execution_parameters: Any,
        parsed_expression: "exp.Expr | None",
        operation_type: "OperationType",
        input_named_parameters: "tuple[str, ...] | None",
        applied_wrap_types: bool,
        filter_hash: int,
        parameter_fingerprint: Any | None,
        parameter_casts: "dict[int, str] | None",
        parameter_profile: "ParameterProfile | None",
        operation_profile: "OperationProfile | None",
        validation_errors: "list[str] | None",
        is_many: bool,
        expression_is_shared: bool = False,
    ) -> "ProcessedState":
        if not self._pooled:
            return ProcessedState(
                compiled_sql,
                execution_parameters,
                parsed_expression,
                operation_type,
                input_named_parameters,
                applied_wrap_types,
                filter_hash,
                parameter_fingerprint,
                parameter_casts,
                validation_errors,
                parameter_profile,
                operation_profile,
                is_many,
                expression_is_shared,
            )
        state = get_processed_state_pool().acquire()
        ProcessedState.__init__(
            state,
            compiled_sql,
            execution_parameters,
            parsed_expression,
            operation_type,
            input_named_parameters,
            applied_wrap_types,
            filter_hash,
            parameter_fingerprint,
            parameter_casts,
            validation_errors,
            parameter_profile,
            operation_profile,
            is_many,
            expression_is_shared,
        )
        return state

    def _handle_compile_failure(self, error: Exception) -> ProcessedState:
        logger.debug("Processing failed, using fallback: %s", error, exc_info=(type(error), error, error.__traceback__))
        mixed = self._mixed_parameter_inputs()
        params = mixed[1] if mixed is not None else self._named_parameters.copy() or self._positional_parameters.copy()
        return self._build_processed_state(
            compiled_sql=mixed[0] if mixed is not None else self._materialized_raw_sql(),
            execution_parameters=params,
            parsed_expression=None,
            operation_type="COMMAND",
            input_named_parameters=(),
            applied_wrap_types=False,
            filter_hash=hash_filters(self._filters) if self._filters else 0,
            parameter_fingerprint=structural_fingerprint(params, is_many=self._is_many),
            parameter_casts=None,
            parameter_profile=ParameterProfile.empty(),
            operation_profile=OperationProfile.empty(),
            validation_errors=[str(error)],
            is_many=self._is_many,
        )

    def _next_parameter_name(self, base_name: str) -> str:
        """Generate unique parameter name with param_ prefix.

        Uses param_ prefix to avoid collision with user-provided parameters.
        Auto-generated parameters are namespaced to prevent conflicts.

        Args:
            base_name: The base name for the parameter

        Returns:
            A unique parameter name that doesn't exist in current parameters
        """
        prefixed_base = f"param_{sanitize_parameter_name(base_name)}"
        counters = self._sql_param_counters
        if counters is None:
            counters = {}
            self._sql_param_counters = counters
        current_index = counters.get(prefixed_base, 0)

        if prefixed_base not in self._named_parameters:
            counters[prefixed_base] = current_index
            return prefixed_base

        next_index = current_index + 1
        candidate = f"{prefixed_base}_{next_index}"

        while candidate in self._named_parameters:
            next_index += 1
            if next_index > _MAX_PARAM_COLLISION_ATTEMPTS:
                return f"{prefixed_base}_{uuid4().hex[:8]}"
            candidate = f"{prefixed_base}_{next_index}"

        counters[prefixed_base] = next_index
        return candidate

    def _get_shared_expression(self) -> "exp.Expr | None":
        """Return the parsed or raw SQLGlot expression without copying; callers must not mutate it."""
        state = self._processed_state
        if isinstance(state, ProcessedState):
            return state.parsed_expression
        return self._raw_expression

    def _parse_raw_sql_expression(self, raw_sql: str) -> "exp.Expr | None":
        """Parse raw SQL into an owned expression, reusing the processor parse cache when enabled."""
        if not raw_sql or not raw_sql.strip():
            return None
        unescaped_sql = unescape_qmark_operator(raw_sql, dialect=self._dialect)[0]
        config = self._statement_config
        if config.enable_caching:
            if config.dialect is None and self._dialect is not None and Dialect.get(self._dialect) is not None:
                config = config._with_dialect(self._dialect)
            processor = SQL._resolve_processor(config)
            if processor is not None:
                return processor.get_parsed_expression(unescaped_sql, self._dialect)
        try:
            parsed = sqlglot.parse_one(unescaped_sql, dialect=self._dialect)
        except ParseError:
            return None
        return parsed if isinstance(parsed, exp.Expr) else None

    def _current_expression(self) -> exp.Expr:
        """Get the current expression or parse the raw SQL.

        Preserves authoring-time parameter names for dynamic query modifiers,
        then falls back to cached parsed expressions. When ``_in_place_mutation``
        is enabled on an owned filter working copy, returns the owned expression
        directly without extra AST copies.

        Returns:
            The SQLGlot expression for this statement
        """
        if self._in_place_mutation and self._raw_expression is not None and not self._raw_expression_is_shared:
            return self._raw_expression
        raw_sql = self._raw_sql
        state = self._processed_state
        if (
            isinstance(state, ProcessedState)
            and (
                state.input_named_parameters
                or self._positional_parameters
                or self._named_parameters
                or not state.parameter_profile.is_empty()
            )
            and self._raw_expression is None
            and raw_sql
            and self._statement_config.enable_parsing
        ):
            parsed = self._parse_raw_sql_expression(raw_sql)
            if parsed is not None:
                return parsed
        parsed_expression = state.parsed_expression if isinstance(state, ProcessedState) else None
        if parsed_expression is not None:
            return parsed_expression.copy()
        raw_expression = self._raw_expression
        if raw_expression is not None:
            return raw_expression.copy()
        if not self._statement_config.enable_parsing:
            return self._wrapped_raw_sql_expression(raw_sql)
        parsed = self._parse_raw_sql_expression(raw_sql)
        if parsed is not None:
            return parsed
        return self._wrapped_raw_sql_expression(raw_sql)

    def _wrapped_raw_sql_expression(self, raw_sql: str) -> exp.Expr:
        if not raw_sql.strip():
            msg = "Cannot build an expression from an empty SQL statement."
            raise sqlspec.exceptions.SQLParsingError(msg)
        try:
            return (
                exp
                .Select()
                .select("*")
                .from_("(" + unescape_qmark_operator(raw_sql, dialect=self._dialect)[0] + ") AS filtered")
            )
        except ParseError as exc:
            msg = f"Failed to parse SQL statement: {exc}"
            raise with_cause(sqlspec.exceptions.SQLParsingError(msg), exc) from exc

    def _filter_expression(self) -> exp.Expr:
        """Return a mutable expression copy for statement filters.

        Filter implementations may modify the returned expression in place. The
        expression is detached from cached processed state and raw expressions.
        """
        return self._current_expression()

    def _copy_with_expression(self, new_expr: "exp.Expr") -> "SQL":
        """Create a new SQL instance with a modified expression.

        Args:
            new_expr: The new SQLGlot expression

        Returns:
            New SQL instance with the expression and copied state
        """
        if self._in_place_mutation:
            self._raw_expression = new_expr
            self._raw_expression_is_shared = False
            self._raw_sql = ""
            self._processed_state = Empty
            self._compiled_from_cache = False
            self._hash = None
            return self
        return self._copy_base(new_expr)

    def _copy_with_expression_and_params(
        self, new_expr: "exp.Expr", named_params: "Mapping[str, Any] | None" = None
    ) -> "SQL":
        """Create a new SQL instance with a modified expression and optional named parameters.

        Args:
            new_expr: The new SQLGlot expression
            named_params: Optional named parameters to merge into the copy

        Returns:
            New SQL instance with the expression and named parameters applied
        """
        if self._in_place_mutation:
            self._raw_expression = new_expr
            self._raw_expression_is_shared = False
            self._raw_sql = ""
            self._processed_state = Empty
            self._compiled_from_cache = False
            self._hash = None
            if named_params:
                self._named_parameters.update(named_params)
            return self
        new_sql = self._copy_base(new_expr)
        if named_params:
            new_sql._named_parameters.update(named_params)
        return new_sql

    def _apply_filters(self, filters: "Sequence[StatementFilter]") -> "SQL":
        """Apply a sequence of statement filters using at most one owned AST clone.

        Clones or parses the statement AST once (reusing the processor parse
        cache when caching is enabled) and mutates the owned working copy in
        place across subsequent filters without mutating ``self`` or any shared
        cached expression.

        Args:
            filters: Ordered sequence of statement filters to apply.

        Returns:
            New SQL instance with all filters applied, or ``self`` when empty.
        """
        if not filters:
            return self
        ordered_filters = _order_filters_by_phase(filters)
        cache_key = self._filtered_cache_key(ordered_filters)
        if cache_key is None:
            return self._build_filtered(ordered_filters)
        cache = get_cache()
        cached = cache.get_builder(cache_key)
        if cached is not None:
            return self._rebind_filtered(cached[0], cached[1], ordered_filters)
        result = self._build_filtered(ordered_filters)
        expression = result._raw_expression
        if expression is not None:
            sql_text = result._materialized_raw_sql()
            result._raw_expression_is_shared = True
            cache.put_builder(cache_key, (sql_text, expression))
        return result

    def _filtered_cache_key(self, filters: "Sequence[StatementFilter]") -> "tuple[Any, ...] | None":
        """Return the cache key for this statement plus filters, or None when it cannot be reused."""
        raw_sql = self._raw_sql
        config = self._statement_config
        if (
            not raw_sql
            or self._filters
            or self._is_many
            or self._is_script
            or self._is_cache_direct
            or (self._raw_expression is not None and not self._raw_expression_is_shared)
            or not config.enable_caching
            or config._has_transformers
            or config._has_uncacheable_transformers
            or config._has_output_transformer
            or config.enable_sqlcommenter
            or bool(config.statement_transformers)
            or config.enable_expression_simplification
            or config.enable_column_pruning
            or config.parameter_config.ast_transformer is not None
            or config.parameter_config.needs_static_script_compilation
        ):
            return None
        shapes = filter_shapes(filters)
        if shapes is None:
            return None
        return (
            "filters",
            raw_sql,
            self._dialect,
            config.enable_parsing,
            tuple(self._named_parameters),
            len(self._positional_parameters),
            shapes,
        )

    def _rebind_filtered(self, sql_text: str, expression: exp.Expr, filters: "Sequence[StatementFilter]") -> "SQL":
        """Return a copy that reuses filtered SQL and binds the values of ``filters``."""
        rebound = self._copy_base(expression)
        rebound._raw_expression_is_shared = True
        rebound._raw_sql = sql_text
        named = rebound._named_parameters
        for filter_obj in filters:
            _, parameters = filter_obj.extract_parameters()
            if not parameters:
                continue
            names = filter_obj._resolve_parameter_conflicts(rebound, list(parameters))
            named.update(zip(names, parameters.values(), strict=True))
        return rebound

    def _build_filtered(self, filters: "Sequence[StatementFilter]") -> "SQL":
        if len(filters) == 1:
            return filters[0].append_to_statement(self)

        seed: str | exp.Expr = self._raw_expression if self._raw_expression is not None else self._raw_sql
        working = self._copy_base(seed)
        if self._raw_expression is None:
            source_state = self._processed_state
            if (
                isinstance(source_state, ProcessedState)
                and source_state.parsed_expression is not None
                and not (
                    source_state.input_named_parameters
                    or self._positional_parameters
                    or self._named_parameters
                    or not source_state.parameter_profile.is_empty()
                )
            ):
                source_state.expression_is_shared = True
                working._raw_expression = source_state.parsed_expression
                working._raw_expression_is_shared = True
        working._in_place_mutation = True
        try:
            last_index = len(filters) - 1
            for index, filter_obj in enumerate(filters):
                result = filter_obj.append_to_statement(working)
                if result is not working:
                    working._in_place_mutation = False
                    if index == last_index:
                        return result
                    result_seed: str | exp.Expr = (
                        result._raw_expression if result._raw_expression is not None else result._raw_sql
                    )
                    working = result._copy_base(result_seed)
                    working._in_place_mutation = True
        finally:
            working._in_place_mutation = False
        return working

    def _take_pending_filters(self) -> "tuple[SQL, list[StatementFilter]]":
        if not self._filters:
            return self, []
        copied = self._copy_base(self._raw_expression or self._raw_sql)
        copied._filters = None
        return copied, self._filters.copy()

    def _copy_base(self, statement_seed: "str | exp.Expr") -> "SQL":
        if isinstance(statement_seed, str):
            new_sql = SQL(
                statement_seed, statement_config=self._statement_config, declared_parameters=self._declared_parameters
            )
        else:
            new_sql = SQL("", statement_config=self._statement_config, declared_parameters=self._declared_parameters)
            new_sql._raw_expression = statement_seed
            if self._raw_expression is not None and statement_seed is self._raw_expression:
                self._raw_expression_is_shared = True
                new_sql._raw_expression_is_shared = True
        new_sql._dialect = self._dialect
        if self._filters:
            new_sql._filters = self._filters.copy()
        if self._named_parameters:
            new_sql._named_parameters = self._named_parameters.copy()
        if self._positional_parameters:
            new_sql._positional_parameters = self._positional_parameters.copy()
        if self._sql_param_counters:
            new_sql._sql_param_counters = self._sql_param_counters.copy()
        new_sql._original_parameters = self._original_parameters
        new_sql._is_many = self._is_many
        new_sql._is_script = self._is_script
        return new_sql

    def _apply_where_expr(self, condition_expr: exp.Expr) -> exp.Expr:
        current_expr = self._current_expression()
        return SQL._apply_where_to_expression(current_expr, condition_expr)

    @staticmethod
    def _apply_where_to_expression(current_expr: exp.Expr, condition_expr: exp.Expr) -> exp.Expr:
        if (
            not isinstance(condition_expr, exp.Condition)
            or condition_expr.find(exp.Command, exp.DDL, exp.DML, exp.Drop, exp.Alter, exp.TruncateTable) is not None
        ):
            msg = f"WHERE condition must be an expression, got {type(condition_expr).__name__}"
            raise sqlspec.exceptions.SQLParsingError(msg)

        if isinstance(current_expr, (exp.Select, exp.Update, exp.Delete)) or (
            not isinstance(current_expr, (exp.Query, exp.Values)) and supports_where(current_expr)
        ):
            return current_expr.where(condition_expr, copy=False)
        return wrap_as_subquery(current_expr).where(condition_expr, copy=False)

    @staticmethod
    def _parse_order_item(order_item: str, dialect: "str | None", enable_parsing: bool) -> exp.Expr:
        """Parse a single ORDER BY item string into a SQLGlot expression."""
        if "\x00" in order_item or contains_statement_terminator(order_item, dialect):
            msg = "ORDER BY item must not contain NUL characters or statement separators"
            raise sqlspec.exceptions.SQLParsingError(msg)
        normalized = order_item.strip()
        if not normalized:
            return exp.column(order_item, copy=False)
        if parse_order_modifier(normalized) is not None:
            msg = (
                f"Invalid ORDER BY expression {order_item!r}: {normalized!r} specifies a sort direction without a column. "
                "Pass a column before it (such as order_by('col', 'desc') or order_by('col DESC')), "
                "or quote the identifier or pass an expression for a column literally named 'asc' or 'desc'."
            )
            raise sqlspec.exceptions.SQLParsingError(msg)

        if enable_parsing:
            try:
                parsed = sqlglot.parse_one(normalized, dialect=dialect, into=exp.Ordered)
            except (ParseError, TokenError):
                parsed = None
            if parsed is not None:
                if parsed.find(exp.Command, exp.DDL, exp.DML, exp.Transaction) is not None:
                    msg = "ORDER BY item must be an ordering expression"
                    raise sqlspec.exceptions.SQLParsingError(msg)
                return default_nulls(parsed, normalized, dialect)

        parts = normalized.rsplit(None, 1)
        if len(parts) == _ORDER_PARTS_COUNT and parts[1].lower() in {"asc", "desc"}:
            base_expr = exp.column(parts[0], copy=False) if parts[0] else exp.column(normalized, copy=False)
            return ordered(base_expr, desc=parts[1].lower() == "desc")

        return exp.column(normalized, copy=False)

    @staticmethod
    def _raw_condition(condition: str, dialect: "str | None" = None) -> exp.Expr:
        """Wrap an unparsed condition fragment, requiring it to be a single expression."""
        if contains_statement_terminator(condition, dialect) or _STATEMENT_START_RE.match(condition) is not None:
            msg = "WHERE condition must be a single expression without statement separators"
            raise sqlspec.exceptions.SQLParsingError(msg)
        return exp.Paren(this=exp.Var(this=condition))

    def _where_condition(self, condition: exp.Expr) -> "SQL":
        expression = self._current_expression()
        new_expr = safe_modify_with_cte(expression, lambda e: apply_where(e, condition))
        return self._copy_with_expression(new_expr)

    def _where_comparison(self, column: "str | exp.Column", value: Any, condition_factory: "ConditionFactory") -> "SQL":
        col_name = extract_column_name(column)
        param_name = self._next_parameter_name(col_name)
        condition = create_condition(column, param_name, condition_factory)
        new_sql = self._where_condition(condition)
        new_sql._named_parameters[param_name] = value
        return new_sql

    def _where_sequence_membership(
        self,
        column: "str | exp.Column",
        values: "Sequence[Any]",
        parameter_suffix: str,
        condition_factory: "Callable[[str | exp.Column, list[str]], exp.Expr]",
        *,
        empty_is_false: bool,
    ) -> "SQL":
        if not values:
            if not empty_is_false:
                return self
            false_condition = exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(0))
            return self._where_condition(false_condition)

        col_name = extract_column_name(column)
        param_names: list[str] = []
        param_values: dict[str, Any] = {}
        for index, value in enumerate(values):
            param_name = self._next_parameter_name(f"{col_name}_{parameter_suffix}_{index}")
            param_names.append(param_name)
            param_values[param_name] = value

        condition = condition_factory(column, param_names)
        new_sql = self._where_condition(condition)
        new_sql._named_parameters.update(param_values)
        return new_sql


@mypyc_attr(allow_interpreted_subclasses=False)
class StatementConfig:
    """Configuration for SQL statement processing.

    Controls SQL parsing, validation, transformations, parameter handling,
    and other processing options for SQL statements.
    """

    __slots__ = (
        *SQL_CONFIG_SLOTS,
        "_cached_pipeline",
        "_cached_pipeline_epoch",
        "_cached_processor",
        "_dialect_variants",
        "_has_output_transformer",
        "_has_transformers",
        "_has_uncacheable_transformers",
        "_normalized_dialect",
        "_script_variant",
        "_user_statement_transformers",
    )

    def __init__(
        self,
        parameter_config: "ParameterStyleConfig | None" = None,
        enable_parsing: bool = True,
        enable_validation: bool = True,
        enable_transformations: bool = True,
        enable_analysis: bool = False,
        enable_expression_simplification: bool = False,
        enable_column_pruning: bool = False,
        enable_parameter_type_wrapping: bool = True,
        enable_caching: bool = True,
        parameter_converter: "ParameterConverter | None" = None,
        parameter_validator: "ParameterValidator | None" = None,
        dialect: "DialectType | None" = None,
        execution_mode: "str | None" = None,
        execution_args: "dict[str, Any] | None" = None,
        output_transformer: "Callable[[str, Any], tuple[str, Any]] | None" = None,
        statement_transformers: "Sequence[Callable[[exp.Expr, Any], tuple[exp.Expr, Any]]] | None" = None,
        enable_sqlcommenter: bool = False,
        sqlcommenter_attributes: "dict[str, str | None] | None" = None,
        sqlcommenter_enable_traceparent: bool = False,
        sqlcommenter_enable_context: bool = False,
    ) -> None:
        """Initialize StatementConfig.

        Args:
            parameter_config: Parameter style configuration
            enable_parsing: Enable SQL parsing
            enable_validation: Run SQL validators
            enable_transformations: Apply SQL transformers
            enable_analysis: Run SQL analyzers
            enable_expression_simplification: Apply expression simplification
            enable_column_pruning: Remove unused columns from subqueries during select_only
            enable_parameter_type_wrapping: Wrap parameters with type information
            enable_caching: Cache processed SQL statements
            parameter_converter: Handles parameter style conversions
            parameter_validator: Validates parameter usage and styles
            dialect: SQL dialect
            execution_mode: Special execution mode
            execution_args: Arguments for special execution modes
            output_transformer: Optional output transformation function
            statement_transformers: Optional AST transformers executed during compilation
            enable_sqlcommenter: Auto-append Google SQLCommenter attributes to SQL
            sqlcommenter_attributes: Static key-value pairs for SQLCommenter comments
            sqlcommenter_enable_traceparent: Auto-populate W3C traceparent from OpenTelemetry
            sqlcommenter_enable_context: Read request-scoped attrs from SQLCommenterContext
        """
        self.enable_parsing = enable_parsing
        self.enable_validation = enable_validation
        self.enable_transformations = enable_transformations
        self.enable_analysis = enable_analysis
        self.enable_expression_simplification = enable_expression_simplification
        self.enable_column_pruning = enable_column_pruning
        self.enable_parameter_type_wrapping = enable_parameter_type_wrapping
        self.enable_caching = enable_caching
        if parameter_converter is None:
            if parameter_validator is None:
                parameter_validator = ParameterValidator()
            self.parameter_converter = ParameterConverter(parameter_validator)
        else:
            self.parameter_converter = parameter_converter

        if parameter_validator is None:
            self.parameter_validator = self.parameter_converter.validator
        else:
            self.parameter_validator = parameter_validator
            self.parameter_converter.validator = parameter_validator
        self.parameter_config = parameter_config or ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
        )

        self.dialect = dialect
        self.execution_mode = execution_mode
        self.execution_args = execution_args
        self.enable_sqlcommenter = enable_sqlcommenter
        self.sqlcommenter_attributes = sqlcommenter_attributes
        self.sqlcommenter_enable_traceparent = sqlcommenter_enable_traceparent
        self.sqlcommenter_enable_context = sqlcommenter_enable_context
        self.output_transformer = output_transformer

        self._user_statement_transformers = tuple(statement_transformers) if statement_transformers else ()
        all_transformers: list[Callable[..., Any]] = list(self._user_statement_transformers)
        if enable_sqlcommenter:
            effective_attrs = dict(sqlcommenter_attributes) if sqlcommenter_attributes else {}
            if "db_driver" not in effective_attrs and dialect:
                effective_attrs["db_driver"] = resolve_db_system(str(dialect))
            self.sqlcommenter_attributes = effective_attrs or None

            sc_transformer = create_sqlcommenter_statement_transformer(
                attributes=effective_attrs,
                enable_traceparent=sqlcommenter_enable_traceparent,
                enable_context=sqlcommenter_enable_context,
            )
            all_transformers.append(sc_transformer)

        self.statement_transformers = tuple(all_transformers)
        self._fingerprint_cache: str | None = None
        self._hash_cache: int | None = None
        self._is_frozen = False
        self._cached_pipeline: pipeline._StatementPipeline | None = None
        self._cached_pipeline_epoch: int = 0
        self._cached_processor: SQLProcessor | None = None
        self._dialect_variants: dict[str, StatementConfig] | None = None
        self._normalized_dialect: str | None = SQL._normalize_dialect(dialect)
        self._script_variant: StatementConfig | None = None
        self._has_transformers = bool(self._user_statement_transformers)
        self._has_output_transformer = self.output_transformer is not None
        self._has_uncacheable_transformers = StatementConfig._config_has_uncacheable_transformers(
            self.parameter_config, self.output_transformer, self.statement_transformers
        )

    def __hash__(self) -> int:
        """Hash based on configuration settings."""
        if self._hash_cache is None:
            self._hash_cache = hash((
                self.enable_parsing,
                self.enable_validation,
                self.enable_transformations,
                self.enable_analysis,
                self.enable_expression_simplification,
                self.enable_column_pruning,
                self.enable_parameter_type_wrapping,
                self.enable_caching,
                str(self.dialect),
                hash(self.parameter_config),
                self.execution_mode,
                self.output_transformer,
                self.statement_transformers,
            ))
        return self._hash_cache

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor so copy/pickle work on mypyc native classes."""
        return (
            StatementConfig,
            (
                self.parameter_config,
                self.enable_parsing,
                self.enable_validation,
                self.enable_transformations,
                self.enable_analysis,
                self.enable_expression_simplification,
                self.enable_column_pruning,
                self.enable_parameter_type_wrapping,
                self.enable_caching,
                self.parameter_converter,
                self.parameter_validator,
                self.dialect,
                self.execution_mode,
                self.execution_args,
                self.output_transformer,
                self._user_statement_transformers,
                self.enable_sqlcommenter,
                self.sqlcommenter_attributes,
                self.sqlcommenter_enable_traceparent,
                self.sqlcommenter_enable_context,
            ),
        )

    def __repr__(self) -> str:
        """String representation of the StatementConfig instance."""
        field_strs = [
            f"parameter_config={self.parameter_config!r}",
            f"enable_parsing={self.enable_parsing!r}",
            f"enable_validation={self.enable_validation!r}",
            f"enable_transformations={self.enable_transformations!r}",
            f"enable_analysis={self.enable_analysis!r}",
            f"enable_expression_simplification={self.enable_expression_simplification!r}",
            f"enable_column_pruning={self.enable_column_pruning!r}",
            f"enable_parameter_type_wrapping={self.enable_parameter_type_wrapping!r}",
            f"enable_caching={self.enable_caching!r}",
            f"parameter_converter={self.parameter_converter!r}",
            f"parameter_validator={self.parameter_validator!r}",
            f"dialect={self.dialect!r}",
            f"execution_mode={self.execution_mode!r}",
            f"execution_args={self.execution_args!r}",
            f"output_transformer={self.output_transformer!r}",
            f"statement_transformers={self.statement_transformers!r}",
        ]
        return f"{self.__class__.__name__}({', '.join(field_strs)})"

    def __eq__(self, other: object) -> bool:
        """Equality comparison."""
        if not isinstance(other, type(self)):
            return False

        if self.parameter_config != other.parameter_config:
            return False

        return (
            self.enable_parsing == other.enable_parsing
            and self.enable_validation == other.enable_validation
            and self.enable_transformations == other.enable_transformations
            and self.enable_analysis == other.enable_analysis
            and self.enable_expression_simplification == other.enable_expression_simplification
            and self.enable_column_pruning == other.enable_column_pruning
            and self.enable_parameter_type_wrapping == other.enable_parameter_type_wrapping
            and self.enable_caching == other.enable_caching
            and self.dialect == other.dialect
            and self.execution_mode == other.execution_mode
            and self.execution_args == other.execution_args
            and self.output_transformer == other.output_transformer
            and self.statement_transformers == other.statement_transformers
        )

    def freeze(self) -> None:
        """Mark the configuration as immutable to enable caching."""
        self._is_frozen = True

    def replace(self, **kwargs: Any) -> "StatementConfig":
        """Immutable update pattern.

        Args:
            **kwargs: Attributes to update

        Returns:
            New StatementConfig instance with updated attributes
        """
        for key in kwargs:
            if key not in _PUBLIC_CONFIG_FIELDS:
                msg = f"{key!r} is not a field in {type(self).__name__}"
                raise TypeError(msg)

        current_kwargs: dict[str, Any] = {
            "parameter_config": self.parameter_config,
            "enable_parsing": self.enable_parsing,
            "enable_validation": self.enable_validation,
            "enable_transformations": self.enable_transformations,
            "enable_analysis": self.enable_analysis,
            "enable_expression_simplification": self.enable_expression_simplification,
            "enable_column_pruning": self.enable_column_pruning,
            "enable_parameter_type_wrapping": self.enable_parameter_type_wrapping,
            "enable_caching": self.enable_caching,
            "parameter_converter": self.parameter_converter,
            "parameter_validator": self.parameter_validator,
            "dialect": self.dialect,
            "execution_mode": self.execution_mode,
            "execution_args": self.execution_args,
            "output_transformer": self.output_transformer,
            "statement_transformers": self._user_statement_transformers,
            "enable_sqlcommenter": self.enable_sqlcommenter,
            "sqlcommenter_attributes": self.sqlcommenter_attributes,
            "sqlcommenter_enable_traceparent": self.sqlcommenter_enable_traceparent,
            "sqlcommenter_enable_context": self.sqlcommenter_enable_context,
        }
        current_kwargs.update(kwargs)
        if "parameter_validator" in kwargs and "parameter_converter" not in kwargs:
            new_validator = kwargs["parameter_validator"]
            if new_validator is not None and new_validator is not self.parameter_converter.validator:
                current_kwargs["parameter_converter"] = ParameterConverter(new_validator)
        return type(self)(**current_kwargs)

    def _with_dialect(self, dialect: str) -> "StatementConfig":
        """Return this configuration with ``dialect`` set.

        Frozen configurations reuse one derived configuration per dialect, so its cached fingerprint and
        processing caches carry over between statements.

        Args:
            dialect: SQLGlot dialect name.

        Returns:
            Configuration whose ``dialect`` is ``dialect``.
        """
        if not self._is_frozen:
            return self.replace(dialect=dialect)
        variants = self._dialect_variants
        if variants is None:
            variants = {}
            self._dialect_variants = variants
        derived = variants.get(dialect)
        if derived is None:
            derived = self.replace(dialect=dialect)
            derived.freeze()
            if len(variants) < _DIALECT_VARIANT_CACHE_MAX_SIZE:
                variants[dialect] = derived
        return derived

    def _with_script_mode(self) -> "StatementConfig":
        """Return this configuration with static script compilation enabled.

        Frozen configurations reuse one derived configuration so its cached fingerprint and
        processing caches carry over between script executions.

        Returns:
            Configuration whose ``parameter_config.needs_static_script_compilation`` is True.
        """
        if self.parameter_config.needs_static_script_compilation:
            return self
        if not self._is_frozen:
            return self.replace(parameter_config=self.parameter_config.replace(needs_static_script_compilation=True))
        derived = self._script_variant
        if derived is None:
            derived = self.replace(parameter_config=self.parameter_config.replace(needs_static_script_compilation=True))
            derived.freeze()
            self._script_variant = derived
        return derived

    @staticmethod
    def _config_has_uncacheable_transformers(
        param_config: "ParameterStyleConfig", output_transformer: Any, statement_transformers: "tuple[Any, ...]"
    ) -> bool:
        if param_config.ast_transformer is not None:
            return True
        if _is_uncacheable_callable(output_transformer) or _is_uncacheable_callable(param_config.output_transformer):
            return True
        return any(_is_uncacheable_callable(transformer) for transformer in statement_transformers)


_DEFAULT_CONFIG_LOCK: Final = _Lock()
_DEFAULT_CONFIG: "StatementConfig | None" = None
_DIALECT_VARIANT_CACHE_MAX_SIZE: Final[int] = 32


def get_default_config() -> StatementConfig:
    """Get default statement configuration.

    Returns:
        Cached StatementConfig singleton with default settings.
    """
    global _DEFAULT_CONFIG
    config = _DEFAULT_CONFIG
    if config is None:
        with _DEFAULT_CONFIG_LOCK:
            config = _DEFAULT_CONFIG
            if config is None:
                config = StatementConfig()
                config.freeze()
                _DEFAULT_CONFIG = config
    return config


def get_default_parameter_config() -> ParameterStyleConfig:
    """Get default parameter configuration.

    Returns:
        ParameterStyleConfig with QMARK style as default
    """
    return ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
    )


Statement: TypeAlias = str | exp.Expr | SQL


def is_batch_parameters(param: Any) -> bool:
    """Return True when a single list argument represents multiple execute_many parameter rows."""
    if not isinstance(param, list) or len(param) <= 1:
        return False
    return isinstance(param[0], (tuple, list, dict))


def _order_filters_by_phase(filters: "Sequence[StatementFilter]") -> "Sequence[StatementFilter]":
    """Order filters into WHERE, ORDER BY, and pagination phases while preserving relative order."""
    if len(filters) <= 1:
        return filters
    max_phase = 0
    in_order = True
    for filter_obj in filters:
        phase = 2 if isinstance(filter_obj, PaginationFilter) else (1 if isinstance(filter_obj, OrderByFilter) else 0)
        if phase < max_phase:
            in_order = False
            break
        max_phase = phase
    if in_order:
        return filters
    where_filters: list[StatementFilter] = []
    order_filters: list[StatementFilter] = []
    page_filters: list[StatementFilter] = []
    for filter_obj in filters:
        if isinstance(filter_obj, PaginationFilter):
            page_filters.append(filter_obj)
        elif isinstance(filter_obj, OrderByFilter):
            order_filters.append(filter_obj)
        else:
            where_filters.append(filter_obj)
    return (*where_filters, *order_filters, *page_filters)


def _rebuild_sql(
    raw_sql: str,
    original_parameters: "tuple[Any, ...]",
    filters: "tuple[Any, ...]",
    statement_config: "StatementConfig",
    is_many: bool,
    is_script: bool,
    named_parameters: "dict[str, Any]",
    declared_parameters: "tuple[ParameterDeclaration, ...]",
) -> "SQL":
    """Reconstruct a SQL instance from pickled / deepcopied state."""
    new_sql = SQL(
        raw_sql,
        *original_parameters,
        statement_config=statement_config,
        is_many=is_many,
        declared_parameters=declared_parameters,
    )
    new_sql._filters = list(filters) if filters else None
    if named_parameters:
        new_sql._named_parameters.update(named_parameters)
    if is_script:
        new_sql._is_script = True
    return new_sql


def _is_uncacheable_callable(func: Any) -> bool:
    pending: list[Any] = [func]
    seen_ids: set[int] = set()
    while pending:
        current = pending.pop()
        if current is None:
            continue
        obj_id = id(current)
        if obj_id in seen_ids:
            continue
        seen_ids.add(obj_id)
        if isinstance(current, (FunctionType, BuiltinFunctionType)):
            qualname = getattr(current, "__qualname__", "") or ""
            if "<locals>" in qualname or getattr(current, "__closure__", None) is not None:
                return True
            continue
        if isinstance(current, MethodType):
            pending.append(current.__self__)
            pending.append(current.__func__)
            continue
        if isinstance(current, partial):
            return True
        current_type = type(current)
        if (
            getattr(current_type, "__hash__", None) is object.__hash__
            or getattr(current_type, "__eq__", None) is object.__eq__
        ):
            return True
    return False
