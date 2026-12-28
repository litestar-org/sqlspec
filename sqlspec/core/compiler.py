"""SQL compilation and caching.

Components:
    - CompiledSQL: Immutable compilation result
    - SQLProcessor: SQL compiler with caching
    - Parameter processing via ParameterProcessor
"""

import logging
import re
import sys
from collections import OrderedDict
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, final

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import Dialect
from sqlglot import expressions as exp
from sqlglot.errors import ParseError

import sqlspec.exceptions
from sqlspec.core.parameters._alignment import validate_parameter_alignment
from sqlspec.core.parameters._processor import ParameterProcessor, structural_fingerprint, value_fingerprint
from sqlspec.core.parameters._types import ParameterProfile
from sqlspec.core.sqlcommenter import _append_comment, _comment_attributes, _NoOpSQLCommenterTransformer
from sqlspec.exceptions import with_cause
from sqlspec.utils.logging import get_logger, log_with_context, suppress_erroneous_sqlglot_log_messages
from sqlspec.utils.type_guards import get_value_attribute

if TYPE_CHECKING:
    from sqlspec.core.statement import StatementConfig

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]


__all__ = (
    "OPERATION_PROFILE_SLOTS",
    "PROCESSED_STATE_SLOTS",
    "CompiledSQL",
    "OperationProfile",
    "OperationType",
    "ProcessedState",
    "SQLProcessor",
    "is_copy_from_operation",
    "is_copy_operation",
    "is_copy_to_operation",
)

OPERATION_PROFILE_SLOTS: Final[tuple[str, ...]] = ("is_read_only", "modifies_rows", "returns_rows")
PROCESSED_STATE_SLOTS: Final[tuple[str, ...]] = (
    "compiled_sql",
    "execution_parameters",
    "expression_is_shared",
    "parsed_expression",
    "operation_type",
    "input_named_parameters",
    "applied_wrap_types",
    "filter_hash",
    "parameter_fingerprint",
    "parameter_casts",
    "parameter_profile",
    "operation_profile",
    "validation_errors",
    "is_many",
)

VOLATILE_FUNCTIONS: Final[frozenset[str]] = frozenset({
    "NEXTVAL",
    "SETVAL",
    "CURRVAL",
    "LASTVAL",
    "GET_LOCK",
    "RELEASE_LOCK",
    "RELEASE_ALL_LOCKS",
    "SLEEP",
    "PG_SLEEP",
    "PG_SLEEP_FOR",
    "PG_SLEEP_UNTIL",
    "PG_TERMINATE_BACKEND",
    "PG_CANCEL_BACKEND",
    "PG_RELOAD_CONF",
    "PG_ROTATE_LOGFILE",
    "LO_CREAT",
    "LO_CREATE",
    "LO_UNLINK",
    "LO_IMPORT",
    "LO_EXPORT",
    "SET_CONFIG",
    "TXID_CURRENT",
    "PG_CURRENT_XACT_ID",
    "PG_NOTIFY",
    "DBLINK_EXEC",
    "PG_SWITCH_WAL",
    "PG_CREATE_RESTORE_POINT",
    "PG_CREATE_LOGICAL_REPLICATION_SLOT",
    "PG_LOGICAL_EMIT_MESSAGE",
    "PG_EXPORT_SNAPSHOT",
    "PG_STAT_RESET",
    "PG_PROMOTE",
    "GIN_CLEAN_PENDING_LIST",
    "PG_REPLICATION_SLOT_ADVANCE",
    "PG_COPY_LOGICAL_REPLICATION_SLOT",
    "PG_COPY_PHYSICAL_REPLICATION_SLOT",
    "PG_SYNC_REPLICATION_SLOTS",
    "PG_LOG_BACKEND_MEMORY_CONTEXTS",
    "PG_SIGNAL_BACKEND",
    "PG_STAT_CLEAR_SNAPSHOT",
    "PG_BACKUP_START",
    "PG_BACKUP_STOP",
    "PG_START_BACKUP",
    "PG_STOP_BACKUP",
    "PG_LOGICAL_SLOT_GET_CHANGES",
    "PG_LOGICAL_SLOT_GET_BINARY_CHANGES",
    "DBLINK_CONNECT",
    "DBLINK_DISCONNECT",
    "DBLINK_SEND_QUERY",
})
_VOLATILE_FUNCTION_PREFIXES: Final[tuple[str, ...]] = (
    "PG_ADVISORY_",
    "PG_TRY_ADVISORY_",
    "PG_STAT_RESET",
    "PG_REPLICATION_ORIGIN_",
    "PG_CREATE_",
    "PG_DROP_",
    "LO_",
    "BRIN_",
)
_READ_ONLY_DBMS_SESSION_FUNCTIONS: Final[frozenset[str]] = frozenset({
    "UNIQUE_SESSION_ID",
    "IS_ROLE_ENABLED",
    "IS_SESSION_ALIVE",
    "LIST_CONTEXT",
})
_SAFE_COPY_STDOUT_PARAMS: Final[frozenset[str]] = frozenset({
    "FORMAT",
    "DELIMITER",
    "NULL",
    "DEFAULT",
    "HEADER",
    "QUOTE",
    "ESCAPE",
    "FORCE_QUOTE",
    "ENCODING",
})

_MODIFIES_ROWS_AST_TYPES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Into,
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.TruncateTable,
)
_NON_READ_ONLY_AST_TYPES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Lock,
    exp.Into,
    exp.NextValueFor,
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.TruncateTable,
    exp.Command,
    exp.DDL,
    exp.Set,
    exp.LoadData,
)
_READ_ONLY_ROOT_TYPES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Select,
    exp.Union,
    exp.Except,
    exp.Intersect,
    exp.Values,
    exp.Table,
    exp.TableSample,
    exp.Show,
    exp.Describe,
    exp.Copy,
)
_RETURNS_ROWS_ROOT_TYPES: Final[tuple[type[exp.Expr], ...]] = (
    exp.Select,
    exp.Union,
    exp.Except,
    exp.Intersect,
    exp.Values,
    exp.Table,
    exp.TableSample,
    exp.Summarize,
)
_PLACEHOLDER_NAME_RE: Final[re.Pattern[str]] = re.compile(r"[^\W\d]\w*|\d+")
_CAST_SYNTAX_RE: Final[re.Pattern[str]] = re.compile(r"cast|convert", re.IGNORECASE | re.ASCII)
_READ_ONLY_TABLE_HINTS: Final[frozenset[str]] = frozenset({"NOLOCK", "READUNCOMMITTED"})
_READ_ONLY_EXTRA_AST_TYPES: Final[tuple[type[exp.Expr], ...]] = (exp.Column, exp.WithTableHint, exp.Func)
_SAFE_INTERIOR_AST_TYPES: Final[frozenset[type]] = frozenset({
    exp.Identifier,
    exp.Literal,
    exp.Var,
    exp.Star,
    exp.Boolean,
    exp.Null,
    exp.DataType,
    exp.Table,
    exp.Alias,
    exp.TableAlias,
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.And,
    exp.Or,
    exp.Not,
    exp.Paren,
    exp.In,
    exp.Is,
    exp.Where,
    exp.From,
    exp.Join,
    exp.Group,
    exp.Order,
    exp.Ordered,
    exp.Limit,
    exp.Offset,
    exp.Having,
    exp.With,
    exp.CTE,
    exp.Select,
    exp.Subquery,
    exp.Tuple,
    exp.Add,
    exp.Sub,
    exp.Mul,
    exp.Div,
    exp.Neg,
    exp.Distinct,
    exp.Values,
    exp.Between,
    exp.Like,
    exp.ILike,
    exp.Case,
    exp.If,
    exp.Union,
    exp.Intersect,
    exp.Except,
})
_LEAF_AST_TYPES: Final[frozenset[type]] = frozenset({exp.Identifier, exp.Literal, exp.Var, exp.Boolean, exp.Null})
_DIALECT_INSTANCE_CACHE: dict[str, Dialect] = {}
_DIALECT_CACHE_LOCK: Final = _Lock()
_DIALECT_CACHE_LIMIT: Final[int] = 128
_POSITIONAL_NON_INDEXED_STYLES: Final[frozenset[str]] = frozenset({"qmark", "pyformat_positional"})
_BASE_CACHE_KEY_LEN: Final[int] = 3
_GIL_ENABLED_PROBE: Final[Any] = getattr(sys, "_is_gil_enabled", None)
_IS_FREE_THREADED: Final[bool] = callable(_GIL_ENABLED_PROBE) and not bool(_GIL_ENABLED_PROBE())

logger: "logging.Logger" = get_logger("sqlspec.core.compiler")
suppress_erroneous_sqlglot_log_messages()
OperationType = Literal[
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "COPY",
    "COPY_FROM",
    "COPY_TO",
    "EXECUTE",
    "SCRIPT",
    "DDL",
    "PRAGMA",
    "MERGE",
    "COMMAND",
]

OPERATION_TYPE_MAP: Final[dict[type[exp.Expr], OperationType]] = {
    exp.Select: "SELECT",
    exp.Union: "SELECT",
    exp.Except: "SELECT",
    exp.Intersect: "SELECT",
    exp.Summarize: "SELECT",
    exp.Insert: "INSERT",
    exp.Update: "UPDATE",
    exp.Delete: "DELETE",
    exp.Merge: "MERGE",
    exp.LoadData: "INSERT",
    exp.Create: "DDL",
    exp.Drop: "DDL",
    exp.Alter: "DDL",
    exp.TruncateTable: "DDL",
    exp.Grant: "DDL",
    exp.Revoke: "DDL",
    exp.Comment: "DDL",
    exp.Execute: "EXECUTE",
    exp.Pragma: "PRAGMA",
    exp.Command: "COMMAND",
    exp.Set: "COMMAND",
    exp.Show: "COMMAND",
    exp.Describe: "COMMAND",
    exp.Use: "COMMAND",
    exp.Kill: "COMMAND",
    exp.Analyze: "COMMAND",
    exp.Install: "COMMAND",
    exp.Attach: "COMMAND",
    exp.Transaction: "COMMAND",
    exp.Commit: "COMMAND",
    exp.Rollback: "COMMAND",
}

ROW_RETURNING_COMMANDS: Final[frozenset[str]] = frozenset({"EXPLAIN", "SHOW", "DESC", "DESCRIBE"})

ROW_RETURNING_STATEMENT_KEYWORDS: Final[frozenset[str]] = frozenset({"SELECT", "WITH", "VALUES", "TABLE"})
"""Leading keywords of row-returning statements handled on unparsed fallback."""

PLAN_TABLE_EXPLAIN_PREFIX: Final[str] = "PLAN"

COPY_OPERATION_TYPES: Final[tuple[OperationType, ...]] = ("COPY", "COPY_FROM", "COPY_TO")

COPY_FROM_OPERATION_TYPES: Final[tuple[OperationType, ...]] = ("COPY", "COPY_FROM")

COPY_TO_OPERATION_TYPES: Final[tuple[OperationType, ...]] = ("COPY_TO",)


def is_copy_operation(operation_type: "OperationType") -> bool:
    """Determine if the operation corresponds to any PostgreSQL COPY variant.

    Args:
        operation_type: Operation type detected by the compiler.

    Returns:
        True when the operation type represents COPY, COPY FROM, or COPY TO.
    """

    return operation_type in COPY_OPERATION_TYPES


def is_copy_from_operation(operation_type: "OperationType") -> bool:
    """Check if the operation streams data into the database using COPY.

    Args:
        operation_type: Operation type detected by the compiler.

    Returns:
        True for COPY operations that read from client input (COPY FROM).
    """

    return operation_type in COPY_FROM_OPERATION_TYPES


def is_copy_to_operation(operation_type: "OperationType") -> bool:
    """Check if the operation streams data out from the database using COPY.

    Args:
        operation_type: Operation type detected by the compiler.

    Returns:
        True for COPY operations that write to client output (COPY TO).
    """

    return operation_type in COPY_TO_OPERATION_TYPES


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class OperationProfile:
    """Semantic characteristics derived from the parsed SQL expression."""

    __slots__ = OPERATION_PROFILE_SLOTS

    def __init__(self, returns_rows: bool = False, modifies_rows: bool = False, is_read_only: bool = False) -> None:
        self.returns_rows: Final[bool] = returns_rows
        self.modifies_rows: Final[bool] = modifies_rows
        self.is_read_only: Final[bool] = is_read_only

    def __repr__(self) -> str:
        return (
            f"OperationProfile(returns_rows={self.returns_rows!r}, modifies_rows={self.modifies_rows!r}, "
            f"is_read_only={self.is_read_only!r})"
        )

    def __reduce__(self) -> "tuple[type[OperationProfile], tuple[bool, bool, bool]]":
        """Reconstruct via the public constructor for pickle and copy compatibility on compiled builds."""
        return (OperationProfile, (self.returns_rows, self.modifies_rows, self.is_read_only))

    @classmethod
    def empty(cls) -> "OperationProfile":
        return _EMPTY_OPERATION_PROFILE


_OPERATION_PROFILES: Final[tuple[OperationProfile, ...]] = tuple(
    OperationProfile(returns_rows=bool(idx & 4), modifies_rows=bool(idx & 2), is_read_only=bool(idx & 1))
    for idx in range(8)
)
_EMPTY_OPERATION_PROFILE: Final[OperationProfile] = _OPERATION_PROFILES[0]
_EMPTY_PARAMETER_PROFILE: Final[ParameterProfile] = ParameterProfile.empty()
_EMPTY_PARAMETER_CASTS: Final[dict[int, str]] = {}
_EMPTY_VALIDATION_ERRORS: Final[list[str]] = []


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CompiledSQL:
    """Compiled SQL result.

    Contains the result of SQL compilation with information needed for execution.
    Immutable container holding compiled SQL text, processed parameters, operation
    type, and execution metadata.
    """

    __slots__ = (
        "_hash",
        "applied_wrap_types",
        "compiled_sql",
        "execution_parameters",
        "expression",
        "input_named_parameters",
        "operation_profile",
        "operation_type",
        "parameter_casts",
        "parameter_profile",
        "parameter_style",
        "supports_many",
    )

    operation_type: "Final[OperationType]"

    def __init__(
        self,
        compiled_sql: str,
        execution_parameters: Any,
        operation_type: "OperationType",
        expression: "exp.Expr | None" = None,
        parameter_style: str | None = None,
        supports_many: bool = False,
        parameter_casts: "dict[int, str] | None" = None,
        parameter_profile: "ParameterProfile | None" = None,
        operation_profile: "OperationProfile | None" = None,
        input_named_parameters: "tuple[str, ...]" = (),
        applied_wrap_types: bool = False,
    ) -> None:
        """Initialize compiled result.

        Args:
            compiled_sql: SQL string ready for execution
            execution_parameters: Parameters in driver-specific format
            operation_type: SQL operation type (SELECT, INSERT, etc.)
            expression: SQLGlot AST expression
            parameter_style: Parameter style used in compilation
            supports_many: Whether this supports execute_many operations
            parameter_casts: Mapping of parameter positions to cast types
            parameter_profile: Profile describing detected placeholders
            operation_profile: Profile describing semantic characteristics
            input_named_parameters: Original input named parameter order
            applied_wrap_types: Whether type wrapping was applied
        """
        self.compiled_sql: Final[str] = compiled_sql
        self.execution_parameters: Final[Any] = execution_parameters
        self.operation_type = operation_type
        self.expression: Final[exp.Expr | None] = expression
        self.parameter_style: Final[str | None] = parameter_style
        self.supports_many: Final[bool] = supports_many
        self.parameter_casts: Final[dict[int, str]] = parameter_casts or _EMPTY_PARAMETER_CASTS
        self.parameter_profile: Final[ParameterProfile] = (
            parameter_profile if parameter_profile is not None else _EMPTY_PARAMETER_PROFILE
        )
        self.operation_profile: Final[OperationProfile] = (
            operation_profile if operation_profile is not None else _EMPTY_OPERATION_PROFILE
        )
        self.input_named_parameters: Final[tuple[str, ...]] = input_named_parameters
        self.applied_wrap_types: Final[bool] = applied_wrap_types
        self._hash: int | None = None

    def __hash__(self) -> int:
        """Cached hash value."""
        if self._hash is None:
            param_str = str(self.execution_parameters)
            self._hash = hash((self.compiled_sql, param_str, self.operation_type, self.parameter_style))
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Equality comparison."""
        if not isinstance(other, CompiledSQL):
            return False
        return (
            self.compiled_sql == other.compiled_sql
            and self.execution_parameters == other.execution_parameters
            and self.operation_type == other.operation_type
            and self.parameter_style == other.parameter_style
        )

    def __repr__(self) -> str:
        """String representation."""
        return (
            f"CompiledSQL(sql={self.compiled_sql!r}, "
            f"params={self.execution_parameters!r}, "
            f"type={self.operation_type!r})"
        )

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public constructor for pickle and copy compatibility on compiled builds."""
        return (
            CompiledSQL,
            (
                self.compiled_sql,
                self.execution_parameters,
                self.operation_type,
                self.expression,
                self.parameter_style,
                self.supports_many,
                self.parameter_casts,
                self.parameter_profile,
                self.operation_profile,
                self.input_named_parameters,
                self.applied_wrap_types,
            ),
        )


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ProcessedState:
    """Processing results for SQL statements.

    Contains the compiled SQL, execution parameters, parsed expression,
    operation type, and validation errors for a processed SQL statement.
    """

    __slots__ = PROCESSED_STATE_SLOTS
    operation_type: "OperationType"

    def __init__(
        self,
        compiled_sql: str,
        execution_parameters: Any,
        parsed_expression: "exp.Expr | None" = None,
        operation_type: "OperationType" = "COMMAND",
        input_named_parameters: "tuple[str, ...] | None" = None,
        applied_wrap_types: bool = False,
        filter_hash: int = 0,
        parameter_fingerprint: Any | None = None,
        parameter_casts: "dict[int, str] | None" = None,
        validation_errors: "list[str] | None" = None,
        parameter_profile: "ParameterProfile | None" = None,
        operation_profile: "OperationProfile | None" = None,
        is_many: bool = False,
        expression_is_shared: bool = False,
    ) -> None:
        self.compiled_sql = compiled_sql
        self.execution_parameters = execution_parameters
        self.parsed_expression = parsed_expression
        self.operation_type = operation_type
        self.input_named_parameters = input_named_parameters or ()
        self.applied_wrap_types = applied_wrap_types
        self.filter_hash = filter_hash
        self.parameter_fingerprint = parameter_fingerprint
        self.parameter_casts = parameter_casts or _EMPTY_PARAMETER_CASTS
        self.validation_errors = validation_errors or _EMPTY_VALIDATION_ERRORS
        self.parameter_profile = parameter_profile if parameter_profile is not None else _EMPTY_PARAMETER_PROFILE
        self.operation_profile = operation_profile if operation_profile is not None else _EMPTY_OPERATION_PROFILE
        self.is_many = is_many
        self.expression_is_shared = expression_is_shared

    def __hash__(self) -> int:
        return hash((self.compiled_sql, str(self.execution_parameters), self.operation_type))

    def __reduce__(self) -> "tuple[Any, ...]":
        """Reconstruct via the public ctor so copy/pickle work on mypyc native classes."""
        return (
            ProcessedState,
            (
                self.compiled_sql,
                self.execution_parameters,
                self.parsed_expression,
                self.operation_type,
                self.input_named_parameters,
                self.applied_wrap_types,
                self.filter_hash,
                self.parameter_fingerprint,
                self.parameter_casts,
                self.validation_errors,
                self.parameter_profile,
                self.operation_profile,
                self.is_many,
                self.expression_is_shared,
            ),
        )

    def ensure_owned_expression(self) -> "exp.Expr | None":
        """Return an owned SQLGlot expression, copying once if currently shared with a cache."""
        expr = self.parsed_expression
        if expr is not None and self.expression_is_shared:
            expr = expr.copy()
            self.parsed_expression = expr
            self.expression_is_shared = False
        return expr

    def reset(self) -> None:
        """Reset processing state for reuse."""
        self.compiled_sql = ""
        self.execution_parameters = []
        self.parsed_expression = None
        self.operation_type = "COMMAND"
        self.input_named_parameters = ()
        self.applied_wrap_types = False
        self.filter_hash = 0
        self.parameter_fingerprint = None
        self.parameter_casts = _EMPTY_PARAMETER_CASTS
        self.validation_errors = _EMPTY_VALIDATION_ERRORS
        self.parameter_profile = _EMPTY_PARAMETER_PROFILE
        self.operation_profile = _EMPTY_OPERATION_PROFILE
        self.is_many = False
        self.expression_is_shared = False


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SQLProcessor:
    """SQL processor with compilation and caching.

    Processes SQL statements by compiling them into executable format with
    parameter substitution. Includes LRU-style caching for compilation results
    to avoid re-processing identical statements.
    """

    __slots__ = (
        "_cache",
        "_cache_enabled",
        "_cache_hits",
        "_cache_lock",
        "_cache_misses",
        "_cacheable_transformers",
        "_config",
        "_dialect_str",
        "_enable_parameter_type_wrapping",
        "_exec_style",
        "_has_dynamic_commenter",
        "_has_static_commenter",
        "_input_style",
        "_last_mru",
        "_max_cache_size",
        "_parameter_config",
        "_parameter_processor",
        "_parse_cache",
        "_parse_cache_hits",
        "_parse_cache_max_size",
        "_parse_cache_misses",
    )

    def __init__(
        self,
        config: "StatementConfig",
        max_cache_size: int = 1000,
        parse_cache_size: int | None = None,
        parameter_cache_size: int | None = None,
        validator_cache_size: int | None = None,
        cache_enabled: bool = True,
    ) -> None:
        """Initialize processor.

        Args:
            config: Statement configuration
            max_cache_size: Maximum number of compilation results to cache
            parse_cache_size: Maximum number of parsed expressions to cache
            parameter_cache_size: Maximum parameter conversion cache entries
            validator_cache_size: Maximum cached parameter metadata entries
            cache_enabled: Toggle compiled SQL caching (parse/parameter caches remain size-driven)
        """
        self._config: Final[StatementConfig] = config
        parameter_config = config.parameter_config
        self._parameter_config: Final = parameter_config
        self._enable_parameter_type_wrapping: Final[bool] = config.enable_parameter_type_wrapping
        self._cache: OrderedDict[Any, CompiledSQL] = OrderedDict()
        self._max_cache_size: Final[int] = max(max_cache_size, 0)
        compiled_cache_active = cache_enabled and config.enable_caching and self._max_cache_size > 0
        self._cache_enabled: Final[bool] = compiled_cache_active
        parse_cache_max_size = self._max_cache_size if parse_cache_size is None else parse_cache_size
        resolved_parse_cache_max_size = 0 if not config.enable_caching else max(parse_cache_max_size, 0)
        self._parse_cache_max_size: Final[int] = resolved_parse_cache_max_size
        parameter_cache = parameter_cache_size if parameter_cache_size is not None else resolved_parse_cache_max_size
        validator_cache = validator_cache_size if validator_cache_size is not None else parameter_cache
        if not config.enable_caching:
            parameter_cache = 0
            validator_cache = 0
        self._parameter_processor: Final[ParameterProcessor] = ParameterProcessor(
            converter=config.parameter_converter,
            validator=config.parameter_validator,
            cache_max_size=parameter_cache,
            validator_cache_max_size=validator_cache,
        )
        self._cache_hits = 0
        self._cache_misses = 0
        self._cache_lock: Final = _Lock()
        self._parse_cache: OrderedDict[Any, tuple[exp.Expr | None, OperationType, OperationProfile]] = OrderedDict()
        self._parse_cache_hits = 0
        self._parse_cache_misses = 0
        self._last_mru: tuple[tuple[Any, ...], CompiledSQL] | None = None

        self._dialect_str: Final[str | None] = str(config.dialect) if config.dialect else None
        self._input_style: Final[str] = parameter_config.default_parameter_style.value
        default_execution_style = parameter_config.default_execution_parameter_style
        self._exec_style: Final[str] = default_execution_style.value if default_execution_style else self._input_style
        self._has_dynamic_commenter: Final[bool] = bool(
            config.enable_sqlcommenter
            and (config.sqlcommenter_enable_context or config.sqlcommenter_enable_traceparent)
        )
        self._has_static_commenter: Final[bool] = bool(
            config.enable_sqlcommenter and not self._has_dynamic_commenter and config.sqlcommenter_attributes
        )
        statement_transformers = config.statement_transformers
        self._cacheable_transformers: Final[tuple[Any, ...]] = (
            statement_transformers[:-1]
            if statement_transformers and config.enable_sqlcommenter
            else statement_transformers
        )

    @property
    def cache_stats(self) -> "dict[str, int]":
        """Get cache statistics.

        Returns:
            Dictionary with cache statistics
        """
        parameter_stats = self._parameter_processor.cache_stats()
        with self._cache_lock:
            cache_hits = self._cache_hits
            cache_misses = self._cache_misses
            cache_size = len(self._cache)
            parse_hits = self._parse_cache_hits
            parse_misses = self._parse_cache_misses
            parse_size = len(self._parse_cache)

        total_requests = cache_hits + cache_misses
        hit_rate_pct = int((cache_hits / total_requests) * 100) if total_requests > 0 else 0
        parse_total = parse_hits + parse_misses
        parse_hit_rate_pct = int((parse_hits / parse_total) * 100) if parse_total > 0 else 0

        return {
            "hits": cache_hits,
            "misses": cache_misses,
            "size": cache_size,
            "max_size": self._max_cache_size,
            "hit_rate_percent": hit_rate_pct,
            "parse_hits": parse_hits,
            "parse_misses": parse_misses,
            "parse_size": parse_size,
            "parse_max_size": self._parse_cache_max_size,
            "parse_hit_rate_percent": parse_hit_rate_pct,
            "parameter_hits": parameter_stats["hits"],
            "parameter_misses": parameter_stats["misses"],
            "parameter_size": parameter_stats["size"],
            "parameter_max_size": parameter_stats["max_size"],
            "validator_hits": parameter_stats["validator_hits"],
            "validator_misses": parameter_stats["validator_misses"],
            "validator_size": parameter_stats["validator_size"],
            "validator_max_size": parameter_stats["validator_max_size"],
        }

    def compile(
        self,
        sql: str,
        parameters: Any = None,
        is_many: bool = False,
        expression: "exp.Expr | None" = None,
        param_fingerprint: "Any | None" = None,
    ) -> CompiledSQL:
        """Compile SQL statement.

        Args:
            sql: SQL string for compilation
            parameters: Parameter values for substitution
            is_many: Whether this is for execute_many operation
            expression: Pre-parsed SQLGlot expression to reuse
            param_fingerprint: Pre-computed parameter fingerprint.

        Returns:
            CompiledSQL with execution information
        """
        entry, is_hit, _ = self._resolve_compiled(sql, parameters, is_many, expression, param_fingerprint)
        result = (
            self._materialize_cached_result(entry, parameters, is_many)
            if is_hit
            else self._apply_output_transformer(entry)
        )
        return self._apply_dynamic_sqlcommenter(result) if self._has_dynamic_commenter else result

    def compile_to_state(
        self,
        sql: str,
        parameters: Any = None,
        is_many: bool = False,
        expression: "exp.Expr | None" = None,
        param_fingerprint: "Any | None" = None,
        filter_hash: int = 0,
        state_param_fingerprint: "Any | None" = None,
    ) -> ProcessedState:
        """Compile SQL statement directly into a ``ProcessedState``.

        Avoids allocating a throwaway ``CompiledSQL`` wrapper on warm cache hits
        and preserves shared-expression copy-on-write tracking.

        Args:
            sql: SQL string for compilation.
            parameters: Parameter values for substitution.
            is_many: Whether this is for an execute_many operation.
            expression: Pre-parsed SQLGlot expression to reuse.
            param_fingerprint: Pre-computed parameter fingerprint for cache lookups.
            filter_hash: Hash representing applied statement filters.
            state_param_fingerprint: Fingerprint recorded on the returned ``ProcessedState``
                when different from ``param_fingerprint`` (such as static script compilation).

        Returns:
            Populated ``ProcessedState`` ready for statement execution.
        """
        entry, is_hit, resolved_fp = self._resolve_compiled(sql, parameters, is_many, expression, param_fingerprint)
        recorded_fingerprint = state_param_fingerprint if state_param_fingerprint is not None else resolved_fp
        if is_hit:
            return self._build_state_from_cached(entry, parameters, is_many, filter_hash, recorded_fingerprint)
        final_sql = entry.compiled_sql
        final_params = entry.execution_parameters
        output_transformer = self._config.output_transformer
        if output_transformer is not None:
            final_sql, final_params = output_transformer(final_sql, final_params)
        if self._has_dynamic_commenter:
            final_sql = self._apply_dynamic_sqlcommenter_sql(final_sql)
        parsed_expression = entry.expression
        return ProcessedState(
            final_sql,
            final_params,
            parsed_expression,
            entry.operation_type,
            entry.input_named_parameters,
            entry.applied_wrap_types,
            filter_hash,
            recorded_fingerprint,
            entry.parameter_casts,
            None,
            entry.parameter_profile,
            entry.operation_profile,
            is_many,
            parsed_expression is not None,
        )

    def get_parsed_expression(self, sql: str, dialect: "str | None" = None) -> "exp.Expr | None":
        """Parse SQL reusing the parse cache and return an owned mutable AST copy.

        On a parse cache hit, returns a fresh copy of the cached AST so callers
        can mutate it in place without affecting the shared cache entry. On a
        parse cache miss, parses once, stores a separate copy in ``_parse_cache``
        via ``_store_parse_cache``, and returns the freshly parsed AST directly.

        Args:
            sql: SQL text to parse.
            dialect: Optional dialect override; defaults to this processor's dialect.

        Returns:
            Owned SQLGlot expression, or ``None`` if parsing failed or produced no AST.
        """
        dialect_str = dialect if dialect is not None else self._dialect_str
        if self._parse_cache_max_size > 0:
            parse_cache_key = SQLProcessor._make_parse_cache_key(sql, dialect_str)
            parse_cache_entry = self._lookup_parse_cache(parse_cache_key)
            if parse_cache_entry is not None:
                cached_expr = parse_cache_entry[0]
                return cached_expr.copy() if cached_expr is not None else None
            expression, operation_type, operation_profile, _ = self._parse_expression_uncached(
                sql, dialect_str, None, collect_casts=False
            )
            self._store_parse_cache(parse_cache_key, expression, operation_type, operation_profile)
            return expression
        expression, _, _, _ = self._parse_expression_uncached(sql, dialect_str, None, collect_casts=False)
        return expression

    def clear_cache(self) -> None:
        """Clear compilation cache and reset statistics."""
        with self._cache_lock:
            self._cache.clear()
            self._cache_hits = 0
            self._cache_misses = 0
            self._last_mru = None
            self._parse_cache.clear()
            self._parse_cache_hits = 0
            self._parse_cache_misses = 0
        self._parameter_processor.clear_cache()

    def _resolve_compiled(
        self, sql: str, parameters: Any, is_many: bool, expression: "exp.Expr | None", param_fingerprint: "Any | None"
    ) -> "tuple[CompiledSQL, bool, Any]":
        """Resolve a compiled statement via MRU/LRU cache or fresh compilation.

        Promotes LRU entries in ``_cache`` only once the cache has reached
        capacity so working sets that fit below ``_max_cache_size`` avoid
        per-hit ``OrderedDict.move_to_end`` churn.

        Args:
            sql: SQL string for compilation.
            parameters: Parameter values for substitution.
            is_many: Whether this is for an execute_many operation.
            expression: Pre-parsed SQLGlot expression to reuse.
            param_fingerprint: Optional pre-computed parameter fingerprint.

        Returns:
            Tuple of ``(compiled_entry, is_cache_hit, resolved_param_fingerprint)``.
        """
        if (
            not self._cache_enabled
            or self._parameter_config.ast_transformer is not None
            or (self._config._has_transformers and self._config._has_uncacheable_transformers)
            or (self._parameter_config.needs_static_script_compilation and parameters)
        ):
            result, _, _ = self._compile_statement(sql, parameters, is_many, expression, param_fingerprint=None)
            return result, False, param_fingerprint

        if param_fingerprint is None:
            param_fingerprint = self._parameter_fingerprint(parameters, is_many)

        cache_key: tuple[Any, ...] | None = (
            None if expression is None else (sql, param_fingerprint, is_many, hash(expression))
        )

        if _IS_FREE_THREADED:
            hit_result, cache_key = self._lookup_compiled_locked(sql, param_fingerprint, is_many, cache_key)
            if hit_result is not None:
                return hit_result, True, param_fingerprint
        else:
            last = self._last_mru
            if cache_key is None:
                if last is not None:
                    last_key = last[0]
                    if (
                        len(last_key) == _BASE_CACHE_KEY_LEN
                        and last_key[0] == sql
                        and last_key[1] == param_fingerprint
                        and last_key[2] == is_many
                    ):
                        self._cache_hits += 1
                        return last[1], True, param_fingerprint
                cache_key = (sql, param_fingerprint, is_many)
            elif last is not None and last[0] == cache_key:
                self._cache_hits += 1
                return last[1], True, param_fingerprint
            cached_result = self._cache.get(cache_key)
            if cached_result is not None:
                self._cache_hits += 1
                if len(self._cache) >= self._max_cache_size:
                    try:
                        self._cache.move_to_end(cache_key)
                    except KeyError:
                        return cached_result, True, param_fingerprint
                self._last_mru = (cache_key, cached_result)
                return cached_result, True, param_fingerprint
            self._cache_misses += 1

        result, cached_expression, cacheable = self._compile_statement(
            sql, parameters, is_many, expression, param_fingerprint=param_fingerprint
        )
        if cacheable:
            self._store_compiled_cache(cache_key, result, cached_expression)
        return result, False, param_fingerprint

    def _lookup_compiled_locked(
        self, sql: str, param_fingerprint: Any, is_many: bool, cache_key: tuple[Any, ...] | None
    ) -> "tuple[CompiledSQL | None, tuple[Any, ...]]":
        with self._cache_lock:
            last = self._last_mru
            if cache_key is None:
                if last is not None:
                    last_key = last[0]
                    if (
                        len(last_key) == _BASE_CACHE_KEY_LEN
                        and last_key[0] == sql
                        and last_key[1] == param_fingerprint
                        and last_key[2] == is_many
                    ):
                        self._cache_hits += 1
                        return last[1], last_key
                cache_key = (sql, param_fingerprint, is_many)
            elif last is not None and last[0] == cache_key:
                self._cache_hits += 1
                return last[1], cache_key
            cached_result = self._cache.get(cache_key)
            if cached_result is not None:
                self._cache_hits += 1
                if len(self._cache) >= self._max_cache_size:
                    self._cache.move_to_end(cache_key)
                self._last_mru = (cache_key, cached_result)
                return cached_result, cache_key
            self._cache_misses += 1
        return None, cache_key

    def _lookup_parse_cache(
        self, parse_cache_key: Any
    ) -> "tuple[exp.Expr | None, OperationType, OperationProfile] | None":
        if _IS_FREE_THREADED:
            with self._cache_lock:
                entry = self._parse_cache.get(parse_cache_key)
                if entry is not None:
                    self._parse_cache_hits += 1
                    if len(self._parse_cache) >= self._parse_cache_max_size:
                        self._parse_cache.move_to_end(parse_cache_key)
                    return entry
                self._parse_cache_misses += 1
            return None
        entry = self._parse_cache.get(parse_cache_key)
        if entry is not None:
            self._parse_cache_hits += 1
            if len(self._parse_cache) >= self._parse_cache_max_size:
                try:
                    self._parse_cache.move_to_end(parse_cache_key)
                except KeyError:
                    return entry
            return entry
        self._parse_cache_misses += 1
        return None

    def _store_compiled_cache(
        self, cache_key: tuple[Any, ...], result: CompiledSQL, cached_expression: "exp.Expr | None"
    ) -> None:
        """Insert a compiled entry into the LRU cache and atomic MRU slot."""
        if self._max_cache_size <= 0:
            return

        cached_expr: exp.Expr | None = None
        if result.expression is not None:
            cached_expr = cached_expression if cached_expression is not None else result.expression.copy()
        stored_params = result.execution_parameters if self._parameter_config.needs_static_script_compilation else None
        cached_entry = CompiledSQL(
            compiled_sql=result.compiled_sql,
            execution_parameters=stored_params,
            operation_type=result.operation_type,
            expression=cached_expr,
            parameter_style=result.parameter_style,
            supports_many=result.supports_many,
            parameter_casts=result.parameter_casts,
            parameter_profile=result.parameter_profile,
            operation_profile=result.operation_profile,
            input_named_parameters=result.input_named_parameters,
            applied_wrap_types=result.applied_wrap_types,
        )
        with self._cache_lock:
            if cache_key not in self._cache and len(self._cache) >= self._max_cache_size:
                self._cache.popitem(last=False)
            self._cache[cache_key] = cached_entry
            self._last_mru = (cache_key, cached_entry)

    def _build_state_from_cached(
        self, cached_result: CompiledSQL, parameters: Any, is_many: bool, filter_hash: int, parameter_fingerprint: Any
    ) -> ProcessedState:
        """Build a ProcessedState directly from a cached CompiledSQL entry."""
        if self._parameter_config.needs_static_script_compilation:
            final_sql = cached_result.compiled_sql
            processed_params = cached_result.execution_parameters
        else:
            processed_params = self._parameter_processor.transform_cached_parameters(
                parameters,
                cached_result.parameter_profile,
                self._parameter_config,
                input_named_parameters=cached_result.input_named_parameters,
                is_many=is_many,
                apply_wrap_types=cached_result.applied_wrap_types,
            )
            final_sql = cached_result.compiled_sql

        output_transformer = self._config.output_transformer
        if output_transformer:
            final_sql, processed_params = output_transformer(final_sql, processed_params)

        if self._has_dynamic_commenter:
            final_sql = self._apply_dynamic_sqlcommenter_sql(final_sql)

        parsed_expression = cached_result.expression
        return ProcessedState(
            final_sql,
            processed_params,
            parsed_expression,
            cached_result.operation_type,
            cached_result.input_named_parameters,
            cached_result.applied_wrap_types,
            filter_hash,
            parameter_fingerprint,
            cached_result.parameter_casts,
            None,
            cached_result.parameter_profile,
            cached_result.operation_profile,
            is_many,
            parsed_expression is not None,
        )

    def _apply_output_transformer(self, result: CompiledSQL) -> CompiledSQL:
        """Apply configured output_transformer once to a freshly compiled result."""
        output_transformer = self._config.output_transformer
        if output_transformer is None:
            return result
        final_sql, final_params = output_transformer(result.compiled_sql, result.execution_parameters)
        return CompiledSQL(
            compiled_sql=final_sql,
            execution_parameters=final_params,
            operation_type=result.operation_type,
            expression=result.expression,
            parameter_style=result.parameter_style,
            supports_many=result.supports_many,
            parameter_casts=result.parameter_casts,
            parameter_profile=result.parameter_profile,
            operation_profile=result.operation_profile,
            input_named_parameters=result.input_named_parameters,
            applied_wrap_types=result.applied_wrap_types,
        )

    def _apply_dynamic_sqlcommenter_sql(self, compiled_sql: str) -> str:
        """Append current dynamic SQLCommenter attributes to a SQL string."""
        attrs = _comment_attributes(
            self._config.sqlcommenter_attributes or {},
            enable_traceparent=self._config.sqlcommenter_enable_traceparent,
            enable_context=self._config.sqlcommenter_enable_context,
        )
        return _append_comment(compiled_sql, attrs)

    def _apply_dynamic_sqlcommenter(self, result: CompiledSQL) -> CompiledSQL:
        """Append current dynamic SQLCommenter attributes to a compiled result."""
        if not self._has_dynamic_commenter:
            return result

        compiled_sql = self._apply_dynamic_sqlcommenter_sql(result.compiled_sql)
        if compiled_sql == result.compiled_sql:
            return result

        return CompiledSQL(
            compiled_sql=compiled_sql,
            execution_parameters=result.execution_parameters,
            operation_type=result.operation_type,
            expression=result.expression,
            parameter_style=result.parameter_style,
            supports_many=result.supports_many,
            parameter_casts=result.parameter_casts,
            parameter_profile=result.parameter_profile,
            operation_profile=result.operation_profile,
            input_named_parameters=result.input_named_parameters,
            applied_wrap_types=result.applied_wrap_types,
        )

    def _materialize_cached_result(self, cached_result: CompiledSQL, parameters: Any, is_many: bool) -> CompiledSQL:
        """Return cached compilation metadata with parameters for the current call."""
        if self._parameter_config.needs_static_script_compilation:
            return self._apply_output_transformer(cached_result)

        processed_params = self._parameter_processor.transform_cached_parameters(
            parameters,
            cached_result.parameter_profile,
            self._parameter_config,
            input_named_parameters=cached_result.input_named_parameters,
            is_many=is_many,
            apply_wrap_types=cached_result.applied_wrap_types,
        )

        final_sql = cached_result.compiled_sql
        output_transformer = self._config.output_transformer
        if output_transformer:
            final_sql, processed_params = output_transformer(final_sql, processed_params)

        return CompiledSQL(
            compiled_sql=final_sql,
            execution_parameters=processed_params,
            operation_type=cached_result.operation_type,
            expression=cached_result.expression,
            parameter_style=cached_result.parameter_style,
            supports_many=cached_result.supports_many,
            parameter_casts=cached_result.parameter_casts,
            parameter_profile=cached_result.parameter_profile,
            operation_profile=cached_result.operation_profile,
            input_named_parameters=cached_result.input_named_parameters,
            applied_wrap_types=cached_result.applied_wrap_types,
        )

    @staticmethod
    def _normalize_expression_override(
        expression_override: "exp.Expr | None", sqlglot_sql: str, sql: str, *, allow_placeholder_rewrite: bool = False
    ) -> "exp.Expr | None":
        """Validate expression overrides against the input SQL.

        Args:
            expression_override: Pre-parsed SQLGlot expression.
            sqlglot_sql: SQL passed to SQLGlot.
            sql: Original SQL string.
            allow_placeholder_rewrite: Whether 1-to-1 placeholder conversions preserve override validity.

        Returns:
            Expression override when it is safe to reuse.
        """
        if expression_override is None:
            return None
        if sqlglot_sql != sql and not allow_placeholder_rewrite:
            return None
        return expression_override

    def _parse_expression_uncached(
        self,
        sqlglot_sql: str,
        dialect_str: "str | None",
        expression_override: "exp.Expr | None",
        *,
        collect_casts: bool = False,
    ) -> "tuple[exp.Expr | None, OperationType, OperationProfile, dict[int, str]]":
        """Parse SQL into an expression without cache.

        Args:
            sqlglot_sql: SQL string for SQLGlot.
            dialect_str: Dialect name.
            expression_override: Pre-parsed SQLGlot expression.
            collect_casts: Whether to collect parameter casts in the same AST walk.

        Returns:
            Expression details, derived metadata, and optional parameter casts.
        """
        try:
            if expression_override is not None:
                expression: exp.Expr = expression_override
            else:
                dialect_obj = _get_cached_dialect(dialect_str)
                expression = sqlglot.parse_one(sqlglot_sql, dialect=dialect_obj)
        except ParseError:
            returns_rows = SQLProcessor._statement_text_returns_rows(sqlglot_sql)
            return None, "COMMAND", _get_operation_profile(returns_rows, False, False), _EMPTY_PARAMETER_CASTS
        else:
            operation_type = SQLProcessor._operation_type(expression)
            operation_profile, parameter_casts = _inspect_operation_profile(
                expression, operation_type, dialect_str, collect_casts=collect_casts
            )
            if (
                operation_type == "COMMAND"
                and not operation_profile.returns_rows
                and SQLProcessor._statement_text_returns_rows(sqlglot_sql)
            ):
                operation_profile = _get_operation_profile(
                    True, operation_profile.modifies_rows, operation_profile.is_read_only
                )
            return expression, operation_type, operation_profile, parameter_casts

    def _store_parse_cache(
        self,
        parse_cache_key: Any,
        expression: "exp.Expr | None",
        operation_type: "OperationType",
        operation_profile: "OperationProfile",
    ) -> "exp.Expr | None":
        """Store parsed expression details in cache.

        Args:
            parse_cache_key: Cache key for the parsed SQL.
            expression: Parsed SQLGlot expression.
            operation_type: Detected operation type.
            operation_profile: Interned operation metadata singleton.

        Returns:
            Cached copy of the parsed expression when present.
        """
        if self._parse_cache_max_size <= 0:
            return None
        cached_expression = expression.copy() if expression is not None else None
        with self._cache_lock:
            if parse_cache_key not in self._parse_cache and len(self._parse_cache) >= self._parse_cache_max_size:
                self._parse_cache.popitem(last=False)
            self._parse_cache[parse_cache_key] = (cached_expression, operation_type, operation_profile)
        return cached_expression

    def _resolve_expression(
        self,
        sqlglot_sql: str,
        dialect_str: "str | None",
        expression_override: "exp.Expr | None",
        cache_parse: bool = True,
        *,
        collect_casts: bool = False,
    ) -> "tuple[exp.Expr | None, exp.Expr | None, OperationProfile, OperationType, dict[int, str] | None, Any | None]":
        """Resolve an SQLGlot expression with caching.

        Args:
            sqlglot_sql: SQL string for SQLGlot.
            dialect_str: Dialect name.
            expression_override: Pre-parsed SQLGlot expression.
            cache_parse: Whether the parse result may be read from and stored in the parse cache.
            collect_casts: Whether to collect parameter casts on a parse miss.

        Returns:
            The expression with its metadata, parse cache key, optional parameter casts, and the expression shared with the parse cache.
        """
        parse_cache_key = None
        parse_cache_entry = None
        if cache_parse and self._parse_cache_max_size > 0 and expression_override is None:
            parse_cache_key = SQLProcessor._make_parse_cache_key(sqlglot_sql, dialect_str)
            parse_cache_entry = self._lookup_parse_cache(parse_cache_key)
        if parse_cache_entry is None:
            if parse_cache_key is None:
                if _IS_FREE_THREADED:
                    with self._cache_lock:
                        self._parse_cache_misses += 1
                else:
                    self._parse_cache_misses += 1
            expression, operation_type, operation_profile, parameter_casts = self._parse_expression_uncached(
                sqlglot_sql, dialect_str, expression_override, collect_casts=collect_casts
            )
            cached_expression: exp.Expr | None = None
            if parse_cache_key is not None:
                cached_expression = self._store_parse_cache(
                    parse_cache_key, expression, operation_type, operation_profile
                )
            resolved_casts: dict[int, str] | None = parameter_casts if collect_casts else None
            return (cached_expression, expression, operation_profile, operation_type, resolved_casts, parse_cache_key)
        expression, operation_type, operation_profile = parse_cache_entry
        return (expression, expression, operation_profile, operation_type, None, parse_cache_key)

    def _apply_ast_transformers(
        self,
        expression: "exp.Expr | None",
        parameters: Any,
        parameter_profile: "ParameterProfile",
        operation_type: "OperationType",
        operation_profile: "OperationProfile",
        parse_cache_key: "Any | None",
        expression_override: "exp.Expr | None",
        is_many: bool = False,
    ) -> "tuple[exp.Expr | None, Any, bool, bool, OperationType, OperationProfile]":
        """Apply AST transformers and update metadata.

        Args:
            expression: SQLGlot expression to transform.
            parameters: Execution parameters.
            parameter_profile: Parameter profile metadata.
            operation_type: Current operation type.
            operation_profile: Current operation profile.
            parse_cache_key: Parse cache key when used.
            expression_override: Expression override reference.
            is_many: Whether the statement runs as execute_many; forwarded to the
                parameter AST transformer so it treats batched payloads correctly.

        Returns:
            Updated expression metadata and transformation state.
        """
        statement_transformers = self._cacheable_transformers
        ast_transformer = self._parameter_config.ast_transformer
        if expression is None or (not statement_transformers and not ast_transformer):
            return expression, parameters, False, False, operation_type, operation_profile

        should_copy = False
        if parse_cache_key is not None:
            should_copy = True
        if expression_override is not None and expression is expression_override:
            should_copy = True
        if should_copy:
            expression = expression.copy()

        ast_was_transformed = False
        params_were_transformed = False
        if statement_transformers:
            for transformer in statement_transformers:
                current_expression = expression
                current_parameters = parameters
                snapshot = current_parameters.copy() if isinstance(current_parameters, (list, dict)) else None
                expression, parameters = transformer(expression, parameters)
                if parameters is not current_parameters or (snapshot is not None and parameters != snapshot):
                    params_were_transformed = True
                    ast_was_transformed = True
                elif expression is not current_expression or type(transformer) is not _NoOpSQLCommenterTransformer:
                    ast_was_transformed = True
        if ast_transformer:
            current_expression = expression
            current_parameters = parameters
            expression, parameters = ast_transformer(expression, parameters, parameter_profile, is_many)
            if expression is not current_expression or parameters is not current_parameters:
                ast_was_transformed = True
        if ast_was_transformed:
            if expression is None:
                return (
                    expression,
                    parameters,
                    ast_was_transformed,
                    params_were_transformed,
                    operation_type,
                    operation_profile,
                )
            operation_type = SQLProcessor._operation_type(expression)
            operation_profile = SQLProcessor._operation_profile(expression, operation_type, dialect=self._dialect_str)

        return (expression, parameters, ast_was_transformed, params_were_transformed, operation_type, operation_profile)

    def _finalize_compilation(
        self,
        processed_sql: str,
        processed_params: Any,
        expression: "exp.Expr | None",
        parameters: Any,
        parameter_profile: "ParameterProfile",
        is_many: bool,
        dialect_str: "str | None",
        ast_was_transformed: bool,
        original_input_named_parameters: "tuple[str, ...]" = (),
        params_were_transformed: bool = False,
    ) -> "tuple[str, Any, ParameterProfile, tuple[str, ...], bool]":
        """Finalize SQL and parameter conversion for execution.

        Args:
            processed_sql: SQL after parameter processing.
            processed_params: Parameters after initial processing.
            expression: SQLGlot expression if available.
            parameters: Parameters to compile for execution.
            parameter_profile: Parameter profile metadata.
            is_many: Whether this is for execute_many.
            dialect_str: Dialect name.
            ast_was_transformed: Whether AST transformations ran.
            original_input_named_parameters: Input named parameter order captured before
                AST transformation, used to map named parameters on cache hits.
            params_were_transformed: Whether an AST transformer modified execution parameters.

        Returns:
            Final SQL, execution parameters, parameter profile, input named parameters,
            and applied wrap types flag.
        """
        if self._parameter_config.needs_static_script_compilation and processed_params is None:
            return processed_sql, processed_params, parameter_profile, (), False
        if ast_was_transformed and expression is not None:
            transformed_result = self._parameter_processor.process_for_execution(
                sql=expression.sql(dialect=dialect_str),
                parameters=parameters,
                config=self._parameter_config,
                dialect=dialect_str,
                is_many=is_many,
                wrap_types=self._enable_parameter_type_wrapping,
                parsed_expression=expression,
            )
            final_sql = transformed_result.sql
            final_params = transformed_result.parameters
            parameter_profile = transformed_result.parameter_profile
            final_input_named = transformed_result.input_named_parameters
            if original_input_named_parameters:
                if len(original_input_named_parameters) == len(final_input_named):
                    final_input_named = original_input_named_parameters
                elif not final_input_named and not params_were_transformed:
                    param_count = (
                        len(final_params[0])
                        if is_many
                        and isinstance(final_params, list)
                        and final_params
                        and isinstance(final_params[0], (list, tuple))
                        else len(final_params)
                        if isinstance(final_params, (list, tuple))
                        else -1
                    )
                    if param_count == len(original_input_named_parameters):
                        final_input_named = original_input_named_parameters
            return (
                final_sql,
                final_params,
                parameter_profile,
                final_input_named,
                transformed_result.applied_wrap_types,
            )

        return processed_sql, parameters, parameter_profile, (), False

    def _should_validate_parameters(self, final_params: Any, raw_parameters: Any, is_many: bool) -> bool:
        """Determine if parameter alignment should be validated.

        Args:
            final_params: Parameters after compilation.
            raw_parameters: Original parameters.
            is_many: Whether this is for execute_many.

        Returns:
            True when validation should run.
        """
        validation_enabled = self._config.enable_validation
        has_final_params = not _parameters_empty(final_params)
        has_raw_params = not _parameters_empty(raw_parameters)
        has_params = has_final_params or has_raw_params
        return (has_params or is_many) and validation_enabled

    @staticmethod
    def _validate_parameters(parameter_profile: "ParameterProfile", final_params: Any, is_many: bool) -> None:
        """Validate parameter alignment and log failures.

        Args:
            parameter_profile: Parameter metadata.
            final_params: Execution parameters.
            is_many: Whether this is for execute_many.
        """
        try:
            validate_parameter_alignment(parameter_profile, final_params, is_many=is_many)
        except Exception as exc:
            log_with_context(logger, logging.ERROR, "sql.validate", error_type=type(exc).__name__)
            raise

    def _compile_statement(
        self,
        sql: str,
        parameters: Any,
        is_many: bool = False,
        expression_override: "exp.Expr | None" = None,
        *,
        param_fingerprint: Any | None,
    ) -> "tuple[CompiledSQL, exp.Expr | None, bool]":
        """Compile SQL without the compiled-result cache.

        Scripts compiled with embedded parameter values also bypass the parse
        cache, since each parameter set yields distinct SQL text.

        Args:
            sql: SQL string.
            parameters: Parameter values.
            is_many: Whether this is for an execute_many operation.
            expression_override: Pre-parsed SQLGlot expression to reuse.
            param_fingerprint: Pre-computed parameter fingerprint for the cache key.

        Returns:
            The compiled result with the shared parse-cache expression, or None when the AST was transformed or
            parsing failed.
        """
        parameter_profile = ParameterProfile.empty()
        operation_profile = OperationProfile.empty()

        try:
            if expression_override is not None:
                validate_placeholder_names(expression_override)
            process_result = self._parameter_processor.process(
                sql=sql,
                parameters=parameters,
                config=self._parameter_config,
                dialect=self._dialect_str,
                is_many=is_many,
                wrap_types=self._enable_parameter_type_wrapping,
                param_fingerprint=param_fingerprint,
            )
            has_ast_transforms = bool(
                self._cacheable_transformers or self._parameter_config.ast_transformer is not None
            )
            allow_placeholder_rewrite = (
                process_result.placeholder_only
                and not has_ast_transforms
                and not (
                    bool(process_result.parameter_profile.reused_ordinals)
                    and self._exec_style in _POSITIONAL_NON_INDEXED_STYLES
                )
            )
            expression_override = SQLProcessor._normalize_expression_override(
                expression_override,
                process_result.sqlglot_sql,
                sql,
                allow_placeholder_rewrite=allow_placeholder_rewrite,
            )

            final_parameters = process_result.parameters
            ast_was_transformed = False
            params_were_transformed = False
            expression = None
            operation_type: OperationType = "COMMAND"
            parameter_casts: dict[int, str] = _EMPTY_PARAMETER_CASTS
            parse_cache_key = None
            cached_expression: exp.Expr | None = None

            if self._config.enable_parsing:
                sqlglot_sql = process_result.sqlglot_sql
                has_cast_syntax = "::" in sqlglot_sql or _CAST_SYNTAX_RE.search(sqlglot_sql) is not None
                collect_casts = (not has_ast_transforms) and has_cast_syntax
                (cached_expression, expression, operation_profile, operation_type, resolved_casts, parse_cache_key) = (
                    self._resolve_expression(
                        sqlglot_sql,
                        self._dialect_str,
                        expression_override,
                        cache_parse=not (self._parameter_config.needs_static_script_compilation and parameters),
                        collect_casts=collect_casts,
                    )
                )
                (
                    expression,
                    final_parameters,
                    ast_was_transformed,
                    params_were_transformed,
                    operation_type,
                    operation_profile,
                ) = self._apply_ast_transformers(
                    expression,
                    final_parameters,
                    process_result.parameter_profile,
                    operation_type,
                    operation_profile,
                    parse_cache_key,
                    expression_override,
                    is_many=is_many,
                )
                if expression is not None:
                    if resolved_casts is not None and not ast_was_transformed:
                        parameter_casts = resolved_casts
                    elif ast_was_transformed or has_cast_syntax:
                        parameter_casts = SQLProcessor._parameter_casts(expression)
                if ast_was_transformed:
                    cached_expression = None

            final_sql, final_params, parameter_profile, input_named_params, applied_wrap = self._finalize_compilation(
                process_result.sql,
                process_result.parameters,
                expression,
                final_parameters,
                process_result.parameter_profile,
                is_many,
                self._dialect_str,
                ast_was_transformed,
                original_input_named_parameters=process_result.input_named_parameters,
                params_were_transformed=params_were_transformed,
            )

            if not ast_was_transformed:
                input_named_params = process_result.input_named_parameters
                applied_wrap = process_result.applied_wrap_types

            if self._has_static_commenter and self._config.sqlcommenter_attributes:
                final_sql = _append_comment(final_sql, self._config.sqlcommenter_attributes)

            if self._should_validate_parameters(final_params, parameters, is_many):
                self._validate_parameters(parameter_profile, final_params, is_many)

            compiled = CompiledSQL(
                compiled_sql=final_sql,
                execution_parameters=final_params,
                operation_type=operation_type,
                expression=expression,
                parameter_style=self._input_style,
                supports_many=isinstance(final_params, list) and len(final_params) > 0,
                parameter_casts=parameter_casts,
                parameter_profile=parameter_profile,
                operation_profile=operation_profile,
                input_named_parameters=input_named_params,
                applied_wrap_types=applied_wrap,
            )

        except sqlspec.exceptions.SQLSpecError:
            raise
        except RecursionError as exc:
            msg = "Statement nesting exceeds the supported depth"
            raise with_cause(sqlspec.exceptions.SQLParsingError(msg), exc) from exc
        except ParseError as exc:
            log_with_context(logger, logging.DEBUG, "sql.compile", error_type=type(exc).__name__, status="fallback")
            fallback_profile = _get_operation_profile(SQLProcessor._statement_text_returns_rows(sql), False, False)
            fallback = CompiledSQL(
                compiled_sql=sql,
                execution_parameters=parameters,
                operation_type="COMMAND",
                parameter_casts=_EMPTY_PARAMETER_CASTS,
                parameter_profile=parameter_profile,
                operation_profile=fallback_profile,
            )
            return fallback, None, True
        except Exception as exc:
            log_with_context(logger, logging.ERROR, "sql.compile", error_type=type(exc).__name__, status="error")
            raise
        else:
            return compiled, cached_expression, not params_were_transformed

    def _parameter_fingerprint(self, parameters: Any, is_many: bool) -> Any:
        if self._parameter_config.needs_static_script_compilation:
            return value_fingerprint(parameters)
        return structural_fingerprint(parameters, is_many)

    def _make_cache_key(
        self, sql: str, param_fingerprint: Any, is_many: bool = False, expression: "exp.Expr | None" = None
    ) -> tuple[Any, ...]:
        """Generate cache key.

        Args:
            sql: SQL string
            param_fingerprint: Precomputed parameter fingerprint
            is_many: Whether this is for execute_many operation
            expression: Optional pre-parsed SQLGlot expression override

        Returns:
            Cache key tuple
        """
        if expression is None:
            return (sql, param_fingerprint, is_many)
        return (sql, param_fingerprint, is_many, hash(expression))

    @staticmethod
    def _operation_type(expression: "exp.Expr") -> "OperationType":
        """Detect operation type from AST.

        Args:
            expression: AST expression

        Returns:
            Operation type literal
        """

        expr_type = type(expression)
        if expr_type in OPERATION_TYPE_MAP:
            return OPERATION_TYPE_MAP[expr_type]  # pyright: ignore

        if isinstance(expression, exp.Copy):
            copy_kind = expression.args.get("kind")
            if copy_kind is True:
                return "COPY_FROM"
            if copy_kind is False:
                return "COPY_TO"
            return "COPY"

        return "COMMAND"

    @staticmethod
    def _parameter_casts(expression: "exp.Expr | None") -> "dict[int, str]":
        """Detect explicit type casts on parameters in the AST.

        Args:
            expression: SQLGlot AST expression to analyze

        Returns:
            Dict mapping parameter positions (1-based) to cast type names
        """
        if not expression:
            return {}

        cast_positions: dict[int, str] = {}
        placeholder_positions: dict[str, int] = {}
        placeholder_counter = [0]

        for node in expression.walk(bfs=False):
            if isinstance(node, exp.Placeholder):
                _placeholder_position(node, placeholder_positions, placeholder_counter)
            if isinstance(node, exp.Cast):
                _record_cast_position(node, cast_positions, placeholder_positions, placeholder_counter)

        return cast_positions

    @staticmethod
    def _operation_profile(
        expression: "exp.Expr | None", operation_type: "OperationType", dialect: "str | None" = None
    ) -> "OperationProfile":
        operation_profile, _ = _inspect_operation_profile(expression, operation_type, dialect, collect_casts=False)
        return operation_profile

    @staticmethod
    def _expression_is_read_only(expression: "exp.Expr", modifies_rows: bool, dialect: "str | None" = None) -> bool:
        if modifies_rows:
            return False
        return _inspect_operation_profile(
            expression, SQLProcessor._operation_type(expression), dialect, collect_casts=False
        )[0].is_read_only

    @staticmethod
    def _command_returns_rows(expression: "exp.Command") -> bool:
        """Determine whether an unparsed command produces a result set.

        The command keyword decides the result shape, except for the
        ``EXPLAIN PLAN FOR`` form, which writes a plan table and returns nothing.

        Args:
            expression: Command expression carrying the keyword and its raw payload.

        Returns:
            True when the command yields result rows.
        """
        keyword = expression.this
        if not isinstance(keyword, str):
            return False

        normalized = keyword.upper()
        if normalized not in ROW_RETURNING_COMMANDS:
            return False

        if normalized != "EXPLAIN":
            return True

        payload = expression.args.get("expression")
        if not isinstance(payload, exp.Literal):
            return True

        return not payload.name.lstrip().upper().startswith(PLAN_TABLE_EXPLAIN_PREFIX)

    @staticmethod
    def _statement_text_returns_rows(sql: str) -> bool:
        """Determine whether the leading keyword names a row-returning statement.

        Covers statements sqlglot cannot parse and shorthands such as ``TABLE t``
        after stripping leading whitespace, SQL comments, and opening parentheses.

        Args:
            sql: Raw statement text.

        Returns:
            True when the statement text opens with a row-returning keyword and an operand.
        """
        parsed = _split_leading_keyword(sql)
        if parsed is None:
            return False
        keyword, remainder = parsed
        if keyword not in ROW_RETURNING_STATEMENT_KEYWORDS:
            return False
        if not remainder.lstrip():
            return False
        if keyword == "TABLE":
            return remainder[0].isspace()
        return True

    @staticmethod
    def _make_parse_cache_key(sql: str, dialect: "str | None") -> Any:
        dialect_marker = dialect or "default"
        return (dialect_marker, sql)


def validate_placeholder_names(expression: "exp.Expr") -> None:
    """Reject named placeholders whose text is not a Unicode identifier or positional number.

    Accepts the Unicode identifier or digit-only names the parameter scanner produces
    and rejects anything containing whitespace, operators, or quotes.

    Args:
        expression: Expression about to be rendered into SQL text.

    Raises:
        SQLBuilderError: When a placeholder name could render as SQL text.
    """
    for node in expression.find_all(exp.Placeholder):
        name = node.this
        if isinstance(name, str) and _PLACEHOLDER_NAME_RE.fullmatch(name) is None:
            msg = f"Invalid placeholder name {name!r}"
            raise sqlspec.exceptions.SQLBuilderError(msg)


def _get_cached_dialect(dialect_str: "str | None") -> "Dialect | None":
    """Return a cached SQLGlot Dialect instance for ``dialect_str``."""
    global _DIALECT_INSTANCE_CACHE
    if not dialect_str:
        return None
    cached = _DIALECT_INSTANCE_CACHE.get(dialect_str)
    if cached is not None:
        return cached
    resolved = Dialect.get_or_raise(dialect_str)
    with _DIALECT_CACHE_LOCK:
        cached = _DIALECT_INSTANCE_CACHE.get(dialect_str)
        if cached is not None:
            return cached
        if len(_DIALECT_INSTANCE_CACHE) < _DIALECT_CACHE_LIMIT:
            updated = dict(_DIALECT_INSTANCE_CACHE)
            updated[dialect_str] = resolved
            _DIALECT_INSTANCE_CACHE = updated
    return resolved


def _get_operation_profile(returns_rows: bool, modifies_rows: bool, is_read_only: bool) -> OperationProfile:
    """Return the interned ``OperationProfile`` instance for the flag triple."""
    return _OPERATION_PROFILES[(4 if returns_rows else 0) | (2 if modifies_rows else 0) | (1 if is_read_only else 0)]


def _split_leading_keyword(sql: str) -> "tuple[str, str] | None":
    """Return ``(UPPER_KEYWORD, remainder)`` after skipping leading whitespace, comments, and ``(``."""
    pos = 0
    length = len(sql)
    while pos < length:
        ch = sql[pos]
        if ch.isspace() or ch == "(":
            pos += 1
            continue
        if sql.startswith("--", pos):
            newline = sql.find("\n", pos + 2)
            if newline < 0:
                return None
            pos = newline + 1
            continue
        if sql.startswith("/*", pos):
            pos += 2
            depth = 1
            while pos < length and depth > 0:
                next_open = sql.find("/*", pos)
                next_close = sql.find("*/", pos)
                if next_close < 0:
                    return None
                if 0 <= next_open < next_close:
                    depth += 1
                    pos = next_open + 2
                else:
                    depth -= 1
                    pos = next_close + 2
            continue
        break
    if pos >= length or not (sql[pos].isalpha() or sql[pos] == "_"):
        return None
    end = pos + 1
    while end < length and (sql[end].isalnum() or sql[end] == "_"):
        end += 1
    return sql[pos:end].upper(), sql[end:]


def _is_describe_analyze(expression: "exp.Describe") -> bool:
    for key in ("style", "kind", "format"):
        val = expression.args.get(key)
        if isinstance(val, str) and "ANALYZE" in val.upper():
            return True
    return False


def _qualifying_package_name(node: "exp.Func") -> str | None:
    parent = node.parent
    if not isinstance(parent, exp.Dot):
        return None
    qualifier = parent.this
    if isinstance(qualifier, exp.Identifier):
        return str(qualifier.name).upper()
    if isinstance(qualifier, exp.Dot):
        inner = qualifier.expression
        if isinstance(inner, (exp.Identifier, exp.Column)):
            return str(inner.name).upper()
    return None


def _is_read_only_copy(expression: "exp.Copy") -> bool:
    """Return True only for COPY ... TO STDOUT streaming without file, stage, or program targets."""
    if expression.args.get("kind") is not False:
        return False
    credentials = expression.args.get("credentials")
    if isinstance(credentials, exp.Expr) and bool(credentials.args):
        return False
    if credentials is not None and not isinstance(credentials, exp.Expr):
        return False
    files = expression.args.get("files")
    if not isinstance(files, list) or len(files) != 1:
        return False
    target = files[0]
    if not isinstance(target, exp.Identifier) or target.args.get("quoted") or target.name.upper() != "STDOUT":
        return False
    params = expression.args.get("params")
    if params:
        for param in params:
            if not isinstance(param, exp.CopyParameter):
                return False
            param_this = param.this
            param_name = param_this.name.upper() if isinstance(param_this, exp.Expr) else str(param_this).upper()
            if param_name not in _SAFE_COPY_STDOUT_PARAMS:
                return False
    return True


def _is_volatile_function(node: "exp.Func") -> bool:
    name = node.name.upper() if isinstance(node, exp.Anonymous) else node.sql_name().upper()
    if name in VOLATILE_FUNCTIONS or name.startswith(_VOLATILE_FUNCTION_PREFIXES):
        return True
    package = _qualifying_package_name(node)
    if package == "DBMS_SESSION":
        return name not in _READ_ONLY_DBMS_SESSION_FUNCTIONS
    return package == "DBMS_LOCK"


def _is_side_effecting_node(node: "exp.Expr") -> bool:
    """Return whether a node is a sequence NEXTVAL/CURRVAL column, a non-read-only table hint, or a volatile function."""
    if isinstance(node, exp.Column) and node.table and node.name.upper() in {"NEXTVAL", "CURRVAL"}:
        identifier = node.this
        if isinstance(identifier, exp.Identifier) and not identifier.args.get("quoted"):
            return True
    if isinstance(node, exp.WithTableHint):
        for hint in node.expressions:
            if not isinstance(hint, exp.Var) or hint.name.upper() not in _READ_ONLY_TABLE_HINTS:
                return True
    if isinstance(node, exp.Func):
        return _is_volatile_function(node)
    return False


def _is_read_only_explain(expression: "exp.Command", dialect: "str | None") -> bool:
    if expression.name.upper() != "EXPLAIN":
        return False
    payload = expression.args.get("expression")
    if not isinstance(payload, exp.Literal):
        return False
    text = payload.name.lstrip()
    prefix = text.upper()
    if prefix.startswith("PLAN") or "ANALYZE" in prefix:
        return False
    try:
        explained = sqlglot.parse_one(text, dialect=dialect)
    except ParseError:
        return False
    return SQLProcessor._expression_is_read_only(explained, False, dialect=dialect)  # pyright: ignore[reportPrivateUsage]


def _record_cast_position(
    node: "exp.Cast",
    cast_positions: "dict[int, str]",
    placeholder_positions: "dict[str, int]",
    placeholder_counter: "list[int]",
) -> None:
    cast_target = node.this
    position: int | None = None

    if isinstance(cast_target, exp.Parameter):
        param_value = cast_target.this
        if isinstance(param_value, exp.Literal):
            position = int(param_value.this)
    elif isinstance(cast_target, exp.Placeholder):
        position = _placeholder_position(cast_target, placeholder_positions, placeholder_counter)
    elif isinstance(cast_target, exp.Column):
        column_name = str(cast_target.this) if cast_target.this else str(cast_target)
        if column_name.startswith("$") and column_name[1:].isdigit():
            position = int(column_name[1:])

    if position is not None:
        cast_type = str(get_value_attribute(node.to.this)) if isinstance(node.to, exp.DataType) else str(node.to)
        cast_positions[position] = cast_type.upper()


def _classify_root_operation(
    expr: "exp.Expr", operation_type: "OperationType", dialect: "str | None"
) -> "tuple[bool, bool, bool, bool]":
    returns_rows = False
    modifies_rows = False

    if isinstance(expr, _RETURNS_ROWS_ROOT_TYPES):
        returns_rows = True
    elif isinstance(expr, (exp.Insert, exp.Update, exp.Delete, exp.Merge)):
        modifies_rows = True
        returning = expr.args.get("returning")
        returns_rows = bool(returning) and not (isinstance(returning, exp.Returning) and returning.args.get("into"))
    elif isinstance(expr, exp.TruncateTable):
        modifies_rows = True
    elif isinstance(expr, exp.Copy):
        copy_kind = expr.args.get("kind")
        modifies_rows = copy_kind is True
        returns_rows = copy_kind is False
    elif isinstance(expr, (exp.Describe, exp.Show)):
        returns_rows = True
    elif isinstance(expr, exp.Command):
        returns_rows = SQLProcessor._command_returns_rows(expr)  # pyright: ignore[reportPrivateUsage]

    if not returns_rows and operation_type == "SELECT":
        returns_rows = True

    if not modifies_rows and operation_type in {"INSERT", "UPDATE", "DELETE", "MERGE"}:
        modifies_rows = True

    is_read_only = False
    need_ro_walk = False
    if not modifies_rows:
        if isinstance(expr, exp.Command):
            is_read_only = _is_read_only_explain(expr, dialect)
        elif isinstance(expr, _READ_ONLY_ROOT_TYPES):
            if (isinstance(expr, exp.Copy) and not _is_read_only_copy(expr)) or (
                isinstance(expr, exp.Describe) and _is_describe_analyze(expr)
            ):
                is_read_only = False
            else:
                is_read_only = True
                need_ro_walk = True

    return returns_rows, modifies_rows, is_read_only, need_ro_walk


def _inspect_operation_profile(
    expression: "exp.Expr | None", operation_type: "OperationType", dialect: "str | None", *, collect_casts: bool
) -> "tuple[OperationProfile, dict[int, str]]":
    if expression is None:
        return _EMPTY_OPERATION_PROFILE, _EMPTY_PARAMETER_CASTS

    returns_rows, modifies_rows, is_read_only, need_ro_walk = _classify_root_operation(
        expression, operation_type, dialect
    )

    cast_positions: dict[int, str] = {} if collect_casts else _EMPTY_PARAMETER_CASTS
    if not modifies_rows or need_ro_walk or collect_casts:
        placeholder_positions: dict[str, int] | None = {} if collect_casts else None
        placeholder_counter: list[int] | None = [0] if collect_casts else None
        safe_types = _SAFE_INTERIOR_AST_TYPES
        leaf_types = _LEAF_AST_TYPES
        stack: list[exp.Expr] = [expression]
        while stack:
            node = stack.pop()
            node_type = type(node)
            if node_type in leaf_types:
                continue
            if node_type not in safe_types:
                if collect_casts and placeholder_positions is not None and placeholder_counter is not None:
                    if isinstance(node, exp.Placeholder):
                        _placeholder_position(node, placeholder_positions, placeholder_counter)
                    if isinstance(node, exp.Cast):
                        _record_cast_position(node, cast_positions, placeholder_positions, placeholder_counter)
                if need_ro_walk:
                    if isinstance(node, _NON_READ_ONLY_AST_TYPES):
                        is_read_only = False
                        need_ro_walk = False
                        if isinstance(node, _MODIFIES_ROWS_AST_TYPES):
                            modifies_rows = True
                    elif isinstance(node, _READ_ONLY_EXTRA_AST_TYPES) and _is_side_effecting_node(node):
                        is_read_only = False
                        need_ro_walk = False
                elif not modifies_rows and isinstance(node, _MODIFIES_ROWS_AST_TYPES):
                    modifies_rows = True
                if modifies_rows and not need_ro_walk and not collect_casts:
                    break
            args = node.args
            if args:
                start = len(stack)
                for val in args.values():
                    if val is None:
                        continue
                    val_type = type(val)
                    if val_type is str or val_type is bool or val_type is int or val_type in leaf_types:
                        continue
                    if val_type is list:
                        for item in val:
                            if not isinstance(item, exp.Expr):
                                continue
                            if type(item) not in leaf_types:
                                stack.append(item)
                    elif isinstance(val, exp.Expr):
                        stack.append(val)
                end = len(stack) - 1
                while start < end:
                    stack[start], stack[end] = stack[end], stack[start]
                    start += 1
                    end -= 1

    resolved_casts = cast_positions or _EMPTY_PARAMETER_CASTS
    return _get_operation_profile(returns_rows, modifies_rows, is_read_only), resolved_casts


def _placeholder_position(
    placeholder: "exp.Placeholder", placeholder_positions: "dict[str, int]", placeholder_counter: "list[int]"
) -> "int | None":
    value = placeholder.args.get("this")
    if value is None:
        placeholder_key = f"\x00{id(placeholder)}"
    else:
        name_expr = placeholder.name
        placeholder_key = str(name_expr) if name_expr else str(value)

    if not placeholder_key:
        return None

    if placeholder_key not in placeholder_positions:
        placeholder_counter[0] += 1
        placeholder_positions[placeholder_key] = placeholder_counter[0]

    return placeholder_positions[placeholder_key]


def _parameters_empty(value: Any) -> bool:
    if value is None:
        return True
    value_type = type(value)
    if value_type is dict or value_type is list or value_type is tuple:
        return len(value) == 0
    if value_type is set or value_type is frozenset:
        return len(value) == 0
    if isinstance(value, Mapping):
        return len(value) == 0
    return False
