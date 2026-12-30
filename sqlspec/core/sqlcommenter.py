"""Google SQLCommenter support — structured SQL comments for query attribution.

Implements the `SQLCommenter spec <https://google.github.io/sqlcommenter/spec/>`_
using sqlglot AST-level comment manipulation. Comments are added to the parsed
expression tree and coexist with existing comments and optimizer hints.
"""

import re
import sys
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, ClassVar, Final, TypedDict, cast, final
from urllib.parse import quote, unquote

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.observability._common import get_trace_context
from sqlspec.utils.correlation import CorrelationContext

if TYPE_CHECKING:
    from sqlspec.core.statement import StatementConfig

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "SQLCommenterAttributes",
    "SQLCommenterContext",
    "append_comment",
    "append_sqlcomment",
    "append_wire_sqlcomment",
    "create_sqlcommenter_statement_transformer",
    "format_wire_sqlcomment",
    "generate_comment",
    "parse_comment",
    "split_sqlcomment",
    "strip_sqlcomment",
)

_sqlcommenter_ctx: Final[ContextVar[Mapping[str, str] | None]] = ContextVar("_sqlcommenter_ctx", default=None)
_UNRESERVED_COMMENT_RE: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z0-9_.\-~]*\Z")
_SQLCOMMENTER_PAIR_RE: Final[re.Pattern[str]] = re.compile(
    r"\A(?:[A-Za-z0-9_.\-~]|%[0-9A-Fa-f]{2})+='[^',]*'(?:,\s*(?:[A-Za-z0-9_.\-~]|%[0-9A-Fa-f]{2})+='[^',]*')*\Z"
)
_QUOTE_CACHE_LIMIT: Final[int] = 1024
_QUOTE_CACHE: dict[str, str] = {}
_QUOTE_CACHE_LOCK: Final = _Lock()
_STATEMENT_CONFIG_CLS: "type[StatementConfig] | None" = None


class SQLCommenterAttributes(TypedDict, total=False):
    """Structured attributes appended as SQL comments for query attribution."""

    db_driver: str
    """Database driver identifier (such as ``asyncpg`` or ``oracledb``)."""
    framework: str
    """Application web framework name (such as ``litestar`` or ``fastapi``)."""
    route: str
    """Matched HTTP route template or URL pattern."""
    controller: str
    """Controller or router class handling the active request."""
    action: str
    """Endpoint handler or action name handling the active request."""
    correlation_id: str
    """Request correlation identifier propagated from ``CorrelationContext``."""
    traceparent: str
    """W3C Trace Context ``traceparent`` header value for distributed tracing."""
    tracestate: str
    """W3C Trace Context ``tracestate`` vendor state string."""


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class SQLCommenterContext:
    """Request-scoped storage for sqlcommenter attributes via contextvars.

    Framework middlewares set attributes per-request, and the sqlcommenter
    statement transformer reads them at compile time.
    """

    __slots__ = ()

    _var: ClassVar[ContextVar[Mapping[str, str] | None]] = _sqlcommenter_ctx

    @classmethod
    def get(cls) -> Mapping[str, str] | None:
        """Get the current request-scoped attributes."""
        return cls._var.get()

    @classmethod
    def set(cls, attrs: Mapping[str, str] | None) -> None:
        """Set request-scoped attributes."""
        cls._var.set(attrs)

    @classmethod
    @contextmanager
    def scope(cls, attrs: Mapping[str, str]) -> Generator[None, None, None]:
        """Context manager that sets attributes for the duration of a block."""
        previous = cls._var.get()
        cls._var.set(attrs)
        try:
            yield
        finally:
            cls._var.set(previous)


def generate_comment(attrs: Mapping[str, str | None]) -> str:
    """Serialize attributes into a sqlcommenter comment body.

    Args:
        attrs: Key-value pairs to serialize. ``None`` values are skipped.

    Returns:
        Comma-separated ``key='value'`` pairs sorted lexicographically, or
        empty string if no attributes.
    """
    if not attrs:
        return ""
    pairs: list[str] = []
    safe_match = _UNRESERVED_COMMENT_RE.match
    for key in sorted(attrs):
        value = attrs[key]
        if value is None:
            continue
        q_key = key if safe_match(key) is not None else _quote_component(key)
        q_val = value if safe_match(value) is not None else _quote_component(value)
        pairs.append(f"{q_key}='{q_val}'")
    return ",".join(pairs)


def append_comment(expression: exp.Expr, attrs: Mapping[str, str | None]) -> exp.Expr:
    """Add sqlcommenter attributes as a comment on a parsed expression.

    Uses sqlglot's ``add_comments()`` API so the comment coexists with
    existing comments and optimizer hints.

    Args:
        expression: Parsed sqlglot expression tree.
        attrs: Attributes to serialize into the comment.

    Returns:
        The expression with the sqlcommenter comment added (mutated in place).
    """
    comment_body = generate_comment(attrs)
    if not comment_body:
        return expression
    expression.add_comments([comment_body])
    return expression


def parse_comment(expression: exp.Expr) -> tuple[exp.Expr, dict[str, str]]:
    """Extract sqlcommenter attributes from a parsed expression's comments.

    Identifies sqlcommenter comments by their ``key='value'`` structure,
    extracts the attributes, and removes the sqlcommenter comment from the
    expression while preserving other comments.

    Args:
        expression: Parsed sqlglot expression tree.

    Returns:
        Tuple of (expression_without_sqlcommenter_comment, parsed_attributes).
        If no sqlcommenter comment is found, returns the expression unchanged
        and an empty dict.
    """
    if not expression.comments:
        return expression, {}

    attrs: dict[str, str] = {}
    remaining_comments: list[str] = []

    for comment in expression.comments:
        stripped = comment.strip()
        if _is_sqlcommenter_comment(stripped):
            for raw_pair in stripped.split(","):
                pair = raw_pair.strip()
                eq_idx = pair.find("='")
                if eq_idx == -1:
                    continue
                raw_key = pair[:eq_idx]
                raw_value = pair[eq_idx + 2 :]
                raw_value = raw_value.removesuffix("'")
                attrs[unquote(raw_key)] = unquote(raw_value)
        else:
            remaining_comments.append(comment)

    if remaining_comments:
        expression.comments = remaining_comments
    else:
        expression.comments = None

    return expression, attrs


def split_sqlcomment(sql: str) -> tuple[str, str]:
    """Split a leading or trailing sqlcommenter block comment from SQL text.

    Args:
        sql: SQL text that may contain a sqlcommenter block comment.

    Returns:
        Tuple of ``(base_sql, comment_block)`` where ``comment_block`` is the
        full ``/* ... */`` comment or ``""`` when no sqlcommenter comment is present.
    """
    if "/*" not in sql:
        return sql, ""

    stripped = sql.rstrip()
    trailing_semi = stripped.endswith(";")
    candidate = stripped[:-1].rstrip() if trailing_semi else stripped
    if candidate.endswith("*/"):
        open_idx = candidate.rfind("/*")
        if open_idx != -1:
            inner = candidate[open_idx + 2 : -2].strip()
            if _is_sqlcommenter_comment(inner):
                comment_block = candidate[open_idx:].strip()
                prefix = candidate[:open_idx].rstrip()
                base_sql = f"{prefix};" if trailing_semi else prefix
                return base_sql, comment_block

    lstripped = sql.lstrip()
    if lstripped.startswith("/*"):
        close_idx = lstripped.find("*/")
        if close_idx != -1:
            inner = lstripped[2:close_idx].strip()
            if _is_sqlcommenter_comment(inner):
                comment_block = lstripped[: close_idx + 2].strip()
                rest = lstripped[close_idx + 2 :].lstrip()
                return rest, comment_block

    return sql, ""


def strip_sqlcomment(sql: str) -> str:
    """Remove a leading or trailing sqlcommenter block comment from SQL text.

    Args:
        sql: SQL text that may contain a sqlcommenter block comment.

    Returns:
        Clean SQL text without the sqlcommenter block comment.
    """
    base_sql, _ = split_sqlcomment(sql)
    return base_sql


def append_sqlcomment(sql: str, attrs: Mapping[str, str | None]) -> str:
    """Append or replace a sqlcommenter block comment on rendered SQL text.

    Args:
        sql: Rendered SQL text.
        attrs: Attributes to serialize into the comment.

    Returns:
        SQL text with the formatted sqlcommenter comment appended.
    """
    base_sql = strip_sqlcomment(sql) if "/*" in sql else sql
    return _append_comment(base_sql, attrs)


def format_wire_sqlcomment(
    sql: str,
    config: Any = None,
    *,
    attributes: Mapping[str, str | None] | None = None,
    enable_traceparent: bool = False,
    enable_context: bool = False,
    enable_correlation_id: bool = False,
) -> str:
    """Format wire-level SQL with static and dynamic sqlcommenter attributes.

    Args:
        sql: Compiled SQL string.
        config: Optional ``StatementConfig`` carrying sqlcommenter settings.
        attributes: Optional static attributes when ``config`` is omitted.
        enable_traceparent: Include OpenTelemetry ``traceparent`` when ``config`` is omitted.
        enable_context: Include ``SQLCommenterContext`` and ``CorrelationContext`` when ``config`` is omitted.
        enable_correlation_id: Include ``CorrelationContext`` when ``config`` is omitted.

    Returns:
        SQL string with wire-level sqlcommenter comment applied.
    """
    static_attrs: Mapping[str, str | None]
    if config is not None:
        stmt_cfg_cls = _STATEMENT_CONFIG_CLS
        if stmt_cfg_cls is None:
            stmt_cfg_cls = _resolve_statement_config_cls()
        if type(config) is stmt_cfg_cls:
            if not config.enable_sqlcommenter:
                return sql
            static_attrs = config.sqlcommenter_attributes or {}
            use_traceparent = bool(config.sqlcommenter_enable_traceparent)
            use_context = bool(config.sqlcommenter_enable_context)
            use_correlation_id = False
        else:
            if type(config) is dict or not getattr(config, "enable_sqlcommenter", False):
                return sql
            static_attrs = getattr(config, "sqlcommenter_attributes", None) or {}
            use_traceparent = bool(getattr(config, "sqlcommenter_enable_traceparent", False))
            use_context = bool(getattr(config, "sqlcommenter_enable_context", False))
            use_correlation_id = bool(getattr(config, "sqlcommenter_enable_correlation_id", False))
    else:
        static_attrs = attributes or {}
        use_traceparent = enable_traceparent
        use_context = enable_context
        use_correlation_id = enable_correlation_id

    merged = _comment_attributes(
        static_attrs,
        enable_traceparent=use_traceparent,
        enable_context=use_context,
        enable_correlation_id=use_correlation_id,
    )
    base_sql = strip_sqlcomment(sql) if "/*" in sql else sql
    return _append_comment(base_sql, merged)


def append_wire_sqlcomment(
    sql: str,
    config: Any = None,
    *,
    attributes: Mapping[str, str | None] | None = None,
    enable_traceparent: bool = False,
    enable_context: bool = False,
    enable_correlation_id: bool = False,
) -> str:
    """Append wire-level sqlcommenter comment to compiled SQL text.

    Args:
        sql: Compiled SQL string.
        config: Optional ``StatementConfig`` carrying sqlcommenter settings.
        attributes: Optional static attributes when ``config`` is omitted.
        enable_traceparent: Include OpenTelemetry ``traceparent`` when ``config`` is omitted.
        enable_context: Include ``SQLCommenterContext`` and ``CorrelationContext`` when ``config`` is omitted.
        enable_correlation_id: Include ``CorrelationContext`` when ``config`` is omitted.

    Returns:
        SQL string with wire-level sqlcommenter comment applied.
    """
    return format_wire_sqlcomment(
        sql,
        config,
        attributes=attributes,
        enable_traceparent=enable_traceparent,
        enable_context=enable_context,
        enable_correlation_id=enable_correlation_id,
    )


def create_sqlcommenter_statement_transformer(
    *,
    attributes: dict[str, str | None] | None = None,
    enable_traceparent: bool = False,
    enable_context: bool = False,
    enable_correlation_id: bool = False,
) -> Callable[[exp.Expr, Any], tuple[exp.Expr, Any]]:
    """Create a ``statement_transformer`` that adds sqlcommenter comments to the AST.

    Static attributes are pre-serialized at creation time. When
    ``enable_traceparent``, ``enable_context``, or ``enable_correlation_id`` is True,
    dynamic attributes are resolved per invocation.

    Args:
        attributes: Static key-value pairs to include in every comment.
        enable_traceparent: If True, auto-populate ``traceparent`` from the
            current OpenTelemetry span context on each invocation.
        enable_context: If True, read request-scoped attributes from
            :class:`SQLCommenterContext` and merge them with static attributes.
        enable_correlation_id: If True, read ``correlation_id`` from
            :class:`CorrelationContext` when not already present.

    Returns:
        A callable suitable for ``StatementConfig(statement_transformers=[...])``.
    """
    static_attrs: dict[str, str | None] = dict(attributes) if attributes else {}
    is_dynamic = enable_traceparent or enable_context or enable_correlation_id

    if not is_dynamic and not static_attrs:
        return _NOOP_SQLCOMMENTER_TRANSFORMER

    if not is_dynamic:
        return _StaticSQLCommenterTransformer(static_attrs)

    return _DynamicSQLCommenterTransformer(
        static_attrs,
        enable_traceparent=enable_traceparent,
        enable_context=enable_context,
        enable_correlation_id=enable_correlation_id,
    )


def clear_sqlcommenter_cache() -> None:
    """Clear cached percent-encoded sqlcommenter attribute components."""
    global _QUOTE_CACHE
    with _QUOTE_CACHE_LOCK:
        _QUOTE_CACHE = {}


def _resolve_statement_config_cls() -> "type[StatementConfig] | None":
    """Lazily resolve ``StatementConfig`` from ``sys.modules`` without importing it."""
    global _STATEMENT_CONFIG_CLS
    stmt_mod = sys.modules.get("sqlspec.core.statement")
    if stmt_mod is None:
        return None
    stmt_cfg_cls = getattr(stmt_mod, "StatementConfig", None)
    if isinstance(stmt_cfg_cls, type):
        resolved = cast("type[StatementConfig]", stmt_cfg_cls)
        _STATEMENT_CONFIG_CLS = resolved
        return resolved
    return None


def _quote_component(value: str) -> str:
    """Percent-encode a sqlcommenter key or value. Callers skip unreserved ASCII first."""
    global _QUOTE_CACHE
    cached = _QUOTE_CACHE.get(value)
    if cached is not None:
        return cached
    encoded = quote(value, safe="")
    with _QUOTE_CACHE_LOCK:
        cached = _QUOTE_CACHE.get(value)
        if cached is not None:
            return cached
        if len(_QUOTE_CACHE) < _QUOTE_CACHE_LIMIT:
            updated = dict(_QUOTE_CACHE)
            updated[value] = encoded
            _QUOTE_CACHE = updated
    return encoded


def _is_sqlcommenter_comment(comment: str) -> bool:
    """Validate that a comment body matches the SQLCommenter ``key='value'`` grammar."""
    stripped = comment.strip()
    return bool(stripped) and _SQLCOMMENTER_PAIR_RE.match(stripped) is not None


def _ends_with_line_comment(sql: str) -> bool:
    """Return True when the trailing line of ``sql`` contains an unquoted ``--`` comment."""
    length = len(sql)
    idx = 0
    in_squote = False
    in_dquote = False
    in_block_comment = False
    in_line_comment = False
    while idx < length:
        ch = sql[idx]
        if in_line_comment:
            if ch in ("\n", "\r"):
                in_line_comment = False
            idx += 1
            continue
        if in_block_comment:
            if ch == "*" and idx + 1 < length and sql[idx + 1] == "/":
                in_block_comment = False
                idx += 2
                continue
            idx += 1
            continue
        if in_squote:
            if ch == "'":
                if idx + 1 < length and sql[idx + 1] == "'":
                    idx += 2
                    continue
                in_squote = False
            idx += 1
            continue
        if in_dquote:
            if ch == '"':
                if idx + 1 < length and sql[idx + 1] == '"':
                    idx += 2
                    continue
                in_dquote = False
            idx += 1
            continue
        if ch == "'":
            in_squote = True
            idx += 1
            continue
        if ch == '"':
            in_dquote = True
            idx += 1
            continue
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
            in_line_comment = True
            idx += 2
            continue
        if ch == "/" and idx + 1 < length and sql[idx + 1] == "*":
            in_block_comment = True
            idx += 2
            continue
        idx += 1
    return in_line_comment


def _append_comment(sql: str, attrs: Mapping[str, str | None]) -> str:
    """Append a sqlcommenter block to rendered SQL text."""
    comment_body = generate_comment(attrs)
    if not comment_body:
        return sql

    stripped_sql = sql.rstrip()
    if not stripped_sql:
        return sql
    trailing_whitespace = sql[len(stripped_sql) :]
    comment = f"/* {comment_body} */"

    if stripped_sql.endswith(";"):
        before_semicolon = stripped_sql[:-1]
        statement = before_semicolon.rstrip()
        semicolon_padding = before_semicolon[len(statement) :]
        separator = "\n" if _ends_with_line_comment(statement) else " "
        return f"{statement}{separator}{comment}{semicolon_padding};{trailing_whitespace}"

    separator = "\n" if _ends_with_line_comment(stripped_sql) else " "
    return f"{stripped_sql}{separator}{comment}{trailing_whitespace}"


def _comment_attributes(
    static_attrs: Mapping[str, str | None] | None = None,
    *,
    enable_traceparent: bool = False,
    enable_context: bool = False,
    enable_correlation_id: bool = False,
) -> dict[str, str | None]:
    """Resolve static and dynamic sqlcommenter attributes for the current call."""
    merged: dict[str, str | None] = {}
    if enable_context:
        ctx_attrs = SQLCommenterContext.get()
        if ctx_attrs:
            merged.update(ctx_attrs)
    if enable_context or enable_correlation_id:
        correlation_id = CorrelationContext.get()
        if correlation_id and "correlation_id" not in merged:
            merged["correlation_id"] = correlation_id
    if static_attrs:
        merged.update(static_attrs)
    if enable_traceparent:
        trace_id, span_id = get_trace_context()
        if trace_id and span_id:
            merged["traceparent"] = f"00-{trace_id}-{span_id}-01"
    return merged


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _NoOpSQLCommenterTransformer:
    __slots__ = ()

    def __call__(self, expression: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        return expression, params

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _NoOpSQLCommenterTransformer)

    def __hash__(self) -> int:
        return hash(_NoOpSQLCommenterTransformer)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _StaticSQLCommenterTransformer:
    __slots__ = ("_comment_body",)

    def __init__(self, attrs: Mapping[str, str | None]) -> None:
        self._comment_body = generate_comment(attrs)

    def __call__(self, expression: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        if self._comment_body:
            updated = expression.copy()
            updated.add_comments([self._comment_body])
            return updated, params
        return expression, params

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _StaticSQLCommenterTransformer):
            return False
        return self._comment_body == other._comment_body

    def __hash__(self) -> int:
        return hash(self._comment_body)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DynamicSQLCommenterTransformer:
    __slots__ = ("_attrs_key", "_enable_context", "_enable_correlation_id", "_enable_traceparent", "_static_attrs")

    def __init__(
        self,
        static_attrs: Mapping[str, str | None],
        *,
        enable_traceparent: bool,
        enable_context: bool,
        enable_correlation_id: bool = False,
    ) -> None:
        self._static_attrs = dict(static_attrs)
        self._attrs_key = tuple(sorted(self._static_attrs.items()))
        self._enable_traceparent = enable_traceparent
        self._enable_context = enable_context
        self._enable_correlation_id = enable_correlation_id

    def __call__(self, expression: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        merged = _comment_attributes(
            self._static_attrs,
            enable_traceparent=self._enable_traceparent,
            enable_context=self._enable_context,
            enable_correlation_id=self._enable_correlation_id,
        )
        return append_comment(expression, merged), params

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _DynamicSQLCommenterTransformer):
            return False
        return (
            self._attrs_key == other._attrs_key
            and self._enable_traceparent == other._enable_traceparent
            and self._enable_context == other._enable_context
            and self._enable_correlation_id == other._enable_correlation_id
        )

    def __hash__(self) -> int:
        return hash((self._attrs_key, self._enable_traceparent, self._enable_context, self._enable_correlation_id))


_NOOP_SQLCOMMENTER_TRANSFORMER: Final = _NoOpSQLCommenterTransformer()
