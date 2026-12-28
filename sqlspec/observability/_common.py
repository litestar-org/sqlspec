"""Shared utilities for observability instrumentation."""

import functools
import hashlib
import re
import sys
from typing import Any, Final

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "compute_sql_hash",
    "get_trace_context",
    "get_w3c_trace_context",
    "redact_sql_literals",
    "resolve_db_system",
    "resolve_effective_db_system",
)

_QQUOTE_PATTERN: Final[str] = (
    r"(?P<qquote>(?<![A-Za-z0-9_])[nN]?[qQ]'(?:"
    r"\[(?>[^]]+|](?!'))*(?:\]'|\Z)"
    r"|\{(?>[^}]+|\}(?!'))*(?:\}'|\Z)"
    r"|<(?>[^>]+|>(?!'))*(?:>'|\Z)"
    r"|\((?>[^)]+|\)(?!'))*(?:\)'|\Z)"
    r"|(?P<qdelim>[^\s\[{<(])(?:(?!(?P=qdelim)')[\s\S])*(?:(?P=qdelim)'|\Z)"
    r"))"
)
_IDENT_ALTERNATIVE: Final[str] = (
    r"(?P<ident>(?:[ \t\r\n,;()=+*<>!|]+|(?:[ACDF-MOPST-WYZ_acdf-mopst-wyz]"
    r"|[eExXqQ](?!')|[nN](?![qQ]?')|[rR](?![bB]?['\"])|[bB](?![rR]?['\"]))[A-Za-z0-9_]*)+)"
)
_STANDARD_COMMENT_ALTERNATIVE: Final[str] = r"|(?P<comment>--[^\n]*(?:\n|\Z)|/\*[\s\S]*?(?:\*/|\Z))"
_HASH_COMMENT_ALTERNATIVE: Final[str] = r"|(?P<comment>--[^\n]*(?:\n|\Z)|#[^\n]*(?:\n|\Z)|/\*[\s\S]*?(?:\*/|\Z))"
_SHARED_SQL_MIDDLE: Final[str] = (
    r"|(?P<bquote>`(?>[^`]+|``)*(?:`|\Z))"
    r"|(?P<dollar>\$(?P<tag>(?:[A-Za-z_][A-Za-z0-9_]*)?)\$[\s\S]*?(?:\$(?P=tag)\$|\Z))"
    f"|{_QQUOTE_PATTERN}"
    r"|(?P<equote>(?<![A-Za-z0-9_])[eE]'(?>[^'\\]+|''|\\[\s\S])*(?:'|\\?\Z))"
)
_STRING_PREFIX_PATTERN: Final[str] = r"(?:(?<![A-Za-z0-9_])(?:[rR][bB]?|[bB][rR]?|[nNxX]))?"
_DQUOTE_IDENTIFIER_ALTERNATIVE: Final[str] = r"|(?P<dquote>\"(?>[^\"]+|\"\")*(?:\"|\Z))"
_TDSTRING_BACKSLASH_ALTERNATIVE: Final[str] = (
    rf'|(?P<tdstring>{_STRING_PREFIX_PATTERN}"""(?>[^"\\]+|\\[\s\S]|"(?!""))*(?:"""|\\?\Z))'
)
_TDSTRING_ANSI_ALTERNATIVE: Final[str] = rf'|(?P<tdstring>{_STRING_PREFIX_PATTERN}"""(?>[^"]+|"(?!""))*(?:"""|\Z))'
_DQUOTE_STRING_BACKSLASH_ALTERNATIVE: Final[str] = (
    rf'|(?P<dstring>{_STRING_PREFIX_PATTERN}"(?>[^"\\]+|""|\\[\s\S])*(?:"|\\?\Z))'
)
_DQUOTE_STRING_ANSI_ALTERNATIVE: Final[str] = rf'|(?P<dstring>{_STRING_PREFIX_PATTERN}"(?>[^"]+|"")*(?:"|\Z))'
_TSQUOTE_BACKSLASH_ALTERNATIVE: Final[str] = (
    rf"|(?P<tsquote>{_STRING_PREFIX_PATTERN}'''(?>[^'\\]+|\\[\s\S]|'(?!''))*(?:'''|\\?\Z))"
)
_TSQUOTE_ANSI_ALTERNATIVE: Final[str] = rf"|(?P<tsquote>{_STRING_PREFIX_PATTERN}'''(?>[^']+|'(?!''))*(?:'''|\Z))"
_SQUOTE_BACKSLASH_ALTERNATIVE: Final[str] = (
    rf"|(?P<squote>{_STRING_PREFIX_PATTERN}'(?>[^'\\]+|''|\\[\s\S])*(?:'|\\?\Z))"
)
_SQUOTE_ANSI_ALTERNATIVE: Final[str] = rf"|(?P<squote>{_STRING_PREFIX_PATTERN}'(?>[^']+|'')*(?:'|\Z))"
_NUMERIC_LITERAL_PATTERN: Final[str] = (
    r"|(?P<number>(?<![A-Za-z0-9_.$:?])(?:"
    r"0[xX][0-9A-Fa-f]+(?:_[0-9A-Fa-f]+)*"
    r"|(?:[0-9]+(?:_[0-9]+)*\.[0-9]*(?:_[0-9]+)*|\.[0-9]+(?:_[0-9]+)*|[0-9]+(?:_[0-9]+)*)"
    r"(?:[eE][+-]?[0-9]+(?:_[0-9]+)*)?"
    r")(?![A-Za-z_.]))"
)
_PATTERN_LOCK: Final = _Lock()
_REDACT_PATTERN_CACHE: Final[dict[tuple[bool, bool, bool, bool], re.Pattern[str]]] = {}
_IGNORE_LITERAL_GROUPS: Final[frozenset[str]] = frozenset({"ident", "comment", "dquote", "bquote"})
_DQUOTE_STRING_DB_SYSTEMS: Final[frozenset[str]] = frozenset({"mysql", "mariadb", "bigquery", "databricks", "spanner"})
_HASH_COMMENT_DB_SYSTEMS: Final[frozenset[str]] = frozenset({"mysql", "mariadb", "bigquery", "spanner"})
_TRIPLE_QUOTE_DB_SYSTEMS: Final[frozenset[str]] = frozenset({"bigquery", "spanner"})
_OTEL_TRACE_MODULE: Any = None
_OTEL_TRACE_RESOLVED = False
_SQLCOMMENTER_CONTEXT: Any = None

_DB_SYSTEM_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("sqlanywhere", "sqlanywhere"),
    ("sybase", "sybase"),
    ("cockroach", "cockroachdb"),
    ("asyncpg", "postgresql"),
    ("pg8000", "postgresql"),
    ("psycopg", "postgresql"),
    ("psqlpy", "postgresql"),
    ("postgres", "postgresql"),
    ("asyncmy", "mysql"),
    ("mariadb", "mariadb"),
    ("mysql", "mysql"),
    ("mssql", "mssql"),
    ("sqlserver", "mssql"),
    ("pyodbc", "mssql"),
    ("aiosqlite", "sqlite"),
    ("sqlite", "sqlite"),
    ("duckdb", "duckdb"),
    ("bigquery", "bigquery"),
    ("spanner", "spanner"),
    ("oracle", "oracle"),
    ("oracledb", "oracle"),
    ("db2", "db2"),
    ("pydrda", "db2"),
    ("databricks", "databricks"),
    ("snowflake", "snowflake"),
    ("teradata", "teradata"),
    ("vantage", "teradata"),
    ("adbc", "adbc"),
)


@functools.lru_cache(maxsize=32)
def resolve_db_system(adapter_or_driver: str) -> str:
    """Resolve adapter/driver name to OTel db.system value.

    Args:
        adapter_or_driver: Adapter or driver name.

    Returns:
        OTel db.system value.
    """
    normalized = adapter_or_driver.lower()
    for needle, system in _DB_SYSTEM_MAP:
        if needle in normalized:
            return system
    return "other_sql"


def resolve_effective_db_system(adapter: str, driver: str | None = None, db_system: str | None = None) -> str:
    """Resolve effective OTel db.system from explicit override, adapter, or driver.

    Args:
        adapter: Adapter or configuration class name.
        driver: Optional driver class name used when adapter resolves to ``other_sql``.
        db_system: Optional explicit backend system override from a session driver.

    Returns:
        Resolved OTel db.system value.
    """
    if db_system is not None:
        return db_system
    resolved = resolve_db_system(adapter)
    if resolved == "other_sql" and driver:
        return resolve_db_system(driver)
    return resolved


def get_trace_context() -> "tuple[str | None, str | None]":
    """Extract trace_id and span_id from the current OTel context.

    Returns:
        Tuple of trace_id and span_id if available, otherwise (None, None).
    """
    trace = _resolve_otel_trace()
    if trace is None:
        return None, None

    span: Any | None = trace.get_current_span()
    if span is None or not span.is_recording():
        return None, None

    ctx = span.get_span_context()
    if not ctx or not ctx.is_valid:
        return None, None

    if not ctx.trace_id or not ctx.span_id:
        return None, None

    return format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")


def get_w3c_trace_context() -> tuple[str | None, str]:
    """Extract W3C headers from recording or propagated OpenTelemetry spans."""
    trace = _resolve_otel_trace()
    if trace is not None:
        span = trace.get_current_span()
        context = span.get_span_context() if span is not None else None
        if context is not None and context.is_valid and context.trace_id and context.span_id:
            raw_flags = getattr(context, "trace_flags", None)
            flags = int(raw_flags) & 0xFF if raw_flags is not None else 1
            traceparent = f"00-{context.trace_id:032x}-{context.span_id:016x}-{flags:02x}"
            state = getattr(context, "trace_state", None)
            to_header = getattr(state, "to_header", None)
            return traceparent, str(to_header() or "") if callable(to_header) else ""
    fallback = _get_sqlcommenter_context() or {}
    parent = (fallback.get("traceparent") or "").strip()
    return (parent, (fallback.get("tracestate") or "").strip()) if parent else (None, "")


def compute_sql_hash(sql: str) -> str:
    """Return the 16-character SHA256 hash for SQL text.

    Args:
        sql: SQL statement text.

    Returns:
        SHA256 hash prefix.
    """
    return hashlib.sha256(sql.encode("utf-8"), usedforsecurity=False).hexdigest()[:16]


def redact_sql_literals(sql: str, *, dialect: str | None = None) -> str:
    """Mask string, dollar-quoted, Oracle alternative-quoted, and bare numeric SQL literals.

    Args:
        sql: SQL text to redact.
        dialect: Optional dialect, adapter, or db system name. For MySQL, MariaDB, BigQuery,
            Databricks, and Spanner, double-quoted spans are string literals and are masked;
            for BigQuery and Spanner, triple-quoted strings are also masked; for MySQL,
            MariaDB, BigQuery, and Spanner, ``#`` line comments are recognized.

    Returns:
        SQL text with literal values masked.
    """
    db_system = resolve_db_system(dialect) if dialect is not None else None
    is_dq_string = db_system in _DQUOTE_STRING_DB_SYSTEMS
    has_hash_comments = db_system in _HASH_COMMENT_DB_SYSTEMS
    has_triple_quotes = db_system in _TRIPLE_QUOTE_DB_SYSTEMS
    backslash_pattern = _get_redact_pattern(
        is_ansi=False, dq_string=is_dq_string, hash_comment=has_hash_comments, triple_quote=has_triple_quotes
    )
    spans, saw_bs_quote = _find_literal_ranges(sql, backslash_pattern)
    if saw_bs_quote:
        ansi_pattern = _get_redact_pattern(
            is_ansi=True, dq_string=is_dq_string, hash_comment=has_hash_comments, triple_quote=has_triple_quotes
        )
        ansi_spans, _ = _find_literal_ranges(sql, ansi_pattern)
        spans = _merge_literal_ranges(spans, ansi_spans)
    return _mask_literal_ranges(sql, spans)


def _resolve_otel_trace() -> Any:
    """Resolve and cache the optional ``opentelemetry.trace`` module once per process."""
    global _OTEL_TRACE_MODULE, _OTEL_TRACE_RESOLVED
    trace_mod = sys.modules.get("opentelemetry.trace")
    if trace_mod is not None:
        return trace_mod
    otel_pkg = sys.modules.get("opentelemetry")
    if otel_pkg is not None:
        otel_trace = getattr(otel_pkg, "trace", None)
        if otel_trace is not None:
            return otel_trace
    if _OTEL_TRACE_RESOLVED:
        return _OTEL_TRACE_MODULE
    try:
        from opentelemetry import trace

        _OTEL_TRACE_MODULE = trace
    except ImportError:
        _OTEL_TRACE_MODULE = None
    _OTEL_TRACE_RESOLVED = True
    return _OTEL_TRACE_MODULE


def _reset_otel_trace_cache() -> None:
    global _OTEL_TRACE_MODULE, _OTEL_TRACE_RESOLVED
    _OTEL_TRACE_MODULE = None
    _OTEL_TRACE_RESOLVED = False


def _get_sqlcommenter_context() -> Any:
    global _SQLCOMMENTER_CONTEXT
    if _SQLCOMMENTER_CONTEXT is None:
        from sqlspec.core.sqlcommenter import SQLCommenterContext

        _SQLCOMMENTER_CONTEXT = SQLCommenterContext
    return _SQLCOMMENTER_CONTEXT.get()


def _get_redact_pattern(*, is_ansi: bool, dq_string: bool, hash_comment: bool, triple_quote: bool) -> re.Pattern[str]:
    """Lazily compile and cache SQL literal redaction regexes by dialect capability."""
    key = (is_ansi, dq_string, hash_comment, triple_quote)
    cached = _REDACT_PATTERN_CACHE.get(key)
    if cached is not None:
        return cached
    with _PATTERN_LOCK:
        cached = _REDACT_PATTERN_CACHE.get(key)
        if cached is not None:
            return cached
        comment_alt = _HASH_COMMENT_ALTERNATIVE if hash_comment else _STANDARD_COMMENT_ALTERNATIVE
        if dq_string:
            triple_dq = (
                (_TDSTRING_ANSI_ALTERNATIVE if is_ansi else _TDSTRING_BACKSLASH_ALTERNATIVE) if triple_quote else ""
            )
            single_dq = _DQUOTE_STRING_ANSI_ALTERNATIVE if is_ansi else _DQUOTE_STRING_BACKSLASH_ALTERNATIVE
            dquote_alt = f"{triple_dq}{single_dq}"
        else:
            dquote_alt = _DQUOTE_IDENTIFIER_ALTERNATIVE
        triple_sq = (_TSQUOTE_ANSI_ALTERNATIVE if is_ansi else _TSQUOTE_BACKSLASH_ALTERNATIVE) if triple_quote else ""
        single_sq = _SQUOTE_ANSI_ALTERNATIVE if is_ansi else _SQUOTE_BACKSLASH_ALTERNATIVE
        compiled = re.compile(
            f"{_IDENT_ALTERNATIVE}{comment_alt}{dquote_alt}{_SHARED_SQL_MIDDLE}"
            f"{triple_sq}{single_sq}{_NUMERIC_LITERAL_PATTERN}"
        )
        _REDACT_PATTERN_CACHE[key] = compiled
        return compiled


def _find_literal_ranges(sql: str, pattern: re.Pattern[str]) -> tuple[list[tuple[int, int, bool]], bool]:
    r"""Collect literal redaction intervals and detect backslash-escaped quote sequences."""
    spans: list[tuple[int, int, bool]] = []
    saw_bs_quote = False
    for match in pattern.finditer(sql):
        group = match.lastgroup
        if group in _IGNORE_LITERAL_GROUPS:
            continue
        if group == "number":
            spans.append((match.start(), match.end(), False))
            continue
        if not saw_bs_quote and (
            (group in {"squote", "tsquote"} and "\\'" in match.group(0))
            or (group in {"dstring", "tdstring"} and '\\"' in match.group(0))
        ):
            saw_bs_quote = True
        spans.append((match.start(), match.end(), True))
    return spans, saw_bs_quote


def _merge_literal_ranges(
    primary_spans: list[tuple[int, int, bool]], secondary_spans: list[tuple[int, int, bool]]
) -> list[tuple[int, int, bool]]:
    """Compute the merged sorted union of backslash and ANSI literal intervals."""
    combined = sorted(primary_spans + secondary_spans, key=lambda item: (item[0], item[1]))
    if not combined:
        return []
    merged: list[tuple[int, int, bool]] = []
    cur_start, cur_end, cur_is_string = combined[0]
    for start, end, is_string in combined[1:]:
        if start < cur_end or (start == cur_end and cur_is_string == is_string):
            cur_end = max(cur_end, end)
            cur_is_string = cur_is_string or is_string
        else:
            merged.append((cur_start, cur_end, cur_is_string))
            cur_start, cur_end, cur_is_string = start, end, is_string
    merged.append((cur_start, cur_end, cur_is_string))
    return merged


def _mask_literal_ranges(sql: str, spans: list[tuple[int, int, bool]]) -> str:
    """Replace sorted disjoint intervals with string or numeric redaction masks."""
    if not spans:
        return sql
    parts: list[str] = []
    pos = 0
    for start, end, is_string in spans:
        if start > pos:
            parts.append(sql[pos:start])
        parts.append("'***'" if is_string else "***")
        pos = end
    if pos < len(sql):
        parts.append(sql[pos:])
    return "".join(parts)
