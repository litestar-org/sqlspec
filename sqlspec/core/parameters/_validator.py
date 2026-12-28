"""Parameter extraction utilities."""

import re
from bisect import bisect_left
from importlib.machinery import EXTENSION_SUFFIXES
from typing import TYPE_CHECKING, Final, final

from mypy_extensions import i64, mypyc_attr

from sqlspec.core.parameters._types import ParameterInfo, ParameterStyle

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if TYPE_CHECKING:
    ANSI_PARAMETER_REGEX: Final[re.Pattern[str]] = re.compile("")
    BRACKET_PARAMETER_REGEX: Final[re.Pattern[str]] = re.compile("")
    MYSQL_PARAMETER_REGEX: Final[re.Pattern[str]] = re.compile("")
    PARAMETER_REGEX: Final[re.Pattern[str]] = re.compile("")
    SNOWFLAKE_PARAMETER_REGEX: Final[re.Pattern[str]] = re.compile("")

__all__ = (
    "ANSI_PARAMETER_REGEX",
    "BRACKET_PARAMETER_REGEX",
    "MYSQL_PARAMETER_REGEX",
    "PARAMETER_REGEX",
    "SNOWFLAKE_PARAMETER_REGEX",
    "ParameterValidator",
    "unescape_qmark_operator",
)

_REGEX_FLAGS: Final = re.VERBOSE | re.IGNORECASE | re.MULTILINE | re.DOTALL
_BLOCK_COMMENT_PATTERN: Final = r"(?P<block_comment>/\*[^*]*(?:\*(?!/)[^*]*)*(?:\*/|\Z))"
_DOLLAR_QUOTED_PATTERN: Final = (
    r"(?P<dollar_quoted_string>(?<![A-Za-z0-9_$])\$(?P<dollar_quote_tag_inner>(?:[A-Za-z_]\w*)?)\$"
    r"[\s\S]*?(?:\$(?P=dollar_quote_tag_inner)\$|\Z))"
)
_ESCAPED_DQUOTE_BODY: Final = r'"[^"\\]*(?:(?:""|\\.)[^"\\]*)*(?:"|\\?\Z)'
_ESCAPED_SQUOTE_BODY: Final = r"'[^'\\]*(?:(?:''|\\.)[^'\\]*)*(?:'|\\?\Z)"
_ANSI_DQUOTE_BODY: Final = r'"[^"]*(?:""[^"]*)*(?:"|\Z)'
_ANSI_SQUOTE_BODY: Final = r"'[^']*(?:''[^']*)*(?:'|\Z)"
_BRACKET_IDENT_BODY: Final = r"\[[^\]]*(?:\]\][^\]]*)*(?:\]|\Z)"
_BACKTICK_IDENT_BODY: Final = r"`[^`]*(?:``[^`]*)*(?:`|\Z)"
_PLACEHOLDER_PATTERNS: Final = r"""
    (?P<pg_q_operator>\?\?|\?\||\?&) |
    (?P<pg_cast>::(?P<cast_type>\w+)) |
    (?P<sql_server_global>@@(?P<global_var_name>\w+)) |
    (?P<pyformat_named>%\((?P<pyformat_name>\w+)\)s) |
    (?P<pyformat_pos>%s(?!\w)) |
    (?P<positional_colon>(?<![A-Za-z0-9_]):(?P<colon_num>\d+)) |
    (?P<named_colon>(?<![A-Za-z0-9_]):(?P<colon_name>\w+)) |
    (?P<named_at>(?<![A-Za-z0-9_])@(?!sqlspec_)(?P<at_name>\w+)) |
    (?P<numeric>(?<![A-Za-z0-9_$])\$(?P<numeric_num>\d+)) |
    (?P<named_dollar_param>(?<![A-Za-z0-9_$])\$(?P<dollar_param_name>\w+)) |
    (?P<qmark>\?)
"""
_ANSI_QUOTES_PATTERN: Final = rf"""(?P<dquote>{_ANSI_DQUOTE_BODY}) |
    (?P<escape_squote>(?<![A-Za-z0-9_])E{_ESCAPED_SQUOTE_BODY}) |
    (?P<q_squote>(?<![A-Za-z0-9_])N?Q'(?:
        \[[\s\S]*?(?:\]'|\Z) |
        \{{[\s\S]*?(?:\}}'|\Z) |
        \([\s\S]*?(?:\)'|\Z) |
        <[\s\S]*?(?:>'|\Z) |
        (?P<q_delimiter>[^\s\[{{(<'])[\s\S]*?(?:(?P=q_delimiter)'|\Z)
    )) |
    (?P<squote>{_ANSI_SQUOTE_BODY})"""

_USE_NATIVE_SCAN: bool = (__file__ or "").endswith(tuple(EXTENSION_SUFFIXES))

_TRIGGER_DEFAULT: Final[re.Pattern[str]] = re.compile(r"['\"?%:@$\-/]")
_TRIGGER_BRACKET: Final[re.Pattern[str]] = re.compile(r"['\"\[?%:@$\-/]")
_TRIGGER_SQLITE: Final[re.Pattern[str]] = re.compile(r"['\"\[`?%:@$\-/]")
_TRIGGER_DATABRICKS: Final[re.Pattern[str]] = re.compile(r"['\"`?%:@$\-/]")
_TRIGGER_MYSQL: Final[re.Pattern[str]] = re.compile(r"['\"`#?%:@$\-/]")
_WORD_RE: Final[re.Pattern[str]] = re.compile(r"\w+")
_DIGITS_RE: Final[re.Pattern[str]] = re.compile(r"\d+")
_DOLLAR_TAG_RE: Final[re.Pattern[str]] = re.compile(r"\$(?:[A-Za-z_]\w*)?\$")
_PYFORMAT_NAMED_RE: Final[re.Pattern[str]] = re.compile(r"\((\w+)\)[sS]")
_ESCAPED_SQUOTE_RE: Final[re.Pattern[str]] = re.compile(_ESCAPED_SQUOTE_BODY, re.DOTALL)
_ESCAPED_DQUOTE_RE: Final[re.Pattern[str]] = re.compile(_ESCAPED_DQUOTE_BODY, re.DOTALL)
_SF_TABLE_STAGE_RE: Final[re.Pattern[str]] = re.compile(r"@(?:[A-Za-z_][A-Za-z0-9_$]*\.)*%[A-Za-z0-9_$]+")
_SF_NAMED_STAGE_RE: Final[re.Pattern[str]] = re.compile(r"@[A-Za-z_][A-Za-z0-9_$.]*")
_MYSQL_SET_WORD_RE: Final[re.Pattern[str]] = re.compile(r"(?<![A-Za-z0-9_$])set(?![A-Za-z0-9_$])", re.IGNORECASE)
_TSQL_DECLARE_WORD_RE: Final[re.Pattern[str]] = re.compile(r"(?<![A-Za-z0-9_$])declare(?![A-Za-z0-9_$])", re.IGNORECASE)
_Q_CLOSE_DELIMITERS: Final[dict[str, str]] = {"[": "]'", "{": "}'", "(": ")'", "<": ">'"}

_MASK_MIN_ORD: Final[i64] = 34
_MASK_DEFAULT: Final[i64] = (
    (1 << (34 - 34))
    | (1 << (36 - 34))
    | (1 << (37 - 34))
    | (1 << (39 - 34))
    | (1 << (45 - 34))
    | (1 << (47 - 34))
    | (1 << (58 - 34))
    | (1 << (63 - 34))
    | (1 << (64 - 34))
)
_MASK_BRACKET: Final[i64] = _MASK_DEFAULT | (1 << (91 - 34))
_MASK_SQLITE: Final[i64] = _MASK_BRACKET | (1 << (96 - 34))
_MASK_DATABRICKS: Final[i64] = _MASK_DEFAULT | (1 << (96 - 34))
_MASK_MYSQL: Final[i64] = _MASK_DEFAULT | (1 << (35 - 34)) | (1 << (96 - 34))
_MASK_DEFAULT_MAX_ORD: Final[i64] = 64
_MASK_BRACKET_MAX_ORD: Final[i64] = 91
_MASK_SQLITE_MAX_ORD: Final[i64] = 96
_MASK_DATABRICKS_MAX_ORD: Final[i64] = 96
_MASK_MYSQL_MAX_ORD: Final[i64] = 96

_ORD_DQUOTE: Final[i64] = 34
_ORD_HASH: Final[i64] = 35
_ORD_DOLLAR: Final[i64] = 36
_ORD_PERCENT: Final[i64] = 37
_ORD_AMP: Final[i64] = 38
_ORD_SQUOTE: Final[i64] = 39
_ORD_LPAREN: Final[i64] = 40
_ORD_RPAREN: Final[i64] = 41
_ORD_STAR: Final[i64] = 42
_ORD_DASH: Final[i64] = 45
_ORD_SLASH: Final[i64] = 47
_ORD_ZERO: Final[i64] = 48
_ORD_NINE: Final[i64] = 57
_ORD_COLON: Final[i64] = 58
_ORD_QMARK: Final[i64] = 63
_ORD_AT: Final[i64] = 64
_ORD_UPPER_A: Final[i64] = 65
_ORD_UPPER_E: Final[i64] = 69
_ORD_UPPER_N: Final[i64] = 78
_ORD_UPPER_Q: Final[i64] = 81
_ORD_UPPER_S: Final[i64] = 83
_ORD_UPPER_Z: Final[i64] = 90
_ORD_LBRACKET: Final[i64] = 91
_ORD_RBRACKET: Final[i64] = 93
_ORD_UNDERSCORE: Final[i64] = 95
_ORD_BACKTICK: Final[i64] = 96
_ORD_LOWER_A: Final[i64] = 97
_ORD_LOWER_E: Final[i64] = 101
_ORD_LOWER_N: Final[i64] = 110
_ORD_LOWER_Q: Final[i64] = 113
_ORD_LOWER_S: Final[i64] = 115
_ORD_LOWER_Z: Final[i64] = 122
_ORD_PIPE: Final[i64] = 124
_ORD_TILDE: Final[i64] = 126
_ORD_ASCII_LIMIT: Final[i64] = 128
_NQ_PREFIX_LEN: Final[i64] = 2

_SCANNER_ANSI: Final = "ansi"
_SCANNER_BRACKET: Final = "bracket"
_SCANNER_SQLITE: Final = "sqlite"
_SCANNER_DATABRICKS: Final = "databricks"
_SCANNER_NESTED: Final = "ansi_nested"
_SCANNER_MYSQL: Final = "mysql"
_SCANNER_GOOGLESQL: Final = "googlesql"
_SCANNER_SNOWFLAKE: Final = "snowflake"
_SCANNER_TSQL: Final = "tsql"
_BRACKET_SCANNERS: Final[frozenset[str]] = frozenset({_SCANNER_BRACKET, _SCANNER_TSQL, _SCANNER_SQLITE})
_ANSI_QUOTE_SCANNERS: Final[frozenset[str]] = frozenset({
    _SCANNER_ANSI,
    _SCANNER_NESTED,
    _SCANNER_BRACKET,
    _SCANNER_TSQL,
    _SCANNER_SQLITE,
})
_ASCII_IDENT_CHARS: Final[frozenset[str]] = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")
_ASCII_SF_WORD_CHARS: Final[frozenset[str]] = _ASCII_IDENT_CHARS | frozenset("$")
_ASCII_DOLLAR_TAG_START_CHARS: Final[frozenset[str]] = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_$"
)
_ASCII_DIGITS: Final[frozenset[str]] = frozenset("0123456789")
_QMARK_PG_FOLLOW_CHARS: Final[frozenset[str]] = frozenset("?|&")
_QMARK_ESCAPE: Final[str] = "??"
_DIALECT_SCANNER_MAP: Final[dict[str, str]] = {
    "snowflake": _SCANNER_SNOWFLAKE,
    "postgres": _SCANNER_NESTED,
    "postgresql": _SCANNER_NESTED,
    "pgvector": _SCANNER_NESTED,
    "paradedb": _SCANNER_NESTED,
    "pg_textsearch": _SCANNER_NESTED,
    "cockroach": _SCANNER_NESTED,
    "cockroachdb": _SCANNER_NESTED,
    "spangres": _SCANNER_NESTED,
    "duckdb": _SCANNER_NESTED,
    "tsql": _SCANNER_TSQL,
    "mssql": _SCANNER_TSQL,
    "sqlserver": _SCANNER_TSQL,
    "sybase": _SCANNER_TSQL,
    "ase": _SCANNER_TSQL,
    "sqlanywhere": _SCANNER_TSQL,
    "sqlite": _SCANNER_SQLITE,
    "databricks": _SCANNER_DATABRICKS,
    "oracle": _SCANNER_ANSI,
    "db2": _SCANNER_ANSI,
    "teradata": _SCANNER_ANSI,
    "vantage": _SCANNER_ANSI,
    "mysql": _SCANNER_MYSQL,
    "mariadb": _SCANNER_MYSQL,
    "bigquery": _SCANNER_GOOGLESQL,
    "spanner": _SCANNER_GOOGLESQL,
}
_OPERAND_LOOKBEHIND_CHARS: Final = 128
_ARRAY_SLICE_STOP_CHARS: Final[frozenset[str]] = frozenset(",;]=<>!|'\"`")
_EMPTY_INT_FROZENSET: Final[frozenset[int]] = frozenset()
_MYSQL_SET_BLOCK_OPENERS: Final[frozenset[str]] = frozenset({"BEGIN", "THEN", "ELSE", "DO"})
_MYSQL_ASSIGN_SCAN_REGEX: Final[re.Pattern[str]] = re.compile(
    rf"""
    {_ESCAPED_DQUOTE_BODY} |
    {_ESCAPED_SQUOTE_BODY} |
    {_BACKTICK_IDENT_BODY} |
    --[^\r\n]* |
    \#[^\r\n]* |
    /\*[^*]*(?:\*(?!/)[^*]*)*(?:\*/|\Z) |
    @@[A-Za-z_]\w* |
    := |
    (?P<at_var>(?<![A-Za-z0-9_@])@(?!sqlspec_)\w+) |
    (?P<word>[A-Za-z_][A-Za-z0-9_$]*) |
    (?P<punct>[(),;=])
    """,
    re.VERBOSE | re.DOTALL,
)
_TSQL_STATEMENT_BOUNDARY_KEYWORDS: Final[frozenset[str]] = frozenset({
    "ALTER",
    "BEGIN",
    "BREAK",
    "CLOSE",
    "COMMIT",
    "CONTINUE",
    "CREATE",
    "DEALLOCATE",
    "DELETE",
    "DROP",
    "ELSE",
    "END",
    "EXEC",
    "EXECUTE",
    "FETCH",
    "GO",
    "IF",
    "INSERT",
    "MERGE",
    "OPEN",
    "PRINT",
    "RAISERROR",
    "RETURN",
    "ROLLBACK",
    "SAVE",
    "SELECT",
    "SET",
    "THROW",
    "TRUNCATE",
    "UPDATE",
    "USE",
    "WAITFOR",
    "WHILE",
    "WITH",
})
_TSQL_DECLARE_SCAN_REGEX: Final[re.Pattern[str]] = re.compile(
    rf"""
    (?P<comment>--[^\r\n]* | /\*[^*]*(?:\*(?!/)[^*]*)*(?:\*/|\Z)) |
    {_ANSI_DQUOTE_BODY} |
    (?<![A-Za-z0-9_])E{_ESCAPED_SQUOTE_BODY} |
    (?<![A-Za-z0-9_])N?Q'(?:
        \[[\s\S]*?(?:\]'|\Z) |
        \{{[\s\S]*?(?:\}}'|\Z) |
        \([\s\S]*?(?:\)'|\Z) |
        <[\s\S]*?(?:>'|\Z) |
        (?P<q_delimiter>[^\s\[{{(<'])[\s\S]*?(?:(?P=q_delimiter)'|\Z)
    ) |
    {_ANSI_SQUOTE_BODY} |
    {_BRACKET_IDENT_BODY} |
    {_DOLLAR_QUOTED_PATTERN} |
    @@\w+ |
    \.[A-Za-z_][A-Za-z0-9_$]* |
    (?P<at_var>(?<![A-Za-z0-9_@])@(?!sqlspec_)\w+) |
    (?P<word>[A-Za-z_][A-Za-z0-9_$]*) |
    (?P<punct>[(),;]) |
    [^\s]
    """,
    _REGEX_FLAGS,
)


_OPERAND_START: Final = re.compile(r"(?:'|\$\d|:[A-Za-z_]|%s(?!\w)|%\(\w+\)s|@\w|\?)")
_PRECEDING_WORD: Final = re.compile(r"([A-Za-z_][A-Za-z0-9_$]*)\s*$")
_NON_OPERAND_KEYWORDS: Final[frozenset[str]] = frozenset([
    "select",
    "distinct",
    "all",
    "where",
    "and",
    "or",
    "not",
    "on",
    "when",
    "then",
    "else",
    "in",
    "like",
    "ilike",
    "between",
    "values",
    "set",
    "by",
    "limit",
    "offset",
    "having",
    "returning",
    "case",
    "is",
    "from",
    "using",
    "interval",
    "escape",
    "top",
    "fetch",
    "first",
    "next",
    "as",
    "any",
    "some",
    "exists",
    "join",
    "with",
    "union",
    "except",
    "intersect",
    "return",
    "call",
    "exec",
    "execute",
    "into",
    "over",
    "filter",
    "within",
    "end",
    "if",
])
_SNOWFLAKE_NON_OPERAND_KEYWORDS: Final[frozenset[str]] = _NON_OPERAND_KEYWORDS | frozenset({
    "default",
    "immediate",
    "qualify",
    "regexp",
    "rlike",
})


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterValidator:
    """Extracts placeholder metadata and dialect compatibility information."""

    __slots__ = ("_cache_hits", "_cache_max_size", "_cache_misses", "_last_entry", "_lock", "_parameter_cache")

    def __init__(self, cache_max_size: int = 5000) -> None:
        self._parameter_cache: dict[tuple[str, str | None], list[ParameterInfo]] = {}
        self._cache_max_size = max(cache_max_size, 0)
        self._cache_hits = 0
        self._cache_misses = 0
        self._last_entry: tuple[str, str | None, list[ParameterInfo]] | None = None
        self._lock = _Lock()

    def __reduce__(self) -> "tuple[type[ParameterValidator], tuple[int]]":
        """Reconstruct a fresh validator with an unlocked cache when pickled or copied."""
        return (ParameterValidator, (self._cache_max_size,))

    def set_cache_max_size(self, cache_max_size: int) -> None:
        """Update the maximum cache size for parameter metadata."""
        with self._lock:
            self._cache_max_size = max(cache_max_size, 0)
            if self._cache_max_size <= 0:
                self._last_entry = None
            while len(self._parameter_cache) > self._cache_max_size:
                oldest_key = next(iter(self._parameter_cache), None)
                if oldest_key is None:
                    break
                self._parameter_cache.pop(oldest_key, None)
                self._last_entry = None

    def clear_cache(self) -> None:
        """Clear cached parameter metadata and reset stats."""
        with self._lock:
            self._parameter_cache.clear()
            self._cache_hits = 0
            self._cache_misses = 0
            self._last_entry = None

    def cache_stats(self) -> "dict[str, int]":
        """Return cache statistics."""
        return {
            "hits": self._cache_hits,
            "misses": self._cache_misses,
            "size": len(self._parameter_cache),
            "max_size": self._cache_max_size,
        }

    def extract_parameters(self, sql: str, dialect: str | None = None) -> "list[ParameterInfo]":
        """Extract ordered parameter metadata from SQL text.

        Uses lock-free ``dict.get()`` lookups below capacity without mutating
        ``_last_entry``, and promotes LRU recency and ``_last_entry`` under lock
        only once the cache reaches ``_cache_max_size``.
        """
        last_entry = self._last_entry
        if last_entry is not None and last_entry[0] == sql and last_entry[1] == dialect:
            self._cache_hits += 1
            return last_entry[2]

        normalized_dialect = _resolve_scanner(dialect)
        max_size = self._cache_max_size
        if max_size <= 0:
            return self._extract_parameters_uncached(sql, normalized_dialect)

        cache = self._parameter_cache
        cache_key = (sql, normalized_dialect)
        cached_result = cache.get(cache_key)
        if cached_result is not None:
            self._cache_hits += 1
            if len(cache) < max_size:
                return cached_result
            with self._lock:
                if self._cache_max_size > 0 and cache.get(cache_key) is cached_result:
                    if len(cache) >= self._cache_max_size:
                        del cache[cache_key]
                        cache[cache_key] = cached_result
                    self._last_entry = (sql, dialect, cached_result)
            return cached_result
        self._cache_misses += 1

        parameters = self._extract_parameters_uncached(sql, normalized_dialect)
        with self._lock:
            if self._cache_max_size > 0:
                if cache_key not in cache and len(cache) >= self._cache_max_size:
                    oldest_key = next(iter(cache), None)
                    if oldest_key is not None:
                        cache.pop(oldest_key, None)
                cache[cache_key] = parameters
                self._last_entry = (sql, dialect, parameters)
        return parameters

    def _extract_snowflake_parameters(self, sql: str) -> "list[ParameterInfo]":
        """Distinguish colon binds from path access using preceding meaningful tokens.

        Comments and whitespace preserve the preceding expression. Operators and SQL
        expression-introducing keywords make the next colon a binding candidate.
        """
        if "?" not in sql and ":" not in sql and "%" not in sql:
            return []
        return _scan_snowflake_parameters(sql, track_colons=":" in sql)

    def _extract_parameters_uncached(self, sql: str, normalized_dialect: str | None = None) -> "list[ParameterInfo]":
        if normalized_dialect == _SCANNER_SNOWFLAKE:
            return self._extract_snowflake_parameters(sql)
        has_qmark = "?" in sql
        has_colon = ":" in sql
        has_dollar = "$" in sql
        has_percent = "%" in sql
        has_at = "@" in sql
        if not (has_qmark or has_colon or has_dollar or has_percent or has_at):
            return []
        if (
            not has_at
            and (int(has_qmark) + int(has_colon) + int(has_dollar) + int(has_percent)) == 1
            and "'" not in sql
            and '"' not in sql
            and "`" not in sql
            and "[" not in sql
            and "--" not in sql
            and "/*" not in sql
            and "#" not in sql
        ):
            if has_qmark:
                if "??" not in sql and "?|" not in sql and "?&" not in sql:
                    return _fast_scan_qmark(sql)
            elif has_colon:
                if "::" not in sql:
                    return _fast_scan_colon(sql)
            elif has_dollar:
                fast_dollar = _fast_scan_dollar(sql)
                if fast_dollar is not None:
                    return fast_dollar
            else:
                return _fast_scan_percent(sql)
        skipped_at_positions: frozenset[int] | set[int] = _EMPTY_INT_FROZENSET
        if has_at:
            if normalized_dialect == _SCANNER_MYSQL:
                skipped_at_positions = _mysql_variable_assignment_positions(sql)
            elif normalized_dialect == _SCANNER_TSQL:
                skipped_at_positions = _tsql_declared_variable_positions(sql)
        return _scan_parameters(sql, normalized_dialect, skipped_at_positions)


def unescape_qmark_operator(
    sql: str, param_info: "list[ParameterInfo] | None" = None, dialect: str | None = None
) -> "tuple[str, list[ParameterInfo]]":
    """Replace each ``??`` escape outside literals and comments with a single ``?``.

    Returns the rewritten SQL and ``param_info`` with positions shifted to match it.
    """
    infos = param_info if param_info is not None else []
    if _QMARK_ESCAPE not in sql:
        return sql, infos
    scanner = _resolve_scanner(dialect)
    escape_positions = _find_qmark_escape_positions(sql, scanner)
    if not escape_positions:
        return sql, infos
    segments: list[str] = []
    last_end = 0
    for start in escape_positions:
        segments.append(sql[last_end:start])
        segments.append("?")
        last_end = start + 2
    segments.append(sql[last_end:])
    shifted: list[ParameterInfo] = [
        ParameterInfo(
            name=info.name,
            style=info.style,
            position=info.position - bisect_left(escape_positions, info.position),
            ordinal=info.ordinal,
            placeholder_text=info.placeholder_text,
        )
        for info in infos
    ]
    return "".join(segments), shifted


def _module_getattr(name: str) -> "re.Pattern[str]":
    """Lazily compile legacy exported ``*_PARAMETER_REGEX`` patterns on first access.

    Installed into the module dictionary at the end of module initialization rather
    than defined directly as ``def __getattr__`` so mypyc's ``CPyImport_SetDunderAttrs``
    bootstrap probe for ``__file__`` does not invoke a compiled function before
    ``CPyStatic_globals`` is initialized.
    """
    compiled = _compile_exported_regex(name)
    if compiled is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    globals()[name] = compiled
    return compiled


def _compile_exported_regex(name: str) -> "re.Pattern[str] | None":
    if name == "PARAMETER_REGEX":
        return re.compile(
            rf"""
            (?P<dquote>{_ESCAPED_DQUOTE_BODY}) |
            (?P<squote>{_ESCAPED_SQUOTE_BODY}) |
            {_DOLLAR_QUOTED_PATTERN} |
            (?P<line_comment>--[^\r\n]*) |
            {_BLOCK_COMMENT_PATTERN} |
            {_PLACEHOLDER_PATTERNS}
            """,
            _REGEX_FLAGS,
        )
    if name == "ANSI_PARAMETER_REGEX":
        return re.compile(
            rf"""
            {_ANSI_QUOTES_PATTERN} |
            {_DOLLAR_QUOTED_PATTERN} |
            (?P<line_comment>--[^\r\n]*) |
            {_BLOCK_COMMENT_PATTERN} |
            {_PLACEHOLDER_PATTERNS}
            """,
            _REGEX_FLAGS,
        )
    if name == "BRACKET_PARAMETER_REGEX":
        return re.compile(
            rf"""
            {_ANSI_QUOTES_PATTERN} |
            (?P<bracket_identifier>{_BRACKET_IDENT_BODY}) |
            (?P<bquote>{_BACKTICK_IDENT_BODY}) |
            {_DOLLAR_QUOTED_PATTERN} |
            (?P<line_comment>--[^\r\n]*) |
            {_BLOCK_COMMENT_PATTERN} |
            {_PLACEHOLDER_PATTERNS}
            """,
            _REGEX_FLAGS,
        )
    if name == "MYSQL_PARAMETER_REGEX":
        return re.compile(
            rf"""
            (?P<dquote>{_ESCAPED_DQUOTE_BODY}) |
            (?P<squote>{_ESCAPED_SQUOTE_BODY}) |
            (?P<bquote>{_BACKTICK_IDENT_BODY}) |
            (?P<line_comment>(?:--|\#)[^\r\n]*) |
            {_BLOCK_COMMENT_PATTERN} |
            {_PLACEHOLDER_PATTERNS}
            """,
            _REGEX_FLAGS,
        )
    if name == "SNOWFLAKE_PARAMETER_REGEX":
        return re.compile(
            rf"""
            (?P<dquote>{_ESCAPED_DQUOTE_BODY}) |
            (?P<squote>{_ESCAPED_SQUOTE_BODY}) |
            (?P<dollar_quoted_string>\$\$[\s\S]*?(?:\$\$|\Z)) |
            (?P<line_comment>--[^\r\n]*) |
            {_BLOCK_COMMENT_PATTERN} |
            (?P<pg_q_operator>\?\?) |
            (?P<pg_cast>::(?P<cast_type>\w+)) |
            (?P<sql_server_global>@@(?P<global_var_name>\w+)) |
            (?P<sf_slash_comment>(?<!:)//[^\r\n]*) |
            (?P<sf_user_stage>@~) |
            (?P<sf_table_stage>@(?:[A-Za-z_][A-Za-z0-9_$]*\.)*%[A-Za-z0-9_$]+) |
            (?P<sf_named_stage>@[A-Za-z_][A-Za-z0-9_$.]*) |
            (?P<sf_numeric_dollar>\$\d+) |
            (?P<sf_session_var>\$[A-Za-z_]\w*) |
            (?P<pyformat_named>%\((?P<pyformat_name>\w+)\)s) |
            (?P<pyformat_pos>%s(?!\w)) |
            (?P<positional_colon>(?<![A-Za-z0-9_$"\]\)]):(?P<colon_num>\d+)) |
            (?P<named_colon>(?<![A-Za-z0-9_$"\]\)]):(?P<colon_name>\w+)) |
            (?P<qmark>\?) |
            (?P<sf_word>[A-Za-z_][A-Za-z0-9_$]*) |
            (?P<sf_other>[^\s])
            """,
            _REGEX_FLAGS,
        )
    return None


def _fast_scan_qmark(sql: str) -> "list[ParameterInfo]":
    parameters: list[ParameterInfo] = []
    idx: i64 = sql.find("?")
    while idx != -1:
        nxt: i64 = sql.find("?", idx + 1)
        if nxt != -1 and sql[idx + 1].isspace():
            cur: i64 = idx + 2
            while cur < nxt and sql[cur].isspace():
                cur += 1
            if cur == nxt and _follows_operand(sql, idx):
                idx = nxt
                continue
        parameters.append(ParameterInfo(None, ParameterStyle.QMARK, idx, len(parameters), "?"))
        idx = nxt
    return parameters


def _fast_scan_colon(sql: str) -> "list[ParameterInfo]":
    parameters: list[ParameterInfo] = []
    length: i64 = len(sql)
    pos: i64 = 0
    use_native = _USE_NATIVE_SCAN
    while True:
        idx: i64 = sql.find(":", pos)
        if idx == -1:
            return parameters
        nxt: i64 = idx + 1
        if nxt >= length:
            return parameters
        if idx > 0 and _is_ascii_ident_ord(ord(sql[idx - 1])):
            pos = nxt
            continue
        c1: i64 = ord(sql[nxt])
        if _ORD_LOWER_A <= c1 <= _ORD_LOWER_Z or _ORD_UPPER_A <= c1 <= _ORD_UPPER_Z or c1 == _ORD_UNDERSCORE:
            if use_native:
                w_end: i64 = _scan_word_end(sql, nxt, length)
            else:
                wm = _WORD_RE.match(sql, nxt)
                w_end = wm.end() if wm is not None else nxt
            parameters.append(
                ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_COLON, idx, len(parameters), sql[idx:w_end])
            )
            pos = w_end
        elif _ORD_ZERO <= c1 <= _ORD_NINE:
            if use_native:
                d_end: i64 = _scan_digits_end(sql, nxt, length)
            else:
                dm = _DIGITS_RE.match(sql, nxt)
                d_end = dm.end() if dm is not None else nxt
            parameters.append(
                ParameterInfo(sql[nxt:d_end], ParameterStyle.POSITIONAL_COLON, idx, len(parameters), sql[idx:d_end])
            )
            pos = d_end
        elif c1 >= _ORD_ASCII_LIMIT:
            dm = _DIGITS_RE.match(sql, nxt)
            if dm is not None:
                d_end = dm.end()
                parameters.append(
                    ParameterInfo(sql[nxt:d_end], ParameterStyle.POSITIONAL_COLON, idx, len(parameters), sql[idx:d_end])
                )
                pos = d_end
            else:
                wm = _WORD_RE.match(sql, nxt)
                if wm is not None:
                    w_end = wm.end()
                    parameters.append(
                        ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_COLON, idx, len(parameters), sql[idx:w_end])
                    )
                    pos = w_end
                else:
                    pos = nxt
        else:
            pos = nxt


def _fast_scan_dollar(sql: str) -> "list[ParameterInfo] | None":
    parameters: list[ParameterInfo] = []
    length: i64 = len(sql)
    pos: i64 = 0
    use_native = _USE_NATIVE_SCAN
    while True:
        idx: i64 = sql.find("$", pos)
        if idx == -1:
            return parameters
        nxt: i64 = idx + 1
        if nxt >= length:
            return parameters
        if idx > 0 and _is_sf_word_ord(ord(sql[idx - 1])):
            pos = nxt
            continue
        c1: i64 = ord(sql[nxt])
        if _ORD_ZERO <= c1 <= _ORD_NINE:
            if use_native:
                d_end: i64 = _scan_digits_end(sql, nxt, length)
            else:
                dm = _DIGITS_RE.match(sql, nxt)
                d_end = dm.end() if dm is not None else nxt
            parameters.append(
                ParameterInfo(sql[nxt:d_end], ParameterStyle.NUMERIC, idx, len(parameters), sql[idx:d_end])
            )
            pos = d_end
        else:
            return None


def _fast_scan_percent(sql: str) -> "list[ParameterInfo]":
    parameters: list[ParameterInfo] = []
    length: i64 = len(sql)
    pos: i64 = 0
    while True:
        idx: i64 = sql.find("%", pos)
        if idx == -1:
            return parameters
        nxt: i64 = idx + 1
        if nxt >= length:
            return parameters
        c1: i64 = ord(sql[nxt])
        if c1 in (_ORD_LOWER_S, _ORD_UPPER_S):
            if nxt + 1 >= length or not _is_word_char_at(sql, nxt + 1):
                placeholder = "%s" if c1 == _ORD_LOWER_S else "%S"
                parameters.append(
                    ParameterInfo(None, ParameterStyle.POSITIONAL_PYFORMAT, idx, len(parameters), placeholder)
                )
                pos = idx + 2
                continue
        elif c1 == _ORD_LPAREN:
            py_match = _PYFORMAT_NAMED_RE.match(sql, nxt)
            if py_match is not None:
                p_end: i64 = py_match.end()
                parameters.append(
                    ParameterInfo(
                        py_match.group(1), ParameterStyle.NAMED_PYFORMAT, idx, len(parameters), sql[idx:p_end]
                    )
                )
                pos = p_end
                continue
        pos = nxt


def _is_ascii_ident_ord(code: i64) -> bool:
    return (
        (_ORD_LOWER_A <= code <= _ORD_LOWER_Z)
        or (_ORD_UPPER_A <= code <= _ORD_UPPER_Z)
        or (_ORD_ZERO <= code <= _ORD_NINE)
        or code == _ORD_UNDERSCORE
    )


def _is_sf_word_ord(code: i64) -> bool:
    return _is_ascii_ident_ord(code) or code == _ORD_DOLLAR


def _is_sf_colon_block_prev(code: i64) -> bool:
    return _is_ascii_ident_ord(code) or code in (_ORD_DOLLAR, _ORD_DQUOTE, _ORD_RBRACKET, _ORD_RPAREN)


def _is_word_char_at(sql: str, idx: i64) -> bool:
    code: i64 = ord(sql[idx])
    if code < _ORD_ASCII_LIMIT:
        return _is_ascii_ident_ord(code)
    return _WORD_RE.match(sql, idx) is not None


def _scan_digits_end(sql: str, start: i64, length: i64) -> i64:
    code: i64 = ord(sql[start])
    if _ORD_ZERO <= code <= _ORD_NINE:
        end: i64 = start + 1
        while end < length:
            nxt: i64 = ord(sql[end])
            if _ORD_ZERO <= nxt <= _ORD_NINE:
                end += 1
                continue
            if nxt >= _ORD_ASCII_LIMIT:
                dm = _DIGITS_RE.match(sql, end)
                if dm is not None:
                    return dm.end()
            break
        return end
    if code >= _ORD_ASCII_LIMIT:
        dm = _DIGITS_RE.match(sql, start)
        if dm is not None:
            return dm.end()
    return start


def _scan_word_end(sql: str, start: i64, length: i64) -> i64:
    code: i64 = ord(sql[start])
    if code < _ORD_ASCII_LIMIT:
        if not _is_ascii_ident_ord(code):
            return start
        end: i64 = start + 1
        while end < length:
            nxt: i64 = ord(sql[end])
            if nxt < _ORD_ASCII_LIMIT:
                if _is_ascii_ident_ord(nxt):
                    end += 1
                    continue
                return end
            wm = _WORD_RE.match(sql, end)
            return wm.end() if wm is not None else end
        return end
    wm = _WORD_RE.match(sql, start)
    return wm.end() if wm is not None else start


def _skip_doubled_quote(sql: str, start: i64, length: i64, quote: str, quote_ord: i64) -> i64:
    cur: i64 = start + 1
    while True:
        q: i64 = sql.find(quote, cur)
        if q == -1:
            return length
        if q + 1 < length and ord(sql[q + 1]) == quote_ord:
            cur = q + 2
            continue
        return q + 1


def _skip_triple_quoted(sql: str, start: i64, length: i64, quote_ch: str) -> i64:
    """Advance past a GoogleSQL triple-quoted string literal with backslash escapes."""
    pos: i64 = start + 3
    while pos < length:
        ch = sql[pos]
        if ch == "\\":
            pos += 2
            continue
        if ch == quote_ch and pos + 2 < length and sql[pos + 1] == quote_ch and sql[pos + 2] == quote_ch:
            return pos + 3
        pos += 1
    return length


def _skip_escaped_squote(sql: str, start: i64, length: i64) -> i64:
    q: i64 = sql.find("'", start + 1)
    if q == -1:
        return length
    if sql.find("\\", start + 1, q) == -1 and (q + 1 >= length or ord(sql[q + 1]) != _ORD_SQUOTE):
        return q + 1
    match = _ESCAPED_SQUOTE_RE.match(sql, start)
    return match.end() if match is not None else length


def _skip_escaped_dquote(sql: str, start: i64, length: i64) -> i64:
    q: i64 = sql.find('"', start + 1)
    if q == -1:
        return length
    if sql.find("\\", start + 1, q) == -1 and (q + 1 >= length or ord(sql[q + 1]) != _ORD_DQUOTE):
        return q + 1
    match = _ESCAPED_DQUOTE_RE.match(sql, start)
    return match.end() if match is not None else length


def _skip_ansi_squote(sql: str, idx: i64, token_floor: i64, length: i64) -> i64:
    if idx > token_floor:
        prev: i64 = ord(sql[idx - 1])
        if prev in (_ORD_UPPER_E, _ORD_LOWER_E) and (idx == 1 or not _is_ascii_ident_ord(ord(sql[idx - 2]))):
            return _skip_escaped_squote(sql, idx, length)
        if prev in (_ORD_UPPER_Q, _ORD_LOWER_Q):
            is_q = idx == 1 or not _is_ascii_ident_ord(ord(sql[idx - 2]))
            if not is_q and idx - 1 > token_floor and ord(sql[idx - 2]) in (_ORD_UPPER_N, _ORD_LOWER_N):
                is_q = idx == _NQ_PREFIX_LEN or not _is_ascii_ident_ord(ord(sql[idx - 3]))
            if is_q and idx + 1 < length:
                delim = sql[idx + 1]
                if delim != "'" and not delim.isspace():
                    close_marker = _Q_CLOSE_DELIMITERS.get(delim)
                    if close_marker is None:
                        close_marker = f"{delim}'"
                    q_end: i64 = sql.find(close_marker, idx + 2)
                    return q_end + 2 if q_end != -1 else length
    return _skip_doubled_quote(sql, idx, length, "'", _ORD_SQUOTE)


def _skip_doubled_quote_str(sql: str, start: int, length: int, quote: str) -> int:
    cur = start + 1
    while True:
        q = sql.find(quote, cur)
        if q == -1:
            return length
        if q + 1 < length and sql[q + 1] == quote:
            cur = q + 2
            continue
        return q + 1


def _skip_escaped_squote_str(sql: str, start: int, length: int) -> int:
    q = sql.find("'", start + 1)
    if q == -1:
        return length
    if sql.find("\\", start + 1, q) == -1 and (q + 1 >= length or sql[q + 1] != "'"):
        return q + 1
    match = _ESCAPED_SQUOTE_RE.match(sql, start)
    return match.end() if match is not None else length


def _skip_escaped_dquote_str(sql: str, start: int, length: int) -> int:
    q = sql.find('"', start + 1)
    if q == -1:
        return length
    if sql.find("\\", start + 1, q) == -1 and (q + 1 >= length or sql[q + 1] != '"'):
        return q + 1
    match = _ESCAPED_DQUOTE_RE.match(sql, start)
    return match.end() if match is not None else length


def _skip_ansi_squote_str(sql: str, idx: int, token_floor: int, length: int) -> int:
    if idx > token_floor:
        prev = sql[idx - 1]
        if prev in ("E", "e") and (idx == 1 or sql[idx - 2] not in _ASCII_IDENT_CHARS):
            return _skip_escaped_squote_str(sql, idx, length)
        if prev in ("Q", "q"):
            is_q = idx == 1 or sql[idx - 2] not in _ASCII_IDENT_CHARS
            if not is_q and idx - 1 > token_floor and sql[idx - 2] in ("N", "n"):
                is_q = idx == _NQ_PREFIX_LEN or sql[idx - 3] not in _ASCII_IDENT_CHARS
            if is_q and idx + 1 < length:
                delim = sql[idx + 1]
                if delim != "'" and not delim.isspace():
                    close_marker = _Q_CLOSE_DELIMITERS.get(delim)
                    if close_marker is None:
                        close_marker = f"{delim}'"
                    q_end = sql.find(close_marker, idx + 2)
                    return q_end + 2 if q_end != -1 else length
    return _skip_doubled_quote_str(sql, idx, length, "'")


def _line_comment_end(sql: str, start: i64, length: i64) -> i64:
    nl: i64 = sql.find("\n", start)
    cr: i64 = sql.find("\r", start)
    if nl == -1:
        return cr if cr != -1 else length
    if cr == -1 or nl < cr:
        return nl
    return cr


def _nested_comment_end(sql: str, start: i64) -> i64:
    """Return the index after the block comment that opens at ``start``, honoring nesting.

    Args:
        sql: SQL text.
        start: Index of the opening ``/*``.

    Returns:
        Index just past the matching ``*/`` at depth zero, or ``len(sql)`` when unterminated.
    """
    depth: i64 = 1
    index: i64 = start + 2
    length: i64 = len(sql)
    while depth > 0:
        next_close: i64 = sql.find("*/", index)
        if next_close == -1:
            return length
        next_open: i64 = sql.find("/*", index, next_close + 1)
        if next_open != -1:
            depth += 1
            index = next_open + 2
        else:
            depth -= 1
            index = next_close + 2
    return index


def _next_trigger_native(sql: str, pos: i64, length: i64, mask: i64, max_ord: i64) -> i64:
    idx: i64 = pos
    while idx < length:
        code: i64 = ord(sql[idx])
        if _MASK_MIN_ORD <= code <= max_ord and ((mask >> (code - _MASK_MIN_ORD)) & 1) != 0:
            return idx
        idx += 1
    return -1


def _is_qmark_jsonb_operator(sql: str, idx: i64, length: i64) -> bool:
    cur: i64 = idx + 1
    while cur < length and sql[cur].isspace():
        cur += 1
    if cur >= length:
        return False
    first: i64 = ord(sql[cur])
    if first not in (_ORD_SQUOTE, _ORD_DOLLAR, _ORD_COLON, _ORD_PERCENT, _ORD_AT, _ORD_QMARK):
        return False
    return _OPERAND_START.match(sql, cur) is not None and _follows_operand(sql, idx)


def _scan_colon_token(sql: str, idx: i64, length: i64, parameters: "list[ParameterInfo]") -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        if ord(sql[nxt]) == _ORD_COLON:
            cast_end: i64 = _scan_word_end(sql, nxt + 1, length) if nxt + 1 < length else nxt + 1
            return cast_end if cast_end > nxt + 1 else nxt
        if idx == 0 or not _is_ascii_ident_ord(ord(sql[idx - 1])):
            d_end: i64 = _scan_digits_end(sql, nxt, length)
            if d_end > nxt:
                if not _is_positional_array_slice(sql, idx):
                    parameters.append(
                        ParameterInfo(
                            sql[nxt:d_end], ParameterStyle.POSITIONAL_COLON, idx, len(parameters), sql[idx:d_end]
                        )
                    )
                return d_end
            w_end: i64 = _scan_word_end(sql, nxt, length)
            if w_end > nxt:
                parameters.append(
                    ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_COLON, idx, len(parameters), sql[idx:w_end])
                )
                return w_end
    return nxt


def _scan_dollar_token(
    sql: str, idx: i64, length: i64, allow_dollar_quote: bool, parameters: "list[ParameterInfo]"
) -> i64:
    nxt: i64 = idx + 1
    if nxt < length and (idx == 0 or not _is_sf_word_ord(ord(sql[idx - 1]))):
        c1: i64 = ord(sql[nxt])
        if allow_dollar_quote and (
            c1 in (_ORD_DOLLAR, _ORD_UNDERSCORE)
            or (_ORD_LOWER_A <= c1 <= _ORD_LOWER_Z)
            or (_ORD_UPPER_A <= c1 <= _ORD_UPPER_Z)
        ):
            if c1 == _ORD_DOLLAR:
                dq_end: i64 = sql.find("$$", nxt + 1)
                return dq_end + 2 if dq_end != -1 else length
            tag_match = _DOLLAR_TAG_RE.match(sql, idx)
            if tag_match is not None:
                tag = tag_match.group(0)
                dq_end = sql.find(tag, tag_match.end())
                return dq_end + len(tag) if dq_end != -1 else length
        d_end: i64 = _scan_digits_end(sql, nxt, length)
        if d_end > nxt:
            parameters.append(
                ParameterInfo(sql[nxt:d_end], ParameterStyle.NUMERIC, idx, len(parameters), sql[idx:d_end])
            )
            return d_end
        w_end: i64 = _scan_word_end(sql, nxt, length)
        if w_end > nxt:
            parameters.append(
                ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_DOLLAR, idx, len(parameters), sql[idx:w_end])
            )
            return w_end
    return nxt


def _scan_at_token(
    sql: str,
    idx: i64,
    length: i64,
    skipped_at_positions: "frozenset[int] | set[int]",
    parameters: "list[ParameterInfo]",
) -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        c1: i64 = ord(sql[nxt])
        if c1 == _ORD_AT:
            g_end: i64 = _scan_word_end(sql, nxt + 1, length) if nxt + 1 < length else nxt + 1
            return g_end if g_end > nxt + 1 else nxt
        if idx == 0 or not _is_ascii_ident_ord(ord(sql[idx - 1])):
            w_end: i64 = _scan_word_end(sql, nxt, length)
            if w_end > nxt and (c1 not in (_ORD_LOWER_S, _ORD_UPPER_S) or sql[nxt : nxt + 8].lower() != "sqlspec_"):
                if not skipped_at_positions or idx not in skipped_at_positions:
                    parameters.append(
                        ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_AT, idx, len(parameters), sql[idx:w_end])
                    )
                return w_end
    return nxt


def _scan_percent_token(sql: str, idx: i64, length: i64, parameters: "list[ParameterInfo]") -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        c1: i64 = ord(sql[nxt])
        if c1 in (_ORD_LOWER_S, _ORD_UPPER_S) and (nxt + 1 >= length or not _is_word_char_at(sql, nxt + 1)):
            placeholder = "%s" if c1 == _ORD_LOWER_S else "%S"
            parameters.append(
                ParameterInfo(None, ParameterStyle.POSITIONAL_PYFORMAT, idx, len(parameters), placeholder)
            )
            return idx + 2
        if c1 == _ORD_LPAREN:
            py_match = _PYFORMAT_NAMED_RE.match(sql, nxt)
            if py_match is not None:
                p_end: i64 = py_match.end()
                parameters.append(
                    ParameterInfo(
                        py_match.group(1), ParameterStyle.NAMED_PYFORMAT, idx, len(parameters), sql[idx:p_end]
                    )
                )
                return p_end
    return nxt


def _scan_parameters_native(
    sql: str,
    mask: i64,
    max_ord: i64,
    ansi_quotes: bool,
    nested_comments: bool,
    allow_dollar_quote: bool,
    triple_quotes: bool,
    skipped_at_positions: "frozenset[int] | set[int]",
) -> "list[ParameterInfo]":
    parameters: list[ParameterInfo] = []
    length: i64 = len(sql)
    pos: i64 = 0

    while pos < length:
        idx: i64 = pos
        code: i64 = 0
        while idx < length:
            c: i64 = ord(sql[idx])
            if _MASK_MIN_ORD <= c <= max_ord and ((mask >> (c - _MASK_MIN_ORD)) & 1) != 0:
                code = c
                break
            idx += 1
        if idx >= length:
            return parameters

        if code == _ORD_SQUOTE:
            if (
                triple_quotes
                and idx + 2 < length
                and ord(sql[idx + 1]) == _ORD_SQUOTE
                and ord(sql[idx + 2]) == _ORD_SQUOTE
            ):
                pos = _skip_triple_quoted(sql, idx, length, "'")
            else:
                pos = (
                    _skip_ansi_squote(sql, idx, pos, length) if ansi_quotes else _skip_escaped_squote(sql, idx, length)
                )
        elif code == _ORD_DQUOTE:
            if (
                triple_quotes
                and idx + 2 < length
                and ord(sql[idx + 1]) == _ORD_DQUOTE
                and ord(sql[idx + 2]) == _ORD_DQUOTE
            ):
                pos = _skip_triple_quoted(sql, idx, length, '"')
            else:
                pos = (
                    _skip_doubled_quote(sql, idx, length, '"', _ORD_DQUOTE)
                    if ansi_quotes
                    else _skip_escaped_dquote(sql, idx, length)
                )
        elif code == _ORD_LBRACKET:
            pos = _skip_doubled_quote(sql, idx, length, "]", _ORD_RBRACKET)
        elif code == _ORD_BACKTICK:
            pos = _skip_doubled_quote(sql, idx, length, "`", _ORD_BACKTICK)
        elif code == _ORD_DASH:
            pos = (
                _line_comment_end(sql, idx + 2, length)
                if idx + 1 < length and ord(sql[idx + 1]) == _ORD_DASH
                else idx + 1
            )
        elif code == _ORD_HASH:
            pos = _line_comment_end(sql, idx + 1, length)
        elif code == _ORD_SLASH:
            if idx + 1 < length and ord(sql[idx + 1]) == _ORD_STAR:
                if nested_comments:
                    pos = _nested_comment_end(sql, idx)
                else:
                    end_comment: i64 = sql.find("*/", idx + 2)
                    pos = end_comment + 2 if end_comment != -1 else length
            else:
                pos = idx + 1
        elif code == _ORD_QMARK:
            if idx + 1 < length and ord(sql[idx + 1]) in (_ORD_QMARK, _ORD_PIPE, _ORD_AMP):
                pos = idx + 2
            else:
                if not _is_qmark_jsonb_operator(sql, idx, length):
                    parameters.append(ParameterInfo(None, ParameterStyle.QMARK, idx, len(parameters), "?"))
                pos = idx + 1
        elif code == _ORD_COLON:
            pos = _scan_colon_token(sql, idx, length, parameters)
        elif code == _ORD_DOLLAR:
            pos = _scan_dollar_token(sql, idx, length, allow_dollar_quote, parameters)
        elif code == _ORD_AT:
            pos = _scan_at_token(sql, idx, length, skipped_at_positions, parameters)
        elif code == _ORD_PERCENT:
            pos = _scan_percent_token(sql, idx, length, parameters)
        else:
            pos = idx + 1
    return parameters


def _scan_colon_token_str(sql: str, idx: int, length: int, parameters: "list[ParameterInfo]") -> int:
    nxt = idx + 1
    if nxt < length:
        nxt_ch = sql[nxt]
        if nxt_ch == ":":
            wm = _WORD_RE.match(sql, nxt + 1) if nxt + 1 < length else None
            return wm.end() if wm is not None else nxt
        if idx == 0 or sql[idx - 1] not in _ASCII_IDENT_CHARS:
            dm = _DIGITS_RE.match(sql, nxt) if (nxt_ch in _ASCII_DIGITS or not nxt_ch.isascii()) else None
            if dm is not None:
                d_end = dm.end()
                if not _is_positional_array_slice(sql, idx):
                    parameters.append(
                        ParameterInfo(
                            sql[nxt:d_end], ParameterStyle.POSITIONAL_COLON, idx, len(parameters), sql[idx:d_end]
                        )
                    )
                return d_end
            wm = _WORD_RE.match(sql, nxt)
            if wm is not None:
                w_end = wm.end()
                parameters.append(
                    ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_COLON, idx, len(parameters), sql[idx:w_end])
                )
                return w_end
    return nxt


def _scan_dollar_token_str(
    sql: str, idx: int, length: int, allow_dollar_quote: bool, parameters: "list[ParameterInfo]"
) -> int:
    nxt = idx + 1
    if nxt < length and (idx == 0 or sql[idx - 1] not in _ASCII_SF_WORD_CHARS):
        nxt_ch = sql[nxt]
        if allow_dollar_quote and nxt_ch in _ASCII_DOLLAR_TAG_START_CHARS:
            if nxt_ch == "$":
                dq_end = sql.find("$$", nxt + 1)
                return dq_end + 2 if dq_end != -1 else length
            tag_match = _DOLLAR_TAG_RE.match(sql, idx)
            if tag_match is not None:
                tag = tag_match.group(0)
                dq_end = sql.find(tag, tag_match.end())
                return dq_end + len(tag) if dq_end != -1 else length
        dm = _DIGITS_RE.match(sql, nxt) if (nxt_ch in _ASCII_DIGITS or not nxt_ch.isascii()) else None
        if dm is not None:
            d_end = dm.end()
            parameters.append(
                ParameterInfo(sql[nxt:d_end], ParameterStyle.NUMERIC, idx, len(parameters), sql[idx:d_end])
            )
            return d_end
        wm = _WORD_RE.match(sql, nxt)
        if wm is not None:
            w_end = wm.end()
            parameters.append(
                ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_DOLLAR, idx, len(parameters), sql[idx:w_end])
            )
            return w_end
    return nxt


def _scan_at_token_str(
    sql: str,
    idx: int,
    length: int,
    skipped_at_positions: "frozenset[int] | set[int]",
    parameters: "list[ParameterInfo]",
) -> int:
    nxt = idx + 1
    if nxt < length:
        nxt_ch = sql[nxt]
        if nxt_ch == "@":
            wm = _WORD_RE.match(sql, nxt + 1) if nxt + 1 < length else None
            return wm.end() if wm is not None else nxt
        if idx == 0 or sql[idx - 1] not in _ASCII_IDENT_CHARS:
            wm = _WORD_RE.match(sql, nxt)
            if wm is not None and (nxt_ch not in ("s", "S") or sql[nxt : nxt + 8].lower() != "sqlspec_"):
                w_end = wm.end()
                if not skipped_at_positions or idx not in skipped_at_positions:
                    parameters.append(
                        ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_AT, idx, len(parameters), sql[idx:w_end])
                    )
                return w_end
    return nxt


def _scan_percent_token_str(sql: str, idx: int, length: int, parameters: "list[ParameterInfo]") -> int:
    nxt = idx + 1
    if nxt < length:
        nxt_ch = sql[nxt]
        if nxt_ch in ("s", "S"):
            if nxt + 1 >= length or (
                sql[nxt + 1] not in _ASCII_IDENT_CHARS
                if sql[nxt + 1].isascii()
                else _WORD_RE.match(sql, nxt + 1) is None
            ):
                placeholder = "%s" if nxt_ch == "s" else "%S"
                parameters.append(
                    ParameterInfo(None, ParameterStyle.POSITIONAL_PYFORMAT, idx, len(parameters), placeholder)
                )
                return idx + 2
        elif nxt_ch == "(":
            py_match = _PYFORMAT_NAMED_RE.match(sql, nxt)
            if py_match is not None:
                p_end = py_match.end()
                parameters.append(
                    ParameterInfo(
                        py_match.group(1), ParameterStyle.NAMED_PYFORMAT, idx, len(parameters), sql[idx:p_end]
                    )
                )
                return p_end
    return nxt


def _scan_parameters_interpreted(
    sql: str,
    trigger: "re.Pattern[str]",
    ansi_quotes: bool,
    nested_comments: bool,
    allow_dollar_quote: bool,
    triple_quotes: bool,
    skipped_at_positions: "frozenset[int] | set[int]",
) -> "list[ParameterInfo]":
    search = trigger.search
    parameters: list[ParameterInfo] = []
    length = len(sql)
    pos = 0

    while pos < length:
        match = search(sql, pos)
        if match is None:
            return parameters
        idx = match.start()
        ch = sql[idx]
        if ch == "'":
            if triple_quotes and idx + 2 < length and sql[idx + 1] == "'" and sql[idx + 2] == "'":
                pos = _skip_triple_quoted(sql, idx, length, "'")
            else:
                pos = (
                    _skip_ansi_squote_str(sql, idx, pos, length)
                    if ansi_quotes
                    else _skip_escaped_squote_str(sql, idx, length)
                )
        elif ch == "?":
            nxt = idx + 1
            if nxt < length and sql[nxt] in _QMARK_PG_FOLLOW_CHARS:
                pos = idx + 2
            else:
                if not _is_qmark_jsonb_operator(sql, idx, length):
                    parameters.append(ParameterInfo(None, ParameterStyle.QMARK, idx, len(parameters), "?"))
                pos = nxt
        elif ch == ":":
            pos = _scan_colon_token_str(sql, idx, length, parameters)
        elif ch == "$":
            pos = _scan_dollar_token_str(sql, idx, length, allow_dollar_quote, parameters)
        elif ch == "%":
            pos = _scan_percent_token_str(sql, idx, length, parameters)
        elif ch == "@":
            pos = _scan_at_token_str(sql, idx, length, skipped_at_positions, parameters)
        elif ch == '"':
            if triple_quotes and idx + 2 < length and sql[idx + 1] == '"' and sql[idx + 2] == '"':
                pos = _skip_triple_quoted(sql, idx, length, '"')
            else:
                pos = (
                    _skip_doubled_quote_str(sql, idx, length, '"')
                    if ansi_quotes
                    else _skip_escaped_dquote_str(sql, idx, length)
                )
        elif ch == "-":
            pos = _line_comment_end(sql, idx + 2, length) if idx + 1 < length and sql[idx + 1] == "-" else idx + 1
        elif ch == "/":
            if idx + 1 < length and sql[idx + 1] == "*":
                if nested_comments:
                    pos = _nested_comment_end(sql, idx)
                else:
                    end_comment = sql.find("*/", idx + 2)
                    pos = end_comment + 2 if end_comment != -1 else length
            else:
                pos = idx + 1
        elif ch == "[":
            pos = _skip_doubled_quote_str(sql, idx, length, "]")
        elif ch == "`":
            pos = _skip_doubled_quote_str(sql, idx, length, "`")
        elif ch == "#":
            pos = _line_comment_end(sql, idx + 1, length)
        else:
            pos = idx + 1
    return parameters


def _scan_parameters(
    sql: str, scanner: str | None, skipped_at_positions: "frozenset[int] | set[int]"
) -> "list[ParameterInfo]":
    """Scan SQL for parameter placeholders using the dialect's lexical grammar.

    Uses an unboxed ``i64`` bitmask loop when compiled with mypyc and a single-class
    regex character-dispatch scanner when interpreted so both execution modes avoid
    unanchored multi-branch regex backtracking.
    """
    is_mysql = scanner == _SCANNER_MYSQL
    is_googlesql = scanner == _SCANNER_GOOGLESQL
    is_sqlite = scanner == _SCANNER_SQLITE
    is_databricks = scanner == _SCANNER_DATABRICKS
    is_bracket = scanner in _BRACKET_SCANNERS
    ansi_quotes = scanner in _ANSI_QUOTE_SCANNERS
    nested_comments = scanner == _SCANNER_NESTED
    allow_dollar_quote = not (is_mysql or is_googlesql or is_databricks)
    triple_quotes = is_googlesql

    if _USE_NATIVE_SCAN:
        if is_mysql or is_googlesql:
            mask: i64 = _MASK_MYSQL
            max_ord: i64 = _MASK_MYSQL_MAX_ORD
        elif is_sqlite:
            mask = _MASK_SQLITE
            max_ord = _MASK_SQLITE_MAX_ORD
        elif is_databricks:
            mask = _MASK_DATABRICKS
            max_ord = _MASK_DATABRICKS_MAX_ORD
        elif is_bracket:
            mask = _MASK_BRACKET
            max_ord = _MASK_BRACKET_MAX_ORD
        else:
            mask = _MASK_DEFAULT
            max_ord = _MASK_DEFAULT_MAX_ORD
        return _scan_parameters_native(
            sql, mask, max_ord, ansi_quotes, nested_comments, allow_dollar_quote, triple_quotes, skipped_at_positions
        )

    if is_mysql or is_googlesql:
        trigger = _TRIGGER_MYSQL
    elif is_sqlite:
        trigger = _TRIGGER_SQLITE
    elif is_databricks:
        trigger = _TRIGGER_DATABRICKS
    elif is_bracket:
        trigger = _TRIGGER_BRACKET
    else:
        trigger = _TRIGGER_DEFAULT
    return _scan_parameters_interpreted(
        sql, trigger, ansi_quotes, nested_comments, allow_dollar_quote, triple_quotes, skipped_at_positions
    )


def _sf_preceding_is_operand(
    sql: str, colon_pos: i64, comment_ends: "dict[int, int]", operand_ends: "set[int]"
) -> bool:
    cur: i64 = colon_pos
    while cur > 0:
        while cur > 0 and sql[cur - 1].isspace():
            cur -= 1
        comment_start = comment_ends.get(cur)
        if comment_start is not None:
            cur = comment_start
            continue
        break
    if cur == 0:
        return False
    if cur in operand_ends:
        return True
    prev_ch = sql[cur - 1]
    prev_ord: i64 = ord(prev_ch)
    if prev_ord in (_ORD_RPAREN, _ORD_RBRACKET):
        return True
    if _is_sf_word_ord(prev_ord):
        w_start: i64 = cur - 1
        while w_start > 0 and _is_sf_word_ord(ord(sql[w_start - 1])):
            w_start -= 1
        while w_start < cur:
            lead: i64 = ord(sql[w_start])
            if _ORD_ZERO <= lead <= _ORD_NINE or lead == _ORD_DOLLAR:
                w_start += 1
                continue
            break
        if w_start == cur:
            return _ORD_ZERO <= prev_ord <= _ORD_NINE
        return sql[w_start:cur].lower() not in _SNOWFLAKE_NON_OPERAND_KEYWORDS
    return prev_ch.isdigit()


def _scan_sf_dollar_token(sql: str, idx: i64, length: i64, track_colons: bool, operand_ends: "set[int]") -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        c1: i64 = ord(sql[nxt])
        if c1 == _ORD_DOLLAR:
            dq_end: i64 = sql.find("$$", nxt + 1)
            pos: i64 = dq_end + 2 if dq_end != -1 else length
            if track_colons:
                operand_ends.add(pos)
            return pos
        d_end: i64 = _scan_digits_end(sql, nxt, length)
        if d_end > nxt:
            if track_colons:
                operand_ends.add(d_end)
            return d_end
        if (_ORD_LOWER_A <= c1 <= _ORD_LOWER_Z) or (_ORD_UPPER_A <= c1 <= _ORD_UPPER_Z) or c1 == _ORD_UNDERSCORE:
            pos = _scan_word_end(sql, nxt, length)
            if track_colons:
                operand_ends.add(pos)
            return pos
    return nxt


def _scan_sf_at_token(sql: str, idx: i64, length: i64, track_colons: bool, operand_ends: "set[int]") -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        c1: i64 = ord(sql[nxt])
        if c1 == _ORD_AT:
            g_end: i64 = _scan_word_end(sql, nxt + 1, length) if nxt + 1 < length else nxt + 1
            if g_end > nxt + 1:
                if track_colons:
                    operand_ends.add(g_end)
                return g_end
        elif c1 == _ORD_TILDE:
            pos: i64 = idx + 2
            if track_colons:
                operand_ends.add(pos)
            return pos
        else:
            stage_match = _SF_TABLE_STAGE_RE.match(sql, idx)
            if stage_match is None:
                stage_match = _SF_NAMED_STAGE_RE.match(sql, idx)
            if stage_match is not None:
                pos = stage_match.end()
                if track_colons:
                    operand_ends.add(pos)
                return pos
    return nxt


def _scan_sf_colon_token(
    sql: str,
    idx: i64,
    length: i64,
    track_colons: bool,
    comment_ends: "dict[int, int]",
    operand_ends: "set[int]",
    parameters: "list[ParameterInfo]",
) -> i64:
    nxt: i64 = idx + 1
    if nxt < length:
        if ord(sql[nxt]) == _ORD_COLON:
            cast_end: i64 = _scan_word_end(sql, nxt + 1, length) if nxt + 1 < length else nxt + 1
            if cast_end > nxt + 1:
                if track_colons:
                    operand_ends.add(cast_end)
                return cast_end
            return nxt
        if idx == 0 or not _is_sf_colon_block_prev(ord(sql[idx - 1])):
            d_end: i64 = _scan_digits_end(sql, nxt, length)
            if d_end > nxt:
                if not _sf_preceding_is_operand(sql, idx, comment_ends, operand_ends):
                    parameters.append(
                        ParameterInfo(
                            sql[nxt:d_end], ParameterStyle.POSITIONAL_COLON, idx, len(parameters), sql[idx:d_end]
                        )
                    )
                operand_ends.add(d_end)
                return d_end
            w_end: i64 = _scan_word_end(sql, nxt, length)
            if w_end > nxt:
                if not _sf_preceding_is_operand(sql, idx, comment_ends, operand_ends):
                    parameters.append(
                        ParameterInfo(sql[nxt:w_end], ParameterStyle.NAMED_COLON, idx, len(parameters), sql[idx:w_end])
                    )
                operand_ends.add(w_end)
                return w_end
    return nxt


def _scan_snowflake_parameters(sql: str, *, track_colons: bool) -> "list[ParameterInfo]":
    """Scan Snowflake SQL, resolving colon binds without tokenizing unrelated words."""
    use_native = _USE_NATIVE_SCAN
    search = _TRIGGER_DEFAULT.search
    parameters: list[ParameterInfo] = []
    comment_ends: dict[int, int] = {}
    operand_ends: set[int] = set()
    length: i64 = len(sql)
    pos: i64 = 0

    while pos < length:
        if use_native:
            idx: i64 = _next_trigger_native(sql, pos, length, _MASK_DEFAULT, _MASK_DEFAULT_MAX_ORD)
            if idx == -1:
                return parameters
        else:
            match = search(sql, pos)
            if match is None:
                return parameters
            idx = match.start()

        code: i64 = ord(sql[idx])
        if code == _ORD_SQUOTE:
            pos = _skip_escaped_squote(sql, idx, length)
            if track_colons:
                operand_ends.add(pos)
        elif code == _ORD_DQUOTE:
            pos = _skip_escaped_dquote(sql, idx, length)
            if track_colons:
                operand_ends.add(pos)
        elif code == _ORD_DASH:
            if idx + 1 < length and ord(sql[idx + 1]) == _ORD_DASH:
                pos = _line_comment_end(sql, idx + 2, length)
                if track_colons:
                    comment_ends[pos] = idx
            else:
                pos = idx + 1
        elif code == _ORD_SLASH:
            if idx + 1 < length and ord(sql[idx + 1]) == _ORD_STAR:
                end_comment: i64 = sql.find("*/", idx + 2)
                pos = end_comment + 2 if end_comment != -1 else length
                if track_colons:
                    comment_ends[pos] = idx
            elif idx + 1 < length and ord(sql[idx + 1]) == _ORD_SLASH and (idx == 0 or ord(sql[idx - 1]) != _ORD_COLON):
                pos = _line_comment_end(sql, idx + 2, length)
                if track_colons:
                    comment_ends[pos] = idx
            else:
                pos = idx + 1
        elif code == _ORD_DOLLAR:
            pos = _scan_sf_dollar_token(sql, idx, length, track_colons, operand_ends)
        elif code == _ORD_AT:
            pos = _scan_sf_at_token(sql, idx, length, track_colons, operand_ends)
        elif code == _ORD_QMARK:
            if idx + 1 < length and ord(sql[idx + 1]) == _ORD_QMARK:
                pos = idx + 2
            else:
                parameters.append(ParameterInfo(None, ParameterStyle.QMARK, idx, len(parameters), "?"))
                pos = idx + 1
                if track_colons:
                    operand_ends.add(pos)
        elif code == _ORD_PERCENT:
            pos = _scan_percent_token(sql, idx, length, parameters)
            if track_colons and pos > idx + 1:
                operand_ends.add(pos)
        elif code == _ORD_COLON:
            pos = _scan_sf_colon_token(sql, idx, length, track_colons, comment_ends, operand_ends, parameters)
        else:
            pos = idx + 1
    return parameters


def _select_scanner_dispatch(scanner: str | None) -> "tuple[re.Pattern[str], i64, i64, bool, bool, bool, bool, bool]":
    """Return trigger, bitmask, max ordinal, and quote/comment grammar flags for ``scanner``."""
    is_snowflake = scanner == _SCANNER_SNOWFLAKE
    is_mysql = scanner == _SCANNER_MYSQL
    is_googlesql = scanner == _SCANNER_GOOGLESQL
    is_sqlite = scanner == _SCANNER_SQLITE
    is_databricks = scanner == _SCANNER_DATABRICKS
    ansi_quotes = scanner in _ANSI_QUOTE_SCANNERS
    nested_comments = scanner == _SCANNER_NESTED
    allow_dollar_quote = not (is_mysql or is_googlesql or is_databricks)
    triple_quotes = is_googlesql

    if is_mysql or is_googlesql:
        return (
            _TRIGGER_MYSQL,
            _MASK_MYSQL,
            _MASK_MYSQL_MAX_ORD,
            ansi_quotes,
            nested_comments,
            allow_dollar_quote,
            triple_quotes,
            is_snowflake,
        )
    if is_sqlite:
        return (
            _TRIGGER_SQLITE,
            _MASK_SQLITE,
            _MASK_SQLITE_MAX_ORD,
            ansi_quotes,
            nested_comments,
            allow_dollar_quote,
            triple_quotes,
            is_snowflake,
        )
    if is_databricks:
        return (
            _TRIGGER_DATABRICKS,
            _MASK_DATABRICKS,
            _MASK_DATABRICKS_MAX_ORD,
            ansi_quotes,
            nested_comments,
            allow_dollar_quote,
            triple_quotes,
            is_snowflake,
        )
    if scanner in _BRACKET_SCANNERS:
        return (
            _TRIGGER_BRACKET,
            _MASK_BRACKET,
            _MASK_BRACKET_MAX_ORD,
            ansi_quotes,
            nested_comments,
            allow_dollar_quote,
            triple_quotes,
            is_snowflake,
        )
    return (
        _TRIGGER_DEFAULT,
        _MASK_DEFAULT,
        _MASK_DEFAULT_MAX_ORD,
        ansi_quotes,
        nested_comments,
        allow_dollar_quote,
        triple_quotes,
        is_snowflake,
    )


def _find_qmark_escape_positions(sql: str, scanner: str | None) -> "list[int]":
    """Return start indices of ``??`` tokens outside string literals and comments."""
    trigger, mask, max_ord, ansi_quotes, nested_comments, allow_dollar_quote, triple_quotes, is_snowflake = (
        _select_scanner_dispatch(scanner)
    )

    use_native = _USE_NATIVE_SCAN
    search = trigger.search
    positions: list[int] = []
    length: i64 = len(sql)
    pos: i64 = 0

    while pos < length:
        if use_native:
            idx: i64 = _next_trigger_native(sql, pos, length, mask, max_ord)
            if idx == -1:
                return positions
        else:
            match = search(sql, pos)
            if match is None:
                return positions
            idx = match.start()

        code: i64 = ord(sql[idx])
        if code == _ORD_SQUOTE:
            if (
                triple_quotes
                and idx + 2 < length
                and ord(sql[idx + 1]) == _ORD_SQUOTE
                and ord(sql[idx + 2]) == _ORD_SQUOTE
            ):
                pos = _skip_triple_quoted(sql, idx, length, "'")
            else:
                pos = (
                    _skip_ansi_squote(sql, idx, pos, length) if ansi_quotes else _skip_escaped_squote(sql, idx, length)
                )
        elif code == _ORD_DQUOTE:
            if (
                triple_quotes
                and idx + 2 < length
                and ord(sql[idx + 1]) == _ORD_DQUOTE
                and ord(sql[idx + 2]) == _ORD_DQUOTE
            ):
                pos = _skip_triple_quoted(sql, idx, length, '"')
            else:
                pos = (
                    _skip_doubled_quote(sql, idx, length, '"', _ORD_DQUOTE)
                    if ansi_quotes
                    else _skip_escaped_dquote(sql, idx, length)
                )
        elif code == _ORD_LBRACKET:
            pos = _skip_doubled_quote(sql, idx, length, "]", _ORD_RBRACKET)
        elif code == _ORD_BACKTICK:
            pos = _skip_doubled_quote(sql, idx, length, "`", _ORD_BACKTICK)
        elif code == _ORD_DASH and idx + 1 < length and ord(sql[idx + 1]) == _ORD_DASH:
            pos = _line_comment_end(sql, idx + 2, length)
        elif code == _ORD_HASH:
            pos = _line_comment_end(sql, idx + 1, length)
        elif code == _ORD_SLASH and idx + 1 < length:
            c1: i64 = ord(sql[idx + 1])
            if c1 == _ORD_STAR:
                if nested_comments:
                    pos = _nested_comment_end(sql, idx)
                else:
                    end_comment: i64 = sql.find("*/", idx + 2)
                    pos = end_comment + 2 if end_comment != -1 else length
            elif is_snowflake and c1 == _ORD_SLASH and (idx == 0 or ord(sql[idx - 1]) != _ORD_COLON):
                pos = _line_comment_end(sql, idx + 2, length)
            else:
                pos = idx + 1
        elif code == _ORD_DOLLAR and allow_dollar_quote and idx + 1 < length:
            if is_snowflake:
                if ord(sql[idx + 1]) == _ORD_DOLLAR:
                    dq_end: i64 = sql.find("$$", idx + 2)
                    pos = dq_end + 2 if dq_end != -1 else length
                else:
                    pos = idx + 1
            elif idx == 0 or not _is_sf_word_ord(ord(sql[idx - 1])):
                tag_match = _DOLLAR_TAG_RE.match(sql, idx)
                if tag_match is not None:
                    tag = tag_match.group(0)
                    dq_end = sql.find(tag, tag_match.end())
                    pos = dq_end + len(tag) if dq_end != -1 else length
                else:
                    pos = idx + 1
            else:
                pos = idx + 1
        elif code == _ORD_QMARK and idx + 1 < length and ord(sql[idx + 1]) == _ORD_QMARK:
            positions.append(idx)
            pos = idx + 2
        elif (
            code == _ORD_QMARK and not is_snowflake and idx + 1 < length and ord(sql[idx + 1]) in (_ORD_PIPE, _ORD_AMP)
        ):
            pos = idx + 2
        else:
            pos = idx + 1
    return positions


def _follows_operand(sql: str, start: int) -> bool:
    end = start
    while end > 0 and sql[end - 1].isspace():
        end -= 1
    if end == 0:
        return False
    if sql[end - 1] in ")]\"'":
        return True
    match = _PRECEDING_WORD.search(sql, max(0, end - _OPERAND_LOOKBEHIND_CHARS), end)
    return bool(match and match.group(1).lower() not in _NON_OPERAND_KEYWORDS)


def _preceding_bracket_is_subscript(sql: str, bracket_pos: int) -> bool:
    idx = bracket_pos - 1
    while idx >= 0 and sql[idx].isspace():
        idx -= 1
    if idx < 0:
        return False
    ch = sql[idx]
    if ch in ")]":
        return True
    if ch.isalnum() or ch == "_":
        word_end = idx + 1
        while idx >= 0 and (sql[idx].isalnum() or sql[idx] == "_"):
            idx -= 1
        word = sql[idx + 1 : word_end].lower()
        if word == "array":
            while idx >= 0 and sql[idx].isspace():
                idx -= 1
            return idx >= 0 and sql[idx] == "."
        return word not in _NON_OPERAND_KEYWORDS
    return False


def _is_positional_array_slice(sql: str, colon_pos: int) -> bool:
    idx = colon_pos - 1
    paren_depth = 0
    while idx >= 0:
        ch = sql[idx]
        if ch == ")":
            paren_depth += 1
        elif ch == "(":
            if paren_depth == 0:
                return False
            paren_depth -= 1
        elif paren_depth == 0:
            if ch == "[":
                return _preceding_bracket_is_subscript(sql, idx)
            if ch in _ARRAY_SLICE_STOP_CHARS:
                return False
        idx -= 1
    return False


def _mysql_variable_assignment_positions(sql: str) -> "frozenset[int] | set[int]":
    if "@" not in sql or (":=" not in sql and ("=" not in sql or _MYSQL_SET_WORD_RE.search(sql) is None)):
        return _EMPTY_INT_FROZENSET
    lhs_positions: set[int] = set()
    stmt_keyword: str | None = None
    paren_depth = 0
    expecting_set_lhs = False
    prev_at_start: int | None = None
    is_candidate_set_lhs = False
    for match in _MYSQL_ASSIGN_SCAN_REGEX.finditer(sql):
        group_name = match.lastgroup
        lexeme = match.group(0)
        if lexeme == ":=":
            if prev_at_start is not None:
                lhs_positions.add(prev_at_start)
            prev_at_start = None
            is_candidate_set_lhs = False
            expecting_set_lhs = False
            continue
        if group_name == "at_var":
            prev_at_start = match.start()
            is_candidate_set_lhs = expecting_set_lhs and paren_depth == 0
            expecting_set_lhs = False
            continue
        if group_name == "punct":
            if lexeme == ";":
                stmt_keyword = None
                paren_depth = 0
                expecting_set_lhs = False
            elif lexeme == "(":
                paren_depth += 1
                expecting_set_lhs = False
            elif lexeme == ")":
                if paren_depth > 0:
                    paren_depth -= 1
                expecting_set_lhs = False
            elif lexeme == ",":
                expecting_set_lhs = paren_depth == 0 and stmt_keyword == "SET"
            elif lexeme == "=":
                if prev_at_start is not None and is_candidate_set_lhs:
                    lhs_positions.add(prev_at_start)
                expecting_set_lhs = False
            prev_at_start = None
            is_candidate_set_lhs = False
            continue
        if group_name == "word":
            upper = lexeme.upper()
            if upper in _MYSQL_SET_BLOCK_OPENERS and paren_depth == 0:
                stmt_keyword = None
                expecting_set_lhs = False
            elif stmt_keyword is None:
                stmt_keyword = upper
                expecting_set_lhs = upper == "SET"
            else:
                expecting_set_lhs = False
            prev_at_start = None
            is_candidate_set_lhs = False
    return lhs_positions


def _tsql_declared_variable_positions(sql: str) -> "frozenset[int] | set[int]":
    """Return character offsets of ``@var`` tokens bound by T-SQL ``DECLARE`` statements.

    Scans outside string literals, comments, and quoted or bracketed identifiers for
    ``DECLARE @var ...`` declarations and collects the start positions of each declared
    variable and its subsequent references so they are preserved rather than rewritten
    as bind placeholders.

    Args:
        sql: SQL text to scan.

    Returns:
        Offsets of ``@var`` occurrences belonging to declared local variables.
    """
    if "@" not in sql or ("DECLARE" not in sql and "declare" not in sql and _TSQL_DECLARE_WORD_RE.search(sql) is None):
        return _EMPTY_INT_FROZENSET
    declared_vars: set[str] = set()
    skip_positions: set[int] = set()
    in_declare = False
    expecting_decl_var = False
    paren_depth = 0
    case_depth = 0
    for match in _TSQL_DECLARE_SCAN_REGEX.finditer(sql):
        group_name = match.lastgroup
        if group_name == "comment":
            continue
        if group_name == "at_var":
            var_name = match.group(0)[1:].lower()
            if in_declare and expecting_decl_var:
                declared_vars.add(var_name)
                skip_positions.add(match.start())
                expecting_decl_var = False
            elif var_name in declared_vars:
                skip_positions.add(match.start())
            continue
        if group_name == "word":
            upper = match.group(0).upper()
            if upper == "DECLARE" and paren_depth == 0:
                in_declare = True
                expecting_decl_var = True
                case_depth = 0
            elif expecting_decl_var:
                in_declare = False
                expecting_decl_var = False
                case_depth = 0
            elif in_declare and paren_depth == 0:
                if upper == "CASE":
                    case_depth += 1
                elif upper == "END" and case_depth > 0:
                    case_depth -= 1
                elif upper in _TSQL_STATEMENT_BOUNDARY_KEYWORDS and not (upper == "ELSE" and case_depth > 0):
                    in_declare = False
                    case_depth = 0
            continue
        if expecting_decl_var:
            in_declare = False
            expecting_decl_var = False
            case_depth = 0
        if group_name == "punct":
            lexeme = match.group(0)
            if lexeme == ";":
                in_declare = False
                paren_depth = 0
                case_depth = 0
            elif lexeme == "(":
                paren_depth += 1
            elif lexeme == ")":
                if paren_depth > 0:
                    paren_depth -= 1
            elif lexeme == "," and in_declare and paren_depth == 0 and case_depth == 0:
                expecting_decl_var = True
    return skip_positions


def _resolve_scanner(dialect: str | None) -> str | None:
    """Select the lexical grammar for a dialect.

    Dialects whose string literals treat backslashes literally use the ANSI
    grammar; SQLite and T-SQL-family dialects add bracket identifiers (with
    T-SQL also preserving declared local variables). MySQL-family dialects add
    ``#`` comments and backtick identifiers. Unknown dialects keep the
    permissive default grammar.
    """
    if dialect is None:
        return None
    scanner = _DIALECT_SCANNER_MAP.get(dialect)
    if scanner is not None:
        return scanner
    normalized = dialect.strip().lower()
    if not normalized:
        return None
    return _DIALECT_SCANNER_MAP.get(normalized)


globals()["__getattr__"] = _module_getattr
