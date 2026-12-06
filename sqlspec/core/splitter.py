"""SQL statement splitter with caching and dialect support.

This module provides SQL script statement splitting functionality
with support for multiple SQL dialects and caching for performance.

Components:
    StatementSplitter: Main SQL script splitter with caching
    DialectConfig: Base class for dialect-specific configurations
    Token/TokenType: Token representation and classification
    Caching: Pattern and result caching for performance

Supported dialects include Oracle PL/SQL, T-SQL, PostgreSQL,
MySQL, SQLite, DuckDB, BigQuery, Snowflake, and Databricks.
"""

import logging
import re
import threading
from abc import abstractmethod
from collections import OrderedDict
from collections.abc import Callable
from enum import Enum
from re import Pattern
from typing import Any, ClassVar, Final, TypeAlias, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.core.cache import CacheKey, LRUCache
from sqlspec.exceptions import SQLParsingError
from sqlspec.utils.logging import get_logger

__all__ = (
    "MAX_CACHEABLE_SCRIPT_BYTES",
    "DatabricksDialectConfig",
    "DialectConfig",
    "OracleDialectConfig",
    "PostgreSQLDialectConfig",
    "SnowflakeDialectConfig",
    "StatementSplitter",
    "TSQLDialectConfig",
    "Token",
    "TokenType",
    "contains_statement_terminator",
    "split_sql_script",
)

logger = get_logger("sqlspec.core.splitter")

_BEGIN_BLOCK_KEYWORD: Final[str] = "BEGIN"
_SNOWFLAKE_KEYWORD_GAP: Final[str] = r"(?:\s|/\*[\s\S]*?\*/|--[^\r\n]*|(?<!:)//[^\r\n]*)*"
_TOKENIZE_DEBUG_SAMPLE_LIMIT: Final[int] = 3
_TOKENIZE_SNIPPET_LENGTH: Final[int] = 20
_DOLLAR_QUOTE_START_PATTERN: Final[Pattern[str]] = re.compile(r"\$([a-zA-Z_][a-zA-Z0-9_]*)?\$")

DEFAULT_PATTERN_CACHE_SIZE: Final = 1000
DEFAULT_RESULT_CACHE_SIZE: Final = 5000
DEFAULT_CACHE_TTL: Final = 3600
MAX_CACHEABLE_SCRIPT_BYTES: Final[int] = 8192

_TRANSACTION_BEGIN_PATTERN: Final[str] = (
    r"\bBEGIN\b(?=\s*(?:;|\Z|(?:TRANSACTION|TRAN|WORK|DEFERRED|IMMEDIATE|EXCLUSIVE|DISTRIBUTED)\b(?!\s*(?:\.|:=|\())))"
)
_WORD_PATTERN: Final[str] = r"[A-Za-z_][A-Za-z0-9_$]*"
_BACKSLASH_STRING_PATTERN: Final[str] = r"'(?:''|\\.|[^'\\])*(?:'|\\?\Z)"
_BACKSLASH_DOUBLE_QUOTED_PATTERN: Final[str] = r'"(?:""|\\.|[^"\\])*(?:"|\\?\Z)'
_ESCAPE_STRING_PATTERN: Final[str] = r"(?<![A-Za-z0-9_])E'(?:''|\\.|[^'\\])*(?:'|\\?\Z)"
_BRACKET_IDENTIFIER_PATTERN: Final[str] = r"\[(?:\]\]|[^\]])*(?:\]|\Z)"
_ORACLE_Q_STRING_PATTERN: Final[str] = (
    r"(?<![A-Za-z0-9_])N?Q'(?:\[[\s\S]*?(?:\]'|\Z)|\{[\s\S]*?(?:\}'|\Z)|\([\s\S]*?(?:\)'|\Z)"
    r"|<[\s\S]*?(?:>'|\Z)|([^\s\[{(<'])[\s\S]*?(?:\1'|\Z))"
)

DIALECT_CONFIG_SLOTS: Final = (
    "_block_starters",
    "_block_enders",
    "_statement_terminators",
    "_batch_separators",
    "_special_terminators",
    "_max_nesting_depth",
    "_name",
)

TOKEN_SLOTS: Final = ("type", "value", "line", "column", "position")

SPLITTER_SLOTS: Final = (
    "_dialect",
    "_strip_trailing_semicolon",
    "_token_patterns",
    "_compiled_patterns",
    "_pattern_cache_key",
    "_result_cache",
    "_pattern_cache",
)


def _special_terminator_true(_tokens: "list[Token]", _pos: int) -> bool:
    return True


_STRING_WRITER_TYPE: "type[Any] | None" = None
_STRING_WRITER_RESOLVED = False


class TokenType(Enum):
    """Types of tokens recognized by the SQL lexer."""

    COMMENT_LINE = "COMMENT_LINE"
    COMMENT_BLOCK = "COMMENT_BLOCK"
    STRING_LITERAL = "STRING_LITERAL"
    QUOTED_IDENTIFIER = "QUOTED_IDENTIFIER"
    KEYWORD = "KEYWORD"
    TERMINATOR = "TERMINATOR"
    BATCH_SEPARATOR = "BATCH_SEPARATOR"
    WHITESPACE = "WHITESPACE"
    OTHER = "OTHER"


_COMMENT_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({TokenType.COMMENT_LINE, TokenType.COMMENT_BLOCK})
_IGNORABLE_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({
    TokenType.WHITESPACE,
    TokenType.COMMENT_LINE,
    TokenType.COMMENT_BLOCK,
})
_SLASH_PREFIX_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({TokenType.WHITESPACE, TokenType.COMMENT_LINE})


@mypyc_attr(allow_interpreted_subclasses=False)
class Token:
    """SQL token with metadata."""

    __slots__ = TOKEN_SLOTS

    def __init__(self, type: TokenType, value: str, line: int, column: int, position: int) -> None:
        self.type = type
        self.value = value
        self.line = line
        self.column = column
        self.position = position

    def __repr__(self) -> str:
        return f"Token({self.type.value}, {self.value!r}, {self.line}:{self.column})"


TokenHandler: TypeAlias = Callable[[str, int, int, int], Token | None]
TokenPattern: TypeAlias = str | TokenHandler
CompiledTokenPattern: TypeAlias = Pattern[str] | TokenHandler
SpecialTerminatorHandler: TypeAlias = Callable[[list[Token], int], bool]


@mypyc_attr(allow_interpreted_subclasses=False)
class DialectConfig:
    """Abstract base class for SQL dialect configurations."""

    __slots__ = DIALECT_CONFIG_SLOTS

    def __init__(self) -> None:
        """Initialize dialect configuration."""
        self._name: str | None = None
        self._block_starters: set[str] | None = None
        self._block_enders: set[str] | None = None
        self._statement_terminators: set[str] | None = None
        self._batch_separators: set[str] | None = None
        self._special_terminators: dict[str, Callable[[list[Token], int], bool]] | None = None
        self._max_nesting_depth: int | None = None

    @property
    @abstractmethod
    def name(self) -> str:
        """Name of the dialect."""

    @property
    @abstractmethod
    def block_starters(self) -> "set[str]":
        """Keywords that start a block."""

    @property
    @abstractmethod
    def block_enders(self) -> "set[str]":
        """Keywords that end a block."""

    @property
    @abstractmethod
    def statement_terminators(self) -> "set[str]":
        """Characters that terminate statements."""

    @property
    def batch_separators(self) -> "set[str]":
        """Keywords that separate batches."""
        if self._batch_separators is None:
            self._batch_separators = set()
        return self._batch_separators

    @property
    def special_terminators(self) -> "dict[str, Callable[[list[Token], int], bool]]":
        """Special terminators that need custom handling."""
        if self._special_terminators is None:
            self._special_terminators = {}
        return self._special_terminators

    @property
    def max_nesting_depth(self) -> int:
        """Maximum allowed nesting depth for blocks."""
        if self._max_nesting_depth is None:
            self._max_nesting_depth = 256
        return self._max_nesting_depth

    def get_all_token_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get the complete ordered list of token patterns for this dialect.

        Returns:
            List of tuples containing token types and their regex patterns
        """
        patterns: list[tuple[TokenType, TokenPattern]] = list(self._get_dialect_specific_patterns())
        patterns.extend([
            (TokenType.COMMENT_LINE, r"--[^\n]*"),
            (TokenType.COMMENT_BLOCK, r"/\*[\s\S]*?(?:\*/|\Z)"),
            (TokenType.STRING_LITERAL, r"'(?:[^']|'')*'"),
            (TokenType.QUOTED_IDENTIFIER, r'"[^"]*(?:"|\Z)|\[[^\]]*(?:\]|\Z)|`(?:[^`]|``)*(?:`|\Z)'),
        ])
        if _BEGIN_BLOCK_KEYWORD in self.block_starters and self.name != "oracle":
            patterns.append((TokenType.OTHER, _TRANSACTION_BEGIN_PATTERN))

        all_keywords = self.block_starters | self.block_enders | self.batch_separators
        if all_keywords:
            sorted_keywords = sorted(all_keywords, key=len, reverse=True)
            patterns.append((TokenType.KEYWORD, r"\b(" + "|".join(re.escape(kw) for kw in sorted_keywords) + r")\b"))

        all_terminators = self.statement_terminators | set(self.special_terminators.keys())
        if all_terminators:
            patterns.append((TokenType.TERMINATOR, "|".join(re.escape(t) for t in all_terminators)))

        patterns.extend([(TokenType.WHITESPACE, r"\s+"), (TokenType.OTHER, _WORD_PATTERN), (TokenType.OTHER, r".")])

        return patterns

    @staticmethod
    def is_real_block_ender(tokens: "list[Token]", current_pos: int) -> bool:  # noqa: ARG004
        """Check if END keyword represents an actual block terminator.

        Args:
            tokens: List of all tokens
            current_pos: Position of END token

        Returns:
            True if END represents a block terminator, False otherwise
        """
        return True

    def should_delay_semicolon_termination(self, tokens: "list[Token]", current_pos: int) -> bool:
        """Check if semicolon termination should be delayed.

        Args:
            tokens: List of all tokens
            current_pos: Current position in token list

        Returns:
            True if termination should be delayed, False otherwise
        """
        return False

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get dialect-specific token patterns.

        Returns:
            List of dialect-specific token patterns
        """
        return []


class _EagerDialectConfig(DialectConfig):
    """Private eager base for built-in dialect configurations."""

    __slots__ = ()

    _DIALECT_NAME: ClassVar[str] = ""
    _BLOCK_STARTERS: ClassVar[tuple[str, ...]] = ()
    _BLOCK_ENDERS: ClassVar[tuple[str, ...]] = ("END",)
    _STATEMENT_TERMINATORS: ClassVar[tuple[str, ...]] = (";",)
    _BATCH_SEPARATORS: ClassVar[tuple[str, ...]] = ()
    _SPECIAL_TERMINATORS: ClassVar[tuple[tuple[str, SpecialTerminatorHandler], ...]] = ()
    _MAX_NESTING_DEPTH: ClassVar[int] = 256

    def __init__(self) -> None:
        """Initialize eager dialect configuration."""
        self._name = self._DIALECT_NAME
        self._block_starters = set(self._BLOCK_STARTERS)
        self._block_enders = set(self._BLOCK_ENDERS)
        self._statement_terminators = set(self._STATEMENT_TERMINATORS)
        self._batch_separators = set(self._BATCH_SEPARATORS)
        self._special_terminators = self._create_special_terminators()
        self._max_nesting_depth = self._MAX_NESTING_DEPTH

    @property
    def name(self) -> str:
        """Name of the dialect."""
        return cast("str", self._name)

    @property
    def block_starters(self) -> "set[str]":
        """Keywords that start a block."""
        return cast("set[str]", self._block_starters)

    @property
    def block_enders(self) -> "set[str]":
        """Keywords that end a block."""
        return cast("set[str]", self._block_enders)

    @property
    def statement_terminators(self) -> "set[str]":
        """Characters that terminate statements."""
        return cast("set[str]", self._statement_terminators)

    @property
    def batch_separators(self) -> "set[str]":
        """Keywords that separate batches."""
        return cast("set[str]", self._batch_separators)

    @property
    def special_terminators(self) -> "dict[str, SpecialTerminatorHandler]":
        """Special terminators that need custom handling."""
        return cast("dict[str, SpecialTerminatorHandler]", self._special_terminators)

    @property
    def max_nesting_depth(self) -> int:
        """Maximum allowed nesting depth for blocks."""
        return cast("int", self._max_nesting_depth)

    def _create_special_terminators(self) -> "dict[str, SpecialTerminatorHandler]":
        """Create per-instance special terminators."""
        return dict(self._SPECIAL_TERMINATORS)


class OracleDialectConfig(_EagerDialectConfig):
    """Configuration for Oracle PL/SQL dialect."""

    _DIALECT_NAME = "oracle"
    _BLOCK_STARTERS = ("BEGIN", "DECLARE", "CASE")

    def should_delay_semicolon_termination(self, tokens: "list[Token]", current_pos: int) -> bool:
        """Check if semicolon termination should be delayed for Oracle slash terminators.

        Args:
            tokens: List of all tokens
            current_pos: Current position in token list

        Returns:
            True if termination should be delayed, False otherwise
        """
        pos = current_pos - 1
        while pos >= 0:
            token = tokens[pos]
            if token.type == TokenType.WHITESPACE:
                pos -= 1
                continue
            if token.type == TokenType.KEYWORD and token.value.upper() == "END":
                return self._has_upcoming_slash(tokens, current_pos)
            break

        return False

    @staticmethod
    def is_real_block_ender(tokens: "list[Token]", current_pos: int) -> bool:
        """Check if END keyword represents a block terminator in Oracle PL/SQL.

        Args:
            tokens: List of all tokens
            current_pos: Position of END token

        Returns:
            True if END represents a block terminator, False otherwise
        """
        pos = current_pos + 1
        while pos < len(tokens):
            next_token = tokens[pos]

            if next_token.type == TokenType.WHITESPACE:
                pos += 1
                continue
            if next_token.type == TokenType.OTHER:
                word_chars = []
                word_pos = pos
                while word_pos < len(tokens) and tokens[word_pos].type == TokenType.OTHER:
                    word_chars.append(tokens[word_pos].value)
                    word_pos += 1

                word = "".join(word_chars).upper()
                if word in {"IF", "LOOP", "CASE", "WHILE"}:
                    return False
            break
        return True

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get Oracle-specific token patterns.

        Returns:
            Alternative-quoting string literal pattern
        """
        return [(TokenType.STRING_LITERAL, _ORACLE_Q_STRING_PATTERN)]

    def _create_special_terminators(self) -> "dict[str, SpecialTerminatorHandler]":
        """Create Oracle special terminator handlers."""
        return {"/": self._handle_slash_terminator}

    def _has_upcoming_slash(self, tokens: "list[Token]", current_pos: int) -> bool:
        """Check if there's a slash terminator on its own line ahead.

        Args:
            tokens: List of all tokens
            current_pos: Current position in token list

        Returns:
            True if slash terminator found on its own line, False otherwise
        """
        pos = current_pos + 1
        found_newline = False

        while pos < len(tokens):
            token = tokens[pos]
            if token.type == TokenType.WHITESPACE:
                if "\n" in token.value:
                    found_newline = True
                pos += 1
                continue
            if token.type == TokenType.TERMINATOR and token.value == "/":
                return found_newline and self._handle_slash_terminator(tokens, pos)
            if token.type in _COMMENT_TOKEN_TYPES:
                pos += 1
                continue
            break

        return False

    @staticmethod
    def _handle_slash_terminator(tokens: "list[Token]", current_pos: int) -> bool:
        """Check if Oracle slash terminator is properly positioned.

        Oracle slash terminators must be on their own line with only
        whitespace or comments preceding them on the same line.

        Args:
            tokens: List of all tokens
            current_pos: Position of slash token

        Returns:
            True if slash is properly positioned, False otherwise
        """
        if current_pos == 0:
            return True

        pos = current_pos - 1
        while pos >= 0:
            token = tokens[pos]
            if "\n" in token.value:
                break
            if token.type not in _SLASH_PREFIX_TOKEN_TYPES:
                return False
            pos -= 1

        return True


class TSQLDialectConfig(_EagerDialectConfig):
    """Configuration for T-SQL (SQL Server) dialect."""

    _DIALECT_NAME = "tsql"
    _BLOCK_STARTERS = ("BEGIN", "TRY")
    _BLOCK_ENDERS = ("END", "CATCH")
    _BATCH_SEPARATORS = ("GO",)

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get T-SQL-specific token patterns.

        Returns:
            Bracketed identifier pattern honoring doubled closing brackets
        """
        return [(TokenType.QUOTED_IDENTIFIER, _BRACKET_IDENTIFIER_PATTERN)]


class PostgreSQLDialectConfig(_EagerDialectConfig):
    """Configuration for PostgreSQL dialect with dollar-quoted strings."""

    _DIALECT_NAME = "postgresql"
    _BLOCK_STARTERS = ("CASE", "BEGIN ATOMIC")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get PostgreSQL-specific token patterns.

        Returns:
            List of dialect-specific token patterns
        """
        return [
            (TokenType.COMMENT_BLOCK, _nested_block_comment_token),
            (TokenType.STRING_LITERAL, self._handle_dollar_quoted_string),
            (TokenType.STRING_LITERAL, _ESCAPE_STRING_PATTERN),
            (TokenType.KEYWORD, r"\bBEGIN\s+ATOMIC\b"),
        ]

    @staticmethod
    def _handle_dollar_quoted_string(text: str, position: int, line: int, column: int) -> Token | None:
        """Handle PostgreSQL dollar-quoted string literals.

        Parses dollar-quoted strings in the format $tag$content$tag$
        where tag is optional.

        Args:
            text: The full SQL text being tokenized
            position: Current position in the text
            line: Current line number
            column: Current column number

        Returns:
            Token representing the dollar-quoted string, or None if no match
        """
        return _dollar_quoted_token(text, position, line, column)


@final
class GenericDialectConfig(_EagerDialectConfig):
    """Generic SQL dialect configuration for standard SQL."""

    _DIALECT_NAME = "generic"
    _BLOCK_STARTERS = ("BEGIN", "DECLARE", "CASE")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get generic token patterns covering common quote extensions."""
        return [
            (TokenType.STRING_LITERAL, _dollar_quoted_token),
            (TokenType.STRING_LITERAL, _ESCAPE_STRING_PATTERN),
            (TokenType.STRING_LITERAL, _BACKSLASH_STRING_PATTERN),
            (TokenType.STRING_LITERAL, _BACKSLASH_DOUBLE_QUOTED_PATTERN),
        ]


@final
class MySQLDialectConfig(_EagerDialectConfig):
    """Configuration for MySQL dialect."""

    _DIALECT_NAME = "mysql"
    _BLOCK_STARTERS = ("BEGIN", "DECLARE", "CASE")
    _SPECIAL_TERMINATORS: ClassVar[tuple[tuple[str, SpecialTerminatorHandler], ...]] = (
        ("\\g", _special_terminator_true),
        ("\\G", _special_terminator_true),
    )

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get MySQL-specific token patterns.

        Returns:
            Hash comment and backslash-escaped string patterns
        """
        return [
            (TokenType.COMMENT_LINE, r"#[^\n]*"),
            (TokenType.STRING_LITERAL, _BACKSLASH_STRING_PATTERN),
            (TokenType.STRING_LITERAL, _BACKSLASH_DOUBLE_QUOTED_PATTERN),
        ]


@final
class SQLiteDialectConfig(_EagerDialectConfig):
    """Configuration for SQLite dialect."""

    _DIALECT_NAME = "sqlite"
    _BLOCK_STARTERS = ("BEGIN", "CASE")


@final
class DuckDBDialectConfig(_EagerDialectConfig):
    """Configuration for DuckDB dialect."""

    _DIALECT_NAME = "duckdb"
    _BLOCK_STARTERS = ("BEGIN", "CASE")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get DuckDB-specific token patterns.

        Returns:
            Nested block comment and dollar-quoted string handlers
        """
        return [
            (TokenType.COMMENT_BLOCK, _nested_block_comment_token),
            (TokenType.STRING_LITERAL, _dollar_quoted_token),
        ]


@final
class BigQueryDialectConfig(_EagerDialectConfig):
    """Configuration for BigQuery dialect."""

    _DIALECT_NAME = "bigquery"
    _BLOCK_STARTERS = ("BEGIN", "CASE")


@final
class DatabricksDialectConfig(_EagerDialectConfig):
    """Configuration for Databricks SQL and SQL Scripting blocks."""

    __slots__ = ()

    _DIALECT_NAME = "databricks"
    _BLOCK_STARTERS = ("BEGIN", "CASE")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get Databricks-specific token patterns.

        Returns:
            Backslash-escaped single- and double-quoted string literal patterns
        """
        return [
            (TokenType.STRING_LITERAL, _BACKSLASH_STRING_PATTERN),
            (TokenType.STRING_LITERAL, _BACKSLASH_DOUBLE_QUOTED_PATTERN),
        ]


@final
class Db2DialectConfig(_EagerDialectConfig):
    """Configuration for IBM Db2 LUW scripts."""

    _DIALECT_NAME = "db2"
    _BLOCK_STARTERS = ("BEGIN", "CASE")


@final
class SnowflakeDialectConfig(_EagerDialectConfig):
    """Configuration for Snowflake SQL and Snowflake Scripting blocks."""

    __slots__ = ()

    _DIALECT_NAME = "snowflake"
    _BLOCK_STARTERS = ("BEGIN", "DECLARE", "CASE")

    def get_all_token_patterns(self) -> list[tuple[TokenType, TokenPattern]]:
        """Match literals before comments and distinguish transactions from blocks."""
        patterns: list[tuple[TokenType, TokenPattern]] = [
            (TokenType.STRING_LITERAL, r"'(?:''|\\.|[^'\\])*(?:'|\\?\Z)"),
            (TokenType.QUOTED_IDENTIFIER, r'"(?:""|\\.|[^"\\])*(?:"|\\?\Z)'),
            (TokenType.STRING_LITERAL, r"\$\$[\s\S]*?(?:\$\$|\Z)"),
            (TokenType.COMMENT_BLOCK, r"/\*[\s\S]*?(?:\*/|\Z)"),
            (TokenType.COMMENT_LINE, r"--[^\r\n]*"),
            (TokenType.COMMENT_LINE, r"(?<!:)//[^\r\n]*"),
            (TokenType.OTHER, r"\bBEGIN\b(?=" + _SNOWFLAKE_KEYWORD_GAP + r"(?:;|TRANSACTION\b|WORK\b|NAME\b))"),
            (TokenType.OTHER, r"\bEND\b" + _SNOWFLAKE_KEYWORD_GAP + r"(?:IF|FOR|WHILE|LOOP|REPEAT)\b"),
            (TokenType.KEYWORD, r"\bEND\b" + _SNOWFLAKE_KEYWORD_GAP + r"CASE\b"),
        ]
        keywords = self.block_starters | self.block_enders | self.batch_separators
        patterns.append((TokenType.KEYWORD, r"\b(" + "|".join(sorted(keywords)) + r")\b"))
        patterns.append((TokenType.TERMINATOR, "|".join(re.escape(t) for t in self.statement_terminators)))
        patterns.extend([(TokenType.WHITESPACE, r"\s+"), (TokenType.OTHER, r".")])
        return patterns


_DIALECT_CLASS_MAP: Final[dict[str, type[DialectConfig]]] = {
    "generic": GenericDialectConfig,
    "oracle": OracleDialectConfig,
    "tsql": TSQLDialectConfig,
    "mssql": TSQLDialectConfig,
    "sqlserver": TSQLDialectConfig,
    "postgresql": PostgreSQLDialectConfig,
    "postgres": PostgreSQLDialectConfig,
    "paradedb": PostgreSQLDialectConfig,
    "pg_textsearch": PostgreSQLDialectConfig,
    "pgtextsearch": PostgreSQLDialectConfig,
    "pgvector": PostgreSQLDialectConfig,
    "mysql": MySQLDialectConfig,
    "mariadb": MySQLDialectConfig,
    "cockroach": PostgreSQLDialectConfig,
    "cockroachdb": PostgreSQLDialectConfig,
    "sybase": TSQLDialectConfig,
    "ase": TSQLDialectConfig,
    "sqlanywhere": TSQLDialectConfig,
    "teradata": GenericDialectConfig,
    "vantage": GenericDialectConfig,
    "sqlite": SQLiteDialectConfig,
    "duckdb": DuckDBDialectConfig,
    "bigquery": BigQueryDialectConfig,
    "spanner": BigQueryDialectConfig,
    "spangres": PostgreSQLDialectConfig,
    "db2": Db2DialectConfig,
    "databricks": DatabricksDialectConfig,
    "snowflake": SnowflakeDialectConfig,
}


_pattern_cache: LRUCache | None = None
_result_cache: LRUCache | None = None
_cache_lock = threading.Lock()
_splitter_cache_lock = threading.Lock()
_unknown_dialect_warning_lock = threading.Lock()
_MAX_WARNED_UNKNOWN_DIALECTS: Final[int] = 256
_warned_unknown_dialects: OrderedDict[str, None] = OrderedDict()
_splitter_cache: dict[tuple[str, bool], "StatementSplitter"] = {}


@mypyc_attr(allow_interpreted_subclasses=False)
class StatementSplitter:
    """SQL script splitter with caching and dialect support."""

    __slots__ = SPLITTER_SLOTS

    def __init__(self, dialect: DialectConfig, strip_trailing_semicolon: bool = False) -> None:
        """Initialize the statement splitter.

        Args:
            dialect: The SQL dialect configuration to use
            strip_trailing_semicolon: Whether to remove trailing semicolons from statements
        """
        self._dialect = dialect
        self._strip_trailing_semicolon = strip_trailing_semicolon
        self._token_patterns = dialect.get_all_token_patterns()

        self._pattern_cache_key = f"{dialect.name}:{hash(tuple(str(p) for _, p in self._token_patterns))}"

        self._pattern_cache = _get_pattern_cache()
        self._result_cache = _get_result_cache()

        self._compiled_patterns = self._get_or_compile_patterns()

    def split(self, sql: str) -> "list[str]":
        """Split SQL script into individual statements.

        Args:
            sql: The SQL script to split

        Returns:
            List of individual SQL statements
        """
        if len(sql) > MAX_CACHEABLE_SCRIPT_BYTES:
            return self._do_split(sql)
        cache_key = CacheKey(("split", self._dialect.name, sql, self._strip_trailing_semicolon))

        cached_result = self._result_cache.get(cache_key)
        if cached_result is not None:
            return cast("list[str]", cached_result)

        statements = self._do_split(sql)

        self._result_cache.put(cache_key, statements)
        return statements

    def _get_or_compile_patterns(self) -> "list[tuple[TokenType, CompiledTokenPattern]]":
        """Get compiled regex patterns from cache or compile and cache them.

        Returns:
            List of compiled token patterns with their types
        """
        cache_key = CacheKey(("pattern", self._pattern_cache_key))

        cached_patterns = self._pattern_cache.get(cache_key)
        if cached_patterns is not None:
            return cast("list[tuple[TokenType, CompiledTokenPattern]]", cached_patterns)

        compiled: list[tuple[TokenType, CompiledTokenPattern]] = []
        for token_type, pattern in self._token_patterns:
            if isinstance(pattern, str):
                compiled.append((token_type, re.compile(pattern, re.IGNORECASE | re.DOTALL)))
            else:
                compiled.append((token_type, pattern))

        self._pattern_cache.put(cache_key, compiled)
        return compiled

    def _tokenize(self, sql: str) -> list[Token]:
        """Tokenize SQL string into Token objects.

        Args:
            sql: The SQL string to tokenize

        Returns:
            Token objects representing the lexical elements
        """
        pos = 0
        line = 1
        line_start = 0
        tokens: list[Token] = []
        unmatched_count = 0
        first_unmatched_pos: int | None = None
        first_unmatched_snippet: str | None = None

        while pos < len(sql):
            matched = False

            for token_type, pattern in self._compiled_patterns:
                if callable(pattern):
                    column = pos - line_start + 1
                    token = pattern(sql, pos, line, column)
                    if token:
                        newlines = token.value.count("\n")
                        if newlines > 0:
                            line += newlines
                            last_newline = token.value.rfind("\n")
                            line_start = pos + last_newline + 1

                        tokens.append(token)
                        pos += len(token.value)
                        matched = True
                        break
                else:
                    match = pattern.match(sql, pos)
                    if match:
                        value = match.group(0)
                        column = pos - line_start + 1

                        newlines = value.count("\n")
                        if newlines > 0:
                            line += newlines
                            last_newline = value.rfind("\n")
                            line_start = pos + last_newline + 1

                        tokens.append(Token(type=token_type, value=value, line=line, column=column, position=pos))
                        pos = match.end()
                        matched = True
                        break

            if not matched:
                if unmatched_count == 0:
                    first_unmatched_pos = pos
                    first_unmatched_snippet = sql[pos : pos + _TOKENIZE_SNIPPET_LENGTH]
                unmatched_count += 1
                if unmatched_count <= _TOKENIZE_DEBUG_SAMPLE_LIMIT and logger.isEnabledFor(logging.DEBUG):
                    logger.debug(
                        "Failed to tokenize at position %d: %s", pos, sql[pos : pos + _TOKENIZE_SNIPPET_LENGTH]
                    )
                pos += 1

        if unmatched_count and logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "Tokenization skipped %d unmatched characters (first at %s: %s)",
                unmatched_count,
                first_unmatched_pos,
                first_unmatched_snippet,
            )
        return tokens

    def _do_split(self, sql: str) -> "list[str]":
        """Perform the actual SQL script splitting logic.

        Args:
            sql: The SQL script to split

        Returns:
            List of individual SQL statements
        """
        statements = []
        current_statement_tokens = []
        string_writer_type = _librt_string_writer_type()
        current_statement_writer = string_writer_type() if string_writer_type is not None else None
        current_statement_chars: list[str] = []
        current_statement_fragment_count = 0
        block_stack: list[str] = []
        paren_depth = 0
        dialect = self._dialect
        block_starters = dialect.block_starters
        block_enders = dialect.block_enders
        special_terminators = dialect.special_terminators
        batch_separators = dialect.batch_separators
        max_nesting_depth = dialect.max_nesting_depth
        is_real_block_ender = dialect.is_real_block_ender
        is_snowflake = dialect.name == "snowflake"

        all_tokens = self._tokenize(sql)

        for token_idx, token in enumerate(all_tokens):
            current_statement_fragment_count += 1
            if current_statement_writer is None:
                current_statement_chars.append(token.value)
            else:
                current_statement_writer.write(token.value)

            current_statement_tokens.append(token)
            if token.type in _IGNORABLE_TOKEN_TYPES:
                continue

            token_upper = token.value.upper()

            if token.type == TokenType.KEYWORD:
                if token_upper not in block_starters and token_upper not in block_enders:
                    token_upper = " ".join(token_upper.split())
                if token_upper in block_starters:
                    if (
                        is_snowflake
                        and token_upper == _BEGIN_BLOCK_KEYWORD
                        and block_stack
                        and block_stack[-1] == "DECLARE"
                    ):
                        block_stack[-1] = "BEGIN"
                    else:
                        block_stack.append(token_upper)
                        if len(block_stack) > max_nesting_depth:
                            msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
                            raise SQLParsingError(msg)
                elif (is_snowflake and token_upper.endswith("CASE") and block_stack and block_stack[-1] == "CASE") or (
                    token_upper in block_enders and block_stack and is_real_block_ender(all_tokens, token_idx)
                ):
                    block_stack.pop()
            elif token.type == TokenType.OTHER:
                if token.value == "(":
                    paren_depth += 1
                elif token.value == ")" and paren_depth > 0:
                    paren_depth -= 1

            is_terminator = (
                not block_stack
                and paren_depth == 0
                and self._is_top_level_terminator(token, token_upper, all_tokens, token_idx)
            )

            if is_terminator:
                if token.type == TokenType.KEYWORD and token_upper in batch_separators:
                    statement = "".join(item.value for item in current_statement_tokens[:-1]).strip()
                elif current_statement_writer is None:
                    statement = "".join(current_statement_chars).strip()
                else:
                    statement = cast("str", current_statement_writer.getvalue()).strip()

                is_plsql_block = self._is_plsql_block(current_statement_tokens)

                if (
                    self._strip_trailing_semicolon
                    and token.type == TokenType.TERMINATOR
                    and statement.endswith(token.value)
                    and (not is_plsql_block or token.value in special_terminators)
                ):
                    statement = statement[: -len(token.value)].rstrip()

                content_tokens = current_statement_tokens[:-1]
                if statement and self._contains_executable_content(content_tokens):
                    statements.append(statement)
                current_statement_tokens = []
                current_statement_writer = string_writer_type() if string_writer_type is not None else None
                current_statement_chars = []
                current_statement_fragment_count = 0
                paren_depth = 0

        if current_statement_fragment_count:
            if current_statement_writer is None:
                statement = "".join(current_statement_chars).strip()
            else:
                statement = cast("str", current_statement_writer.getvalue()).strip()
            if statement and self._contains_executable_content(current_statement_tokens):
                statements.append(statement)

        return statements

    def _is_top_level_terminator(
        self, token: Token, token_upper: str, all_tokens: "list[Token]", token_idx: int
    ) -> bool:
        """Return whether ``token`` ends the current statement at top level."""
        dialect = self._dialect
        if token.type == TokenType.TERMINATOR:
            if token.value in dialect.statement_terminators:
                return not dialect.should_delay_semicolon_termination(all_tokens, token_idx)
            handler = dialect.special_terminators.get(token.value)
            return bool(handler and handler(all_tokens, token_idx))
        return token.type == TokenType.KEYWORD and token_upper in dialect.batch_separators

    @staticmethod
    def _is_plsql_block(tokens: "list[Token]") -> bool:
        """Check if the token list represents a PL/SQL block.

        Args:
            tokens: List of tokens to examine

        Returns:
            True if tokens represent a PL/SQL block, False otherwise
        """
        keywords = [token.value.upper() for token in tokens if token.type == TokenType.KEYWORD]
        if not keywords:
            return False
        first = keywords[0]
        if first in {"BEGIN", "DECLARE"}:
            return True
        if first == "CREATE":
            plsql_objects = {"PROCEDURE", "FUNCTION", "TRIGGER", "PACKAGE", "TYPE"}
            if any(kw in plsql_objects for kw in keywords[1:6]) and ("BEGIN" in keywords or "END" in keywords):
                return True
        return False

    def _contains_executable_content(self, tokens: "list[Token]") -> bool:
        """Check if a statement contains executable content.

        Args:
            tokens: Pre-tokenized SQL statement tokens to check

        Returns:
            True if statement contains non-whitespace/non-comment content
        """
        return any(token.type not in _IGNORABLE_TOKEN_TYPES for token in tokens)


def split_sql_script(script: str, dialect: str | None = None, strip_trailing_terminator: bool = False) -> "list[str]":
    """Split SQL script into individual statements.

    Args:
        script: The SQL script to split
        dialect: The SQL dialect name
        strip_trailing_terminator: If True, remove trailing terminators from statements

    Returns:
        List of individual SQL statements
    """
    splitter = _get_cached_splitter(dialect, strip_trailing_terminator=strip_trailing_terminator)
    return splitter.split(script)


def contains_statement_terminator(fragment: str, dialect: str | None = None) -> bool:
    """Return whether a SQL fragment contains a semicolon terminator outside comments, strings, and quoted identifiers."""
    if ";" not in fragment:
        return False
    splitter = _get_cached_splitter(dialect, strip_trailing_terminator=False)
    return any(token.type == TokenType.TERMINATOR and token.value == ";" for token in splitter._tokenize(fragment))


def clear_splitter_caches() -> None:
    """Clear all splitter caches.

    Clears both pattern and result caches to free memory.
    """
    pattern_cache = _get_pattern_cache()
    result_cache = _get_result_cache()
    pattern_cache.clear()
    result_cache.clear()
    with _splitter_cache_lock:
        _splitter_cache.clear()
    with _unknown_dialect_warning_lock:
        _warned_unknown_dialects.clear()


def _get_cached_splitter(dialect: str | None, *, strip_trailing_terminator: bool) -> StatementSplitter:
    """Return a cached StatementSplitter for a dialect and semicolon-stripping mode."""
    dialect_key = "generic" if dialect is None else dialect.lower()

    config_class = _DIALECT_CLASS_MAP.get(dialect_key)
    if config_class is None:
        _warn_unknown_dialect_once(dialect)
        config_class = GenericDialectConfig
        dialect_key = "generic"

    cache_key = (dialect_key, strip_trailing_terminator)
    splitter = _splitter_cache.get(cache_key)
    if splitter is None:
        with _splitter_cache_lock:
            splitter = _splitter_cache.get(cache_key)
            if splitter is None:
                splitter = StatementSplitter(config_class(), strip_trailing_semicolon=strip_trailing_terminator)
                _splitter_cache[cache_key] = splitter
    return splitter


def _librt_string_writer_type() -> "type[Any] | None":
    """Return librt's StringWriter when the optional performance helper exists."""
    global _STRING_WRITER_RESOLVED, _STRING_WRITER_TYPE
    if _STRING_WRITER_RESOLVED:
        return _STRING_WRITER_TYPE
    try:
        from librt.strings import StringWriter
    except ImportError:
        _STRING_WRITER_TYPE = None
    else:
        _STRING_WRITER_TYPE = StringWriter
    _STRING_WRITER_RESOLVED = True
    return _STRING_WRITER_TYPE


def _get_pattern_cache() -> LRUCache:
    """Get or create the global pattern compilation cache.

    Returns:
        The pattern cache instance
    """
    global _pattern_cache
    if _pattern_cache is None:
        with _cache_lock:
            if _pattern_cache is None:
                _pattern_cache = LRUCache(max_size=DEFAULT_PATTERN_CACHE_SIZE, ttl_seconds=DEFAULT_CACHE_TTL)
    return _pattern_cache


def _get_result_cache() -> LRUCache:
    """Get or create the global result cache.

    Returns:
        The result cache instance
    """
    global _result_cache
    if _result_cache is None:
        with _cache_lock:
            if _result_cache is None:
                _result_cache = LRUCache(max_size=DEFAULT_RESULT_CACHE_SIZE, ttl_seconds=DEFAULT_CACHE_TTL)
    return _result_cache


def _warn_unknown_dialect_once(dialect: "str | None") -> None:
    """Emit the generic splitter fallback warning once per dialect."""
    key = "<none>" if dialect is None else dialect.lower()
    with _unknown_dialect_warning_lock:
        if key in _warned_unknown_dialects:
            _warned_unknown_dialects.move_to_end(key)
            return
        if len(_warned_unknown_dialects) >= _MAX_WARNED_UNKNOWN_DIALECTS:
            _warned_unknown_dialects.popitem(last=False)
        _warned_unknown_dialects[key] = None
    logger.warning("Unknown dialect '%s', using generic SQL splitter", dialect)


def _dollar_quoted_token(text: str, position: int, line: int, column: int) -> Token | None:
    """Match a dollar-quoted string literal in the format ``$tag$content$tag$``.

    An unterminated literal extends to the end of the text, matching how the
    server reads it and keeping the scan linear.
    """
    start_match = _DOLLAR_QUOTE_START_PATTERN.match(text, position)
    if not start_match:
        return None
    if position and (text[position - 1].isalnum() or text[position - 1] in "_$"):
        return None

    tag = start_match.group(0)
    content_end = text.find(tag, position + len(tag))
    full_value = text[position:] if content_end < 0 else text[position : content_end + len(tag)]
    return Token(type=TokenType.STRING_LITERAL, value=full_value, line=line, column=column, position=position)


def _nested_block_comment_token(text: str, position: int, line: int, column: int) -> Token | None:
    """Match a depth-counted nested ``/* ... */`` block comment in linear time."""
    if not text.startswith("/*", position):
        return None
    idx = position + 2
    depth = 1
    next_open = text.find("/*", idx)
    next_close = text.find("*/", idx)
    while depth > 0:
        if next_close < 0:
            return Token(
                type=TokenType.COMMENT_BLOCK, value=text[position:], line=line, column=column, position=position
            )
        if 0 <= next_open < next_close:
            depth += 1
            idx = next_open + 2
            next_open = text.find("/*", idx)
            if next_close < idx:
                next_close = text.find("*/", idx)
        else:
            depth -= 1
            idx = next_close + 2
            if depth == 0:
                break
            if 0 <= next_open < idx:
                next_open = text.find("/*", idx)
            next_close = text.find("*/", idx)
    return Token(type=TokenType.COMMENT_BLOCK, value=text[position:idx], line=line, column=column, position=position)
