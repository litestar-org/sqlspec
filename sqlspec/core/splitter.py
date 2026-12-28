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
from abc import abstractmethod
from collections import OrderedDict
from collections.abc import Callable
from enum import Enum
from importlib.machinery import EXTENSION_SUFFIXES
from re import Pattern
from typing import ClassVar, Final, TypeAlias, cast, final

from mypy_extensions import i64, mypyc_attr

from sqlspec.core.cache import CacheKey, LRUCache
from sqlspec.exceptions import SQLParsingError
from sqlspec.utils.logging import get_logger

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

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
    "tokenize_sql_script",
)

logger: Final = get_logger("sqlspec.core.splitter")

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

_WHITESPACE_RE: Final[Pattern[str]] = re.compile(r"\s+")
_WORD_RE: Final[Pattern[str]] = re.compile(_WORD_PATTERN)
_USE_NATIVE_SCAN: bool = (__file__ or "").endswith(tuple(EXTENSION_SUFFIXES))
_BACKSLASH_STRING_RE: Final[Pattern[str]] = re.compile(r"'(?:''|\\.|[^'\\]+)*(?:'|\\?\Z)", re.DOTALL)
_BACKSLASH_DOUBLE_QUOTED_RE: Final[Pattern[str]] = re.compile(r'"(?:""|\\.|[^"\\]+)*(?:"|\\?\Z)', re.DOTALL)
_TRANSACTION_BEGIN_RE: Final[Pattern[str]] = re.compile(_TRANSACTION_BEGIN_PATTERN, re.IGNORECASE | re.DOTALL)
_PG_BEGIN_ATOMIC_RE: Final[Pattern[str]] = re.compile(r"\bBEGIN\s+ATOMIC\b", re.IGNORECASE | re.DOTALL)
_SNOWFLAKE_TX_BEGIN_RE: Final[Pattern[str]] = re.compile(
    r"\bBEGIN\b(?=" + _SNOWFLAKE_KEYWORD_GAP + r"(?:;|TRANSACTION\b|WORK\b|NAME\b))", re.IGNORECASE | re.DOTALL
)
_SNOWFLAKE_END_NON_BLOCK_RE: Final[Pattern[str]] = re.compile(
    r"\bEND\b" + _SNOWFLAKE_KEYWORD_GAP + r"(?:IF|FOR|WHILE|LOOP|REPEAT)\b", re.IGNORECASE | re.DOTALL
)
_SNOWFLAKE_END_CASE_RE: Final[Pattern[str]] = re.compile(
    r"\bEND\b" + _SNOWFLAKE_KEYWORD_GAP + r"CASE\b", re.IGNORECASE | re.DOTALL
)
_ORACLE_END_FOLLOWERS: Final[frozenset[str]] = frozenset({"IF", "LOOP", "WHILE"})
_COMPOUND_END_FOLLOWERS: Final[frozenset[str]] = frozenset({"IF", "LOOP", "WHILE", "REPEAT", "FOR"})
_ORACLE_Q_CLOSERS: Final[dict[str, str]] = {"[": "]", "{": "}", "(": ")", "<": ">"}
_PLSQL_BLOCK_STARTERS: Final[frozenset[str]] = frozenset({"BEGIN", "DECLARE"})
_MASK_LOW_LIMIT: Final[i64] = 63
_MASK_HIGH_LIMIT: Final[i64] = 126
_ASCII_LIMIT: Final[i64] = 128
_ASCII_CASE_BIT: Final[i64] = 32
_ORD_NEWLINE: Final[i64] = 10
_ORD_SPACE: Final[i64] = 32
_ORD_DQUOTE: Final[i64] = 34
_ORD_HASH: Final[i64] = 35
_ORD_DOLLAR: Final[i64] = 36
_ORD_SQUOTE: Final[i64] = 39
_ORD_LPAREN: Final[i64] = 40
_ORD_RPAREN: Final[i64] = 41
_ORD_STAR: Final[i64] = 42
_ORD_DASH: Final[i64] = 45
_ORD_SLASH: Final[i64] = 47
_ORD_ZERO: Final[i64] = 48
_ORD_NINE: Final[i64] = 57
_ORD_COLON: Final[i64] = 58
_ORD_SEMI: Final[i64] = 59
_ORD_UPPER_A: Final[i64] = 65
_ORD_UPPER_Z: Final[i64] = 90
_ORD_LBRACKET: Final[i64] = 91
_ORD_BACKSLASH: Final[i64] = 92
_ORD_RBRACKET: Final[i64] = 93
_ORD_UNDERSCORE: Final[i64] = 95
_ORD_BACKTICK: Final[i64] = 96
_ORD_LOWER_A: Final[i64] = 97
_ORD_LOWER_E: Final[i64] = 101
_ORD_LOWER_G: Final[i64] = 103
_ORD_LOWER_N: Final[i64] = 110
_ORD_LOWER_Q: Final[i64] = 113
_ORD_LOWER_Z: Final[i64] = 122
_WS_MASK_LO: Final[i64] = (
    (1 << 9) | (1 << 10) | (1 << 11) | (1 << 12) | (1 << 13) | (1 << 28) | (1 << 29) | (1 << 30) | (1 << 31) | (1 << 32)
)

SPLITTER_SLOTS: Final = (
    "_dialect",
    "_strip_trailing_semicolon",
    "_token_patterns",
    "_compiled_patterns",
    "_pattern_cache_key",
    "_result_cache",
    "_pattern_cache",
    "_scan_flags",
)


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
_SLASH_PREFIX_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({
    TokenType.WHITESPACE,
    TokenType.COMMENT_LINE,
    TokenType.COMMENT_BLOCK,
})


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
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


@mypyc_attr(allow_interpreted_subclasses=False)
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


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class OracleDialectConfig(_EagerDialectConfig):
    """Configuration for Oracle PL/SQL dialect."""

    __slots__ = ()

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
                return (
                    found_newline
                    and self._handle_slash_terminator(tokens, pos)
                    and _has_only_ignorable_rest_of_line(tokens, pos)
                )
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


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class TSQLDialectConfig(_EagerDialectConfig):
    """Configuration for T-SQL (SQL Server) dialect."""

    __slots__ = ()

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


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PostgreSQLDialectConfig(_EagerDialectConfig):
    """Configuration for PostgreSQL dialect with dollar-quoted strings."""

    __slots__ = ()

    _DIALECT_NAME = "postgresql"
    _BLOCK_STARTERS = ("CASE", "BEGIN ATOMIC")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get PostgreSQL-specific token patterns.

        Returns:
            List of dialect-specific token patterns
        """
        return [
            (TokenType.COMMENT_BLOCK, _nested_block_comment_token),
            (TokenType.STRING_LITERAL, _dollar_quoted_token),
            (TokenType.STRING_LITERAL, _ESCAPE_STRING_PATTERN),
            (TokenType.KEYWORD, r"\bBEGIN\s+ATOMIC\b"),
        ]


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class GenericDialectConfig(_EagerDialectConfig):
    """Generic SQL dialect configuration for standard SQL."""

    __slots__ = ()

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
@mypyc_attr(allow_interpreted_subclasses=False)
class MySQLDialectConfig(_EagerDialectConfig):
    """Configuration for MySQL dialect."""

    __slots__ = ()

    _DIALECT_NAME = "mysql"
    _BLOCK_STARTERS = ("BEGIN", "DECLARE", "CASE")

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

    def _create_special_terminators(self) -> "dict[str, SpecialTerminatorHandler]":
        """Create MySQL special terminator handlers."""
        return {"\\g": self._handle_g_terminator, "\\G": self._handle_g_terminator}

    @staticmethod
    def _handle_g_terminator(_tokens: "list[Token]", _pos: int) -> bool:
        """Accept MySQL backslash-g terminators unconditionally."""
        return True


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SQLiteDialectConfig(_EagerDialectConfig):
    """Configuration for SQLite dialect."""

    __slots__ = ()

    _DIALECT_NAME = "sqlite"
    _BLOCK_STARTERS = ("BEGIN", "CASE")


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DuckDBDialectConfig(_EagerDialectConfig):
    """Configuration for DuckDB dialect."""

    __slots__ = ()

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
@mypyc_attr(allow_interpreted_subclasses=False)
class BigQueryDialectConfig(_EagerDialectConfig):
    """Configuration for BigQuery dialect."""

    __slots__ = ()

    _DIALECT_NAME = "bigquery"
    _BLOCK_STARTERS = ("BEGIN", "CASE")

    def _get_dialect_specific_patterns(self) -> "list[tuple[TokenType, TokenPattern]]":
        """Get BigQuery and Spanner GoogleSQL literal patterns."""
        return [
            (TokenType.STRING_LITERAL, _triple_quoted_token),
            (TokenType.STRING_LITERAL, _BACKSLASH_STRING_PATTERN),
            (TokenType.STRING_LITERAL, _BACKSLASH_DOUBLE_QUOTED_PATTERN),
        ]


@final
@mypyc_attr(allow_interpreted_subclasses=False)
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
@mypyc_attr(allow_interpreted_subclasses=False)
class Db2DialectConfig(_EagerDialectConfig):
    """Configuration for IBM Db2 LUW scripts."""

    __slots__ = ()

    _DIALECT_NAME = "db2"
    _BLOCK_STARTERS = ("BEGIN", "CASE")


@final
@mypyc_attr(allow_interpreted_subclasses=False)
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


@final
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
        self._scan_flags: _DialectScanFlags | None = (
            _BUILTIN_SCAN_FLAGS.get(dialect.name) if type(dialect) in _BUILTIN_DIALECT_TYPES else None
        )
        self._token_patterns: list[tuple[TokenType, TokenPattern]] | None = None
        self._pattern_cache_key: str | None = None
        self._pattern_cache = _get_pattern_cache()
        self._result_cache = _get_result_cache()
        self._compiled_patterns: list[tuple[TokenType, CompiledTokenPattern]] | None = None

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

    def _ensure_compiled_patterns(self) -> "list[tuple[TokenType, CompiledTokenPattern]]":
        """Lazily build and cache compiled token patterns for legacy tokenization.

        Returns:
            List of compiled token patterns with their types
        """
        compiled = self._compiled_patterns
        if compiled is not None:
            return compiled

        token_patterns = self._token_patterns
        if token_patterns is None:
            token_patterns = self._dialect.get_all_token_patterns()
            self._token_patterns = token_patterns

        pattern_cache_key = self._pattern_cache_key
        if pattern_cache_key is None:
            pattern_cache_key = f"{self._dialect.name}:{hash(tuple(str(p) for _, p in token_patterns))}"
            self._pattern_cache_key = pattern_cache_key

        cache_key = CacheKey(("pattern", pattern_cache_key))
        cached_patterns = self._pattern_cache.get(cache_key)
        if cached_patterns is not None:
            compiled = cast("list[tuple[TokenType, CompiledTokenPattern]]", cached_patterns)
            self._compiled_patterns = compiled
            return compiled

        compiled = [
            (token_type, re.compile(pattern, re.IGNORECASE | re.DOTALL) if isinstance(pattern, str) else pattern)
            for token_type, pattern in token_patterns
        ]
        self._pattern_cache.put(cache_key, compiled)
        self._compiled_patterns = compiled
        return compiled

    def _tokenize(self, sql: str) -> list[Token]:
        """Tokenize SQL string into Token objects.

        Args:
            sql: The SQL string to tokenize

        Returns:
            Token objects representing the lexical elements
        """
        compiled_patterns = self._ensure_compiled_patterns()
        pos = 0
        line = 1
        line_start = 0
        tokens: list[Token] = []
        unmatched_count = 0
        first_unmatched_pos: int | None = None
        first_unmatched_snippet: str | None = None

        while pos < len(sql):
            matched = False

            for token_type, pattern in compiled_patterns:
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
                        token_line = line
                        column = pos - line_start + 1

                        newlines = value.count("\n")
                        if newlines > 0:
                            line += newlines
                            last_newline = value.rfind("\n")
                            line_start = pos + last_newline + 1

                        tokens.append(Token(type=token_type, value=value, line=token_line, column=column, position=pos))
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
        scan_flags = self._scan_flags
        dialect = self._dialect
        if scan_flags is not None:
            return _scan_split_fast(
                sql,
                scan_flags,
                dialect.block_starters,
                dialect.block_enders,
                dialect.batch_separators,
                dialect.max_nesting_depth,
                self._strip_trailing_semicolon,
            )

        statements = []
        current_statement_tokens = []
        current_statement_chars: list[str] = []
        current_statement_fragment_count = 0
        block_stack: list[str] = []
        paren_depth = 0
        block_starters = dialect.block_starters
        block_enders = dialect.block_enders
        special_terminators = dialect.special_terminators
        batch_separators = dialect.batch_separators
        max_nesting_depth = dialect.max_nesting_depth
        is_real_block_ender = dialect.is_real_block_ender
        dialect_name = dialect.name
        is_tsql = dialect_name == "tsql"
        skip_kw_until_idx = -1
        skip_stmt_until_idx = -1

        all_tokens = self._tokenize(sql)

        for token_idx, token in enumerate(all_tokens):
            if token_idx <= skip_stmt_until_idx:
                continue
            current_statement_fragment_count += 1
            current_statement_chars.append(token.value)

            current_statement_tokens.append(token)
            if token.type in _IGNORABLE_TOKEN_TYPES or token_idx <= skip_kw_until_idx:
                continue

            kw_upper = token.value.upper()

            if token.type == TokenType.KEYWORD or (is_tsql and token.type == TokenType.OTHER and kw_upper == "CASE"):
                skip_kw_until_idx = _update_legacy_block_stack(
                    dialect_name,
                    token,
                    kw_upper,
                    all_tokens,
                    token_idx,
                    block_stack,
                    block_starters,
                    block_enders,
                    max_nesting_depth,
                    is_real_block_ender,
                )
                if skip_kw_until_idx >= token_idx:
                    continue
            elif token.type == TokenType.OTHER:
                if token.value == "(":
                    paren_depth += 1
                elif token.value == ")" and paren_depth > 0:
                    paren_depth -= 1

            go_line_end_idx = -1
            if (
                is_tsql
                and not block_stack
                and paren_depth == 0
                and token.type == TokenType.KEYWORD
                and kw_upper in batch_separators
            ):
                go_line_end_idx = _tsql_go_line_end_token_idx(all_tokens, token_idx)
                is_terminator = go_line_end_idx >= 0
            else:
                is_terminator = (
                    not block_stack
                    and paren_depth == 0
                    and self._is_top_level_terminator(token, kw_upper, all_tokens, token_idx)
                )

            if is_terminator:
                if token.type == TokenType.KEYWORD and kw_upper in batch_separators:
                    statement = "".join(item.value for item in current_statement_tokens[:-1]).strip()
                    if go_line_end_idx > token_idx:
                        skip_stmt_until_idx = go_line_end_idx
                else:
                    statement = "".join(current_statement_chars).strip()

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
                current_statement_chars = []
                current_statement_fragment_count = 0
                paren_depth = 0

        if current_statement_fragment_count:
            statement = "".join(current_statement_chars).strip()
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
            if not handler or not handler(all_tokens, token_idx):
                return False
            return token.value != "/" or _has_only_ignorable_rest_of_line(all_tokens, token_idx)
        return (
            token.type == TokenType.KEYWORD
            and token_upper in dialect.batch_separators
            and _is_standalone_line_token(all_tokens, token_idx, allow_count=dialect.name == "tsql")
        )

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


def tokenize_sql_script(script: str, dialect: str | None = None) -> "list[Token]":
    """Tokenize a SQL script using the dialect-aware statement splitter lexer.

    Validates dialect special terminator handlers (such as Oracle standalone ``/``)
    so non-terminating occurrences like inline division emit ``TokenType.OTHER``, and
    tags standalone dialect batch separators (such as T-SQL ``GO``) as
    ``TokenType.BATCH_SEPARATOR``.

    Args:
        script: SQL text to tokenize.
        dialect: Optional SQL dialect name.

    Returns:
        Ordered list of lexical tokens.
    """
    splitter = _get_cached_splitter(dialect, strip_trailing_terminator=False)
    dialect_cfg = splitter._dialect
    scan_flags = splitter._scan_flags
    if scan_flags is not None:
        return _tokenize_fast(script, scan_flags, dialect_cfg)
    tokens = splitter._tokenize(script)
    special_terminators = dialect_cfg.special_terminators
    batch_separators = dialect_cfg.batch_separators
    if not special_terminators and not batch_separators:
        return tokens
    return _normalize_script_tokens(tokens, special_terminators, batch_separators)


def contains_statement_terminator(fragment: str, dialect: str | None = None) -> bool:
    """Return whether a SQL fragment contains a semicolon terminator outside comments, strings, and quoted identifiers."""
    if ";" not in fragment:
        return False
    splitter = _get_cached_splitter(dialect, strip_trailing_terminator=False)
    if splitter._scan_flags is not None:
        return _contains_semicolon_fast(fragment, splitter._scan_flags)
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


def _build_ascii_masks(chars: str) -> "tuple[int, int]":
    """Build two 63-bit ASCII lookup masks safe for signed ``i64`` shifts in mypyc."""
    lo = 0
    hi = 0
    low_limit = int(_MASK_LOW_LIMIT)
    high_limit = int(_MASK_HIGH_LIMIT)
    for ch in chars:
        code = ord(ch)
        if code < low_limit:
            lo |= 1 << code
        elif code < high_limit:
            shift = code - low_limit
            hi |= 1 << shift
    return lo, hi


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class _DialectScanFlags:
    """Precomputed lexical scan flags and trigger masks for built-in dialects."""

    __slots__ = (
        "backslash_strings",
        "bracket_doubled_escape",
        "check_tx_begin",
        "collapse_declare_begin",
        "compound_end_followers",
        "dollar_quote",
        "escape_strings",
        "has_mysql_g",
        "has_oracle_slash",
        "has_tsql_go",
        "hash_comments",
        "is_oracle",
        "is_postgres",
        "is_snowflake",
        "keywords",
        "kw_initial_mask",
        "kw_max_len",
        "nested_block_comments",
        "oracle_q_strings",
        "semi_mask_hi",
        "semi_mask_lo",
        "semi_trigger_re",
        "simple_dollar_only",
        "skip_declare_in_begin",
        "slash_slash_comments",
        "split_mask_hi",
        "split_mask_lo",
        "split_trigger_re",
        "track_case_internally",
        "triple_quotes",
    )

    def __init__(
        self,
        *,
        backslash_strings: bool = False,
        triple_quotes: bool = False,
        dollar_quote: bool = False,
        simple_dollar_only: bool = False,
        escape_strings: bool = False,
        nested_block_comments: bool = False,
        oracle_q_strings: bool = False,
        hash_comments: bool = False,
        slash_slash_comments: bool = False,
        bracket_doubled_escape: bool = False,
        has_mysql_g: bool = False,
        has_oracle_slash: bool = False,
        has_tsql_go: bool = False,
        is_oracle: bool = False,
        is_postgres: bool = False,
        is_snowflake: bool = False,
        collapse_declare_begin: bool = False,
        skip_declare_in_begin: bool = False,
        track_case_internally: bool = False,
        compound_end_followers: bool = False,
        check_tx_begin: bool = False,
        keyword_initials: str = "",
        keywords: "frozenset[str]" = frozenset(),
    ) -> None:
        self.backslash_strings = backslash_strings
        self.triple_quotes = triple_quotes
        self.dollar_quote = dollar_quote
        self.simple_dollar_only = simple_dollar_only
        self.escape_strings = escape_strings
        self.nested_block_comments = nested_block_comments
        self.oracle_q_strings = oracle_q_strings
        self.hash_comments = hash_comments
        self.slash_slash_comments = slash_slash_comments
        self.bracket_doubled_escape = bracket_doubled_escape
        self.has_mysql_g = has_mysql_g
        self.has_oracle_slash = has_oracle_slash
        self.has_tsql_go = has_tsql_go
        self.is_oracle = is_oracle
        self.is_postgres = is_postgres
        self.is_snowflake = is_snowflake
        self.collapse_declare_begin = collapse_declare_begin
        self.skip_declare_in_begin = skip_declare_in_begin
        self.track_case_internally = track_case_internally
        self.compound_end_followers = compound_end_followers
        self.check_tx_begin = check_tx_begin
        self.keywords = keywords

        kw_mask = 0
        for ch in keyword_initials:
            code = ord(ch)
            if _ORD_LOWER_A <= code <= _ORD_LOWER_Z:
                kw_mask |= 1 << (code - _ORD_LOWER_A)
            elif _ORD_UPPER_A <= code <= _ORD_UPPER_Z:
                kw_mask |= 1 << (code - _ORD_UPPER_A)
        self.kw_initial_mask: i64 = kw_mask

        max_len: i64 = len(_BEGIN_BLOCK_KEYWORD) if is_postgres else 0
        for kw in keywords:
            max_len = max(max_len, len(kw))
        self.kw_max_len: i64 = max_len

        semi_chars = "'\"-/;"
        if not is_snowflake:
            semi_chars += "`["
        if hash_comments:
            semi_chars += "#"
        if dollar_quote or simple_dollar_only:
            semi_chars += "$"
        if escape_strings:
            semi_chars += "Ee"
        if oracle_q_strings:
            semi_chars += "QqNn"

        split_chars = semi_chars + "()"
        if has_mysql_g:
            split_chars += "\\"
        for ch in keyword_initials:
            if ch not in split_chars:
                split_chars += ch

        self.semi_mask_lo, self.semi_mask_hi = _build_ascii_masks(semi_chars)
        self.split_mask_lo, self.split_mask_hi = _build_ascii_masks(split_chars)
        self.semi_trigger_re: Pattern[str] = re.compile("[" + re.escape(semi_chars) + "]")
        self.split_trigger_re: Pattern[str] = re.compile("[" + re.escape(split_chars) + "]")


_WORD_START_MASK_LO, _WORD_START_MASK_HI = _build_ascii_masks("ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz")
_WORD_CONT_MASK_LO, _WORD_CONT_MASK_HI = _build_ascii_masks(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz0123456789$"
)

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
_cache_lock: Final = _Lock()
_splitter_cache_lock: Final = _Lock()
_unknown_dialect_warning_lock: Final = _Lock()
_MAX_WARNED_UNKNOWN_DIALECTS: Final[int] = 256
_warned_unknown_dialects: OrderedDict[str, None] = OrderedDict()
_splitter_cache: dict[tuple[str, bool], "StatementSplitter"] = {}


_BUILTIN_SCAN_FLAGS: Final[dict[str, _DialectScanFlags]] = {
    "generic": _DialectScanFlags(
        backslash_strings=True,
        dollar_quote=True,
        escape_strings=True,
        collapse_declare_begin=True,
        check_tx_begin=True,
        keyword_initials="BbCcDdEe",
        keywords=frozenset({"BEGIN", "DECLARE", "CASE", "END"}),
    ),
    "oracle": _DialectScanFlags(
        oracle_q_strings=True,
        has_oracle_slash=True,
        is_oracle=True,
        collapse_declare_begin=True,
        keyword_initials="BbCcDdEe",
        keywords=frozenset({"BEGIN", "DECLARE", "CASE", "END"}),
    ),
    "tsql": _DialectScanFlags(
        bracket_doubled_escape=True,
        has_tsql_go=True,
        track_case_internally=True,
        check_tx_begin=True,
        keyword_initials="BbCcEeGgTt",
        keywords=frozenset({"BEGIN", "TRY", "END", "CATCH", "GO"}),
    ),
    "postgresql": _DialectScanFlags(
        dollar_quote=True,
        escape_strings=True,
        nested_block_comments=True,
        is_postgres=True,
        keyword_initials="BbCcEe",
        keywords=frozenset({"CASE", "END"}),
    ),
    "mysql": _DialectScanFlags(
        backslash_strings=True,
        hash_comments=True,
        has_mysql_g=True,
        skip_declare_in_begin=True,
        compound_end_followers=True,
        check_tx_begin=True,
        keyword_initials="BbCcDdEe",
        keywords=frozenset({"BEGIN", "DECLARE", "CASE", "END"}),
    ),
    "sqlite": _DialectScanFlags(
        check_tx_begin=True, keyword_initials="BbCcEe", keywords=frozenset({"BEGIN", "CASE", "END"})
    ),
    "duckdb": _DialectScanFlags(
        dollar_quote=True,
        nested_block_comments=True,
        check_tx_begin=True,
        keyword_initials="BbCcEe",
        keywords=frozenset({"BEGIN", "CASE", "END"}),
    ),
    "bigquery": _DialectScanFlags(
        backslash_strings=True,
        triple_quotes=True,
        compound_end_followers=True,
        check_tx_begin=True,
        keyword_initials="BbCcEe",
        keywords=frozenset({"BEGIN", "CASE", "END"}),
    ),
    "databricks": _DialectScanFlags(
        backslash_strings=True,
        compound_end_followers=True,
        check_tx_begin=True,
        keyword_initials="BbCcEe",
        keywords=frozenset({"BEGIN", "CASE", "END"}),
    ),
    "db2": _DialectScanFlags(
        skip_declare_in_begin=True,
        compound_end_followers=True,
        check_tx_begin=True,
        keyword_initials="BbCcEe",
        keywords=frozenset({"BEGIN", "CASE", "END"}),
    ),
    "snowflake": _DialectScanFlags(
        backslash_strings=True,
        simple_dollar_only=True,
        slash_slash_comments=True,
        is_snowflake=True,
        collapse_declare_begin=True,
        keyword_initials="BbCcDdEe",
        keywords=frozenset({"BEGIN", "DECLARE", "CASE", "END"}),
    ),
}
_BUILTIN_DIALECT_TYPES: Final[frozenset[type[DialectConfig]]] = frozenset({
    GenericDialectConfig,
    OracleDialectConfig,
    TSQLDialectConfig,
    PostgreSQLDialectConfig,
    MySQLDialectConfig,
    SQLiteDialectConfig,
    DuckDBDialectConfig,
    BigQueryDialectConfig,
    DatabricksDialectConfig,
    Db2DialectConfig,
    SnowflakeDialectConfig,
})


def _is_ascii_ident_char(ch: str) -> bool:
    code: i64 = ord(ch)
    return (
        (_ORD_UPPER_A <= code <= _ORD_UPPER_Z)
        or (_ORD_LOWER_A <= code <= _ORD_LOWER_Z)
        or (_ORD_ZERO <= code <= _ORD_NINE)
        or code == _ORD_UNDERSCORE
    )


def _is_word_boundary_char(ch: str) -> bool:
    code: i64 = ord(ch)
    if code < _ASCII_LIMIT:
        return (
            (_ORD_UPPER_A <= code <= _ORD_UPPER_Z)
            or (_ORD_LOWER_A <= code <= _ORD_LOWER_Z)
            or (_ORD_ZERO <= code <= _ORD_NINE)
            or code == _ORD_UNDERSCORE
        )
    return ch.isalnum() or ch == "_"


def _skip_triple_quoted(sql: str, start: i64, length: i64, quote_code: i64) -> i64:
    """Advance past a GoogleSQL triple-quoted string literal with backslash escapes."""
    pos: i64 = start + 3
    while pos < length:
        code: i64 = ord(sql[pos])
        if code == _ORD_BACKSLASH:
            pos += 2
            continue
        if (
            code == quote_code
            and pos + 2 < length
            and ord(sql[pos + 1]) == quote_code
            and ord(sql[pos + 2]) == quote_code
        ):
            return pos + 3
        pos += 1
    return length


def _skip_quoted_backslash(sql: str, start: i64, length: i64, quote_code: i64) -> i64:
    """Advance past a single- or double-quoted literal supporting doubled quotes and backslash escapes."""
    quote_char = "'" if quote_code == _ORD_SQUOTE else '"'
    pos: i64 = start + 1
    next_q: i64 = sql.find(quote_char, pos)
    if next_q < 0:
        return length
    bs: i64 = sql.find("\\", pos, next_q)
    if bs < 0 and (next_q + 1 >= length or ord(sql[next_q + 1]) != quote_code):
        return next_q + 1
    if not _USE_NATIVE_SCAN:
        pattern = _BACKSLASH_STRING_RE if quote_code == _ORD_SQUOTE else _BACKSLASH_DOUBLE_QUOTED_RE
        matched = pattern.match(sql, start)
        return length if matched is None else matched.end()
    pos = bs + 2 if bs >= 0 else next_q + 2
    while pos < length:
        next_q = sql.find(quote_char, pos)
        if next_q < 0:
            return length
        bs = sql.find("\\", pos, next_q)
        if bs >= 0:
            pos = bs + 2
            continue
        if next_q + 1 < length and ord(sql[next_q + 1]) == quote_code:
            pos = next_q + 2
            continue
        return next_q + 1
    return length


def _skip_single_quoted_doubled(sql: str, start: i64, length: i64) -> i64:
    """Advance past an ANSI single-quoted literal with doubled quotes.

    Returns ``-1`` when the literal is unterminated so callers match the
    ``'(?:[^']|'')*'`` token pattern semantics.
    """
    pos: i64 = start + 1
    while pos < length:
        next_q: i64 = sql.find("'", pos)
        if next_q < 0:
            return -1
        if next_q + 1 < length and ord(sql[next_q + 1]) == _ORD_SQUOTE:
            pos = next_q + 2
            continue
        return next_q + 1
    return -1


def _skip_backtick_doubled(sql: str, start: i64, length: i64) -> i64:
    pos: i64 = start + 1
    while pos < length:
        next_q: i64 = sql.find("`", pos)
        if next_q < 0:
            return length
        if next_q + 1 < length and ord(sql[next_q + 1]) == _ORD_BACKTICK:
            pos = next_q + 2
            continue
        return next_q + 1
    return length


def _skip_bracket_doubled(sql: str, start: i64, length: i64) -> i64:
    pos: i64 = start + 1
    while pos < length:
        next_b: i64 = sql.find("]", pos)
        if next_b < 0:
            return length
        if next_b + 1 < length and ord(sql[next_b + 1]) == _ORD_RBRACKET:
            pos = next_b + 2
            continue
        return next_b + 1
    return length


def _skip_nested_block_comment(sql: str, start: i64, length: i64) -> i64:
    idx: i64 = start + 2
    depth: i64 = 1
    next_open: i64 = sql.find("/*", idx)
    next_close: i64 = sql.find("*/", idx)
    while depth > 0:
        if next_close < 0:
            return length
        if 0 <= next_open < next_close:
            depth += 1
            idx = next_open + 2
            next_open = sql.find("/*", idx)
            if next_close < idx:
                next_close = sql.find("*/", idx)
        else:
            depth -= 1
            idx = next_close + 2
            if depth == 0:
                return idx
            if 0 <= next_open < idx:
                next_open = sql.find("/*", idx)
            next_close = sql.find("*/", idx)
    return idx


def _skip_dollar_quoted(sql: str, start: i64, length: i64) -> i64:
    if start > 0:
        prev = sql[start - 1]
        if prev in {"_", "$"} or prev.isalnum():
            return -1
    if start + 1 < length and ord(sql[start + 1]) == _ORD_DOLLAR:
        close: i64 = sql.find("$$", start + 2)
        return length if close < 0 else close + 2
    tag_match = _DOLLAR_QUOTE_START_PATTERN.match(sql, start)
    if tag_match is None:
        return -1
    tag = tag_match.group(0)
    close = sql.find(tag, start + len(tag))
    return length if close < 0 else close + len(tag)


def _skip_oracle_q_string(sql: str, start: i64, length: i64) -> i64:
    if start > 0 and _is_ascii_ident_char(sql[start - 1]):
        return -1
    q_pos: i64 = start
    c0_lower: i64 = ord(sql[q_pos]) | _ASCII_CASE_BIT
    if c0_lower == _ORD_LOWER_N:
        q_pos += 1
        if q_pos >= length or (ord(sql[q_pos]) | _ASCII_CASE_BIT) != _ORD_LOWER_Q:
            return -1
    elif c0_lower != _ORD_LOWER_Q:
        return -1
    if q_pos + 2 >= length or ord(sql[q_pos + 1]) != _ORD_SQUOTE:
        return -1
    delim = sql[q_pos + 2]
    if delim.isspace() or delim == "'":
        return -1
    closer = _ORACLE_Q_CLOSERS.get(delim, delim) + "'"
    close: i64 = sql.find(closer, q_pos + 3)
    return length if close < 0 else close + 2


def _find_next_trigger_native(sql: str, start: i64, length: i64, mask_lo: i64, mask_hi: i64) -> i64:
    pos: i64 = start
    end: i64 = length
    low_limit: i64 = _MASK_LOW_LIMIT
    high_limit: i64 = _MASK_HIGH_LIMIT
    while pos < end:
        code: i64 = ord(sql[pos])
        if code < low_limit:
            if (mask_lo >> code) & 1:
                return pos
        elif code < high_limit and (mask_hi >> (code - low_limit)) & 1:
            return pos
        pos += 1
    return length


def _skip_slash_comment(sql: str, pos: i64, length: i64, flags: _DialectScanFlags) -> i64:
    """Try to consume a ``/* ... */`` or Snowflake ``// ...`` comment at ``pos``."""
    if pos + 1 >= length:
        return 0
    nxt: i64 = ord(sql[pos + 1])
    if nxt == _ORD_STAR:
        if flags.nested_block_comments:
            return -(_skip_nested_block_comment(sql, pos, length) + 1)
        close: i64 = sql.find("*/", pos + 2)
        return -((length if close < 0 else close + 2) + 1)
    if flags.slash_slash_comments and nxt == _ORD_SLASH and (pos == 0 or ord(sql[pos - 1]) != _ORD_COLON):
        nl: i64 = sql.find("\n", pos + 2)
        end: i64 = length if nl < 0 else nl
        cr: i64 = sql.find("\r", pos + 2, end)
        return -((cr if cr >= 0 else end) + 1)
    return 0


def _try_skip_literal_or_comment(sql: str, pos: i64, length: i64, code: i64, flags: _DialectScanFlags) -> i64:
    """Try to consume a literal, quoted identifier, or comment at ``pos``.

    Returns the end offset when a non-comment literal/identifier matched,
    ``-(end + 1)`` when a comment matched, or ``0`` when nothing matched.
    """
    if code == _ORD_SQUOTE:
        if (
            flags.triple_quotes
            and pos + 2 < length
            and ord(sql[pos + 1]) == _ORD_SQUOTE
            and ord(sql[pos + 2]) == _ORD_SQUOTE
        ):
            return _skip_triple_quoted(sql, pos, length, _ORD_SQUOTE)
        if flags.backslash_strings:
            return _skip_quoted_backslash(sql, pos, length, _ORD_SQUOTE)
        return max(0, _skip_single_quoted_doubled(sql, pos, length))
    if code == _ORD_DQUOTE:
        if (
            flags.triple_quotes
            and pos + 2 < length
            and ord(sql[pos + 1]) == _ORD_DQUOTE
            and ord(sql[pos + 2]) == _ORD_DQUOTE
        ):
            return _skip_triple_quoted(sql, pos, length, _ORD_DQUOTE)
        if flags.backslash_strings:
            return _skip_quoted_backslash(sql, pos, length, _ORD_DQUOTE)
        close: i64 = sql.find('"', pos + 1)
        return length if close < 0 else close + 1
    if code == _ORD_DASH:
        if pos + 1 < length and ord(sql[pos + 1]) == _ORD_DASH:
            nl: i64 = sql.find("\n", pos + 2)
            end: i64 = length if nl < 0 else nl
            if flags.is_snowflake:
                cr: i64 = sql.find("\r", pos + 2, end)
                if cr >= 0:
                    end = cr
            return -(end + 1)
        return 0
    if code == _ORD_SLASH:
        return _skip_slash_comment(sql, pos, length, flags)
    if code == _ORD_BACKTICK and not flags.is_snowflake:
        return _skip_backtick_doubled(sql, pos, length)
    if code == _ORD_LBRACKET and not flags.is_snowflake:
        if flags.bracket_doubled_escape:
            return _skip_bracket_doubled(sql, pos, length)
        close = sql.find("]", pos + 1)
        return length if close < 0 else close + 1
    if code == _ORD_HASH and flags.hash_comments:
        nl = sql.find("\n", pos + 1)
        return -((length if nl < 0 else nl) + 1)
    if code == _ORD_DOLLAR:
        if flags.simple_dollar_only:
            if pos + 1 < length and ord(sql[pos + 1]) == _ORD_DOLLAR:
                close = sql.find("$$", pos + 2)
                return length if close < 0 else close + 2
            return 0
        if flags.dollar_quote:
            return max(0, _skip_dollar_quoted(sql, pos, length))
        return 0
    if flags.escape_strings and (code | _ASCII_CASE_BIT) == _ORD_LOWER_E:
        if (
            pos + 1 < length
            and ord(sql[pos + 1]) == _ORD_SQUOTE
            and (pos == 0 or not _is_ascii_ident_char(sql[pos - 1]))
        ):
            return _skip_quoted_backslash(sql, pos + 1, length, _ORD_SQUOTE)
        return 0
    if flags.oracle_q_strings:
        lower_code: i64 = code | _ASCII_CASE_BIT
        if lower_code == _ORD_LOWER_Q:
            return max(0, _skip_oracle_q_string(sql, pos, length))
        if lower_code == _ORD_LOWER_N:
            return max(0, _skip_oracle_q_string(sql, pos, length))
    return 0


def _is_ignorable_line_prefix(sql: str, pos: i64) -> bool:
    """Return True when only horizontal whitespace or closed block comments precede ``pos`` on its line."""
    line_start: i64 = sql.rfind("\n", 0, pos) + 1
    cur: i64 = line_start
    while cur < pos:
        ch = sql[cur]
        if ch.isspace():
            cur += 1
            continue
        if ch == "/" and cur + 1 < pos and sql[cur + 1] == "*":
            close: i64 = sql.find("*/", cur + 2, pos)
            if close < 0:
                return False
            cur = close + 2
            continue
        return False
    return True


def _ignorable_line_suffix_end(sql: str, pos: i64, length: i64, *, allow_count: bool = False) -> i64:
    """Return end-of-line offset when only optional count, whitespace, and comments follow ``pos``, else ``-1``."""
    cur: i64 = pos
    saw_count = False
    while cur < length:
        ch = sql[cur]
        if ch == "\n":
            return cur
        if ch.isspace():
            cur += 1
            continue
        if allow_count and not saw_count and "0" <= ch <= "9":
            cur += 1
            while cur < length and "0" <= sql[cur] <= "9":
                cur += 1
            if cur < length and _is_word_boundary_char(sql[cur]):
                return -1
            saw_count = True
            continue
        if ch == "-" and cur + 1 < length and sql[cur + 1] == "-":
            nl: i64 = sql.find("\n", cur + 2)
            return length if nl < 0 else nl
        if ch == "/" and cur + 1 < length and sql[cur + 1] == "*":
            close: i64 = sql.find("*/", cur + 2)
            if close < 0:
                return length
            cur = close + 2
            continue
        return -1
    return length


def _oracle_slash_on_own_line(sql: str, slash_pos: i64, length: i64) -> bool:
    """Return True when an Oracle ``/`` is standalone on its line with only whitespace or comments."""
    return _is_ignorable_line_prefix(sql, slash_pos) and _ignorable_line_suffix_end(sql, slash_pos + 1, length) >= 0


def _oracle_has_upcoming_slash(sql: str, semi_pos: i64, length: i64) -> bool:
    """Return True when an Oracle semicolon is followed by a standalone ``/`` after a newline."""
    pos: i64 = semi_pos + 1
    found_newline = False
    while pos < length:
        ch = sql[pos]
        if ch.isspace():
            if ch == "\n":
                found_newline = True
            pos += 1
            continue
        if ch == "-" and pos + 1 < length and sql[pos + 1] == "-":
            nl: i64 = sql.find("\n", pos + 2)
            if nl < 0:
                return False
            pos = nl
            continue
        if ch == "/" and pos + 1 < length and sql[pos + 1] == "*":
            close: i64 = sql.find("*/", pos + 2)
            if close < 0:
                return False
            pos = close + 2
            continue
        if ch == "/":
            return found_newline and _oracle_slash_on_own_line(sql, pos, length)
        return False
    return False


def _peek_next_word_after_ws(sql: str, start: i64, length: i64) -> "tuple[i64, str] | None":
    """Return ``(word_end, upper_word)`` for the next word after whitespace, or ``None``."""
    pos: i64 = start
    while pos < length and sql[pos].isspace():
        pos += 1
    if pos >= length:
        return None
    ch = sql[pos]
    if not (ch.isalpha() or ch == "_"):
        return None
    w_end: i64 = pos + 1
    while w_end < length:
        c = sql[w_end]
        if c.isalnum() or c in {"_", "$"}:
            w_end += 1
        else:
            break
    if w_end < length:
        nxt = sql[w_end]
        if not nxt.isspace() and nxt not in ";/()'\"`[":
            return None
    return w_end, sql[pos:w_end].upper()


def _contains_semicolon_fast(sql: str, flags: _DialectScanFlags) -> bool:
    """Scan ``sql`` for a ``;`` outside literals, quoted identifiers, and comments."""
    length: i64 = len(sql)
    pos: i64 = 0
    use_native = _USE_NATIVE_SCAN
    mask_lo: i64 = flags.semi_mask_lo
    mask_hi: i64 = flags.semi_mask_hi
    trigger_search = flags.semi_trigger_re.search
    while pos < length:
        if use_native:
            pos = _find_next_trigger_native(sql, pos, length, mask_lo, mask_hi)
            if pos >= length:
                return False
        else:
            match = trigger_search(sql, pos)
            if match is None:
                return False
            pos = match.start()
        code: i64 = ord(sql[pos])
        if code == _ORD_SEMI:
            return True
        skipped: i64 = _try_skip_literal_or_comment(sql, pos, length, code, flags)
        if skipped > 0:
            pos = skipped
        elif skipped < 0:
            pos = -skipped - 1
        else:
            pos += 1
    return False


def _advance_end_word_in_split(
    sql: str, word_end: i64, length: i64, flags: _DialectScanFlags, block_stack: "list[str]", first_kw: str
) -> "tuple[i64, str, bool, bool]":
    """Handle ``END`` and compound ``END <follower>`` keywords in the fast splitter."""
    follower = _peek_next_word_after_ws(sql, word_end, length)
    if follower is not None:
        follower_end, follower_word = follower
        if follower_word == "CASE":
            if block_stack and block_stack[-1] == "CASE":
                block_stack.pop()
            return follower_end, first_kw or "END", False, False
        end_followers = _ORACLE_END_FOLLOWERS if flags.is_oracle else _COMPOUND_END_FOLLOWERS
        if follower_word in end_followers:
            return follower_end, first_kw or "END", False, False
    if block_stack:
        block_stack.pop()
    return word_end, first_kw or "END", flags.is_oracle, False


def _advance_block_starter_in_split(
    word_upper: str,
    word_end: i64,
    flags: _DialectScanFlags,
    max_nesting_depth: int,
    block_stack: "list[str]",
    first_kw: str,
) -> "tuple[i64, str, bool, bool]":
    """Push or collapse a block-starter keyword in the fast splitter."""
    if flags.skip_declare_in_begin and word_upper == "DECLARE" and "BEGIN" in block_stack:
        return word_end, first_kw or word_upper, False, False
    if flags.collapse_declare_begin and word_upper == "BEGIN" and block_stack and block_stack[-1] == "DECLARE":
        block_stack[-1] = "BEGIN"
    else:
        block_stack.append(word_upper)
        if len(block_stack) > max_nesting_depth:
            msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
            raise SQLParsingError(msg)
    return word_end, first_kw or word_upper, False, False


def _advance_word_in_split(
    sql: str,
    pos: i64,
    length: i64,
    flags: _DialectScanFlags,
    block_starters: "set[str]",
    block_enders: "set[str]",
    batch_separators: "set[str]",
    max_nesting_depth: int,
    block_stack: "list[str]",
    paren_depth: i64,
    first_kw: str,
) -> "tuple[i64, str, bool, bool]":
    """Classify a candidate keyword at ``pos``.

    Returns ``(next_pos, updated_first_kw, last_was_oracle_end, is_batch_sep)``.
    """
    if pos > 0 and _is_word_boundary_char(sql[pos - 1]):
        return pos + 1, first_kw, False, False
    word_end: i64 = pos + 1
    while word_end < length and _is_word_boundary_char(sql[word_end]):
        word_end += 1
    word_upper = sql[pos:word_end].upper()

    if word_upper == "BEGIN":
        if flags.is_postgres:
            ba_match = _PG_BEGIN_ATOMIC_RE.match(sql, pos)
            if ba_match is not None:
                block_stack.append("BEGIN ATOMIC")
                if len(block_stack) > max_nesting_depth:
                    msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
                    raise SQLParsingError(msg)
                return ba_match.end(), first_kw or "BEGIN ATOMIC", False, False
        if (flags.check_tx_begin and _TRANSACTION_BEGIN_RE.match(sql, pos) is not None) or (
            flags.is_snowflake and _SNOWFLAKE_TX_BEGIN_RE.match(sql, pos) is not None
        ):
            return word_end, first_kw, False, False

    if flags.is_snowflake and word_upper == "END":
        nb_match = _SNOWFLAKE_END_NON_BLOCK_RE.match(sql, pos)
        if nb_match is not None:
            return nb_match.end(), first_kw, False, False
        ec_match = _SNOWFLAKE_END_CASE_RE.match(sql, pos)
        if ec_match is not None:
            if block_stack and block_stack[-1] == "CASE":
                block_stack.pop()
            return ec_match.end(), first_kw or "END CASE", False, False

    if flags.track_case_internally and word_upper == "CASE":
        block_stack.append("CASE")
        if len(block_stack) > max_nesting_depth:
            msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
            raise SQLParsingError(msg)
        return word_end, first_kw or word_upper, False, False

    if word_upper in block_starters:
        return _advance_block_starter_in_split(word_upper, word_end, flags, max_nesting_depth, block_stack, first_kw)

    if word_upper == "END" and (flags.is_oracle or flags.compound_end_followers):
        return _advance_end_word_in_split(sql, word_end, length, flags, block_stack, first_kw)

    if word_upper in block_enders:
        if block_stack:
            block_stack.pop()
        return word_end, first_kw or word_upper, flags.is_oracle and word_upper == "END", False

    if flags.has_tsql_go and word_upper in batch_separators:
        if not block_stack and paren_depth == 0 and _is_ignorable_line_prefix(sql, pos):
            go_line_end: i64 = _ignorable_line_suffix_end(sql, word_end, length, allow_count=True)
            if go_line_end >= 0:
                return go_line_end, "", False, True
        return word_end, first_kw or word_upper, False, False

    if not flags.is_snowflake:
        while word_end < length and sql[word_end] == "$":
            word_end += 1
            while word_end < length and _is_word_boundary_char(sql[word_end]):
                word_end += 1
    return word_end, first_kw, False, False


def _append_trimmed_statement(statements: "list[str]", sql: str, start: i64, end: i64, has_executable: bool) -> None:
    """Append ``sql[start:end].strip()`` when non-empty and executable."""
    if not has_executable:
        return
    statement = sql[start:end].strip()
    if statement:
        statements.append(statement)


def _scan_split_fast(
    sql: str,
    flags: _DialectScanFlags,
    block_starters: "set[str]",
    block_enders: "set[str]",
    batch_separators: "set[str]",
    max_nesting_depth: int,
    strip_trailing_semicolon: bool,
) -> "list[str]":
    """Split ``sql`` into statements using direct slices without per-token allocations."""
    statements: list[str] = []
    length: i64 = len(sql)
    pos: i64 = 0
    next_pos: i64 = 0
    stmt_start: i64 = 0
    has_executable = False
    first_kw = ""
    last_non_ws_was_end = False
    paren_depth: i64 = 0
    block_stack: list[str] = []

    use_native = _USE_NATIVE_SCAN
    mask_lo: i64 = flags.split_mask_lo
    mask_hi: i64 = flags.split_mask_hi
    trigger_search = flags.split_trigger_re.search
    is_oracle = flags.is_oracle
    has_oracle_slash = flags.has_oracle_slash
    has_mysql_g = flags.has_mysql_g

    while pos < length:
        if use_native:
            next_pos = _find_next_trigger_native(sql, pos, length, mask_lo, mask_hi)
        else:
            match = trigger_search(sql, pos)
            next_pos = length if match is None else match.start()

        if next_pos > pos:
            if (not has_executable or last_non_ws_was_end) and not sql[pos:next_pos].isspace():
                has_executable = True
                last_non_ws_was_end = False
            pos = next_pos
            if pos >= length:
                break

        code: i64 = ord(sql[pos])
        skipped: i64 = _try_skip_literal_or_comment(sql, pos, length, code, flags)
        if skipped != 0:
            if skipped > 0:
                has_executable = True
                last_non_ws_was_end = False
                pos = skipped
            else:
                last_non_ws_was_end = False
                pos = -skipped - 1
            continue

        if code == _ORD_SEMI:
            is_top_term = (
                not block_stack
                and paren_depth == 0
                and not (is_oracle and last_non_ws_was_end and _oracle_has_upcoming_slash(sql, pos, length))
            )
            if is_top_term:
                end_slice: i64 = (
                    pos if (strip_trailing_semicolon and first_kw not in _PLSQL_BLOCK_STARTERS) else pos + 1
                )
                _append_trimmed_statement(statements, sql, stmt_start, end_slice, has_executable)
                stmt_start = pos + 1
                has_executable = False
                first_kw = ""
                paren_depth = 0
            else:
                has_executable = True
            last_non_ws_was_end = False
            pos += 1
            continue

        if code == _ORD_LPAREN:
            paren_depth += 1
            has_executable = True
            last_non_ws_was_end = False
            pos += 1
            continue

        if code == _ORD_RPAREN:
            if paren_depth > 0:
                paren_depth -= 1
            has_executable = True
            last_non_ws_was_end = False
            pos += 1
            continue

        if code == _ORD_SLASH and has_oracle_slash:
            if not block_stack and paren_depth == 0 and _oracle_slash_on_own_line(sql, pos, length):
                _append_trimmed_statement(
                    statements, sql, stmt_start, pos if strip_trailing_semicolon else pos + 1, has_executable
                )
                stmt_start = pos + 1
                has_executable = False
                first_kw = ""
                paren_depth = 0
            else:
                has_executable = True
            last_non_ws_was_end = False
            pos += 1
            continue

        if (
            code == _ORD_BACKSLASH
            and has_mysql_g
            and pos + 1 < length
            and (ord(sql[pos + 1]) | _ASCII_CASE_BIT) == _ORD_LOWER_G
        ):
            if not block_stack and paren_depth == 0:
                _append_trimmed_statement(
                    statements, sql, stmt_start, pos if strip_trailing_semicolon else pos + 2, has_executable
                )
                stmt_start = pos + 2
                has_executable = False
                first_kw = ""
                paren_depth = 0
            else:
                has_executable = True
            last_non_ws_was_end = False
            pos += 2
            continue

        if (_ORD_UPPER_A <= code <= _ORD_UPPER_Z) or (_ORD_LOWER_A <= code <= _ORD_LOWER_Z):
            word_end, first_kw, last_non_ws_was_end, is_batch_sep = _advance_word_in_split(
                sql,
                pos,
                length,
                flags,
                block_starters,
                block_enders,
                batch_separators,
                max_nesting_depth,
                block_stack,
                paren_depth,
                first_kw,
            )
            if is_batch_sep:
                _append_trimmed_statement(statements, sql, stmt_start, pos, has_executable)
                stmt_start = word_end
                has_executable = False
                paren_depth = 0
            else:
                has_executable = True
            pos = word_end
            continue

        has_executable = True
        last_non_ws_was_end = False
        pos += 1

    if stmt_start < length:
        _append_trimmed_statement(statements, sql, stmt_start, length, has_executable)

    return statements


def _scan_whitespace_span(
    sql: str, pos: i64, length: i64, line: i64, line_start: i64, use_native: bool
) -> "tuple[i64, i64, i64]":
    """Consume a whitespace run starting at ``pos`` and return ``(end, line, line_start)``."""
    if use_native:
        end: i64 = pos
        while end < length:
            c: i64 = ord(sql[end])
            if c <= _ORD_SPACE:
                if ((_WS_MASK_LO >> c) & 1) == 0:
                    break
                if c == _ORD_NEWLINE:
                    line += 1
                    line_start = end + 1
            elif c < _ASCII_LIMIT or not sql[end].isspace():
                break
            end += 1
        return end, line, line_start
    ws_match = _WHITESPACE_RE.match(sql, pos)
    end = pos + 1 if ws_match is None else ws_match.end()
    value = sql[pos:end]
    if "\n" in value:
        line += value.count("\n")
        line_start = pos + value.rfind("\n") + 1
    return end, line, line_start


def _scan_word_end_native(sql: str, start: i64, length: i64) -> i64:
    """Scan ASCII word continuation characters ``[A-Za-z0-9_$]*`` from ``start + 1``."""
    end: i64 = start + 1
    low_limit: i64 = _MASK_LOW_LIMIT
    high_limit: i64 = _MASK_HIGH_LIMIT
    mask_lo: i64 = _WORD_CONT_MASK_LO
    mask_hi: i64 = _WORD_CONT_MASK_HI
    while end < length:
        c: i64 = ord(sql[end])
        if c < low_limit:
            if ((mask_lo >> c) & 1) == 0:
                break
        elif c < high_limit:
            if ((mask_hi >> (c - low_limit)) & 1) == 0:
                break
        else:
            break
        end += 1
    return end


def _scan_keyword_token_fast(
    sql: str, pos: i64, length: i64, flags: _DialectScanFlags, line: i64, col: i64
) -> "tuple[Token | None, i64, bool]":
    """Match a dialect keyword or multi-word keyword starting at ``pos``."""
    kw_end: i64 = pos + 1
    while kw_end < length and _is_word_boundary_char(sql[kw_end]):
        kw_end += 1
    if kw_end - pos > flags.kw_max_len:
        return None, pos, False
    word = sql[pos:kw_end]
    word_upper = word.upper()

    if word_upper == _BEGIN_BLOCK_KEYWORD:
        if flags.is_postgres:
            ba_match = _PG_BEGIN_ATOMIC_RE.match(sql, pos)
            if ba_match is not None:
                end: i64 = ba_match.end()
                return Token(TokenType.KEYWORD, sql[pos:end], line, col, pos), end, False
            return None, pos, False
        if (flags.check_tx_begin and _TRANSACTION_BEGIN_RE.match(sql, pos) is not None) or (
            flags.is_snowflake and _SNOWFLAKE_TX_BEGIN_RE.match(sql, pos) is not None
        ):
            return Token(TokenType.OTHER, word, line, col, pos), kw_end, False
        return Token(TokenType.KEYWORD, word, line, col, pos), kw_end, False

    if flags.is_snowflake and word_upper == "END":
        nb_match = _SNOWFLAKE_END_NON_BLOCK_RE.match(sql, pos)
        if nb_match is not None:
            end = nb_match.end()
            return Token(TokenType.OTHER, sql[pos:end], line, col, pos), end, False
        ec_match = _SNOWFLAKE_END_CASE_RE.match(sql, pos)
        if ec_match is not None:
            end = ec_match.end()
            return Token(TokenType.KEYWORD, sql[pos:end], line, col, pos), end, False
        return Token(TokenType.KEYWORD, word, line, col, pos), kw_end, False

    if word_upper in flags.keywords:
        return Token(TokenType.KEYWORD, word, line, col, pos), kw_end, flags.has_tsql_go and word_upper == "GO"

    return None, pos, False


def _build_literal_or_comment_token(
    sql: str,
    pos: i64,
    code: i64,
    skipped: i64,
    line: i64,
    line_start: i64,
    col: i64,
    backslash_strings: bool,
    is_snowflake: bool,
) -> "tuple[Token, i64, i64, i64]":
    """Build a literal, quoted identifier, or comment token from a skip offset."""
    if skipped > 0:
        value = sql[pos:skipped]
        new_line = line
        new_line_start = line_start
        if "\n" in value:
            new_line = line + value.count("\n")
            new_line_start = pos + value.rfind("\n") + 1
        if code == _ORD_SQUOTE:
            tok_type = TokenType.STRING_LITERAL
        elif code == _ORD_DQUOTE:
            tok_type = (
                TokenType.STRING_LITERAL if (backslash_strings and not is_snowflake) else TokenType.QUOTED_IDENTIFIER
            )
        elif code == _ORD_DOLLAR:
            tok_type = TokenType.STRING_LITERAL
        else:
            tok_type = TokenType.QUOTED_IDENTIFIER
        return Token(tok_type, value, line, col, pos), skipped, new_line, new_line_start

    end: i64 = -skipped - 1
    value = sql[pos:end]
    if code == _ORD_SLASH and ord(sql[pos + 1]) == _ORD_STAR:
        new_line = line
        new_line_start = line_start
        if "\n" in value:
            new_line = line + value.count("\n")
            new_line_start = pos + value.rfind("\n") + 1
        return Token(TokenType.COMMENT_BLOCK, value, line, col, pos), end, new_line, new_line_start
    return Token(TokenType.COMMENT_LINE, value, line, col, pos), end, line, line_start


def _tokenize_fast(sql: str, flags: _DialectScanFlags, dialect_cfg: DialectConfig) -> "list[Token]":
    """Tokenize ``sql`` for built-in dialects using dual-mode native/regex scanning."""
    tokens: list[Token] = []
    append = tokens.append
    length: i64 = len(sql)
    pos: i64 = 0
    line: i64 = 1
    line_start: i64 = 0
    has_normalizable = False

    use_native = _USE_NATIVE_SCAN
    is_snowflake = flags.is_snowflake
    backslash_strings = flags.backslash_strings
    escape_strings = flags.escape_strings
    oracle_q_strings = flags.oracle_q_strings
    has_oracle_slash = flags.has_oracle_slash
    has_mysql_g = flags.has_mysql_g
    kw_initial_mask: i64 = flags.kw_initial_mask
    semi_mask_lo: i64 = flags.semi_mask_lo
    semi_mask_hi: i64 = flags.semi_mask_hi
    word_match_fn = _WORD_RE.match

    while pos < length:
        code: i64 = ord(sql[pos])
        col: i64 = pos - line_start + 1

        if (code <= _ORD_SPACE and ((_WS_MASK_LO >> code) & 1) != 0) or (code >= _ASCII_LIMIT and sql[pos].isspace()):
            if code == _ORD_SPACE and (pos + 1 >= length or (_ORD_SPACE < ord(sql[pos + 1]) < _ASCII_LIMIT)):
                append(Token(TokenType.WHITESPACE, " ", line, col, pos))
                pos += 1
                continue
            ws_line: i64 = line
            end, line, line_start = _scan_whitespace_span(sql, pos, length, line, line_start, use_native)
            append(Token(TokenType.WHITESPACE, sql[pos:end], ws_line, col, pos))
            pos = end
            continue

        if _MASK_LOW_LIMIT <= code < _MASK_HIGH_LIMIT and ((_WORD_START_MASK_HI >> (code - _MASK_LOW_LIMIT)) & 1) != 0:
            lower_code: i64 = code | _ASCII_CASE_BIT
            if (
                (escape_strings and lower_code == _ORD_LOWER_E)
                or (oracle_q_strings and lower_code == _ORD_LOWER_Q)
                or (oracle_q_strings and lower_code == _ORD_LOWER_N)
            ):
                skipped: i64 = _try_skip_literal_or_comment(sql, pos, length, code, flags)
                if skipped > 0:
                    value = sql[pos:skipped]
                    lit_line: i64 = line
                    if "\n" in value:
                        line += value.count("\n")
                        line_start = pos + value.rfind("\n") + 1
                    append(Token(TokenType.STRING_LITERAL, value, lit_line, col, pos))
                    pos = skipped
                    continue

            if (
                code != _ORD_UNDERSCORE
                and ((kw_initial_mask >> (lower_code - _ORD_LOWER_A)) & 1) != 0
                and (pos == 0 or not _is_word_boundary_char(sql[pos - 1]))
            ):
                kw_token, kw_end, is_batch_candidate = _scan_keyword_token_fast(sql, pos, length, flags, line, col)
                if kw_token is not None:
                    if "\n" in kw_token.value:
                        line += kw_token.value.count("\n")
                        line_start = pos + kw_token.value.rfind("\n") + 1
                    append(kw_token)
                    if is_batch_candidate:
                        has_normalizable = True
                    pos = kw_end
                    continue

            if is_snowflake:
                append(Token(TokenType.OTHER, sql[pos : pos + 1], line, col, pos))
                pos += 1
                continue

            if use_native:
                end = _scan_word_end_native(sql, pos, length)
            else:
                w_match = word_match_fn(sql, pos)
                end = pos + 1 if w_match is None else w_match.end()
            append(Token(TokenType.OTHER, sql[pos:end], line, col, pos))
            pos = end
            continue

        if code == _ORD_SEMI:
            append(Token(TokenType.TERMINATOR, ";", line, col, pos))
            pos += 1
            continue

        if (code < _MASK_LOW_LIMIT and ((semi_mask_lo >> code) & 1) != 0) or (
            _MASK_LOW_LIMIT <= code < _MASK_HIGH_LIMIT and ((semi_mask_hi >> (code - _MASK_LOW_LIMIT)) & 1) != 0
        ):
            skipped = _try_skip_literal_or_comment(sql, pos, length, code, flags)
            if skipped != 0:
                tok, pos, line, line_start = _build_literal_or_comment_token(
                    sql, pos, code, skipped, line, line_start, col, backslash_strings, is_snowflake
                )
                append(tok)
                continue

        if code == _ORD_SLASH and has_oracle_slash:
            append(Token(TokenType.TERMINATOR, "/", line, col, pos))
            has_normalizable = True
            pos += 1
            continue

        if (
            code == _ORD_BACKSLASH
            and has_mysql_g
            and pos + 1 < length
            and (ord(sql[pos + 1]) | _ASCII_CASE_BIT) == _ORD_LOWER_G
        ):
            append(Token(TokenType.TERMINATOR, sql[pos : pos + 2], line, col, pos))
            has_normalizable = True
            pos += 2
            continue

        append(Token(TokenType.OTHER, sql[pos : pos + 1], line, col, pos))
        pos += 1

    if has_normalizable:
        return _normalize_script_tokens(tokens, dialect_cfg.special_terminators, dialect_cfg.batch_separators)
    return tokens


def _normalize_script_tokens(
    tokens: "list[Token]", special_terminators: "dict[str, SpecialTerminatorHandler]", batch_separators: "set[str]"
) -> "list[Token]":
    """Normalize special terminators and standalone batch separators in a token list."""
    changes: list[tuple[int, Token]] = []
    for idx, token in enumerate(tokens):
        if token.type == TokenType.TERMINATOR and token.value in special_terminators:
            handler = special_terminators[token.value]
            if not handler(tokens, idx) or not _has_only_ignorable_rest_of_line(tokens, idx):
                changes.append((idx, Token(TokenType.OTHER, token.value, token.line, token.column, token.position)))
        elif (
            token.type == TokenType.KEYWORD
            and batch_separators
            and token.value.upper() in batch_separators
            and _is_standalone_line_token(tokens, idx, allow_count=token.value.upper() == "GO")
        ):
            changes.append((
                idx,
                Token(TokenType.BATCH_SEPARATOR, token.value, token.line, token.column, token.position),
            ))
    for idx, replacement in changes:
        tokens[idx] = replacement
    return tokens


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


def _triple_quoted_token(text: str, position: int, line: int, column: int) -> Token | None:
    """Match a GoogleSQL triple-quoted string literal (``'''...'''`` or ``\"\"\"...\"\"\"``)."""
    if position + 2 >= len(text):
        return None
    ch = text[position]
    if ch not in ("'", '"') or text[position + 1] != ch or text[position + 2] != ch:
        return None
    end = int(_skip_triple_quoted(text, position, len(text), ord(ch)))
    return Token(type=TokenType.STRING_LITERAL, value=text[position:end], line=line, column=column, position=position)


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


def _update_legacy_block_stack(
    dialect_name: str,
    token: Token,
    kw_upper: str,
    all_tokens: "list[Token]",
    token_idx: int,
    block_stack: "list[str]",
    block_starters: "set[str]",
    block_enders: "set[str]",
    max_nesting_depth: int,
    is_real_block_ender: "Callable[[list[Token], int], bool]",
) -> int:
    """Update ``block_stack`` for a keyword token and return the last token index consumed."""
    if dialect_name == "tsql" and token.type == TokenType.OTHER and kw_upper == "CASE":
        block_stack.append("CASE")
        if len(block_stack) > max_nesting_depth:
            msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
            raise SQLParsingError(msg)
        return -1

    is_snowflake = dialect_name == "snowflake"
    is_oracle = dialect_name == "oracle"
    collapse_declare_begin = dialect_name in {"oracle", "generic", "snowflake"}
    skip_declare_in_begin = dialect_name in {"mysql", "db2"}
    compound_end_followers = dialect_name in {"mysql", "bigquery", "databricks", "db2"}

    if kw_upper not in block_starters and kw_upper not in block_enders:
        kw_upper = " ".join(kw_upper.split())
    if kw_upper in block_starters:
        if skip_declare_in_begin and kw_upper == "DECLARE" and "BEGIN" in block_stack:
            return -1
        if collapse_declare_begin and kw_upper == _BEGIN_BLOCK_KEYWORD and block_stack and block_stack[-1] == "DECLARE":
            block_stack[-1] = "BEGIN"
            return -1
        block_stack.append(kw_upper)
        if len(block_stack) > max_nesting_depth:
            msg = f"Maximum nesting depth ({max_nesting_depth}) exceeded"
            raise SQLParsingError(msg)
        return -1
    if is_snowflake and kw_upper.endswith("CASE") and block_stack and block_stack[-1] == "CASE":
        block_stack.pop()
        return -1
    if kw_upper == "END" and (is_oracle or compound_end_followers):
        follower = _peek_next_word_token(all_tokens, token_idx)
        if follower is not None:
            follower_end_idx, follower_word = follower
            if follower_word == "CASE":
                if block_stack and block_stack[-1] == "CASE":
                    block_stack.pop()
                return follower_end_idx
            end_followers = _ORACLE_END_FOLLOWERS if is_oracle else _COMPOUND_END_FOLLOWERS
            if follower_word in end_followers:
                return follower_end_idx
        if block_stack and (not is_oracle or is_real_block_ender(all_tokens, token_idx)):
            block_stack.pop()
        return -1
    if kw_upper in block_enders and block_stack and is_real_block_ender(all_tokens, token_idx):
        block_stack.pop()
    return -1


def _peek_next_word_token(tokens: "list[Token]", current_pos: int) -> "tuple[int, str] | None":
    """Return ``(end_token_idx, upper_word)`` for the next non-whitespace word token, or ``None``."""
    pos = current_pos + 1
    while pos < len(tokens) and tokens[pos].type == TokenType.WHITESPACE:
        pos += 1
    if pos >= len(tokens):
        return None
    tok = tokens[pos]
    if tok.type not in (TokenType.OTHER, TokenType.KEYWORD):
        return None
    if not (tok.value[0].isalpha() or tok.value[0] == "_"):
        return None
    word_chars = [tok.value]
    end_idx = pos
    scan = pos + 1
    while scan < len(tokens) and tokens[scan].type == TokenType.OTHER and tokens[scan].value.isalnum():
        word_chars.append(tokens[scan].value)
        end_idx = scan
        scan += 1
    if scan < len(tokens):
        after = tokens[scan]
        if after.type not in _IGNORABLE_TOKEN_TYPES and after.value not in ";/()'\"`[":
            return None
    return end_idx, "".join(word_chars).upper()


def _tsql_go_line_end_token_idx(tokens: "list[Token]", current_pos: int) -> int:
    """Return the end token index of a standalone T-SQL ``GO [count]`` line, or ``-1``."""
    pos = current_pos - 1
    while pos >= 0:
        token = tokens[pos]
        if token.type not in _SLASH_PREFIX_TOKEN_TYPES:
            return -1
        if "\n" in token.value:
            break
        pos -= 1
    pos = current_pos + 1
    last_idx = current_pos
    saw_count = False
    while pos < len(tokens):
        token = tokens[pos]
        if token.type == TokenType.WHITESPACE:
            if "\n" in token.value:
                return last_idx
            last_idx = pos
            pos += 1
            continue
        if token.type in _COMMENT_TOKEN_TYPES:
            last_idx = pos
            if "\n" in token.value:
                return last_idx
            pos += 1
            continue
        if not saw_count and token.type == TokenType.OTHER and token.value.isascii() and token.value.isdigit():
            saw_count = True
            last_idx = pos
            pos += 1
            continue
        return -1
    return last_idx


def _has_only_ignorable_rest_of_line(tokens: "list[Token]", current_pos: int, *, allow_count: bool = False) -> bool:
    """Return whether only whitespace, optional count, or comments follow ``current_pos`` on the same line."""
    pos = current_pos + 1
    saw_count = False
    while pos < len(tokens):
        token = tokens[pos]
        if token.type == TokenType.WHITESPACE:
            if "\n" in token.value:
                return True
            pos += 1
            continue
        if token.type in _COMMENT_TOKEN_TYPES:
            if "\n" in token.value:
                return True
            pos += 1
            continue
        if (
            allow_count
            and not saw_count
            and token.type == TokenType.OTHER
            and token.value.isascii()
            and token.value.isdigit()
        ):
            saw_count = True
            pos += 1
            continue
        return False
    return True


def _is_standalone_line_token(tokens: "list[Token]", current_pos: int, *, allow_count: bool = False) -> bool:
    """Return whether ``current_pos`` is the sole non-comment, non-whitespace token on its line."""
    pos = current_pos - 1
    while pos >= 0:
        token = tokens[pos]
        if token.type not in _SLASH_PREFIX_TOKEN_TYPES:
            return False
        if "\n" in token.value:
            break
        pos -= 1
    return _has_only_ignorable_rest_of_line(tokens, current_pos, allow_count=allow_count)
